# ice-rpc-monitor

Out-of-band observer for [`ice-rpc`](../ice-rpc/Readme.md).

It attaches **in read-only mode** to the iceoryx2 services an ice-rpc process
already exposes (`{channel}_req`, `{channel}_resp` and their `_notify` event
services), reads the zero-copy `RpcHeader` and never decodes the rkyv payload by
default. It is a separate process, so its cost never runs on the observed
processes.

## Two capture modes

| Mode | Reads/decodes the payload | Cost | Use case |
|---|---|---|---|
| `stats` (default) | **never** | zero copy per sample | high throughput: counts, throughput, error kinds, exact latency, observer loss |
| `detail` | yes, decoded | one copy + one decode per sample | debugging at moderate throughput: the message content |

`--detail` is the shorthand for `--mode detail`; `--detail-channel <name>`
(repeatable) forces detail mode on specific channels while the rest stay in
stats mode:

```bash
# Everything in detail.
cargo run -p ice-rpc-monitor -- --detail --trace-sample-rate 1

# Only DatabaseService in detail, the rest in stats.
cargo run -p ice-rpc-monitor -- \
    --channel DatabaseService --channel ConfigService \
    --detail-channel DatabaseService --trace-sample-rate 1
```

In detail mode, `TraceRecord` gains `request` and `response`, the decoded
messages; in stats mode those fields are omitted entirely.

## Decoding the messages

An observer is a separate process but is linked against the **same service
contract** as the providers and consumers. Building the service definitions with
the `monitoring` feature of `ice-rpc` makes `#[service]` also generate, per
service:

- `impl Display for {Service}Request`;
- a `{Service}Decoder` implementing [`ice_rpc::monitor::ServiceDecoder`];
- one **link-time registration** into `ice_rpc::monitor::DECODERS`, a `linkme`
  distributed slice the linker assembles.

Each rendered value uses its own `Display` implementation when it has one, and
falls back to `Debug` otherwise. `Debug` is derived by `#[ice_rpc::payload]` on
every payload that does not already do so (a hand-written `impl Debug` opts out
with `#[ice_rpc::payload(no_debug)]`).

```rust
let mut config = ice_rpc_monitor::config::Config::default();
config.decoders = std::sync::Arc::new(ice_rpc::monitor::Decoders::linked());
```

The services it renders are exactly the ones whose crates are linked into the
binary. One rule: an rlib nothing references is not linked, so an observer that
watches another crate must reference it once (`use common as _;`, or any type of
it). No registration, no constructor call, no startup cost.

A service declared `#[service(..., no_monitoring)]` stays out of the automatic
inventory: it submits its channel to `HIDDEN_CHANNELS` instead of its decoder to
`DECODERS`, so `discover_channels` skips it. The decoder is still generated, so
an observer may register it explicitly and name the channel in its configuration.

Without a decoder for a service, its messages are shown as
`<N bytes, no decoder>`.

## What it produces

| Output | Detail |
|---|---|
| Prometheus endpoint | `GET /metrics` on `127.0.0.1:9898` by default |
| Trace stream | NDJSON correlated by `correlation_id`, off by default |

Each trace record carries `call_id` — the `correlation_id`, which identifies
**this call** — and, when the caller propagated a trace, `trace_id` and
`parent_span_id`. Both come from the request **header**, so the `stats` mode
keeps its property of never touching the payload. A trace id is per call, so it
belongs in these records and never in a Prometheus label, where one series per
call would explode the cardinality.

Bus metrics:

- `ice_rpc_requests_total`, `ice_rpc_responses_total` (`kind=next|complete|error`)
- `ice_rpc_latency_seconds` — **exact** `response.timestamp_ns - request.timestamp_ns`
- `ice_rpc_payload_bytes`, `ice_rpc_inflight`
- `ice_rpc_observer_gaps_total` — samples the observer **itself** missed, measured from `seq` holes
- `ice_rpc_unmatched_requests_total`, `ice_rpc_orphan_responses_total`
- `ice_rpc_clock_skew_total`, `ice_rpc_nodes_alive`, `ice_rpc_node_crashes_total`

## Health of the network

An inventory of the machine's iceoryx2 state is refreshed at
`--health-interval-ms` (default 2000, `0` disables it). The scan is throttled and
**conservative on error**: a failed scan keeps the previous snapshot and never
reports a live node as dead. It only becomes costly when the registry holds
**stale entities** left by killed runs — exactly what `--cleanup` removes.

| Metric | Meaning |
|---|---|
| `ice_rpc_nodes{state}` | nodes by native liveness (`alive`/`dead`/`inaccessible`/`undefined`) |
| `ice_rpc_node_info{pid,state,executable}` | one series per node (value 1) |
| `ice_rpc_services`, `ice_rpc_channel{channel,direction}` | ice-rpc services on the bus, and whether the observer is attached (0/1) |
| `ice_rpc_channel_publishers` / `_subscribers` / `_capacity{kind}` | active ports (observer excluded) and limits |
| `ice_rpc_process_cpu_percent{pid,name}` | CPU as a percentage of **one core** (can exceed 100), `process-metrics` feature |
| `ice_rpc_process_cpu_percent_total{pid,name}` | same usage normalised to `0..100` over every core |
| `ice_rpc_process_rss_bytes` / `_virtual_bytes` / `_uptime_seconds` | memory and uptime per process |
| `ice_rpc_host_cpu_count` | logical CPUs of the host, the divisor of the normalised value |
| `ice_rpc_shm_scan_enabled`, `ice_rpc_shm_bytes`, `ice_rpc_shm_segments`, `ice_rpc_shm_files` | measured shared-memory footprint |
| `ice_rpc_health_scans_total` / `ice_rpc_health_errors_total` | inventory scans / failed partial scans |
| `ice_rpc_observer_dropped_traces_total` / `ice_rpc_discovery_errors_total` | observer's own health |

```bash
# Inventory every 1 s, with the process resources and the on-disk shm footprint.
cargo run -p ice-rpc-monitor --features process-metrics -- \
    --health-interval-ms 1000 --health-shm
```

The observer is **read-only by default**: it never creates nor removes anything.
Pass `--cleanup` to reap, once at startup, the dead-node state and the orphan
shared-memory markers left by killed processes. The number reaped is logged, and
the observer then stays read-only.

```
 network : nodes=2 (alive 2, dead 0)  services=3
 shm     : 6 segment(s), 1.2MiB
 node    : pid=1234 provider-app  cpu 3.1% core / 0.2% host  rss 18.4MiB  up 42s
```

`cpu 3.1% core` follows the `sysinfo` convention: a percentage of a **single**
CPU, so it can exceed 100. The value after the slash is the same usage divided
by the number of logical CPUs, i.e. the figure a task manager shows.

Platform notes:

- **Shared memory**: iceoryx2 exposes no public segment-size getter, so the
  footprint is *measured* by summing the segment files under the iceoryx2 root
  path (and `/dev/shm` on Unix). This only works where the segments are
  **file-backed** — on Windows they are OS named mappings and the console prints
  `shared : n/a`.
- **Process metrics** need the `process-metrics` feature (`sysinfo`) and are off
  by default.

## Usage

```bash
# Discover every channel on the machine.
cargo run -p ice-rpc-monitor

# Restrict to a set of channels and expose a trace stream.
cargo run -p ice-rpc-monitor -- \
    --channel DatabaseService --channel ConfigService \
    --trace-sample-rate 100 --trace-file traces.ndjson
```

Run it with the same iceoryx2 root path as the observed processes — the default
when neither provides a config file, or the same `./config/iceoryx2.toml`.

## Console example

[`examples/console-monitor.rs`](examples/console-monitor.rs) prints a live stats
block on the console instead of exposing Prometheus, and — with `--detail` — the
decoded messages of every completed call as one `[msg] …` line each. `--demo`
makes it self-contained by hosting and calling a `DatabaseService` in-process:

```bash
cargo run -p ice-rpc-monitor --example console-monitor                 # stats only
cargo run -p ice-rpc-monitor --example console-monitor -- --detail     # + messages
cargo run -p ice-rpc-monitor --example console-monitor -- --demo --detail
```

The same runners are available through cargo-make:

```bash
cargo make monitoring                 # console, stats only
cargo make monitoring-detail          # console, decoded messages
cargo make monitoring-demo-detail     # self-contained demo (recommended)
cargo make monitoring-live            # top-like live view
cargo make monitoring-live-release    # same, compiled in release
cargo make monitoring-metrics         # observer binary, Prometheus on :9898
cargo make monitoring-test            # observer tests
```

For a view left running, prefer the release variants: the same workload costs
about **1.5 %** of one core in release versus **5.5 %** in debug.

With `--detail` the messages are decoded, e.g.:

```
[msg] … method=get_user_age kind=complete request=get_user_age(name=Alice) response=30
```

## Live view, like `top`

`--live` redraws the stats **in place** using the terminal's alternate screen
buffer: nothing scrolls, and the content is restored on exit — including on
`Ctrl+C`, through an RAII guard. In detail mode the messages are kept in a
bounded in-memory buffer (the last 10) and shown inside the frame. The frame is
truncated to the terminal height (`LINES`, default 24). When stdout is **not** a
terminal (pipe, file, IDE), live mode is silently disabled and the same frames
are appended.

```
===== ice-rpc-monitor (console stats) =====
 requests        : 128
 latency (exact) : calls=128 avg=90us p50=80us p90=110us p99=400us
 network : nodes=2 (alive 2, dead 0)  services=12  channels=3
 node    : pid=4242 provider-app  cpu 3.1% core / 0.2% host  rss 18.4MiB  up 42s
 ------------------------------------------------------------
 recent messages
 [msg] … method=get_user_age kind=complete request=get_user_age(name=Alice) response=30
```

## Why it cannot perturb the bus

`iceoryx2` natively supports several subscribers per pub/sub service. Because the
transport disables safe overflow and stops publishing as soon as one subscriber
received the sample, a saturated observer is simply **skipped** by the publisher
instead of blocking it. The observer's own loss is not silent: the `seq` field of
the header makes it countable, and `ice_rpc_observer_gaps_total` is the counter
to check before trusting any other number.

## Limits

- The observer must be **rebuilt together with the processes it watches**: the
  `user_header` size is part of the iceoryx2 service definition.
- Decoding requires the `monitoring` feature (so `#[service]` generates the
  decoders) **and** a linked-in decoder; without one, `--detail` shows
  `<N bytes, no decoder>`.
- Only the request and the response of a call are decoded; no business value is
  extracted beyond the service types.

## License

Apache-2.0
