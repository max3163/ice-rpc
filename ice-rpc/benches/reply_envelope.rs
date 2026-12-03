//! What moving a payload into a reply envelope buys.
//!
//! `serde_json::json!` routes every expression through `to_value`, which
//! re-serializes an already-built `Value` and deep-clones it. The reply helpers
//! therefore used to pay, for every streamed event, a full copy of the payload
//! they were handed by value. This bench prices that copy against the current
//! two-entry `Map` construction, and the `Serialize` path that writes the
//! envelope without an intermediate `Value`.
//!
//! Run with: `cargo bench -p ice-rpc --features json --bench reply_envelope`.

#![allow(clippy::unwrap_used)] // benchmarks may panic

use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId, Criterion, criterion_group, criterion_main};
use ice_rpc::json::{JsonStreamEvent, stream_reply};
use serde_json::{Value, json};

/// Builds a list of `count` records shaped like `list_containers`: eight
/// fields, one of them a 16-byte identifier serialized as an array of integers.
fn payload(count: usize) -> Value {
    Value::Array(
        (0..count)
            .map(|index| {
                json!({
                    "id": vec![index; 16],
                    "name": format!("container-{index}"),
                    "image": "ghcr.io/example/service:latest",
                    "state": "running",
                    "cpu": 0.5,
                    "memory": 268_435_456_u64,
                    "started": 1_726_000_000_u64,
                    "labels": ["managed", "test"],
                })
            })
            .collect(),
    )
}

/// The envelope construction alone, with the event clone outside the section.
fn envelope(c: &mut Criterion) {
    let mut group = c.benchmark_group("reply_envelope");
    for count in [4usize, 32, 256] {
        let value = payload(count);

        // What the helpers did before: `json!` calls `to_value`, which clones
        // the payload instead of moving it. The setup clone is outside the
        // timed section, exactly like a caller that already owns the event.
        group.bench_with_input(
            BenchmarkId::new("json_macro_copy", count),
            &value,
            |b, value| {
                b.iter_batched(
                    || value.clone(),
                    |value| black_box(json!({ "kind": "next", "data": value })),
                    BatchSize::SmallInput,
                );
            },
        );

        // What the helper does now: the payload is moved into the envelope.
        group.bench_with_input(
            BenchmarkId::new("stream_reply_move", count),
            &value,
            |b, value| {
                b.iter_batched(
                    || value.clone(),
                    |value| black_box(stream_reply(JsonStreamEvent::Next(value))),
                    BatchSize::SmallInput,
                );
            },
        );
    }
    group.finish();
}

/// The full text path: the serialization itself is not reduced by either
/// change, so this measures what remains once the envelope is O(1).
fn serialization(c: &mut Criterion) {
    let mut group = c.benchmark_group("reply_serialization");
    for count in [4usize, 32, 256] {
        let event = JsonStreamEvent::Next(payload(count));

        group.bench_with_input(
            BenchmarkId::new("value_to_string", count),
            &event,
            |b, event| {
                b.iter_batched(
                    || event.clone(),
                    |event| black_box(stream_reply(event).to_string()),
                    BatchSize::SmallInput,
                );
            },
        );

        // The `Serialize` implementation writes the envelope directly into the
        // string, with no intermediate `Value`.
        group.bench_with_input(
            BenchmarkId::new("event_to_string", count),
            &event,
            |b, event| {
                b.iter(|| black_box(serde_json::to_string(event).unwrap()));
            },
        );
    }
    group.finish();
}

criterion_group!(benches, envelope, serialization);
criterion_main!(benches);
