# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **locator:** Add typed service readiness probe and bounded wait
- **readiness:** Publish the channel manifest in iceoryx2 service attributes
- **transport:** Migrate to iceoryx2 0.11 and wake idle wait sets with UserTrigger
- **trace:** Conditionally expose gateway_span macro based on feature flags

### Changed

- **codegen:** Unify channel config and macro codegen
- **runtime:** Split HTTP, locator and JSON modules
- **channels:** Deduplicate routing and test suites

### Dependencies

- **deps:** Update rust crate trillium to v1.6.0
- **deps:** Update rust crate tokio to v1.55.0
- **deps:** Update rust crate mimalloc to v3
- **deps:** Update rust (cargo) dependencies
- **deps:** Update dependency @napi-rs/cli to v3.13.0
- **deps:** Update rust (cargo) dependencies
- **deps:** Update rust (cargo) dependencies
- **deps:** Update rust (cargo) dependencies

### Documentation

- **readme:** Extract architecture details and condense readme
- Refresh module map and changelog

### Fixed

- **locator:** Make service_count lock-free and exact
- **locator:** Give the tokio facade a runtime in the readiness wait tests
- **rx:** Drop the nightly-only lints.cargo table from the manifest
- **transport:** Start the provider-wait budget after the initial channel probe
- **http:** Require a JSON Content-Type on POST
- **http:** Report an oversized POST body as 413
- **http:** Return a generic message for transport failures
- **rx:** Clear the unnecessary_box_pin clippy errors in ice-rpc-rx
- **transport:** Bound the WaitSet wait so SIGINT is seen whatever thread takes it

## [0.5.6] - 2026-12-18

### Added

- **rx:** Add Observable::create
- **service:** Allow overriding a method's exposed name with #[name]
- **interceptors:** Minimal server/client hook (before/after)
- **registry:** Improve channel registration handling with atomic state management
- **changelog:** Add changelog generation tasks and scripts
- **tracing:** Implement W3C traceparent support for gateway requests and pushes

### Changed

- **transport:** Split the gateway and transport modules by responsibility
- **docs:** Update README structure and terminology

### Dependencies

- **deps:** Update dependency @napi-rs/cli to v3.12.0
- **deps:** Update rust (cargo) dependencies to v3.17.0
- **deps:** Update rust (cargo) dependencies
- **deps:** Update dependency node to 26.15
- **deps:** Update rust crate trybuild to v1.0.127
- **deps:** Update rust (cargo) dependencies
- **deps:** Update actions/upload-artifact action to v7
- **deps:** Update rust crate tokio to v1.54.2
- **deps:** Update rust (cargo) dependencies
- **deps:** Update rust (cargo) dependencies
- **deps:** Update rust crate trillium to v1.5.1

### Fixed

- Allow BSD-2-Clause license
- **cargo-make:** Resolve npm.cmd on Windows
- **monitor:** Make the inventory end-to-end test robust under load

### Internal

- Run CI in Linux too
- Raise MSRV to 1.98 for Option::map_or_default in trillium-http
- **perf:** Gate transport A/B against the PR base commit
- **changelog:** Regenerate CHANGELOG.md on every push to main
- **release:** Create the GitHub Release from CHANGELOG.md on tag push

### Performance

- **transport:** Resolve consumer ports without holding the cache lock
- **transport:** Retry undelivered async calls on the executor, not a thread
- **transport:** Share one Arc between response handler and call cleanup
- **transport:** Pick the wait offload from the waiter count

### Tests

- **proptest:** Add property-based tests across wire, rx and gateway
- **interceptors:** Add unit tests for interceptor hooks and response emitters

## [0.5.5] - 2026-12-07

### Added

- **payload:** Add support for recursive payloads with rkyv bounds

### Changed

- **rx:** Unify stream termination into a single contract

### Dependencies

- **deps:** Update rust crate serde_json to v1.0.155
- **deps:** Update rust crate serde_json to v1.0.156
- **deps:** Update rust crate serde_json to v1.0.157

### Fixed

- **macros:** Refuse method id collisions at expansion time
- **transport:** Stop waiting for the provider inside a poll
- **transport:** Terminate a provider stream that ends without a terminal

### Internal

- Improve readme

## [0.5.4] - 2026-12-03

### Added

- **release:** Add comprehensive release script and update Makefile tasks
- **release:** Add 'release-resume' task to finalize interrupted releases
- **release:** Enhance `--resume` option in release script to support `--retag`

### Changed

- **json:** Optimize envelope construction by moving payload instead of cloning

### Dependencies

- **deps:** Update rust crate futures-lite to v2.7.0

## [0.5.3] - 2026-12-02

### Added

- **transport:** Grow by default and backpressure loan saturation
- **http_gateway:** Enhance error handling and add CORS support
- **introspection:** Add introspection routes for service and method metadata
- **json:** Implement stable error codes and response envelopes for JSON transport
- **channels:** Optimize CallRequest deserialization to borrow method and copy only args
- Add fallback service support to Channels gateway
- **json:** Implement JSON view registration and fallback mechanism in ServiceLocator
- **json:** Implement local JSON view support for native providers

### Dependencies

- **deps:** Update rust (cargo) dependencies
- **deps:** Update dependency @napi-rs/cli to v3.11.1
- **deps:** Update rust (cargo) dependencies
- **deps:** Update dependency node to 26.14
- **deps:** Update rust crate pin-project-lite to v0.2.19

### Tests

- **oneway_notification:** Add end-to-end tests for one-way provider path

## [0.5.1] - 2026-11-23

### Added

- Implement WebSocket origin policy with allowlist and opt-out options
- Enhance #[service] macro to support channel names as shared constants

### Dependencies

- **deps:** Update rust crate env_logger to v0.11.12
- **deps:** Update form_urlencoded to v1.2.3 and url to v2.5.9

## [0.5.0] - 2026-11-21

### Changed

- JSON invocation methods to streamline event handling
- Simplify the code gen implementation

### Documentation

- Update benchmark instructions

### Internal

- Update iceoryx2 and related dependencies to version 0.10.1 across the project

## [0.4.3] - 2026-11-20

### Added

- Implement JSON invoker registry and Phoenix Channels protocol ( WebSocket )
- Expose channel name as constant GROUP in service proxies to avoid literal repetition
- Implement Display for JsonCallError

### Dependencies

- **deps:** Update rustix to version 1.1.6
- **deps:** Update rust (cargo) dependencies
- **deps:** Update rust crate pollster to v1.0.2
- **deps:** Update rust crate pollster to v1.0.3
- **deps:** Update rust (cargo) dependencies

### Documentation

- Update README to include `from_future` for fallible handlers and improve observable handling

### Internal

- Remove homepage entry from Cargo.toml files and update lints in ice-rpc-rx
- Refactor Phoenix Channels Gateway to use `trillium-channels` and remove custom Phoenix framing

## [0.4.2] - 2026-11-13

### Added

- Add no_monitoring option to opt-out of automatic observation

### Changed

- Reduce correlation ID size from 16 bytes to 8 bytes

### Dependencies

- **deps:** Update rust crate sysinfo to v0.40.3

### Fixed

- **tracing:** Fix span adoption logic and clarify documentation
- **test:** Update correlation ID in tests to match new format

## [0.4.1] - 2026-11-11

### Added

- Add no_tracing option for services to opt-out of span creation

### Changed

- **tracing:** Remove unused span_fields module and related structures

### Dependencies

- **deps:** Update rust (cargo) dependencies
- **deps:** Update rust (cargo) dependencies to v3.16.2

## [0.4.0] - 2026-11-10

### Added

- **tracing:** Implement trace propagation hooks

### Changed

- **ci:** Update feature flags

### Dependencies

- **deps:** Update rust crate trillium to v1.4.1
- **deps:** Update dependency node to v26
- **deps:** Update rust (cargo) dependencies
- **deps:** Update dependency @napi-rs/cli to v3.10.12

### Fixed

- **deps:** Set iceoryx2 with default features disabled
- **deps:** Update rust (cargo) dependencies
- **monitor:** Keep the observer alive when sysinfo cannot initialise

## [0.3.7] - 2026-10-22

### Added

- Enhance Node.js provider for Rust-to-Node.js
- Add liveness probe to check provider connection status
- Add support for one-way methods in ice-rpc
- **payload:** Derive serde with the json block, and drop the manual derives from common

### Changed

- Improve comments and documentation

### Dependencies

- **deps:** Update rust crate tokio to v1.53.3
- **deps:** Update dependency node to 24.22
- **deps:** Update rust (cargo) dependencies
- **deps:** Update dependency @napi-rs/cli to v3.10.9

### Documentation

- Update README files and add ADR for Node.js JSON bridge; include performance benchmarks for serde_json::Value

### Tests

- **locator:** Give each test its own registry

## [0.3.6] - 2026-10-15

### Added

- **macros:** Hide rkyv, log and async-trait behind ice-rpc's facade
- **retry:** Implement retry logic for opening services with transient errors
- **liveness:** Implement node liveness monitoring and remove legacy code
- **rt:** Add a runtime-free blocking client (rt-none)
- Update Node.js gateway N-API contract to v3

### Changed

- **nodejs:** Extract the reusable engine into ice-rpc-nodejs
- **tests:** Replace channel startup duration with readiness barrier

### Dependencies

- **deps:** Update dependency @napi-rs/cli to v3.10.8
- **deps:** Update rust (cargo) dependencies
- **deps:** Update rust (cargo) dependencies
- **deps:** Update rust (cargo) dependencies

### Fixed

- **test:** Update stderr file with rt-none
- **ci:** Add serde derives to GreeterError for JSON and HTTP features

### Internal

- **edition:** Migrate the workspace to Rust 2024
- **doc:** Improve ice-rpc-nodejs doc

## [0.3.4] - 2026-10-05

### Added

- **monitor:** Reliable Ctrl+C, opt-in cleanup, clearer stats and live view
- **rx:** Await the Subscription instead of closed()
- **ice-rpc-rx:** Accept a Future projection in switch_map, merge and take_until

### Dependencies

- **deps:** Update rust (cargo) dependencies
- **deps:** Update dependency @napi-rs/cli to v3.10.6
- **deps:** Update rust crate tokio to v1.53.2

### Fixed

- **transport:** Make the observer view test wait for the provider's port
- Release node correctly

### Internal

- Add direction as enum
- Rename some variables
- Rename stream to source

### Tests

- Add test for ObservableInput
- Cover all errors case
- Add a comment to specify why the case is not tested

### Doc

- Improve dependencies doc

## [0.3.3] - 2026-09-30

### Added

- Introduce custom hashers and benchmarks for performance optimization
- Add micro-benchmarks for handler handoff and mutex performance
- **rx:** Take_until takes a notifier observable, take_until_token the token
- **rx:** Add retry_with and defer/from_future

### Changed

- **transport:** Delegate the iceoryx2 service limits to the configuration, add #[service(max_slice_len = N)]
- Cache process ID to optimize performance in correlation and span ID generation
- **rx:** Move the codegen seam behind a hidden `gen` module

### Dependencies

- **deps:** Update github actions

### Documentation

- **rx:** Drop dead references and align the operator tables
- **rx:** Cite the real RxJS idiom for map_err
- Detail every copy a call makes, in a diagram, and fix stale references
- Drop every reference to the git-ignored plans/ directory
- **adr:** Point the gateway ADR at the right paths

### Fixed

- Take(0)
- **rx:** Never hold the Subject state lock across a send
- **rx:** Make switch_map wait for the in-flight inner, like RxJS
- **rx:** Make delay shift each notification, like RxJS
- **rx:** Let catch_error recover with a stream, like RxJS
- **rx:** Give every Subject subscriber an unbounded queue
- **rx:** Give the take recv test a runtime under the tokio facade
- Improve test when no root path exist
- **http:** Enable base64 whenever the JSON invoker is emitted

### Internal

- Cargo fmt
- Update Readme

### Performance

- Use write_from_slice
- **transport:** Decode the request from the sample, without an owned copy
- **examples:** Add the workload service, the interleaved A/B harness and the allocator A/B

### Tests

- Improve code coverage for ice-rpc-monitor
- Improve code coverage on ice-rpc
- **macros:** Merge the two golden declarations into one pinned service

## [0.3.2] - 2026-09-24

### Added

- Enhance local call handling with tracing support
- Replace `futures` with `oneshot` crate for runtime-agnostic oneshot channels
- **tests:** Add distinct_until_changed
- Add `last_value` and `merge` methods
- Update dependencies and improve documentation for Node.js gateway

### Changed

- Simplify one test

### Dependencies

- **deps:** Update rust (cargo) dependencies
- **deps:** Update rust (cargo) dependencies

### Internal

- Organize ReactiveX operator

## [0.3.1] - 2026-09-19

### Added

- Add size profile and related documentation for optimized builds

## [0.3.0] - 2026-09-19

### Added

- Add ice-rpc-rx create and rework some parts
- Update main function annotation and clarify bootstrapping process
- Add monitoring
- **monitor:** Add decoding capabilities for rkyv payloads
- Enhance clean shutdown process and resource management
- Enhance error handling with distinct RpcError types for unknown methods and services

### Dependencies

- **deps:** Update rust (cargo) dependencies (#1)
- **deps:** Update rust crate trybuild to v1.0.121 (#7)
- **deps:** Update rust (cargo) dependencies (#8)
- **deps:** Update rust (cargo) dependencies to v3.12.4 (#9)

### Documentation

- Update README and Cargo.toml descriptions for clarity and detail

### Fixed

- Notify client when node dead
- **deps:** Update rust (cargo) dependencies
- Coverage fail
- Service and Protocol missmatch not working
- Unknown element decode as complete
- Test

### Internal

- Update toml
- Remove plan
- Update dependencies to iceoryx2 0.10 and adjust rust-version to 1.89

## [0.2.2] - 2026-09-04

### Fixed

- Send SerializationError

### Internal

- Fix comment

## [0.2.1] - 2026-09-04

### Fixed

- Protocol versionning issue
- Error on reconnect manager

## [0.2.0] - 2026-09-04

### Added

- Centralize reconnection
- Add versionning
- Add ConnectionState
- Improve API error feedback

### Fixed

- Scratch lock only during serialize, not during business call

### Internal

- Fix doc for release
- Refacto node supervisor
- Typo

### Bench

- Add some bench

## [0.1.1] - 2026-09-04

### Added

- **service:** Add allow_large_payload and default_size_message parameters
- Expose cache as feature
- Regroup init method

### Dependencies

- **deps:** Update github actions (#2)
- **deps:** Update rust crate pollster to v1 (#4)

### Fixed

- Fix toml error for renovate ( duplicate )
- Use logical name everywhere
- **shutdown:** Avoid notifier ERROR for pure consumers
- Only one lock

### Internal

- Configure reuse
- Remove unnecessary drain
- Simple refacto
- Remove dead code
- Refacto hub_config
- Move gen code into module ice_rpc::gen
- Refacto code gen
- Remove useless wrapper
- Simplify register_once
- Refacto useless code
- Remove phantom trait
- Use classic thread
- Update documentation

### Chroe

- Add renovate conf

## [0.1.0] - 2026-08-27

