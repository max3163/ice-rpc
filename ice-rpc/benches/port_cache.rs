//! Micro-benchmark of the consumer-port cache **hot path**.
//!
//! The transport resolves a channel's ports once per call (`consumer_ports`).
//! That lookup is the only thing this bench measures: the machinery of the cache
//! itself — lock, map probe, `Arc` clone — never the contained ports, so a single
//! word stands in for them.
//!
//! Two shapes are compared, so a refactor is judged on numbers, not intuition:
//!
//! - `old_mutex_map` — the previous shape: one global `Mutex` over
//!   `channel -> Arc<Ports>`, whose lock was also held across the whole creation.
//! - `new_rwlock_map` — the current shape: the same map under an `RwLock`, so the
//!   per-call lookup is a **shared read** and concurrent callers do not serialize.
//!   Creation moved to a per-channel gate outside the lock (`ports.rs`), which the
//!   warm hot path measured here never touches.
//!
//! Each shape is measured single-threaded (the per-call cost) and contended
//! (several threads looking up the same channel), because the refactor's point is
//! to keep the per-call cost while removing reader serialization.
//!
//! Run with: `cargo bench -p ice-rpc --bench port_cache`.

#![allow(clippy::unwrap_used)] // tests/benches may panic

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::{Arc, Barrier, Mutex, RwLock};

use criterion::{Criterion, criterion_group, criterion_main};

/// The one channel every lookup resolves, as a warm call would.
const CHANNEL: &str = "/ice_rpc_bench/port_cache";
/// Lookups each thread performs per contended iteration.
const LOOKUPS: usize = 10_000;

/// Stand-in for the real ports: the cache machinery is what is measured, so the
/// contained value only has to be an `Arc` target.
struct Ports;

/// Previous shape: a global mutex over `channel -> Arc<Ports>`.
struct OldCache(Mutex<HashMap<String, Arc<Ports>>>);

/// Current shape: a global `RwLock` over `channel -> Arc<Ports>`.
struct NewCache(RwLock<HashMap<String, Arc<Ports>>>);

fn old_cache() -> Arc<OldCache> {
    let mut map = HashMap::new();
    map.insert(CHANNEL.to_owned(), Arc::new(Ports));
    Arc::new(OldCache(Mutex::new(map)))
}

fn new_cache() -> Arc<NewCache> {
    let mut map = HashMap::new();
    map.insert(CHANNEL.to_owned(), Arc::new(Ports));
    Arc::new(NewCache(RwLock::new(map)))
}

fn old_get(cache: &OldCache) -> Arc<Ports> {
    let map = cache.0.lock().unwrap();
    Arc::clone(map.get(CHANNEL).unwrap())
}

fn new_get(cache: &NewCache) -> Arc<Ports> {
    let map = cache.0.read().unwrap();
    Arc::clone(map.get(CHANNEL).unwrap())
}

fn run_old(cache: &Arc<OldCache>, threads: usize) {
    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let cache = Arc::clone(cache);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for _ in 0..LOOKUPS {
                black_box(old_get(&cache));
            }
        }));
    }
    barrier.wait();
    for handle in handles {
        let _ = handle.join();
    }
}

fn run_new(cache: &Arc<NewCache>, threads: usize) {
    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let cache = Arc::clone(cache);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for _ in 0..LOOKUPS {
                black_box(new_get(&cache));
            }
        }));
    }
    barrier.wait();
    for handle in handles {
        let _ = handle.join();
    }
}

fn bench_hot(c: &mut Criterion) {
    let old = old_cache();
    let new = new_cache();

    let mut group = c.benchmark_group("port_cache/hot");
    group.bench_function("old_mutex_map", |b| {
        b.iter(|| black_box(old_get(black_box(&old))))
    });
    group.bench_function("new_rwlock_map", |b| {
        b.iter(|| black_box(new_get(black_box(&new))))
    });
    group.finish();
}

fn bench_contended(c: &mut Criterion) {
    for threads in [2usize, 8] {
        let old = old_cache();
        let new = new_cache();

        let mut group = c.benchmark_group(format!("port_cache/contended_{threads}"));
        group.bench_function("old_mutex_map", |b| b.iter(|| run_old(&old, threads)));
        group.bench_function("new_rwlock_map", |b| b.iter(|| run_new(&new, threads)));
        group.finish();
    }
}

criterion_group!(benches, bench_hot, bench_contended);
criterion_main!(benches);
