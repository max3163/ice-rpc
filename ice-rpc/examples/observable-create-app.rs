//! `Observable::create` — emit a payload as 10 KiB blocks.
//!
//! Run the provider in one terminal and the consumer in another. Both must run
//! from the same directory, so they resolve the same iceoryx2 configuration:
//!
//! ```bash
//! # terminal 1 — the provider (blocks until Ctrl+C)
//! cargo run -p ice-rpc --example observable-create-app --features tokio -- provider
//!
//! # terminal 2 — the consumer (prints the blocks and exits)
//! cargo run -p ice-rpc --example observable-create-app --features tokio -- consumer
//! ```

#![allow(missing_docs)] // example target: documented by Readme.md, not part of a published API
#![allow(clippy::unwrap_used)] // tests/examples/benches may panic

use ice_rpc::{Observable, Subscriber, service};

/// Size of one block emitted by the provider.
const BLOCK_SIZE: usize = 10 * 1024;

/// The business error of [`ChunkService`].
#[ice_rpc::payload(display)]
#[derive(Debug, Clone)]
pub enum ChunkError {
    /// The requested block count is zero.
    Empty,
}

/// A service that streams a payload block by block.
#[service("ChunkService", max_slice_len = 16_384)]
pub trait ChunkService {
    /// Emits `blocks` blocks of [`BLOCK_SIZE`] bytes, then completes.
    async fn blob(&self, blocks: u32) -> Observable<Vec<u8>, ChunkError>;
}

/// The provider implementation.
struct Chunks;

#[ice_rpc::async_trait]
impl ChunkService for Chunks {
    async fn blob(&self, blocks: u32) -> Observable<Vec<u8>, ChunkError> {
        if blocks == 0 {
            return ice_rpc::throw_error(ChunkError::Empty);
        }

        // The `new Observable(subscriber => …)` shape: the producer owns the
        // `Subscriber`, while the caller only receives the `Observable`.
        Observable::create(
            4,
            move |subscriber: Subscriber<Vec<u8>, ChunkError>| async move {
                for index in 0..blocks {
                    let block = vec![index as u8; BLOCK_SIZE];
                    if subscriber.next(block).await.is_err() {
                        // The consumer is gone: stop producing and drop the
                        // subscriber, which cancels the call.
                        return;
                    }
                }
                let _ = subscriber.complete().await;
            },
        )
    }
}

/// Hosts the service and blocks until Ctrl+C.
async fn run_provider() {
    println!("[provider] ChunkService ready. Start the consumer in another terminal.");
    if let Err(error) = ice_rpc::run_provider!(ChunkServiceProxy::provide(Chunks)).await {
        eprintln!("[provider] stopped: {error}");
    }
}

/// Calls the service and consumes every `Next`.
async fn run_consumer() {
    let proxy = ice_rpc::locator()
        .get::<ChunkServiceProxy>()
        .await
        .expect("ChunkService unknown");

    let blocks = 4;
    let mut stream = proxy.blob(blocks).await;
    let mut received = 0usize;
    let mut bytes = 0usize;

    while let Some(event) = stream.next().await {
        match event {
            Ok(block) => {
                received += 1;
                bytes += block.len();
                println!("[consumer] block {received}: {} bytes", block.len());
            }
            Err(error) => {
                eprintln!("[consumer] stream failed: {error}");
                return;
            }
        }
    }

    println!("[consumer] {received} blocks, {} KiB total", bytes / 1024);
    assert_eq!(received, blocks as usize);
    assert_eq!(bytes, blocks as usize * BLOCK_SIZE);
}

#[ice_rpc::main(tokio)]
async fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("provider") | None => run_provider().await,
        Some("consumer") => run_consumer().await,
        Some(other) => {
            eprintln!("usage: observable-create-app [provider|consumer] (got {other})")
        }
    }
}
