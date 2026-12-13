//! The provider-side native handler, written once for every service.
//!
//! `#[service]` used to emit this body inside the closure of **every** method:
//! the call context, the request decoding, the two decode-failure paths, the
//! scope around the polling task and the stream of responses. Only the decode
//! closure and the method call vary per method. Passing them as closures keeps
//! one copy of the handler per binary and turns each generated registration into
//! a call — the same shape [`json_host`](super::json_host) uses for the JSON
//! host.
//!
//! The decode stays synchronous, before the future is built: the payload is
//! borrowed from the received sample, and the future is `'static`.
//!
//! # Interceptors
//!
//! When a server interceptor is installed ([`crate::interceptor`]), its `before`
//! runs here, **before the payload is decoded**, and a refusal is answered as a
//! bare [`RpcError`] without decoding. Its `after` runs once when the served
//! stream ends — or when the task is dropped — through a small counting emitter.
//! With no interceptor the mechanism is a single branch and the emitter is not
//! wrapped.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use super::WireEncode;
use super::bridge::{
    BoxResponseFuture, DecodeFailure, OwnedEmitter, ResponseEmitter, observable_to_responses,
    reject_undecodable, reject_undecodable_oneway, reject_with,
};
use crate::Observable;
use crate::interceptor::{self, CallInfo, CallOutcome, Interceptor};
use crate::types::{
    CallContext, EventKind, RpcHeader, WireEvent, call_scoped, call_scoped_untraced,
};

/// A request that passed the interceptor and decoded, ready to be served.
struct Prepared<Req> {
    ctx: CallContext,
    request: Req,
    emitter: OwnedEmitter,
    guard: Option<AfterGuard>,
}

/// Runs the interceptor `before`, then decodes.
///
/// A rejection — from the interceptor or from the decoder — comes back as the
/// already-built response future, so the call is answered without ever invoking
/// the method.
fn prepare<Req, D>(
    service: &'static str,
    method: &'static str,
    header: &RpcHeader,
    payload: &[u8],
    emitter: OwnedEmitter,
    decode: D,
) -> Result<Prepared<Req>, BoxResponseFuture>
where
    D: FnOnce(&[u8]) -> Result<Req, DecodeFailure>,
{
    let info = CallInfo::server(service, method, header);
    let interceptor = interceptor::server().cloned();
    if let Some(interceptor) = &interceptor
        && let Err(error) = interceptor.before(&info)
    {
        interceptor.after(&info, &CallOutcome { ok: false });
        return Err(reject_with(service, method, error, emitter));
    }

    let request = match decode(payload) {
        Ok(request) => request,
        Err(failure) => {
            // The hook accepted the call; the decode failed. Report the end once,
            // so a `before` is never left without its matching `after`.
            if let Some(interceptor) = &interceptor {
                interceptor.after(&info, &CallOutcome { ok: false });
            }
            return Err(reject_undecodable(service, method, failure, emitter));
        }
    };

    Ok(Prepared {
        ctx: CallContext::new(header, service, method),
        request,
        emitter,
        guard: interceptor.map(|interceptor| AfterGuard::new(interceptor, info)),
    })
}

/// Serves one request/response call.
///
/// `decode` turns the received payload into the method's arguments, and `call`
/// invokes the implementation. Every other step — context, interceptor, scope,
/// failure reporting and response framing — lives here, once per binary.
pub fn native_handler<Req, Ok, Err, D, F, Fut>(
    service: &'static str,
    method: &'static str,
    header: RpcHeader,
    payload: &[u8],
    emitter: OwnedEmitter,
    decode: D,
    call: F,
) -> BoxResponseFuture
where
    Req: Send + 'static,
    D: FnOnce(&[u8]) -> Result<Req, DecodeFailure>,
    F: FnOnce(Req) -> Fut + Send + 'static,
    Fut: Future<Output = Observable<Ok, Err>> + Send + 'static,
    Ok: Send + 'static,
    Err: Send + 'static,
    WireEvent<Ok, Err>: WireEncode,
{
    match prepare(service, method, &header, payload, emitter, decode) {
        Err(rejection) => rejection,
        Ok(Prepared {
            ctx,
            request,
            emitter,
            guard,
        }) => call_scoped(ctx, native_body(emitter, request, call, guard)),
    }
}

/// The [`native_handler`] of a service declared `#[service(..., no_tracing)]`.
pub fn native_handler_untraced<Req, Ok, Err, D, F, Fut>(
    service: &'static str,
    method: &'static str,
    header: RpcHeader,
    payload: &[u8],
    emitter: OwnedEmitter,
    decode: D,
    call: F,
) -> BoxResponseFuture
where
    Req: Send + 'static,
    D: FnOnce(&[u8]) -> Result<Req, DecodeFailure>,
    F: FnOnce(Req) -> Fut + Send + 'static,
    Fut: Future<Output = Observable<Ok, Err>> + Send + 'static,
    Ok: Send + 'static,
    Err: Send + 'static,
    WireEvent<Ok, Err>: WireEncode,
{
    match prepare(service, method, &header, payload, emitter, decode) {
        Err(rejection) => rejection,
        Ok(Prepared {
            ctx,
            request,
            emitter,
            guard,
        }) => call_scoped_untraced(ctx, native_body(emitter, request, call, guard)),
    }
}

/// The body both request/response entry points share.
async fn native_body<Req, Ok, Err, F, Fut>(
    emitter: OwnedEmitter,
    request: Req,
    call: F,
    guard: Option<AfterGuard>,
) where
    Req: Send + 'static,
    F: FnOnce(Req) -> Fut + Send + 'static,
    Fut: Future<Output = Observable<Ok, Err>> + Send + 'static,
    Ok: Send + 'static,
    Err: Send + 'static,
    WireEvent<Ok, Err>: WireEncode,
{
    let mut emitter = emitter;
    let stream = call(request).await;
    match guard {
        Some(guard) => {
            {
                let mut counting = CountingEmitter {
                    inner: &mut *emitter,
                    samples: &guard.samples,
                    ok: &guard.ok,
                };
                observable_to_responses(stream, &mut counting).await;
            }
            // `guard` drops here (or on cancellation), running `after` exactly once.
            drop(guard);
        }
        // No interceptor: the emitter is driven directly, as before.
        None => observable_to_responses(stream, &mut *emitter).await,
    }
}

/// Serves one **one-way** call.
///
/// Nothing is published, by contract: the notification is executed and its
/// result dropped. The emitter is not part of the signature — the transport
/// drops it with the generated closure.
pub fn native_oneway_handler<Req, D, F, Fut>(
    service: &'static str,
    method: &'static str,
    header: RpcHeader,
    payload: &[u8],
    decode: D,
    call: F,
) -> BoxResponseFuture
where
    Req: Send + 'static,
    D: FnOnce(&[u8]) -> Result<Req, DecodeFailure>,
    F: FnOnce(Req) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    match prepare_oneway(service, method, &header, payload, decode) {
        Err(rejection) => rejection,
        Ok((ctx, request, guard)) => call_scoped(ctx, serve_oneway(request, call, guard)),
    }
}

/// The [`native_oneway_handler`] of a service declared
/// `#[service(..., no_tracing)]`.
pub fn native_oneway_handler_untraced<Req, D, F, Fut>(
    service: &'static str,
    method: &'static str,
    header: RpcHeader,
    payload: &[u8],
    decode: D,
    call: F,
) -> BoxResponseFuture
where
    Req: Send + 'static,
    D: FnOnce(&[u8]) -> Result<Req, DecodeFailure>,
    F: FnOnce(Req) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    match prepare_oneway(service, method, &header, payload, decode) {
        Err(rejection) => rejection,
        Ok((ctx, request, guard)) => call_scoped_untraced(ctx, serve_oneway(request, call, guard)),
    }
}

/// Runs the interceptor `before` for a one-way call, then decodes.
fn prepare_oneway<Req, D>(
    service: &'static str,
    method: &'static str,
    header: &RpcHeader,
    payload: &[u8],
    decode: D,
) -> Result<(CallContext, Req, Option<AfterGuard>), BoxResponseFuture>
where
    D: FnOnce(&[u8]) -> Result<Req, DecodeFailure>,
{
    let info = CallInfo::server(service, method, header);
    let interceptor = interceptor::server().cloned();
    if let Some(interceptor) = &interceptor
        && let Err(error) = interceptor.before(&info)
    {
        interceptor.after(&info, &CallOutcome { ok: false });
        // One-way: there is no caller waiting for an answer, so the refusal is
        // logged and the notification dropped.
        log::warn!("[interceptor] '{service}::{method}' rejected one-way call: {error}");
        return Err(Box::pin(async {}));
    }

    let request = match decode(payload) {
        Ok(request) => request,
        Err(failure) => {
            if let Some(interceptor) = &interceptor {
                interceptor.after(&info, &CallOutcome { ok: false });
            }
            return Err(reject_undecodable_oneway(service, method, failure));
        }
    };

    Ok((
        CallContext::new(header, service, method),
        request,
        interceptor.map(|interceptor| AfterGuard::new(interceptor, info)),
    ))
}

/// Runs one one-way handler and marks the call successful when it returns.
async fn serve_oneway<Req, F, Fut>(request: Req, call: F, guard: Option<AfterGuard>)
where
    F: FnOnce(Req) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    call(request).await;
    if let Some(guard) = &guard {
        guard.ok.store(true, Ordering::Relaxed);
    }
    // `guard` drops here (or on cancellation), running `after` exactly once.
}

/// Fires the interceptor's `after` once, when the served call ends or is dropped.
struct AfterGuard {
    interceptor: std::sync::Arc<dyn Interceptor>,
    info: CallInfo,
    /// Response samples emitted so far (counted only while a guard exists).
    samples: AtomicU32,
    /// Whether the call finished successfully.
    ok: AtomicBool,
}

impl AfterGuard {
    fn new(interceptor: std::sync::Arc<dyn Interceptor>, info: CallInfo) -> Self {
        Self {
            interceptor,
            info,
            samples: AtomicU32::new(0),
            ok: AtomicBool::new(false),
        }
    }
}

impl Drop for AfterGuard {
    fn drop(&mut self) {
        self.interceptor.after(
            &self.info,
            &CallOutcome {
                ok: self.ok.load(Ordering::Relaxed),
            },
        );
    }
}

/// An emitter that records the outcome of the samples it forwards.
struct CountingEmitter<'a> {
    inner: &'a mut (dyn ResponseEmitter + Send),
    samples: &'a AtomicU32,
    ok: &'a AtomicBool,
}

impl ResponseEmitter for CountingEmitter<'_> {
    fn emit(&mut self, kind: EventKind, payload: &[u8]) -> bool {
        match kind {
            EventKind::Next => {
                self.samples.fetch_add(1, Ordering::Relaxed);
            }
            EventKind::Complete => self.ok.store(true, Ordering::Relaxed),
            EventKind::Error | EventKind::RpcError => self.ok.store(false, Ordering::Relaxed),
            EventKind::Request | EventKind::Cancel => {}
        }
        self.inner.emit(kind, payload)
    }
}

#[cfg(test)]
mod tests;
