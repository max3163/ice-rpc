//! The event vocabulary of a stream, and its producer side.
//!
//! [`Event`] is what a consumer observes, [`ObservableError`] is the single
//! error type it may carry, and [`Sender`] is the producer side of a local
//! channel. Nothing here knows about the wire: framing and serialization belong
//! to the transport, which converts these events to its own representation.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::RpcError;

/// The single error type of the whole streaming API.
///
/// Follows the Rx pattern: a single `error` channel whose payload distinguishes
/// a **business** error (authored by the service) from a **technical** one
/// (raised by the framework/transport). [`ObservableError::Empty`] is a
/// pull-side artefact and never travels over the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObservableError<E> {
    /// Business error emitted by the service.
    Business(E),
    /// Technical RPC error (transport, discovery, protocol, ...).
    Technical(RpcError),
    /// The stream ended without emitting any value.
    Empty,
}

impl<E> ObservableError<E> {
    /// Returns `true` when this is a technical error.
    #[inline]
    pub fn is_technical(&self) -> bool {
        matches!(self, ObservableError::Technical(_))
    }

    /// Returns `true` when this is a business error.
    #[inline]
    pub fn is_business(&self) -> bool {
        matches!(self, ObservableError::Business(_))
    }

    /// Returns the inner business error, if any.
    #[inline]
    pub fn as_business(&self) -> Option<&E> {
        match self {
            ObservableError::Business(e) => Some(e),
            ObservableError::Technical(_) | ObservableError::Empty => None,
        }
    }

    /// Returns the inner technical error, if any.
    #[inline]
    pub fn as_technical(&self) -> Option<&RpcError> {
        match self {
            ObservableError::Technical(e) => Some(e),
            ObservableError::Business(_) | ObservableError::Empty => None,
        }
    }
}

impl<E: std::fmt::Display> std::fmt::Display for ObservableError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ObservableError::Business(e) => write!(f, "{e}"),
            ObservableError::Technical(e) => write!(f, "{e}"),
            ObservableError::Empty => write!(f, "stream ended without a value"),
        }
    }
}

impl<E: std::fmt::Debug + std::fmt::Display> std::error::Error for ObservableError<E> {}

/// Event emitted by a stream, as observed by consumers.
///
/// This is the user-facing event type: a single `Error` variant carries both
/// business and technical failures ([`ObservableError`]). Whatever single-sample
/// optimization a source applies internally is normalized away before a consumer
/// sees it (see [`Observable::recv`](crate::Observable::recv)).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event<T, E> {
    /// Intermediate business value.
    Next(T),
    /// Normal end of the stream.
    Complete,
    /// Terminal error (business or technical).
    Error(ObservableError<E>),
}

impl<T, E> Event<T, E> {
    /// Returns `true` if this event terminates the stream.
    #[inline]
    pub fn is_terminal(&self) -> bool {
        matches!(self, Event::Complete | Event::Error(_))
    }
}

/// Producer-side sender of stream events.
///
/// Producers emit through the ergonomic methods [`Sender::send_next`],
/// [`Sender::send_complete`], [`Sender::send_complete_with`] and
/// [`Sender::send_error`]. [`Sender::send_event`] is a passthrough used by the
/// transport relays to forward any [`Event`], including technical errors.
///
/// The channel carries [`Event`]s, not wire samples: the wire vocabulary belongs
/// to the transport, which is the only layer that frames a sample, stamps its
/// `EventKind` and serializes it. The single-sample optimization is preserved
/// across that boundary by [`Sender::send_complete_with`], which enqueues
/// `Next(value)` then `Complete`: the transport bridge folds the pair back into
/// one `CompleteWith` sample.
pub struct Sender<T, E> {
    /// Shared with `channel` in [`super::stream`].
    pub(crate) inner: async_channel::Sender<Event<T, E>>,
}

impl<T, E> Clone for Sender<T, E> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T, E> Sender<T, E> {
    /// Sends a business value.
    #[inline]
    pub async fn send_next(&self, value: T) -> Result<(), async_channel::SendError<Event<T, E>>> {
        self.inner.send(Event::Next(value)).await
    }

    /// Sends a normal end of stream.
    #[inline]
    pub async fn send_complete(&self) -> Result<(), async_channel::SendError<Event<T, E>>> {
        self.inner.send(Event::Complete).await
    }

    /// Sends a single terminal value (producer shortcut, one wire sample).
    ///
    /// Enqueues `Next(value)` then `Complete`. The pair travels as two channel
    /// events and is folded back into a single wire sample by the transport
    /// bridge, so the sample a subscriber receives is unchanged. A caller that
    /// uses this on a **bounded** channel must leave room for two events.
    #[inline]
    pub async fn send_complete_with(
        &self,
        value: T,
    ) -> Result<(), async_channel::SendError<Event<T, E>>> {
        self.inner.send(Event::Next(value)).await?;
        self.inner.send(Event::Complete).await
    }

    /// Sends a business error.
    #[inline]
    pub async fn send_error(&self, err: E) -> Result<(), async_channel::SendError<Event<T, E>>> {
        self.inner
            .send(Event::Error(ObservableError::Business(err)))
            .await
    }

    /// Forwards any consumer [`Event`] (transport/relay passthrough).
    ///
    /// The only way a technical error transits.
    #[inline]
    pub async fn send_event(
        &self,
        event: Event<T, E>,
    ) -> Result<(), async_channel::SendError<Event<T, E>>> {
        self.inner.send(event).await
    }

    /// Non-blocking variant of [`Sender::send_next`].
    #[inline]
    pub fn try_send_next(&self, value: T) -> Result<(), async_channel::TrySendError<Event<T, E>>> {
        self.inner.try_send(Event::Next(value))
    }

    /// Non-blocking variant of [`Sender::send_complete`].
    #[inline]
    pub fn try_send_complete(&self) -> Result<(), async_channel::TrySendError<Event<T, E>>> {
        self.inner.try_send(Event::Complete)
    }

    /// Non-blocking variant of [`Sender::send_complete_with`].
    ///
    /// Both events go through the same non-blocking send, so a channel with room
    /// for one event only leaves a `Next` queued when the `Complete` is rejected:
    /// a caller that swallows that error hands its consumer an unterminated
    /// stream. Treat any failure here as fatal for the response.
    #[inline]
    pub fn try_send_complete_with(
        &self,
        value: T,
    ) -> Result<(), async_channel::TrySendError<Event<T, E>>> {
        self.inner.try_send(Event::Next(value))?;
        self.inner.try_send(Event::Complete)
    }

    /// Non-blocking variant of [`Sender::send_error`].
    #[inline]
    pub fn try_send_error(&self, err: E) -> Result<(), async_channel::TrySendError<Event<T, E>>> {
        self.inner
            .try_send(Event::Error(ObservableError::Business(err)))
    }

    /// Non-blocking variant of [`Sender::send_event`].
    #[inline]
    pub fn try_send_event(
        &self,
        event: Event<T, E>,
    ) -> Result<(), async_channel::TrySendError<Event<T, E>>> {
        self.inner.try_send(event)
    }

    /// Returns `true` once the receiving end is gone.
    ///
    /// A multicast relay uses it to drop the subscribers that stopped
    /// listening, instead of keeping a sender that can deliver nothing. Gated
    /// behind `operators`: only the `Subject` relay calls it.
    #[cfg(feature = "operators")]
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

/// High-level producer handle passed to
/// [`Observable::create`](crate::Observable::create).
///
/// `Subscriber` is the RxJS-shaped view of a [`Sender`]: [`next`](Self::next),
/// [`complete`](Self::complete) and [`error`](Self::error) match the three
/// methods of an RxJS `Subscriber`. It tracks its terminal event so a producer
/// that returns without ending the stream still produces exactly one
/// `Complete`.
///
/// Cloning shares the terminal flag with the original: a clone that completes
/// ends the stream for every clone.
pub struct Subscriber<T, E> {
    sender: Sender<T, E>,
    terminated: Arc<AtomicBool>,
}

impl<T, E> Subscriber<T, E> {
    /// Builds a subscriber from its low-level sender and the shared terminal
    /// flag.
    pub(crate) fn new(sender: Sender<T, E>, terminated: Arc<AtomicBool>) -> Self {
        Self { sender, terminated }
    }

    /// Pushes one business value.
    ///
    /// Returns `Err` when the consumer is gone or the stream is already
    /// terminated; the value is then returned in the error.
    pub async fn next(&self, value: T) -> Result<(), async_channel::SendError<Event<T, E>>> {
        if self.terminated.load(Ordering::SeqCst) {
            return Err(async_channel::SendError(Event::Next(value)));
        }
        self.sender.send_next(value).await
    }

    /// Ends the stream normally.
    ///
    /// Idempotent: only the first terminal event is sent.
    pub async fn complete(&self) -> Result<(), async_channel::SendError<Event<T, E>>> {
        if self.terminated.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.sender.send_complete().await
    }

    /// Ends the stream with a business error.
    ///
    /// Idempotent: only the first terminal event is sent.
    pub async fn error(&self, error: E) -> Result<(), async_channel::SendError<Event<T, E>>> {
        if self.terminated.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.sender.send_error(error).await
    }

    /// Forwards a complete [`Event`], technical errors included.
    ///
    /// A terminal event marks the subscriber as terminated; an event emitted
    /// after that is rejected.
    pub async fn event(
        &self,
        event: Event<T, E>,
    ) -> Result<(), async_channel::SendError<Event<T, E>>> {
        if event.is_terminal() {
            if self.terminated.swap(true, Ordering::SeqCst) {
                return Ok(());
            }
        } else if self.terminated.load(Ordering::SeqCst) {
            return Err(async_channel::SendError(event));
        }
        self.sender.send_event(event).await
    }

    /// Returns `true` once the consumer is gone.
    pub fn is_closed(&self) -> bool {
        self.sender.inner.is_closed()
    }

    /// Returns the low-level [`Sender`], for producers that need the
    /// non-blocking or wire-event variants.
    pub fn sender(&self) -> &Sender<T, E> {
        &self.sender
    }
}

impl<T, E> Clone for Subscriber<T, E> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            terminated: Arc::clone(&self.terminated),
        }
    }
}

impl<T, E> std::fmt::Debug for Subscriber<T, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscriber")
            .field("terminated", &self.terminated.load(Ordering::Relaxed))
            .field("closed", &self.is_closed())
            .finish()
    }
}
