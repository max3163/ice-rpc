//! Terminal subscription: adapts a pull-based stream to Rx-style callbacks.
//!
//! [`Observable::subscribe`](crate::Observable::subscribe) and
//! [`Observable::subscribe_all`](crate::Observable::subscribe_all) spawn a
//! **single** task that pulls the stream and pushes the events into an
//! [`Observer`]. This is the only operator that spawns; `for_each`,
//! `first_value` and `collect` stay purely pull-based.
//!
//! The mapping event → callback is 1:1: the observer receives the
//! [`ObservableError`] unchanged. [`Observer`] and [`ObserverFns`] are internal,
//! so the RxJS callbacks are reachable without naming a trait.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::{Event, ObservableError};

/// Push-based consumer of an observable (Rx `Observer`).
///
/// Internal seam between the subscription task and the callbacks:
/// [`Observer::next`] is called for every value, then exactly one of
/// [`Observer::error`] / [`Observer::complete`] terminates the subscription.
pub(crate) trait Observer<T, E>: Send + 'static {
    /// Receives a business value.
    fn next(&mut self, value: T);

    /// Receives a terminal error (business or technical).
    fn error(&mut self, error: ObservableError<E>);

    /// Receives the normal end of the stream.
    fn complete(&mut self);
}

/// Observer built from the three closures of
/// [`Observable::subscribe_all`](crate::Observable::subscribe_all).
pub(crate) struct ObserverFns<N, Er, C> {
    on_next: N,
    on_error: Er,
    on_complete: C,
}

impl<N, Er, C> ObserverFns<N, Er, C> {
    /// Creates an observer from its three callbacks.
    pub(crate) fn new(on_next: N, on_error: Er, on_complete: C) -> Self {
        Self {
            on_next,
            on_error,
            on_complete,
        }
    }
}

impl<N, Er, C, T, E> Observer<T, E> for ObserverFns<N, Er, C>
where
    N: FnMut(T) + Send + 'static,
    Er: FnMut(ObservableError<E>) + Send + 'static,
    C: FnMut() + Send + 'static,
{
    fn next(&mut self, value: T) {
        (self.on_next)(value)
    }

    fn error(&mut self, error: ObservableError<E>) {
        (self.on_error)(error)
    }

    fn complete(&mut self) {
        (self.on_complete)()
    }
}

/// A plain `FnMut(T)` can be used directly as a value-only observer (what
/// [`Observable::subscribe`](crate::Observable::subscribe) builds on).
impl<T, E, F> Observer<T, E> for F
where
    F: FnMut(T) + Send + 'static,
{
    fn next(&mut self, value: T) {
        self(value)
    }

    fn error(&mut self, _error: ObservableError<E>) {}

    fn complete(&mut self) {}
}

/// Handle of a running subscription.
///
/// Dropping it cancels the underlying task (Rx `unsubscribe`, silent: no
/// callback is invoked).
///
/// It is also a [`Future`]: awaiting it **joins** the subscription, resolving on
/// the first of a terminal event (`Complete`/`Error`), an explicit
/// [`unsubscribe`](Self::unsubscribe), or the drop of this handle. Awaiting
/// consumes the handle — it means "I am done with this subscription". Keep it
/// instead when something else must still be able to `unsubscribe` it.
///
/// ```rust,no_run
/// use ice_rpc_rx::{from, rt::block_on};
///
/// let sub = from::<i32, String, _>([1, 2, 3]).subscribe(|v| println!("{v}"));
/// block_on(sub); // join: resolves on Complete
/// ```
pub struct Subscription {
    cancel: crate::CancellationToken,
}

impl Subscription {
    pub(crate) fn new(cancel: crate::CancellationToken) -> Self {
        Self { cancel }
    }

    /// Cancels the subscription explicitly.
    pub fn unsubscribe(&self) {
        self.cancel.cancel();
    }
}

impl Future for Subscription {
    type Output = ();

    /// Delegates to
    /// [`CancellationToken::poll_cancelled`](crate::CancellationToken::poll_cancelled):
    /// the push task cancels the token when it returns, so a terminal event
    /// resolves this future exactly like an explicit unsubscribe.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.get_mut().cancel.poll_cancelled(cx)
    }
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription")
            .field("finished", &self.cancel.is_cancelled())
            .finish()
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Awaits the next event of a boxed, pinned stream.
pub(crate) async fn next_event<S, T, E>(stream: &mut Pin<Box<S>>) -> Option<Event<T, E>>
where
    S: futures_lite::Stream<Item = Event<T, E>>,
{
    futures_lite::future::poll_fn(|cx| futures_lite::Stream::poll_next(stream.as_mut(), cx)).await
}

/// Spawns the pushing task backing
/// [`subscribe`](crate::Observable::subscribe).
pub(crate) fn spawn_push<S, O, T, E>(stream: S, mut observer: O, cancel: crate::CancellationToken)
where
    S: futures_lite::Stream<Item = Event<T, E>> + Send + 'static,
    O: Observer<T, E>,
    T: Send + 'static,
    E: Send + 'static,
{
    let token = cancel.clone();
    crate::rt::spawn(async move {
        run_push(stream, &mut observer, &token).await;
        // Signal completion so a task awaiting the `Subscription` resolves.
        token.cancel();
    });
}

/// Pulls the stream and pushes each event into the observer.
async fn run_push<S, O, T, E>(stream: S, observer: &mut O, cancel: &crate::CancellationToken)
where
    S: futures_lite::Stream<Item = Event<T, E>>,
    O: Observer<T, E>,
    T: Send + 'static,
    E: Send + 'static,
{
    enum Push<T, E> {
        Event(Option<Event<T, E>>),
        Cancelled,
    }

    let mut stream = Box::pin(stream);
    loop {
        let outcome = futures_lite::future::race(
            async { Push::Event(next_event(&mut stream).await) },
            async {
                cancel.cancelled().await;
                Push::Cancelled
            },
        )
        .await;

        match outcome {
            Push::Cancelled => return,
            Push::Event(Some(Event::Next(v))) => observer.next(v),
            Push::Event(Some(Event::Complete)) => {
                observer.complete();
                return;
            }
            // A source that closes without a terminal is a failure, not a
            // completion: the observer must not mistake it for success.
            Push::Event(None) => {
                observer.error(crate::ObservableError::Technical(
                    crate::RpcError::TransportError("stream closed before completion".to_string()),
                ));
                return;
            }
            Push::Event(Some(Event::Error(e))) => {
                observer.error(e);
                return;
            }
        }
    }
}

#[cfg(all(test, not(feature = "tokio")))]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::{Event, ObservableError};

    /// Waits (bounded) for a condition set by the subscription task.
    fn wait_for(cond: impl Fn() -> bool) -> bool {
        for _ in 0..400 {
            if cond() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        cond()
    }

    #[test]
    fn subscribe_pushes_values_then_complete() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let done = Arc::new(AtomicBool::new(false));

        let seen_c = seen.clone();
        let done_c = done.clone();
        let stream: crate::Observable<i32, String> = crate::from([1, 2, 3]);
        let _sub = stream.subscribe_all(
            move |v| seen_c.lock().unwrap().push(v),
            |_e: ObservableError<String>| {},
            move || done_c.store(true, Ordering::SeqCst),
        );

        assert!(wait_for(|| done.load(Ordering::SeqCst)));
        assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);
    }

    #[test]
    fn subscribe_reports_technical_error() {
        let got: Arc<Mutex<Option<ObservableError<String>>>> = Arc::new(Mutex::new(None));
        let got_c = got.clone();

        let stream =
            crate::Observable::<i32, String>::from_technical_error(crate::RpcError::Timeout);
        let _sub = stream.subscribe_all(
            |_v| {},
            move |e: ObservableError<String>| *got_c.lock().unwrap() = Some(e),
            || {},
        );

        assert!(wait_for(|| got.lock().unwrap().is_some()));
        assert!(matches!(
            got.lock().unwrap().as_ref(),
            Some(ObservableError::Technical(crate::RpcError::Timeout))
        ));
    }

    #[test]
    fn subscribe_reports_business_error() {
        let got: Arc<Mutex<Option<ObservableError<String>>>> = Arc::new(Mutex::new(None));
        let got_c = got.clone();

        let stream: crate::Observable<i32, String> =
            crate::Observable::from_events([Event::Error(ObservableError::Business(
                "boom".into(),
            ))]);
        let _sub = stream.subscribe_all(
            |_v| {},
            move |e: ObservableError<String>| *got_c.lock().unwrap() = Some(e),
            || {},
        );

        assert!(wait_for(|| got.lock().unwrap().is_some()));
        assert!(matches!(
            got.lock().unwrap().as_ref(),
            Some(ObservableError::Business(e)) if e == "boom"
        ));
    }

    #[test]
    fn subscription_reports_an_abrupt_close_as_error() {
        let got: Arc<Mutex<Option<ObservableError<String>>>> = Arc::new(Mutex::new(None));
        let got_c = got.clone();

        // A value, then the `Sender` is dropped with no `Complete`.
        let (tx, rx) = crate::channel::<i32, String>(4);
        tx.try_send_next(1).expect("the channel has room");
        drop(tx);

        let _sub = rx.subscribe_all(
            |_v| {},
            move |e: ObservableError<String>| *got_c.lock().unwrap() = Some(e),
            || {},
        );

        assert!(wait_for(|| got.lock().unwrap().is_some()));
        assert!(matches!(
            got.lock().unwrap().as_ref(),
            Some(ObservableError::Technical(crate::RpcError::TransportError(
                _
            )))
        ));
    }

    #[test]
    fn subscription_drop_cancels_before_terminal() {
        let next_called = Arc::new(AtomicBool::new(false));
        let next_c = next_called.clone();

        // A channel-backed stream that never emits: the task parks on the pull.
        let (tx, rx) = crate::channel::<i32, String>(1);
        let sub = rx.subscribe(move |_v| next_c.store(true, Ordering::SeqCst));

        // Dropping cancels silently: no callback, no panic.
        drop(sub);
        std::thread::sleep(Duration::from_millis(50));
        assert!(!next_called.load(Ordering::SeqCst));

        drop(tx);
    }

    #[test]
    fn subscription_await_resolves_on_complete() {
        let stream: crate::Observable<i32, String> = crate::of(1);
        let sub = stream.subscribe(|_v| {});

        // The push task cancels its token on return, so the handle also resolves on
        // a terminal event.
        pollster::block_on(sub);
    }

    #[test]
    fn for_each_runs_to_completion() {
        let sum = Arc::new(AtomicI32::new(0));
        let sum_c = sum.clone();
        let stream: crate::Observable<i32, String> = crate::from([1, 2, 3]);

        let result = pollster::block_on(stream.for_each(move |v| {
            sum_c.fetch_add(v, Ordering::SeqCst);
        }));

        assert!(result.is_ok());
        assert_eq!(sum.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn for_each_returns_business_error() {
        let stream: crate::Observable<i32, String> = crate::Observable::from_events([
            Event::Next(1),
            Event::Error(ObservableError::Business("boom".into())),
        ]);

        let err = pollster::block_on(stream.for_each(|_v| {})).unwrap_err();
        assert!(matches!(err, ObservableError::Business(e) if e == "boom"));
    }
}
