// paho-mqtt/src/token.rs
//
// This file is part of the Eclipse Paho MQTT Rust Client library.
//

/*******************************************************************************
 * Copyright (c) 2018-2026 Frank Pagliughi <fpagliughi@mindspring.com>
 *
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v2.0
 * and Eclipse Distribution License v1.0 which accompany this distribution.
 *
 * The Eclipse Public License is available at
 *    http://www.eclipse.org/legal/epl-v20.html
 * and the Eclipse Distribution License is available at
 *   http://www.eclipse.org/org/documents/edl-v10.php.
 *
 * Contributors:
 *    Frank Pagliughi - initial implementation and documentation
 *******************************************************************************/

//! The Token module for the Paho MQTT Rust client library.
//!
//! Asynchronous operations return a `Token<T>` that is a type of future. It
//! can be used to determine if an operation has completed, block and wait
//! for the operation to complete, and obtain the final result.
//!
//! Tokens are _eagerly started_: the underlying MQTT operation begins at the
//! point the `AsyncClient` method is called, not when the token is `.await`-ed.
//! Both `.await` (async) and `.wait()` / `.wait_for(dur)` (blocking) work on
//! the same token.
//!
//! ```no_run
//! use paho_mqtt as mqtt;
//!
//! # #[cfg(any(feature = "tokio", feature = "smol"))]
//! # async fn run() -> mqtt::Result<()> {
//! let cli = mqtt::AsyncClient::new("mqtt://localhost:1883").unwrap();
//!
//! // Start the async operation and get a typed token.
//! let tok = cli.connect(mqtt::ConnectOptions::new());
//!
//! // ...do other work...
//!
//! // Wait for the connection to complete.
//! let rsp: mqtt::ConnectResponse = tok.await?;
//! # Ok(())
//! # }
//! ```

use crate::{
    Error, Result,
    responses::{ConnectResponse, PublishResponse, SubscribeResponse, UnsubscribeResponse},
};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Condvar, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

/////////////////////////////////////////////////////////////////////////////
// FutureData — shared state for the Token

/// Typed shared state for a [`Token`].
struct FutureData<T> {
    /// The outcome, once known. It stays here for the life of the token so
    /// that every clone, and every call to `try_wait`, observes it.
    result: Option<Result<T>>,
    /// Wakers of every task currently waiting on this token or a clone of it.
    wakers: Vec<Waker>,
    /// The number of threads blocked in [`Token::wait`] or
    /// [`Token::wait_for`] on this token or a clone of it. The completer
    /// signals the condition variable only when this is above zero: a
    /// notify costs a syscall even with nobody waiting, and most tokens
    /// (QoS 0, pipelined, `.await`-ed) never have a blocked thread.
    blocked: u32,
}

impl<T> Default for FutureData<T> {
    fn default() -> Self {
        Self {
            result: None,
            wakers: Vec::new(),
            blocked: 0,
        }
    }
}

impl<T> FutureData<T> {
    /// Registers `waker` unless an equivalent one is already registered.
    fn register(&mut self, waker: &Waker) {
        if !self.wakers.iter().any(|w| w.will_wake(waker)) {
            self.wakers.push(waker.clone());
        }
    }
}

/// What a [`Token`], its clones and its [`Completer`] share.
///
/// Tasks awaiting the token register wakers in the data; threads blocked in
/// [`Token::wait`] or [`Token::wait_for`] sleep on the condition variable.
/// A blocking wait therefore needs no executor and no timer thread: the
/// thread completing the token wakes the waiter directly.
struct Shared<T> {
    data: Mutex<FutureData<T>>,
    cv: Condvar,
    /// For an orphan from [`Completer::orphan_logged`], what the operation
    /// is, for the log line that reports its outcome in place of a token.
    /// Kept here rather than in the `Completer`, which every operation
    /// carries and moves about, so that it costs the others nothing.
    note: Option<Box<str>>,
}

impl<T> Shared<T> {
    fn new(data: FutureData<T>) -> Arc<Self> {
        Arc::new(Self {
            data: Mutex::new(data),
            cv: Condvar::new(),
            note: None,
        })
    }

    /// Resolves with `result`, unless already resolved, and wakes every
    /// waiter of either kind.
    ///
    /// No wakeup can be lost: a blocking waiter counts itself in
    /// `blocked` and checks `result` under the lock, and the condition
    /// variable releases the lock and sleeps as one step, while this sets
    /// `result` and reads `blocked` under the same lock. The tasks are
    /// woken after unlocking, so one that is polled at once on another
    /// thread does not contend for the lock, and a waker that polls inline
    /// cannot deadlock on it.
    fn complete(&self, result: Result<T>) {
        let (wakers, notify) = {
            let mut data = self.data.lock().unwrap();
            if data.result.is_some() {
                return;
            }
            data.result = Some(result);
            (std::mem::take(&mut data.wakers), data.blocked > 0)
        };
        if notify {
            self.cv.notify_all();
        }
        for w in wakers {
            w.wake();
        }
    }
}

/////////////////////////////////////////////////////////////////////////////
// Completer<T>

/// Completes a [`Token`] with the operation result.
///
/// Created by [`Token::new`]. The runtime holds the `Completer` and the
/// caller holds the matching [`Token`]. Dropping a `Completer` without
/// calling [`Completer::complete`] resolves the paired token with
/// [`Error::Disconnected`].
pub(crate) struct Completer<T: 'static + Send> {
    /// `None` once [`complete`](Self::complete) has run, so `Drop` knows the
    /// token is already resolved.
    inner: Option<Arc<Shared<T>>>,
}

impl<T: 'static + Send> Completer<T> {
    /// Creates a standalone completer with no paired [`Token`].
    ///
    /// Use when an operation needs to drive ACK-based cleanup (e.g. removing a
    /// persistence entry) but no caller is waiting on the result.  When
    /// [`complete`](Self::complete) is called the shared state is freed
    /// immediately; if dropped without completing it resolves to
    /// [`Error::Disconnected`] and the shared state is freed then. The
    /// client itself uses [`orphan_logged`](Self::orphan_logged), so that
    /// the outcome is not lost.
    #[cfg(test)]
    pub(crate) fn orphan() -> Self {
        Self {
            inner: Some(Shared::new(FutureData::default())),
        }
    }

    /// An orphan whose outcome goes to the log, for an operation nobody
    /// holds a token for but whose fate the application may want to know:
    /// a message restored from the persistence store, say. `what` names
    /// it, as the subject of the log line.
    ///
    /// Success is logged at debug level, and so is
    /// [`Error::Disconnected`], which is what an operation still pending
    /// when the client stops ends with; anything else is a warning.
    pub(crate) fn orphan_logged(what: String) -> Self {
        Self {
            inner: Some(Arc::new(Shared {
                data: Mutex::new(FutureData::default()),
                cv: Condvar::new(),
                note: Some(what.into()),
            })),
        }
    }

    /// Resolves the paired [`Token`] with `result`.
    pub(crate) fn complete(mut self, result: Result<T>) {
        if let Some(inner) = self.inner.take() {
            log_outcome(&inner, &result);
            inner.complete(result);
        }
    }
}

/// Logs `result` for an orphan made by [`Completer::orphan_logged`]; does
/// nothing for any other operation.
fn log_outcome<T>(shared: &Shared<T>, result: &Result<T>) {
    if let Some(what) = &shared.note {
        match result {
            Ok(_) => log::debug!("{what}: done"),
            Err(Error::Disconnected) => log::debug!("{what}: not finished when the client stopped"),
            Err(e) => log::warn!("{what}: failed: {e}"),
        }
    }
}

impl<T: 'static + Send> Drop for Completer<T> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            let result = Err(Error::Disconnected);
            log_outcome(&inner, &result);
            inner.complete(result);
        }
    }
}

/////////////////////////////////////////////////////////////////////////////
// Token<T>

/// A `Token<T>` is a future that tracks an in-progress asynchronous MQTT
/// operation and resolves to `Result<T>` on completion.
///
/// Tokens are _eagerly started_: the operation begins when the `AsyncClient`
/// method is called, not when the token is polled or `.await`-ed.
///
/// A token may be cloned; every clone refers to the same operation and every
/// one of them resolves with (a clone of) the same result. The result is
/// retained, so [`try_wait`](Self::try_wait) can be called repeatedly and a
/// token can be `.await`-ed after it has already completed.
pub struct Token<T: 'static + Send> {
    inner: Arc<Shared<T>>,
}

impl<T: 'static + Send> Token<T> {
    /// Creates a pending token and its paired [`Completer`].
    ///
    /// The runtime holds the `Completer`; the caller receives the `Token`.
    pub(crate) fn new() -> (Self, Completer<T>) {
        let inner = Shared::new(FutureData::default());
        let tok = Self {
            inner: inner.clone(),
        };
        let comp = Completer { inner: Some(inner) };
        (tok, comp)
    }

    /// Creates a token already resolved with an error.
    pub(crate) fn from_err(err: Error) -> Self {
        let inner = Shared::new(FutureData {
            result: Some(Err(err)),
            ..FutureData::default()
        });
        Self { inner }
    }
}

impl<T: 'static + Send + Clone> Token<T> {
    /// Blocks the caller until the asynchronous operation completes.
    ///
    /// The thread sleeps on a condition variable that the completing side
    /// signals, so no executor or timer is involved.
    pub fn wait(self) -> Result<T> {
        let mut data = self.inner.data.lock().unwrap();
        data.blocked += 1;
        let mut data = self
            .inner
            .cv
            .wait_while(data, |d| d.result.is_none())
            .unwrap();
        data.blocked -= 1;
        data.result.clone().unwrap_or(Err(Error::Disconnected))
    }

    /// Non-blocking check — returns `Some(result)` if complete, `None` if
    /// still pending. Does not consume the result: a later `wait()` or
    /// `.await` returns it again.
    pub fn try_wait(&mut self) -> Option<Result<T>> {
        self.inner.data.lock().unwrap().result.clone()
    }
    /// Blocks the caller for at most `dur`, returning `Err(Error::Timeout)`
    /// if the operation does not complete in time.
    pub fn wait_for(self, dur: Duration) -> Result<T> {
        let mut data = self.inner.data.lock().unwrap();
        data.blocked += 1;
        let (mut data, _) = self
            .inner
            .cv
            .wait_timeout_while(data, dur, |d| d.result.is_none())
            .unwrap();
        data.blocked -= 1;
        data.result.clone().unwrap_or(Err(Error::Timeout))
    }
}

impl<T: 'static + Send> Clone for Token<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: 'static + Send + Clone> Future for Token<T> {
    type Output = Result<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut data = self.inner.data.lock().unwrap();
        match &data.result {
            Some(r) => Poll::Ready(r.clone()),
            None => {
                data.register(cx.waker());
                Poll::Pending
            }
        }
    }
}

/////////////////////////////////////////////////////////////////////////////
// Type aliases

/// A token for a connect operation — resolves to [`ConnectResponse`].
pub type ConnectToken = Token<ConnectResponse>;

/// A token for a publish (delivery) operation — resolves to [`PublishResponse`].
pub type DeliveryToken = Token<PublishResponse>;

/// A token for a single-topic subscribe — resolves to [`SubscribeResponse`].
pub type SubscribeToken = Token<SubscribeResponse>;

/// A token for a multi-topic subscribe — resolves to [`SubscribeResponse`].
pub type SubscribeManyToken = Token<SubscribeResponse>;

/// A token for a single-topic unsubscribe — resolves to [`UnsubscribeResponse`].
pub type UnsubscribeToken = Token<UnsubscribeResponse>;

/// A token for a multi-topic unsubscribe — resolves to [`UnsubscribeResponse`].
pub type UnsubscribeManyToken = Token<UnsubscribeResponse>;

/////////////////////////////////////////////////////////////////////////////
// From<Error> conversions

impl<T: 'static + Send> From<Error> for Token<T> {
    fn from(err: Error) -> Self {
        Token::from_err(err)
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_pending() {
        let (tok, _comp) = ConnectToken::new();
        assert!(tok.inner.data.lock().unwrap().result.is_none());
    }

    #[test]
    fn test_completer_complete() {
        let (tok, comp) = ConnectToken::new();
        comp.complete(Ok(ConnectResponse::default()));
        let res = tok.wait();
        assert!(res.is_ok());
    }

    #[test]
    fn test_completer_complete_err() {
        let (tok, comp) = ConnectToken::new();
        comp.complete(Err(Error::Timeout));
        let res = tok.wait();
        assert!(matches!(res, Err(Error::Timeout)));
    }

    #[test]
    fn test_completer_drop_resolves_disconnected() {
        let (tok, comp) = ConnectToken::new();
        drop(comp);
        let res = tok.wait();
        assert!(matches!(res, Err(Error::Disconnected)));
    }

    #[test]
    fn test_from_err() {
        let tok = ConnectToken::from_err(Error::Timeout);
        let res = tok.wait();
        assert!(matches!(res, Err(Error::Timeout)));
    }

    #[test]
    fn test_token_send() {
        use std::thread;

        let (tok, comp) = ConnectToken::new();

        let thr = thread::spawn(move || tok.wait());

        comp.complete(Ok(ConnectResponse::default()));
        let res = thr.join().unwrap();
        assert!(res.is_ok());
    }

    #[test]
    fn test_try_wait() {
        let (mut tok, comp) = ConnectToken::new();
        comp.complete(Err(Error::Timeout));
        match tok.try_wait() {
            Some(Err(Error::Timeout)) => {}
            other => panic!("unexpected: {:?}", other),
        }

        let (mut tok, _comp) = ConnectToken::new();
        if tok.try_wait().is_some() {
            panic!("should be pending");
        }
    }

    /// Every clone of a token resolves with the same result, and the result
    /// survives being observed.
    #[test]
    fn test_clones_all_observe_the_result() {
        let (tok, comp) = ConnectToken::new();
        let tok2 = tok.clone();
        let mut tok3 = tok.clone();
        comp.complete(Ok(ConnectResponse {
            server_uri: "tcp://x".into(),
            ..ConnectResponse::default()
        }));
        assert_eq!(tok.wait().unwrap().server_uri, "tcp://x");
        assert_eq!(tok2.wait().unwrap().server_uri, "tcp://x");
        assert_eq!(tok3.try_wait().unwrap().unwrap().server_uri, "tcp://x");
        // try_wait does not consume: a second call and a final wait both work.
        assert!(tok3.try_wait().is_some());
        assert_eq!(tok3.wait().unwrap().server_uri, "tcp://x");
    }

    /// Two tasks waiting on clones of one token are both woken on completion.
    #[test]
    fn test_clones_waiting_concurrently_are_both_woken() {
        use std::thread;
        let (tok, comp) = ConnectToken::new();
        let tok2 = tok.clone();
        let a = thread::spawn(move || tok.wait());
        let b = thread::spawn(move || tok2.wait());
        thread::sleep(Duration::from_millis(50)); // let both register wakers
        comp.complete(Ok(ConnectResponse::default()));
        assert!(a.join().unwrap().is_ok());
        assert!(b.join().unwrap().is_ok());
    }

    /// An error result is cloned for each observer too.
    #[test]
    fn test_error_result_is_observable_twice() {
        let (mut tok, comp) = ConnectToken::new();
        comp.complete(Err(Error::Timeout));
        assert!(matches!(tok.try_wait(), Some(Err(Error::Timeout))));
        assert!(matches!(tok.wait(), Err(Error::Timeout)));
    }

    /// The runtime dropping the completer resolves every clone.
    #[test]
    fn test_completer_drop_resolves_all_clones() {
        let (tok, comp) = ConnectToken::new();
        let tok2 = tok.clone();
        drop(comp);
        assert!(matches!(tok.wait(), Err(Error::Disconnected)));
        assert!(matches!(tok2.wait(), Err(Error::Disconnected)));
    }

    #[test]
    fn test_wait_for_times_out() {
        let (tok, _comp) = ConnectToken::new();
        let probe = tok.clone();
        let start = std::time::Instant::now();
        let res = tok.wait_for(Duration::from_millis(50));
        assert!(matches!(res, Err(Error::Timeout)));
        assert!(start.elapsed() >= Duration::from_millis(50));
        // The timed-out thread no longer counts as blocked.
        assert_eq!(probe.inner.data.lock().unwrap().blocked, 0);
    }

    /// Blocked threads are counted while they sleep, and uncounted once
    /// woken, so later tokens' completions skip the notify.
    #[test]
    fn test_blocked_threads_are_counted() {
        use std::thread;

        let (tok, comp) = ConnectToken::new();
        let probe = tok.clone();
        let a = {
            let tok = tok.clone();
            thread::spawn(move || tok.wait())
        };
        let b = thread::spawn(move || tok.wait_for(Duration::from_secs(10)));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while probe.inner.data.lock().unwrap().blocked < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "waiters never blocked"
            );
            thread::sleep(Duration::from_millis(1));
        }
        comp.complete(Ok(ConnectResponse::default()));
        assert!(a.join().unwrap().is_ok());
        assert!(b.join().unwrap().is_ok());
        assert_eq!(probe.inner.data.lock().unwrap().blocked, 0);
    }

    /// A waker that polls its token inline, from inside `wake()`, must not
    /// deadlock: tasks are woken after the lock is released.
    #[test]
    fn test_waker_may_poll_inline() {
        use std::task::Wake;

        struct PollOnWake(Mutex<Option<ConnectToken>>);
        impl Wake for PollOnWake {
            fn wake(self: Arc<Self>) {
                let mut tok = self.0.lock().unwrap().take().unwrap();
                assert!(tok.try_wait().is_some());
            }
        }

        let (mut tok, comp) = ConnectToken::new();
        let w = Arc::new(PollOnWake(Mutex::new(Some(tok.clone()))));
        let waker = Waker::from(w.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut tok).poll(&mut cx).is_pending());
        comp.complete(Ok(ConnectResponse::default()));
        assert!(w.0.lock().unwrap().is_none(), "woken");
    }

    /// Completed by another thread after the waiter has gone to sleep: the
    /// condition variable must wake it, for both kinds of wait.
    #[test]
    fn test_completed_while_blocked() {
        use std::thread;

        let (tok, comp) = ConnectToken::new();
        let waiter = thread::spawn(move || tok.wait());
        thread::sleep(Duration::from_millis(50));
        comp.complete(Ok(ConnectResponse::default()));
        assert!(waiter.join().unwrap().is_ok());

        let (tok, comp) = ConnectToken::new();
        let waiter = thread::spawn(move || tok.wait_for(Duration::from_secs(10)));
        thread::sleep(Duration::from_millis(50));
        let start = std::time::Instant::now();
        drop(comp);
        assert!(matches!(waiter.join().unwrap(), Err(Error::Disconnected)));
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "woken, not timed out"
        );
    }

    /// One completion wakes a thread blocked in `wait()` and a task that
    /// `.await`s a clone, the two mechanisms side by side.
    #[test]
    fn test_blocking_and_async_waiters_both_woken() {
        use std::thread;

        let (tok, comp) = ConnectToken::new();
        let blocking = {
            let tok = tok.clone();
            thread::spawn(move || tok.wait())
        };
        let awaiting = thread::spawn(move || futures::executor::block_on(tok));
        thread::sleep(Duration::from_millis(50));
        comp.complete(Err(Error::Timeout));
        assert!(matches!(blocking.join().unwrap(), Err(Error::Timeout)));
        assert!(matches!(awaiting.join().unwrap(), Err(Error::Timeout)));
    }
}
