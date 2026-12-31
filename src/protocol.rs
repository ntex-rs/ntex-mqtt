use std::rc::Rc;

use ntex_service::{BindCtx, Ctx, Service, pipeline::PipelineState};
use ntex_util::services::buffer::{BufferService, BufferServiceError};
use ntex_util::services::inflight::InFlightService;

/// Number of protocol messages waiting for the running one before reading is paused.
const BUFFER_SIZE: usize = 16;

/// Calls the application protocol service with one message at a time, except for pings.
///
/// Pings are not buffered and do not wait for a running message, a slow handler must
/// not delay `PINGRESP`.
pub(crate) struct ProtocolService<St, Req, Res, Err> {
    /// Application service, called directly for pings.
    service: Rc<PipelineState<St, Req, Res, Err>>,
    /// Handles all other messages in order, its readiness is the readiness of this service.
    buffer: BufferService<St, Req, Res, Err>,
    /// Returns whether the message is a ping.
    is_ping: fn(&Req) -> bool,
}

impl<St, Req, Res, Err> ProtocolService<St, Req, Res, Err>
where
    St: Clone + 'static,
    Req: 'static,
    Res: 'static,
    Err: 'static,
{
    /// Wraps the application `service`, `is_ping` selects messages that are not serialized.
    ///
    /// `on_call` is called with each serialized message right before the application service
    /// gets it.
    pub(crate) fn new<S, F>(service: S, is_ping: fn(&Req) -> bool, on_call: F) -> Self
    where
        S: Service<St, Req, Res = Res, Error = Err> + 'static,
        F: Fn(&Req) + 'static,
    {
        let service = Rc::new(PipelineState::new(service));
        let buffer = BufferService::new(
            BUFFER_SIZE,
            // limit number of in-flight messages
            PipelineState::new(InFlightService::new(
                1,
                Shared {
                    service: service.clone(),
                    on_call,
                },
            )),
        );
        Self {
            service,
            buffer,
            is_ping,
        }
    }
}

impl<St, Req, Res, Err> Service<St, Req> for ProtocolService<St, Req, Res, Err>
where
    St: Clone + 'static,
    Req: 'static,
    Res: 'static,
    Err: 'static,
{
    type Res = Res;
    type Error = BufferServiceError<Err>;

    fn bind(&self, ctx: BindCtx<'_>) {
        ctx.bind(&self.buffer);
    }

    async fn ready(&self, ctx: Ctx<'_, Self, St>) -> Result<(), Self::Error> {
        ctx.ready(&self.buffer).await
    }

    async fn call(&self, req: Req, ctx: Ctx<'_, Self, St>) -> Result<Res, Self::Error> {
        if (self.is_ping)(&req) {
            Ok(self.service.call(req, ctx.st()).await?)
        } else {
            ctx.call(&self.buffer, req).await
        }
    }

    async fn shutdown(&self, ctx: Ctx<'_, Self, St>) {
        // shuts down the application service as well
        ctx.shutdown(&self.buffer).await;
    }
}

/// Application service shared by the buffer and pings.
///
/// Both use the same pipeline, so the service is bound once and has one readiness state.
struct Shared<St, Req, Res, Err, F> {
    service: Rc<PipelineState<St, Req, Res, Err>>,
    /// Called with a message before the application service.
    on_call: F,
}

impl<St, Req, Res, Err, F> Service<St, Req> for Shared<St, Req, Res, Err, F>
where
    F: Fn(&Req) + 'static,
    St: 'static,
    Req: 'static,
    Res: 'static,
    Err: 'static,
{
    type Res = Res;
    type Error = Err;

    fn bind(&self, ctx: BindCtx<'_>) {
        self.service.bind_to(&ctx);
    }

    async fn ready(&self, ctx: Ctx<'_, Self, St>) -> Result<(), Err> {
        self.service.ready(ctx.st()).await
    }

    async fn call(&self, req: Req, ctx: Ctx<'_, Self, St>) -> Result<Res, Err> {
        // the caller has checked readiness, the service gets the message now
        (self.on_call)(&req);
        self.service.call(req, ctx.st()).await
    }

    async fn shutdown(&self, ctx: Ctx<'_, Self, St>) {
        self.service.shutdown(ctx.st()).await;
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, cell::RefCell, future::poll_fn, task::Poll};

    use ntex_service::{Pipeline, ReadyNotifier};
    use ntex_util::future::{join, lazy};
    use ntex_util::{task::LocalWaker, time::Millis, time::timeout};

    use super::*;

    const PING: u8 = 0;

    /// Readiness gate, handled messages, and shutdown count of [`TestService`].
    #[derive(Default)]
    struct Inner {
        ready: Cell<bool>,
        notifier: ReadyNotifier,
        waker: LocalWaker,
        calls: RefCell<Vec<u8>>,
        shutdown: Cell<usize>,
    }

    impl Inner {
        fn set_ready(&self, ready: bool) {
            self.ready.set(ready);
            self.notifier.notify();
            self.waker.wake();
        }
    }

    /// Service that is ready while the gate is open and records its messages.
    struct TestService(Rc<Inner>);

    impl Service<(), u8> for TestService {
        type Res = u8;
        type Error = ();

        fn bind(&self, ctx: BindCtx<'_>) {
            ctx.subscribe(&self.0.notifier);
        }

        async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), ()> {
            poll_fn(|cx| {
                self.0.waker.register(cx.waker());
                if self.0.ready.get() {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            })
            .await
        }

        async fn call(&self, req: u8, _: Ctx<'_, Self, ()>) -> Result<u8, ()> {
            self.0.calls.borrow_mut().push(req);
            Ok(req)
        }

        async fn shutdown(&self, _: Ctx<'_, Self, ()>) {
            self.0.shutdown.set(self.0.shutdown.get() + 1);
        }
    }

    /// STATEMENT: Pings and other messages can wait for the readiness of the application
    /// service at the same time, and cancelling one does not stop the other.
    ///
    /// HOW:
    /// - Close the readiness gate and start a ping and another message, in both orders.
    /// - Drop the first call or keep it, open the gate, and assert the remaining calls complete.
    /// - Shut down and assert the application service is shut down once.
    #[ntex::test]
    async fn shared_readiness() {
        for (first, second) in [(PING, 1), (1, PING)] {
            for drop_first in [false, true] {
                let inner = Rc::new(Inner::default());
                let srv = Pipeline::new(
                    (),
                    ProtocolService::new(TestService(inner.clone()), |msg| *msg == PING, |_| ()),
                );

                let mut fut1 = Box::pin(srv.call(first));
                let mut fut2 = Box::pin(srv.call(second));
                assert!(lazy(|cx| fut1.as_mut().poll(cx)).await.is_pending());
                assert!(lazy(|cx| fut2.as_mut().poll(cx)).await.is_pending());
                assert!(inner.calls.borrow().is_empty());

                ntex::rt::spawn({
                    let inner = inner.clone();
                    async move { inner.set_ready(true) }
                });
                if drop_first {
                    drop(fut1);
                    assert_eq!(timeout(Millis(1000), fut2).await, Ok(Ok(second)));
                } else {
                    // pending calls have to be polled, one of them runs the readiness check
                    assert_eq!(
                        timeout(Millis(1000), join(fut1, fut2)).await,
                        Ok((Ok(first), Ok(second)))
                    );
                }

                srv.shutdown().await;
                assert_eq!(inner.shutdown.get(), 1);
            }
        }
    }
}
