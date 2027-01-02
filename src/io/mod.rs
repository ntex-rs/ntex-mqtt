//! Concurrent framed transport dispatcher with ordered responses and staged shutdown.
/// Timer selection and byte-rate accounting for incomplete frames.
mod timer;

use std::task::{Context, Poll, ready};
use std::{cell::Cell, cell::RefCell, collections::VecDeque, io, pin::Pin, rc::Rc};
use std::{future::Future, future::poll_fn};

use ntex_codec::{Decoder, Encoder};
use ntex_io::{CloseReason, Decoded, IoBoxed, IoRef, IoStatusUpdate, RecvError};
use ntex_service::{cfg::Configuration, pipeline::Pipeline, pipeline::PipelineCall};
use ntex_util::channel::condition::{Condition, ConditionResult};
use ntex_util::time::{Seconds, Sleep, sleep};
use ntex_util::{spawn_detached, task::LocalWaker};

use self::timer::{Timer, Timers};
use crate::config::MqttServiceConfig;
use crate::control::{Control, Reason};
use crate::error::{DecodeError, DispatcherError, EncodeError, MqttProtocolError};
use crate::types::QoS;

/// The response queue is released once it is empty and its capacity is above
/// this number of slots.
const QUEUE_SHRINK_CAP: usize = 16;

/// Io waiter tag, woken once an outgoing streaming publish payload is complete
/// or the connection is closed.
pub(crate) const STREAM_TAG: usize = 0x6d71_7475;

bitflags::bitflags! {
    /// Readiness-failure, last-delivered write-backpressure, and stop-progress state.
    #[derive(Copy, Clone, Debug, PartialEq, Eq)]
    struct Flags: u8 {
        /// The service returned a readiness error and is not polled during stop. A
        /// protocol error sets it only if it is returned again during stop
        const READY_ERR  = 0b0000_0001;
        /// Write backpressure state of the last `Control::wr` message
        const WR_ENABLED = 0b0000_0010;
        /// The control service was ready to take the stop message
        const STOP_TAKEN = 0b0000_0100;
        /// Other calls are cancelled, the last item was waiting for them
        const CALLS_CANCELLED = 0b0000_1000;
        /// The peer closed the connection or just its sending side, it can still read
        /// responses after the stop message in the second case
        const READS_RESPONSES = 0b0001_0000;
    }
}

/// Decoder state the dispatcher needs for read timers and response ordering.
pub trait FrameState: Decoder + Encoder {
    /// Response of the service, it is converted to the encoder item when it
    /// is written.
    type Response: Into<<Self as Encoder>::Item> + 'static;

    /// Response of an ordered call kept in the response queue, it can be
    /// smaller than the service response if ordered calls respond with a
    /// subset of packets.
    type Queued: From<Self::Response> + Into<<Self as Encoder>::Item> + 'static;

    /// Returns `true` while the last decoded item is followed by more parts
    /// of the same packet, such as the payload chunks of a streamed publish.
    ///
    /// The parts of a packet are read as one frame, keep-alive and frame
    /// read rate timers continue across them.
    fn is_partial(&self) -> bool {
        false
    }

    /// Returns `false` if the response to the item does not have to follow
    /// the responses to earlier items, such as a ping or an at most once
    /// publish.
    ///
    /// These calls do not keep an ordered response slot; their responses are
    /// written as soon as they complete. Pending unordered calls still count
    /// toward the dispatcher's queue limit. Ordering constrains responses, not
    /// whether request handlers run concurrently.
    fn is_ordered(&self, _: &<Self as Decoder>::Item) -> bool {
        true
    }

    /// Returns `true` if the peer sends nothing after the item, such as
    /// a disconnect.
    ///
    /// The dispatcher stops reading, waits for the call of the item and only
    /// then sends the stop message.
    fn is_last(&self, _: &<Self as Decoder>::Item) -> bool {
        false
    }

    /// Returns `true` once the application handler of the last item is called,
    /// the time it takes is not limited.
    ///
    /// Until then the call waits for other calls or for service readiness.
    fn is_last_taken(&self) -> bool {
        true
    }

    /// Returns `true` if too much output waits until an outgoing packet, written
    /// in parts, is complete, such as responses during a streamed publish.
    ///
    /// The dispatcher does not read new packets meanwhile, it must be notified
    /// once the output is written.
    fn is_output_full(&self) -> bool {
        false
    }

    /// Returns the `QoS` of a publish received by a server, `None` for other items.
    ///
    /// Publishes allowed by `set_handle_qos_after_disconnect()` are not cancelled
    /// after the stop message, unless their payload is incomplete.
    fn publish_qos(&self, _: &<Self as Decoder>::Item) -> Option<QoS> {
        None
    }

    /// Fails the payload the peer did not complete.
    fn fail_payload(&self) {}

    /// Fails waits for acks, and those that start later.
    fn fail_acks(&self) {}
}

impl<T: FrameState> FrameState for Rc<T> {
    type Response = T::Response;
    type Queued = T::Queued;

    #[inline]
    fn is_partial(&self) -> bool {
        (**self).is_partial()
    }

    #[inline]
    fn is_ordered(&self, item: &<T as Decoder>::Item) -> bool {
        (**self).is_ordered(item)
    }

    #[inline]
    fn is_last(&self, item: &<T as Decoder>::Item) -> bool {
        (**self).is_last(item)
    }

    #[inline]
    fn is_last_taken(&self) -> bool {
        (**self).is_last_taken()
    }

    #[inline]
    fn is_output_full(&self) -> bool {
        (**self).is_output_full()
    }

    #[inline]
    fn publish_qos(&self, item: &<T as Decoder>::Item) -> Option<QoS> {
        (**self).publish_qos(item)
    }

    #[inline]
    fn fail_payload(&self) {
        (**self).fail_payload();
    }

    #[inline]
    fn fail_acks(&self) {
        (**self).fail_acks();
    }
}

/// Decoded item passed to the request service.
type Request<U> = <U as Decoder>::Item;
/// Request-service response before conversion to an encoder item.
type Response<U> = <U as FrameState>::Response;
/// Control-service response written directly through the codec.
type ControlResponse<U> = <U as Encoder>::Item;
/// Compact response retained until earlier ordered calls complete.
type Queued<U> = <U as FrameState>::Queued;
/// Slot for an ordered call: `None` while pending, `Some(None)` when completed
/// without a response, or `Some(Some(response))` when ready to write.
pub(crate) type QueueSlot<U> = Option<Option<Queued<U>>>;
/// Request-call completion, optionally containing a response or stop-triggering error.
type ServiceResult<Codec, E> = Result<Option<Response<Codec>>, DispatcherError<E>>;

/// Owned request-call future that the dispatcher can poll or spawn.
type ServiceCall<Codec, E> =
    PipelineCall<Request<Codec>, Option<Response<Codec>>, DispatcherError<E>>;
/// Request pipeline sharing cached readiness across dispatched items.
type ServicePipeline<Codec, E> =
    Pipeline<Request<Codec>, Option<Response<Codec>>, DispatcherError<E>>;

/// Owned control-call future for backpressure changes or the stop message.
type ControlCall<Codec, E, Err> = PipelineCall<Control<E>, Option<ControlResponse<Codec>>, Err>;
/// Control pipeline handling connection state changes and optional protocol responses.
type ControlPipeline<Codec, E, Err> = Pipeline<Control<E>, Option<ControlResponse<Codec>>, Err>;

pin_project_lite::pin_project! {
    /// Drives MQTT request handling, ordered output, connection deadlines, and shutdown.
    pub(crate) struct Dispatcher<U, E, Err>
    where
        U: FrameState,
        U: 'static,
        E: 'static,
        Err: 'static,
    {
        inner: DispatcherInner<U, E, Err>
    }
}

/// State owned by the dispatcher until transport shutdown finishes or it is dropped.
struct DispatcherInner<Codec, E, Err>
where
    Codec: FrameState + 'static,
    E: 'static,
    Err: 'static,
{
    /// Owned transport carrying input, encoded output, and the single dispatcher timer.
    io: IoBoxed,
    /// Packet codec reporting streaming-frame state and response-order requirements.
    codec: Codec,
    /// Request handler pipeline whose readiness gates further decoding.
    service: ServicePipeline<Codec, E>,
    /// Connection-control pipeline for backpressure transitions and the first stop reason.
    control: ControlPipeline<Codec, E, Err>,
    /// Current processing, flushing, or staged shutdown phase.
    st: IoDispatcherState<Codec, E, Err>,
    /// Response accounting shared with independently spawned request calls.
    state: Rc<DispatcherState<Codec, E>>,
    /// Armed timer purpose and incomplete-frame byte-rate progress.
    timers: Timers,
    /// Idle or incomplete-packet deadline in seconds; zero disables keep-alive.
    keepalive_timeout: Seconds,
    /// Readiness-failure latch, last backpressure state delivered to control, and
    /// progress of the stop.
    flags: Flags,
    /// Pending `Control::wr` call, messages are delivered one at a time
    wr_call: Option<ControlCall<Codec, E, Err>>,
    /// Limits each wait before the control service takes the stop message
    stop_timeout: Option<Sleep>,
    /// Packet received before the io closed, waiting for the paused service
    held: Option<Held<Request<Codec>>>,
    /// Time the paused service has to become ready, the peer closed its sending side
    read_closed: Option<Sleep>,
    /// Publishes up to this `QoS` can complete after the stop message
    finish_qos: Option<QoS>,
    /// Number of the last publish that can complete after the stop message
    last_publish: usize,
    /// Number of this publish while its payload is incomplete, otherwise zero
    incomplete: usize,
    /// Cancels spawned calls, except for complete publishes that can complete after the
    /// stop message. The value is the number of the incomplete publish. All calls are
    /// cancelled if the dispatcher is dropped
    stopping: Condition<usize>,
}

/// Packet decoded after the io is closed while the service is paused.
struct Held<T> {
    /// Decoded packet or payload chunk.
    item: T,
    /// The item continues a partially read packet.
    partial: bool,
    /// Time the service has to take the item.
    timeout: Sleep,
}

/// Shared result queue and stop reason retained by pending request calls.
struct DispatcherState<Codec, E>
where
    Codec: FrameState + 'static,
    E: 'static,
{
    /// Stop message for the first error
    error: Cell<Option<Control<E>>>,
    /// Index of the queue head
    base: Cell<usize>,
    /// Service results in request order, `None` is a pending call
    queue: RefCell<VecDeque<QueueSlot<Codec>>>,
    /// Pending call polled by the dispatcher, other pending calls are spawned
    response: Cell<Option<ServiceCall<Codec, E>>>,
    /// Accounting of the polled call
    response_call: Cell<PendingCall>,
    /// Pending unordered calls, they count towards `max_queue`
    unordered: Cell<usize>,
    /// Pending calls of publishes that can complete after the stop message
    finishing: Cell<usize>,
    /// Payload chunks among these calls
    finishing_chunks: Cell<usize>,
    /// Dispatcher waiting for these calls
    finished: LocalWaker,
    /// Limit on queued ordered responses plus pending unordered calls; zero is unlimited.
    max_queue: usize,
}

/// Accounting of a pending call, it is released once the call completes.
#[derive(Copy, Clone, Debug, Default)]
struct PendingCall {
    /// Response queue index, `None` for an unordered call
    idx: Option<usize>,
    /// Number of the publish that can complete after the stop message, otherwise zero
    publish: usize,
    /// The call is a payload chunk of this publish
    chunk: bool,
}

impl PendingCall {
    /// Returns `true` if the stop cancels the call.
    fn is_cancelled(self, incomplete: usize) -> bool {
        self.publish == 0 || self.publish == incomplete
    }
}

/// Dispatcher phases from normal decoding through service and transport shutdown.
#[derive(Debug)]
enum IoDispatcherState<Codec: FrameState + 'static, E: 'static, Err: 'static> {
    /// Check readiness, decode input, and dispatch requests.
    Processing,
    /// Flush buffered output while monitoring write timeout and request failures.
    Backpressure,
    /// Read what the peer sent before it closed, looking for the last item.
    Drain(Sleep),
    /// Wait for the call of the last item, then deliver the stop control call.
    Last(ServiceCall<Codec, E>),
    /// Wait for pending backpressure handling, then deliver the stop control call.
    Stop(ControlCall<Codec, E, Err>),
    /// Wait for publishes that can complete after the stop message, without a limit.
    Finish(Option<Result<(), Err>>),
    /// Shut down the request service, retaining the eventual dispatcher result.
    Shutdown(Option<Result<(), Err>>),
    /// Pending calls are cancelled, await transport shutdown before returning the result.
    ShutdownIo(Option<Result<(), Err>>),
}

/// Readiness outcome telling the dispatcher whether its current phase can decode input.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum PollService {
    /// The phase changed; loop again without attempting to decode.
    Continue,
    /// Both pipelines and response accounting permit another decode attempt.
    Ready,
}

impl<Codec, E, Err> Dispatcher<Codec, E, Err>
where
    Codec:
        Decoder<Error = DecodeError> + Encoder<Error = EncodeError> + FrameState + Clone + 'static,
    <Codec as Encoder>::Item: 'static,
    E: 'static,
{
    /// Creates a dispatcher using transport-configured queue limits and keep-alive.
    pub(crate) fn new(
        io: IoBoxed,
        codec: Codec,
        service: ServicePipeline<Codec, E>,
        control: ControlPipeline<Codec, E, Err>,
    ) -> Self {
        let cfg = io.cfg().ctx().get::<MqttServiceConfig>();
        let state = Rc::new(DispatcherState {
            error: Cell::new(None),
            base: Cell::new(0),
            queue: RefCell::new(VecDeque::new()),
            response: Cell::new(None),
            response_call: Cell::new(PendingCall::default()),
            unordered: Cell::new(0),
            finishing: Cell::new(0),
            finishing_chunks: Cell::new(0),
            finished: LocalWaker::new(),
            max_queue: cfg.max_queue,
        });
        let keepalive_timeout = io.cfg().keepalive_timeout();

        Dispatcher {
            inner: DispatcherInner {
                timers: Timers::new(&io),
                io,
                codec,
                state,
                control,
                service,
                keepalive_timeout,
                flags: Flags::empty(),
                wr_call: None,
                stop_timeout: None,
                held: None,
                read_closed: None,
                finish_qos: cfg.handle_qos_after_disconnect,
                last_publish: 0,
                incomplete: 0,
                stopping: Condition::new(),
                st: IoDispatcherState::Processing,
            },
        }
    }

    /// Set keep-alive timeout in seconds.
    ///
    /// To disable timeout set value to 0.
    ///
    /// By default keep-alive timeout is taken from the io configuration.
    pub(crate) fn keepalive_timeout(mut self, timeout: Seconds) -> Self {
        self.inner.keepalive_timeout = timeout;
        self
    }
}

impl<Codec, E> DispatcherState<Codec, E>
where
    Codec: Encoder<Error = EncodeError> + Decoder<Error = DecodeError> + FrameState,
    <Codec as Encoder>::Item: 'static,
{
    /// Checks the combined ordered-queue and pending-unordered count against the limit.
    fn is_full(&self, len: usize) -> bool {
        self.max_queue != 0 && len + self.unordered.get() >= self.max_queue
    }

    /// Converts a request error to a control stop reason, preserving any earlier error.
    fn set_error(&self, err: DispatcherError<E>) {
        self.set_stop(match err {
            DispatcherError::Service(err) => Control::err(err),
            DispatcherError::Protocol(err) => Control::proto(err),
        });
    }

    /// Keeps the stop message for the first error, later errors are dropped.
    fn set_stop(&self, msg: Control<E>) {
        let first = self.error.take().unwrap_or(msg);
        self.error.set(Some(first));
    }

    /// Encodes the response of a completed call, returns `true` on error.
    fn write_result(&self, item: ServiceResult<Codec, E>, io: &IoRef, codec: &Codec) -> bool {
        match item {
            Ok(item) => self.write_response(item, io, codec),
            Err(err) => {
                self.set_error(err);
                true
            }
        }
    }

    /// Encodes a response, returns `true` on error.
    fn write_response<T>(&self, item: Option<T>, io: &IoRef, codec: &Codec) -> bool
    where
        T: Into<<Codec as Encoder>::Item>,
    {
        if let Some(item) = item
            && let Err(err) = io.encode(item.into(), codec)
        {
            self.set_stop(Control::proto(MqttProtocolError::Encode(err)));
            return true;
        }
        false
    }

    /// Handles the result of a call, returns `true` if the dispatcher must be
    /// woken up.
    fn complete(
        &self,
        item: ServiceResult<Codec, E>,
        call: PendingCall,
        io: &IoRef,
        codec: &Codec,
    ) -> bool {
        let wake = if let Some(idx) = call.idx {
            self.handle_result(item, idx, io, codec)
        } else {
            let len = self.queue.borrow().len();
            let was_full = self.is_full(len);
            self.unordered.set(self.unordered.get() - 1);
            self.write_result(item, io, codec) || (was_full && !self.is_full(len))
        };
        self.release(call);
        wake
    }

    /// Wakes the stopped dispatcher after the last call it waits for.
    fn release(&self, call: PendingCall) {
        if call.publish != 0 {
            if call.chunk {
                self.finishing_chunks.set(self.finishing_chunks.get() - 1);
            }
            let count = self.finishing.get() - 1;
            self.finishing.set(count);
            if count == 0 {
                self.finished.wake();
            }
        }
    }

    /// Handles the result of a queued call, returns `true` if the dispatcher
    /// must be woken up.
    fn handle_result(
        &self,
        item: ServiceResult<Codec, E>,
        response_idx: usize,
        io: &IoRef,
        codec: &Codec,
    ) -> bool {
        let mut queue = self.queue.borrow_mut();
        let idx = response_idx.wrapping_sub(self.base.get());

        if idx == 0 {
            // write the head response and the completed responses after it
            let was_full = self.is_full(queue.len());
            let _ = queue.pop_front();
            self.base.set(self.base.get().wrapping_add(1));
            let mut err = self.write_result(item, io, codec);
            while let Some(res) = queue.front_mut().and_then(Option::take) {
                let _ = queue.pop_front();
                self.base.set(self.base.get().wrapping_add(1));
                err |= self.write_response(res, io, codec);
            }
            // release the memory of a burst
            if queue.is_empty() && queue.capacity() > QUEUE_SHRINK_CAP {
                queue.shrink_to_fit();
            }
            // the dispatcher waits for results only on errors and a full queue
            err || (was_full && !self.is_full(queue.len()))
        } else {
            match item {
                Ok(res) => {
                    queue[idx] = Some(res.map(Queued::<Codec>::from));
                    false
                }
                Err(err) => {
                    self.set_error(err);
                    true
                }
            }
        }
    }
}

impl<Codec, E, Err> Future for Dispatcher<Codec, E, Err>
where
    Codec:
        Decoder<Error = DecodeError> + Encoder<Error = EncodeError> + FrameState + Clone + 'static,
    <Codec as Encoder>::Item: 'static,
    E: 'static,
    Err: 'static,
{
    type Output = Result<(), Err>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = self.as_mut().project().inner;

        // handle service response future
        if let Some(mut fut) = inner.state.response.take() {
            if let Poll::Ready(item) = Pin::new(&mut fut).poll(cx) {
                inner.state.complete(
                    item,
                    inner.state.response_call.get(),
                    inner.io.as_ref(),
                    &inner.codec,
                );
            } else {
                inner.state.response.set(Some(fut));
            }
        }

        if matches!(
            inner.st,
            IoDispatcherState::Processing
                | IoDispatcherState::Backpressure
                | IoDispatcherState::Last(_)
        ) {
            inner.poll_wr(cx);
        }

        loop {
            match inner.st {
                IoDispatcherState::Processing => {
                    if ready!(inner.poll_service(cx)) == PollService::Continue {
                        continue;
                    }
                    if let Some(held) = inner.held.take() {
                        inner.call_service(cx, held.item);
                        continue;
                    }
                    // decode incoming bytes stream
                    match inner.io.poll_recv_decode(&inner.codec, cx) {
                        Ok(decoded) => {
                            inner.update_timer(&decoded);
                            if let Some(el) = decoded.item {
                                inner.call_service(cx, el);
                            } else {
                                return Poll::Pending;
                            }
                        }
                        Err(RecvError::Timeout) if inner.timers.active != Timer::Write => {
                            inner.decode_on_timeout(cx);
                        }
                        Err(RecvError::Timeout) => {
                            if let Err(err) = inner.handle_timeout() {
                                inner.stop(Control::proto(err));
                            }
                        }
                        Err(RecvError::WriteBackpressure) => inner.enter_backpressure(cx),
                        Err(RecvError::Decoder(err)) => {
                            inner.stop(Control::proto(MqttProtocolError::Decode(err)));
                        }
                        Err(RecvError::PeerGone(err)) => inner.stop(Control::peer_gone(err)),
                    }
                }
                // handle write back-pressure
                IoDispatcherState::Backpressure => {
                    // a failed call stops the dispatcher, the queued output is
                    // flushed by the io shutdown
                    if let Some(msg) = inner.state.error.take() {
                        log::trace!("{}: Error occurred, stopping dispatcher", inner.io.tag());
                        inner.stop(msg);
                        continue;
                    }
                    if let Err(err) = inner.poll_write_timeout(cx) {
                        inner.stop(Control::proto(err));
                    } else if let Err(err) = ready!(inner.io.poll_flush(cx, false)) {
                        inner.stop_peer_gone(Some(err));
                    } else {
                        // backpressure is released, service readiness is checked
                        // by the processing state
                        inner.stop_timer();
                        inner.st = IoDispatcherState::Processing;
                        inner.poll_wr(cx);
                    }
                }
                IoDispatcherState::Drain(_) => ready!(inner.poll_drain(cx)),
                IoDispatcherState::Last(_) => ready!(inner.poll_last(cx)),
                // wait for the control service to handle the stop message
                IoDispatcherState::Stop(_) => ready!(inner.poll_stop(cx)),
                IoDispatcherState::Finish(_) => ready!(inner.poll_finish(cx)),
                // shutdown service
                IoDispatcherState::Shutdown(ref mut res) => {
                    ready!(inner.service.poll_shutdown(cx));
                    log::trace!("{}: Service shutdown is completed, stop", inner.io.tag());
                    inner.st = IoDispatcherState::ShutdownIo(res.take());
                    inner.cancel_calls();
                }
                IoDispatcherState::ShutdownIo(ref mut res) => {
                    let _ = ready!(inner.io.poll_shutdown(cx));
                    log::trace!("{}: io shutdown completed", inner.io.tag());
                    return Poll::Ready(res.take().unwrap_or(Ok(())));
                }
            }
        }
    }
}

impl<Codec, E, Err> DispatcherInner<Codec, E, Err>
where
    Codec:
        Decoder<Error = DecodeError> + Encoder<Error = EncodeError> + FrameState + Clone + 'static,
    <Codec as Encoder>::Item: 'static,
    E: 'static,
    Err: 'static,
{
    /// Stops timers and sends the stop message to the control service.
    fn stop(&mut self, msg: Control<E>) {
        if let Some(reason) = msg.close_reason() {
            self.io.set_close_reason(reason);
        }
        self.flags.set(
            Flags::READS_RESPONSES,
            matches!(msg, Control::Stop(Reason::PeerGone(_))),
        );
        self.timers.active = Timer::Stopped;
        self.io.stop_timer();
        self.st = IoDispatcherState::Stop(self.control.call_static(msg));
    }

    /// Cancels pending calls, except for complete publishes that can complete after
    /// the stop message.
    ///
    /// The polled call is dropped, otherwise it runs until the io is closed.
    fn cancel_calls(&mut self) {
        self.stopping.notify(self.incomplete);
        if self.state.response_call.get().is_cancelled(self.incomplete)
            && let Some(fut) = self.state.response.take()
        {
            drop(fut);
            // responses of the publishes that complete later are queued behind it
            if self.state.finishing.get() != 0 {
                let call = self.state.response_call.take();
                self.state
                    .complete(Ok(None), call, self.io.as_ref(), &self.codec);
            }
        }
    }

    /// Completes the call of the last item, then sends the stop message.
    ///
    /// The io shutdown timeout limits the wait for the application handler, not
    /// the handler itself. The other calls are cancelled after the first timeout,
    /// they can hold what the item waits for. Publishes that can complete after the
    /// stop message are not cancelled, the item waits for them without a limit. It is
    /// dropped after the second timeout, the service is not ready.
    fn poll_last(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        // service may rely on poll_ready for response results
        if !self.flags.contains(Flags::READY_ERR)
            && let Poll::Ready(Err(err)) = self.service.poll_ready(cx)
        {
            self.flags.insert(Flags::READY_ERR);
            self.state.set_error(err);
        }

        let IoDispatcherState::Last(ref mut fut) = self.st else {
            return Poll::Ready(());
        };
        if let Poll::Ready(res) = Pin::new(fut).poll(cx) {
            self.state.write_result(res, self.io.as_ref(), &self.codec);
        } else if self.codec.is_last_taken() {
            return Poll::Pending;
        } else if self.flags.contains(Flags::CALLS_CANCELLED) && self.state.finishing.get() != 0 {
            self.state.finished.register(cx.waker());
            return Poll::Pending;
        } else {
            ready!(self.poll_stop_timeout(cx));
            if !self.flags.contains(Flags::CALLS_CANCELLED) {
                log::trace!("{}: Last packet is waiting, cancel calls", self.io.tag());
                self.flags.insert(Flags::CALLS_CANCELLED);
                self.cancel_calls();
                self.stop_timeout = None;
                return Poll::Ready(());
            }
            log::error!(
                "{}: Service is not ready for the last packet, drop",
                self.io.tag()
            );
        }

        self.stop_timeout = None;
        let msg = self.state.error.take();
        self.stop(msg.unwrap_or_else(|| Control::peer_gone(None)));
        Poll::Ready(())
    }

    /// Shuts down the service and io without the stop message.
    fn shutdown_err(&mut self, err: Err) {
        self.io.set_close_reason(CloseReason::Service);
        self.timers.active = Timer::Stopped;
        self.io.stop_timer();
        self.shutdown(Err(err));
    }

    /// Shuts down the service and io, publishes that can complete after the stop
    /// message are awaited first. Other calls are cancelled at once in this case.
    fn shutdown(&mut self, res: Result<(), Err>) {
        if self.state.finishing.get() == 0 {
            self.st = IoDispatcherState::Shutdown(Some(res));
            return;
        }
        log::trace!("{}: Wait for publish handlers", self.io.tag());

        self.cancel_calls();
        // chunks that are not handled yet belong to a complete payload
        if self.state.finishing_chunks.get() == 0 {
            self.codec.fail_payload();
        }
        self.codec.fail_acks();
        // responses are dropped once the io is closed
        if !self.flags.contains(Flags::READS_RESPONSES) {
            self.io.close();
        }
        self.st = IoDispatcherState::Finish(Some(res));
    }

    /// Waits for publishes that can complete after the stop message.
    fn poll_finish(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.poll_service_stopped(cx);

        if self.state.finishing.get() != 0 {
            self.state.finished.register(cx.waker());
            return Poll::Pending;
        }
        if let IoDispatcherState::Finish(ref mut res) = self.st {
            self.st = IoDispatcherState::Shutdown(res.take());
        }
        Poll::Ready(())
    }

    /// Polls the service during stop, it may rely on `poll_ready` for response results.
    fn poll_service_stopped(&mut self, cx: &mut Context<'_>) {
        if !self.flags.contains(Flags::READY_ERR)
            && let Poll::Ready(Err(_)) = self.service.poll_ready(cx)
        {
            self.flags.insert(Flags::READY_ERR);
        }
    }

    /// Delivers the stop message to the control service, after the pending
    /// write backpressure message.
    ///
    /// Completes once the phase may have changed. The io shutdown timeout limits
    /// the wait for the pending message and for the readiness of the control
    /// service, it does not limit the handling of the stop message.
    fn poll_stop(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.poll_service_stopped(cx);

        if self.wr_call.is_some() {
            self.poll_wr(cx);
            if self.wr_call.is_some() {
                ready!(self.poll_stop_timeout(cx));
                log::error!(
                    "{}: Write backpressure message is not handled in time, cancel",
                    self.io.tag()
                );
                self.wr_call = None;
            }
            self.stop_timeout = None;
            return Poll::Ready(());
        }

        // the call takes the message once the service is ready
        if !self.flags.contains(Flags::STOP_TAKEN) && self.control.poll_ready(cx).is_ready() {
            self.flags.insert(Flags::STOP_TAKEN);
        }
        let IoDispatcherState::Stop(ref mut fut) = self.st else {
            return Poll::Ready(());
        };
        let res = match Pin::new(fut).poll(cx) {
            Poll::Ready(res) => res.map(|item| {
                if let Some(item) = item {
                    let _ = self.io.encode(item, &self.codec);
                    // it is a DISCONNECT, nothing is sent after it
                    self.flags.remove(Flags::READS_RESPONSES);
                }
            }),
            Poll::Pending if self.flags.contains(Flags::STOP_TAKEN) => return Poll::Pending,
            Poll::Pending => {
                ready!(self.poll_stop_timeout(cx));
                log::error!(
                    "{}: Control service is not ready for the stop message, shutdown",
                    self.io.tag()
                );
                Ok(())
            }
        };
        self.shutdown(res);
        Poll::Ready(())
    }

    /// Completes once the current wait of the stop takes longer than
    /// the io shutdown timeout.
    fn poll_stop_timeout(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.stop_timeout
            .get_or_insert_with(|| sleep(self.io.cfg().shutdown_timeout()))
            .poll_elapsed(cx)
    }

    /// Enters output flushing, starts its deadline, and reports the backpressure transition.
    fn enter_backpressure(&mut self, cx: &mut Context<'_>) {
        if !matches!(self.st, IoDispatcherState::Backpressure) {
            self.start_write_timer();
            self.st = IoDispatcherState::Backpressure;
            self.poll_wr(cx);
        }
    }

    /// Delivers write backpressure changes to the control service.
    ///
    /// Messages are delivered one at a time and in order, state changes
    /// during a pending call are coalesced into the latest state. No new
    /// messages are sent after the dispatcher is stopped.
    fn poll_wr(&mut self, cx: &mut Context<'_>) {
        loop {
            if let Some(mut fut) = self.wr_call.take() {
                match Pin::new(&mut fut).poll(cx) {
                    Poll::Pending => {
                        self.wr_call = Some(fut);
                        return;
                    }
                    Poll::Ready(Ok(Some(item))) => {
                        if let Err(err) = self.io.encode(item, &self.codec) {
                            self.state
                                .set_stop(Control::proto(MqttProtocolError::Encode(err)));
                        }
                    }
                    Poll::Ready(Ok(None)) => (),
                    Poll::Ready(Err(err)) => {
                        log::error!(
                            "{}: Control service failed to handle write backpressure, shutdown",
                            self.io.tag()
                        );
                        self.shutdown_err(err);
                        return;
                    }
                }
            }

            let enabled = match self.st {
                IoDispatcherState::Processing => false,
                IoDispatcherState::Backpressure => true,
                _ => return,
            };
            if enabled == self.flags.contains(Flags::WR_ENABLED) {
                return;
            }
            self.flags.set(Flags::WR_ENABLED, enabled);
            self.wr_call = Some(self.control.call_static(Control::wr(enabled)));
        }
    }

    /// Stops timers and calls the service with the last item.
    fn call_last(&mut self, item: Request<Codec>) {
        self.timers.active = Timer::Stopped;
        self.io.stop_timer();
        self.st = IoDispatcherState::Last(self.service.call_static(item));
    }

    /// Returns the number of the publish the item belongs to if it can complete after the
    /// stop message, otherwise zero, and whether the item is its payload chunk.
    fn finish_publish(&mut self, item: &Request<Codec>, max_qos: QoS) -> (usize, bool) {
        let (publish, chunk) = match self.codec.publish_qos(item) {
            Some(qos) if qos <= max_qos => {
                self.last_publish = self.last_publish.wrapping_add(1).max(1);
                (self.last_publish, false)
            }
            Some(_) => (0, false),
            // no other packets are received until the payload is complete
            None => (self.incomplete, self.incomplete != 0),
        };
        self.incomplete = if self.codec.is_partial() { publish } else { 0 };
        (publish, chunk)
    }

    /// Starts a request, queues ordered responses, and spawns calls beyond the one polled locally.
    ///
    /// Spawned calls register their stop waiter before spawning so shutdown cannot
    /// miss cancelling a task that has not yet been polled.
    fn call_service(&mut self, cx: &mut Context<'_>, item: Request<Codec>) {
        if self.codec.is_last(&item) {
            self.call_last(item);
            return;
        }
        let ordered = self.codec.is_ordered(&item);
        let (publish, chunk) = match self.finish_qos {
            Some(max_qos) => self.finish_publish(&item, max_qos),
            None => (0, false),
        };
        // Reuse cached readiness unless the service has notified a change.
        let mut fut = self.service.call_static(item);
        let result = Pin::new(&mut fut).poll(cx);
        let mut queue = self.state.queue.borrow_mut();

        // unordered calls do not keep a slot in the queue
        let mut push_pending = || {
            let idx = if ordered {
                queue.push_back(None);
                Some(self.state.base.get().wrapping_add(queue.len() - 1))
            } else {
                self.state.unordered.set(self.state.unordered.get() + 1);
                None
            };
            if publish != 0 {
                self.state.finishing.set(self.state.finishing.get() + 1);
                if chunk {
                    self.state
                        .finishing_chunks
                        .set(self.state.finishing_chunks.get() + 1);
                }
            }
            PendingCall {
                idx,
                publish,
                chunk,
            }
        };

        if let Poll::Ready(res) = result {
            // only responses of ordered calls wait for the calls before them
            match res {
                Ok(Some(res)) if ordered && !queue.is_empty() => {
                    queue.push_back(Some(Some(Queued::<Codec>::from(res))));
                }
                res => {
                    self.state.write_result(res, self.io.as_ref(), &self.codec);
                }
            }
        } else if let Some(resp) = self.state.response.take() {
            // only one pending call is polled by the dispatcher, spawn the rest
            self.state.response.set(Some(resp));
            let call = push_pending();

            let st = self.io.get_ref();
            let codec = self.codec.clone();
            let state = self.state.clone();
            // the dispatcher is not stopped yet, register the waiter now
            // so a wake before the first poll of the task is not missed
            let stopping = self.stopping.wait();
            let _ = stopping.poll_ready(cx);

            spawn_detached(async move {
                let item = poll_fn(move |cx| {
                    if let Poll::Ready(item) = Pin::new(&mut fut).poll(cx) {
                        return Poll::Ready(item);
                    }
                    while let ConditionResult::Value(incomplete) = ready!(stopping.poll_ready(cx)) {
                        if call.is_cancelled(incomplete) {
                            break;
                        }
                    }
                    Poll::Ready(Ok(None))
                })
                .await;
                if state.complete(item, call, &st, &codec) {
                    st.notify_dispatcher();
                }
            });
        } else {
            self.state.response_call.set(push_pending());
            self.state.response.set(Some(fut));
        }
    }

    /// Checks stop reasons and pipeline readiness, pausing reads when capacity is unavailable.
    ///
    /// A full response queue still permits decoding the remainder of a partial packet.
    fn poll_service(&mut self, cx: &mut Context<'_>) -> Poll<PollService> {
        // check for errors
        if let Some(msg) = self.state.error.take() {
            log::trace!("{}: Error occurred, stopping dispatcher", self.io.tag());
            self.stop(msg);
            return Poll::Ready(PollService::Continue);
        }

        // control service cannot handle the stop message, shutdown
        let control = self.control.poll_ready(cx);
        if let Poll::Ready(Err(err)) = control {
            log::error!(
                "{}: Control service readiness check failed, shutdown",
                self.io.tag()
            );
            self.shutdown_err(err);
            return Poll::Ready(PollService::Continue);
        }

        // check readiness, pause reading while the service or the control
        // service is not ready, or the response queue or deferred output is
        // full. The rest of a partially read frame is read while they are
        // full, such as the payload of a streaming publish that its handler
        // waits for
        let partial = match self.held {
            Some(ref held) => held.partial,
            None => self.codec.is_partial(),
        };
        let ready = if !partial
            && (self.codec.is_output_full() || self.state.is_full(self.state.queue.borrow().len()))
        {
            Poll::Pending
        } else {
            match self.service.poll_ready(cx) {
                Poll::Ready(Ok(())) if control.is_pending() => Poll::Pending,
                ready => ready,
            }
        };
        let msg = match ready {
            Poll::Ready(Ok(())) => {
                if self.read_closed.is_some() {
                    self.read_closed = None;
                }
                return Poll::Ready(PollService::Ready);
            }
            Poll::Pending => match ready!(self.poll_read_pause(cx)) {
                Some(msg) => msg,
                None => return Poll::Ready(PollService::Continue),
            },
            Poll::Ready(Err(DispatcherError::Service(err))) => {
                log::error!(
                    "{}: Service readiness check failed, stopping",
                    self.io.tag()
                );
                self.flags.insert(Flags::READY_ERR);
                Control::err(err)
            }
            Poll::Ready(Err(DispatcherError::Protocol(err))) => Control::proto(err),
        };
        if let Control::Stop(Reason::PeerGone(err)) = msg {
            self.stop_peer_gone(err.into());
        } else {
            self.stop(msg);
        }
        Poll::Ready(PollService::Continue)
    }

    /// Stops the dispatcher after the io is closed, the last item is handled first
    /// if it is received. Items before it are dropped.
    fn stop_peer_gone(&mut self, err: Option<io::Error>) {
        let mut item = self.held.take().map(|held| held.item);
        loop {
            if let Some(item) = item
                && self.codec.is_last(&item)
            {
                self.call_last(item);
                return;
            }
            item = self.io.decode(&self.codec).ok().flatten();
            if item.is_none() {
                self.stop(Control::peer_gone(err));
                return;
            }
        }
    }

    /// Stops the dispatcher after the peer closed its sending side, packets that
    /// are not read yet are dropped.
    ///
    /// The last item can be among them, it is handled first. The peer sent
    /// everything already, the io shutdown timeout limits the wait for the filters.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let IoDispatcherState::Drain(ref timeout) = self.st else {
            return Poll::Ready(());
        };
        let err = loop {
            match self.io.poll_recv_decode(&self.codec, cx) {
                Ok(Decoded {
                    item: Some(item), ..
                }) => {
                    if self.codec.is_last(&item) {
                        self.call_last(item);
                        return Poll::Ready(());
                    }
                }
                Ok(_) => {
                    ready!(timeout.poll_elapsed(cx));
                    break None;
                }
                Err(RecvError::Timeout) => (),
                Err(RecvError::PeerGone(err)) => break err,
                Err(_) => break None,
            }
        };
        self.stop_peer_gone(err);
        Poll::Ready(())
    }

    /// Pauses reading while the service is not ready, returns the stop
    /// message if the dispatcher must stop.
    fn poll_read_pause(&mut self, cx: &mut Context<'_>) -> Poll<Option<Control<E>>> {
        log::trace!(
            "{}: Service is not ready, pause read task {:?}",
            self.io.tag(),
            self.io.flags()
        );

        // the write timeout keeps running while the service is paused
        if self.timers.active != Timer::Write {
            self.stop_timer();
        }
        self.timers.reset_read(self.io.cfg());

        let status = match self.io.poll_read_pause(cx) {
            Poll::Ready(status) => status,
            // clean read eof does not close the connection, but a peer that
            // stopped sending cannot make progress while service is not ready,
            // unless read items are waiting
            Poll::Pending if self.io.is_read_eof() && self.io.with_read_dst(|b| b.is_empty()) => {
                return Poll::Ready(Some(Control::peer_gone(None)));
            }
            Poll::Pending if self.io.is_read_closed() => {
                ready!(self.poll_read_closed(cx));
                self.st = IoDispatcherState::Drain(sleep(self.io.cfg().shutdown_timeout()));
                return Poll::Ready(None);
            }
            Poll::Pending => return Poll::Pending,
        };

        Poll::Ready(match status {
            // only the write timer can be armed during pause
            IoStatusUpdate::Timeout => self.handle_timeout().err().map(Control::proto),
            IoStatusUpdate::PeerGone(err) => {
                log::trace!("{}: Peer is gone during pause: {:?}", self.io.tag(), err);
                Some(ready!(self.poll_held(err, cx)))
            }
            IoStatusUpdate::WriteBackpressure => {
                self.enter_backpressure(cx);
                None
            }
        })
    }

    /// Waits for the paused service after the peer closed its sending side.
    ///
    /// The peer may still wait for responses, the transport reports a half-close
    /// and a full close the same way.
    #[cold]
    fn poll_read_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let timeout = self.io.cfg().read_closed_timeout();
        if timeout.is_zero() {
            return Poll::Pending;
        }
        self.read_closed
            .get_or_insert_with(|| {
                log::trace!(
                    "{}: Peer closed during pause, wait for service",
                    self.io.tag()
                );
                sleep(timeout)
            })
            .poll_elapsed(cx)
    }

    /// Waits for the paused service to take the packets received before the io
    /// closed, returns the stop message once the wait is over.
    ///
    /// The service has the io shutdown timeout to take each packet, handlers
    /// that hold the pause may never complete. The wait is over at once if no
    /// complete packet is left, no more input can arrive.
    fn poll_held(&mut self, err: Option<io::Error>, cx: &mut Context<'_>) -> Poll<Control<E>> {
        if self.held.is_none() {
            let partial = self.codec.is_partial();
            let item = match self.io.poll_recv_decode(&self.codec, cx) {
                Ok(decoded) => decoded.item,
                Err(RecvError::Decoder(err)) => {
                    return Poll::Ready(Control::proto(MqttProtocolError::Decode(err)));
                }
                Err(RecvError::PeerGone(err)) => return Poll::Ready(Control::peer_gone(err)),
                Err(RecvError::Timeout | RecvError::WriteBackpressure) => None,
            };
            let Some(item) = item else {
                return Poll::Ready(Control::peer_gone(err));
            };
            self.held = Some(Held {
                item,
                partial,
                timeout: sleep(self.io.cfg().shutdown_timeout()),
            });
        }
        if let Some(held) = &self.held {
            ready!(held.timeout.poll_elapsed(cx));
        }
        Poll::Ready(Control::peer_gone(err))
    }

    /// Updates incomplete-frame accounting and selects a read deadline after decoding.
    ///
    /// Streaming chunks retain frame progress; filter pauses suspend read deadlines
    /// and reset the rate budget so local delays are not charged to the peer.
    fn update_timer(&mut self, decoded: &Decoded<<Codec as Decoder>::Item>) {
        // parts of a streamed publish are read as one frame
        let item = decoded.item.is_some() && !self.codec.is_partial();
        self.timers.update_read(
            self.io.cfg(),
            item,
            decoded.remains as u32,
            decoded.consumed as u32,
        );

        // the filter chain pauses reading, the peer is not charged for it
        if !item && self.io.is_filter_paused() {
            if self.timers.active != Timer::Write {
                self.stop_timer();
            }
            self.timers.reset_read(self.io.cfg());
            return;
        }

        // keep-alive and frame read timers do not apply while a complete frame is handled
        let timer = self
            .timers
            .select(self.io.cfg(), !self.keepalive_timeout.is_zero(), item);
        self.set_timer(timer);
    }

    /// Starts the write timeout when write backpressure is enabled.
    ///
    /// Frames are not decoded during backpressure, so read-side timers are
    /// stopped when no write timeout is configured. The timeout does not run
    /// while the filter chain pauses writes, the peer is not charged for it,
    /// and starts over once writes resume.
    fn start_write_timer(&mut self) {
        let timeout = self.io.cfg().write_timeout();
        if timeout.is_zero() || self.io.is_filter_paused() {
            self.stop_timer();
        } else if self.timers.active != Timer::Write {
            log::trace!("{}: Start write timer {:?}", self.io.tag(), timeout);
            self.timers.active = Timer::Write;
            self.io.start_timer(timeout);
        }
    }

    /// Checks the write timeout during write backpressure, the timeout is
    /// suspended or resumed on a filter pause.
    fn poll_write_timeout(&mut self, cx: &mut Context<'_>) -> Result<(), MqttProtocolError> {
        if let Poll::Ready(IoStatusUpdate::Timeout) = self.io.poll_status_update(cx) {
            self.handle_timeout()?;
        }
        self.start_write_timer();
        Ok(())
    }

    /// Stops the dispatcher timer, if it is armed.
    fn stop_timer(&mut self) {
        if self.timers.active != Timer::Stopped {
            self.timers.active = Timer::Stopped;
            self.io.stop_timer();
        }
    }

    /// Arms the dispatcher timer for a read-side purpose, an armed timer
    /// with the same purpose keeps running.
    ///
    /// The keep-alive timer is suspended instead of stopped, re-arming it is
    /// cheaper than registering it again.
    fn set_timer(&mut self, timer: Timer) {
        if self.timers.active == timer {
            return;
        }
        self.timers.active = match timer {
            Timer::KeepAlive => {
                log::trace!(
                    "{}: Start keep-alive timer {:?}",
                    self.io.tag(),
                    self.keepalive_timeout
                );
                self.io.start_timer(self.keepalive_timeout);
                Timer::KeepAlive
            }
            Timer::FrameRead if let Some(params) = self.io.cfg().frame_read_rate() => {
                log::trace!(
                    "{}: Start frame read timer {:?}",
                    self.io.tag(),
                    params.timeout
                );
                self.io.start_timer(params.timeout);
                Timer::FrameRead
            }
            Timer::Stopped if matches!(self.timers.active, Timer::KeepAlive | Timer::Suspended) => {
                Timer::Suspended
            }
            _ => {
                self.io.stop_timer();
                Timer::Stopped
            }
        };
    }

    /// Handles a read timer expiry, a complete packet received together with the
    /// expiry wins over it.
    ///
    /// A part of a streamed packet is delivered but does not cancel the expiry,
    /// otherwise the expired timer is never armed again.
    fn decode_on_timeout(&mut self, cx: &mut Context<'_>) {
        // the buffered input is decoded first, a timer switched for the received
        // input has not expired
        match self.io.decode_item(&self.codec) {
            Ok(decoded) => {
                let timer = self.timers.active;
                self.update_timer(&decoded);
                if let Some(el) = decoded.item {
                    self.call_service(cx, el);
                }
                if self.timers.active == timer
                    && let Err(err) = self.handle_timeout()
                {
                    // an error of the call above is reported first
                    self.state.set_stop(Control::proto(err));
                }
            }
            Err(err) => self.stop(Control::proto(MqttProtocolError::Decode(err))),
        }
    }

    /// Handles an elapsed timer, extending a sufficient frame rate or returning a timeout error.
    ///
    /// Frame progress must exceed the configured byte rate to earn another period;
    /// a nonzero cumulative budget bounds those extensions. Stale write expirations
    /// after backpressure release or a filter pause do not fail the connection.
    fn handle_timeout(&mut self) -> Result<(), MqttProtocolError> {
        match self.timers.active {
            Timer::FrameRead => {
                let (Some(params), Some(p)) =
                    (self.io.cfg().frame_read_rate(), self.timers.read.progress())
                else {
                    self.timers.active = Timer::Stopped;
                    return Ok(());
                };

                // read rate, start timer for next period
                if p.consumed > params.rate {
                    let total = p.consumed;
                    p.consumed = 0;

                    if !params.max_timeout.is_zero() {
                        p.max_timeout = Seconds(p.max_timeout.0.saturating_sub(params.timeout.0));
                    }

                    if params.max_timeout.is_zero() || !p.max_timeout.is_zero() {
                        log::trace!(
                            "{}: Frame read rate {:?}, extend timer",
                            self.io.tag(),
                            total
                        );
                        self.io.start_timer(params.timeout);
                        return Ok(());
                    }
                    log::trace!("{}: Max payload timeout has been reached", self.io.tag());
                }
                Err(MqttProtocolError::ReadTimeout)
            }
            // backpressure can be released unnoticed while the service is paused
            Timer::Write if !self.io.is_write_backpressure() => {
                self.timers.active = Timer::Stopped;
                Ok(())
            }
            // the filter chain paused writes before the dispatcher noticed
            Timer::Write if self.io.is_filter_paused() => {
                self.stop_timer();
                Ok(())
            }
            Timer::Write => {
                log::trace!("{}: Write backpressure timeout", self.io.tag());
                Err(MqttProtocolError::WriteTimeout)
            }
            Timer::KeepAlive => {
                log::trace!("{}: Keep-alive error, stopping dispatcher", self.io.tag());
                Err(MqttProtocolError::KeepAliveTimeout)
            }
            Timer::Stopped | Timer::Suspended => Ok(()),
        }
    }
}

/// Unit tests for response ordering, readiness, deadlines, backpressure, and shutdown.
#[cfg(test)]
#[allow(clippy::items_after_statements)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::{cell::Cell, io, time::Duration};

    use ntex_bytes::{BytePages, Bytes, BytesMut};
    use ntex_io::{self as nio, IoConfig, testing::IoTest as Io};
    use ntex_service::{Ctx, IntoService, Service, cfg::SharedCfg, fn_service};
    use ntex_util::channel::{condition::Condition, oneshot};
    use ntex_util::time::{Millis, now, sleep, timeout};
    use rand::RngExt;

    use super::*;
    use crate::{control::Reason, error::DecodeError, error::EncodeError};

    /// Test io pair, the peer accepts up to 1024 bytes
    fn create() -> (Io, nio::Io) {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);
        (client, nio::Io::new(server, SharedCfg::new("DBG")))
    }

    /// Waits up to 1 second for the condition, returns its last value
    async fn wait_until(f: impl Fn() -> bool) -> bool {
        for _ in 0..100 {
            if f() {
                return true;
            }
            sleep(Millis(10)).await;
        }
        f()
    }

    /// Writes `data` every `step` until the dispatcher stops, up to 10 times
    async fn write_until_stopped(
        client: &Io,
        state: &nio::IoRef,
        data: &'static str,
        step: Millis,
    ) -> bool {
        for _ in 0..10 {
            if !state.is_active() {
                return true;
            }
            client.write(data);
            sleep(step).await;
        }
        !state.is_active()
    }

    /// Reads from the peer until `len` bytes are received
    async fn read_exact(client: &Io, len: usize) -> BytesMut {
        let mut buf = BytesMut::new();
        while buf.len() < len {
            let data = timeout(Millis(1000), client.read()).await.unwrap().unwrap();
            buf.extend_from_slice(&data);
        }
        buf
    }

    /// Pass-through codec treating all currently buffered bytes as one complete frame.
    #[derive(Debug, Copy, Clone)]
    struct BytesCodec;

    impl Encoder for BytesCodec {
        type Item = Bytes;
        type Error = EncodeError;

        #[inline]
        fn encode(&self, item: Bytes, dst: &mut BytePages) -> Result<(), Self::Error> {
            dst.append(item);
            Ok(())
        }
    }

    impl FrameState for BytesCodec {
        type Response = Bytes;
        type Queued = Bytes;
    }

    impl Decoder for BytesCodec {
        type Item = Bytes;
        type Error = DecodeError;

        fn decode(&self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
            if src.is_empty() {
                Ok(None)
            } else {
                Ok(Some(src.split_to(src.len())))
            }
        }
    }

    impl<U, E, Err> Dispatcher<U, E, Err>
    where
        U: Decoder<Error = DecodeError>
            + Encoder<Error = EncodeError>
            + FrameState
            + Clone
            + 'static,
        E: 'static,
        Err: 'static,
    {
        /// Creates test pipelines and returns the dispatcher with a shared transport handle.
        pub(crate) fn new_debug<P, C, F: IntoService<P, (), Request<U>>>(
            io: nio::Io,
            codec: U,
            service: F,
            control: C,
        ) -> (Self, nio::IoRef)
        where
            P: Service<(), Request<U>, Res = Option<Response<U>>, Error = DispatcherError<E>>
                + 'static,
            C: Service<(), Control<E>, Res = Option<ControlResponse<U>>, Error = Err> + 'static,
        {
            let rio = io.get_ref();
            let disp = Dispatcher::new(
                IoBoxed::from(io),
                codec,
                Pipeline::new((), service.into_service()),
                Pipeline::new((), control),
            );
            (disp, rio)
        }
    }

    /// STATEMENT: Delayed echo responses preserve all bytes and peer closure tears down the dispatcher.
    ///
    /// HOW:
    /// - Send two requests while their echo handlers are delayed and collect every response chunk.
    /// - Verify the concatenated responses match both requests, then close the peer and verify the server is dropped.
    #[ntex::test]
    async fn test_basic() {
        let (client, server) = create();
        client.write("GET /test HTTP/1\r\n\r\n");

        let (disp, _) = Dispatcher::new_debug(
            server,
            BytesCodec,
            fn_service(async move |msg: Bytes| {
                sleep(Millis(50)).await;
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        ntex_util::spawn(disp);
        sleep(Millis(25)).await;
        client.write("GET /test HTTP/1\r\n\r\n");

        // both responses are in flight, a late wakeup can read them at once
        let expected = b"GET /test HTTP/1\r\n\r\nGET /test HTTP/1\r\n\r\n";
        let mut buf = BytesMut::new();
        while buf.len() < expected.len() {
            let chunk = client.read().await.unwrap();
            assert!(!chunk.is_empty(), "connection is closed");
            buf.extend_from_slice(&chunk);
        }
        assert_eq!(buf, &expected[..]);

        client.close().await;
        assert!(client.is_server_dropped());
    }

    /// STATEMENT: Disconnect releases service-owned state even while response handlers are pending.
    ///
    /// HOW:
    /// - Start a delayed echo request, send another frame, and close the peer before the first call completes.
    /// - Verify the server is dropped and the shared lifetime probe records service-state release.
    #[ntex::test]
    async fn test_drop_connection() {
        let (client, server) = create();
        client.write("test");

        /// Signals when the service-owned probe clones have been released.
        #[derive(Clone)]
        struct OnDrop(Rc<Cell<bool>>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                if Rc::strong_count(&self.0) == 2 {
                    self.0.set(true);
                }
            }
        }
        let ops = Rc::new(Cell::new(false));
        let on_drop = OnDrop(ops.clone());

        let (disp, _) = Dispatcher::new_debug(
            server,
            BytesCodec,
            fn_service(async move |msg: Bytes| {
                let _on_drop = on_drop.clone();
                if msg == "test" {
                    sleep(Millis(500)).await;
                }
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        ntex_util::spawn(disp);
        sleep(Millis(25)).await;
        client.write("pl1");
        client.close().await;
        assert!(client.is_server_dropped());
        // service dropped?
        assert!(ops.get());
    }

    /// STATEMENT: Responses from concurrently pending ordered requests are emitted in request order.
    ///
    /// HOW:
    /// - Send three different requests, each echo handler waits for its own gate.
    /// - Complete the third and the second handler and verify that nothing is sent.
    /// - Complete the first one, verify the responses arrive in request order, then close the peer
    ///   and verify server teardown.
    #[ntex::test]
    async fn test_ordering() {
        let (client, server) = create();
        let gates = Rc::new([Condition::new(), Condition::new(), Condition::new()]);
        let gates2 = gates.clone();

        let (disp, _) = Dispatcher::new_debug(
            server,
            BytesCodec,
            fn_service(async move |msg: Bytes| {
                gates2[usize::from(msg[0] - b'1')].wait().await;
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        ntex_util::spawn(disp);

        for msg in ["1-first", "2-second", "3-third"] {
            client.write(msg);
            sleep(Millis(50)).await;
        }
        gates[2].notify(());
        sleep(Millis(50)).await;
        gates[1].notify(());
        sleep(Millis(50)).await;
        assert!(client.read_any().is_empty());

        gates[0].notify(());
        let expected = b"1-first2-second3-third";
        assert_eq!(read_exact(&client, expected.len()).await, &expected[..]);

        client.close().await;
        assert!(client.is_server_dropped());
    }

    /// STATEMENT: Disconnect control handling completes before pending publish handlers are dropped.
    ///
    /// HOW:
    /// - Record handler starts, delayed disconnect control completion, and handler-drop events for two pending publishes.
    /// - Repeat with an earlier delayed response occupying the locally polled call, and verify both cases record disconnect before the two drops.
    #[ntex::test]
    async fn test_disconnect_ordering() {
        /// Recorded handler, disconnect-control, and handler-drop events.
        #[derive(Debug, Copy, Clone, PartialEq, Eq)]
        enum Info {
            /// A gated publish handler has started.
            Publish,
            /// A publish handler's lifetime probe has been dropped.
            PublishDrop,
            /// The delayed disconnect control handler has completed.
            Disconnect,
        }

        /// Records a handler-drop event when a publish call is cancelled or completes.
        struct OnDrop(Rc<RefCell<Vec<Info>>>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                self.0.borrow_mut().push(Info::PublishDrop);
            }
        }

        let condition = Condition::default();
        let waiter = condition.wait();
        let ops = Rc::new(RefCell::new(Vec::new()));
        let ops2 = ops.clone();
        let ops3 = ops.clone();

        let run_server = async || -> Io {
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);

            let (disp, _) = Dispatcher::new_debug(
                nio::Io::new(server, SharedCfg::new("DBG")),
                BytesCodec,
                fn_service(async move |msg: Bytes| {
                    if msg == b"1" {
                        sleep(Millis(75)).await;
                    } else {
                        ops2.borrow_mut().push(Info::Publish);
                        let on_drop = OnDrop(ops2.clone());
                        waiter.clone().await;
                        drop(on_drop);
                    }
                    Ok::<_, DispatcherError<()>>(Some(msg))
                }),
                fn_service(async move |msg: Control<()>| {
                    if matches!(msg, Control::Stop(Reason::PeerGone(_))) {
                        sleep(Millis(25)).await;
                        ops3.borrow_mut().push(Info::Disconnect);
                    } else {
                        panic!()
                    }
                    Ok::<_, ()>(None)
                }),
            );
            ntex_util::spawn(async move {
                let _ = disp.await;
            });
            sleep(Millis(50)).await;

            client
        };
        let client = run_server.clone()().await;

        client.write("test");
        sleep(Millis(50)).await;
        client.write("test");
        sleep(Millis(50)).await;
        client.close().await;
        assert!(wait_until(|| client.is_server_dropped()).await);
        assert!(wait_until(|| ops.borrow().len() == 5).await);

        assert_eq!(
            &[
                Info::Publish,
                Info::Publish,
                Info::Disconnect,
                Info::PublishDrop,
                Info::PublishDrop
            ][..],
            &*ops.borrow()
        );

        // different options
        ops.borrow_mut().clear();
        let client = run_server().await;

        client.write("1");
        sleep(Millis(50)).await;

        client.write("test");
        sleep(Millis(50)).await;
        client.write("test");
        sleep(Millis(50)).await;
        client.close().await;
        assert!(wait_until(|| client.is_server_dropped()).await);
        assert!(wait_until(|| ops.borrow().len() == 5).await);

        assert_eq!(
            &[
                Info::Publish,
                Info::Publish,
                Info::Disconnect,
                Info::PublishDrop,
                Info::PublishDrop
            ][..],
            &*ops.borrow()
        );
    }

    /// STATEMENT: The shared transport handle can write independently and close the dispatcher connection.
    ///
    /// HOW:
    /// - Echo one request, then encode `test` directly through the transport handle and verify both responses.
    /// - Close the shared handle and verify the peer observes server teardown.
    #[ntex::test]
    async fn test_sink() {
        let (client, server) = create();
        client.write("GET /test HTTP/1\r\n\r\n");

        let (disp, io) = Dispatcher::new_debug(
            server,
            BytesCodec,
            fn_service(async move |msg: Bytes| Ok::<_, DispatcherError<()>>(Some(msg))),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        ntex_util::spawn(disp);

        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"GET /test HTTP/1\r\n\r\n"));

        assert!(io.encode(Bytes::from_static(b"test"), &BytesCodec).is_ok());
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"test"));

        io.close();
        sleep(Millis(150)).await;
        assert!(client.is_server_dropped());
    }

    /// STATEMENT: A request-service error flushes buffered output before closing the write side.
    ///
    /// HOW:
    /// - Queue an output frame while the peer accepts no bytes and make the request handler fail.
    /// - Allow writes, verify the queued frame is received and the write side closes, then close the peer and verify teardown.
    #[ntex::test]
    async fn test_err_in_service() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(0);
        client.write("GET /test HTTP/1\r\n\r\n");

        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG")),
            BytesCodec,
            fn_service(async move |_: Bytes| Err::<Option<Bytes>, _>(DispatcherError::Service(()))),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        ntex_util::spawn(disp);

        io.encode(Bytes::from_static(b"GET /test HTTP/1\r\n\r\n"), &BytesCodec)
            .unwrap();

        // buffer should be flushed
        client.remote_buffer_cap(1024);
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"GET /test HTTP/1\r\n\r\n"));

        // write side must be closed, dispatcher waiting for read side to close
        sleep(Millis(50)).await;
        assert!(client.is_closed());

        // close read side
        client.close().await;
        assert!(client.is_server_dropped());
    }

    /// STATEMENT: A failing service readiness check is not retried during shutdown and buffered output is flushed.
    ///
    /// HOW:
    /// - Use a counting service that fails readiness and pre-queue output while peer writes are blocked.
    /// - Allow writes, verify the output and write-side closure, close the peer, and verify readiness failed exactly once.
    #[ntex::test]
    async fn test_err_in_service_ready() {
        /// Service whose failing readiness check increments a shared counter.
        struct Srv(Rc<Cell<usize>>);

        impl Service<(), Bytes> for Srv {
            type Res = Option<Bytes>;
            type Error = DispatcherError<()>;

            async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), Self::Error> {
                self.0.set(self.0.get() + 1);
                Err(DispatcherError::Service(()))
            }

            async fn call(
                &self,
                _: Bytes,
                _: Ctx<'_, Self, ()>,
            ) -> Result<Option<Bytes>, Self::Error> {
                Ok(None)
            }
        }

        let (client, server) = Io::create();
        client.remote_buffer_cap(0);
        client.write("GET /test HTTP/1\r\n\r\n");

        let counter = Rc::new(Cell::new(0));

        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG")),
            BytesCodec,
            Srv(counter.clone()),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        io.encode(Bytes::from_static(b"GET /test HTTP/1\r\n\r\n"), &BytesCodec)
            .unwrap();
        ntex_util::spawn(disp);

        // buffer should be flushed
        client.remote_buffer_cap(1024);
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"GET /test HTTP/1\r\n\r\n"));

        // write side must be closed, dispatcher waiting for read side to close
        sleep(Millis(50)).await;
        assert!(client.is_closed());

        // close read side
        client.close().await;
        assert!(client.is_server_dropped());

        // service must be checked for readiness only once
        assert_eq!(counter.get(), 1);
    }

    /// STATEMENT: Request and control readiness are cached independently across decoded frames.
    ///
    /// HOW:
    /// - Wrap both pipelines with readiness counters, echo three frames, and verify each readiness check ran once.
    /// - Notify only the request pipeline, echo another frame, and verify only its readiness counter increments.
    #[ntex::test]
    async fn test_cached_readiness_across_frames() {
        /// Counts wrapped readiness checks and exposes an explicit invalidation notifier.
        struct CountReady<S>(S, Rc<Cell<usize>>, ntex_service::ReadyNotifier);

        impl<S: Service<(), R>, R> Service<(), R> for CountReady<S> {
            type Res = S::Res;
            type Error = S::Error;

            fn bind(&self, ctx: ntex_service::BindCtx<'_>) {
                ctx.subscribe(&self.2);
                ctx.bind(&self.0);
            }

            async fn ready(&self, ctx: Ctx<'_, Self>) -> Result<(), Self::Error> {
                self.1.set(self.1.get() + 1);
                ctx.ready(&self.0).await
            }

            async fn call(&self, req: R, ctx: Ctx<'_, Self>) -> Result<Self::Res, Self::Error> {
                ctx.call(&self.0, req).await
            }
        }

        let checks = Rc::new(Cell::new(0));
        let control_checks = Rc::new(Cell::new(0));
        let changed = ntex_service::ReadyNotifier::new();
        let (client, server) = create();
        let (disp, _) = Dispatcher::new_debug(
            server,
            BytesCodec,
            CountReady(
                fn_service(async |msg: Bytes| Ok::<_, DispatcherError<()>>(Some(msg))),
                checks.clone(),
                changed.clone(),
            ),
            CountReady(
                fn_service(async |_: Control<()>| Ok::<_, ()>(None)),
                control_checks.clone(),
                ntex_service::ReadyNotifier::new(),
            ),
        );
        ntex_util::spawn(disp);

        for _ in 0..3 {
            client.write("1");
            assert_eq!(client.read().await.unwrap(), Bytes::from_static(b"1"));
        }
        assert_eq!((checks.get(), control_checks.get()), (1, 1));
        changed.notify();
        client.write("2");
        assert_eq!(client.read().await.unwrap(), Bytes::from_static(b"2"));
        assert_eq!((checks.get(), control_checks.get()), (2, 1));
        client.close().await;
    }

    /// Control service, `busy` makes it not ready until `gate` is opened
    struct Ctl {
        /// Whether control readiness is blocked pending the test gate.
        busy: Rc<Cell<bool>>,
        /// Shared switch releasing blocked control readiness checks.
        gate: Rc<Cell<bool>>,
        /// Whether control readiness returns an error instead of waiting.
        fail: bool,
        /// Notifier invalidating cached control readiness when the test makes it busy.
        changed: ntex_service::ReadyNotifier,
    }

    impl Service<(), Control<()>> for Ctl {
        type Res = Option<Bytes>;
        type Error = ();

        fn bind(&self, ctx: ntex_service::BindCtx<'_>) {
            ctx.subscribe(&self.changed);
        }

        async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), ()> {
            if self.fail {
                return Err(());
            }
            while self.busy.get() {
                if self.gate.get() {
                    self.busy.set(false);
                } else {
                    sleep(Millis(5)).await;
                }
            }
            Ok(())
        }

        async fn call(&self, _: Control<()>, _: Ctx<'_, Self, ()>) -> Result<Option<Bytes>, ()> {
            Ok(None)
        }
    }

    /// STATEMENT: Control backpressure pauses new requests without blocking pending responses.
    ///
    /// HOW:
    /// - Make control readiness busy during the first delayed echo and verify its response is still written.
    /// - Send a second frame while control is busy and verify no handler starts or response arrives.
    /// - Open the control gate, verify the second echo is dispatched, and close the peer with a successful dispatcher result.
    #[ntex::test]
    async fn control_not_ready() {
        let (client, server) = create();
        client.write("1");

        let busy = Rc::new(Cell::new(false));
        let gate = Rc::new(Cell::new(false));
        let calls = Rc::new(Cell::new(0));
        let (busy2, calls2) = (busy.clone(), calls.clone());
        let changed = ntex_service::ReadyNotifier::new();
        let changed2 = changed.clone();
        let (disp, _) = Dispatcher::new_debug(
            server,
            BytesCodec,
            fn_service(async move |msg: Bytes| {
                busy2.set(true);
                changed2.notify();
                calls2.set(calls2.get() + 1);
                sleep(Millis(50)).await;
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            Ctl {
                busy: busy.clone(),
                gate: gate.clone(),
                fail: false,
                changed,
            },
        );
        let (tx, rx) = oneshot::channel();
        ntex_util::spawn(async move {
            let _ = tx.send(disp.await);
        });

        // response is written while control is not ready
        let buf = timeout(Millis(5_000), client.read())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(buf, Bytes::from_static(b"1"));
        assert!(busy.get());

        // reading is paused until control is ready
        client.write("2");
        sleep(Millis(50)).await;
        assert_eq!(client.read_any(), Bytes::new());
        assert_eq!(calls.get(), 1);

        gate.set(true);
        let buf = timeout(Millis(5_000), client.read())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(buf, Bytes::from_static(b"2"));
        assert_eq!(calls.get(), 2);

        client.close().await;
        assert_eq!(rx.await.unwrap(), Ok(()));
    }

    /// STATEMENT: Control readiness failure shuts down the dispatcher without dispatching buffered input.
    ///
    /// HOW:
    /// - Send one frame to a dispatcher whose control service immediately fails readiness.
    /// - Verify the dispatcher returns `Err(())`, writes no response, and closes the connection.
    #[ntex::test]
    async fn control_ready_err() {
        let (client, server) = create();
        client.write("1");

        let (disp, _) = Dispatcher::new_debug(
            server,
            BytesCodec,
            fn_service(async move |msg: Bytes| Ok::<_, DispatcherError<()>>(Some(msg))),
            Ctl {
                busy: Rc::default(),
                gate: Rc::default(),
                fail: true,
                changed: ntex_service::ReadyNotifier::new(),
            },
        );
        let res = timeout(Millis(500), disp).await.unwrap();
        assert_eq!(res, Err(()));
        assert_eq!(client.read_any(), Bytes::new());
        assert!(client.is_closed());
    }

    /// STATEMENT: A protocol error from request readiness is delivered to the control service as a stop reason.
    ///
    /// HOW:
    /// - Use a request service whose readiness returns `MqttProtocolError::ReadTimeout` and record protocol control messages.
    /// - Verify the dispatcher completes successfully, records exactly that timeout, and closes the peer.
    #[ntex::test]
    async fn test_protocol_err_in_service_ready() {
        /// Request service reporting a protocol error from readiness.
        struct Srv;

        impl Service<(), Bytes> for Srv {
            type Res = Option<Bytes>;
            type Error = DispatcherError<()>;

            async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), Self::Error> {
                Err(DispatcherError::Protocol(MqttProtocolError::ReadTimeout))
            }

            async fn call(&self, _: Bytes, _: Ctx<'_, Self, ()>) -> Result<Self::Res, Self::Error> {
                Ok(None)
            }
        }

        let (client, server) = create();

        let errs = Rc::new(RefCell::new(Vec::new()));
        let errs2 = errs.clone();
        let (disp, _) = Dispatcher::new_debug(
            server,
            BytesCodec,
            Srv,
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(err)) = msg {
                    errs2.borrow_mut().push(*err.get_ref());
                }
                Ok::<_, ()>(None)
            }),
        );
        let res = timeout(Millis(500), disp).await.unwrap();
        assert_eq!(res, Ok(()));
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::ReadTimeout]
        ));
        assert!(client.is_closed());
    }

    /// STATEMENT: Readiness failure during stop handling is observed once without replacing the stop result.
    ///
    /// HOW:
    /// - Trigger a decode failure, then have the delayed stop control handler invalidate request readiness and make it fail.
    /// - Verify the dispatcher completes successfully, the stop handler ran, readiness failed once, and the peer is closed.
    #[ntex::test]
    async fn test_err_in_service_ready_during_stop() {
        /// Counts readiness failures after the control handler signals that stopping has begun.
        struct Srv(Rc<Cell<bool>>, Rc<Cell<usize>>, ntex_service::ReadyNotifier);

        impl Service<(), Bytes> for Srv {
            type Res = Option<Bytes>;
            type Error = DispatcherError<()>;

            fn bind(&self, ctx: ntex_service::BindCtx<'_>) {
                ctx.subscribe(&self.2);
            }

            async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), Self::Error> {
                if self.0.get() {
                    self.1.set(self.1.get() + 1);
                    Err(DispatcherError::Service(()))
                } else {
                    Ok(())
                }
            }

            async fn call(&self, _: Bytes, _: Ctx<'_, Self, ()>) -> Result<Self::Res, Self::Error> {
                Ok(None)
            }
        }

        let (client, server) = create();

        let stopped = Rc::new(Cell::new(false));
        let stopped2 = stopped.clone();
        let changed = ntex_service::ReadyNotifier::new();
        let counter = Rc::new(Cell::new(0));
        let (disp, _) = Dispatcher::new_debug(
            server,
            ByteCodec,
            Srv(stopped.clone(), counter.clone(), changed.clone()),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(_)) = msg {
                    stopped2.set(true);
                    changed.notify();
                    sleep(Millis(100)).await;
                }
                Ok::<_, ()>(None)
            }),
        );
        client.write("E");
        let res = timeout(Millis(500), disp).await.unwrap();
        assert_eq!(res, Ok(()));
        assert!(stopped.get());
        assert_eq!(counter.get(), 1);
        assert!(client.is_closed());
    }

    /// STATEMENT: Large responses enable write backpressure and flushing below the watermark disables it.
    ///
    /// HOW:
    /// - Block peer writes, send requests, and produce a 65,536-byte response with a 32 KiB write watermark.
    /// - Verify input consumption and output buffer lengths while progressively allowing peer writes.
    /// - Verify the event log contains one request call followed by backpressure enable and disable notifications.
    #[ntex::test]
    async fn test_write_backpressure() {
        let (client, server) = Io::create();
        // do not allow to write to socket
        client.remote_buffer_cap(0);
        client.write("GET /test HTTP/1\r\n\r\n");

        let data = Arc::new(Mutex::new(RefCell::new(Vec::new())));
        let data2 = data.clone();
        let data3 = data.clone();

        let config = SharedCfg::new("DBG").add(
            IoConfig::new()
                .set_read_backpressure(8 * 1024)
                .set_write_backpressure(32 * 1024),
        );

        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, config),
            BytesCodec,
            fn_service(async move |_: Bytes| {
                data2.lock().unwrap().borrow_mut().push(0);
                let bytes = rand::rng()
                    .sample_iter(&rand::distr::Alphanumeric)
                    .take(65_536)
                    .map(char::from)
                    .collect::<String>();
                Ok::<_, DispatcherError<()>>(Some(Bytes::from(bytes)))
            }),
            fn_service(async move |msg: Control<()>| {
                if let Control::WrBackpressure(st) = msg {
                    if st.enabled() {
                        data3.lock().unwrap().borrow_mut().push(1);
                    } else {
                        data3.lock().unwrap().borrow_mut().push(2);
                    }
                }
                Ok::<_, ()>(None)
            }),
        );

        ntex_util::spawn(disp);

        let buf = client.read_any();
        assert_eq!(buf, Bytes::from_static(b""));
        client.write("GET /test HTTP/1\r\n\r\n");
        sleep(Millis(25)).await;

        // buf must be consumed
        assert_eq!(client.remote_buffer(|buf| buf.len()), 0);

        // response message
        assert_eq!(io.with_write_src(|buf| buf.len()).unwrap(), 65536);

        client.remote_buffer_cap(10240);
        sleep(Millis(50)).await;
        assert_eq!(io.with_write_src(|buf| buf.len()).unwrap(), 55296);

        client.remote_buffer_cap(45056);
        sleep(Millis(50)).await;
        assert_eq!(io.with_write_src(|buf| buf.len()).unwrap(), 10240);

        // backpressure disabled
        assert_eq!(&data.lock().unwrap().borrow()[..], &[0, 1, 2]);
    }

    /// STATEMENT: Peer closure wakes shutdown while a later response handler remains pending.
    ///
    /// HOW:
    /// - Echo a first request immediately, never complete the second handler, and verify only
    ///   `msg1` is received.
    /// - Close the peer and verify the dispatcher completes within two seconds.
    #[ntex::test]
    async fn test_shutdown_dispatcher_waker() {
        let (client, server) = Io::create();
        let server = nio::Io::new(server, SharedCfg::new("DBG"));
        client.remote_buffer_cap(1024);

        let calls = Rc::new(Cell::new(0));
        let calls2 = calls.clone();
        let _server_ref = server.get_ref();

        let (disp, _io) = Dispatcher::new_debug(
            server,
            BytesCodec,
            fn_service(async move |item: Bytes| {
                calls2.set(calls2.get() + 1);
                if calls2.get() > 1 {
                    std::future::pending::<()>().await;
                }
                Ok(Some(item))
            }),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        let done = spawn_disp(disp);

        // send first message
        client.write(b"msg1");
        sleep(Millis(25)).await;

        // send second message
        client.write(b"msg2");

        // receive response to first message
        sleep(Millis(150)).await;
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"msg1"));
        assert_eq!(calls.get(), 2);
        assert!(!done.get());

        // close read side
        client.close().await;
        assert_stops("second call is pending", &done).await;
    }

    /// STATEMENT: Complete frames received before the keep-alive deadline keep the connection active.
    ///
    /// HOW:
    /// - Configure a two-second keep-alive and send three echo frames 750 milliseconds apart.
    /// - Verify every response, then verify the connection stays open and no timeout event follows the three handler events.
    #[ntex::test]
    async fn test_keepalive() {
        let (client, server) = create();

        let data = Arc::new(Mutex::new(RefCell::new(Vec::new())));
        let data2 = data.clone();
        let data3 = data.clone();

        let (disp, _) = Dispatcher::new_debug(
            server,
            BytesCodec,
            fn_service(async move |msg: Bytes| {
                data2.lock().unwrap().borrow_mut().push(0);
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(err)) = msg
                    && matches!(err.get_ref(), &MqttProtocolError::KeepAliveTimeout)
                {
                    data3.lock().unwrap().borrow_mut().push(1);
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(async move {
            let _ = disp.keepalive_timeout(Seconds(2)).await;
        });

        client.write("1");
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"1"));
        sleep(Millis(750)).await;

        client.write("2");
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"2"));

        sleep(Millis(750)).await;
        client.write("3");
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"3"));

        sleep(Millis(750)).await;
        assert!(!client.is_closed());
        assert_eq!(&data.lock().unwrap().borrow()[..], &[0, 0, 0]);
    }

    /// Pass-through encoder whose decoder waits for the specified frame length in bytes.
    #[derive(Debug, Copy, Clone)]
    struct BytesLenCodec(usize);

    impl Encoder for BytesLenCodec {
        type Item = Bytes;
        type Error = EncodeError;

        #[inline]
        fn encode(&self, item: Bytes, dst: &mut BytePages) -> Result<(), Self::Error> {
            dst.append(item);
            Ok(())
        }
    }

    impl FrameState for BytesLenCodec {
        type Response = Bytes;
        type Queued = Bytes;
    }

    impl Decoder for BytesLenCodec {
        type Item = Bytes;
        type Error = DecodeError;

        fn decode(&self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
            if src.len() >= self.0 {
                Ok(Some(src.split_to(self.0)))
            } else {
                Ok(None)
            }
        }
    }

    /// Spawns a 64-byte-frame echo dispatcher and returns its peer, transport, and timeout log.
    fn timeout_dispatcher(cfg: IoConfig) -> (Io, nio::IoRef, Rc<RefCell<Vec<MqttProtocolError>>>) {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let errs = Rc::new(RefCell::new(Vec::new()));
        let errs2 = errs.clone();
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(cfg)),
            BytesLenCodec(64),
            fn_service(async move |msg: Bytes| Ok::<_, DispatcherError<()>>(Some(msg))),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(err)) = msg {
                    errs2.borrow_mut().push(*err.get_ref());
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);
        (client, state, errs)
    }

    /// STATEMENT: A frame received together with the keep-alive expiry is dispatched instead of
    /// stopping the connection.
    ///
    /// HOW:
    /// - Start an echo dispatcher with keep-alive, write a full frame and signal the dispatcher
    ///   timeout in the same task turn, so the frame is buffered when the timeout is reported.
    /// - Verify the frame is echoed, the connection stays active and no protocol error is recorded.
    #[ntex::test]
    async fn test_keepalive_expiry_with_buffered_frame() {
        let (client, state, errs) =
            timeout_dispatcher(IoConfig::new().set_keepalive_timeout(Seconds(5)));
        sleep(Millis(50)).await;

        client.write(Bytes::from(vec![b'a'; 64]));
        state.notify_timeout();

        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from(vec![b'a'; 64]));
        sleep(Millis(50)).await;
        assert!(state.is_active());
        assert!(errs.borrow().is_empty());
    }

    /// STATEMENT: A keep-alive expiry without buffered input still stops the connection.
    ///
    /// HOW:
    /// - Start an idle echo dispatcher with keep-alive and signal the dispatcher timeout.
    /// - Verify the dispatcher stops with exactly `MqttProtocolError::KeepAliveTimeout`.
    #[ntex::test]
    async fn test_keepalive_expiry_without_input() {
        let (_client, state, errs) =
            timeout_dispatcher(IoConfig::new().set_keepalive_timeout(Seconds(5)));
        sleep(Millis(50)).await;

        state.notify_timeout();
        assert!(wait_until(|| !errs.borrow().is_empty()).await);
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::KeepAliveTimeout]
        ));
    }

    /// STATEMENT: A partial frame received together with the keep-alive expiry switches to the
    /// frame-read timer instead of stopping the connection.
    ///
    /// HOW:
    /// - Configure keep-alive and a frame-read rate, write half of a frame and signal the
    ///   dispatcher timeout in the same task turn.
    /// - Verify the connection stays active, then send the rest and verify the frame is echoed.
    /// - Repeat with a one-second read period, do not send the rest and verify that the connection
    ///   stops with `ReadTimeout` before the keep-alive timeout.
    #[ntex::test]
    async fn test_keepalive_expiry_with_partial_frame() {
        let (client, state, errs) = timeout_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds(5))
                .set_frame_read_rate(Seconds(5), Seconds::ZERO, 16),
        );
        sleep(Millis(50)).await;

        client.write(Bytes::from(vec![b'a'; 32]));
        state.notify_timeout();
        sleep(Millis(50)).await;
        assert!(state.is_active());
        assert!(errs.borrow().is_empty());

        client.write(Bytes::from(vec![b'b'; 32]));
        let buf = client.read().await.unwrap();
        assert_eq!(&buf[..32], &[b'a'; 32][..]);
        assert_eq!(&buf[32..], &[b'b'; 32][..]);
        assert!(errs.borrow().is_empty());

        let (client, state, errs) = timeout_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds(5))
                .set_frame_read_rate(Seconds(1), Seconds::ZERO, 32),
        );
        sleep(Millis(50)).await;

        client.write(Bytes::from(vec![b'a'; 32]));
        state.notify_timeout();
        sleep(Millis(50)).await;
        assert!(state.is_active());
        sleep(Millis(1000)).await;
        assert!(wait_until(|| !state.is_active()).await);
        assert_eq!(&errs.borrow()[..], &[MqttProtocolError::ReadTimeout]);
    }

    /// Decodes one byte per item, `p` and `P` are followed by more parts of a
    /// streamed packet, `p` is a `QoS 0` publish
    #[derive(Clone, Default)]
    struct ChunkCodec {
        /// More parts of the last item follow.
        partial: Rc<Cell<bool>>,
        /// Set once the incomplete payload is failed.
        failed: Rc<Cell<bool>>,
    }

    impl Encoder for ChunkCodec {
        type Item = Bytes;
        type Error = EncodeError;

        fn encode(&self, item: Bytes, dst: &mut BytePages) -> Result<(), Self::Error> {
            dst.append(item);
            Ok(())
        }
    }

    impl FrameState for ChunkCodec {
        type Response = Bytes;
        type Queued = Bytes;

        fn is_partial(&self) -> bool {
            self.partial.get()
        }

        fn publish_qos(&self, item: &Bytes) -> Option<QoS> {
            (item == "p").then_some(QoS::AtMostOnce)
        }

        fn fail_payload(&self) {
            self.failed.set(true);
        }
    }

    impl Decoder for ChunkCodec {
        type Item = Bytes;
        type Error = DecodeError;

        fn decode(&self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
            if src.is_empty() {
                Ok(None)
            } else {
                self.partial.set(src[0] == b'p' || src[0] == b'P');
                Ok(Some(src.split_to(1)))
            }
        }
    }

    /// Spawns a chunk-aware dispatcher with no responses and records protocol stop reasons.
    fn chunk_dispatcher(cfg: IoConfig) -> (Io, nio::IoRef, Rc<RefCell<Vec<MqttProtocolError>>>) {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let errs = Rc::new(RefCell::new(Vec::new()));
        let errs2 = errs.clone();
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(cfg)),
            ChunkCodec::default(),
            fn_service(async move |_: Bytes| Ok::<_, DispatcherError<()>>(None)),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(err)) = msg {
                    errs2.borrow_mut().push(*err.get_ref());
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);
        (client, state, errs)
    }

    /// Writes `data` and expires the dispatcher timer in the same task turn. The running
    /// timer is stopped as after a real expiry, otherwise it fires later.
    fn write_with_expiry(client: &Io, state: &nio::IoRef, data: &'static str) {
        client.write(data);
        state.stop_timer();
        state.notify_timeout();
    }

    /// STATEMENT: Every complete frame restarts the keep-alive deadline, and a connection that
    /// goes idle after frames still expires.
    ///
    /// HOW:
    /// - Configure a one-second keep-alive and send eight complete frames 300 milliseconds apart.
    /// - Verify the connection outlives the first deadline, then stop sending and verify it stops
    ///   with a single `KeepAliveTimeout`.
    #[ntex::test]
    async fn test_keepalive_expiry_after_frames() {
        let (client, state, errs) =
            chunk_dispatcher(IoConfig::new().set_keepalive_timeout(Seconds(1)));

        for _ in 0..8 {
            client.write("c");
            sleep(Millis(300)).await;
        }
        assert!(state.is_active());
        assert!(errs.borrow().is_empty());

        sleep(Millis(1000)).await;
        assert!(wait_until(|| !state.is_active()).await);
        assert_eq!(&errs.borrow()[..], &[MqttProtocolError::KeepAliveTimeout]);
    }

    /// STATEMENT: A part of a streamed packet received together with the keep-alive expiry is
    /// delivered and does not keep the connection open.
    ///
    /// HOW:
    /// - Record decoded items and protocol errors of a dispatcher with a five-second keep-alive.
    /// - Write a partial `p` item together with the expiry.
    /// - Verify the item is delivered first, followed by a single `KeepAliveTimeout`.
    #[ntex::test]
    async fn test_keepalive_expiry_with_partial_item() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);
        let events = Rc::new(RefCell::new(Vec::new()));
        let (items, errs) = (events.clone(), events.clone());
        let cfg = IoConfig::new().set_keepalive_timeout(Seconds(5));
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(cfg)),
            ChunkCodec::default(),
            fn_service(async move |item: Bytes| {
                items.borrow_mut().push(format!("{item:?}"));
                Ok::<_, DispatcherError<()>>(None)
            }),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(err)) = msg {
                    errs.borrow_mut().push(format!("{:?}", err.get_ref()));
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);
        sleep(Millis(50)).await;

        write_with_expiry(&client, &state, "p");
        assert!(wait_until(|| !state.is_active()).await);
        assert_eq!(&events.borrow()[..], &["b\"p\"", "KeepAliveTimeout"]);
    }

    /// STATEMENT: A part of a streamed packet received together with the frame-read expiry
    /// extends the deadline only if the rate is sufficient, and the extended timer still expires.
    ///
    /// HOW:
    /// - Require more than two bytes per one-second period without a cumulative budget.
    /// - Expire the timer together with a sufficient `ppp` write and verify the connection stays active.
    /// - Send nothing more and verify the next period ends with a single `ReadTimeout`.
    /// - Repeat with an insufficient `p` write and a five-second period, and verify the connection
    ///   stops without waiting for another period.
    #[ntex::test]
    async fn test_read_rate_expiry_with_partial_item() {
        let (client, state, errs) = chunk_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_frame_read_rate(Seconds(1), Seconds::ZERO, 2),
        );
        client.write("p");
        sleep(Millis(50)).await;
        write_with_expiry(&client, &state, "ppp");
        sleep(Millis(50)).await;
        assert!(state.is_active());

        sleep(Millis(1000)).await;
        assert!(wait_until(|| !state.is_active()).await);
        assert_eq!(&errs.borrow()[..], &[MqttProtocolError::ReadTimeout]);

        let (client, state, errs) = chunk_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_frame_read_rate(Seconds(5), Seconds::ZERO, 2),
        );
        client.write("p");
        sleep(Millis(50)).await;
        write_with_expiry(&client, &state, "p");
        assert!(wait_until(|| !state.is_active()).await);
        assert_eq!(&errs.borrow()[..], &[MqttProtocolError::ReadTimeout]);
    }

    /// STATEMENT: Parts of a streamed packet received together with every frame-read expiry
    /// cannot exceed the cumulative deadline.
    ///
    /// HOW:
    /// - Configure five-second rate periods and a ten-second budget.
    /// - Expire the timer together with a sufficient `ppp` write and verify the connection stays active.
    /// - Repeat it and verify the used-up budget stops the connection with a single `ReadTimeout`.
    #[ntex::test]
    async fn test_read_rate_max_timeout_with_partial_items() {
        let (client, state, errs) = chunk_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_frame_read_rate(Seconds(5), Seconds(10), 2),
        );
        client.write("p");
        sleep(Millis(50)).await;
        write_with_expiry(&client, &state, "ppp");
        sleep(Millis(50)).await;
        assert!(state.is_active());

        write_with_expiry(&client, &state, "ppp");
        assert!(wait_until(|| !state.is_active()).await);
        assert_eq!(&errs.borrow()[..], &[MqttProtocolError::ReadTimeout]);
    }

    /// STATEMENT: Payload parts do not restart the keep-alive deadline for an incomplete packet.
    ///
    /// HOW:
    /// - Send `p` chunks through `ChunkCodec` with a one-second keep-alive and verify the connection initially remains active.
    /// - Keep sending partial chunks until the dispatcher stops and verify the sole protocol error is `MqttProtocolError::KeepAliveTimeout`.
    #[ntex::test]
    async fn test_keepalive_partial_items() {
        let (client, state, errs) =
            chunk_dispatcher(IoConfig::new().set_keepalive_timeout(Seconds(1)));

        for _ in 0..2 {
            client.write("p");
            sleep(Millis(300)).await;
        }
        assert!(state.is_active());

        // parts of a streamed packet do not reset keep-alive
        assert!(write_until_stopped(&client, &state, "p", Millis(300)).await);
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::KeepAliveTimeout]
        ));
    }

    /// STATEMENT: Finishing a streamed packet lets subsequent complete packets refresh keep-alive.
    ///
    /// HOW:
    /// - Send two partial `p` chunks, finish with `e`, and then send complete `c` packets at 300-millisecond intervals.
    /// - Verify the connection remains active beyond the original deadline with no protocol errors.
    #[ntex::test]
    async fn test_keepalive_after_partial_items() {
        let (client, state, errs) =
            chunk_dispatcher(IoConfig::new().set_keepalive_timeout(Seconds(1)));

        for _ in 0..2 {
            client.write("p");
            sleep(Millis(300)).await;
        }
        client.write("e");
        for _ in 0..5 {
            sleep(Millis(300)).await;
            client.write("c");
        }
        assert!(state.is_active());
        assert!(errs.borrow().is_empty());
    }

    /// STATEMENT: The cumulative frame-read deadline bounds a streamed packet even when its byte rate is sufficient.
    ///
    /// HOW:
    /// - Configure one-second rate periods and a two-second budget, then send `ppp` chunks every 400 milliseconds.
    /// - Verify the connection outlives the first period and stops after the second one with
    ///   exactly `MqttProtocolError::ReadTimeout`.
    #[ntex::test]
    async fn test_read_rate_partial_items() {
        let (client, state, errs) = chunk_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_frame_read_rate(Seconds(1), Seconds(2), 2),
        );

        let start = std::time::Instant::now();
        for _ in 0..2 {
            client.write("ppp");
            sleep(Millis(400)).await;
        }
        assert!(state.is_active());

        // the frame read rate is satisfied until the max timeout
        assert!(write_until_stopped(&client, &state, "ppp", Millis(400)).await);
        let elapsed = start.elapsed();
        // the first period ends after 1 second, the second one after 2
        assert!(elapsed > Duration::from_millis(1500), "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(3500), "{elapsed:?}");
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::ReadTimeout]
        ));
    }

    /// STATEMENT: A streamed packet below the required byte rate times out without a cumulative budget.
    ///
    /// HOW:
    /// - Configure a rate of two bytes per one-second period and send only one partial `p` chunk.
    /// - Wait for shutdown and verify the only protocol error is `MqttProtocolError::ReadTimeout`.
    #[ntex::test]
    async fn test_read_rate_slow_partial_items() {
        let (client, state, errs) = chunk_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_frame_read_rate(Seconds(1), Seconds::ZERO, 2),
        );

        client.write("p");
        sleep(Millis(1000)).await;
        assert!(wait_until(|| !state.is_active()).await);
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::ReadTimeout]
        ));
    }

    /// STATEMENT: An incomplete fixed-length frame cannot extend reading beyond its cumulative deadline.
    ///
    /// HOW:
    /// - Use a 64-byte decoder with one-second rate periods and a two-second budget, sending three bytes every 400 milliseconds.
    /// - Verify the connection outlives the first period and stops after the second one with
    ///   exactly `MqttProtocolError::ReadTimeout`.
    #[ntex::test]
    async fn test_read_rate_max_timeout() {
        let (client, state, errs) = timeout_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_frame_read_rate(Seconds(1), Seconds(2), 2),
        );

        let start = std::time::Instant::now();
        for _ in 0..2 {
            client.write("123");
            sleep(Millis(400)).await;
        }
        assert!(state.is_active());

        // the frame read rate is satisfied until the max timeout
        assert!(write_until_stopped(&client, &state, "123", Millis(400)).await);
        let elapsed = start.elapsed();
        // the first period ends after 1 second, the second one after 2
        assert!(elapsed > Duration::from_millis(1500), "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(3500), "{elapsed:?}");
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::ReadTimeout]
        ));
    }

    /// STATEMENT: Bytes consumed without producing a decoded item still satisfy the frame-read rate.
    ///
    /// HOW:
    /// - Use a codec that clears every input buffer and send three bytes every 400 milliseconds with no cumulative budget.
    /// - Verify the connection stays active while bytes arrive, then stop sending and verify a single `MqttProtocolError::ReadTimeout`.
    #[ntex::test]
    async fn test_read_rate_codec_consumed() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        /// Consumes every input byte without completing a frame, exercising rate accounting.
        #[derive(Clone)]
        struct ConsumingCodec;

        impl Encoder for ConsumingCodec {
            type Item = Bytes;
            type Error = EncodeError;

            fn encode(&self, item: Bytes, dst: &mut BytePages) -> Result<(), Self::Error> {
                dst.append(item);
                Ok(())
            }
        }

        impl FrameState for ConsumingCodec {
            type Response = Bytes;
            type Queued = Bytes;
        }

        impl Decoder for ConsumingCodec {
            type Item = Bytes;
            type Error = DecodeError;

            fn decode(&self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
                // consume input, frames are never complete
                src.clear();
                Ok(None)
            }
        }

        let errs = Rc::new(RefCell::new(Vec::new()));
        let errs2 = errs.clone();
        let cfg = IoConfig::new()
            .set_keepalive_timeout(Seconds::ZERO)
            .set_frame_read_rate(Seconds(1), Seconds::ZERO, 2);
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(cfg)),
            ConsumingCodec,
            fn_service(async move |msg: Bytes| Ok::<_, DispatcherError<()>>(Some(msg))),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(err)) = msg {
                    errs2.borrow_mut().push(*err.get_ref());
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);

        for _ in 0..6 {
            client.write("123");
            sleep(Millis(400)).await;
        }
        assert!(state.is_active());

        // data stops, read rate is not satisfied
        sleep(Millis(2500)).await;
        assert!(!state.is_active());
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::ReadTimeout]
        ));
    }

    /// STATEMENT: Receiving bytes of an incomplete frame does not restart keep-alive.
    ///
    /// HOW:
    /// - Use a 64-byte decoder with a one-second keep-alive and send one byte every 300 milliseconds.
    /// - Verify the connection initially remains active, then stops with exactly `MqttProtocolError::KeepAliveTimeout`.
    #[ntex::test]
    async fn test_keepalive_partial_frame() {
        let (client, state, errs) =
            timeout_dispatcher(IoConfig::new().set_keepalive_timeout(Seconds(1)));

        for _ in 0..2 {
            client.write("1");
            sleep(Millis(300)).await;
        }
        assert!(state.is_active());

        // received bytes of an incomplete frame do not reset keep-alive
        assert!(write_until_stopped(&client, &state, "1", Millis(300)).await);
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::KeepAliveTimeout]
        ));
    }

    /// STATEMENT: Disabled keep-alive is not armed after a partially received frame completes.
    ///
    /// HOW:
    /// - Disable keep-alive, enable frame-rate tracking, and complete a two-byte frame in two writes.
    /// - Verify the echoed bytes and, after two idle seconds, verify the log contains only the
    ///   successful handler event and no stop of any kind.
    #[ntex::test]
    async fn test_no_keepalive_err_after_frame_timeout() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let data = Arc::new(Mutex::new(RefCell::new(Vec::new())));
        let data2 = data.clone();
        let data3 = data.clone();

        let config = SharedCfg::new("BDG").add(
            IoConfig::new()
                .set_keepalive_timeout(Seconds(0))
                .set_frame_read_rate(Seconds(1), Seconds(2), 2),
        );

        let (disp, _) = Dispatcher::new_debug(
            nio::Io::new(server, config),
            BytesLenCodec(2),
            fn_service(async move |msg: Bytes| {
                data2.lock().unwrap().borrow_mut().push(0);
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |msg: Control<()>| {
                if matches!(msg, Control::Stop(_)) {
                    data3.lock().unwrap().borrow_mut().push(1);
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);

        client.write("1");
        sleep(Millis(250)).await;
        client.write("2");
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"12"));
        sleep(Millis(2000)).await;

        assert_eq!(&data.lock().unwrap().borrow()[..], &[0]);
    }

    /// STATEMENT: A service-induced read pause restores the cumulative frame-read budget.
    ///
    /// HOW:
    /// - Begin a 16-byte frame, consume one rate period, then invalidate service readiness and pause it with a condition.
    /// - Resume readiness, send the remaining bytes across further periods, and verify the connection remains active without errors.
    /// - Complete the frame and verify the full 16-byte echo.
    #[ntex::test]
    async fn test_read_rate_reset_on_pause() {
        /// Echo service whose readiness can be paused through a shared flag and condition.
        struct Srv(Rc<Cell<bool>>, Condition<()>, ntex_service::ReadyNotifier);

        impl Service<(), Bytes> for Srv {
            type Res = Option<Bytes>;
            type Error = DispatcherError<()>;

            fn bind(&self, ctx: ntex_service::BindCtx<'_>) {
                ctx.subscribe(&self.2);
            }

            async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), Self::Error> {
                if self.0.get() {
                    self.1.wait().await;
                }
                Ok(())
            }

            async fn call(
                &self,
                msg: Bytes,
                _: Ctx<'_, Self, ()>,
            ) -> Result<Self::Res, Self::Error> {
                Ok(Some(msg))
            }
        }

        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let errs = Rc::new(RefCell::new(Vec::new()));
        let errs2 = errs.clone();
        let paused = Rc::new(Cell::new(false));
        let changed = ntex_service::ReadyNotifier::new();
        let cond = Condition::new();
        let config = SharedCfg::new("DBG").add(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_frame_read_rate(Seconds(1), Seconds(2), 2),
        );
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, config),
            BytesLenCodec(16),
            Srv(paused.clone(), cond.clone(), changed.clone()),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(err)) = msg {
                    errs2.borrow_mut().push(*err.get_ref());
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);

        // first period is extended, one second of the budget is left
        client.write("123");
        sleep(Millis(1200)).await;
        client.write("456");
        sleep(Millis(100)).await;

        // pause restarts the budget
        paused.set(true);
        changed.notify();
        client.write("7");
        sleep(Millis(300)).await;
        paused.set(false);
        changed.notify();
        cond.notify(());

        // two more periods fit into the restarted budget
        sleep(Millis(200)).await;
        client.write("abc");
        sleep(Millis(1000)).await;
        client.write("def");
        sleep(Millis(200)).await;
        assert!(state.is_active(), "{:?}", errs.borrow());
        assert!(errs.borrow().is_empty());

        client.write("ghi");
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"1234567abcdefghi"));
    }

    /// STATEMENT: A complete frame succeeds before a later slow partial frame triggers read timeout.
    ///
    /// HOW:
    /// - Echo one complete eight-byte frame, then send an incomplete frame in progressively delayed pieces under a frame-rate deadline.
    /// - Verify the connection is active during initial progress, then closes with one handler event followed by one read-timeout event.
    #[ntex::test]
    async fn test_read_timeout() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let data = Arc::new(Mutex::new(RefCell::new(Vec::new())));
        let data2 = data.clone();
        let data3 = data.clone();

        let config = SharedCfg::new("DBG").add(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_frame_read_rate(Seconds(1), Seconds(2), 2),
        );

        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, config),
            BytesLenCodec(8),
            fn_service(async move |msg: Bytes| {
                data2.lock().unwrap().borrow_mut().push(0);
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(err)) = msg
                    && matches!(err.get_ref(), &MqttProtocolError::ReadTimeout)
                {
                    data3.lock().unwrap().borrow_mut().push(1);
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);

        client.write("12345678");
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"12345678"));

        client.write("1");
        sleep(Millis(500)).await;
        assert!(state.is_active());
        client.write("23");
        sleep(Millis(1000)).await;
        assert!(state.is_active());
        client.write("4");
        sleep(Millis(2000)).await;

        // write side must be closed, dispatcher should fail with the frame read timeout
        assert!(!state.is_active());
        assert!(client.is_closed());
        assert_eq!(&data.lock().unwrap().borrow()[..], &[0, 1]);
    }

    /// STATEMENT: Stopping during an incomplete frame releases dispatcher-owned service state.
    ///
    /// HOW:
    /// - Disable keep-alive, use a two-byte decoder, send only one byte, and close the peer.
    /// - Wait briefly and verify the service lifetime probe was dropped.
    #[ntex::test]
    async fn stop_with_partial_frame_drops_service() {
        /// Marks a shared flag when dispatcher-owned service state is released.
        #[derive(Clone)]
        struct OnDrop(Arc<AtomicBool>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let data = Arc::new(AtomicBool::new(false));
        let data2 = OnDrop(data.clone());

        let config = SharedCfg::new("DBG").add(
            IoConfig::new()
                .set_keepalive_timeout(Seconds(0))
                .set_frame_read_rate(Seconds(1), Seconds(2), 2),
        );

        let (disp, _) = Dispatcher::new_debug(
            nio::Io::new(server, config),
            BytesLenCodec(2),
            fn_service(async move |msg: Bytes| {
                let data = data2.clone();
                sleep(Millis(99_9999)).await;
                drop(data);
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        ntex_util::spawn(disp);

        client.write("1");
        client.close().await;
        sleep(Millis(250)).await;

        assert!(&data.load(Ordering::Relaxed));
    }

    /// One-byte decoder with decode failure on `E`, encode failure on `X`, unordered `q`,
    /// `QoS 0` publish `p`, and last item `z`.
    #[derive(Clone)]
    struct ByteCodec;

    impl Encoder for ByteCodec {
        type Item = Bytes;
        type Error = EncodeError;

        fn encode(&self, item: Bytes, dst: &mut BytePages) -> Result<(), Self::Error> {
            if item == "X" {
                return Err(EncodeError::MalformedPacket);
            }
            dst.append(item);
            Ok(())
        }
    }

    impl FrameState for ByteCodec {
        type Response = Bytes;
        type Queued = Bytes;

        fn is_ordered(&self, item: &Bytes) -> bool {
            item != "q"
        }

        fn is_last(&self, item: &Bytes) -> bool {
            item == "z"
        }

        fn publish_qos(&self, item: &Bytes) -> Option<QoS> {
            (item == "p").then_some(QoS::AtMostOnce)
        }
    }

    impl Decoder for ByteCodec {
        type Item = Bytes;
        type Error = DecodeError;

        fn decode(&self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
            match src.first() {
                None => Ok(None),
                Some(b'E') => Err(DecodeError::MalformedPacket),
                Some(_) => Ok(Some(src.split_to(1))),
            }
        }
    }

    /// Marks cancellation or completion of a monitored pending service call.
    struct OnDropFlag(Rc<Cell<bool>>);
    impl Drop for OnDropFlag {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    /// Service that responds to `w` immediately and never completes other calls
    fn pending_service(
        dropped: Rc<Cell<bool>>,
    ) -> impl Service<(), Bytes, Res = Option<Bytes>, Error = DispatcherError<()>> {
        fn_service(move |msg: Bytes| {
            let dropped = dropped.clone();
            async move {
                if msg == Bytes::from_static(b"w") {
                    return Ok(Some(Bytes::from_static(b"response")));
                }
                // the first call is polled by the dispatcher, others are spawned
                let _guard = (msg == Bytes::from_static(b"2")).then(|| OnDropFlag(dropped));
                std::future::pending::<()>().await;
                Ok::<_, DispatcherError<()>>(None)
            }
        })
    }

    /// STATEMENT: A spawned response encoding failure stops the dispatcher while later calls are still pending.
    ///
    /// HOW:
    /// - Send `aXc` with delayed handlers and a codec that cannot encode `X`.
    /// - Verify shutdown reports `EncodeError::MalformedPacket` and the earlier `a` response was still delivered.
    #[ntex::test]
    async fn encode_error_in_spawned_call() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let errs = Rc::new(RefCell::new(Vec::new()));
        let errs2 = errs.clone();
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(IoConfig::new())),
            ByteCodec,
            fn_service(async move |msg: Bytes| {
                let delay = match &msg[..] {
                    b"a" => 50,
                    b"X" => 100,
                    _ => 10_000,
                };
                sleep(Millis(delay)).await;
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(Reason::Protocol(err)) = msg {
                    errs2.borrow_mut().push(*err.get_ref());
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);

        client.write("aXc");
        sleep(Millis(300)).await;
        assert!(!state.is_active());
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::Encode(EncodeError::MalformedPacket)]
        ));
        assert_eq!(client.read().await.unwrap(), Bytes::from_static(b"a"));
    }

    /// STATEMENT: The first completed request error remains the sole reported stop reason.
    ///
    /// HOW:
    /// - Keep the first request pending, then make a service error and a protocol error complete after equal delays.
    /// - Verify the dispatcher stops and the control log records only the first service-error reason.
    #[ntex::test]
    async fn first_error_is_kept() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let msgs = Rc::new(RefCell::new(Vec::new()));
        let msgs2 = msgs.clone();
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(IoConfig::new())),
            ByteCodec,
            fn_service(async move |msg: Bytes| match &msg[..] {
                b"b" => {
                    sleep(Millis(50)).await;
                    Err(DispatcherError::Service(()))
                }
                b"c" => {
                    sleep(Millis(50)).await;
                    Err(DispatcherError::Protocol(
                        MqttProtocolError::KeepAliveTimeout,
                    ))
                }
                _ => {
                    sleep(Millis(10_000)).await;
                    Ok(None)
                }
            }),
            fn_service(async move |msg: Control<()>| {
                if let Control::Stop(reason) = msg {
                    msgs2.borrow_mut().push(matches!(reason, Reason::Error(_)));
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);

        client.write("abc");
        sleep(Millis(300)).await;
        assert!(!state.is_active());
        assert_eq!(&msgs.borrow()[..], &[true]);
    }

    /// STATEMENT: A pending request error is reported without waiting for blocked output to flush.
    ///
    /// HOW:
    /// - Keep an ordered request pending and let an unordered response fill the write buffer while the peer accepts no bytes.
    /// - Verify backpressure is enabled, then release the failing call and verify the stop-error message follows immediately with no peer output.
    #[ntex::test]
    async fn error_during_write_backpressure() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(0);

        let msgs = Rc::new(RefCell::new(Vec::new()));
        let msgs2 = msgs.clone();
        let condition = Condition::new();
        let waiter = condition.wait();
        let (disp, _io) = Dispatcher::new_debug(
            nio::Io::new(
                server,
                SharedCfg::new("DBG").add(IoConfig::new().set_write_backpressure(1024)),
            ),
            ByteCodec,
            fn_service(async move |msg: Bytes| match &msg[..] {
                b"b" => {
                    waiter.clone().await;
                    Err(DispatcherError::Service(()))
                }
                _ => Ok(Some(Bytes::from(vec![b'x'; 64 * 1024]))),
            }),
            fn_service(async move |msg: Control<()>| {
                match msg {
                    Control::WrBackpressure(st) => msgs2.borrow_mut().push(if st.enabled() {
                        "wr-enabled"
                    } else {
                        "wr-disabled"
                    }),
                    Control::Stop(Reason::Error(_)) => msgs2.borrow_mut().push("stop-error"),
                    Control::Stop(_) => msgs2.borrow_mut().push("stop"),
                }
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(disp);

        // the unordered response of "q" is written while "b" is pending
        client.write("bq");
        for _ in 0..100 {
            if !msgs.borrow().is_empty() {
                break;
            }
            sleep(Millis(10)).await;
        }
        assert_eq!(&msgs.borrow()[..], &["wr-enabled"]);

        // the peer does not read, the error is not delayed by backpressure
        condition.notify(());
        for _ in 0..100 {
            if msgs.borrow().len() > 1 {
                break;
            }
            sleep(Millis(10)).await;
        }
        assert_eq!(&msgs.borrow()[..], &["wr-enabled", "stop-error"]);
        assert!(client.read_any().is_empty());
    }

    /// STATEMENT: Shutdown cancels spawned calls even when stopping precedes their first task poll.
    ///
    /// HOW:
    /// - Block peer writes and send `w12E` so decoding, spawning pending handlers, and the decode error occur in one dispatcher poll.
    /// - Verify the monitored spawned handler is dropped while queued output still delays transport closure.
    #[ntex::test]
    async fn cancel_spawned_before_first_poll() {
        let (client, server) = Io::create();
        // pending write data delays io shutdown
        client.remote_buffer_cap(0);

        let dropped = Rc::new(Cell::new(false));
        let (disp, _) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(IoConfig::new())),
            ByteCodec,
            pending_service(dropped.clone()),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );

        // decode, spawn and stop within a single dispatcher poll
        client.write("w12E");
        ntex_util::spawn(disp);
        sleep(Millis(50)).await;
        assert!(!client.is_closed());
        assert!(dropped.get());
    }

    /// STATEMENT: Dropping the dispatcher cancels its independently spawned request calls.
    ///
    /// HOW:
    /// - Block peer writes, send `w12`, and manually poll the dispatcher once to spawn pending handlers.
    /// - Verify the monitored handler is initially alive, then drop the dispatcher and verify its drop probe is set.
    #[ntex::test]
    async fn cancel_spawned_on_drop() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(0);

        let dropped = Rc::new(Cell::new(false));
        let (mut disp, _) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(IoConfig::new())),
            ByteCodec,
            pending_service(dropped.clone()),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );

        client.write("w12");
        sleep(Millis(25)).await;
        let _ = ntex_util::future::lazy(|cx| Pin::new(&mut disp).poll(cx)).await;
        sleep(Millis(25)).await;
        assert!(!dropped.get());

        drop(disp);
        sleep(Millis(25)).await;
        assert!(dropped.get());
    }

    /// STATEMENT: Peer closure during a service read pause releases both active-call and service state.
    ///
    /// HOW:
    /// - Start a pending handler that invalidates readiness and makes further readiness wait indefinitely.
    /// - Close the peer, await dispatcher completion, and verify both lifetime probe clones were dropped.
    #[ntex::test]
    async fn peer_gone_while_service_is_not_ready() {
        /// Counts drops of the service and its active-call probe clones.
        #[derive(Clone)]
        struct OnDrop(Arc<AtomicUsize>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                let cnt = self.0.load(Ordering::Relaxed) + 1;
                self.0.store(cnt, Ordering::Relaxed);
            }
        }

        let data = Arc::new(AtomicUsize::new(0));
        let data2 = OnDrop(data.clone());

        /// Starts a pending call and invalidates readiness so disconnect occurs during a read pause.
        struct Srv(Cell<bool>, OnDrop, ntex_service::ReadyNotifier);

        impl Service<(), Bytes> for Srv {
            type Res = Option<Bytes>;
            type Error = DispatcherError<()>;

            fn bind(&self, ctx: ntex_service::BindCtx<'_>) {
                ctx.subscribe(&self.2);
            }

            async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), Self::Error> {
                if self.0.get() {
                    sleep(Millis(999_999)).await;
                }
                Ok(())
            }

            async fn call(
                &self,
                _: Bytes,
                _: Ctx<'_, Self, ()>,
            ) -> Result<Option<Bytes>, Self::Error> {
                let _data = self.1.clone();
                self.0.set(true);
                self.2.notify();
                sleep(Millis(999_999)).await;
                Ok(None)
            }
        }

        let (client, server) = create();

        let (disp, _) = Dispatcher::new_debug(
            server,
            BytesCodec,
            Srv(Cell::new(false), data2, ntex_service::ReadyNotifier::new()),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        let (tx, rx) = ntex::channel::oneshot::channel();
        ntex_util::spawn(async move {
            let _ = disp.await;
            let _ = tx.send(());
        });

        client.write("1");
        client.close().await;
        let _ = rx.await;

        let cnt = data.load(Ordering::Relaxed);
        assert_eq!(cnt, 2);
    }

    /// Creates a 65,536-byte response service and a log of backpressure and write-timeout events.
    ///
    /// If `ready` is false, the first request also makes service readiness pending.
    fn write_timeout_srv(
        ready: bool,
    ) -> (
        impl Service<(), Bytes, Res = Option<Bytes>, Error = DispatcherError<()>>,
        impl Service<(), Control<()>, Res = Option<Bytes>, Error = ()>,
        Rc<RefCell<Vec<u8>>>,
    ) {
        /// Emits a large response and optionally blocks readiness after its first call.
        struct Srv(bool, Cell<bool>, ntex_service::ReadyNotifier);

        impl Service<(), Bytes> for Srv {
            type Res = Option<Bytes>;
            type Error = DispatcherError<()>;

            fn bind(&self, ctx: ntex_service::BindCtx<'_>) {
                ctx.subscribe(&self.2);
            }

            async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), Self::Error> {
                if !self.0 && self.1.get() {
                    std::future::pending::<()>().await;
                }
                Ok(())
            }

            async fn call(&self, _: Bytes, _: Ctx<'_, Self, ()>) -> Result<Self::Res, Self::Error> {
                self.1.set(true);
                self.2.notify();
                Ok(Some(Bytes::from(vec![b'x'; 65_536])))
            }
        }

        let data = Rc::new(RefCell::new(Vec::new()));
        let data2 = data.clone();
        let control = fn_service(async move |msg: Control<()>| {
            match msg {
                Control::WrBackpressure(st) => {
                    data2.borrow_mut().push(if st.enabled() { 1 } else { 2 });
                }
                Control::Stop(Reason::Protocol(err))
                    if matches!(err.get_ref(), &MqttProtocolError::WriteTimeout) =>
                {
                    data2.borrow_mut().push(3);
                }
                Control::Stop(_) => (),
            }
            Ok::<_, ()>(None)
        });
        (
            Srv(ready, Cell::new(false), ntex_service::ReadyNotifier::new()),
            control,
            data,
        )
    }

    /// Configures 32 KiB write backpressure and a one-second write deadline with no keep-alive.
    fn write_timeout_cfg() -> SharedCfg {
        SharedCfg::new("DBG")
            .add(
                IoConfig::new()
                    .set_keepalive_timeout(Seconds::ZERO)
                    .set_write_backpressure(32 * 1024)
                    .set_write_timeout(Seconds(1)),
            )
            .into()
    }

    /// STATEMENT: A peer that does not accept a backpressured response triggers write timeout.
    ///
    /// HOW:
    /// - Block peer writes, configure a one-second write deadline, and emit a 65,536-byte response.
    /// - Verify the connection starts active with backpressure enabled, then stops with a write-timeout event and no disable event.
    #[ntex::test]
    async fn test_write_timeout() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(0);

        let (srv, control, data) = write_timeout_srv(true);
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, write_timeout_cfg()),
            BytesCodec,
            srv,
            control,
        );
        ntex_util::spawn(disp);

        client.write("GET /test HTTP/1\r\n\r\n");
        sleep(Millis(500)).await;
        assert!(state.is_active());
        assert_eq!(&data.borrow()[..], &[1]);

        sleep(Millis(2000)).await;
        assert!(!state.is_active());
        assert_eq!(&data.borrow()[..], &[1, 3]);
    }

    /// STATEMENT: Releasing write backpressure before its deadline cancels the write timer.
    ///
    /// HOW:
    /// - Block a large response until backpressure is enabled, then allow the peer to accept the entire response.
    /// - Wait beyond the original deadline and verify the connection remains active, all 65,536 bytes arrive, and only enable/disable events are recorded.
    #[ntex::test]
    async fn test_write_timeout_released() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(0);

        let (srv, control, data) = write_timeout_srv(true);
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, write_timeout_cfg()),
            BytesCodec,
            srv,
            control,
        );
        ntex_util::spawn(disp);

        client.write("GET /test HTTP/1\r\n\r\n");
        sleep(Millis(500)).await;
        assert_eq!(&data.borrow()[..], &[1]);

        client.remote_buffer_cap(1024 * 1024);
        sleep(Millis(2000)).await;
        assert!(state.is_active());
        assert_eq!(&data.borrow()[..], &[1, 2]);
        assert_eq!(client.read_any().len(), 65_536);
    }

    /// STATEMENT: Write timeout remains effective while request readiness is blocked.
    ///
    /// HOW:
    /// - Use `write_timeout_srv(false)` to emit a large response and make request readiness pending while peer writes are blocked.
    /// - Verify the connection initially remains active, then stops and records a write-timeout event.
    #[ntex::test]
    async fn test_write_timeout_service_not_ready() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(0);

        let (srv, control, data) = write_timeout_srv(false);
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, write_timeout_cfg()),
            BytesCodec,
            srv,
            control,
        );
        ntex_util::spawn(disp);

        client.write("GET /test HTTP/1\r\n\r\n");
        sleep(Millis(500)).await;
        assert!(state.is_active());

        sleep(Millis(2000)).await;
        assert!(!state.is_active());
        assert!(data.borrow().contains(&3));
    }

    /// STATEMENT: Backpressure release cancels write timeout even while request readiness remains pending.
    ///
    /// HOW:
    /// - Produce a blocked large response with a service that becomes not ready and verify backpressure is enabled.
    /// - Allow all bytes to flush, wait beyond the deadline, and verify the connection stays active with only enable/disable events.
    #[ntex::test]
    async fn test_write_timeout_released_service_not_ready() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(0);

        let (srv, control, data) = write_timeout_srv(false);
        let (disp, state) = Dispatcher::new_debug(
            nio::Io::new(server, write_timeout_cfg()),
            BytesCodec,
            srv,
            control,
        );
        ntex_util::spawn(disp);

        client.write("GET /test HTTP/1\r\n\r\n");
        sleep(Millis(300)).await;
        assert_eq!(&data.borrow()[..], &[1]);

        client.remote_buffer_cap(1024 * 1024);
        sleep(Millis(200)).await;
        assert_eq!(&data.borrow()[..], &[1, 2]);

        sleep(Millis(2000)).await;
        assert!(state.is_active());
        assert_eq!(&data.borrow()[..], &[1, 2]);
        assert_eq!(client.read_any().len(), 65_536);
    }

    /// STATEMENT: A full ordered response queue pauses decoding until its head completes.
    ///
    /// HOW:
    /// - Set a four-entry limit, block the first handler, and send ten one-byte requests.
    /// - Verify exactly four handlers start and no response is written, then release the head and verify all ten ordered responses arrive.
    #[ntex::test]
    async fn test_max_queue() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let (tx, rx) = oneshot::channel::<()>();
        let rx = Cell::new(Some(rx));
        let calls = Rc::new(Cell::new(0));
        let calls2 = calls.clone();

        let cfg: SharedCfg = SharedCfg::new("DBG")
            .add(IoConfig::new())
            .add(MqttServiceConfig::new().set_max_queue(4))
            .into();
        let (disp, _) = Dispatcher::new_debug(
            nio::Io::new(server, cfg),
            BytesLenCodec(1),
            fn_service(async move |msg: Bytes| {
                calls2.set(calls2.get() + 1);
                // first call blocks the head of the queue
                if let Some(rx) = rx.take() {
                    let _ = rx.await;
                }
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        ntex_util::spawn(disp);

        client.write("0123456789");
        sleep(Millis(50)).await;
        assert_eq!(calls.get(), 4);
        assert!(client.read_any().is_empty());

        let _ = tx.send(());
        sleep(Millis(50)).await;
        assert_eq!(calls.get(), 10);
        assert_eq!(client.read_any(), Bytes::from_static(b"0123456789"));
    }

    /// STATEMENT: Completed unordered calls leave no response-queue slots behind.
    ///
    /// HOW:
    /// - Use a two-entry limit, send `qaqqbc`, delay unordered calls briefly, and block the first ordered response.
    /// - Verify unordered calls finish while `a` and `b` fill the queue, leaving `c` unread.
    /// - Release the ordered head and verify `abc` arrives with all six requests dispatched.
    #[ntex::test]
    async fn unordered_calls_skip_queue() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let (tx, rx) = oneshot::channel::<()>();
        let rx = Cell::new(Some(rx));
        let calls = Rc::new(RefCell::new(Vec::new()));
        let calls2 = calls.clone();

        let cfg: SharedCfg = SharedCfg::new("DBG")
            .add(IoConfig::new())
            .add(MqttServiceConfig::new().set_max_queue(2))
            .into();
        let (disp, _) = Dispatcher::new_debug(
            nio::Io::new(server, cfg),
            ByteCodec,
            fn_service(async move |msg: Bytes| {
                calls2.borrow_mut().push(msg.clone());
                if msg == "q" {
                    sleep(Millis(10)).await;
                    return Ok(None);
                }
                // first ordered call blocks the head of the queue
                if let Some(rx) = rx.take() {
                    let _ = rx.await;
                }
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        ntex_util::spawn(disp);

        // the first call is polled by the dispatcher, others are spawned,
        // unordered calls complete one after another
        client.write("qaqqbc");
        wait_until(|| calls.borrow().len() == 5).await;
        // the queue is full with "a" and "b", "c" is not read
        sleep(Millis(50)).await;
        assert_eq!(&calls.borrow()[..], ["q", "a", "q", "q", "b"]);
        assert!(client.read_any().is_empty());

        let _ = tx.send(());
        assert_eq!(read_exact(&client, 3).await, b"abc"[..]);
        assert_eq!(calls.borrow().len(), 6);
    }

    /// STATEMENT: An immediately completed unordered response is written ahead of pending ordered responses.
    ///
    /// HOW:
    /// - Dispatch `a` and gated `b`, read `a`, and verify one ordered response slot remains.
    /// - Dispatch unordered `q` and verify its response arrives without changing queue length; release the gate and read `b`.
    #[ntex::test]
    async fn unordered_ready_response_skips_queue() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let gate = Condition::new();
        let gate2 = gate.clone();
        let (disp, _) = Dispatcher::new_debug(
            nio::Io::new(server, max_queue_cfg(0)),
            ByteCodec,
            fn_service(move |msg: Bytes| {
                let gate = gate2.clone();
                async move {
                    if msg == "b" {
                        let _ = gate.wait().await;
                    } else if msg == "a" {
                        sleep(Millis(10)).await;
                    }
                    Ok::<_, DispatcherError<()>>(Some(msg))
                }
            }),
            ctl_srv(),
        );
        let state = disp.inner.state.clone();
        let _done = spawn_disp(disp);

        // "a" is polled by the dispatcher, "b" is spawned and keeps the queue
        client.write("ab");
        assert_eq!(read_exact(&client, 1).await, b"a"[..]);
        assert_eq!(state.queue.borrow().len(), 1);

        // "q" completes when it is called
        client.write("q");
        assert_eq!(read_exact(&client, 1).await, b"q"[..]);
        assert_eq!(state.queue.borrow().len(), 1);

        gate.notify_and_lock(());
        assert_eq!(read_exact(&client, 1).await, b"b"[..]);
    }

    /// STATEMENT: Pending unordered calls count toward the dispatcher's combined queue limit.
    ///
    /// HOW:
    /// - Set a three-entry limit, keep ordered `a` pending, and send four gated unordered `q` requests.
    /// - Verify only three calls initially start, then release the gate and verify the remaining two calls are dispatched.
    #[ntex::test]
    async fn unordered_calls_limit() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let calls = Rc::new(Cell::new(0));
        let calls2 = calls.clone();
        let gate = Condition::new();
        let gate2 = gate.clone();

        let cfg: SharedCfg = SharedCfg::new("DBG")
            .add(IoConfig::new())
            .add(MqttServiceConfig::new().set_max_queue(3))
            .into();
        let (disp, _) = Dispatcher::new_debug(
            nio::Io::new(server, cfg),
            ByteCodec,
            fn_service(async move |msg: Bytes| {
                calls2.set(calls2.get() + 1);
                // the polled call never completes, spawned calls wake the dispatcher
                if msg == "a" {
                    std::future::pending::<()>().await;
                }
                let _ = gate2.wait().await;
                Ok::<_, DispatcherError<()>>(None)
            }),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        ntex_util::spawn(disp);

        client.write("aqqqq");
        assert!(wait_until(|| calls.get() == 3).await);
        sleep(Millis(100)).await;
        assert_eq!(calls.get(), 3);

        // completed calls release the limit
        gate.notify_and_lock(());
        assert!(wait_until(|| calls.get() == 5).await);
    }

    /// Records calls, the calls wait for the gate
    fn gate_srv(
        calls: Rc<RefCell<Vec<Bytes>>>,
        gate: Condition,
    ) -> impl Service<(), Bytes, Res = Option<Bytes>, Error = DispatcherError<()>> {
        fn_service(move |msg: Bytes| {
            let calls = calls.clone();
            let gate = gate.clone();
            async move {
                calls.borrow_mut().push(msg.clone());
                let _ = gate.wait().await;
                Ok::<_, DispatcherError<()>>(Some(msg))
            }
        })
    }

    /// Creates transport configuration with the requested pending-response limit.
    fn max_queue_cfg(max_queue: usize) -> SharedCfg {
        SharedCfg::new("DBG")
            .add(IoConfig::new())
            .add(MqttServiceConfig::new().set_max_queue(max_queue))
            .into()
    }

    /// STATEMENT: A full queue permits the remainder of a streamed frame but not the next frame.
    ///
    /// HOW:
    /// - With a two-entry limit and gated handlers, compare `apcd` with `abpc` using `ChunkCodec`.
    /// - Verify decoding continues through the partial frame only when it has already started.
    /// - Release the gate and verify all remaining requests and responses follow input order.
    #[ntex::test]
    async fn frame_rest_read_while_queue_is_full() {
        // data, dispatched items
        for (data, dispatched) in [("apcd", "apc"), ("abpc", "ab")] {
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);

            let calls = Rc::new(RefCell::new(Vec::new()));
            let gate = Condition::new();
            let (disp, _) = Dispatcher::new_debug(
                nio::Io::new(server, max_queue_cfg(2)),
                ChunkCodec::default(),
                gate_srv(calls.clone(), gate.clone()),
                ctl_srv(),
            );
            let _done = spawn_disp(disp);

            client.write(data);
            sleep(Millis(50)).await;
            let called: Vec<u8> = calls.borrow().iter().flat_map(|c| c.to_vec()).collect();
            assert_eq!(&called[..], dispatched.as_bytes(), "{data}");

            // the rest is dispatched in order once the queue has room
            gate.notify_and_lock(());
            assert_eq!(
                read_exact(&client, data.len()).await,
                data.as_bytes(),
                "{data}"
            );
            let called: Vec<u8> = calls.borrow().iter().flat_map(|c| c.to_vec()).collect();
            assert_eq!(&called[..], data.as_bytes(), "{data}");
        }
    }

    /// STATEMENT: An emptied response queue releases large burst capacity but preserves small allocations.
    ///
    /// HOW:
    /// - Queue gated responses in bursts above `QUEUE_SHRINK_CAP` and below it, recording the allocated capacity.
    /// - Release all handlers, verify every response and an empty queue, then verify capacity becomes zero only for the large burst.
    #[ntex::test]
    async fn queue_shrinks_after_burst() {
        for (count, shrinks) in [(QUEUE_SHRINK_CAP + 8, true), (8, false)] {
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);

            let calls = Rc::new(RefCell::new(Vec::new()));
            let gate = Condition::new();
            let (disp, _) = Dispatcher::new_debug(
                nio::Io::new(server, max_queue_cfg(0)),
                ByteCodec,
                gate_srv(calls.clone(), gate.clone()),
                ctl_srv(),
            );
            let state = disp.inner.state.clone();
            let _done = spawn_disp(disp);

            let data = "a".repeat(count);
            client.write(data.as_str());
            sleep(Millis(50)).await;
            assert_eq!(state.queue.borrow().len(), count);
            let cap = state.queue.borrow().capacity();
            assert!(cap >= count, "{count}");

            gate.notify_and_lock(());
            assert_eq!(read_exact(&client, count).await, data.as_bytes());
            assert!(state.queue.borrow().is_empty());
            let expected = if shrinks { 0 } else { cap };
            assert_eq!(state.queue.borrow().capacity(), expected, "{count}");
        }
    }

    /// STATEMENT: Buffered requests survive clean read EOF while a full queue waits for capacity.
    ///
    /// HOW:
    /// - Send three or four one-byte requests with a two-entry limit and gated handlers, closing the peer immediately or after a delay.
    /// - Verify only two handlers initially start and shutdown remains pending.
    /// - Release the gate, await shutdown, and verify every buffered request was dispatched.
    #[ntex::test]
    async fn queue_full_after_read_eof() {
        // one or two items after the full queue, eof with the data or later
        for (data, delay) in [("abc", 0), ("abcd", 0), ("abc", 20), ("abcd", 20)] {
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);

            let calls = Rc::new(RefCell::new(Vec::new()));
            let gate = Condition::new();
            let (disp, _) = Dispatcher::new_debug(
                nio::Io::new(server, max_queue_cfg(2)),
                ByteCodec,
                gate_srv(calls.clone(), gate.clone()),
                ctl_srv(),
            );
            let done = spawn_disp(disp);

            client.write(data);
            if delay > 0 {
                sleep(Millis(delay)).await;
                assert_eq!(&calls.borrow()[..], ["a", "b"], "{data}");
            }
            client.close().await;
            sleep(Millis(50)).await;
            assert_eq!(&calls.borrow()[..], ["a", "b"], "{data}");
            assert!(!done.get(), "{data}");

            gate.notify_and_lock(());
            assert_stops(data, &done).await;
            assert_eq!(calls.borrow().len(), data.len(), "{data}");
        }
    }

    /// Read is paused while the service is not ready, the queue is full or
    /// on write backpressure. The transport does not read the socket then, so
    /// a peer half-close or a reset is observed only once the backend reports
    /// it (epoll HUP/ERR, failed write), which is what `Terminate` simulates.
    #[derive(Copy, Clone, Debug)]
    enum Disconnect {
        /// Peer closes the connection, clean read eof
        Close,
        /// Connection reset, reported on the next read
        Reset,
        /// Transport failure detected by the backend, e.g. epoll HUP/ERR
        Terminate,
    }

    impl Disconnect {
        /// Applies a peer half-close, read reset, or immediate transport termination.
        async fn apply(self, client: &Io, io: &nio::IoRef) {
            match self {
                Disconnect::Close => client.close().await,
                Disconnect::Reset => {
                    client.read_error(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
                }
                Disconnect::Terminate => io.terminate(),
            }
        }
    }

    /// Spawns the dispatcher and returns a flag set after its future completes.
    fn spawn_disp<F: Future + 'static>(disp: F) -> Rc<Cell<bool>> {
        let done = Rc::new(Cell::new(false));
        let done2 = done.clone();
        ntex_util::spawn(async move {
            let _ = disp.await;
            done2.set(true);
        });
        done
    }

    /// Control service accepting every message without emitting a response.
    fn ctl_srv() -> impl Service<(), Control<()>, Res = Option<Bytes>, Error = ()> {
        fn_service(async move |_: Control<()>| Ok::<_, ()>(None))
    }

    /// Waits up to two seconds for dispatcher completion, panicking with the case on timeout.
    async fn assert_stops(case: &str, done: &Cell<bool>) {
        for _ in 0..40 {
            if done.get() {
                return;
            }
            sleep(Millis(50)).await;
        }
        panic!("{case}: dispatcher did not stop after disconnect");
    }

    /// STATEMENT: Idle and partially reading dispatchers stop on clean closure, read reset, or transport termination.
    ///
    /// HOW:
    /// - For each `Disconnect` mode, send zero, one, or two bytes to a four-byte decoder and verify the dispatcher is initially pending.
    /// - Apply the disconnection and verify dispatcher completion within the helper's timeout.
    #[ntex::test]
    async fn disconnect_while_reading() {
        for d in [Disconnect::Close, Disconnect::Reset, Disconnect::Terminate] {
            for data in ["", "1", "12"] {
                let (client, server) = Io::create();
                client.remote_buffer_cap(1024);
                let (disp, io) = Dispatcher::new_debug(
                    nio::Io::new(server, SharedCfg::new("DBG").add(IoConfig::new())),
                    BytesLenCodec(4),
                    fn_service(async move |msg: Bytes| Ok::<_, DispatcherError<()>>(Some(msg))),
                    ctl_srv(),
                );
                let done = spawn_disp(disp);
                client.write(data);
                sleep(Millis(25)).await;
                assert!(!done.get());

                d.apply(&client, &io).await;
                assert_stops(&format!("{d:?}, data {data:?}"), &done).await;
            }
        }
    }

    /// STATEMENT: Disconnect cancels all pending request handlers when the dispatcher completes.
    ///
    /// HOW:
    /// - Start three one-byte handlers that never complete for each `Disconnect` mode, the
    ///   dispatcher polls the first one and the other ones are spawned. Each logs its own drop.
    /// - Apply disconnection and verify that the first handler is dropped before the dispatcher
    ///   completes. The spawned ones are only notified, verify that they are dropped as well.
    #[ntex::test]
    async fn disconnect_with_inflight_calls() {
        /// Logs the message of a request handler when the handler is dropped.
        struct Handler(Bytes, Rc<RefCell<Vec<Bytes>>>);
        impl Drop for Handler {
            fn drop(&mut self) {
                self.1.borrow_mut().push(self.0.clone());
            }
        }

        for d in [Disconnect::Close, Disconnect::Reset, Disconnect::Terminate] {
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);
            let calls = Rc::new(Cell::new(0));
            let calls2 = calls.clone();
            let dropped = Rc::new(RefCell::new(Vec::new()));
            let dropped2 = dropped.clone();
            let (disp, io) = Dispatcher::new_debug(
                nio::Io::new(server, SharedCfg::new("DBG").add(IoConfig::new())),
                ByteCodec,
                fn_service(move |msg: Bytes| {
                    calls2.set(calls2.get() + 1);
                    let handler = Handler(msg, dropped2.clone());
                    async move {
                        let _handler = handler;
                        std::future::pending::<()>().await;
                        Ok::<_, DispatcherError<()>>(None)
                    }
                }),
                ctl_srv(),
            );
            let completed = Rc::new(RefCell::new(Vec::new()));
            let completed2 = completed.clone();
            let dropped2 = dropped.clone();
            let done = spawn_disp(async move {
                let _ = disp.await;
                completed2
                    .borrow_mut()
                    .extend_from_slice(&dropped2.borrow());
            });
            client.write("123");
            sleep(Millis(25)).await;
            assert_eq!(calls.get(), 3);
            assert!(dropped.borrow().is_empty());

            d.apply(&client, &io).await;
            assert_stops(&format!("{d:?}"), &done).await;
            assert_eq!(completed.borrow().first().unwrap(), "1", "{d:?}");
            assert!(wait_until(|| dropped.borrow().len() == 3).await, "{d:?}");
        }
    }

    /// STATEMENT: A backend-reported transport failure stops a dispatcher paused by a full response queue.
    ///
    /// HOW:
    /// - Set a two-entry queue limit, send five bytes to pending handlers, and allow the queue to fill.
    /// - Apply `Disconnect::Terminate` and verify dispatcher completion within the helper's timeout.
    #[ntex::test]
    async fn disconnect_with_full_queue() {
        for d in [Disconnect::Terminate] {
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);
            let cfg: SharedCfg = SharedCfg::new("DBG")
                .add(IoConfig::new())
                .add(MqttServiceConfig::new().set_max_queue(2))
                .into();
            let (disp, io) = Dispatcher::new_debug(
                nio::Io::new(server, cfg),
                ByteCodec,
                pending_service(Rc::default()),
                ctl_srv(),
            );
            let done = spawn_disp(disp);
            client.write("12345");
            sleep(Millis(25)).await;

            d.apply(&client, &io).await;
            assert_stops(&format!("{d:?}"), &done).await;
        }
    }

    /// STATEMENT: A backend-reported transport failure stops a dispatcher whose request service is not ready.
    ///
    /// HOW:
    /// - Use a service that becomes not ready after its first response, testing one- and two-byte inputs.
    /// - Verify the dispatcher is still pending, apply `Disconnect::Terminate`, and await completion.
    #[ntex::test]
    async fn disconnect_service_not_ready() {
        for d in [Disconnect::Terminate] {
            for data in ["1", "12"] {
                let (client, server) = Io::create();
                client.remote_buffer_cap(1024 * 1024);
                let (srv, control, _) = write_timeout_srv(false);
                let (disp, io) = Dispatcher::new_debug(
                    nio::Io::new(server, SharedCfg::new("DBG").add(IoConfig::new())),
                    ByteCodec,
                    srv,
                    control,
                );
                let done = spawn_disp(disp);
                client.write(data);
                sleep(Millis(25)).await;
                assert!(!done.get());

                d.apply(&client, &io).await;
                assert_stops(&format!("{d:?}, data {data:?}"), &done).await;
            }
        }
    }

    /// STATEMENT: Backend-reported transport failure stops write-backpressured dispatchers regardless of request readiness.
    ///
    /// HOW:
    /// - Block peer writes and emit a large response with services that either remain ready or become not ready.
    /// - Verify backpressure is enabled, apply `Disconnect::Terminate`, and await dispatcher completion in both cases.
    #[ntex::test]
    async fn disconnect_write_backpressure() {
        for d in [Disconnect::Terminate] {
            for ready in [true, false] {
                let (client, server) = Io::create();
                client.remote_buffer_cap(0);
                let (srv, control, data) = write_timeout_srv(ready);
                let (disp, io) = Dispatcher::new_debug(
                    nio::Io::new(
                        server,
                        SharedCfg::new("DBG")
                            .add(IoConfig::new().set_write_backpressure(32 * 1024)),
                    ),
                    ByteCodec,
                    srv,
                    control,
                );
                let done = spawn_disp(disp);
                client.write("1");
                sleep(Millis(25)).await;
                assert_eq!(&data.borrow()[..], &[1]);

                d.apply(&client, &io).await;
                assert_stops(&format!("{d:?}, service ready {ready}"), &done).await;
            }
        }
    }

    /// STATEMENT: Requests received before the io closed are dispatched once a full queue has room.
    ///
    /// HOW:
    /// - Send four one-byte requests with a two-entry queue limit and gated handlers, then terminate the io.
    /// - Verify the dispatcher keeps waiting with two started handlers.
    /// - Release the gate and verify all four requests were dispatched before the dispatcher completed.
    #[ntex::test]
    async fn queued_requests_after_io_closed() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);
        let calls = Rc::new(RefCell::new(Vec::new()));
        let gate = Condition::new();
        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, max_queue_cfg(2)),
            ByteCodec,
            gate_srv(calls.clone(), gate.clone()),
            ctl_srv(),
        );
        let done = spawn_disp(disp);
        client.write("abcd");
        sleep(Millis(25)).await;

        io.terminate();
        sleep(Millis(300)).await;
        assert_eq!(&calls.borrow()[..], ["a", "b"]);
        assert!(!done.get());

        gate.notify_and_lock(());
        assert_stops("gate is open", &done).await;
        assert_eq!(&calls.borrow()[..], ["a", "b", "c", "d"]);
    }

    /// STATEMENT: The wait for a paused service after the io closed is limited, and skipped without a complete packet.
    ///
    /// HOW:
    /// - Fill a one-entry queue with a call that never completes, followed by a complete or an incomplete four-byte packet.
    /// - Terminate the io and check after 300 ms: the dispatcher waits only for the complete packet.
    /// - Verify the dispatcher completes in both cases without dispatching the second packet.
    #[ntex::test]
    async fn queued_requests_wait_is_limited() {
        for (data, waits) in [("12345678", true), ("123456", false)] {
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);
            let calls = Rc::new(RefCell::new(Vec::new()));
            let gate = Condition::new();
            let (disp, io) = Dispatcher::new_debug(
                nio::Io::new(server, max_queue_cfg(1)),
                BytesLenCodec(4),
                gate_srv(calls.clone(), gate.clone()),
                ctl_srv(),
            );
            let done = spawn_disp(disp);
            client.write(data);
            sleep(Millis(25)).await;

            io.terminate();
            sleep(Millis(300)).await;
            assert_eq!(done.get(), !waits, "{data}");
            assert_stops(data, &done).await;
            assert_eq!(&calls.borrow()[..], ["1234"], "{data}");
        }
    }

    /// STATEMENT: The last item received before the io closed is handled before the stop message,
    /// even if the paused service does not take the items before it.
    ///
    /// HOW:
    /// - Fill a one-entry queue with a call that never completes, then terminate the io with `z`
    ///   buffered next, after other items, before another item, or after an undecodable one.
    /// - Verify `z` is the only other call, it completes before the stop message, and it is not
    ///   dispatched if it cannot be decoded.
    #[ntex::test]
    async fn last_item_after_io_closed() {
        for (data, expected) in [
            ("1z", "1 z z-done stop"),
            ("123z", "1 z z-done stop"),
            ("1z2", "1 z z-done stop"),
            ("12Ez", "1 stop"),
        ] {
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);
            let log = Rc::new(RefCell::new(Vec::new()));
            let (log2, log3) = (log.clone(), log.clone());
            let (disp, io) = Dispatcher::new_debug(
                nio::Io::new(server, max_queue_cfg(1)),
                ByteCodec,
                fn_service(async move |msg: Bytes| {
                    log2.borrow_mut()
                        .push(String::from_utf8(msg.to_vec()).unwrap());
                    if msg != "z" {
                        std::future::pending::<()>().await;
                    }
                    sleep(Millis(50)).await;
                    log2.borrow_mut().push("z-done".to_string());
                    Ok::<_, DispatcherError<()>>(None)
                }),
                fn_service(async move |_: Control<()>| {
                    log3.borrow_mut().push("stop".to_string());
                    Ok::<_, ()>(None)
                }),
            );
            let done = spawn_disp(disp);
            client.write(data);
            sleep(Millis(25)).await;

            io.terminate();
            assert_stops(data, &done).await;
            assert_eq!(log.borrow().join(" "), expected, "{data}");
        }
    }

    /// Runs a dispatcher with a one-entry queue. Calls are recorded, `z` completes after 50 ms,
    /// calls for other items after `time` or never. Records the stop message with the kind of
    /// its io error, and the end of the dispatcher.
    fn closed_peer_disp(
        server: impl nio::IoStream,
        cfg: IoConfig,
        time: Option<Millis>,
    ) -> (nio::IoRef, Rc<RefCell<Vec<String>>>) {
        let log = Rc::new(RefCell::new(Vec::new()));
        let (log2, log3, log4) = (log.clone(), log.clone(), log.clone());
        let cfg = SharedCfg::new("DBG")
            .add(cfg)
            .add(MqttServiceConfig::new().set_max_queue(1));
        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, cfg),
            ByteCodec,
            fn_service(async move |msg: Bytes| {
                log2.borrow_mut()
                    .push(String::from_utf8(msg.to_vec()).unwrap());
                if msg == "z" {
                    sleep(Millis(50)).await;
                    log2.borrow_mut().push("z-done".to_string());
                } else if let Some(time) = time {
                    sleep(time).await;
                } else {
                    std::future::pending::<()>().await;
                }
                Ok::<_, DispatcherError<()>>(Some(msg))
            }),
            fn_service(async move |msg: Control<()>| {
                log3.borrow_mut().push(match msg {
                    Control::Stop(Reason::PeerGone(msg)) => {
                        format!("gone: {:?}", msg.err().map(io::Error::kind))
                    }
                    msg => format!("{msg:?}"),
                });
                Ok::<_, ()>(None)
            }),
        );
        ntex_util::spawn(async move {
            let _ = disp.await;
            log4.borrow_mut().push("end".to_string());
        });
        (io, log)
    }

    /// STATEMENT: A dispatcher whose service stays paused stops once `read_closed_timeout()` has
    /// passed after the peer closed its sending side. A live peer or a zero timeout keeps it
    /// waiting.
    ///
    /// HOW:
    /// - Fill a one-entry queue with a call that never completes. Close the peer during the pause,
    ///   with and without unread items, or before the start, so that EOF is read with the items.
    /// - With a timeout of two seconds, verify nothing happens within 1.5 seconds, and that the
    ///   stop message without an error is delivered in the next second.
    /// - With a zero timeout, or if the peer does not close, verify the dispatcher still waits
    ///   after four seconds.
    #[ntex::test]
    async fn peer_closed_during_pause() {
        #[derive(Copy, Clone, PartialEq, Debug)]
        enum Close {
            BeforeStart,
            DuringPause,
            Never,
        }

        let cases = [
            ("1", "", Close::DuringPause, 2),
            ("12", "", Close::DuringPause, 2),
            ("1", "23", Close::DuringPause, 2),
            ("12", "", Close::BeforeStart, 2),
            ("12", "3", Close::DuringPause, 0),
            ("12", "3", Close::Never, 2),
        ];
        ntex_util::future::join_all(cases.map(async |(data, unread, close, secs)| {
            let case = format!("{data:?} {unread:?} {close:?} {secs}");
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);
            client.write(data);
            if close == Close::BeforeStart {
                client.close().await;
            }
            let cfg = IoConfig::new().set_read_closed_timeout(Seconds(secs));
            let (io, log) = closed_peer_disp(server.watch_close(), cfg, None);
            sleep(Millis(25)).await;
            client.write(unread);
            if close == Close::DuringPause {
                client.close().await;
            }
            sleep(Millis(1500)).await;
            assert_eq!(io.is_read_closed(), close != Close::Never, "{case}");
            assert_eq!(*log.borrow(), ["1"], "{case}");

            if secs == 0 || close == Close::Never {
                sleep(Millis(2500)).await;
                assert_eq!(*log.borrow(), ["1"], "{case}");
                assert!(io.is_active(), "{case}");
            } else {
                sleep(Millis(1000)).await;
                assert_eq!(*log.borrow(), ["1", "gone: None", "end"], "{case}");
            }
        }))
        .await;
    }

    /// STATEMENT: A service that keeps taking items gets all input of a half-closed peer,
    /// even if that takes longer than `read_closed_timeout()`.
    ///
    /// HOW:
    /// - Send five items to a service that handles one at a time in 400 ms, and close the sending
    ///   side of the peer during the first call.
    /// - With a timeout of one second, verify all items are taken before the stop message, and the
    ///   completed calls are answered.
    #[ntex::test]
    async fn peer_closed_during_pause_timeout_restarts() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);
        client.write("1");
        let cfg = IoConfig::new().set_read_closed_timeout(Seconds(1));
        let (_, log) = closed_peer_disp(server.watch_close(), cfg, Some(Millis(400)));
        sleep(Millis(25)).await;
        client.write("2345");
        client.close().await;

        sleep(Millis(1800)).await;
        assert!(wait_until(|| log.borrow().len() == 7).await, "{log:?}");
        assert_eq!(log.borrow().join(" "), "1 2 3 4 5 gone: None end");
        // EOF stops the dispatcher once all items are taken, the last call is still running
        assert_eq!(client.read_any(), "1234");
    }

    /// STATEMENT: The last item is handled before the stop message if it is still unread when
    /// `read_closed_timeout()` has passed, the items before it are dropped.
    ///
    /// HOW:
    /// - Fill a one-entry queue with a call that never completes. During the pause send `z`, also
    ///   after or before other items, after more input than the read buffer takes, or after an
    ///   undecodable item, then close the peer.
    /// - With a timeout of one second, verify `z` is not handled within half of it, then it is the
    ///   only other call and completes before the stop message. It is not handled if it cannot be
    ///   decoded.
    #[ntex::test]
    async fn last_item_unread_after_peer_closed() {
        let large = "2".repeat(256 * 1024) + "z";
        for (unread, handled) in [
            ("z", true),
            ("23z", true),
            ("z2", true),
            (&large, true),
            ("2Ez", false),
        ] {
            let case = &unread[..unread.len().min(8)];
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);
            client.write("1");
            let cfg = IoConfig::new().set_read_closed_timeout(Seconds(1));
            let (_, log) = closed_peer_disp(server.watch_close(), cfg, None);
            sleep(Millis(25)).await;
            client.write(unread);
            client.close().await;
            sleep(Millis(500)).await;
            assert_eq!(*log.borrow(), ["1"], "{case}");

            sleep(Millis(300)).await;
            assert!(
                wait_until(|| log.borrow().iter().any(|m| m == "end")).await,
                "{case}"
            );
            let expected = if handled {
                "1 z z-done gone: None end"
            } else {
                "1 gone: None end"
            };
            assert_eq!(log.borrow().join(" "), expected, "{case}");
        }
    }

    /// STATEMENT: A connection that fails after the peer closed its sending side stops the
    /// dispatcher with the error, without waiting for `read_closed_timeout()`.
    ///
    /// HOW:
    /// - Fill a one-entry queue with a call that never completes and close the peer during the
    ///   pause, with a timeout of ten seconds.
    /// - Fail a write with `ConnectionReset`, and verify the stop message has this error.
    #[ntex::test]
    async fn peer_gone_after_peer_closed() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);
        client.write("1");
        let cfg = IoConfig::new().set_read_closed_timeout(Seconds(10));
        let (io, log) = closed_peer_disp(server.watch_close(), cfg, None);
        sleep(Millis(25)).await;
        client.close().await;
        sleep(Millis(25)).await;
        assert!(io.is_read_closed());
        assert_eq!(*log.borrow(), ["1"]);

        client.write_error(io::Error::from(io::ErrorKind::ConnectionReset));
        io.encode(Bytes::from_static(b"push"), &ByteCodec).unwrap();
        assert!(wait_until(|| log.borrow().len() == 3).await);
        assert_eq!(*log.borrow(), ["1", "gone: Some(ConnectionReset)", "end"]);
    }

    /// STATEMENT: The dispatcher waits for the rest of the input of a closed peer only for the io
    /// shutdown timeout.
    ///
    /// HOW:
    /// - Use a transport that delivers one item, reports a closed peer and never reaches EOF. The
    ///   call for the item never completes, both timeouts are one second.
    /// - Verify there is no stop message after 1.5 seconds. Then wait for it, or fail the
    ///   connection, and verify it is delivered at once with the error.
    #[ntex::test]
    async fn peer_closed_without_eof() {
        struct Stream(Rc<RefCell<Option<nio::IoContext>>>);
        struct Hnd;
        impl nio::Handle for Hnd {}

        impl nio::IoStream for Stream {
            fn start(self, ctx: nio::IoContext) -> Box<dyn nio::Handle> {
                let _ = ctx.with_read_buf(|buf| {
                    buf.extend_from_slice(b"1");
                    Poll::Ready(Ok(1))
                });
                ctx.read_closed();
                *self.0.borrow_mut() = Some(ctx);
                Box::new(Hnd)
            }
        }

        for fails in [false, true] {
            let ctx = Rc::new(RefCell::new(None));
            let cfg = IoConfig::new()
                .set_read_closed_timeout(Seconds(1))
                .set_shutdown_timeout(Seconds(1));
            let (_, log) = closed_peer_disp(Stream(ctx.clone()), cfg, None);
            sleep(Millis(1500)).await;
            assert_eq!(*log.borrow(), ["1"]);

            let expected = if fails {
                let err = io::Error::from(io::ErrorKind::ConnectionReset);
                ctx.borrow().as_ref().unwrap().stop(Some(err));
                sleep(Millis(100)).await;
                "gone: Some(ConnectionReset)"
            } else {
                assert!(wait_until(|| log.borrow().len() == 2).await);
                "gone: None"
            };
            assert_eq!(log.borrow()[1], expected);
        }
    }

    /// STATEMENT: The rest of a streamed packet received before the io closed is dispatched while the queue is full.
    ///
    /// HOW:
    /// - Fill a two-entry queue with `a` and the first part `p` of a streamed packet, whose handler makes the service not ready.
    /// - Terminate the io with the last part `c` still buffered, then make the service ready again.
    /// - Verify `c` is dispatched although both handlers are still pending.
    #[ntex::test]
    async fn queued_payload_after_io_closed() {
        /// Service with pending calls, it is not ready after the first part of a packet.
        struct Srv {
            /// Blocks readiness until the test clears it.
            busy: Rc<Cell<bool>>,
            /// Started calls in order.
            calls: Rc<RefCell<Vec<Bytes>>>,
            /// Invalidates cached readiness once `busy` is set.
            changed: ntex_service::ReadyNotifier,
        }

        impl Service<(), Bytes> for Srv {
            type Res = Option<Bytes>;
            type Error = DispatcherError<()>;

            fn bind(&self, ctx: ntex_service::BindCtx<'_>) {
                ctx.subscribe(&self.changed);
            }

            async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), Self::Error> {
                while self.busy.get() {
                    sleep(Millis(5)).await;
                }
                Ok(())
            }

            async fn call(
                &self,
                msg: Bytes,
                _: Ctx<'_, Self, ()>,
            ) -> Result<Option<Bytes>, Self::Error> {
                if msg == "p" {
                    self.busy.set(true);
                    self.changed.notify();
                }
                self.calls.borrow_mut().push(msg);
                std::future::pending().await
            }
        }

        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);
        let busy = Rc::new(Cell::new(false));
        let calls = Rc::new(RefCell::new(Vec::new()));
        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, max_queue_cfg(2)),
            ChunkCodec::default(),
            Srv {
                busy: busy.clone(),
                calls: calls.clone(),
                changed: ntex_service::ReadyNotifier::new(),
            },
            ctl_srv(),
        );
        let done = spawn_disp(disp);
        client.write("apc");
        sleep(Millis(25)).await;
        io.terminate();
        sleep(Millis(50)).await;
        assert_eq!(&calls.borrow()[..], ["a", "p"]);

        busy.set(false);
        assert_stops("service is ready", &done).await;
        assert_eq!(&calls.borrow()[..], ["a", "p", "c"]);
    }

    /// STATEMENT: Running calls are not cancelled when the io closes, they can finish while the stop message is handled.
    ///
    /// HOW:
    /// - Use calls taking 1200 ms and a control service that handles the stop message for 1500 ms, both longer than the
    ///   one-second io shutdown timeout.
    /// - Start three calls and terminate the io.
    /// - Await dispatcher completion and verify all three calls finished.
    #[ntex::test]
    async fn running_calls_after_io_closed() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);
        let finished = Rc::new(Cell::new(0));
        let finished2 = finished.clone();
        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(IoConfig::new())),
            ByteCodec,
            fn_service(async move |_: Bytes| {
                sleep(Millis(1200)).await;
                finished2.set(finished2.get() + 1);
                Ok::<_, DispatcherError<()>>(None)
            }),
            fn_service(async move |_: Control<()>| {
                sleep(Millis(1500)).await;
                Ok::<_, ()>(None)
            }),
        );
        let done = spawn_disp(disp);
        client.write("123");
        sleep(Millis(25)).await;
        io.terminate();
        assert_stops("stop is handled", &done).await;
        assert_eq!(finished.get(), 3);
    }

    /// Closes the io while the calls are running, with `QoS 0` publishes allowed after that.
    ///
    /// Call `p` takes `delay`, `c` takes it as well if `slow_chunk` is set, otherwise it completes
    /// at once. Call `z` completes once one call is dropped, others never complete.
    /// Returns completed calls, the number of calls left 300 ms after the io is closed, and the
    /// time the dispatcher needed to stop.
    async fn run_allowed_calls<C>(
        codec: C,
        frames: &'static str,
        delay: Millis,
        slow_chunk: bool,
    ) -> (String, usize, Duration)
    where
        C: FrameState<Response = Bytes>
            + Decoder<Item = Bytes, Error = DecodeError>
            + Encoder<Item = Bytes, Error = EncodeError>
            + Clone
            + 'static,
    {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);
        let cfg = SharedCfg::new("DBG")
            .add(IoConfig::new())
            .add(MqttServiceConfig::new().set_handle_qos_after_disconnect(Some(QoS::AtMostOnce)));
        let calls = Rc::new(());
        let log = Rc::new(RefCell::new(String::new()));
        let (calls2, log2) = (calls.clone(), log.clone());
        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, cfg),
            codec,
            fn_service(async move |msg: Bytes| {
                let _call = calls2.clone();
                match &msg[..] {
                    b"p" => sleep(delay).await,
                    b"c" if slow_chunk => sleep(delay).await,
                    b"c" => (),
                    _ => std::future::pending().await,
                }
                log2.borrow_mut().push(msg[0] as char);
                Ok::<_, DispatcherError<()>>(None)
            }),
            ctl_srv(),
        );
        let done = spawn_disp(disp);
        // one reference is kept here and one by the service
        let running = || Rc::strong_count(&calls).saturating_sub(2);

        client.write(frames);
        sleep(Millis(25)).await;
        io.terminate();
        let now = std::time::Instant::now();
        sleep(Millis(300)).await;
        let left = running();
        while !done.get() {
            assert!(
                now.elapsed() < Duration::from_secs(5),
                "{frames}: still open"
            );
            sleep(Millis(10)).await;
        }
        // spawned calls are dropped once their tasks run
        sleep(Millis(50)).await;
        assert_eq!(running(), 0, "{frames}: calls are not dropped");
        let log = log.borrow().clone();
        (log, left, now.elapsed())
    }

    /// STATEMENT: Publishes allowed after a disconnect complete without a time limit, other calls
    /// are cancelled at once.
    ///
    /// HOW:
    /// - Run one polled and one spawned publish for 1300 ms, longer than the one-second io shutdown
    ///   timeout, next to a call that never completes. Repeat with this call as the polled one.
    /// - Assert only the publishes are left 300 ms after the io is closed, and both complete.
    /// - Run only a call that never completes, assert the dispatcher stops at once.
    #[ntex::test]
    async fn allowed_calls_after_stop() {
        for frames in ["pp1", "1pp"] {
            let (log, left, _) = run_allowed_calls(ByteCodec, frames, Millis(1300), false).await;
            assert_eq!((&*log, left), ("pp", 2), "{frames}");
        }

        let (log, _, time) = run_allowed_calls(ByteCodec, "1", Millis(1300), false).await;
        assert_eq!(log, "");
        assert!(time < Duration::from_millis(600), "{time:?}");
    }

    /// STATEMENT: A publish with an incomplete payload is cancelled after the stop message even if
    /// its `QoS` is allowed, the payload chunks of a complete one are not.
    ///
    /// HOW:
    /// - Run a complete publish and its chunk for 600 ms, followed by an incomplete publish.
    /// - Assert only the first two calls complete, and the payload is not failed while the chunk is
    ///   waiting.
    /// - Repeat with a chunk that completes at once, assert the payload is failed.
    #[ntex::test]
    async fn incomplete_publish_after_stop() {
        for (slow_chunk, calls, left) in [(true, "pc", 2), (false, "cp", 1)] {
            let codec = ChunkCodec::default();
            let failed = codec.failed.clone();
            let res = run_allowed_calls(codec, "pcp", Millis(600), slow_chunk).await;
            assert_eq!((&*res.0, res.1), (calls, left));
            assert_eq!(failed.get(), !slow_chunk);
        }
    }

    /// STATEMENT: The io is closed before the dispatcher waits for publishes allowed after a
    /// disconnect, unless the peer can still read their responses.
    ///
    /// HOW:
    /// - Run a publish for 600 ms, stop the dispatcher by a service error or by closing the
    ///   sending side of the client. In the second case the control service responds with `d`, its
    ///   `DISCONNECT`, or not at all.
    /// - Assert 300 ms later the io is open only if there is no such response, and only then the
    ///   client gets the response of the publish.
    /// - Repeat this case with a call before the publish that never completes, it is cancelled and
    ///   does not hold the response.
    #[ntex::test]
    async fn io_is_closed_before_allowed_calls_complete() {
        for (frames, stop_response, is_open, output) in [
            ("pe", None, false, ""),
            ("p", Some("d"), false, "d"),
            ("p", None, true, "p"),
            ("1p", None, true, "p"),
        ] {
            let (client, server) = Io::create();
            client.remote_buffer_cap(1024);
            let cfg = SharedCfg::new("DBG").add(IoConfig::new()).add(
                MqttServiceConfig::new().set_handle_qos_after_disconnect(Some(QoS::AtMostOnce)),
            );
            let finished = Rc::new(Cell::new(false));
            let finished2 = finished.clone();
            let (disp, io) = Dispatcher::new_debug(
                nio::Io::new(server, cfg),
                ByteCodec,
                fn_service(async move |msg: Bytes| {
                    match &msg[..] {
                        b"e" => return Err(DispatcherError::Service(())),
                        b"1" => std::future::pending().await,
                        _ => sleep(Millis(600)).await,
                    }
                    finished2.set(true);
                    Ok(Some(msg))
                }),
                fn_service(async move |_: Control<()>| {
                    Ok::<_, ()>(stop_response.map(|s: &str| Bytes::copy_from_slice(s.as_bytes())))
                }),
            );
            let done = spawn_disp(disp);
            client.write(frames);
            sleep(Millis(25)).await;
            if frames != "pe" {
                client.close().await;
            }
            sleep(Millis(300)).await;
            assert!(!finished.get());
            assert_eq!(io.is_active(), is_open, "{frames}, {stop_response:?}");

            assert_stops(frames, &done).await;
            assert!(finished.get());
            assert_eq!(client.read_any(), output, "{frames}, {stop_response:?}");
        }
    }

    /// STATEMENT: Output flush and shutdown can progress when a request simultaneously invalidates readiness and enables backpressure.
    ///
    /// HOW:
    /// - Use a one-shot-gated readiness service, a two-byte write watermark, and a peer initially accepting no bytes.
    /// - Send nine bytes, enable peer writes, and verify the entire echo arrives.
    /// - Close the peer, release readiness, and verify the dispatcher completes within two seconds.
    #[ntex::test]
    async fn service_is_not_ready_and_backpressure() {
        let (ctx, rx) = oneshot::channel();

        /// Echo service whose first call blocks readiness until a one-shot gate is released.
        struct Srv(
            Cell<bool>,
            Cell<Option<oneshot::Receiver<()>>>,
            ntex_service::ReadyNotifier,
        );

        impl Service<(), Bytes> for Srv {
            type Res = Option<Bytes>;
            type Error = DispatcherError<()>;

            fn bind(&self, ctx: ntex_service::BindCtx<'_>) {
                ctx.subscribe(&self.2);
            }

            async fn ready(&self, _: Ctx<'_, Self, ()>) -> Result<(), Self::Error> {
                if self.0.get()
                    && let Some(rx) = self.1.take()
                {
                    let _ = rx.await;
                }
                Ok(())
            }

            async fn call(
                &self,
                msg: Bytes,
                _: Ctx<'_, Self, ()>,
            ) -> Result<Option<Bytes>, Self::Error> {
                self.0.set(true);
                self.2.notify();
                Ok(Some(msg))
            }
        }

        let (client, server) = Io::create();
        client.remote_buffer_cap(0);

        let (disp, _) = Dispatcher::new_debug(
            nio::Io::new(
                server,
                SharedCfg::new("DBG").add(IoConfig::new().set_write_backpressure(2)),
            ),
            BytesCodec,
            Srv(
                Cell::new(false),
                Cell::new(Some(rx)),
                ntex_service::ReadyNotifier::new(),
            ),
            fn_service(async move |_: Control<()>| Ok::<_, ()>(None)),
        );
        let done = spawn_disp(disp);

        client.write("123456789");
        client.remote_buffer_cap(16);
        let res = client.read().await;
        assert_eq!(res.unwrap(), Bytes::from_static(b"123456789"));
        client.close().await;
        let _ = ctx.send(());
        assert_stops("service is ready", &done).await;
    }

    /// Control service that records `wr` and stop messages
    #[derive(Clone)]
    struct WrCtl {
        /// Ordered record of started and completed backpressure calls and stop messages.
        log: Rc<RefCell<Vec<&'static str>>>,
        /// `wr(true)` handling waits for the gate
        gate: Option<Condition<()>>,
        /// response for `wr(false)`
        resp: Option<Bytes>,
        /// `wr(false)` fails
        fail: bool,
    }

    impl WrCtl {
        /// Creates a logging control service with optional gating of enabled-backpressure handling.
        fn new(gate: Option<Condition<()>>) -> Self {
            WrCtl {
                log: Rc::default(),
                gate,
                resp: None,
                fail: false,
            }
        }
    }

    impl Service<(), Control<()>> for WrCtl {
        type Res = Option<Bytes>;
        type Error = ();

        async fn call(&self, msg: Control<()>, _: Ctx<'_, Self, ()>) -> Result<Option<Bytes>, ()> {
            match msg {
                Control::WrBackpressure(st) if st.enabled() => {
                    self.log.borrow_mut().push("wr1");
                    if let Some(gate) = &self.gate {
                        gate.wait().await;
                    }
                    self.log.borrow_mut().push("wr1-done");
                    Ok(None)
                }
                Control::WrBackpressure(_) => {
                    self.log.borrow_mut().push("wr0");
                    if self.fail { Err(()) } else { Ok(self.resp.clone()) }
                }
                Control::Stop(_) => {
                    self.log.borrow_mut().push("stop");
                    Ok(None)
                }
            }
        }
    }

    /// Starts a large-response dispatcher with a blocked peer and configurable write deadline.
    fn wr_dispatcher(
        ctl: WrCtl,
        write_timeout: Seconds,
    ) -> (Io, nio::IoRef, oneshot::Receiver<Result<(), ()>>) {
        let (client, server) = Io::create();
        client.remote_buffer_cap(0);

        let cfg = SharedCfg::new("DBG").add(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_write_backpressure(32 * 1024)
                .set_write_timeout(write_timeout),
        );
        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, cfg),
            BytesCodec,
            fn_service(async |_: Bytes| {
                Ok::<_, DispatcherError<()>>(Some(Bytes::from(vec![b'x'; 65_536])))
            }),
            ctl,
        );
        let (tx, rx) = oneshot::channel();
        ntex_util::spawn(async move {
            let _ = tx.send(disp.await);
        });
        client.write("1");
        (client, io, rx)
    }

    /// STATEMENT: Disabled-backpressure control messages wait for enabled-backpressure handling to complete.
    ///
    /// HOW:
    /// - Gate the `wr(true)` control call, then flush the response to release backpressure.
    /// - Verify only the enabled message is logged while its handler waits, then open the gate and verify enable completion precedes `wr(false)`.
    #[ntex::test]
    async fn test_wr_in_order() {
        let gate = Condition::new();
        let ctl = WrCtl::new(Some(gate.clone()));
        let (client, _io, _rx) = wr_dispatcher(ctl.clone(), Seconds::ZERO);
        assert!(wait_until(|| ctl.log.borrow().len() == 1).await);

        // backpressure is released while wr(true) is pending
        client.remote_buffer_cap(1024 * 1024);
        let _ = read_exact(&client, 65_536).await;
        sleep(Millis(50)).await;
        assert_eq!(&ctl.log.borrow()[..], &["wr1"]);

        gate.notify(());
        assert!(wait_until(|| ctl.log.borrow().len() == 3).await);
        assert_eq!(&ctl.log.borrow()[..], &["wr1", "wr1-done", "wr0"]);
    }

    /// Waits until the one second write timeout stops the dispatcher.
    async fn wait_write_timeout(io: &nio::IoRef) {
        sleep(Millis(900)).await;
        assert!(wait_until(|| io.close_reason() == Some(CloseReason::WriteTimeout)).await);
    }

    /// STATEMENT: Stop control handling waits for a pending write-backpressure control call.
    ///
    /// HOW:
    /// - Gate `wr(true)` and wait until the one-second write timeout stops the dispatcher.
    /// - Verify no stop is logged after another 100 ms, then open the gate and verify `wr(true)` completes before stop.
    #[ntex::test]
    async fn test_wr_before_stop() {
        let gate = Condition::new();
        let ctl = WrCtl::new(Some(gate.clone()));
        let (_client, io, _rx) = wr_dispatcher(ctl.clone(), Seconds(1));

        // write timeout stops the dispatcher while wr(true) is pending
        wait_write_timeout(&io).await;
        sleep(Millis(100)).await;
        assert_eq!(&ctl.log.borrow()[..], &["wr1"]);

        gate.notify(());
        assert!(wait_until(|| ctl.log.borrow().len() == 3).await);
        assert_eq!(&ctl.log.borrow()[..], &["wr1", "wr1-done", "stop"]);
    }

    /// STATEMENT: A write-backpressure control call that never completes does not prevent the stop message.
    ///
    /// HOW:
    /// - Gate `wr(true)` forever and wait until the one-second write timeout stops the dispatcher.
    /// - Verify the stop message is delivered within the following two seconds without completing `wr(true)`.
    /// - Verify the dispatcher completes.
    #[ntex::test]
    async fn test_stop_cancels_stuck_wr() {
        let ctl = WrCtl::new(Some(Condition::new()));
        let (_client, io, rx) = wr_dispatcher(ctl.clone(), Seconds(1));

        wait_write_timeout(&io).await;
        assert_eq!(&ctl.log.borrow()[..], &["wr1"]);

        sleep(Millis(900)).await;
        assert!(wait_until(|| ctl.log.borrow().len() == 2).await);
        assert_eq!(&ctl.log.borrow()[..], &["wr1", "stop"]);
        assert_eq!(timeout(Millis(3000), rx).await.unwrap(), Ok(Ok(())));
    }

    /// STATEMENT: The dispatcher shuts down if the control service is never ready for the stop message.
    ///
    /// HOW:
    /// - Start with a control service that stays busy and terminate the io.
    /// - Verify the dispatcher still waits after 300 ms and completes within the helper's timeout.
    #[ntex::test]
    async fn test_stop_control_never_ready() {
        let (_client, server) = Io::create();
        let (disp, io) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(IoConfig::new())),
            ByteCodec,
            fn_service(async move |_: Bytes| Ok::<_, DispatcherError<()>>(None)),
            Ctl {
                busy: Rc::new(Cell::new(true)),
                gate: Rc::default(),
                fail: false,
                changed: ntex_service::ReadyNotifier::new(),
            },
        );
        let done = spawn_disp(disp);
        sleep(Millis(25)).await;
        io.terminate();
        sleep(Millis(300)).await;
        assert!(!done.get());
        assert_stops("control is not ready", &done).await;
    }

    /// STATEMENT: Responses returned by write-backpressure control handlers are encoded onto the connection.
    ///
    /// HOW:
    /// - Configure a `wr(false)` response containing `wr`, then unblock the peer after backpressure is enabled.
    /// - Read 65,538 bytes, verify the output ends with `wr`, and verify enabled handling completed before the disabled message.
    #[ntex::test]
    async fn test_wr_response() {
        let mut ctl = WrCtl::new(None);
        ctl.resp = Some(Bytes::from_static(b"wr"));
        let (client, _io, _rx) = wr_dispatcher(ctl.clone(), Seconds::ZERO);
        assert!(wait_until(|| ctl.log.borrow().len() == 2).await);

        client.remote_buffer_cap(1024 * 1024);
        let buf = read_exact(&client, 65_538).await;
        assert_eq!(buf.len(), 65_538);
        assert!(buf.ends_with(b"wr"));
        assert_eq!(&ctl.log.borrow()[..], &["wr1", "wr1-done", "wr0"]);
    }

    /// STATEMENT: A write-backpressure control error returns directly without sending a stop message.
    ///
    /// HOW:
    /// - Make `wr(false)` fail after a large response enables backpressure, then allow the peer to drain output.
    /// - Verify the dispatcher returns `Err(())` and the control log contains enable, enable completion, and disable but no stop.
    /// - Verify the close reason is `CloseReason::Service`.
    #[ntex::test]
    async fn test_wr_error() {
        let mut ctl = WrCtl::new(None);
        ctl.fail = true;
        let (client, io, rx) = wr_dispatcher(ctl.clone(), Seconds::ZERO);
        assert!(wait_until(|| ctl.log.borrow().len() == 2).await);

        client.remote_buffer_cap(1024 * 1024);
        assert_eq!(timeout(Millis(1000), rx).await.unwrap().unwrap(), Err(()));
        assert_eq!(&ctl.log.borrow()[..], &["wr1", "wr1-done", "wr0"]);
        assert_eq!(io.close_reason(), Some(CloseReason::Service));
    }

    /// Readiness gate for one filter direction, retaining the latest task to wake on changes.
    #[derive(Debug, Default)]
    struct GateDir {
        /// Whether successful underlying readiness is converted to pending.
        blocked: Cell<bool>,
        /// Latest task polling the gate, consumed when its state changes.
        waker: RefCell<Option<std::task::Waker>>,
        /// One-shot observation used to synchronize tests with a filter-induced pause.
        on_pause: RefCell<Option<oneshot::Sender<()>>>,
    }

    impl GateDir {
        /// Registers the task and delays successful readiness while blocked, preserving errors.
        fn poll(&self, res: Poll<io::Result<()>>, cx: &Context<'_>) -> Poll<io::Result<()>> {
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            match res {
                Poll::Ready(Ok(())) if self.blocked.get() => {
                    if let Some(notify) = self.on_pause.borrow_mut().take() {
                        let _ = notify.send(());
                    }
                    Poll::Pending
                }
                res => res,
            }
        }

        /// Changes the gate and wakes its most recently registered polling task.
        fn set(&self, blocked: bool) {
            self.blocked.set(blocked);
            if let Some(waker) = self.waker.borrow_mut().take() {
                waker.wake();
            }
        }
    }

    /// Gate control: pause input or hold output in the filter.
    #[derive(Debug, Clone, Default)]
    struct GateCtl(Rc<(GateDir, GateDir)>);

    impl GateCtl {
        /// Changes filter readiness, pausing or resuming inbound delivery.
        fn block_read(&self, blocked: bool) {
            self.0.0.set(blocked);
        }

        /// Holds or releases outbound bytes in the filter layer and wakes its waiter.
        fn block_write(&self, blocked: bool) {
            self.0.1.set(blocked);
        }
    }

    /// Filter wrapper applying the read gate to the underlying filter's readiness.
    struct GateFilter<F>(F, GateCtl);

    /// Pass-through filter layer that retains outbound bytes while its write gate is blocked.
    #[derive(Debug)]
    struct GateLayer(GateCtl);

    impl nio::FilterLayer for GateLayer {
        fn process_read_buf(&self, buf: &nio::FilterBuf<'_>) -> io::Result<()> {
            buf.with_read_buffers(|src, dst| {
                if let Some(src) = src {
                    dst.extend_from_slice(src);
                    src.clear();
                }
            });
            Ok(())
        }

        fn process_write_buf(&self, buf: &nio::FilterBuf<'_>) -> io::Result<()> {
            if !self.0.0.1.blocked.get() {
                buf.with_write_buffers(ntex_bytes::BytePages::move_to);
            }
            Ok(())
        }

        fn shutdown(&self, _: &nio::FilterBuf<'_>) -> io::Result<Poll<()>> {
            Ok(Poll::Ready(()))
        }
    }

    impl<F: nio::Filter> nio::Filter for GateFilter<F> {
        fn query(&self, id: std::any::TypeId) -> Option<Box<dyn std::any::Any>> {
            self.0.query(id)
        }

        fn process_read_buf(&self, ctx: &mut nio::FilterCtx<'_>) -> std::io::Result<()> {
            self.0.process_read_buf(ctx)
        }

        fn process_write_buf(&self, ctx: &mut nio::FilterCtx<'_>) -> std::io::Result<()> {
            self.0.process_write_buf(ctx)
        }

        fn shutdown(&self, ctx: &mut nio::FilterCtx<'_>) -> std::io::Result<Poll<()>> {
            self.0.shutdown(ctx)
        }

        fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.1.0.0.poll(self.0.poll_ready(cx), cx)
        }
    }

    /// Spawns a dispatcher over a gated filter chain
    fn spawn_gated<U, S, C>(
        server: Io,
        cfg: SharedCfg,
        codec: U,
        srv: S,
        control: C,
    ) -> (GateCtl, nio::IoRef)
    where
        U: Decoder<Error = DecodeError>
            + Encoder<Error = EncodeError>
            + FrameState
            + Clone
            + 'static,
        S: Service<(), Request<U>, Res = Option<Response<U>>, Error = DispatcherError<()>>
            + 'static,
        C: Service<(), Control<()>, Res = Option<ControlResponse<U>>, Error = ()> + 'static,
    {
        let gate = GateCtl::default();
        let g = gate.clone();
        let io = nio::Io::new(server, cfg)
            .add_filter(GateLayer(gate.clone()))
            .map_filter(move |f| GateFilter(f, g));
        let ioref = io.get_ref();
        let disp = Dispatcher::new(
            IoBoxed::from(io),
            codec,
            Pipeline::new((), srv),
            Pipeline::new((), control),
        );
        ntex_util::spawn(disp);
        (gate, ioref)
    }

    /// Echo dispatcher of 8 byte frames over a gated filter chain
    fn gated_dispatcher(
        cfg: IoConfig,
    ) -> (Io, GateCtl, nio::IoRef, Rc<RefCell<Vec<MqttProtocolError>>>) {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024);

        let errs = Rc::new(RefCell::new(Vec::new()));
        let errs2 = errs.clone();
        let srv = fn_service(async move |msg: Bytes| Ok::<_, DispatcherError<()>>(Some(msg)));
        let control = fn_service(async move |msg: Control<()>| {
            if let Control::Stop(Reason::Protocol(err)) = msg {
                errs2.borrow_mut().push(*err.get_ref());
            }
            Ok::<_, ()>(None)
        });
        let cfg = SharedCfg::new("DBG").add(cfg).into();
        let (gate, io) = spawn_gated(server, cfg, BytesLenCodec(8), srv, control);
        (client, gate, io, errs)
    }

    /// STATEMENT: Filter-induced read pauses suspend the frame-read deadline without charging the peer.
    ///
    /// HOW:
    /// - Begin an eight-byte frame under a frame-rate deadline, block filter readiness, and send its remaining bytes.
    /// - Wait beyond the cumulative budget and verify the connection is active with no errors.
    /// - Unblock the filter and verify the full echo arrives and the filter is no longer paused.
    #[ntex::test]
    async fn test_filter_pause_suspends_frame_read_timer() {
        let (client, gate, io, errs) = gated_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds::ZERO)
                .set_frame_read_rate(Seconds(1), Seconds(2), 2),
        );

        // a partial frame arms the frame read timer
        client.write("1234");
        sleep(Millis(100)).await;

        // the peer sends the rest of the frame while the filter is not ready
        gate.block_read(true);
        client.write("5678");
        sleep(Millis(100)).await;
        assert!(io.is_filter_paused());

        sleep(Millis(3000)).await;
        assert!(io.is_active());
        assert!(errs.borrow().is_empty());

        gate.block_read(false);
        assert_eq!(&read_exact(&client, 8).await[..], b"12345678");
        assert!(!io.is_filter_paused());
        assert!(errs.borrow().is_empty());
    }

    /// STATEMENT: Keep-alive is suspended during filter pauses and resumes after input delivery.
    ///
    /// HOW:
    /// - Block filter readiness before sending a complete frame and wait beyond a one-second keep-alive.
    /// - Verify the connection remains active without errors, then unblock and verify the echo.
    /// - Leave the resumed connection idle and verify it stops with exactly `MqttProtocolError::KeepAliveTimeout`.
    #[ntex::test]
    async fn test_filter_pause_suspends_keepalive() {
        let (client, gate, io, errs) =
            gated_dispatcher(IoConfig::new().set_keepalive_timeout(Seconds(1)));

        // the peer sends a frame while the filter is not ready
        sleep(Millis(100)).await;
        gate.block_read(true);
        client.write("12345678");
        sleep(Millis(100)).await;
        assert!(io.is_filter_paused());

        sleep(Millis(2000)).await;
        assert!(io.is_active());
        assert!(errs.borrow().is_empty());

        gate.block_read(false);
        assert_eq!(&read_exact(&client, 8).await[..], b"12345678");

        // keep-alive is armed again once reads resume
        sleep(Millis(2000)).await;
        assert!(!io.is_active());
        assert!(matches!(
            &errs.borrow()[..],
            [MqttProtocolError::KeepAliveTimeout]
        ));
    }

    /// `write_timeout_srv` over a gated filter chain
    fn gated_write_dispatcher(
        client_cap: usize,
    ) -> (Io, GateCtl, nio::IoRef, Rc<RefCell<Vec<u8>>>) {
        let (client, server) = Io::create();
        client.remote_buffer_cap(client_cap);
        let (srv, control, data) = write_timeout_srv(true);
        let (gate, io) = spawn_gated(server, write_timeout_cfg(), BytesCodec, srv, control);
        (client, gate, io, data)
    }

    /// STATEMENT: Filter-induced pauses suspend write timeout until retained output can be released.
    ///
    /// HOW:
    /// - Hold a large response in the filter, then block filter readiness and verify backpressure is enabled.
    /// - Wait beyond the write deadline and verify no timeout, then release both gates.
    /// - Verify all 65,536 bytes flush, the filter resumes, and the log contains only enable/disable events.
    #[ntex::test]
    async fn test_filter_pause_suspends_write_timeout() {
        let (client, gate, io, data) = gated_write_dispatcher(1024 * 1024);

        // the response waits for the filter, write backpressure is enabled
        gate.block_write(true);
        client.write("1");
        sleep(Millis(100)).await;
        gate.block_read(true);
        sleep(Millis(100)).await;
        assert!(io.is_filter_paused());
        assert_eq!(&data.borrow()[..], &[1]);

        sleep(Millis(2500)).await;
        assert!(io.is_active());
        assert_eq!(&data.borrow()[..], &[1]);

        gate.block_write(false);
        gate.block_read(false);
        assert_eq!(read_exact(&client, 65_536).await.len(), 65_536);
        assert!(!io.is_filter_paused());
        assert!(wait_until(|| data.borrow().len() == 2).await);
        assert_eq!(&data.borrow()[..], &[1, 2]);
    }

    /// STATEMENT: Write timeout receives a fresh deadline after a filter pause ends.
    ///
    /// HOW:
    /// - Block peer writes, retain a large response in the filter, and pause filter readiness longer than the write deadline.
    /// - Verify the connection remains active while paused, then release both filter gates without unblocking the peer.
    /// - Verify it initially remains active after resuming, then stops with backpressure enable followed by write timeout.
    #[ntex::test]
    async fn test_write_timeout_restarts_after_filter_pause() {
        let (client, gate, io, data) = gated_write_dispatcher(0);

        gate.block_write(true);
        client.write("1");
        sleep(Millis(100)).await;
        gate.block_read(true);
        sleep(Millis(1500)).await;
        assert!(io.is_filter_paused());
        assert!(io.is_active());

        // the peer does not read, the timeout starts over once writes resume
        gate.block_write(false);
        gate.block_read(false);
        sleep(Millis(500)).await;
        assert!(!io.is_filter_paused());
        assert!(io.is_active());
        assert!(wait_until(|| !io.is_active()).await);
        assert_eq!(&data.borrow()[..], &[1, 3]);
    }

    /// Constructs an unspawned dispatcher for direct state-transition checks.
    fn idle_dispatcher(cfg: IoConfig) -> (Io, Dispatcher<ByteCodec, (), ()>) {
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024 * 1024);
        let (dispatcher, _) = Dispatcher::new_debug(
            nio::Io::new(server, SharedCfg::new("DBG").add(cfg)),
            ByteCodec,
            fn_service(async |_: Bytes| Ok::<_, DispatcherError<()>>(None)),
            fn_service(async |_: Control<()>| Ok::<_, ()>(None)),
        );
        (client, dispatcher)
    }

    /// STATEMENT: A backpressure-control response encoding error is delivered as the protocol stop reason.
    ///
    /// HOW:
    /// - Queue enough output for a blocked peer to enable backpressure and return an unencodable `X` from its control handler.
    /// - Drive the dispatcher to completion and verify exactly one enable and one malformed-encoding stop message.
    #[ntex::test]
    async fn test_wr_response_encode_error() {
        let (client, server) = Io::create();
        client.remote_buffer_cap(0);
        let cfg = IoConfig::new().set_write_backpressure(64 * 1024);
        let server = nio::Io::new(server, SharedCfg::new("DBG").add(cfg));
        let messages = Rc::new(RefCell::new(Vec::new()));
        let seen = messages.clone();
        let (mut dispatcher, io) = Dispatcher::new_debug(
            server,
            ByteCodec,
            fn_service(async |_: Bytes| Ok::<_, DispatcherError<()>>(None)),
            fn_service(async move |message: Control<()>| match message {
                Control::WrBackpressure(state) => {
                    assert!(state.enabled());
                    seen.borrow_mut().push("enabled");
                    Ok::<_, ()>(Some(Bytes::from_static(b"X")))
                }
                Control::Stop(Reason::Protocol(error)) => {
                    assert_eq!(
                        *error.get_ref(),
                        MqttProtocolError::Encode(EncodeError::MalformedPacket)
                    );
                    seen.borrow_mut().push("encode error");
                    Ok(None)
                }
                message @ Control::Stop(_) => panic!("unexpected control message: {message:?}"),
            }),
        );
        io.encode(Bytes::from(vec![b'a'; 128 * 1024]), &ByteCodec)
            .unwrap();
        assert!(io.is_write_backpressure());
        ntex_util::future::lazy(|cx| dispatcher.inner.enter_backpressure(cx)).await;
        client.remote_buffer_cap(1024 * 1024);
        assert_eq!(timeout(Millis(5_000), dispatcher).await, Ok(Ok(())));
        assert_eq!(&*messages.borrow(), &["enabled", "encode error"]);
    }

    /// STATEMENT: Read-side timer purposes follow incomplete-frame progress and ignore stopped expirations.
    ///
    /// HOW:
    /// - Update an idle dispatcher, an incomplete frame, and a completed frame in sequence.
    /// - Assert keep-alive and frame-read purposes, the keep-alive error, and a frame-rate extension.
    /// - Assert completion stops the timer and repeated stopped expirations succeed.
    #[ntex::test]
    async fn test_timer_purposes_follow_frame_progress() {
        let (_client, mut dispatcher) = idle_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds(30))
                .set_frame_read_rate(Seconds(1), Seconds(3), 2),
        );
        let inner = &mut dispatcher.inner;
        assert_eq!(inner.timers.active, Timer::Stopped);
        assert_eq!(inner.handle_timeout(), Ok(()));
        inner.update_timer(&Decoded {
            item: None,
            remains: 0,
            consumed: 0,
        });
        assert_eq!(inner.timers.active, Timer::KeepAlive);
        assert_eq!(
            inner.handle_timeout(),
            Err(MqttProtocolError::KeepAliveTimeout)
        );

        inner.update_timer(&Decoded {
            item: None,
            remains: 3,
            consumed: 0,
        });
        assert_eq!(inner.timers.active, Timer::FrameRead);
        assert_eq!(inner.handle_timeout(), Ok(()));
        let progress = inner.timers.read.progress().unwrap();
        assert_eq!(progress.consumed, 0);
        assert_eq!(progress.max_timeout, Seconds(2));

        inner.update_timer(&Decoded {
            item: Some(Bytes::from_static(b"abc")),
            remains: 0,
            consumed: 3,
        });
        assert_eq!(inner.timers.active, Timer::Stopped);
        assert_eq!(inner.handle_timeout(), Ok(()));
        assert_eq!(inner.handle_timeout(), Ok(()));
    }

    /// STATEMENT: Complete frames keep the keep-alive timer registered, and the next wait moves
    /// its deadline.
    ///
    /// HOW:
    /// - Arm the keep-alive timer, then report two complete frames and verify the transport timer
    ///   is the same and its expiry is ignored.
    /// - Report a decode attempt without input and verify the deadline is a full timeout away.
    /// - Report a complete and a partial frame and verify the frame-read timer replaces it.
    /// - Report a complete frame, then verify `stop_timer()` removes an armed keep-alive timer,
    ///   also when it is suspended.
    #[ntex::test]
    async fn test_keepalive_timer_is_suspended() {
        let (_client, mut dispatcher) = idle_dispatcher(
            IoConfig::new()
                .set_keepalive_timeout(Seconds(30))
                .set_frame_read_rate(Seconds(5), Seconds::ZERO, 2),
        );
        let inner = &mut dispatcher.inner;
        let input = |item: bool, remains| Decoded {
            item: item.then(|| Bytes::from_static(b"a")),
            remains,
            consumed: usize::from(item),
        };

        inner.update_timer(&input(false, 0));
        let hnd = inner.io.timer_handle();
        assert!(hnd.is_set());
        for _ in 0..2 {
            inner.update_timer(&input(true, 0));
            assert_eq!(inner.timers.active, Timer::Suspended);
            assert_eq!(inner.io.timer_handle(), hnd);
            assert_eq!(inner.handle_timeout(), Ok(()));
        }

        sleep(Millis(1100)).await;
        let start = now();
        inner.update_timer(&input(false, 0));
        assert_eq!(inner.timers.active, Timer::KeepAlive);
        assert!(inner.io.timer_handle().instant() >= start + Duration::from_secs(30));

        inner.update_timer(&input(true, 1));
        inner.update_timer(&input(false, 1));
        assert_eq!(inner.timers.active, Timer::FrameRead);
        assert!(inner.io.timer_handle().instant() < start + Duration::from_secs(10));

        inner.update_timer(&input(true, 0));
        assert_eq!(inner.timers.active, Timer::Stopped);
        assert!(!inner.io.timer_handle().is_set());

        for timer in [Timer::KeepAlive, Timer::Suspended] {
            inner.update_timer(&input(false, 0));
            if timer == Timer::Suspended {
                inner.update_timer(&input(true, 0));
            }
            assert_eq!(inner.timers.active, timer);
            assert!(inner.io.timer_handle().is_set());
            inner.stop_timer();
            assert_eq!(inner.timers.active, Timer::Stopped);
            assert!(!inner.io.timer_handle().is_set());
        }
    }

    /// STATEMENT: A complete frame received with the keep-alive expiry starts a new deadline.
    ///
    /// HOW:
    /// - Arm a one-second keep-alive timer and let it expire without polling the dispatcher.
    /// - Report a complete frame and a decode attempt without input, and verify the expiry is
    ///   cleared and the deadline is a full timeout away.
    #[ntex::test]
    async fn test_suspended_keepalive_restarts_after_expiry() {
        let (_client, mut dispatcher) =
            idle_dispatcher(IoConfig::new().set_keepalive_timeout(Seconds(1)));
        let inner = &mut dispatcher.inner;
        inner.update_timer(&Decoded {
            item: None,
            remains: 0,
            consumed: 0,
        });
        sleep(Millis(1000)).await;
        assert!(wait_until(|| inner.io.is_timer_expired()).await);

        let start = now();
        inner.update_timer(&Decoded {
            item: Some(Bytes::from_static(b"a")),
            remains: 0,
            consumed: 1,
        });
        assert_eq!(inner.handle_timeout(), Ok(()));
        inner.update_timer(&Decoded {
            item: None,
            remains: 0,
            consumed: 0,
        });
        assert_eq!(inner.timers.active, Timer::KeepAlive);
        assert!(!inner.io.is_timer_expired());
        assert!(inner.io.timer_handle().instant() >= start + Duration::from_secs(1));
    }

    /// STATEMENT: An elapsed write timer is harmless after output backpressure has already cleared.
    ///
    /// HOW:
    /// - Arm a write timer while output for a blocked peer exceeds the high watermark.
    /// - Flush all output, then handle the stale expiration and verify the timer stops without a protocol error.
    #[ntex::test]
    async fn test_stale_write_timeout_after_flush() {
        let (client, mut dispatcher) = idle_dispatcher(
            IoConfig::new()
                .set_write_backpressure(32 * 1024)
                .set_write_timeout(Seconds(30)),
        );
        client.remote_buffer_cap(0);
        let inner = &mut dispatcher.inner;
        inner
            .io
            .encode(Bytes::from(vec![b'a'; 65_536]), &ByteCodec)
            .unwrap();
        assert!(inner.io.is_write_backpressure());
        inner.start_write_timer();
        assert_eq!(inner.timers.active, Timer::Write);
        client.remote_buffer_cap(1024 * 1024);
        inner.io.flush(true).await.unwrap();
        assert!(!inner.io.is_write_backpressure());
        assert_eq!(inner.handle_timeout(), Ok(()));
        assert_eq!(inner.timers.active, Timer::Stopped);
    }

    /// STATEMENT: A paused request reader still receives write-timeout status updates.
    ///
    /// HOW:
    /// - Block peer writes, queue output, and enter backpressure with a one-second write deadline.
    /// - Await read-pause status updates and verify expiration becomes a `WriteTimeout` control message.
    #[ntex::test]
    async fn test_write_timeout_status_while_read_paused() {
        let (client, mut dispatcher) = idle_dispatcher(
            IoConfig::new()
                .set_write_backpressure(32 * 1024)
                .set_write_timeout(Seconds(1)),
        );
        client.remote_buffer_cap(0);
        let inner = &mut dispatcher.inner;
        inner
            .io
            .encode(Bytes::from(vec![b'a'; 65_536]), &ByteCodec)
            .unwrap();
        ntex_util::future::lazy(|cx| inner.enter_backpressure(cx)).await;
        assert_eq!(inner.timers.active, Timer::Write);
        let message = timeout(
            Millis(5_000),
            std::future::poll_fn(|cx| match inner.poll_read_pause(cx) {
                Poll::Ready(None) => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                result => result,
            }),
        )
        .await
        .unwrap();
        assert!(matches!(
            message,
            Some(Control::Stop(Reason::Protocol(error)))
                if *error.get_ref() == MqttProtocolError::WriteTimeout
        ));
    }

    /// STATEMENT: A write timer expiring during a newly observed filter pause stops without blaming the peer.
    ///
    /// HOW:
    /// - Retain output behind a write filter, arm its write deadline, and synchronize with a read-filter pause.
    /// - Verify backpressure remains active but expiration succeeds and stops the timer.
    /// - Release both filter gates and verify the retained bytes flush successfully.
    #[ntex::test]
    async fn test_stale_write_timeout_during_filter_pause() {
        let gate = GateCtl::default();
        gate.block_write(true);
        gate.block_read(true);
        let (notify, paused) = oneshot::channel();
        *gate.0.0.on_pause.borrow_mut() = Some(notify);
        let (client, server) = Io::create();
        client.remote_buffer_cap(1024 * 1024);
        let cfg = SharedCfg::new("DBG").add(
            IoConfig::new()
                .set_write_backpressure(32 * 1024)
                .set_write_timeout(Seconds(30)),
        );
        let filter_gate = gate.clone();
        let io = nio::Io::new(server, cfg)
            .add_filter(GateLayer(gate.clone()))
            .map_filter(move |filter| GateFilter(filter, filter_gate));
        let mut dispatcher = Dispatcher::new(
            IoBoxed::from(io),
            ByteCodec,
            Pipeline::new(
                (),
                fn_service(async |_: Bytes| Ok::<_, DispatcherError<()>>(None)),
            ),
            Pipeline::new((), fn_service(async |_: Control<()>| Ok::<_, ()>(None))),
        );
        let inner = &mut dispatcher.inner;
        inner
            .io
            .encode(Bytes::from(vec![b'a'; 65_536]), &ByteCodec)
            .unwrap();
        inner.start_write_timer();
        assert_eq!(inner.timers.active, Timer::Write);
        client.write(b"1");
        timeout(Millis(5_000), paused).await.unwrap().unwrap();
        assert!(inner.io.is_filter_paused());
        assert!(inner.io.is_write_backpressure());
        assert_eq!(inner.handle_timeout(), Ok(()));
        assert_eq!(inner.timers.active, Timer::Stopped);
        gate.block_write(false);
        gate.block_read(false);
        inner.io.flush(true).await.unwrap();
        assert_eq!(client.read_any().len(), 65_536);
    }

    /// STATEMENT: A read timer expiring together with a part of a streamed packet during a filter
    /// pause is suspended without blaming the peer.
    ///
    /// HOW:
    /// - Buffer a partial `p` item, arm keep-alive, and pause reading in the filter.
    /// - Handle the expiry and verify the item is taken, the timer is stopped, and no stop reason is set.
    /// - Release the filter and verify the next decode attempt arms keep-alive again.
    #[ntex::test]
    async fn test_partial_item_expiry_during_filter_pause() {
        let gate = GateCtl::default();
        let (notify, paused) = oneshot::channel();
        *gate.0.0.on_pause.borrow_mut() = Some(notify);
        let (client, server) = Io::create();
        let cfg = SharedCfg::new("DBG").add(IoConfig::new().set_keepalive_timeout(Seconds(30)));
        let filter_gate = gate.clone();
        let io = nio::Io::new(server, cfg)
            .add_filter(GateLayer(gate.clone()))
            .map_filter(move |filter| GateFilter(filter, filter_gate));
        let mut dispatcher = Dispatcher::new(
            IoBoxed::from(io),
            ChunkCodec::default(),
            Pipeline::new(
                (),
                fn_service(async |_: Bytes| Ok::<_, DispatcherError<()>>(None)),
            ),
            Pipeline::new((), fn_service(async |_: Control<()>| Ok::<_, ()>(None))),
        );
        let inner = &mut dispatcher.inner;
        let no_input = || Decoded {
            item: None,
            remains: 0,
            consumed: 0,
        };
        inner.update_timer(&no_input());
        assert_eq!(inner.timers.active, Timer::KeepAlive);

        client.write("p");
        assert!(wait_until(|| inner.io.with_read_dst(|b| b.len() == 1)).await);
        gate.block_read(true);
        timeout(Millis(5_000), paused).await.unwrap().unwrap();
        assert!(inner.io.is_filter_paused());

        ntex_util::future::lazy(|cx| inner.decode_on_timeout(cx)).await;
        assert!(inner.io.with_read_dst(|b| b.is_empty()));
        assert_eq!(inner.timers.active, Timer::Stopped);
        assert!(inner.state.error.take().is_none());

        gate.block_read(false);
        assert!(wait_until(|| !inner.io.is_filter_paused()).await);
        inner.update_timer(&no_input());
        assert_eq!(inner.timers.active, Timer::KeepAlive);
    }
}
