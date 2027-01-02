#![allow(clippy::type_complexity)]
use std::{cell::Cell, cell::RefCell, collections::VecDeque, fmt, num, rc::Rc};

use ntex_bytes::{BytePages, Bytes, BytesMut};
use ntex_codec::{Decoder, Encoder};
use ntex_io::{CloseReason, IoRef};
use ntex_util::{HashMap, channel::pool};

use crate::error::{
    DecodeError, EncodeError, MqttProtocolError, PayloadError, SendPacketError, SpecViolation,
};
use crate::io::{FrameState, STREAM_TAG};
use crate::payload::{OutgoingPayload, PayloadSource};
use crate::send_queue::{self, SendQueue, SendQueueOwner, WaitSendPermit};
use crate::service::SinkState;
use crate::v3::codec::{self, Encoded, Publish};
use crate::{QoS, types::packet_type};

/// Received acknowledgment routed to the corresponding outbound operation.
#[derive(Debug)]
pub(super) enum Ack {
    /// PUBACK completing a `QoS 1` publish.
    Publish(num::NonZeroU16),
    /// PUBREC acknowledging receipt of a `QoS 2` publish.
    Receive(num::NonZeroU16),
    /// PUBCOMP completing the `QoS 2` release handshake.
    Complete(num::NonZeroU16),
    /// SUBACK carrying subscription results.
    Subscribe {
        /// Identifier of the SUBSCRIBE being acknowledged.
        packet_id: num::NonZeroU16,
        /// One success quality of service or failure code per requested subscription.
        status: Vec<codec::SubscribeReturnCode>,
    },
    /// UNSUBACK completing an unsubscribe operation.
    Unsubscribe(num::NonZeroU16),
}

/// Acknowledgment type expected for an outstanding packet identifier.
#[derive(Copy, Clone, Debug)]
pub(super) enum AckType {
    /// PUBACK completing a `QoS 1` publish.
    Publish,
    /// PUBREC acknowledging receipt of a `QoS 2` publish.
    Receive,
    /// PUBCOMP completing the `QoS 2` release handshake.
    Complete,
    /// SUBACK carrying a result for each of this number of topic filters.
    Subscribe(u32),
    /// UNSUBACK completing an unsubscribe operation.
    Unsubscribe,
}

/// Reusable channel storage for acknowledgment receivers and readiness notifications.
pub(super) struct MqttSinkPool {
    /// Channels carrying acknowledgments back to the sending operation.
    queue: pool::Pool<Ack>,
    /// Channels for readiness or streaming-start notifications.
    pub(super) waiters: pool::Pool<()>,
}

impl Default for MqttSinkPool {
    fn default() -> Self {
        Self {
            queue: pool::new(),
            waiters: pool::new(),
        }
    }
}

bitflags::bitflags! {
    /// Connection role and lifecycle markers, with negotiated options where applicable.
    #[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct Flags: u8 {
        /// Marks the client side of the connection.
        const CLIENT          = 0b0000_0001;
        /// Packets from the peer are no longer handled, new sends fail.
        const STOPPED         = 0b0000_0010;
        /// Marks that a callback for nonblocking publish acknowledgments was installed.
        const ON_PUBLISH_ACK  = 0b0000_0100; // on-publish-ack callback
        /// Set after PINGREQ until the matching PINGRESP is received.
        const PING_PENDING    = 0b0000_1000; // PINGREQ is sent, PINGRESP is expected

        /// Records that a DISCONNECT send has been claimed, even if encoding fails.
        const DISCONNECT      = 0b0010_0000; // Disconnect frame is sent
        /// Records that the application handler of the received DISCONNECT is called.
        const DISCONNECT_TAKEN = 0b0100_0000;
    }
}

/// Connection state shared by the MQTT 3.1.1 sink, codec, and dispatcher.
///
/// Tracks outgoing acknowledgments, streaming payloads, and send capacity for one connection.
pub struct MqttShared {
    /// Connection handle used to encode packets, wait for writes, and close transport.
    io: IoRef,
    /// Maximum number of outstanding acknowledgment flows allowed for sends, zero until
    /// the handshake is accepted.
    cap: Cell<usize>,
    /// Acknowledgment tracking for this connection.
    queues: RefCell<MqttSharedQueues>,
    /// Sends waiting for send credit, encoded in queue order.
    send_queue: RefCell<SendQueue>,
    /// Last generated packet identifier, zero if none was generated.
    inflight_idx: Cell<u16>,
    /// Connection role, keep-alive state, and shutdown/callback markers.
    flags: Cell<Flags>,
    /// Open outgoing stream and its remaining payload bytes; `None` when no stream is open.
    streaming: Cell<Option<(u64, num::NonZeroU32)>>,
    /// Identifier for the next outgoing stream, wrapping.
    next_stream: Cell<u64>,
    /// Encoded non-publish packets buffered until the outgoing payload completes.
    deferred: Cell<Option<BytePages>>,
    /// Deferred packets reached the write backpressure limit, the dispatcher stops reading.
    deferred_full: Cell<bool>,
    /// Callback for nonblocking publishes; the boolean marks disconnection without an ack.
    on_publish_ack: Cell<Option<Box<dyn Fn(num::NonZeroU16, bool)>>>,
    /// Source through which the dispatcher delivers an incoming streaming payload.
    pub(super) payload: PayloadSource,
    /// Per-connection codec, including partial incoming and outgoing payload state.
    pub(super) codec: codec::Codec,
    /// Reusable acknowledgment and notification channels shared with other connections.
    pub(super) pool: Rc<MqttSinkPool>,
}

impl fmt::Debug for MqttShared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttShared").finish()
    }
}

/// Outgoing acknowledgment flows and send-credit bookkeeping.
#[derive(Debug)]
struct MqttSharedQueues {
    /// Packet identifiers awaiting an ack and their expected types.
    ///
    /// An absent sender routes `QoS 1` completion through the callback, or marks
    /// a `QoS 2` flow whose caller has gone away.
    // packets awaiting ack, acks of different flows may arrive in any order
    // (MQTT 3.1.1 and 5.0, 4.6)
    inflight: HashMap<num::NonZeroU16, (Option<pool::Sender<Ack>>, AckType)>,
    /// `QoS 1` packet identifiers in send order, used to reject reordered PUBACKs.
    // QoS 1 PUBLISH packet ids in send order
    pubacks: VecDeque<num::NonZeroU16>,
    /// PUBCOMP receivers retained after PUBREC until release or completion.
    // PUBCOMP receivers, one per QoS 2 PUBLISH awaiting release
    rx: HashMap<num::NonZeroU16, pool::Receiver<Ack>>,
}

impl MqttShared {
    /// Creates shared state with no send capacity until the handshake sets its limit.
    pub(super) fn new(
        io: IoRef,
        codec: codec::Codec,
        client: bool,
        pool: Rc<MqttSinkPool>,
    ) -> Self {
        Self {
            io,
            codec,
            pool,
            cap: Cell::new(0),
            flags: Cell::new(if client { Flags::CLIENT } else { Flags::empty() }),
            queues: RefCell::new(MqttSharedQueues {
                inflight: HashMap::default(),
                pubacks: VecDeque::new(),
                rx: HashMap::default(),
            }),
            send_queue: RefCell::default(),
            inflight_idx: Cell::new(0),
            streaming: Cell::new(None),
            next_stream: Cell::new(0),
            deferred: Cell::new(None),
            deferred_full: Cell::new(false),
            on_publish_ack: Cell::new(None),
            payload: PayloadSource::default(),
        }
    }

    /// Returns the transport tag used in connection diagnostics.
    pub(super) fn tag(&self) -> &'static str {
        self.io.tag()
    }

    /// Returns whether this is the client side of the connection.
    pub(super) fn is_client(&self) -> bool {
        self.flags.get().contains(Flags::CLIENT)
    }

    /// Requests graceful transport closure and fails pending sends.
    ///
    /// Attempts DISCONNECT first on clients, unless a previous send already claimed it.
    pub(super) fn close(&self) {
        if self.is_client() && !self.is_disconnect_sent() {
            let _ = self.encode_packet(codec::Packet::Disconnect);
        }
        self.io.close();
        self.clear_queues();
    }

    /// Sets the close reason counted in the io metrics, the first one is kept.
    pub(super) fn set_close_reason(&self, reason: CloseReason) {
        self.io.set_close_reason(reason);
    }

    /// Terminates the transport immediately and fails pending sends without DISCONNECT.
    pub(super) fn force_close(&self) {
        self.io.terminate();
        self.clear_queues();
    }

    /// Terminates a connection whose outgoing streaming payload was abandoned incomplete.
    pub(super) fn streaming_dropped(&self) {
        self.force_close();
    }

    /// Fails the incoming payload source with a cloned, converted dispatcher error.
    pub(super) fn drop_payload<E>(&self, err: &E)
    where
        E: Clone,
        PayloadError: From<E>,
    {
        self.payload.set_error(err.clone().into());
    }

    /// Returns whether more bytes are required for an outgoing publish payload.
    pub(super) fn is_streaming(&self) -> bool {
        self.streaming.get().is_some()
    }

    /// Allocates an identifier for an outgoing stream, the stream is not open yet.
    pub(super) fn next_stream_id(&self) -> u64 {
        let id = self.next_stream.get();
        self.next_stream.set(id.wrapping_add(1));
        id
    }

    /// Returns whether the header of this outgoing stream is encoded and its payload is incomplete.
    pub(super) fn is_stream_open(&self, id: u64) -> bool {
        self.streaming.get().is_some_and(|(open, _)| open == id)
    }

    /// Waits until a `QoS 0` publish can be encoded.
    ///
    /// Returns `false` if the connection closes or the write-readiness wait fails.
    ///
    /// Waits for the handshake, nothing can be sent before CONNACK [MQTT-3.2.0-1].
    /// Waits for an outgoing streaming payload to complete, packets cannot
    /// interleave with it, and for the write buffer to drain to the release
    /// threshold of write backpressure.
    pub(super) async fn wait_publish_ready(&self) -> bool {
        loop {
            if !self.is_active() {
                return false;
            }
            // the limit is never zero after the handshake
            if self.cap.get() == 0 || self.is_streaming() {
                self.io.waiter(STREAM_TAG).await;
                continue;
            }
            if self.io.write_ready().await.is_err() {
                return false;
            }
            // a streaming publish may start while waiting for the write buffer
            if !self.is_streaming() {
                return self.is_active();
            }
        }
    }

    /// Sets whether PINGREQ is awaiting PINGRESP.
    pub(super) fn set_ping_pending(&self, pending: bool) {
        let mut flags = self.flags.get();
        flags.set(Flags::PING_PENDING, pending);
        self.flags.set(flags);
    }

    /// Returns whether PINGREQ is still awaiting PINGRESP.
    pub(super) fn is_ping_pending(&self) -> bool {
        self.flags.get().contains(Flags::PING_PENDING)
    }

    /// Waits until previously encoded packets are no longer blocked by payload or buffer state.
    ///
    /// Returns `false` if the connection closes; does not wait for a full transport flush.
    ///
    /// Packets encoded during an outgoing streaming payload are written once the
    /// payload completes, then the write buffer has to drain to the release threshold
    /// of write backpressure. A streaming payload started later does not delay them.
    pub(super) async fn wait_write_unblocked(&self) -> bool {
        if self.is_streaming() && self.is_active() {
            self.io.waiter(STREAM_TAG).await;
        }
        self.wait_write_ready().await
    }

    /// Waits for the write buffer to drain to the backpressure release threshold.
    ///
    /// Returns `false` if the connection closes, retrying write-readiness timeouts.
    ///
    /// The backpressure flag is not checked again once the buffer is drained;
    /// it is cleared only when the I/O dispatcher runs.
    async fn wait_write_ready(&self) -> bool {
        loop {
            if !self.is_active() {
                return false;
            }
            // write timeout does not close the connection, keep waiting
            if self.io.write_ready().await.is_ok() {
                return self.is_active();
            }
        }
    }

    /// Waits for publish write capacity, returning `false` if the connection closes.
    ///
    /// Write backpressure is the I/O-level flag, set as soon as the write
    /// buffer reaches the high watermark. Without it returns at once, even during a
    /// streaming payload, and encoding the publish fails. With it also waits for
    /// a streaming payload in progress.
    async fn wait_writable(&self) -> bool {
        loop {
            if !self.is_active() {
                return false;
            }
            if !self.io.is_write_backpressure() {
                return true;
            }
            if !self.wait_write_ready().await {
                return false;
            }
            if !self.is_streaming() {
                return true;
            }
            self.io.waiter(STREAM_TAG).await;
        }
    }

    /// Returns whether the connection is open and packets from the peer are handled.
    pub(super) fn is_active(&self) -> bool {
        self.io.is_active() && !self.flags.get().contains(Flags::STOPPED)
    }

    /// Returns whether send credit is available and write backpressure is off.
    ///
    /// Queued sends get send credit first. Does not check connection activity,
    /// exclude an outgoing stream, or reserve credit.
    pub(super) fn is_ready(&self) -> bool {
        self.send_queue.borrow().is_empty() && self.credit() > 0 && !self.io.is_write_backpressure()
    }

    /// Records that the application handler of the received DISCONNECT is called.
    pub(super) fn set_disconnect_taken(&self) {
        let mut flags = self.flags.get();
        flags.insert(Flags::DISCONNECT_TAKEN);
        self.flags.set(flags);
    }

    /// Claims the DISCONNECT marker and returns whether it was already set.
    ///
    /// The first call returns `false`; later calls return `true`, regardless of encoding success.
    pub(super) fn is_disconnect_sent(&self) -> bool {
        let mut flags = self.flags.get();
        let sent = flags.contains(Flags::DISCONNECT);
        if !sent {
            flags.insert(Flags::DISCONNECT);
            self.flags.set(flags);
        }
        sent
    }

    /// Returns send capacity not claimed by outstanding acknowledgment flows or queued sends.
    pub(super) fn credit(&self) -> usize {
        self.cap
            .get()
            .saturating_sub(self.queues.borrow().inflight.len() + self.send_queue.borrow().len())
    }

    /// Allocates the next nonzero packet identifier that is not in flight, wrapping after `u16::MAX`.
    ///
    /// If every identifier is in flight, returns one of them and registration rejects it.
    pub(super) fn next_id(&self) -> num::NonZeroU16 {
        let inflight = &self.queues.borrow().inflight;
        let exhausted = inflight.len() >= usize::from(u16::MAX);
        loop {
            let id = self.inflight_idx.get().wrapping_add(1);
            let id = num::NonZeroU16::new(id).unwrap_or(num::NonZeroU16::MIN);
            self.inflight_idx.set(id.get());
            if exhausted || !inflight.contains_key(&id) {
                return id;
            }
        }
    }

    /// Preserves an explicit publish identifier or assigns the next generated one.
    pub(super) fn set_publish_id(&self, pkt: &mut Publish) -> num::NonZeroU16 {
        if let Some(idx) = pkt.packet_id {
            idx
        } else {
            let idx = self.next_id();
            pkt.packet_id = Some(idx);
            idx
        }
    }

    /// Sets send capacity once the handshake is accepted and starts waiting publishes.
    ///
    /// The caller must encode CONNACK without awaiting, `cap` must not be zero.
    pub(super) fn set_cap(&self, cap: usize) {
        self.cap.set(cap);
        self.grant(&self.queues.borrow());
        // `QoS 0` publishes waiting for the handshake
        self.io.wake(STREAM_TAG);
    }

    /// Installs the callback for nonblocking publish acks and disconnect notifications.
    ///
    /// The callback must not reenter shared state: acknowledgment queues remain borrowed
    /// while it runs, and the callback is temporarily removed from its cell.
    pub(super) fn set_publish_ack(&self, f: Box<dyn Fn(num::NonZeroU16, bool)>) {
        let mut flags = self.flags.get();
        flags.insert(Flags::ON_PUBLISH_ACK);
        self.flags.set(flags);
        self.on_publish_ack.set(Some(f));
    }

    /// Encodes a packet, deferring its bytes until any outgoing publish payload completes.
    pub(super) fn encode_packet(&self, pkt: codec::Packet) -> Result<(), EncodeError> {
        self.io.encode(pkt.into(), self)
    }

    /// Encodes a publish and opens its stream if the payload follows in chunks.
    ///
    /// Rejects a publish while another stream is open. A failed publish does not open a stream.
    pub(super) fn encode_publish(
        &self,
        pkt: Publish,
        payload: OutgoingPayload,
    ) -> Result<(), EncodeError> {
        self.check_streaming()?;
        let (payload, stream) = match payload {
            OutgoingPayload::Full(payload) => (Some(payload), None),
            OutgoingPayload::Stream(id) => {
                let size = num::NonZeroU32::new(pkt.payload_size);
                (None, size.map(|size| (id, size)))
            }
        };
        self.io
            .encode(Encoded::Publish(pkt, payload), &self.codec)?;
        self.streaming.set(stream);
        Ok(())
    }

    /// Appends a payload chunk to an outgoing stream.
    ///
    /// Rejects the chunk if this stream is not open; an oversized chunk terminates the connection.
    /// Completing the payload flushes deferred packets and wakes waiting publishers.
    pub(super) fn encode_publish_payload(
        &self,
        id: u64,
        payload: Bytes,
    ) -> Result<(), EncodeError> {
        let Some((_, remaining)) = self.streaming.get().filter(|(open, _)| *open == id) else {
            return Err(EncodeError::UnexpectedPayload);
        };
        let len = payload.len() as u32;
        if len > remaining.get() {
            self.force_close();
            return Err(EncodeError::OverPublishSize);
        }
        self.io.encode(Encoded::PayloadChunk(payload), self)?;
        let remaining = num::NonZeroU32::new(remaining.get() - len);
        self.streaming
            .set(remaining.map(|remaining| (id, remaining)));
        if remaining.is_none() {
            // publishes waiting for the streaming payload to complete
            self.io.wake(STREAM_TAG);
        }
        Ok(())
    }

    /// Fails pending ack receivers, notifies nonblocking sends, and wakes waiting publishers.
    ///
    /// Removes the publish callback and clears acknowledgment tracking; retained PUBCOMP
    /// receivers are discarded on release, completion, or shared-state destruction.
    fn clear_queues(&self) {
        // publishes waiting for the streaming payload fail
        self.io.wake(STREAM_TAG);

        let mut queues = self.queues.borrow_mut();
        queues.pubacks.clear();
        self.send_queue.borrow_mut().close();

        if let Some(cb) = self.on_publish_ack.take() {
            for (idx, (tx, tp)) in queues.inflight.drain() {
                // a released `QoS 2` publish has no sender either
                if tx.is_none() && matches!(tp, AckType::Publish) {
                    (*cb)(idx, true);
                }
            }
        } else {
            queues.inflight.clear();
        }
    }

    /// Grants send credit to the queue head if capacity allows it.
    ///
    /// The head keeps the credit until its packet is in flight.
    fn grant(&self, queues: &MqttSharedQueues) {
        self.send_queue
            .borrow_mut()
            .grant(queues.inflight.len(), self.cap.get());
    }

    /// Waits for transport write capacity before encoding an outgoing payload chunk.
    ///
    /// Returns `SendPacketError::Disconnected` when closed; does not check for an open stream.
    pub(super) async fn want_payload_stream(&self) -> Result<(), SendPacketError> {
        if self.is_active() && (!self.io.is_write_backpressure() || self.wait_write_ready().await) {
            Ok(())
        } else {
            Err(SendPacketError::Disconnected)
        }
    }

    /// Rejects starting a publish while another outgoing payload is incomplete.
    fn check_streaming(&self) -> Result<(), EncodeError> {
        if self.is_streaming() {
            Err(EncodeError::ExpectPayload)
        } else {
            Ok(())
        }
    }

    /// Processes an acknowledgment and closes the connection on a protocol violation.
    ///
    /// # Panics
    ///
    /// Panics if a nonblocking PUBACK arrives without an installed publish callback.
    pub(super) fn pkt_ack(&self, ack: Ack) -> Result<(), MqttProtocolError> {
        self.pkt_ack_inner(ack).inspect_err(|_| {
            self.close();
        })
    }

    /// Matches an ack to its flow, enforces PUBACK order and the number of SUBACK return
    /// codes, and advances or completes the flow.
    ///
    /// Successful PUBREC keeps the flow in flight until PUBCOMP and automatically sends
    /// PUBREL if its caller has gone away; completion returns send credit.
    ///
    /// # Panics
    ///
    /// Panics if a nonblocking PUBACK arrives without an installed publish callback.
    fn pkt_ack_inner(&self, pkt: Ack) -> Result<(), MqttProtocolError> {
        let mut queues = self.queues.borrow_mut();
        let idx = pkt.packet_id();

        // acks are matched by packet id, the order is defined only within
        // PUBACK, PUBREC and PUBREL flows (MQTT 3.1.1, 4.6)
        let Some(&mut (ref mut tx, tp)) = queues.inflight.get_mut(&idx) else {
            log::trace!("MQTT protocol error, unknown packet id: {idx}");
            return Err(MqttProtocolError::unknown_packet_id());
        };

        if !pkt.is_match(tp) {
            // ack type must match the in-flight packet, PUBREC acknowledges only
            // a QoS 2 PUBLISH and PUBCOMP only a PUBREL (MQTT 3.1.1, 4.3.2, 4.3.3)
            log::trace!(
                "MQTT protocol error, unexpected packet {}, {}",
                pkt.packet_type(),
                tp.expected_str()
            );
            Err(MqttProtocolError::unexpected_packet(
                pkt.packet_type(),
                tp.expected_str(),
            ))
        } else if let (Ack::Subscribe { status, .. }, AckType::Subscribe(filters)) = (&pkt, tp)
            && status.len() != filters as usize
        {
            // [MQTT-3.8.4-5] in 3.1.1, the violation has the number of 5.0
            let err = SpecViolation::Suback_3_8_4_6;
            log::trace!("MQTT protocol error, {err}, packet id: {idx}");
            Err(MqttProtocolError::spec(err))
        } else if matches!(pkt, Ack::Receive(_)) {
            // get publish ack channel
            log::trace!("Ack packet with id: {idx}");

            if tx.take().is_none_or(|tx| tx.send(pkt).is_err()) {
                // the publish future is dropped, nothing can release the publish,
                // PUBREC must be answered with PUBREL (MQTT 3.1.1, 4.3.3)
                log::trace!("Release dropped publish with id: {idx}");
                let _ = self.io.encode(
                    Encoded::Packet(codec::Packet::PublishRelease { packet_id: idx }),
                    self,
                );
                queues.inflight.insert(idx, (None, AckType::Complete));
            } else {
                let (tx, rx) = self.pool.queue.channel();
                queues.rx.insert(idx, rx);
                queues.inflight.insert(idx, (Some(tx), AckType::Complete));
            }
            Ok(())
        } else {
            if matches!(pkt, Ack::Publish(_)) {
                if queues.pubacks.front() != Some(&idx) {
                    log::trace!("MQTT protocol error, out of order PUBACK: {idx}");
                    return Err(MqttProtocolError::generic_violation(
                        "Received PUBACK out of order",
                    ));
                }
                queues.pubacks.pop_front();
            }

            // get publish ack channel
            log::trace!("Ack packet with id: {idx}");
            let tx = queues.inflight.remove(&idx).and_then(|(tx, _)| tx);

            if matches!(pkt, Ack::Complete(_)) {
                queues.rx.remove(&idx);
            }
            if let Some(tx) = tx {
                let _ = tx.send(pkt);
            } else if matches!(pkt, Ack::Publish(_)) {
                let cb = self.on_publish_ack.take().unwrap();
                (*cb)(idx, false);
                self.on_publish_ack.set(Some(cb));
            }

            // wake up queued request (receive max limit)
            self.grant(&queues);
            Ok(())
        }
    }

    /// Encodes a request and registers its expected acknowledgment after success.
    ///
    /// Rejects identifiers already in flight. Encoding errors leave no in-flight
    /// entry behind, so the identifier and send credit remain available.
    pub(super) fn send_with_response(
        &self,
        id: num::NonZeroU16,
        ack: AckType,
        pkt: codec::Packet,
    ) -> Result<pool::Receiver<Ack>, SendPacketError> {
        let mut queues = self.queues.borrow_mut();
        if queues.inflight.contains_key(&id) {
            Err(SendPacketError::PacketIdInUse(id))
        } else {
            match self.io.encode(pkt.into(), self) {
                Ok(()) => {
                    let (tx, rx) = self.pool.queue.channel();
                    queues.inflight.insert(id, (Some(tx), ack));
                    Ok(rx)
                }
                Err(e) => Err(SendPacketError::Encode(e)),
            }
        }
    }

    /// Encodes a publish and registers its expected acknowledgment after success.
    ///
    /// Rejects an in-use identifier or an overlapping stream; `QoS 1` publishes are
    /// also queued for PUBACK ordering.
    pub(super) fn wait_publish_response(
        &self,
        id: num::NonZeroU16,
        ack: AckType,
        pkt: Publish,
        payload: OutgoingPayload,
    ) -> Result<pool::Receiver<Ack>, SendPacketError> {
        self.check_streaming()?;

        let mut queues = self.queues.borrow_mut();
        if queues.inflight.contains_key(&id) {
            Err(SendPacketError::PacketIdInUse(id))
        } else {
            match self.encode_publish(pkt, payload) {
                Ok(()) => {
                    let (tx, rx) = self.pool.queue.channel();
                    queues.inflight.insert(id, (Some(tx), ack));
                    if matches!(ack, AckType::Publish) {
                        queues.pubacks.push_back(id);
                    }
                    Ok(rx)
                }
                Err(e) => Err(SendPacketError::Encode(e)),
            }
        }
    }

    /// Encodes a publish and tracks its ack without allocating a response receiver.
    ///
    /// Rejects an in-use packet identifier or an overlapping stream. Completion is
    /// reported through the installed publish callback for `QoS 1`.
    ///
    /// # Panics
    ///
    /// Panics after successful encoding if no publish callback was installed.
    pub(super) fn wait_publish_response_no_block(
        &self,
        id: num::NonZeroU16,
        ack: AckType,
        pkt: Publish,
        payload: Bytes,
    ) -> Result<(), SendPacketError> {
        self.check_streaming()?;

        let mut queues = self.queues.borrow_mut();
        if queues.inflight.contains_key(&id) {
            Err(SendPacketError::PacketIdInUse(id))
        } else {
            match self.encode_publish(pkt, OutgoingPayload::Full(payload)) {
                Ok(()) => {
                    assert!(
                        self.flags.get().contains(Flags::ON_PUBLISH_ACK),
                        "Publish ack callback is not set"
                    );
                    queues.inflight.insert(id, (None, ack));
                    if matches!(ack, AckType::Publish) {
                        queues.pubacks.push_back(id);
                    }
                    Ok(())
                }
                Err(e) => Err(SendPacketError::Encode(e)),
            }
        }
    }

    /// Reserves send credit and waits for write backpressure to be released.
    ///
    /// The send is queued for send credit immediately, not on the first poll.
    /// Only the queue head waits for write backpressure, so sends are encoded
    /// in queue order. Fails if the connection is closed.
    pub(super) fn wait_send_ready(
        self: &Rc<Self>,
    ) -> impl Future<Output = Result<SendPermit, SendPacketError>> + use<> {
        let permit: WaitSendPermit<Self> = if self.is_active() {
            send_queue::send_permit(self)
        } else {
            send_queue::send_permit_disconnected(self)
        };
        let shared = self.clone();
        async move {
            let permit = permit.await?;
            if shared.wait_writable().await {
                Ok(permit)
            } else {
                Err(SendPacketError::Disconnected)
            }
        }
    }

    /// Encodes PUBREL and takes the PUBCOMP receiver retained after a successful PUBREC.
    ///
    /// Fails with `SendPacketError::UnexpectedRelease` if this flow has no stored receiver.
    pub(super) fn release_publish(
        &self,
        id: num::NonZeroU16,
    ) -> Result<pool::Receiver<Ack>, SendPacketError> {
        let Some(rx) = self.queues.borrow_mut().rx.remove(&id) else {
            return Err(SendPacketError::UnexpectedRelease);
        };
        match self.io.encode(
            Encoded::Packet(codec::Packet::PublishRelease { packet_id: id }),
            self,
        ) {
            Ok(()) => Ok(rx),
            Err(e) => Err(SendPacketError::Encode(e)),
        }
    }
}

/// Send credit held by the queue head for an acknowledged send.
pub(super) type SendPermit = send_queue::SendPermit<MqttShared>;

impl SendQueueOwner for MqttShared {
    fn send_queue(&self) -> &RefCell<SendQueue> {
        &self.send_queue
    }

    fn grant_send(&self) {
        self.grant(&self.queues.borrow());
    }
}

impl SinkState for Rc<MqttShared> {
    fn fail_sends(&self) {
        self.clear_queues();
    }
}

impl Encoder for MqttShared {
    type Item = Encoded;
    type Error = EncodeError;

    fn encode(&self, item: Self::Item, dst: &mut BytePages) -> Result<(), Self::Error> {
        match item {
            // packets cannot be written in the middle of a publish payload,
            // they are written after the payload is complete
            Encoded::Packet(pkt) if self.codec.is_encoding_payload() => {
                let mut buf = self
                    .deferred
                    .take()
                    .unwrap_or_else(|| BytePages::new(self.io.cfg().write_size()));
                let res = self.codec.encode_packet(&pkt, &mut buf);
                if buf.len() >= self.io.cfg().write_backpressure() {
                    self.deferred_full.set(true);
                }
                self.deferred.set(Some(buf));
                res
            }
            Encoded::PayloadChunk(_) => {
                self.codec.encode(item, dst)?;
                if !self.codec.is_encoding_payload()
                    && let Some(mut buf) = self.deferred.take()
                {
                    buf.move_to(dst);
                    if self.deferred_full.take() {
                        self.io.notify_dispatcher();
                    }
                }
                Ok(())
            }
            _ => self.codec.encode(item, dst),
        }
    }
}

impl FrameState for MqttShared {
    type Response = codec::Packet;
    type Queued = codec::Packet;

    #[inline]
    fn is_partial(&self) -> bool {
        self.codec.is_payload_pending()
    }

    #[inline]
    fn is_last(&self, item: &codec::Decoded) -> bool {
        // no packets follow DISCONNECT [MQTT-3.14.4-2]
        matches!(item, codec::Decoded::Packet(codec::Packet::Disconnect, _))
    }

    #[inline]
    fn is_output_full(&self) -> bool {
        // packets are not deferred after the connection starts closing
        self.deferred_full.get() && self.io.is_active()
    }

    #[inline]
    fn is_last_taken(&self) -> bool {
        self.flags.get().contains(Flags::DISCONNECT_TAKEN)
    }

    #[inline]
    fn publish_qos(&self, item: &codec::Decoded) -> Option<QoS> {
        match item {
            codec::Decoded::Publish(publish, ..) if !self.is_client() => Some(publish.qos),
            _ => None,
        }
    }

    fn fail_payload(&self) {
        self.drop_payload(&PayloadError::Disconnected);
    }

    fn fail_acks(&self) {
        let mut flags = self.flags.get();
        flags.insert(Flags::STOPPED);
        self.flags.set(flags);
        self.clear_queues();
    }

    #[inline]
    fn is_ordered(&self, item: &codec::Decoded) -> bool {
        // mqtt orders acks of publish packets only
        // payload chunks have no response, they do not keep a queue slot
        // while the publish handler is pending
        match item {
            codec::Decoded::Publish(publish, ..) => publish.qos != QoS::AtMostOnce,
            codec::Decoded::Packet(pkt, _) => !matches!(
                pkt,
                codec::Packet::PingRequest
                    | codec::Packet::Subscribe { .. }
                    | codec::Packet::Unsubscribe { .. }
                    | codec::Packet::PublishRelease { .. }
            ),
            codec::Decoded::PayloadChunk(..) => false,
        }
    }
}

impl Decoder for MqttShared {
    type Item = codec::Decoded;
    type Error = DecodeError;

    #[inline]
    fn decode(&self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.codec.decode(src)
    }
}

impl Ack {
    /// Returns the MQTT control-packet type for protocol error reporting.
    pub(super) fn packet_type(&self) -> u8 {
        match self {
            Ack::Publish(_) => packet_type::PUBACK,
            Ack::Receive(_) => packet_type::PUBREC,
            Ack::Complete(_) => packet_type::PUBCOMP,
            Ack::Subscribe { .. } => packet_type::SUBACK,
            Ack::Unsubscribe(_) => packet_type::UNSUBACK,
        }
    }

    /// Returns the identifier used to match this ack to an outbound operation.
    pub(super) fn packet_id(&self) -> num::NonZeroU16 {
        match self {
            Ack::Subscribe { packet_id, .. } => *packet_id,
            Ack::Publish(id) | Ack::Receive(id) | Ack::Complete(id) | Ack::Unsubscribe(id) => *id,
        }
    }

    /// Consumes the acknowledgment and extracts its SUBACK data.
    ///
    /// # Panics
    ///
    /// Panics unless this is `Ack::Subscribe`.
    pub(super) fn subscribe(self) -> Vec<codec::SubscribeReturnCode> {
        if let Ack::Subscribe { status, .. } = self {
            status
        } else {
            panic!()
        }
    }

    /// Checks whether this acknowledgment has the type expected by its in-flight flow.
    pub(super) fn is_match(&self, tp: AckType) -> bool {
        match (self, tp) {
            (Ack::Publish(_), AckType::Publish)
            | (Ack::Receive(_), AckType::Receive)
            | (Ack::Complete(_), AckType::Complete)
            | (Ack::Subscribe { .. }, AckType::Subscribe(_))
            | (Ack::Unsubscribe(_), AckType::Unsubscribe) => true,
            (_, _) => false,
        }
    }
}

impl AckType {
    /// Returns a diagnostic naming the acknowledgment packet expected by this flow.
    pub(super) fn expected_str(self) -> &'static str {
        match self {
            AckType::Publish => "Expected PUBACK packet",
            AckType::Receive => "Expected PUBREC packet",
            AckType::Complete => "Expected PUBCOMP packet",
            AckType::Subscribe(_) => "Expected SUBACK packet",
            AckType::Unsubscribe => "Expected UNSUBACK packet",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ntex_io::{Io, IoConfig, testing::IoTest};
    use ntex_service::cfg::SharedCfg;
    use ntex_util::time::{Millis, timeout};

    /// STATEMENT: Automatic packet identifiers wrap from `u16::MAX` to one without encoding zero.
    ///
    /// HOW:
    /// - Set the identifier cursor just before wraparound and send two nonblocking publications.
    /// - Decode their identifiers at the peer, acknowledge them in order, and verify all send credit returns.
    #[ntex::test]
    async fn test_packet_id_wraps_on_wire() {
        let (client, server) = IoTest::create();
        client.remote_buffer_cap(1024);
        let io = Io::new(server, SharedCfg::new("test"));
        let peer = Io::new(client, SharedCfg::new("peer"));
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            true,
            Rc::default(),
        ));
        shared.set_cap(2);
        shared.inflight_idx.set(u16::MAX - 1);
        let sink = crate::v3::MqttSink::new(shared.clone());
        sink.publish_ack_cb(|_, _| {});
        for _ in 0..2 {
            sink.publish("a")
                .send_at_least_once_no_block(Bytes::new())
                .unwrap();
        }
        let codec = codec::Codec::default();
        for id in [u16::MAX, 1] {
            let received = timeout(Millis(2000), peer.recv(&codec))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let codec::Decoded::Publish(packet, _, _, _) = received else {
                panic!("expected publication")
            };
            assert_eq!(packet.packet_id, num::NonZeroU16::new(id));
            shared
                .pkt_ack(Ack::Publish(num::NonZeroU16::new(id).unwrap()))
                .unwrap();
        }
        assert_eq!(sink.credit(), 2);
    }

    /// STATEMENT: Generated packet identifiers skip the ones in flight, also after wraparound.
    ///
    /// HOW:
    /// - Keep a `QoS 2` publish `1`, a subscription `2`, and a publish with explicit identifier `4`
    ///   in flight, and position the generator immediately before `u16::MAX`.
    /// - Send with every operation that generates an identifier and check that none of them fails.
    /// - Check that the new identifiers are `u16::MAX`, `3`, `5`, `6`, and `7`.
    #[ntex::test]
    async fn test_packet_identifiers_skip_in_flight() {
        use ntex_util::future::lazy;

        /// Check that the operation is sent and waits for its acknowledgement
        macro_rules! assert_sent {
            ($fut:expr) => {{
                let mut fut = Box::pin($fut);
                assert!(lazy(|cx| fut.as_mut().poll(cx).is_pending()).await);
                fut
            }};
        }

        let (client, server) = IoTest::create();
        client.remote_buffer_cap(1024);
        let io = Io::new(server, SharedCfg::default());
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            true,
            Rc::default(),
        ));
        shared.set_cap(16);
        let sink = crate::v3::MqttSink::new(shared.clone());
        sink.publish_ack_cb(|_, _| {});
        let publish = || sink.publish("a");
        let subscribe = || {
            sink.subscribe()
                .topic_filter("a".into(), codec::QoS::AtMostOnce)
                .send()
        };
        let in_flight = || {
            let mut ids: Vec<_> = shared
                .queues
                .borrow()
                .inflight
                .keys()
                .map(|id| id.get())
                .collect();
            ids.sort_unstable();
            ids
        };

        let _qos2 = assert_sent!(publish().send_exactly_once(Bytes::new()));
        let _sub = assert_sent!(subscribe());
        publish()
            .packet_id(4)
            .send_at_least_once_no_block(Bytes::new())
            .unwrap();
        assert_eq!(in_flight(), [1, 2, 4]);

        shared.inflight_idx.set(u16::MAX - 1);
        publish().send_at_least_once_no_block(Bytes::new()).unwrap();
        assert_eq!(in_flight(), [1, 2, 4, u16::MAX]);
        let _qos1 = assert_sent!(publish().send_at_least_once(Bytes::new()));
        assert_eq!(in_flight(), [1, 2, 3, 4, u16::MAX]);
        let _sub = assert_sent!(subscribe());
        let _unsub = assert_sent!(sink.unsubscribe().topic_filter("a".into()).send());
        let (stream, _payload) = publish().stream_at_least_once(1);
        let _stream = assert_sent!(stream);
        assert_eq!(in_flight(), [1, 2, 3, 4, 5, 6, 7, u16::MAX]);
    }

    /// STATEMENT: Sending fails instead of searching forever if every packet identifier is in flight.
    ///
    /// HOW:
    /// - Register all identifiers as in flight and check that a publish fails with `PacketIdInUse`.
    /// - Release one identifier and check that the next publish uses it.
    #[ntex::test]
    async fn test_packet_identifiers_exhausted() {
        let (_client, server) = IoTest::create();
        let io = Io::new(server, SharedCfg::default());
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            true,
            Rc::default(),
        ));
        shared.set_cap(usize::MAX);
        let sink = crate::v3::MqttSink::new(shared.clone());
        sink.publish_ack_cb(|_, _| {});
        let send = || sink.publish("a").send_at_least_once_no_block(Bytes::new());

        for id in 1..=u16::MAX {
            let id = num::NonZeroU16::new(id).unwrap();
            shared
                .queues
                .borrow_mut()
                .inflight
                .insert(id, (None, AckType::Publish));
        }
        assert!(matches!(send(), Err(SendPacketError::PacketIdInUse(_))));

        let free = num::NonZeroU16::new(500).unwrap();
        shared.queues.borrow_mut().inflight.remove(&free);
        assert_eq!(send(), Ok(()));
        assert!(shared.queues.borrow().inflight.contains_key(&free));
    }

    /// STATEMENT: Internal write and credit readiness waits reject an already closed transport.
    ///
    /// HOW:
    /// - Create shared connection state with available credit and force-close its transport.
    /// - Assert the write wait returns false, the credit and payload-stream waits return `Disconnected`.
    #[ntex::test]
    async fn test_closed_transport_readiness() {
        let (_peer, server) = IoTest::create();
        let io = Io::new(server, SharedCfg::new("test"));
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            true,
            Rc::default(),
        ));
        shared.set_cap(4);
        shared.force_close();
        assert!(!shared.wait_write_unblocked().await);
        assert!(matches!(
            shared.wait_send_ready().await,
            Err(SendPacketError::Disconnected)
        ));
        assert_eq!(
            shared.want_payload_stream().await,
            Err(SendPacketError::Disconnected)
        );
    }

    /// STATEMENT: A publish waiting for write capacity rechecks whether another streaming payload has started.
    ///
    /// HOW:
    /// - Block writes, poll publish readiness until pending, and encode a streaming header while it waits.
    /// - Drain writes and assert readiness stays pending until the stream's final byte is encoded.
    /// - Complete the payload and assert the readiness waiter succeeds.
    #[ntex::test]
    async fn test_stream_started_during_write_wait() {
        use ntex_util::future::lazy;
        use std::{future::Future, pin::pin};

        let (peer, transport) = IoTest::create();
        peer.remote_buffer_cap(0);
        let io = Io::new(
            transport,
            SharedCfg::new("test").add(IoConfig::new().set_write_backpressure(64 * 1024)),
        );
        let shared = MqttShared::new(io.get_ref(), codec::Codec::default(), true, Rc::default());
        shared.set_cap(1);
        io.encode_slice(&vec![0; 128 * 1024]).unwrap();
        assert!(io.is_write_backpressure());
        let mut readiness = pin!(shared.wait_publish_ready());
        assert!(lazy(|cx| readiness.as_mut().poll(cx).is_pending()).await);
        shared
            .encode_publish(
                codec::Publish {
                    dup: false,
                    retain: false,
                    qos: QoS::AtMostOnce,
                    topic: "a".into(),
                    packet_id: None,
                    payload_size: 1,
                },
                OutgoingPayload::Stream(7),
            )
            .unwrap();
        peer.remote_buffer_cap(1024 * 1024);
        timeout(Millis(2000), io.write_ready())
            .await
            .unwrap()
            .unwrap();
        assert!(lazy(|cx| readiness.as_mut().poll(cx).is_pending()).await);
        assert!(shared.is_streaming());
        assert_eq!(
            shared.encode_publish_payload(7, Bytes::from_static(b"x")),
            Ok(())
        );
        assert!(timeout(Millis(2000), readiness).await.unwrap());
    }
}
