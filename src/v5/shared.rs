#![allow(clippy::type_complexity)]
use std::{cell::Cell, cell::RefCell, collections::VecDeque, fmt, num, rc::Rc};

use ntex_bytes::{BytePages, Bytes, BytesMut};
use ntex_codec::{Decoder, Encoder};
use ntex_io::{CloseReason, IoRef};
use ntex_util::{HashMap, channel::pool};

use crate::io::{FrameState, STREAM_TAG};
use crate::payload::{OutgoingPayload, PayloadSource};
use crate::send_queue::{self, SendQueue, SendQueueOwner, WaitSendPermit};
use crate::service::SinkState;
use crate::v5::codec::{self, Decoded, Encoded, Packet, Publish};
use crate::{QoS, error, error::SendPacketError, types::packet_type};

bitflags::bitflags! {
    /// Connection role and lifecycle markers, with negotiated options where applicable.
    #[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub(crate) struct Flags: u16 {
        /// Marks that a callback for nonblocking publish acknowledgments was installed.
        const ON_PUBLISH_ACK  = 0b0000_0010; // on-publish-ack callback

        /// Selects `QoS::AtLeastOnce` as the maximum accepted incoming publish quality.
        const QOS_ATLEAST     = 0b0000_0100; // AtLeastOnce
        /// Selects `QoS::ExactlyOnce` as the maximum accepted incoming publish quality.
        const QOS_EXACTLY     = 0b0000_1000; // ExactlyOnce

        /// Records a zero session expiry interval in the received CONNECT packet.
        const ZERO_SES_EXPIRY = 0b0001_0000; // Session expiry is zero in Connect

        /// Records that a DISCONNECT send has been claimed, even if encoding fails.
        const DISCONNECT      = 0b0010_0000; // Disconnect frame is sent
        /// Records that the peer has sent DISCONNECT.
        const DISCONNECT_RECV = 0b0100_0000; // Disconnect frame is received
        /// Packets from the peer are no longer handled, new sends fail.
        const STOPPED         = 0b1000_0000;
        /// Marks the client side of the connection.
        const CLIENT          = 0b1_0000_0000; // Client side of the connection
        /// Set after PINGREQ until the matching PINGRESP is received.
        const PING_PENDING    = 0b10_0000_0000; // PINGREQ is sent, PINGRESP is expected
        /// Records that the application handler of the received DISCONNECT is called.
        const DISCONNECT_TAKEN = 0b100_0000_0000;
    }
}

/// Connection state shared by the MQTT 5.0 sink, codec, and dispatcher.
///
/// Tracks outgoing acknowledgments, streaming payloads, and send capacity for one connection.
pub struct MqttShared {
    /// Connection handle used to encode packets, wait for writes, and close transport.
    io: IoRef,
    /// Outbound publish limit negotiated from local configuration and peer Receive Maximum,
    /// zero until the handshake is accepted.
    cap: Cell<usize>,
    /// Inbound publish limit advertised locally; zero disables the dispatcher limit check.
    receive_max: Cell<u16>,
    /// Largest topic alias accepted on incoming publishes; zero disables aliases.
    topic_alias_max: Cell<u16>,
    /// Largest topic alias the peer accepts; zero if it does not accept aliases.
    peer_topic_alias_max: Cell<u16>,
    /// Topic aliases set by outgoing publishes, one bit per alias, grown on demand.
    aliases: RefCell<Vec<u64>>,
    /// Last generated packet identifier, zero if none was generated.
    inflight_idx: Cell<u16>,
    /// Acknowledgment tracking for this connection.
    queues: RefCell<MqttSharedQueues>,
    /// Publishes waiting for send credit, encoded in queue order.
    send_queue: RefCell<SendQueue>,
    /// Open outgoing stream and its remaining payload bytes; `None` when no stream is open.
    streaming: Cell<Option<(u64, num::NonZeroU32)>>,
    /// Identifier for the next outgoing stream, wrapping.
    next_stream: Cell<u64>,
    /// Encoded non-publish packets buffered until the outgoing payload completes.
    deferred: Cell<Option<BytePages>>,
    /// Deferred packets reached the write backpressure limit, the dispatcher stops reading.
    deferred_full: Cell<bool>,
    /// Callback for nonblocking publishes; disconnects supply a synthetic ack and `true`.
    on_publish_ack: Cell<Option<Box<dyn Fn(codec::PublishAck, bool)>>>,
    /// Source through which the dispatcher delivers an incoming streaming payload.
    pub(super) payload: PayloadSource,
    /// Connection role, negotiated options, and shutdown/keep-alive markers.
    pub(super) flags: Cell<Flags>,
    /// Reusable acknowledgment and notification channels shared with other connections.
    pub(super) pool: Rc<MqttSinkPool>,
    /// Per-connection codec, including partial incoming and outgoing payload state.
    pub(super) codec: codec::Codec,
}

impl fmt::Debug for MqttShared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttShared").finish()
    }
}

/// Outgoing acknowledgment flows and send-credit bookkeeping.
#[derive(Debug)]
pub(super) struct MqttSharedQueues {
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
    /// Count of subscription flows in `inflight`, excluded from publish credit.
    // SUBSCRIBE and UNSUBSCRIBE packets in `inflight`
    subscribes: usize,
    /// PUBCOMP receivers retained after PUBREC until release or completion.
    // PUBCOMP receivers, one per QoS 2 PUBLISH awaiting release
    rx: HashMap<num::NonZeroU16, pool::Receiver<Ack>>,
}

impl MqttSharedQueues {
    /// Counts in-flight `QoS 1` and `QoS 2` publishes, excluding subscription flows.
    ///
    /// Receive Maximum counts PUBLISH packets only [MQTT-4.9.0-2].
    fn publishes(&self) -> usize {
        self.inflight.len() - self.subscribes
    }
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

impl MqttShared {
    /// Creates shared state with no send capacity until the handshake sets its limit.
    pub(super) fn new(io: IoRef, codec: codec::Codec, pool: Rc<MqttSinkPool>) -> Self {
        Self {
            io,
            pool,
            codec,
            cap: Cell::new(0),
            queues: RefCell::new(MqttSharedQueues {
                inflight: HashMap::default(),
                pubacks: VecDeque::new(),
                subscribes: 0,
                rx: HashMap::default(),
            }),
            send_queue: RefCell::default(),
            receive_max: Cell::new(0),
            topic_alias_max: Cell::new(0),
            peer_topic_alias_max: Cell::new(0),
            aliases: RefCell::default(),
            inflight_idx: Cell::new(0),
            flags: Cell::new(Flags::QOS_ATLEAST),
            payload: PayloadSource::default(),
            on_publish_ack: Cell::new(None),
            streaming: Cell::new(None),
            next_stream: Cell::new(0),
            deferred: Cell::new(None),
            deferred_full: Cell::new(false),
        }
    }

    /// Returns the transport tag used in connection diagnostics.
    pub(super) fn tag(&self) -> &'static str {
        self.io.tag()
    }

    /// Returns publish credit not already claimed by in-flight or queued publishes.
    ///
    /// Subscription flows do not consume the peer's Receive Maximum [MQTT-4.9.0-3].
    pub(super) fn credit(&self) -> usize {
        self.cap
            .get()
            .saturating_sub(self.queues.borrow().publishes() + self.send_queue.borrow().len())
    }

    /// Returns the inbound publish limit; zero disables the dispatcher limit check.
    pub(super) fn receive_max(&self) -> u16 {
        self.receive_max.get()
    }

    /// Returns the largest topic alias allowed on incoming publishes.
    pub(super) fn topic_alias_max(&self) -> u16 {
        self.topic_alias_max.get()
    }

    /// Returns the maximum `QoS` supported by the server, for incoming publishes on the
    /// server side and outgoing publishes on the client side.
    pub(super) fn max_qos(&self) -> QoS {
        let flags = self.flags.get();
        if flags.contains(Flags::QOS_ATLEAST) {
            QoS::AtLeastOnce
        } else if flags.contains(Flags::QOS_EXACTLY) {
            QoS::ExactlyOnce
        } else {
            QoS::AtMostOnce
        }
    }

    /// Sets the inbound publish limit, with zero disabling the dispatcher limit check.
    pub(super) fn set_receive_max(&self, val: u16) {
        self.receive_max.set(val);
    }

    /// Sets the largest incoming topic alias; zero disables topic aliases.
    pub(super) fn set_topic_alias_max(&self, val: u16) {
        self.topic_alias_max.set(val);
    }

    /// Sets the largest outgoing topic alias; zero disables topic aliases.
    pub(super) fn set_peer_topic_alias_max(&self, val: u16) {
        self.peer_topic_alias_max.set(val);
    }

    /// Sets mutually exclusive flags for the maximum `QoS` supported by the server.
    pub(super) fn set_max_qos(&self, val: QoS) {
        let mut flags = self.flags.get();
        match val {
            QoS::AtLeastOnce => {
                flags.insert(Flags::QOS_ATLEAST);
                flags.remove(Flags::QOS_EXACTLY);
            }
            QoS::ExactlyOnce => {
                flags.insert(Flags::QOS_EXACTLY);
                flags.remove(Flags::QOS_ATLEAST);
            }
            QoS::AtMostOnce => {
                flags.remove(Flags::QOS_ATLEAST);
                flags.remove(Flags::QOS_EXACTLY);
            }
        }
        self.flags.set(flags);
    }

    /// Returns whether the received CONNECT specified zero session expiry.
    pub(super) fn is_zero_session_expiry(&self) -> bool {
        self.flags.get().contains(Flags::ZERO_SES_EXPIRY)
    }

    /// Returns whether this is the client side of the connection.
    pub(super) fn is_client(&self) -> bool {
        self.flags.get().contains(Flags::CLIENT)
    }

    /// Marks this connection as the client side, without a limit on the publish `QoS`.
    pub(super) fn set_client(&self) {
        let mut flags = self.flags.get();
        flags.insert(Flags::CLIENT);
        self.flags.set(flags);
        self.set_max_qos(QoS::ExactlyOnce);
    }

    /// Records that the received CONNECT specified zero session expiry.
    pub(super) fn set_zero_session_expiry(&self) {
        let mut flags = self.flags.get();
        flags.insert(Flags::ZERO_SES_EXPIRY);
        self.flags.set(flags);
    }

    /// Requests graceful transport closure and fails pending sends.
    ///
    /// If active, attempts the supplied DISCONNECT unless one was already claimed.
    pub(super) fn close(&self, pkt: Option<codec::Disconnect>) {
        if self.is_active() {
            if let Some(pkt) = pkt
                && !self.is_disconnect_sent()
            {
                let _ = self.io.encode(Encoded::Packet(Packet::from(pkt)), self);
            }
            self.io.close();
        }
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

    /// Returns whether the connection is open and packets from the peer are handled.
    pub(super) fn is_active(&self) -> bool {
        self.io.is_active() && !self.flags.get().contains(Flags::STOPPED)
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

    /// Returns whether publish credit is available and write backpressure is off.
    ///
    /// Waiting publishes get send credit first. This does not check connection activity
    /// or whether an outgoing streaming payload prevents starting another publish.
    pub(super) fn is_ready(&self) -> bool {
        self.has_credit() && !self.io.is_write_backpressure()
    }

    /// Returns whether a new publish can claim credit without bypassing queued publishes.
    fn has_credit(&self) -> bool {
        self.send_queue.borrow().is_empty() && self.credit() > 0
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
        let disconnect = flags.contains(Flags::DISCONNECT);
        if !disconnect {
            flags.insert(Flags::DISCONNECT);
            self.flags.set(flags);
        }
        disconnect
    }

    /// Returns whether the DISCONNECT marker is set, without claiming it.
    pub(super) fn is_disconnect_claimed(&self) -> bool {
        self.flags.get().contains(Flags::DISCONNECT)
    }

    /// Records receipt of the peer's DISCONNECT packet.
    pub(super) fn set_disconnect_recv(&self) {
        let mut flags = self.flags.get();
        flags.insert(Flags::DISCONNECT_RECV);
        self.flags.set(flags);
    }

    /// Returns whether the peer has sent DISCONNECT.
    pub(super) fn is_disconnect_recv(&self) -> bool {
        self.flags.get().contains(Flags::DISCONNECT_RECV)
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

    /// Sets the outbound publish limit once the handshake is accepted and starts waiting
    /// publishes.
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
    pub(super) fn set_publish_ack(&self, f: Box<dyn Fn(codec::PublishAck, bool)>) {
        let mut flags = self.flags.get();
        flags.insert(Flags::ON_PUBLISH_ACK);
        self.flags.set(flags);
        self.on_publish_ack.set(Some(f));
    }

    /// Fails pending sends and optionally closes the transport without DISCONNECT.
    pub(super) fn drop_sink(&self, io: bool) {
        self.clear_queues();
        if io {
            self.io.close();
        }
    }

    /// Fails the incoming payload source with a cloned, converted dispatcher error.
    pub(super) fn drop_payload<E>(&self, err: &E)
    where
        E: Clone,
        error::PayloadError: From<E>,
    {
        self.payload.set_error(err.clone().into());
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
        queues.subscribes = 0;
        self.send_queue.borrow_mut().close();

        if let Some(cb) = self.on_publish_ack.take() {
            for (idx, (tx, tp)) in queues.inflight.drain() {
                // a released `QoS 2` publish has no sender either
                if tx.is_none() && matches!(tp, AckType::Publish) {
                    (*cb)(
                        codec::PublishAck {
                            packet_id: idx,
                            ..Default::default()
                        },
                        true,
                    );
                }
            }
        } else {
            queues.inflight.clear();
        }
    }

    /// Grants send credit to the queue head if the peer's Receive Maximum allows it.
    ///
    /// The head keeps the credit until its publish is in flight, so that the number
    /// of in-flight publishes stays within the peer's Receive Maximum [MQTT-4.9.0-2].
    fn grant(&self, queues: &MqttSharedQueues) {
        self.send_queue
            .borrow_mut()
            .grant(queues.publishes(), self.cap.get());
    }

    /// Returns a future reserving send credit for one `QoS 1` or `QoS 2` publish.
    ///
    /// Publishes get the credit in the order of the calls, the publish is queued
    /// immediately, not on the first poll. Fails if the connection is not active.
    pub(super) fn send_permit(self: &Rc<Self>) -> WaitSendPermit<Self> {
        if self.is_active() {
            send_queue::send_permit(self)
        } else {
            send_queue::send_permit_disconnected(self)
        }
    }

    /// Reserves publish credit and waits for write backpressure to be released.
    ///
    /// The publish is queued for send credit immediately. Only the queue head
    /// waits for write backpressure, so publishes are encoded in queue order.
    pub(super) fn wait_send_ready(
        self: &Rc<Self>,
    ) -> impl Future<Output = Result<SendPermit, SendPacketError>> + use<> {
        let permit = self.send_permit();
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
    fn check_streaming(&self) -> Result<(), error::EncodeError> {
        if self.is_streaming() {
            Err(error::EncodeError::ExpectPayload)
        } else {
            Ok(())
        }
    }

    /// Encodes a packet, deferring its bytes until any outgoing publish payload completes.
    pub(super) fn encode_packet(&self, pkt: codec::Packet) -> Result<(), error::EncodeError> {
        self.io.encode(Encoded::Packet(pkt), self)
    }

    /// Encodes a publish and opens its stream if the payload follows in chunks.
    ///
    /// Rejects a publish while another stream is open. A failed publish does not open a stream.
    /// A topic alias above the peer's maximum is removed, or rejected if the topic is empty.
    /// An alias without a topic is rejected if no encoded publish has set it.
    /// A client publish is rejected if the server does not support its `QoS` or retain flag,
    /// or if it contains subscription identifiers.
    pub(super) fn encode_publish(
        &self,
        mut pkt: Publish,
        payload: OutgoingPayload,
    ) -> Result<(), error::EncodeError> {
        self.check_streaming()?;

        // [MQTT-3.3.2-9], [MQTT-3.3.2-11]
        let max = self.peer_topic_alias_max.get();
        if let Some(alias) = pkt.properties.topic_alias {
            if alias.get() > max {
                if pkt.topic.is_empty() {
                    return Err(error::EncodeError::OverMaxTopicAlias);
                }
                log::trace!(
                    "{}: Topic alias {alias} is over peer's maximum {max}, sending without it",
                    self.tag()
                );
                pkt.properties.topic_alias = None;
            } else if pkt.topic.is_empty() && !self.is_alias_set(alias) {
                // the peer would close the connection (MQTT 5.0, 3.3.4)
                return Err(error::EncodeError::UnknownTopicAlias);
            }
        }
        let alias = pkt.properties.topic_alias;

        // [MQTT-3.2.2-11], [MQTT-3.2.2-14], [MQTT-3.3.4-6]
        if self.is_client() {
            if pkt.qos > self.max_qos() {
                return Err(error::EncodeError::QosNotSupported);
            }
            if pkt.retain && !self.codec.retain_available() {
                return Err(error::EncodeError::RetainNotSupported);
            }
            if !pkt.properties.subscription_ids.is_empty() {
                return Err(error::EncodeError::MalformedPacket);
            }
        }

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
        if let Some(alias) = alias {
            self.set_alias(alias);
        }
        Ok(())
    }

    /// Checks whether an encoded publish has set the topic alias.
    fn is_alias_set(&self, alias: num::NonZeroU16) -> bool {
        let id = usize::from(alias.get());
        let aliases = self.aliases.borrow();
        aliases
            .get(id / 64)
            .is_some_and(|bits| bits & (1 << (id % 64)) != 0)
    }

    /// Records the topic alias of an encoded publish.
    fn set_alias(&self, alias: num::NonZeroU16) {
        let id = usize::from(alias.get());
        let mut aliases = self.aliases.borrow_mut();
        if aliases.len() <= id / 64 {
            aliases.resize(id / 64 + 1, 0);
        }
        aliases[id / 64] |= 1 << (id % 64);
    }

    /// Appends a payload chunk to an outgoing stream.
    ///
    /// Rejects the chunk if this stream is not open; an oversized chunk terminates the connection.
    /// Completing the payload flushes deferred packets and wakes waiting publishers.
    pub(super) fn encode_publish_payload(
        &self,
        id: u64,
        payload: Bytes,
    ) -> Result<(), error::EncodeError> {
        let Some((_, remaining)) = self.streaming.get().filter(|(open, _)| *open == id) else {
            return Err(error::EncodeError::UnexpectedPayload);
        };
        let len = payload.len() as u32;
        if len > remaining.get() {
            self.force_close();
            return Err(error::EncodeError::OverPublishSize);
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

    /// Processes an acknowledgment and closes the connection on a protocol violation.
    ///
    /// # Panics
    ///
    /// Panics if a nonblocking PUBACK arrives without an installed publish callback.
    pub(super) fn pkt_ack(&self, ack: Ack) -> Result<(), error::MqttProtocolError> {
        // invalid ack is a protocol error, DISCONNECT uses its reason code,
        // 0x82 (Protocol Error) for unexpected or unknown acks (MQTT 5.0, 4.13.1)
        self.pkt_ack_inner(ack).inspect_err(|e| {
            self.close(Some(codec::Disconnect::from_proto_error(e)));
        })
    }

    /// Matches an ack to its flow, enforces PUBACK order and the number of SUBACK and
    /// UNSUBACK reason codes, and advances or completes the flow.
    ///
    /// Successful PUBREC keeps the flow in flight until PUBCOMP and automatically sends
    /// PUBREL if its caller has gone away; completion returns send credit.
    ///
    /// # Panics
    ///
    /// Panics if a nonblocking PUBACK arrives without an installed publish callback.
    fn pkt_ack_inner(&self, pkt: Ack) -> Result<(), error::MqttProtocolError> {
        let mut queues = self.queues.borrow_mut();
        let idx = pkt.packet_id();

        // acks are matched by packet id, the order is defined only within
        // PUBACK, PUBREC and PUBREL flows (MQTT 5.0, 4.6)
        let Some(&mut (ref mut tx, tp)) = queues.inflight.get_mut(&idx) else {
            log::trace!("MQTT protocol error, unknown packet id: {idx}");
            return Err(error::MqttProtocolError::unknown_packet_id());
        };

        if !pkt.is_match(tp) {
            // ack type must match the in-flight packet, PUBREC acknowledges only
            // a QoS 2 PUBLISH and PUBCOMP only a PUBREL (MQTT 5.0, 4.3.2, 4.3.3)
            log::trace!(
                "MQTT protocol error, unexpected packet {}, {}",
                pkt.packet_type(),
                tp.expected_str()
            );
            return Err(error::MqttProtocolError::unexpected_packet(
                pkt.packet_type(),
                tp.expected_str(),
            ));
        }

        let violation = match (&pkt, tp) {
            (Ack::Subscribe(ack), AckType::Subscribe(filters))
                if ack.status.len() != filters as usize =>
            {
                Some(error::SpecViolation::Suback_3_8_4_6)
            }
            (Ack::Unsubscribe(ack), AckType::Unsubscribe(filters))
                if ack.status.len() != filters as usize =>
            {
                Some(error::SpecViolation::Unsuback_3_11_3_2)
            }
            _ => None,
        };
        if let Some(err) = violation {
            log::trace!("MQTT protocol error, {err}, packet id: {idx}");
            return Err(error::MqttProtocolError::spec(err));
        }

        if let Ack::Receive(ref ack) = pkt
            && u8::from(ack.reason_code) < 0x80
        {
            // get publish ack channel
            log::trace!("Ack packet receive with id: {idx}");

            if tx.take().is_none_or(|tx| tx.send(pkt).is_err()) {
                // the publish future is dropped, nothing can release the publish,
                // PUBREL must be sent for a PUBREC below 0x80 [MQTT-4.3.3-4]
                log::trace!("Release dropped publish with id: {idx}");
                let _ = self.io.encode(
                    Encoded::Packet(Packet::PublishRelease(codec::PublishAck2 {
                        packet_id: idx,
                        ..Default::default()
                    })),
                    self,
                );
                queues.inflight.insert(idx, (None, AckType::Complete));
            } else {
                let (tx, rx) = self.pool.queue.channel();
                queues.rx.insert(idx, rx);
                queues.inflight.insert(idx, (Some(tx), AckType::Complete));
            }
            return Ok(());
        }

        if matches!(pkt, Ack::Publish(_)) {
            if queues.pubacks.front() != Some(&idx) {
                log::trace!("MQTT protocol error, out of order PUBACK: {idx}");
                return Err(error::MqttProtocolError::generic_violation(
                    "Received PUBACK out of order",
                ));
            }
            queues.pubacks.pop_front();
        }

        // PUBREL is sent only for a PUBREC with a reason code below 0x80
        // [MQTT-4.3.3-4], a failed PUBREC ends the QoS 2 flow and the packet id
        // is available for reuse (MQTT 5.0, 4.3.3)
        log::trace!("Ack packet with id: {idx}");
        let tx = queues.inflight.remove(&idx).and_then(|(tx, _)| tx);
        if matches!(tp, AckType::Subscribe(_) | AckType::Unsubscribe(_)) {
            queues.subscribes -= 1;
        }

        if matches!(pkt, Ack::Complete(_)) {
            queues.rx.remove(&idx);
        }
        if let Some(tx) = tx {
            let _ = tx.send(pkt);
        } else if matches!(pkt, Ack::Publish(_)) {
            let cb = self.on_publish_ack.take().unwrap();
            (*cb)(pkt.publish(), false);
            self.on_publish_ack.set(Some(cb));
        }

        // wake up queued request (receive max limit)
        self.grant(&queues);
        Ok(())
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
            match self.io.encode(Encoded::Packet(pkt), self) {
                Ok(()) => {
                    let (tx, rx) = self.pool.queue.channel();
                    queues.inflight.insert(id, (Some(tx), ack));
                    if matches!(ack, AckType::Subscribe(_) | AckType::Unsubscribe(_)) {
                        queues.subscribes += 1;
                    }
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
    /// reported through the installed publish callback for `QoS 1`; if absent,
    /// processing PUBACK will panic later.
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

    /// Waits for transport write capacity without consuming publish credit.
    ///
    /// Receive Maximum limits `QoS 1` and `QoS 2` PUBLISH packets only
    /// [MQTT-4.9.0-2], SUBSCRIBE and UNSUBSCRIBE do not wait for send credit.
    /// The I/O write task wakes waiters directly; a write timeout is reported
    /// as disconnect. Backpressure can be released while I/O is closing,
    /// a packet registered after `clear_queues` would never be acked.
    pub(super) async fn wait_wr_readiness(&self) -> Result<(), SendPacketError> {
        if self.io.write_ready().await.is_ok() && self.is_active() {
            Ok(())
        } else {
            Err(SendPacketError::Disconnected)
        }
    }

    /// Encodes PUBREL and takes the PUBCOMP receiver retained after a successful PUBREC.
    ///
    /// Fails with `SendPacketError::UnexpectedRelease` if this flow has no stored receiver.
    /// If the reason string or user properties are invalid, returns the encoding error and
    /// sends PUBREL without them.
    pub(super) fn release_publish(
        &self,
        pkt: codec::PublishAck2,
    ) -> Result<pool::Receiver<Ack>, SendPacketError> {
        let packet_id = pkt.packet_id;
        let Some(rx) = self.queues.borrow_mut().rx.remove(&packet_id) else {
            return Err(SendPacketError::UnexpectedRelease);
        };

        match self.encode_packet(Packet::PublishRelease(pkt)) {
            Ok(()) => Ok(rx),
            Err(e) => {
                // PUBREL must be sent for a PUBREC below 0x80 [MQTT-4.3.3-4], the packet id
                // and send credit are in use until PUBCOMP
                log::trace!("Release publish without properties, id: {packet_id}, error: {e:?}");
                let _ = self.encode_packet(Packet::PublishRelease(codec::PublishAck2 {
                    packet_id,
                    ..Default::default()
                }));
                Err(SendPacketError::Encode(e))
            }
        }
    }
}

/// Send credit held by the queue head for a `QoS 1` or `QoS 2` publish.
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
    type Error = error::EncodeError;

    fn encode(&self, item: Self::Item, dst: &mut BytePages) -> Result<(), Self::Error> {
        match item {
            // packets cannot be written in the middle of a publish payload,
            // they are written after the payload is complete
            Encoded::Packet(pkt) if self.codec.is_encoding_payload() => {
                let mut buf = self
                    .deferred
                    .take()
                    .unwrap_or_else(|| BytePages::new(self.io.cfg().write_size()));
                let res = self.codec.encode_packet(pkt, &mut buf);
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

/// Packet response retained until its ordered dispatcher call can be written.
///
/// Common publish acknowledgments are stored inline; DISCONNECT keeps its existing
/// box, and other packet types are boxed to keep queue entries compact.
#[derive(Debug)]
pub enum QueuedPacket {
    /// PUBACK response for an incoming `QoS 1` publish.
    PublishAck(codec::PublishAck),
    /// PUBREC response for an incoming `QoS 2` publish.
    PublishReceived(codec::PublishAck),
    /// DISCONNECT response retaining the original packet allocation.
    Disconnect(Box<codec::Disconnect>),
    /// Any other response packet, boxed to keep the queue entry small.
    Other(Box<Packet>),
}

impl From<Packet> for QueuedPacket {
    fn from(pkt: Packet) -> Self {
        match pkt {
            Packet::PublishAck(ack) => QueuedPacket::PublishAck(ack),
            Packet::PublishReceived(ack) => QueuedPacket::PublishReceived(ack),
            Packet::Disconnect(pkt) => QueuedPacket::Disconnect(pkt),
            pkt => QueuedPacket::Other(Box::new(pkt)),
        }
    }
}

impl From<QueuedPacket> for Encoded {
    fn from(pkt: QueuedPacket) -> Self {
        Encoded::Packet(match pkt {
            QueuedPacket::PublishAck(ack) => Packet::PublishAck(ack),
            QueuedPacket::PublishReceived(ack) => Packet::PublishReceived(ack),
            QueuedPacket::Disconnect(pkt) => Packet::Disconnect(pkt),
            QueuedPacket::Other(pkt) => *pkt,
        })
    }
}

impl FrameState for MqttShared {
    type Response = Packet;
    type Queued = QueuedPacket;

    #[inline]
    fn is_partial(&self) -> bool {
        self.codec.is_payload_pending()
    }

    #[inline]
    fn is_last(&self, item: &Decoded) -> bool {
        // no packets follow DISCONNECT [MQTT-3.14.4-1, MQTT-3.14.4-2]
        matches!(item, Decoded::Packet(Packet::Disconnect(_), _))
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
    fn publish_qos(&self, item: &Decoded) -> Option<QoS> {
        match item {
            Decoded::Publish(publish, ..) if !self.is_client() => Some(publish.qos),
            _ => None,
        }
    }

    fn fail_payload(&self) {
        self.drop_payload(&error::PayloadError::Disconnected);
    }

    fn fail_acks(&self) {
        let mut flags = self.flags.get();
        flags.insert(Flags::STOPPED);
        self.flags.set(flags);
        self.clear_queues();
    }

    #[inline]
    fn is_ordered(&self, item: &Decoded) -> bool {
        // mqtt orders acks of publish packets only [MQTT-4.6.0-2..4], other
        // packets flow during re-authentication [MQTT 5.0, 4.12.1]
        // payload chunks have no response, they do not keep a queue slot
        // while the publish handler is pending
        match item {
            Decoded::Publish(publish, ..) => publish.qos != QoS::AtMostOnce,
            Decoded::Packet(pkt, _) => !matches!(
                pkt,
                Packet::PingRequest
                    | Packet::Subscribe(_)
                    | Packet::Unsubscribe(_)
                    | Packet::PublishRelease(_)
                    | Packet::Auth(_)
            ),
            Decoded::PayloadChunk(..) => false,
        }
    }
}

impl Decoder for MqttShared {
    type Item = Decoded;
    type Error = error::DecodeError;

    #[inline]
    fn decode(&self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.codec.decode(src)
    }
}

/// Acknowledgment type expected for an outstanding packet identifier.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum AckType {
    /// PUBACK completing a `QoS 1` publish.
    Publish,
    /// PUBREC acknowledging receipt of a `QoS 2` publish.
    Receive,
    /// PUBCOMP completing the `QoS 2` release handshake.
    Complete,
    /// SUBACK carrying a result for each of this number of topic filters.
    Subscribe(u32),
    /// UNSUBACK carrying a result for each of this number of topic filters.
    Unsubscribe(u32),
}

/// Received acknowledgment routed to the corresponding outbound operation.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Ack {
    /// PUBACK completing a `QoS 1` publish.
    Publish(codec::PublishAck),
    /// PUBREC acknowledging receipt of a `QoS 2` publish.
    Receive(codec::PublishAck),
    /// PUBCOMP completing the `QoS 2` release handshake.
    Complete(codec::PublishAck2),
    /// SUBACK carrying subscription results.
    Subscribe(codec::SubscribeAck),
    /// UNSUBACK completing an unsubscribe operation.
    Unsubscribe(codec::UnsubscribeAck),
}

impl Ack {
    /// Returns the MQTT control-packet type for protocol error reporting.
    pub(super) fn packet_type(&self) -> u8 {
        match self {
            Ack::Publish(_) => packet_type::PUBACK,
            Ack::Receive(_) => packet_type::PUBREC,
            Ack::Complete(_) => packet_type::PUBCOMP,
            Ack::Subscribe(_) => packet_type::SUBACK,
            Ack::Unsubscribe(_) => packet_type::UNSUBACK,
        }
    }

    /// Returns the identifier used to match this ack to an outbound operation.
    pub(super) fn packet_id(&self) -> num::NonZeroU16 {
        match self {
            Ack::Publish(pkt) | Ack::Receive(pkt) => pkt.packet_id,
            Ack::Complete(pkt) => pkt.packet_id,
            Ack::Subscribe(pkt) => pkt.packet_id,
            Ack::Unsubscribe(pkt) => pkt.packet_id,
        }
    }

    /// Consumes the acknowledgment and extracts its PUBACK data.
    ///
    /// # Panics
    ///
    /// Panics unless this is `Ack::Publish`.
    pub(super) fn publish(self) -> codec::PublishAck {
        if let Ack::Publish(pkt) = self {
            pkt
        } else {
            panic!()
        }
    }

    /// Consumes the acknowledgment and extracts its PUBREC data.
    ///
    /// # Panics
    ///
    /// Panics unless this is `Ack::Receive`.
    pub(super) fn receive(self) -> codec::PublishAck {
        if let Ack::Receive(pkt) = self {
            pkt
        } else {
            panic!()
        }
    }

    /// Consumes the acknowledgment and extracts its SUBACK data.
    ///
    /// # Panics
    ///
    /// Panics unless this is `Ack::Subscribe`.
    pub(super) fn subscribe(self) -> codec::SubscribeAck {
        if let Ack::Subscribe(pkt) = self {
            pkt
        } else {
            panic!()
        }
    }

    /// Consumes the acknowledgment and extracts its UNSUBACK data.
    ///
    /// # Panics
    ///
    /// Panics unless this is `Ack::Unsubscribe`.
    pub(super) fn unsubscribe(self) -> codec::UnsubscribeAck {
        if let Ack::Unsubscribe(pkt) = self {
            pkt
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
            | (Ack::Subscribe(_), AckType::Subscribe(_))
            | (Ack::Unsubscribe(_), AckType::Unsubscribe(_)) => true,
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
            AckType::Unsubscribe(_) => "Expected UNSUBACK packet",
        }
    }
}

/// Unit tests for compact ordered-response storage and packet conversions.
#[cfg(test)]
mod tests {
    use super::*;

    /// STATEMENT: Generated packet identifiers wrap without issuing zero or losing outstanding acknowledgements.
    ///
    /// HOW:
    /// - Position the generator immediately before `u16::MAX` and start two acknowledged publishes.
    /// - Acknowledge identifiers `u16::MAX` and `1`, and verify each send receives its own acknowledgement.
    /// - Check both send credits are restored and the connection remains active.
    #[ntex::test]
    async fn test_packet_identifiers_wrap() {
        use std::pin::pin;

        use ntex_io::{Io, testing::IoTest};
        use ntex_service::cfg::SharedCfg;
        use ntex_util::future::lazy;

        let (_client, server) = IoTest::create();
        let io = Io::new(server, SharedCfg::default());
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::new(),
            Rc::default(),
        ));
        shared.set_cap(2);
        shared.inflight_idx.set(u16::MAX - 1);
        let sink = crate::v5::MqttSink::new(shared.clone());
        let mut first = pin!(sink.publish("before").send_at_least_once(Bytes::new()));
        let mut second = pin!(sink.publish("after").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| first.as_mut().poll(cx).is_pending()).await);
        assert!(lazy(|cx| second.as_mut().poll(cx).is_pending()).await);
        assert_eq!(shared.credit(), 0);
        for id in [u16::MAX, 1] {
            shared
                .pkt_ack(Ack::Publish(codec::PublishAck {
                    packet_id: num::NonZeroU16::new(id).unwrap(),
                    ..Default::default()
                }))
                .unwrap();
        }
        assert_eq!(first.await.unwrap().packet_id.get(), u16::MAX);
        assert_eq!(second.await.unwrap().packet_id.get(), 1);
        assert_eq!(shared.credit(), 2);
        assert!(shared.is_active());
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
        use ntex_io::{Io, testing::IoTest};
        use ntex_service::cfg::SharedCfg;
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
            codec::Codec::new(),
            Rc::default(),
        ));
        shared.set_client();
        shared.set_cap(16);
        let sink = crate::v5::MqttSink::new(shared.clone());
        sink.publish_ack_cb(|_, _| {});
        let publish = || sink.publish("a");
        let subscribe = || {
            sink.subscribe(None)
                .topic_filter("a".into(), codec::SubscriptionOptions::default())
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
        use ntex_io::{Io, testing::IoTest};
        use ntex_service::cfg::SharedCfg;

        let (_client, server) = IoTest::create();
        let io = Io::new(server, SharedCfg::default());
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::new(),
            Rc::default(),
        ));
        shared.set_cap(usize::MAX);
        let sink = crate::v5::MqttSink::new(shared.clone());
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

    /// STATEMENT: Ordered responses preserve their packet values and specialized queue variants.
    ///
    /// HOW:
    /// - Round-trip PUBACK, PUBREC, DISCONNECT, and PINGRESP through `QueuedPacket`
    ///   into `Encoded` and compare each result with the original packet.
    /// - Confirm PUBREC and DISCONNECT use their dedicated `QueuedPacket` variants.
    #[test]
    fn queued_packet_roundtrip() {
        let ack = codec::PublishAck {
            packet_id: num::NonZeroU16::new(1).unwrap(),
            ..Default::default()
        };
        for pkt in [
            Packet::PublishAck(ack.clone()),
            Packet::PublishReceived(ack),
            Packet::from(codec::Disconnect::default()),
            Packet::PingResponse,
        ] {
            assert_eq!(
                Encoded::from(QueuedPacket::from(pkt.clone())),
                Encoded::Packet(pkt)
            );
        }
        assert!(matches!(
            QueuedPacket::from(Packet::PublishReceived(codec::PublishAck::default())),
            QueuedPacket::PublishReceived(_)
        ));
        // the boxed disconnect packet is kept, it is not boxed again
        assert!(matches!(
            QueuedPacket::from(Packet::from(codec::Disconnect::default())),
            QueuedPacket::Disconnect(_)
        ));
    }
}
