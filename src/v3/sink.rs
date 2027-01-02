use std::{cell::Cell, fmt, future::Future, future::ready, num::NonZeroU16, rc::Rc};

use ntex_bytes::{ByteString, Bytes};
use ntex_io::CloseReason;
use ntex_util::{channel::pool, future::Either};

use crate::v3::shared::{Ack, AckType, MqttShared, SendPermit};
use crate::v3::{codec, error::SendPacketError};
use crate::{error::EncodeError, payload::OutgoingPayload, types::QoS};

/// Cloneable handle for sending MQTT packets on a client or server connection.
///
/// Clones share send credit, acknowledgement tracking, and connection shutdown.
pub struct MqttSink(Rc<MqttShared>);

impl Clone for MqttSink {
    fn clone(&self) -> Self {
        MqttSink(self.0.clone())
    }
}

impl MqttSink {
    /// Creates a sink sharing the connection state and its outgoing packet queues.
    pub(crate) fn new(state: Rc<MqttShared>) -> Self {
        MqttSink(state)
    }

    /// Clones the connection state for internal packet dispatch and flow control.
    pub(super) fn shared(&self) -> Rc<MqttShared> {
        self.0.clone()
    }

    /// Returns whether the connection is active.
    ///
    /// Returns `false` as soon as the connection starts closing locally or its
    /// transport fails. Buffered data may still be flushing. If the peer closes its
    /// side, the sink stays open until the dispatcher has handled the received data.
    #[inline]
    pub fn is_open(&self) -> bool {
        self.0.is_active()
    }

    /// Returns whether an acknowledged publish can be sent without waiting.
    ///
    /// Requires an active connection, available send credit, no waiting sends, and
    /// no write backpressure.
    /// The dispatcher clears the backpressure flag, so it may remain set briefly
    /// after the buffer drains. This check does not account for an active streaming
    /// payload; a new `QoS 1` or `QoS 2` publish can still fail with
    /// [`EncodeError::ExpectPayload`].
    #[inline]
    pub fn is_ready(&self) -> bool {
        self.0.is_active() && self.0.is_ready()
    }

    /// Returns the number of available acknowledged-publish send slots.
    ///
    /// The configured in-flight limit counts `QoS 1` and `QoS 2` publishes,
    /// subscriptions, and unsubscriptions until their final acknowledgements.
    /// Waiting sends are subtracted as well. `QoS 0` does not consume credit.
    #[inline]
    pub fn credit(&self) -> usize {
        self.0.credit()
    }

    /// Waits for send credit and writable connection state.
    ///
    /// Returns `false` when closure is observed, otherwise `true` when the
    /// readiness check succeeds. A waiting call queues immediately with publishes
    /// and temporarily reserves credit. Completion releases that reservation to
    /// the next waiter; the caller does not retain permission to send.
    /// An immediately ready result reflects state when this method is called,
    /// not when its future is later polled. This notification does not ensure
    /// that an active streaming payload has finished.
    pub fn ready(&self) -> impl Future<Output = bool> {
        if !self.0.is_active() {
            Either::Left(ready(false))
        } else if self.0.is_ready() {
            Either::Left(ready(true))
        } else {
            let permit = self.0.wait_send_ready();
            Either::Right(async move { permit.await.is_ok() })
        }
    }

    /// Initiates graceful MQTT connection shutdown.
    ///
    /// A client sink first attempts to queue `DISCONNECT`; a server sink does not.
    /// Buffered data may still flush, but pending acknowledgement waits are cancelled
    /// with [`SendPacketError::Disconnected`].
    #[inline]
    pub fn close(&self) {
        self.0.close();
    }

    /// Sets the close reason counted in the io metrics, the first one is kept.
    pub(super) fn set_close_reason(&self, reason: CloseReason) {
        self.0.set_close_reason(reason);
    }

    /// Aborts the MQTT connection immediately.
    ///
    /// Pending acknowledgement waits are cancelled and buffered data is discarded.
    /// Use [`close`](Self::close) to initiate graceful shutdown instead.
    #[inline]
    pub fn force_close(&self) {
        self.0.force_close();
    }

    /// Queues `PINGREQ` and marks a response pending only if encoding succeeds.
    #[inline]
    pub(super) fn ping(&self) -> bool {
        if self.0.encode_packet(codec::Packet::PingRequest).is_ok() {
            self.0.set_ping_pending(true);
            true
        } else {
            false
        }
    }

    /// Returns whether an encoded `PINGREQ` is still awaiting `PINGRESP`.
    pub(super) fn is_ping_pending(&self) -> bool {
        self.0.is_ping_pending()
    }

    /// Waits for any active streaming payload and write backpressure to drain.
    ///
    /// Returns `false` if the connection closes; this does not wait for peer
    /// acknowledgements.
    pub(super) async fn wait_write_unblocked(&self) -> bool {
        self.0.wait_write_unblocked().await
    }

    /// Creates a publish builder for a topic with `QoS 0`, no payload, and cleared flags.
    #[inline]
    pub fn publish<U>(&self, topic: U) -> PublishBuilder
    where
        ByteString: From<U>,
    {
        self.publish_pkt(codec::Publish {
            dup: false,
            retain: false,
            topic: topic.into(),
            qos: codec::QoS::AtMostOnce,
            packet_id: None,
            payload_size: 0,
        })
    }

    /// Creates a builder from the supplied publish packet.
    ///
    /// The selected send method replaces its `QoS` and payload size. A supplied
    /// packet identifier is preserved for `QoS 1` and `QoS 2` sends.
    #[inline]
    pub fn publish_pkt(&self, packet: codec::Publish) -> PublishBuilder {
        PublishBuilder {
            packet,
            shared: self.0.clone(),
        }
    }

    /// Sets the callback for nonblocking `QoS 1` publish acknowledgements.
    ///
    /// Used by [`PublishBuilder::send_at_least_once_no_block`], not by awaited sends.
    /// The first argument is the packet identifier; the second is `true` when
    /// disconnection cancels the publish rather than an acknowledgement completing it.
    ///
    /// The callback runs synchronously while the sink queues are mutably borrowed.
    /// Do not call back into the sink: queue access panics and replacing the callback
    /// may be lost. Hand off work through a channel or spawned task instead.
    /// Acknowledgements are reported in arrival order; disconnection reports
    /// in-flight nonblocking publishes in unspecified order.
    pub fn publish_ack_cb<F>(&self, f: F)
    where
        F: Fn(NonZeroU16, bool) + 'static,
    {
        self.0.set_publish_ack(Box::new(f));
    }

    /// Creates a subscribe packet builder.
    ///
    /// Only a client sink sends the packet; on a server sink
    /// [`SubscribeBuilder::send`] returns [`SendPacketError::NotAllowed`].
    #[inline]
    pub fn subscribe(&self) -> SubscribeBuilder {
        SubscribeBuilder {
            id: None,
            topic_filters: Vec::new(),
            shared: self.0.clone(),
        }
    }

    /// Creates an unsubscribe packet builder.
    ///
    /// Only a client sink sends the packet; on a server sink
    /// [`UnsubscribeBuilder::send`] returns [`SendPacketError::NotAllowed`].
    #[inline]
    pub fn unsubscribe(&self) -> UnsubscribeBuilder {
        UnsubscribeBuilder {
            id: None,
            topic_filters: Vec::new(),
            shared: self.0.clone(),
        }
    }
}

impl fmt::Debug for MqttSink {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("MqttSink").finish()
    }
}

/// Builder for one publish packet, with payload and `QoS` chosen by its send method.
///
/// Sending fails with [`EncodeError::MalformedPacket`] if the topic is not a valid
/// topic name, or if a packet identifier or `dup` is set for a `QoS 0` send.
pub struct PublishBuilder {
    /// Publish header retained until the selected send method encodes it.
    packet: codec::Publish,
    /// Connection state retained for encoding, send credit, and acknowledgement tracking.
    shared: Rc<MqttShared>,
}

impl fmt::Debug for PublishBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublishBuilder")
            .field("packet", &self.packet)
            .finish()
    }
}

impl PublishBuilder {
    /// Sets the packet identifier for an acknowledged publish.
    ///
    /// If unset, an identifier that is not in flight is generated when sending.
    /// Sending fails with [`SendPacketError::PacketIdInUse`] if `id` is in flight,
    /// including as an identifier generated for another packet.
    ///
    /// # Panics
    ///
    /// Panics if `id` is zero.
    #[inline]
    #[must_use]
    pub fn packet_id(mut self, id: u16) -> Self {
        let id = NonZeroU16::new(id).expect("id 0 is not allowed");
        self.packet.packet_id = Some(id);
        self
    }

    /// Sets whether this publish is a retransmission of an earlier packet.
    #[inline]
    #[must_use]
    pub fn dup(mut self, val: bool) -> Self {
        self.packet.dup = val;
        self
    }

    /// Sets the retain flag so the peer can retain this publish.
    #[inline]
    #[must_use]
    pub fn retain(mut self) -> Self {
        self.packet.retain = true;
        self
    }

    /// Returns the publish body size in bytes, excluding the fixed header.
    ///
    /// Uses the packet's current `QoS` and stored payload size, then adds
    /// `payload_size`. Builders from [`MqttSink::publish`] start with `QoS 0`
    /// and a zero stored payload size; add two bytes for an acknowledged send.
    /// Builders from [`MqttSink::publish_pkt`] retain the supplied packet values.
    ///
    /// # Panics
    ///
    /// Panics in builds with overflow checks if adding `payload_size` overflows `usize`.
    #[inline]
    pub fn size(&self, payload_size: usize) -> u32 {
        (codec::encode::get_encoded_publish_size(&self.packet) + payload_size) as u32
    }

    /// Queues a complete publish with `QoS 0`, without waiting for acknowledgement.
    ///
    /// Waits for an outgoing streaming payload to finish and for the write buffer
    /// to drain to the backpressure release threshold. Does not consume send credit.
    /// Returns [`SendPacketError::Disconnected`] if the connection closes or the
    /// write-readiness wait times out. Success means the packet is encoded, not
    /// that the peer has received it.
    pub async fn send_at_most_once(mut self, payload: Bytes) -> Result<(), SendPacketError> {
        if self.shared.wait_publish_ready().await {
            log::trace!("Publish (QoS-0) to {:?}", self.packet.topic);
            self.packet.qos = codec::QoS::AtMostOnce;
            self.packet.payload_size = payload.len() as u32;
            self.shared
                .encode_publish(self.packet, OutgoingPayload::Full(payload))
                .map_err(SendPacketError::Encode)
        } else {
            log::error!("Mqtt sink is disconnected");
            Err(SendPacketError::Disconnected)
        }
    }

    /// Starts a streaming publish with `QoS 0`.
    ///
    /// `size` is the total payload size in bytes. Send exactly that many bytes
    /// through the returned `StreamingPayload`; no chunks are needed for zero.
    /// Dropping the sender with an incomplete payload terminates the connection.
    ///
    /// Other packets are not written until the payload is complete, and reading can
    /// pause meanwhile. Do not wait for packets from the same peer to produce the
    /// payload; see [read pause](crate::MqttServiceConfig#read-pause).
    ///
    /// Waits for any outgoing streaming payload to finish and for the write buffer
    /// to drain to the backpressure release threshold, without consuming send credit.
    /// Returns [`SendPacketError::Disconnected`] if the connection closes or the
    /// write-readiness wait times out.
    pub async fn stream_at_most_once(
        mut self,
        size: u32,
    ) -> Result<StreamingPayload, SendPacketError> {
        if self.shared.wait_publish_ready().await {
            log::trace!("Publish (QoS-0) to {:?}", self.packet.topic);

            let stream = StreamingPayload {
                id: self.shared.next_stream_id(),
                rx: Cell::new(None),
                shared: self.shared.clone(),
            };

            self.packet.qos = QoS::AtMostOnce;
            self.packet.payload_size = size;
            self.shared
                .encode_publish(self.packet, OutgoingPayload::Stream(stream.id))
                .map_err(SendPacketError::Encode)
                .map(|()| stream)
        } else {
            log::error!("Mqtt sink is disconnected");
            Err(SendPacketError::Disconnected)
        }
    }

    /// Sends a complete `QoS 1` publish and waits for `PublishAck`.
    ///
    /// Reserves send credit in waiter order and holds it while waiting for write
    /// capacity.
    /// An already active streaming payload can cause [`EncodeError::ExpectPayload`].
    ///
    /// The acknowledgement is read by the connection dispatcher. Awaiting it in a
    /// handler of the same connection can stall while reading is paused; see
    /// [read pause](crate::MqttServiceConfig#read-pause).
    pub async fn send_at_least_once(mut self, payload: Bytes) -> Result<(), SendPacketError> {
        if self.shared.is_active() {
            self.packet.qos = codec::QoS::AtLeastOnce;
            self.packet.payload_size = payload.len() as u32;

            // handle client receive maximum
            let permit = self.shared.wait_send_ready().await?;
            self.send_at_least_once_inner(payload, permit).await
        } else {
            Err(SendPacketError::Disconnected)
        }
    }

    /// Queues a complete `QoS 1` publish without waiting for acknowledgement.
    ///
    /// Install [`MqttSink::publish_ack_cb`] first to receive acknowledgement and
    /// disconnection notifications. Success means the packet was encoded. An active
    /// streaming payload returns [`EncodeError::ExpectPayload`]; a closed connection
    /// returns [`SendPacketError::Disconnected`].
    ///
    /// # Panics
    ///
    /// Panics if the active sink is not ready. Panics after successful encoding if
    /// the publish acknowledgement callback has not been installed.
    pub fn send_at_least_once_no_block(mut self, payload: Bytes) -> Result<(), SendPacketError> {
        if self.shared.is_active() {
            // check readiness
            assert!(self.shared.is_ready(), "Mqtt sink is not ready");

            self.packet.qos = codec::QoS::AtLeastOnce;
            self.packet.payload_size = payload.len() as u32;
            let idx = self.shared.set_publish_id(&mut self.packet);

            log::trace!("Publish (QoS1) to {:#?}", self.packet);

            self.shared
                .wait_publish_response_no_block(idx, AckType::Publish, self.packet, payload)
        } else {
            Err(SendPacketError::Disconnected)
        }
    }

    /// Assigns an identifier, encodes a `QoS 1` publish, and awaits its acknowledgement.
    async fn send_at_least_once_inner(
        mut self,
        payload: Bytes,
        permit: SendPermit,
    ) -> Result<(), SendPacketError> {
        let idx = self.shared.set_publish_id(&mut self.packet);
        log::trace!("Publish (QoS1) to {:#?}", self.packet);

        // the in-flight publish holds the send credit
        let rx = self.shared.wait_publish_response(
            idx,
            AckType::Publish,
            self.packet,
            OutgoingPayload::Full(payload),
        );
        drop(permit);
        rx?.await
            .map(|_| ())
            .map_err(|_| SendPacketError::Disconnected)
    }

    /// Sends a complete `QoS 2` publish and waits for `PublishReceived`.
    ///
    /// Reserves send credit in waiter order and holds it while waiting for write
    /// capacity.
    /// An already active streaming payload can cause [`EncodeError::ExpectPayload`].
    /// The returned handle controls release; send credit stays in use until
    /// `PublishComplete`.
    /// If the send future is dropped after encoding, the publish is automatically
    /// released once `PublishReceived` arrives.
    ///
    /// The acknowledgement is read by the connection dispatcher. Awaiting it in a
    /// handler of the same connection can stall while reading is paused; see
    /// [read pause](crate::MqttServiceConfig#read-pause).
    pub async fn send_exactly_once(
        mut self,
        payload: Bytes,
    ) -> Result<PublishReceived, SendPacketError> {
        if self.shared.is_active() {
            self.packet.qos = codec::QoS::ExactlyOnce;
            self.packet.payload_size = payload.len() as u32;

            // handle client receive maximum
            let permit = self.shared.wait_send_ready().await?;
            self.send_exactly_once_inner(payload, permit).await
        } else {
            Err(SendPacketError::Disconnected)
        }
    }

    /// Registers a `QoS 2` publish and guards its release while awaiting `PublishReceived`.
    async fn send_exactly_once_inner(
        mut self,
        payload: Bytes,
        permit: SendPermit,
    ) -> Result<PublishReceived, SendPacketError> {
        let idx = self.shared.set_publish_id(&mut self.packet);
        log::trace!("Publish (QoS2) to {:#?}", self.packet);

        // the in-flight publish holds the send credit
        let rx = self.shared.wait_publish_response(
            idx,
            AckType::Receive,
            self.packet,
            OutgoingPayload::Full(payload),
        );
        drop(permit);
        let rx = rx?;
        let guard = ReleaseGuard(idx, &self.shared);
        let result = rx.await;
        std::mem::forget(guard);

        result
            .map(move |_| PublishReceived {
                packet_id: Some(idx),
                shared: self.shared,
            })
            .map_err(|_| SendPacketError::Disconnected)
    }

    /// Creates a streaming `QoS 1` send future and its payload sender.
    ///
    /// `size` is the total payload size in bytes. Poll the returned future
    /// concurrently with `StreamingPayload::send`: it waits for readiness, encodes
    /// the header, then waits for `PublishAck`. Send exactly `size` payload bytes
    /// in sequential chunks; no chunks are needed for zero.
    /// This call immediately enters the send-credit queue, even before the future
    /// is polled. Later acknowledged sends wait until the header is encoded or the
    /// future is dropped.
    /// Dropping the sender before the header is encoded cancels the send. After
    /// that, dropping it with remaining bytes terminates the connection, even if no
    /// chunk was sent. An already active stream can cause [`EncodeError::ExpectPayload`].
    ///
    /// The acknowledgement is read by the connection dispatcher. Awaiting it in a
    /// handler of the same connection can stall while reading is paused; see
    /// [read pause](crate::MqttServiceConfig#read-pause).
    pub fn stream_at_least_once(
        mut self,
        size: u32,
    ) -> (
        impl Future<Output = Result<(), SendPacketError>>,
        StreamingPayload,
    ) {
        let (tx, rx) = self.shared.pool.waiters.channel();
        let id = self.shared.next_stream_id();
        let stream = StreamingPayload {
            id,
            rx: Cell::new(Some(rx)),
            shared: self.shared.clone(),
        };

        if self.shared.is_active() {
            self.packet.qos = QoS::AtLeastOnce;
            self.packet.payload_size = size;

            // handle client receive maximum
            let permit = self.shared.wait_send_ready();
            let fut = Either::Left(async move {
                let permit = permit.await?;
                self.stream_at_least_once_inner(id, tx, permit).await
            });
            (fut, stream)
        } else {
            (
                Either::Right(async { Err(SendPacketError::Disconnected) }),
                stream,
            )
        }
    }

    /// Encodes a streaming `QoS 1` header, signals payload readiness, and awaits acknowledgement.
    async fn stream_at_least_once_inner(
        mut self,
        id: u64,
        tx: pool::Sender<()>,
        permit: SendPermit,
    ) -> Result<(), SendPacketError> {
        // packet id
        let idx = self.shared.set_publish_id(&mut self.packet);

        // send publish to client
        log::trace!("Publish (QoS1) to {:#?}", self.packet);

        if tx.is_canceled() {
            Err(SendPacketError::StreamingCancelled)
        } else {
            let rx = self.shared.wait_publish_response(
                idx,
                AckType::Publish,
                self.packet,
                OutgoingPayload::Stream(id),
            );
            drop(permit);
            // a rejected header drops `tx`, which cancels the payload sender
            let rx = rx?;
            let _ = tx.send(());

            rx.await
                .map(|_| ())
                .map_err(|_| SendPacketError::Disconnected)
        }
    }
}

/// Handle for a `QoS 2` publish acknowledged with `PublishReceived`.
///
/// Call [`release`](Self::release) to send `PublishRelease` packet and wait for
/// `PublishComplete`. If the value is dropped, `PublishRelease` is sent without
/// waiting for `PublishComplete`.
pub struct PublishReceived {
    /// Identifier awaiting release; taken by `release` so `Drop` does not send it twice.
    packet_id: Option<NonZeroU16>,
    /// Connection state retained until release or automatic release on drop.
    shared: Rc<MqttShared>,
}

impl fmt::Debug for PublishReceived {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublishReceived")
            .field("packet_id", &self.packet_id)
            .finish()
    }
}

impl PublishReceived {
    /// Queues `PublishRelease` and waits for `PublishComplete`.
    ///
    /// Returns [`SendPacketError::UnexpectedRelease`] if the peer has already sent
    /// `PublishComplete`.
    /// Completion releases the in-flight credit. Dropping the future after encoding
    /// does not retract the release packet.
    ///
    /// Awaiting `PublishComplete` in a handler of the same connection can stall, see
    /// [read pause](crate::MqttServiceConfig#read-pause).
    pub async fn release(mut self) -> Result<(), SendPacketError> {
        let rx = self
            .shared
            .release_publish(self.packet_id.take().unwrap())?;

        rx.await
            .map(|_| ())
            .map_err(|_| SendPacketError::Disconnected)
    }
}

impl Drop for PublishReceived {
    fn drop(&mut self) {
        if let Some(id) = self.packet_id.take() {
            let _ = self.shared.release_publish(id);
        }
    }
}

/// Releases `QoS 2` publish if the publish future is dropped after `PublishReceived`
/// packet is delivered to it but before the future is polled, PUBREC must be
/// answered with PUBREL (MQTT 3.1.1, 4.3.3). If the PUBREC is not received yet,
/// the dispatcher releases the publish.
struct ReleaseGuard<'a>(NonZeroU16, &'a MqttShared);

impl Drop for ReleaseGuard<'_> {
    fn drop(&mut self) {
        let _ = self.1.release_publish(self.0);
    }
}

/// Builder for a client subscription request and its acknowledgement wait.
pub struct SubscribeBuilder {
    /// Optional caller-selected identifier; otherwise allocated when sending.
    id: Option<NonZeroU16>,
    /// Connection state retained for client-role checks, encoding, and acknowledgement tracking.
    shared: Rc<MqttShared>,
    /// Ordered topic filters paired with their requested maximum `QoS`.
    topic_filters: Vec<(ByteString, codec::QoS)>,
}

impl fmt::Debug for SubscribeBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubscribeBuilder")
            .field("id", &self.id)
            .field("topic_filters", &self.topic_filters)
            .finish()
    }
}

impl SubscribeBuilder {
    /// Sets the subscription packet identifier instead of generating one when sending.
    ///
    /// Sending fails with [`SendPacketError::PacketIdInUse`] if `id` is in flight.
    ///
    /// # Panics
    ///
    /// Panics if `id` is zero.
    #[inline]
    #[must_use]
    pub fn packet_id(mut self, id: u16) -> Self {
        if let Some(id) = NonZeroU16::new(id) {
            self.id = Some(id);
            self
        } else {
            panic!("id 0 is not allowed");
        }
    }

    /// Appends a topic filter and its requested maximum `QoS`.
    #[inline]
    #[must_use]
    pub fn topic_filter(mut self, filter: ByteString, qos: codec::QoS) -> Self {
        self.topic_filters.push((filter, qos));
        self
    }

    /// Returns the subscription packet body size in bytes, excluding the fixed header.
    #[inline]
    pub fn size(&self) -> u32 {
        codec::encode::get_encoded_subscribe_size(&self.topic_filters) as u32
    }

    /// Sends the subscription packet and waits for its acknowledgement.
    ///
    /// Waits for the configured in-flight credit and writable connection state;
    /// the request consumes credit until its acknowledgement arrives. The result
    /// contains a return code for each topic filter, in the same order; inspect them
    /// for individual failures. An acknowledgement with a different number of codes
    /// closes the connection.
    ///
    /// Awaiting the acknowledgement in a handler of the same connection can stall, see
    /// [read pause](crate::MqttServiceConfig#read-pause).
    ///
    /// Only a client may send this packet; a server sink returns
    /// [`SendPacketError::NotAllowed`]. Fails with [`EncodeError::MalformedPacket`] if
    /// there are no topic filters or one of them is not valid. A closed connection
    /// cancels the wait with [`SendPacketError::Disconnected`].
    pub async fn send(self) -> Result<Vec<codec::SubscribeReturnCode>, SendPacketError> {
        if !self.shared.is_client() {
            return Err(SendPacketError::NotAllowed);
        }
        if self.shared.is_active() {
            // handle client receive maximum
            let permit = self.shared.wait_send_ready().await?;
            let idx = self.id.unwrap_or_else(|| self.shared.next_id());

            // send subscribe to client
            log::trace!(
                "Sending subscribe packet id: {} filters:{:?}",
                idx,
                self.topic_filters
            );

            let rx = self.shared.send_with_response(
                idx,
                AckType::Subscribe(self.topic_filters.len() as u32),
                codec::Packet::Subscribe {
                    packet_id: idx,
                    topic_filters: self.topic_filters,
                },
            );
            drop(permit);
            let rx = rx?;
            // wait ack from peer
            rx.await
                .map_err(|_| SendPacketError::Disconnected)
                .map(Ack::subscribe)
        } else {
            Err(SendPacketError::Disconnected)
        }
    }
}

/// Builder for a client unsubscription request and its acknowledgement wait.
pub struct UnsubscribeBuilder {
    /// Optional caller-selected identifier; otherwise allocated when sending.
    id: Option<NonZeroU16>,
    /// Connection state retained for client-role checks, encoding, and acknowledgement tracking.
    shared: Rc<MqttShared>,
    /// Ordered topic filters to remove from the peer's subscriptions.
    topic_filters: Vec<ByteString>,
}

impl fmt::Debug for UnsubscribeBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnsubscribeBuilder")
            .field("id", &self.id)
            .field("topic_filters", &self.topic_filters)
            .finish()
    }
}

impl UnsubscribeBuilder {
    /// Sets the unsubscription packet identifier instead of generating one when sending.
    ///
    /// Sending fails with [`SendPacketError::PacketIdInUse`] if `id` is in flight.
    ///
    /// # Panics
    ///
    /// Panics if `id` is zero.
    #[inline]
    #[must_use]
    pub fn packet_id(mut self, id: u16) -> Self {
        if let Some(id) = NonZeroU16::new(id) {
            self.id = Some(id);
            self
        } else {
            panic!("id 0 is not allowed");
        }
    }

    /// Appends a topic filter to unsubscribe from.
    #[inline]
    #[must_use]
    pub fn topic_filter(mut self, filter: ByteString) -> Self {
        self.topic_filters.push(filter);
        self
    }

    /// Returns the unsubscription packet body size in bytes, excluding the fixed header.
    #[inline]
    pub fn size(&self) -> u32 {
        codec::encode::get_encoded_unsubscribe_size(&self.topic_filters) as u32
    }

    /// Sends the unsubscription packet and waits for its acknowledgement.
    ///
    /// Waits for the configured in-flight credit and writable connection state;
    /// the request consumes credit until its acknowledgement arrives.
    ///
    /// Awaiting the acknowledgement in a handler of the same connection can stall, see
    /// [read pause](crate::MqttServiceConfig#read-pause).
    ///
    /// Only a client may send this packet; a server sink returns
    /// [`SendPacketError::NotAllowed`]. Fails with [`EncodeError::MalformedPacket`] if
    /// there are no topic filters or one of them is not valid. A closed connection
    /// cancels the wait with [`SendPacketError::Disconnected`].
    pub async fn send(self) -> Result<(), SendPacketError> {
        let shared = self.shared;
        let filters = self.topic_filters;

        if !shared.is_client() {
            return Err(SendPacketError::NotAllowed);
        }

        if shared.is_active() {
            // handle client receive maximum
            let permit = shared.wait_send_ready().await?;
            // allocate packet id
            let idx = self.id.unwrap_or_else(|| shared.next_id());

            // send unsubscribe to client
            log::trace!("Sending unsubscribe packet id: {idx} filters:{filters:?}");

            let rx = shared.send_with_response(
                idx,
                AckType::Unsubscribe,
                codec::Packet::Unsubscribe {
                    packet_id: idx,
                    topic_filters: filters,
                },
            );
            drop(permit);
            let rx = rx?;
            // wait ack from peer
            rx.await
                .map_err(|_| SendPacketError::Disconnected)
                .map(|_| ())
        } else {
            Err(SendPacketError::Disconnected)
        }
    }
}

/// Sender for the declared payload bytes of one streaming publish.
///
/// Send chunks sequentially with [`send`](Self::send). For `QoS 1`, drive the
/// companion send future concurrently to encode the header and receive its
/// acknowledgement. Once the header is encoded, dropping an incomplete sender
/// terminates the connection, even if no chunk was sent.
pub struct StreamingPayload {
    /// Connection state owning the remaining-byte count and transport buffers.
    shared: Rc<MqttShared>,
    /// One-shot header-ready notification for `QoS 1`; taken by the first `send` call.
    rx: Cell<Option<pool::Receiver<()>>>,
    /// Identifies this stream; `shared` holds it while the header is encoded and the
    /// payload is incomplete.
    id: u64,
}

impl fmt::Debug for StreamingPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamingPayload").finish()
    }
}

impl Drop for StreamingPayload {
    fn drop(&mut self) {
        if self.shared.is_stream_open(self.id) {
            self.shared.streaming_dropped();
        }
    }
}

impl StreamingPayload {
    /// Queues one chunk of the streaming payload, waiting for write capacity.
    ///
    /// For `QoS 1`, first waits until the companion send future has encoded the
    /// header; poll that future concurrently. Send chunks sequentially and send
    /// exactly the declared payload size. Success means bytes are encoded, not
    /// that the peer has received or acknowledged them.
    ///
    /// Dropping the returned future while it waits for the header cancels the stream.
    ///
    /// The first call returns [`SendPacketError::StreamingCancelled`] if the companion
    /// send future fails or is dropped before the header is encoded, later calls return
    /// [`EncodeError::UnexpectedPayload`]. Returns [`SendPacketError::Disconnected`] if
    /// the connection closes.
    /// A chunk exceeding the remaining size returns [`EncodeError::OverPublishSize`]
    /// and terminates the connection. Sending after completion, including a
    /// chunk for a zero-size payload, returns [`EncodeError::UnexpectedPayload`].
    pub async fn send(&self, chunk: Bytes) -> Result<(), SendPacketError> {
        if let Some(rx) = self.rx.take() {
            if rx.await.is_err() {
                return Err(SendPacketError::StreamingCancelled);
            }
            log::trace!("Publish is encoded, ready to process payload");
        }

        if self.shared.is_stream_open(self.id) {
            log::trace!("Sending payload chunk: {:?}", chunk.len());
            self.shared.want_payload_stream().await?;
            self.shared.encode_publish_payload(self.id, chunk)?;
            Ok(())
        } else {
            Err(EncodeError::UnexpectedPayload.into())
        }
    }
}

/// Unit tests for sink encoding, acknowledgements, streaming, and flow control.
#[cfg(test)]
mod tests {
    use std::{future::Future, pin::Pin, pin::pin, rc::Rc, task::Poll};

    use ntex_io::{Io, IoConfig, testing::IoTest};
    use ntex_service::cfg::SharedCfg;
    use ntex_util::{future::lazy, time::Millis, time::sleep, time::timeout};

    use super::*;
    use crate::v3::shared::MqttShared;

    /// Fill the write buffer over the high watermark, the peer does not read
    fn block_writes(client: &IoTest, io: &Io) {
        client.remote_buffer_cap(0);
        io.encode_slice(&vec![0u8; 128 * 1024]).unwrap();
        assert!(io.is_write_backpressure());
    }

    /// The write buffer drains, the backpressure flag stays set until the
    /// connection dispatcher clears it
    async fn unblock_writes(client: &IoTest, io: &Io) {
        client.remote_buffer_cap(1024 * 1024);
        io.write_ready().await.unwrap();
        assert!(io.is_write_backpressure());
    }

    /// Polls a pinned future once and reports whether it is still pending.
    async fn is_pending<P>(f: &mut Pin<P>) -> bool
    where
        P: std::ops::DerefMut<Target: Future>,
    {
        lazy(|cx| f.as_mut().poll(cx).is_pending()).await
    }

    /// Builds a nonzero packet identifier for test packets.
    ///
    /// # Panics
    ///
    /// Panics if `id` is zero.
    fn id(id: u16) -> NonZeroU16 {
        NonZeroU16::new(id).unwrap()
    }

    /// Creates a successful `PublishReceived` acknowledgement for the specified identifier.
    fn rec(packet_id: u16) -> Ack {
        Ack::Receive(id(packet_id))
    }

    /// Creates a successful `PublishComplete` acknowledgement for the specified identifier.
    fn comp(packet_id: u16) -> Ack {
        Ack::Complete(id(packet_id))
    }

    /// Client sink with send capacity, the peer accepts 1KB
    fn setup(cap: usize) -> (IoTest, Io, Rc<MqttShared>, MqttSink) {
        let (client, server) = IoTest::create();
        client.remote_buffer_cap(1024);
        let io = Io::new(
            server,
            SharedCfg::new("test").add(IoConfig::new().set_write_backpressure(64 * 1024)),
        );
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            true,
            Rc::default(),
        ));
        shared.set_cap(cap);
        (client, io, shared.clone(), MqttSink::new(shared))
    }

    /// STATEMENT: Sink handles and packet builders identify their types in debug output.
    ///
    /// HOW:
    /// - Create a sink and publish, subscribe, and unsubscribe builders.
    /// - Format each with `Debug` and assert that its type name appears.
    #[ntex::test]
    async fn test_debug() {
        let io = Io::new(IoTest::create().0, SharedCfg::new("test"));
        let codec = codec::Codec::default();
        let shared = Rc::new(MqttShared::new(io.get_ref(), codec, true, Rc::default()));
        let sink = MqttSink::new(shared);

        // MqttSink
        assert!(format!("{sink:?}").contains("MqttSink"));

        // PublishBuilder
        let pb = sink.publish("test/topic");
        assert!(format!("{pb:?}").contains("PublishBuilder"));

        // SubscribeBuilder
        let sb = sink.subscribe();
        assert!(format!("{sb:?}").contains("SubscribeBuilder"));

        // UnsubscribeBuilder
        let ub = sink.unsubscribe();
        assert!(format!("{ub:?}").contains("UnsubscribeBuilder"));
    }

    /// STATEMENT: A server sink rejects client-only subscription packets without closing the connection.
    ///
    /// HOW:
    /// - Poll subscribe and unsubscribe sends on a server sink.
    /// - Assert immediate `SendPacketError::NotAllowed`, an open sink, and no bytes written to the peer.
    #[ntex::test]
    async fn test_server_subscribe_not_allowed() {
        let (client, server) = IoTest::create();
        client.remote_buffer_cap(1024);
        let io = Io::new(server, SharedCfg::new("test"));
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            false,
            Rc::default(),
        ));
        let sink = MqttSink::new(shared);

        // MQTT 3.1.1, 3.8 and 3.10: SUBSCRIBE and UNSUBSCRIBE are client packets
        let mut f = pin!(
            sink.subscribe()
                .topic_filter("a".into(), codec::QoS::AtLeastOnce)
                .send()
        );
        let res = lazy(|cx| f.as_mut().poll(cx)).await;
        assert_eq!(
            res.map(|r| r.map(|_| ())),
            Poll::Ready(Err(SendPacketError::NotAllowed))
        );
        let mut f = pin!(sink.unsubscribe().topic_filter("a".into()).send());
        let res = lazy(|cx| f.as_mut().poll(cx)).await;
        assert_eq!(res, Poll::Ready(Err(SendPacketError::NotAllowed)));
        assert!(sink.is_open());
        sleep(Millis(50)).await;
        assert!(client.read_any().is_empty());
    }

    /// STATEMENT: `SUBACK` must contain one return code for each requested topic filter.
    ///
    /// HOW:
    /// - Subscribe to two filters and acknowledge the request with zero to three return codes.
    /// - Assert two codes complete the send and leave the sink open.
    /// - Otherwise assert the specification violation, a closed sink, and a disconnected send.
    #[ntex::test]
    async fn test_suback_return_code_count() {
        use crate::error::{MqttProtocolError, SpecViolation};

        for cnt in 0..=3 {
            let (_client, _io, shared, sink) = setup(16);
            let mut f = pin!(
                sink.subscribe()
                    .topic_filter("a".into(), QoS::AtMostOnce)
                    .topic_filter("b".into(), QoS::AtMostOnce)
                    .send()
            );
            assert!(is_pending(&mut f).await);
            let status = vec![codec::SubscribeReturnCode::Success(QoS::AtMostOnce); cnt];
            let res = shared.pkt_ack(Ack::Subscribe {
                packet_id: id(1),
                status: status.clone(),
            });
            if cnt == 2 {
                assert_eq!(res, Ok(()));
                assert_eq!(f.await, Ok(status));
                assert!(sink.is_open());
            } else {
                assert_eq!(
                    res,
                    Err(MqttProtocolError::spec(SpecViolation::Suback_3_8_4_6))
                );
                assert_eq!(f.await, Err(SendPacketError::Disconnected));
                assert!(!sink.is_open());
            }
        }
    }

    /// STATEMENT: Acknowledgements must match the current phase of each in-flight packet.
    ///
    /// HOW:
    /// - Inject incorrect acknowledgement types into publish, subscribe, unsubscribe, and release flows.
    /// - Assert the expected protocol errors and disconnected send futures.
    /// - Complete a valid `QoS 2` exchange and assert success with the sink still open.
    #[ntex::test]
    async fn test_ack_type_mismatch() {
        use crate::{error::MqttProtocolError, types::packet_type};

        /// Builds the expected acknowledgement-type mismatch error for a test assertion.
        fn err(pkt: u8, expected: &'static str) -> Result<(), MqttProtocolError> {
            Err(MqttProtocolError::unexpected_packet(pkt, expected))
        }

        // QoS 1 PUBLISH acknowledged with a packet other than PUBACK
        for (ack, expected) in [
            (
                Ack::Subscribe {
                    packet_id: id(1),
                    status: Vec::new(),
                },
                err(packet_type::SUBACK, "Expected PUBACK packet"),
            ),
            (
                Ack::Unsubscribe(id(1)),
                err(packet_type::UNSUBACK, "Expected PUBACK packet"),
            ),
            (
                Ack::Receive(id(1)),
                err(packet_type::PUBREC, "Expected PUBACK packet"),
            ),
            (
                Ack::Complete(id(1)),
                err(packet_type::PUBCOMP, "Expected PUBACK packet"),
            ),
        ] {
            let (_client, _io, shared, sink) = setup(16);
            let mut f = pin!(sink.publish("a").send_at_least_once(Bytes::new()));
            assert!(is_pending(&mut f).await);
            assert_eq!(shared.pkt_ack(ack), expected);
            assert!(!sink.is_open());
            assert_eq!(f.await, Err(SendPacketError::Disconnected));
        }

        // QoS 2 PUBLISH acknowledged with PUBACK
        let (_client, _io, shared, sink) = setup(16);
        let mut f = pin!(sink.publish("a").send_exactly_once(Bytes::new()));
        assert!(is_pending(&mut f).await);
        assert_eq!(
            shared.pkt_ack(Ack::Publish(id(1))),
            err(packet_type::PUBACK, "Expected PUBREC packet")
        );
        assert!(matches!(f.await, Err(SendPacketError::Disconnected)));

        // SUBSCRIBE acknowledged with PUBREC
        let (_client, _io, shared, sink) = setup(16);
        let mut f = pin!(
            sink.subscribe()
                .topic_filter("a".into(), QoS::AtMostOnce)
                .send()
        );
        assert!(is_pending(&mut f).await);
        assert_eq!(
            shared.pkt_ack(Ack::Receive(id(1))),
            err(packet_type::PUBREC, "Expected SUBACK packet")
        );
        assert_eq!(f.await, Err(SendPacketError::Disconnected));

        // UNSUBSCRIBE acknowledged with PUBCOMP
        let (_client, _io, shared, sink) = setup(16);
        let mut f = pin!(sink.unsubscribe().topic_filter("a".into()).send());
        assert!(is_pending(&mut f).await);
        assert_eq!(
            shared.pkt_ack(Ack::Complete(id(1))),
            err(packet_type::PUBCOMP, "Expected UNSUBACK packet")
        );
        assert_eq!(f.await, Err(SendPacketError::Disconnected));

        // QoS 2 PUBLISH acknowledged with PUBCOMP before PUBREC
        let (_client, _io, shared, sink) = setup(16);
        let mut f = pin!(sink.publish("a").send_exactly_once(Bytes::new()));
        assert!(is_pending(&mut f).await);
        assert_eq!(
            shared.pkt_ack(Ack::Complete(id(1))),
            err(packet_type::PUBCOMP, "Expected PUBREC packet")
        );
        assert!(matches!(f.await, Err(SendPacketError::Disconnected)));

        // QoS 2 PUBREL acknowledged with a second PUBREC
        let (_client, _io, shared, sink) = setup(16);
        let mut f = pin!(sink.publish("a").send_exactly_once(Bytes::new()));
        assert!(is_pending(&mut f).await);
        assert_eq!(shared.pkt_ack(Ack::Receive(id(1))), Ok(()));
        let mut f = pin!(f.await.unwrap().release());
        assert!(is_pending(&mut f).await);
        assert_eq!(
            shared.pkt_ack(Ack::Receive(id(1))),
            err(packet_type::PUBREC, "Expected PUBCOMP packet")
        );
        assert_eq!(f.await, Err(SendPacketError::Disconnected));

        // valid QoS 2 flow
        let (_client, _io, shared, sink) = setup(16);
        let mut f = pin!(sink.publish("a").send_exactly_once(Bytes::new()));
        assert!(is_pending(&mut f).await);
        assert_eq!(shared.pkt_ack(Ack::Receive(id(1))), Ok(()));
        let mut f = pin!(f.await.unwrap().release());
        assert!(is_pending(&mut f).await);
        assert_eq!(shared.pkt_ack(Ack::Complete(id(1))), Ok(()));
        assert_eq!(f.await, Ok(()));
        assert!(sink.is_open());
    }

    /// STATEMENT: Independent `QoS 2` publishes release their own packet identifiers.
    ///
    /// HOW:
    /// - Receive acknowledgements for two publishes, then explicitly release both or drop the second handle.
    /// - Inspect both encoded `PublishRelease` identifiers, deliver completion acknowledgements, and assert restored credit.
    #[ntex::test]
    async fn test_release_multiple() {
        for drop_second in [false, true] {
            let (client, _io, shared, sink) = setup(16);

            // two QoS 2 PUBLISH packets are received before release
            let mut f1 = pin!(sink.publish("a").send_exactly_once(Bytes::new()));
            let mut f2 = pin!(sink.publish("b").send_exactly_once(Bytes::new()));
            assert!(is_pending(&mut f1).await);
            assert!(is_pending(&mut f2).await);
            let _ = client.read().await.unwrap();
            assert_eq!(shared.pkt_ack(rec(1)), Ok(()));
            assert_eq!(shared.pkt_ack(rec(2)), Ok(()));
            let rec1 = f1.await.unwrap();
            let rec2 = f2.await.unwrap();

            // each release sends PUBREL with its own packet id
            let mut r1 = pin!(rec1.release());
            assert!(is_pending(&mut r1).await);
            let mut r2 = if drop_second {
                drop(rec2);
                None
            } else {
                let mut r2 = Box::pin(rec2.release());
                assert!(is_pending(&mut r2.as_mut()).await);
                Some(r2)
            };
            let buf = client.read().await.unwrap();
            assert_eq!(buf, Bytes::from_static(b"\x62\x02\x00\x01\x62\x02\x00\x02"));

            assert_eq!(shared.pkt_ack(comp(1)), Ok(()));
            assert_eq!(shared.pkt_ack(comp(2)), Ok(()));
            assert_eq!(r1.await, Ok(()));
            if let Some(r2) = r2.take() {
                assert_eq!(r2.await, Ok(()));
            }
            assert!(sink.is_open());
            assert_eq!(shared.credit(), 16);
        }
    }

    /// STATEMENT: A malformed publish does not leave the sink in streaming mode.
    ///
    /// HOW:
    /// - Attempt `QoS 0` and `QoS 1` streams with a wildcard publish topic.
    /// - Assert `EncodeError::MalformedPacket` and no active stream after each attempt.
    /// - Send valid publishes and acknowledge the `QoS 1` publish to verify the sink remains usable.
    #[ntex::test]
    async fn test_rejected_publish_does_not_start_streaming() {
        let (client, _io, shared, sink) = setup(16);
        let err = Err(SendPacketError::Encode(
            crate::error::EncodeError::MalformedPacket,
        ));

        let res = sink
            .publish("a/+")
            .stream_at_most_once(10)
            .await
            .map(|_| ());
        assert_eq!(res, err);
        assert!(!shared.is_streaming());

        let (fut, _stream) = sink.publish("a/+").stream_at_least_once(10);
        assert_eq!(fut.await, err);
        assert!(!shared.is_streaming());

        // sink is still usable
        assert!(sink.is_open());
        sink.publish("a/b")
            .send_at_most_once(Bytes::from_static(b"data"))
            .await
            .unwrap();
        let mut publish = Box::pin(sink.publish("a/b").send_at_least_once(Bytes::new()));
        assert!(is_pending(&mut publish).await);
        assert_eq!(shared.pkt_ack(Ack::Publish(id(2))), Ok(()));
        assert_eq!(publish.await, Ok(()));
        drop(client);
    }

    /// STATEMENT: Closing an incomplete stream wakes a waiting `QoS 0` publish with a disconnect error.
    ///
    /// HOW:
    /// - Start a four-byte stream and poll another publish until pending.
    /// - Gracefully close, force-close, or drop the active payload sender.
    /// - Poll the waiting publish immediately and assert `SendPacketError::Disconnected`.
    #[ntex::test]
    async fn test_at_most_once_streaming_close() {
        for close in 0..3 {
            let (_client, _io, shared, sink) = setup(16);

            let payload = sink.publish("a").stream_at_most_once(4).await.unwrap();
            let mut send = Box::pin(sink.publish("b").send_at_most_once(Bytes::new()));
            assert!(lazy(|cx| send.as_mut().poll(cx).is_pending()).await);

            match close {
                0 => shared.close(),
                1 => sink.force_close(),
                _ => drop(payload),
            }
            // waiting publish is woken by the close, not by the io shutdown
            assert_eq!(
                lazy(|cx| send.as_mut().poll(cx)).await,
                Poll::Ready(Err(SendPacketError::Disconnected))
            );
        }
    }

    /// STATEMENT: `QoS 0` sends wait for write capacity and reject a connection closed while waiting.
    ///
    /// HOW:
    /// - Block peer reads and fill the write buffer, then poll buffered and streaming publishes.
    /// - Resume reads and assert both sends proceed and the streaming payload completes.
    /// - Repeat with graceful and forced shutdown and assert disconnect errors for both waiting sends.
    #[ntex::test]
    async fn test_at_most_once_write_backpressure() {
        for close in 0..3 {
            let (client, io, shared, sink) = setup(16);
            client.remote_buffer_cap(0);

            sink.publish("a")
                .send_at_most_once(Bytes::from(vec![0u8; 128 * 1024]))
                .await
                .unwrap();
            assert!(lazy(|cx| io.poll_flush(cx, false).is_pending()).await);
            assert!(io.is_write_backpressure());

            let mut send = Box::pin(sink.publish("b").send_at_most_once(Bytes::new()));
            let mut stream = Box::pin(sink.publish("c").stream_at_most_once(2));
            assert!(lazy(|cx| send.as_mut().poll(cx).is_pending()).await);
            assert!(lazy(|cx| stream.as_mut().poll(cx).is_pending()).await);

            if close == 0 {
                client.remote_buffer_cap(1024 * 1024);
                let _ = client.read().await;
                timeout(Millis(1000), send).await.unwrap().unwrap();
                let payload = timeout(Millis(1000), stream).await.unwrap().unwrap();
                assert!(shared.is_streaming());
                payload.send(Bytes::from_static(b"ab")).await.unwrap();
                assert!(!shared.is_streaming());
            } else {
                if close == 1 {
                    sink.force_close();
                } else {
                    // the write buffer drains during graceful shutdown
                    shared.close();
                    client.remote_buffer_cap(1024 * 1024);
                    let _ = client.read().await;
                }
                assert_eq!(
                    timeout(Millis(1000), send).await.unwrap(),
                    Err(SendPacketError::Disconnected)
                );
                assert!(matches!(
                    timeout(Millis(1000), stream).await.unwrap(),
                    Err(SendPacketError::Disconnected)
                ));
            }
        }
    }

    /// STATEMENT: Control packets and subsequent publishes cannot interleave with a streaming payload.
    ///
    /// HOW:
    /// - Stream a six-byte payload in three chunks while queueing a ping, an acknowledgement, and another publish.
    /// - Inspect peer bytes after each chunk and assert control packets follow only the final chunk.
    /// - Complete the waiting publish and send another ping to verify no deferred bytes remain.
    #[ntex::test]
    async fn test_packets_deferred_while_streaming() {
        let (client, io, shared, sink) = setup(16);

        let stream = sink.publish("a/b").stream_at_most_once(6).await.unwrap();
        stream.send(Bytes::from_static(b"ab")).await.unwrap();

        // client keep-alive and dispatcher responses
        assert!(sink.ping());
        let ack = codec::Packet::PublishAck { packet_id: id(1) };
        io.encode(codec::Encoded::Packet(ack), &shared).unwrap();

        // publish cannot interleave with payload, it waits for the payload
        let mut qos0 = Box::pin(sink.publish("c").send_at_most_once(Bytes::new()));
        assert!(lazy(|cx| qos0.as_mut().poll(cx).is_pending()).await);

        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"\x30\x0b\x00\x03a/bab"));

        // incomplete payload, packets are still deferred
        stream.send(Bytes::from_static(b"cd")).await.unwrap();
        assert!(shared.is_streaming());
        assert!(lazy(|cx| qos0.as_mut().poll(cx).is_pending()).await);
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"cd"));

        stream.send(Bytes::from_static(b"ef")).await.unwrap();
        assert!(!shared.is_streaming());
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"ef\xc0\x00\x40\x02\x00\x01"));

        // completed payload releases the waiting publish
        qos0.await.unwrap();
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"\x30\x03\x00\x01c"));

        // nothing left behind
        assert!(sink.ping());
        let buf = client.read().await.unwrap();
        assert_eq!(buf, Bytes::from_static(b"\xc0\x00"));
    }

    /// STATEMENT: A payload chunk waiting for write capacity fails when the connection closes.
    ///
    /// HOW:
    /// - Start a stream, send part of its payload, block writes, and poll the final chunk until pending.
    /// - Gracefully close and allow draining, or force-close the sink.
    /// - Assert the chunk completes with `SendPacketError::Disconnected` within the timeout.
    #[ntex::test]
    async fn test_streaming_waiter_fails_on_close() {
        for close in 0..2 {
            let (client, io, shared, sink) = setup(16);

            let stream = sink.publish("a/b").stream_at_most_once(4).await.unwrap();
            stream.send(Bytes::from_static(b"ab")).await.unwrap();
            block_writes(&client, &io);
            let mut chunk = Box::pin(stream.send(Bytes::from_static(b"cd")));
            assert!(lazy(|cx| chunk.as_mut().poll(cx).is_pending()).await);

            match close {
                0 => {
                    // the write buffer drains during graceful shutdown
                    shared.close();
                    client.remote_buffer_cap(1024 * 1024);
                }
                _ => sink.force_close(),
            }
            assert_eq!(
                timeout(Millis(1000), chunk).await.unwrap(),
                Err(SendPacketError::Disconnected)
            );
        }
    }

    /// STATEMENT: A backpressured publish follows the active streaming payload rather than interleaving with it.
    ///
    /// HOW:
    /// - Start a stream, block writes, and poll its final chunk and a `QoS 1` publish.
    /// - Drain the write buffer and verify the publish remains pending until the final chunk completes.
    /// - Assert send-credit accounting and inspect the peer bytes for the final chunk followed by the publish.
    #[ntex::test]
    async fn test_streaming_completion_releases_waiters() {
        let (client, io, shared, sink) = setup(16);

        let stream = sink.publish("a/b").stream_at_most_once(4).await.unwrap();
        stream.send(Bytes::from_static(b"ab")).await.unwrap();
        block_writes(&client, &io);
        let mut chunk = pin!(stream.send(Bytes::from_static(b"cd")));
        assert!(lazy(|cx| chunk.as_mut().poll(cx).is_pending()).await);
        let mut publish = pin!(sink.publish("c").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| publish.as_mut().poll(cx).is_pending()).await);

        // the payload goes first, the publish cannot interleave with it,
        // the publish holds its send credit
        unblock_writes(&client, &io).await;
        assert!(lazy(|cx| publish.as_mut().poll(cx).is_pending()).await);
        assert_eq!(sink.credit(), 15);
        chunk.await.unwrap();
        assert!(!shared.is_streaming());

        // the completed payload releases the waiting publish
        assert!(lazy(|cx| publish.as_mut().poll(cx).is_pending()).await);
        assert_eq!(sink.credit(), 15);
        sleep(Millis(50)).await;
        assert!(client.read_any().ends_with(b"cd\x32\x05\x00\x01c\x00\x01"));
    }

    /// STATEMENT: A disconnect is reported to the publish callback only for nonblocking publishes.
    ///
    /// HOW:
    /// - Send a nonblocking publish and drop the future of an awaited `QoS 1` publish.
    /// - Deliver `PublishReceived` to a `QoS 2` publish after its future is dropped, and to another one that returns
    ///   its `PublishReceived`, which is dropped too.
    /// - Close the sink and assert one cancellation, for the nonblocking publish.
    #[ntex::test]
    async fn test_publish_ack_cb_skips_awaited() {
        let (_client, _io, shared, sink) = setup(4);
        let calls = Rc::new(std::cell::RefCell::new(Vec::new()));
        let calls2 = calls.clone();
        sink.publish_ack_cb(move |id, cancelled| {
            calls2.borrow_mut().push((id.get(), cancelled));
        });

        sink.publish("a")
            .send_at_least_once_no_block(Bytes::new())
            .unwrap();
        let mut f = Box::pin(sink.publish("a").send_at_least_once(Bytes::new()));
        assert!(is_pending(&mut f).await);
        drop(f);
        let mut f = Box::pin(sink.publish("a").send_exactly_once(Bytes::new()));
        assert!(is_pending(&mut f).await);
        drop(f);
        assert_eq!(shared.pkt_ack(rec(3)), Ok(()));
        let mut f = Box::pin(sink.publish("a").send_exactly_once(Bytes::new()));
        assert!(is_pending(&mut f).await);
        assert_eq!(shared.pkt_ack(rec(4)), Ok(()));
        drop(f.await.unwrap());
        assert_eq!(sink.credit(), 0);

        sink.close();
        assert_eq!(*calls.borrow(), [(1, true)]);
    }

    /// STATEMENT: Dropping a `QoS 2` send future still releases the publish and eventually frees its identifier and credit.
    ///
    /// HOW:
    /// - Drop the future before or after delivering `PublishReceived` and inspect the resulting `PublishRelease` bytes.
    /// - Deliver `PublishComplete` and assert restored send credit.
    /// - Reuse the same packet identifier in a second exchange and explicitly release it successfully.
    #[ntex::test]
    async fn test_dropped_exactly_once() {
        /// Expected encoded publish packet, or its fixed-header byte in packet-type assertions.
        const PUBLISH: &[u8] = b"\x34\x05\x00\x01a\x00\x01";
        /// Expected encoded `PublishRelease` packet for identifier `1`.
        const PUBREL: &[u8] = b"\x62\x02\x00\x01";

        // PUBREC received before or after the future is dropped
        for delivered in [false, true] {
            let (client, _io, shared, sink) = setup(1);

            let mut f = Box::pin(sink.publish("a").send_exactly_once(Bytes::new()));
            assert!(lazy(|cx| f.as_mut().poll(cx).is_pending()).await);
            assert_eq!(
                timeout(Millis(1000), client.read()).await.unwrap().unwrap(),
                Bytes::from_static(PUBLISH)
            );
            if delivered {
                assert_eq!(shared.pkt_ack(rec(1)), Ok(()));
                drop(f);
            } else {
                drop(f);
                assert_eq!(shared.pkt_ack(rec(1)), Ok(()));
            }
            assert_eq!(
                timeout(Millis(1000), client.read()).await.unwrap().unwrap(),
                Bytes::from_static(PUBREL)
            );
            assert_eq!(shared.credit(), 0);
            assert_eq!(shared.pkt_ack(comp(1)), Ok(()));
            assert_eq!(shared.credit(), 1);

            // packet id and in-flight slot are available
            let f = sink
                .publish("a")
                .packet_id(1)
                .send_exactly_once(Bytes::new());
            let mut f = Box::pin(f);
            assert!(lazy(|cx| f.as_mut().poll(cx).is_pending()).await);
            assert_eq!(
                timeout(Millis(1000), client.read()).await.unwrap().unwrap(),
                Bytes::from_static(PUBLISH)
            );
            assert_eq!(shared.pkt_ack(rec(1)), Ok(()));
            let received = timeout(Millis(1000), f).await.unwrap().unwrap();
            let mut r = Box::pin(received.release());
            assert!(lazy(|cx| r.as_mut().poll(cx).is_pending()).await);
            assert_eq!(
                timeout(Millis(1000), client.read()).await.unwrap().unwrap(),
                Bytes::from_static(PUBREL)
            );
            assert_eq!(shared.pkt_ack(comp(1)), Ok(()));
            assert_eq!(timeout(Millis(1000), r).await, Ok(Ok(())));
            assert_eq!(shared.credit(), 1);
        }
    }

    /// STATEMENT: Acknowledgement-released credit stays reserved for the first waiter in queue order.
    ///
    /// HOW:
    /// - Fill the only send slot, then queue a second publish and a readiness notification.
    /// - Acknowledge the first publish and start a third publish before polling the waiter.
    /// - Inspect the sent bytes and assert the third publish and readiness wait for their turn.
    #[ntex::test]
    async fn test_woken_waiter_keeps_credit() {
        let (client, _io, shared, sink) = setup(1);

        let mut a = pin!(sink.publish("a").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| a.as_mut().poll(cx).is_pending()).await);
        let mut b = pin!(sink.publish("b").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| b.as_mut().poll(cx).is_pending()).await);
        let mut ready = pin!(sink.ready());
        assert!(lazy(|cx| ready.as_mut().poll(cx).is_pending()).await);

        // ack grants the credit to "b", "c" queues behind it
        assert_eq!(shared.pkt_ack(Ack::Publish(id(1))), Ok(()));
        assert!(a.await.is_ok());
        assert!(!sink.is_ready());
        assert_eq!(shared.credit(), 0);
        let mut c = pin!(sink.publish("c").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| c.as_mut().poll(cx).is_pending()).await);
        assert!(lazy(|cx| b.as_mut().poll(cx).is_pending()).await);
        assert!(lazy(|cx| ready.as_mut().poll(cx).is_pending()).await);
        assert_eq!(shared.credit(), 0);
        sleep(Millis(50)).await;
        assert_eq!(
            client.read_any(),
            Bytes::from_static(b"\x32\x05\x00\x01a\x00\x01\x32\x05\x00\x01b\x00\x02")
        );

        // readiness is next, then "c"
        assert_eq!(shared.pkt_ack(Ack::Publish(id(2))), Ok(()));
        assert!(b.await.is_ok());
        assert!(lazy(|cx| c.as_mut().poll(cx).is_pending()).await);
        sleep(Millis(50)).await;
        assert_eq!(client.read_any(), Bytes::new());
        assert!(ready.await);
        assert!(lazy(|cx| c.as_mut().poll(cx).is_pending()).await);
        assert_eq!(shared.credit(), 0);
        sleep(Millis(50)).await;
        assert_eq!(
            client.read_any(),
            Bytes::from_static(b"\x32\x05\x00\x01c\x00\x03")
        );
        assert_eq!(shared.pkt_ack(Ack::Publish(id(3))), Ok(()));
        assert!(c.await.is_ok());
        assert_eq!(shared.credit(), 1);
    }

    /// STATEMENT: A publish woken by an acknowledgement still waits for write backpressure to drain.
    ///
    /// HOW:
    /// - Fill the only send slot, queue another publish, and block writes.
    /// - Acknowledge the first publish and assert the waiter remains pending and holds the freed credit.
    /// - Drain writes and assert the second publish keeps that credit while awaiting its acknowledgement.
    #[ntex::test]
    async fn test_ack_respects_write_backpressure() {
        let (client, io, shared, sink) = setup(1);

        let mut a = pin!(sink.publish("a").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| a.as_mut().poll(cx).is_pending()).await);
        let mut b = pin!(sink.publish("b").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| b.as_mut().poll(cx).is_pending()).await);
        sleep(Millis(50)).await;
        assert_eq!(
            client.read_any(),
            Bytes::from_static(b"\x32\x05\x00\x01a\x00\x01")
        );

        block_writes(&client, &io);
        assert_eq!(shared.pkt_ack(Ack::Publish(id(1))), Ok(()));
        assert!(a.await.is_ok());
        assert!(!sink.is_ready());
        assert!(lazy(|cx| b.as_mut().poll(cx).is_pending()).await);
        assert_eq!(shared.credit(), 0);
        sleep(Millis(50)).await;
        assert_eq!(client.read_any(), Bytes::new());

        unblock_writes(&client, &io).await;
        assert!(lazy(|cx| b.as_mut().poll(cx).is_pending()).await);
        assert_eq!(shared.credit(), 0);
        sleep(Millis(50)).await;
        let buf = client.read_any();
        assert_eq!(buf.len(), 128 * 1024 + 7);
        assert!(buf.ends_with(b"\x32\x05\x00\x01b\x00\x02"));
    }

    /// STATEMENT: Concurrent publishes waiting for write capacity are encoded in send order.
    ///
    /// HOW:
    /// - Block writes and spawn eight `QoS 1` sends in identifier order, each waiting for write capacity.
    /// - Drain the write buffer and assert the publishes follow the filler in identifier order.
    /// - Acknowledge all publishes and assert every task completes with restored credit.
    #[ntex::test]
    async fn test_write_backpressure_keeps_order() {
        let (client, io, shared, sink) = setup(16);
        block_writes(&client, &io);

        let done = Rc::new(std::cell::Cell::new(0));
        for n in 1..=8 {
            let (sink, done) = (sink.clone(), done.clone());
            ntex_rt::spawn(async move {
                let res = sink
                    .publish("a")
                    .packet_id(n)
                    .send_at_least_once(Bytes::new())
                    .await;
                assert!(res.is_ok());
                done.set(done.get() + 1);
            });
            sleep(Millis(5)).await;
        }
        assert_eq!(sink.credit(), 8);

        client.remote_buffer_cap(1024 * 1024);
        sleep(Millis(100)).await;
        let buf = client.read_any();
        let mut expected = Vec::new();
        for n in 1..=8 {
            expected.extend_from_slice(&[0x32, 0x05, 0x00, 0x01, b'a', 0x00, n]);
        }
        assert_eq!(buf.len(), 128 * 1024 + expected.len());
        assert_eq!(buf.slice(128 * 1024..), Bytes::from(expected));

        for n in 1..=8 {
            assert_eq!(shared.pkt_ack(Ack::Publish(id(n))), Ok(()));
        }
        sleep(Millis(25)).await;
        assert_eq!(done.get(), 8);
        assert_eq!(sink.credit(), 16);
    }

    /// STATEMENT: Cancelling the publish at the head of the send queue while it waits for write capacity passes the turn on.
    ///
    /// HOW:
    /// - Block writes and poll three `QoS 1` sends until pending.
    /// - Drop the queue head and a middle waiter, then drain the write buffer.
    /// - Assert only the remaining publish is written and credit is restored after its acknowledgement.
    #[ntex::test]
    async fn test_cancelled_head_passes_turn() {
        let (client, io, shared, sink) = setup(16);
        block_writes(&client, &io);

        let mut a = pin!(sink.publish("a").send_at_least_once(Bytes::new()));
        assert!(is_pending(&mut a).await);
        let mut b = Box::pin(sink.publish("b").send_at_least_once(Bytes::new()));
        assert!(is_pending(&mut b).await);
        let mut c = pin!(sink.publish("c").send_at_least_once(Bytes::new()));
        assert!(is_pending(&mut c).await);
        assert_eq!(sink.credit(), 13);
        drop(b);
        assert_eq!(sink.credit(), 14);
        a.set(sink.publish("x").send_at_least_once(Bytes::new()));
        assert_eq!(sink.credit(), 15);

        unblock_writes(&client, &io).await;
        assert!(is_pending(&mut c).await);
        sleep(Millis(50)).await;
        let buf = client.read_any();
        assert_eq!(
            buf.slice(128 * 1024..),
            Bytes::from_static(b"\x32\x05\x00\x01c\x00\x01")
        );
        assert_eq!(shared.pkt_ack(Ack::Publish(id(1))), Ok(()));
        assert!(c.await.is_ok());
        assert_eq!(sink.credit(), 16);
    }

    /// STATEMENT: Increasing send capacity sends waiting publishes in queue order.
    ///
    /// HOW:
    /// - Start four sends with capacity one, increase capacity to three, and poll the waiters from last to first.
    /// - Assert only the queue head is encoded on each round and later sends wait for it.
    /// - Increase capacity under write backpressure and verify the final waiter is encoded only after writes drain.
    #[ntex::test]
    async fn test_set_cap_sends_in_order() {
        let (client, io, shared, sink) = setup(1);

        let mut a = pin!(sink.publish("a").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| a.as_mut().poll(cx).is_pending()).await);
        let mut b = pin!(sink.publish("b").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| b.as_mut().poll(cx).is_pending()).await);
        let mut c = pin!(sink.publish("c").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| c.as_mut().poll(cx).is_pending()).await);
        let mut d = pin!(sink.publish("d").send_at_least_once(Bytes::new()));
        assert!(lazy(|cx| d.as_mut().poll(cx).is_pending()).await);
        sleep(Millis(50)).await;
        assert_eq!(
            client.read_any(),
            Bytes::from_static(b"\x32\x05\x00\x01a\x00\x01")
        );

        // one in flight, queued sends reserve the rest
        shared.set_cap(3);
        assert_eq!(shared.credit(), 0);
        assert!(lazy(|cx| d.as_mut().poll(cx).is_pending()).await);
        assert!(lazy(|cx| c.as_mut().poll(cx).is_pending()).await);
        sleep(Millis(50)).await;
        assert_eq!(client.read_any(), Bytes::new());
        assert!(lazy(|cx| b.as_mut().poll(cx).is_pending()).await);
        assert!(lazy(|cx| d.as_mut().poll(cx).is_pending()).await);
        assert!(lazy(|cx| c.as_mut().poll(cx).is_pending()).await);
        assert!(lazy(|cx| d.as_mut().poll(cx).is_pending()).await);
        sleep(Millis(50)).await;
        assert_eq!(
            client.read_any(),
            Bytes::from_static(b"\x32\x05\x00\x01b\x00\x02\x32\x05\x00\x01c\x00\x03")
        );
        assert_eq!(shared.credit(), 0);

        // no publish while write backpressure is enabled
        block_writes(&client, &io);
        shared.set_cap(4);
        assert!(lazy(|cx| d.as_mut().poll(cx).is_pending()).await);
        assert_eq!(shared.credit(), 0);
        sleep(Millis(50)).await;
        assert_eq!(client.read_any(), Bytes::new());
        unblock_writes(&client, &io).await;
        assert!(lazy(|cx| d.as_mut().poll(cx).is_pending()).await);
        assert_eq!(shared.credit(), 0);
        sleep(Millis(50)).await;
        let buf = client.read_any();
        assert_eq!(buf.len(), 128 * 1024 + 7);
        assert!(buf.ends_with(b"\x32\x05\x00\x01d\x00\x04"));
    }

    /// Tests of acknowledgement ordering and identifier matching across packet flows.
    mod ack_order {

        use super::*;
        use crate::error::MqttProtocolError;

        /// Creates a pinned `QoS 1` send future for acknowledgement and flow-control tests.
        fn send(sink: &MqttSink) -> Pin<Box<impl Future<Output = Result<(), SendPacketError>>>> {
            Box::pin(sink.publish("a").send_at_least_once(Bytes::new()))
        }

        /// Read packets written to the peer
        async fn written(client: &IoTest) -> Bytes {
            sleep(Millis(25)).await;
            client.read_any()
        }

        /// STATEMENT: `QoS 1` acknowledgements follow publish send order, not numeric packet-identifier order.
        ///
        /// HOW:
        /// - Send publishes with identifiers `3` and `1`, reject a duplicate identifier, and queue reuse of `3`.
        /// - Send a `QoS 0` publish and acknowledge the `QoS 1` publishes in their send order.
        /// - Assert successful futures, identifier reuse, restored credit, and an open sink.
        #[ntex::test]
        async fn test_ack_in_order() {
            let (_client, _io, shared, sink) = setup(2);
            let send = |packet_id| {
                Box::pin(
                    sink.publish("a")
                        .packet_id(packet_id)
                        .send_at_least_once(Bytes::new()),
                )
            };

            let mut a = send(3);
            assert!(is_pending(&mut a).await);
            assert_eq!(send(3).await, Err(SendPacketError::PacketIdInUse(id(3))));
            let mut b = send(1);
            let mut c = send(3);
            for f in [&mut a, &mut b, &mut c] {
                assert!(is_pending(f).await);
            }

            sink.publish("a")
                .send_at_most_once(Bytes::new())
                .await
                .unwrap();

            // FIFO follows send order, not packet id, and permits id reuse.
            assert_eq!(shared.pkt_ack(Ack::Publish(id(3))), Ok(()));
            assert_eq!(a.await, Ok(()));
            assert!(is_pending(&mut b).await);
            assert!(is_pending(&mut c).await);
            assert_eq!(sink.credit(), 0);

            assert_eq!(shared.pkt_ack(Ack::Publish(id(1))), Ok(()));
            assert_eq!(b.await, Ok(()));
            assert_eq!(shared.pkt_ack(Ack::Publish(id(3))), Ok(()));
            assert_eq!(c.await, Ok(()));
            assert_eq!(sink.credit(), 2);
            assert!(sink.is_open());
        }

        /// STATEMENT: An out-of-order `QoS 1` acknowledgement closes the sink and cancels pending sends.
        ///
        /// HOW:
        /// - Start two publishes and a credit waiter, optionally dropping the first send future.
        /// - Acknowledge the second publish before the first and assert a protocol violation.
        /// - Assert the sink closes and all remaining send futures report `SendPacketError::Disconnected`.
        #[ntex::test]
        async fn test_ack_out_of_order() {
            for drop_first in [false, true] {
                let (_client, _io, shared, sink) = setup(2);
                let mut a = send(&sink);
                let mut b = send(&sink);
                let mut c = send(&sink);
                for f in [&mut a, &mut b, &mut c] {
                    assert!(is_pending(f).await);
                }
                let a = if drop_first {
                    drop(a);
                    None
                } else {
                    Some(a)
                };

                assert_eq!(
                    shared.pkt_ack(Ack::Publish(id(2))),
                    Err(MqttProtocolError::generic_violation(
                        "Received PUBACK out of order"
                    ))
                );
                assert!(!sink.is_open());
                if let Some(a) = a {
                    assert_eq!(a.await, Err(SendPacketError::Disconnected));
                }
                for f in [b, c] {
                    assert_eq!(f.await, Err(SendPacketError::Disconnected));
                }
            }
        }

        /// STATEMENT: A later `QoS 1` acknowledgement may arrive before completion of an earlier `QoS 2` release.
        ///
        /// HOW:
        /// - Receive a `QoS 2` publish acknowledgement, send a `QoS 1` publish, and begin the release.
        /// - Inspect the encoded packets and acknowledge the `QoS 1` publish while the release remains pending.
        /// - Complete the release and assert restored credit and an open sink.
        #[ntex::test]
        async fn test_ack_qos2_interleaved() {
            let (client, _io, shared, sink) = setup(16);

            let mut a = Box::pin(sink.publish("a").send_exactly_once(Bytes::new()));
            assert!(is_pending(&mut a).await);
            assert_eq!(shared.pkt_ack(Ack::Receive(id(1))), Ok(()));
            let received = a.await.unwrap();

            let mut b = send(&sink);
            assert!(is_pending(&mut b).await);
            let mut rel = Box::pin(received.release());
            assert!(is_pending(&mut rel).await);
            assert_eq!(
                written(&client).await,
                Bytes::from_static(
                    b"\x34\x05\x00\x01a\x00\x01\x32\x05\x00\x01a\x00\x02\x62\x02\x00\x01"
                )
            );

            assert_eq!(shared.pkt_ack(Ack::Publish(id(2))), Ok(()));
            assert_eq!(b.await, Ok(()));
            assert!(is_pending(&mut rel).await);
            assert_eq!(shared.pkt_ack(Ack::Complete(id(1))), Ok(()));
            assert_eq!(rel.await, Ok(()));
            assert_eq!(sink.credit(), 16);
            assert!(sink.is_open());
        }

        /// STATEMENT: A subscription acknowledgement may arrive after the acknowledgement of a later publish.
        ///
        /// HOW:
        /// - Send a subscription followed by a `QoS 1` publish.
        /// - Deliver the publish acknowledgement first, then the subscription acknowledgement.
        /// - Assert both sends succeed, credit is restored, and the connection remains open.
        #[ntex::test]
        async fn test_suback_after_puback() {
            let (_client, _io, shared, sink) = setup(16);

            let mut sub = Box::pin(
                sink.subscribe()
                    .topic_filter("a".into(), QoS::AtMostOnce)
                    .send(),
            );
            assert!(is_pending(&mut sub).await);
            let mut a = send(&sink);
            assert!(is_pending(&mut a).await);

            assert_eq!(shared.pkt_ack(Ack::Publish(id(2))), Ok(()));
            assert_eq!(a.await, Ok(()));
            let ack = Ack::Subscribe {
                packet_id: id(1),
                status: vec![codec::SubscribeReturnCode::Success(QoS::AtMostOnce)],
            };
            assert_eq!(shared.pkt_ack(ack), Ok(()));
            assert!(sub.await.is_ok());
            assert_eq!(sink.credit(), 16);
            assert!(sink.is_open());
        }

        /// STATEMENT: An acknowledgement for an identifier not in flight is a connection-closing protocol error.
        ///
        /// HOW:
        /// - Inject an acknowledgement with no sends, with a different identifier in flight, and after a completed send.
        /// - Assert unknown-identifier errors and a closed sink in all three scenarios.
        /// - Assert that the unrelated in-flight send is cancelled with `SendPacketError::Disconnected`.
        #[ntex::test]
        async fn test_ack_unknown_id() {
            let err = Err(MqttProtocolError::unknown_packet_id());

            // nothing in flight
            let (_client, _io, shared, sink) = setup(16);
            assert_eq!(shared.pkt_ack(Ack::Publish(id(1))), err);
            assert!(!sink.is_open());

            // other packet id in flight
            let (_client, _io, shared, sink) = setup(16);
            let mut a = send(&sink);
            assert!(is_pending(&mut a).await);
            assert_eq!(shared.pkt_ack(Ack::Publish(id(2))), err);
            assert!(!sink.is_open());
            assert_eq!(a.await, Err(SendPacketError::Disconnected));

            // second ack of the same packet id
            let (_client, _io, shared, sink) = setup(16);
            let mut a = send(&sink);
            assert!(is_pending(&mut a).await);
            assert_eq!(shared.pkt_ack(Ack::Publish(id(1))), Ok(()));
            assert_eq!(a.await, Ok(()));
            assert_eq!(shared.pkt_ack(Ack::Publish(id(1))), err);
            assert!(!sink.is_open());
        }

        /// STATEMENT: Nonblocking publish callbacks report valid acknowledgements and cancel remaining publishes on an ordering error.
        ///
        /// HOW:
        /// - Install a recording callback and send three nonblocking publishes.
        /// - Acknowledge the first publish, then inject an out-of-order acknowledgement for the third.
        /// - Assert the first callback reports success, the sink closes, and the other identifiers each report disconnection once.
        #[ntex::test]
        async fn test_ack_cb_out_of_order() {
            use std::cell::RefCell;

            let (_client, _io, shared, sink) = setup(3);
            let calls = Rc::new(RefCell::new(Vec::new()));
            let calls2 = calls.clone();
            sink.publish_ack_cb(move |idx, disconnected| {
                calls2.borrow_mut().push((idx.get(), disconnected));
            });

            for _ in 0..3 {
                sink.publish("a")
                    .send_at_least_once_no_block(Bytes::new())
                    .unwrap();
            }
            assert_eq!(sink.credit(), 0);
            assert_eq!(shared.pkt_ack(Ack::Publish(id(1))), Ok(()));
            assert_eq!(sink.credit(), 1);
            assert_eq!(*calls.borrow(), [(1, false)]);
            assert_eq!(
                shared.pkt_ack(Ack::Publish(id(3))),
                Err(MqttProtocolError::generic_violation(
                    "Received PUBACK out of order"
                ))
            );
            assert!(!sink.is_open());
            sink.close();
            let mut calls = calls.borrow_mut();
            assert_eq!(calls[0], (1, false));
            calls[1..].sort_unstable();
            assert_eq!(*calls, [(1, false), (2, true), (3, true)]);
        }
    }

    /// STATEMENT: A closed client sink rejects new sends and reports no readiness.
    ///
    /// HOW:
    /// - Gracefully and forcibly close separate sinks, then attempt every publish and subscription send mode.
    /// - Assert `Disconnected`, false readiness, and cancellation of the streaming header notification.
    #[ntex::test]
    async fn test_closed_sink_operations() {
        for force in [false, true] {
            let (_client, _io, _shared, sink) = setup(16);
            if force {
                sink.force_close();
            } else {
                sink.close();
            }
            assert!(!sink.is_ready());
            assert!(!sink.ready().await);
            let disconnected = Err(SendPacketError::Disconnected);
            assert_eq!(
                sink.publish("a").send_at_most_once(Bytes::new()).await,
                disconnected
            );
            assert_eq!(
                sink.publish("a").send_at_least_once(Bytes::new()).await,
                disconnected
            );
            assert_eq!(
                sink.publish("a").send_at_least_once_no_block(Bytes::new()),
                disconnected
            );
            assert_eq!(
                sink.publish("a")
                    .send_exactly_once(Bytes::new())
                    .await
                    .map(|_| ()),
                disconnected
            );
            assert_eq!(
                sink.publish("a").stream_at_most_once(1).await.map(|_| ()),
                disconnected
            );
            let (send, payload) = sink.publish("a").stream_at_least_once(1);
            assert_eq!(send.await, disconnected);
            assert_eq!(
                payload.send(Bytes::from_static(b"x")).await,
                Err(SendPacketError::StreamingCancelled)
            );
            assert_eq!(
                sink.subscribe()
                    .topic_filter("a".into(), QoS::AtMostOnce)
                    .send()
                    .await
                    .map(|_| ()),
                disconnected
            );
            assert_eq!(
                sink.unsubscribe().topic_filter("a".into()).send().await,
                disconnected
            );
        }
    }

    /// STATEMENT: Closure cancels all acknowledged sends waiting for initial credit.
    ///
    /// HOW:
    /// - Poll buffered and streaming publishes, a subscription, and an unsubscription on a zero-credit sink.
    /// - Force-close the sink and assert each pending send returns `Disconnected`.
    #[ntex::test]
    async fn test_credit_waiters_disconnect() {
        let (_client, _io, _shared, sink) = setup(0);
        let mut qos1 = pin!(sink.publish("a").send_at_least_once(Bytes::new()));
        let mut qos2 = pin!(sink.publish("a").send_exactly_once(Bytes::new()));
        let (send, _payload) = sink.publish("a").stream_at_least_once(1);
        let mut send = pin!(send);
        let mut subscribe = pin!(
            sink.subscribe()
                .topic_filter("a".into(), QoS::AtMostOnce)
                .send()
        );
        let mut unsubscribe = pin!(sink.unsubscribe().topic_filter("a".into()).send());
        assert!(is_pending(&mut qos1).await);
        assert!(is_pending(&mut qos2).await);
        assert!(is_pending(&mut send).await);
        assert!(is_pending(&mut subscribe).await);
        assert!(is_pending(&mut unsubscribe).await);
        sink.force_close();
        assert_eq!(qos1.await, Err(SendPacketError::Disconnected));
        assert_eq!(qos2.await.map(|_| ()), Err(SendPacketError::Disconnected));
        assert_eq!(send.await, Err(SendPacketError::Disconnected));
        assert_eq!(subscribe.await, Err(SendPacketError::Disconnected));
        assert_eq!(unsubscribe.await, Err(SendPacketError::Disconnected));
    }

    /// STATEMENT: Publish flags and size estimates describe the encoded publication.
    ///
    /// HOW:
    /// - Send a retained duplicate `QoS 1` publication with an explicit identifier and decode it at the peer.
    /// - Compare flags, payload, identifier, and remaining length with the builder estimate, then acknowledge it.
    /// - Clear `dup` on a second retained `QoS 0` send and verify its decoded flags and size.
    #[ntex::test]
    async fn test_publish_builder_wire_flags() {
        let (client, _io, shared, sink) = setup(4);
        let peer = Io::new(client, SharedCfg::new("peer"));
        let codec = codec::Codec::default();
        let builder = sink.publish("a/b").packet_id(29).dup(true).retain();
        let size = builder.size(4) + 2;
        let mut send = pin!(builder.send_at_least_once(Bytes::from_static(b"data")));
        assert!(is_pending(&mut send).await);
        let received = timeout(Millis(2000), peer.recv(&codec))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let codec::Decoded::Publish(packet, payload, actual_size, _) = received else {
            panic!("expected publication")
        };
        assert_eq!(
            (packet.dup, packet.retain, packet.qos, packet.packet_id),
            (true, true, QoS::AtLeastOnce, Some(id(29)))
        );
        assert_eq!(packet.topic, "a/b");
        assert_eq!(payload, Bytes::from_static(b"data"));
        assert_eq!(actual_size, size);
        shared.pkt_ack(Ack::Publish(id(29))).unwrap();
        assert_eq!(send.await, Ok(()));

        let builder = sink.publish("c").dup(true).dup(false).retain();
        let size = builder.size(1);
        builder
            .send_at_most_once(Bytes::from_static(b"z"))
            .await
            .unwrap();
        let received = timeout(Millis(2000), peer.recv(&codec))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let codec::Decoded::Publish(packet, payload, actual_size, _) = received else {
            panic!("expected publication")
        };
        assert!(!packet.dup);
        assert!(packet.retain);
        assert_eq!(packet.qos, QoS::AtMostOnce);
        assert_eq!(payload, Bytes::from_static(b"z"));
        assert_eq!(actual_size, size);
    }

    /// STATEMENT: Subscription builders preserve explicit identifiers, filters, and encoded size while preventing identifier reuse.
    ///
    /// HOW:
    /// - Decode a multi-filter subscription and unsubscription and compare each packet and remaining length with its builder.
    /// - Attempt to reuse the pending subscription identifier from both request types and assert `PacketIdInUse`.
    /// - Deliver matching acknowledgements and verify results and restored send credit.
    #[ntex::test]
    async fn test_subscription_builders_on_wire() {
        let (client, _io, shared, sink) = setup(4);
        let peer = Io::new(client, SharedCfg::new("peer"));
        let codec = codec::Codec::default();
        let filters = vec![
            (ByteString::from_static("a/+"), QoS::AtLeastOnce),
            (ByteString::from_static("b/#"), QoS::ExactlyOnce),
        ];
        let builder = sink
            .subscribe()
            .packet_id(41)
            .topic_filter(filters[0].0.clone(), filters[0].1)
            .topic_filter(filters[1].0.clone(), filters[1].1);
        let size = builder.size();
        let mut send = pin!(builder.send());
        assert!(is_pending(&mut send).await);
        assert_eq!(
            timeout(Millis(2000), peer.recv(&codec))
                .await
                .unwrap()
                .unwrap(),
            Some(codec::Decoded::Packet(
                codec::Packet::Subscribe {
                    packet_id: id(41),
                    topic_filters: filters.clone()
                },
                size
            ))
        );
        let collision = Err(SendPacketError::PacketIdInUse(id(41)));
        assert_eq!(
            sink.subscribe()
                .packet_id(41)
                .topic_filter("c".into(), QoS::AtMostOnce)
                .send()
                .await
                .map(|_| ()),
            collision
        );
        assert_eq!(
            sink.unsubscribe()
                .packet_id(41)
                .topic_filter("c".into())
                .send()
                .await,
            collision
        );
        let status = vec![
            codec::SubscribeReturnCode::Success(QoS::AtLeastOnce),
            codec::SubscribeReturnCode::Failure,
        ];
        shared
            .pkt_ack(Ack::Subscribe {
                packet_id: id(41),
                status: status.clone(),
            })
            .unwrap();
        assert_eq!(send.await, Ok(status));

        let filters = filters
            .into_iter()
            .map(|(topic, _)| topic)
            .collect::<Vec<_>>();
        let builder = sink
            .unsubscribe()
            .packet_id(42)
            .topic_filter(filters[0].clone())
            .topic_filter(filters[1].clone());
        let size = builder.size();
        let mut send = pin!(builder.send());
        assert!(is_pending(&mut send).await);
        assert_eq!(
            timeout(Millis(2000), peer.recv(&codec))
                .await
                .unwrap()
                .unwrap(),
            Some(codec::Decoded::Packet(
                codec::Packet::Unsubscribe {
                    packet_id: id(42),
                    topic_filters: filters
                },
                size
            ))
        );
        shared.pkt_ack(Ack::Unsubscribe(id(42))).unwrap();
        assert_eq!(send.await, Ok(()));
        assert_eq!(sink.credit(), 4);
    }

    /// STATEMENT: Locally rejected subscription packets do not consume in-flight credit.
    ///
    /// HOW:
    /// - Send a subscription and unsubscription containing an invalid `a/#/b` filter.
    /// - Assert `MalformedPacket`, an open connection, and unchanged send credit after each rejection.
    #[ntex::test]
    async fn test_subscription_encode_errors_restore_credit() {
        let mut credits = Vec::new();
        for subscribe in [true, false] {
            let (_client, _io, _shared, sink) = setup(4);
            let result = if subscribe {
                sink.subscribe()
                    .topic_filter("a/#/b".into(), QoS::AtMostOnce)
                    .send()
                    .await
                    .map(|_| ())
            } else {
                sink.unsubscribe().topic_filter("a/#/b".into()).send().await
            };
            assert_eq!(
                result,
                Err(SendPacketError::Encode(EncodeError::MalformedPacket))
            );
            assert!(sink.is_open());
            credits.push((subscribe, sink.credit()));
        }
        assert_eq!(credits, [(true, 4), (false, 4)]);
    }

    /// STATEMENT: Nonblocking sends reject invalid publications and occupied identifiers without consuming additional credit.
    ///
    /// HOW:
    /// - Reject a wildcard publication and an oversized publication, then send a valid publication using the same identifier.
    /// - Reject identifier reuse, acknowledge the valid send, and verify callback delivery and restored credit.
    #[ntex::test]
    async fn test_nonblocking_publish_errors() {
        let (_client, _io, shared, sink) = setup(4);
        let called = Rc::new(Cell::new(None));
        let called2 = called.clone();
        sink.publish_ack_cb(move |id, cancelled| called2.set(Some((id, cancelled))));
        assert_eq!(
            sink.publish("+")
                .packet_id(7)
                .send_at_least_once_no_block(Bytes::new()),
            Err(SendPacketError::Encode(EncodeError::MalformedPacket))
        );
        shared.codec.set_max_outbound_size(3);
        assert_eq!(
            sink.publish("a")
                .packet_id(7)
                .send_at_least_once_no_block(Bytes::new()),
            Err(SendPacketError::Encode(EncodeError::OverMaxPacketSize))
        );
        assert_eq!(sink.credit(), 4);
        shared.codec.set_max_outbound_size(0);
        sink.publish("a")
            .packet_id(7)
            .send_at_least_once_no_block(Bytes::new())
            .unwrap();
        assert_eq!(
            sink.publish("a")
                .packet_id(7)
                .send_at_least_once_no_block(Bytes::new()),
            Err(SendPacketError::PacketIdInUse(id(7)))
        );
        assert_eq!(sink.credit(), 3);
        shared.pkt_ack(Ack::Publish(id(7))).unwrap();
        assert_eq!(called.get(), Some((id(7), false)));
        assert_eq!(sink.credit(), 4);
    }

    /// STATEMENT: An oversized streaming chunk aborts the connection and cancels pending acknowledgements.
    ///
    /// HOW:
    /// - Start a buffered acknowledged send and a one-byte stream, then send two payload bytes.
    /// - Assert `OverPublishSize`, a closed sink, and `Disconnected` for the pending acknowledged send.
    #[ntex::test]
    async fn test_streaming_overflow_closes_connection() {
        let (_client, _io, _shared, sink) = setup(4);
        let mut pending = pin!(sink.publish("a").send_at_least_once(Bytes::new()));
        assert!(is_pending(&mut pending).await);
        let stream = sink.publish("b").stream_at_most_once(1).await.unwrap();
        assert_eq!(
            stream.send(Bytes::from_static(b"xx")).await,
            Err(SendPacketError::Encode(EncodeError::OverPublishSize))
        );
        assert!(!sink.is_open());
        assert_eq!(pending.await, Err(SendPacketError::Disconnected));
    }

    /// STATEMENT: Streaming payload boundaries reject overlapping publishes and extra chunks without corrupting a completed stream.
    ///
    /// HOW:
    /// - Hold a stream open and reject a second acknowledged publish with `ExpectPayload` and unchanged credit.
    /// - Complete the stream, reject extra and zero-size payload chunks with `UnexpectedPayload`, and send another valid publication.
    /// - Assert that the peer receives exactly the accepted publications and payload.
    #[ntex::test]
    async fn test_streaming_payload_boundaries() {
        let (client, _io, shared, sink) = setup(4);
        let stream = sink.publish("a").stream_at_most_once(1).await.unwrap();
        assert_eq!(
            sink.publish("b").send_at_least_once(Bytes::new()).await,
            Err(SendPacketError::Encode(EncodeError::ExpectPayload))
        );
        assert_eq!(sink.credit(), 4);
        stream.send(Bytes::from_static(b"x")).await.unwrap();
        assert_eq!(
            stream.send(Bytes::from_static(b"y")).await,
            Err(SendPacketError::Encode(EncodeError::UnexpectedPayload))
        );
        let zero = sink.publish("b").stream_at_most_once(0).await.unwrap();
        assert_eq!(
            zero.send(Bytes::new()).await,
            Err(SendPacketError::Encode(EncodeError::UnexpectedPayload))
        );
        assert!(!shared.is_streaming());
        assert!(sink.is_open());
        sink.publish("c")
            .send_at_most_once(Bytes::new())
            .await
            .unwrap();
        sleep(Millis(50)).await;
        assert_eq!(
            client.read_any(),
            b"\x30\x04\x00\x01ax\x30\x03\x00\x01b\x30\x03\x00\x01c".as_ref()
        );
    }

    /// STATEMENT: Dropping an unpolled streaming send cancels its payload sender without closing the sink.
    ///
    /// HOW:
    /// - Create a streaming send, drop its send future before encoding, and attempt a payload chunk.
    /// - Assert `StreamingCancelled`, no active stream, full credit, and an open sink.
    #[ntex::test]
    async fn test_cancelled_stream_payload_sender() {
        let (_client, _io, shared, sink) = setup(4);
        let (send, payload) = sink.publish("a").stream_at_least_once(1);
        drop(send);
        assert_eq!(
            payload.send(Bytes::from_static(b"x")).await,
            Err(SendPacketError::StreamingCancelled)
        );
        assert!(!shared.is_streaming());
        assert_eq!(sink.credit(), 4);
        assert!(sink.is_open());
    }

    /// STATEMENT: A stream whose header is rejected cancels its payload sender and does not affect another stream.
    ///
    /// HOW:
    /// - Reject one `QoS 1` stream for its wildcard topic, and another because a `QoS 0` stream is open.
    /// - Send a chunk through both rejected senders, assert `StreamingCancelled`, and drop them.
    /// - Complete the open stream and assert the peer received only that publish.
    #[ntex::test]
    async fn test_rejected_stream_header_cancels_payload() {
        let (client, _io, _shared, sink) = setup(4);
        let (send, malformed) = sink.publish("a/+").stream_at_least_once(1);
        assert_eq!(
            send.await,
            Err(SendPacketError::Encode(EncodeError::MalformedPacket))
        );
        let stream = sink.publish("a").stream_at_most_once(2).await.unwrap();
        let (send, overlapping) = sink.publish("b").stream_at_least_once(1);
        assert_eq!(
            send.await,
            Err(SendPacketError::Encode(EncodeError::ExpectPayload))
        );

        for rejected in [malformed, overlapping] {
            assert_eq!(
                rejected.send(Bytes::from_static(b"x")).await,
                Err(SendPacketError::StreamingCancelled)
            );
        }
        assert!(sink.is_open());
        stream.send(Bytes::from_static(b"ab")).await.unwrap();
        sleep(Millis(50)).await;
        assert_eq!(client.read_any(), b"0\x05\0\x01aab".as_ref());
    }

    /// STATEMENT: Dropping a payload sender after its header is encoded closes the connection, even if no chunk was sent.
    ///
    /// HOW:
    /// - Poll a `QoS 1` stream to encode its header, without a chunk or with one already waiting for the header.
    /// - Poll a `QoS 0` publish until it waits for the stream, then drop the chunk and the payload sender.
    /// - Assert the sink is closed and both sends fail with `Disconnected`.
    #[ntex::test]
    async fn test_stream_dropped_after_header() {
        for with_chunk in [false, true] {
            let (_client, _io, _shared, sink) = setup(4);
            let (send, stream) = sink.publish("a").stream_at_least_once(1);
            let mut send = pin!(send);
            let mut chunk = with_chunk.then(|| Box::pin(stream.send(Bytes::from_static(b"x"))));
            if let Some(chunk) = &mut chunk {
                assert!(is_pending(chunk).await);
            }
            assert!(is_pending(&mut send).await);
            let mut publish = pin!(sink.publish("b").send_at_most_once(Bytes::new()));
            assert!(is_pending(&mut publish).await);

            drop(chunk);
            assert!(sink.is_open());
            drop(stream);
            assert!(!sink.is_open());
            assert_eq!(
                timeout(Millis(1000), publish).await.unwrap(),
                Err(SendPacketError::Disconnected)
            );
            assert_eq!(send.await, Err(SendPacketError::Disconnected));
        }
    }

    /// STATEMENT: A chunk dropped after the header is encoded, but before it is queued, can be sent again.
    ///
    /// HOW:
    /// - Poll a chunk until it waits for its `QoS 1` header, encode the header, and drop the chunk.
    /// - Send the chunk again and assert the stream completes and the sink stays open after the sender is dropped.
    #[ntex::test]
    async fn test_dropped_chunk_is_sent_again() {
        let (_client, _io, shared, sink) = setup(4);
        let (send, stream) = sink.publish("a").stream_at_least_once(1);
        let mut send = pin!(send);
        let mut chunk = Box::pin(stream.send(Bytes::from_static(b"x")));
        assert!(is_pending(&mut chunk).await);
        assert!(is_pending(&mut send).await);
        drop(chunk);

        assert_eq!(stream.send(Bytes::from_static(b"x")).await, Ok(()));
        assert!(!shared.is_streaming());
        drop(stream);
        assert!(sink.is_open());
    }

    /// STATEMENT: A chunk left over from a completed stream is not written to the next stream.
    ///
    /// HOW:
    /// - Block writes and poll two chunks of a one-byte `QoS 0` stream until both wait.
    /// - Unblock writes, complete the stream with the first chunk, and open another stream.
    /// - Assert the second chunk returns `UnexpectedPayload` and the new stream still accepts its payload.
    #[ntex::test]
    async fn test_leftover_chunk_does_not_reach_next_stream() {
        let (client, io, shared, sink) = setup(4);
        let first = sink.publish("a").stream_at_most_once(1).await.unwrap();
        block_writes(&client, &io);
        let mut chunk = pin!(first.send(Bytes::from_static(b"1")));
        let mut leftover = pin!(first.send(Bytes::from_static(b"2")));
        assert!(is_pending(&mut chunk).await);
        assert!(is_pending(&mut leftover).await);
        unblock_writes(&client, &io).await;
        assert_eq!(chunk.await, Ok(()));

        let next = sink.publish("b").stream_at_most_once(1).await.unwrap();
        assert_eq!(
            leftover.await,
            Err(SendPacketError::Encode(EncodeError::UnexpectedPayload))
        );
        assert!(shared.is_streaming());
        assert_eq!(next.send(Bytes::from_static(b"3")).await, Ok(()));
        assert!(!shared.is_streaming());
        assert!(sink.is_open());
    }

    /// STATEMENT: Dropping the sender of a zero-size payload does not affect a later stream.
    ///
    /// HOW:
    /// - Start zero-size `QoS 0` and `QoS 1` streams and assert a chunk for each returns `UnexpectedPayload`.
    /// - Open a later stream, drop both zero-size senders, and assert the sink stays open.
    /// - Complete the later stream.
    #[ntex::test]
    async fn test_zero_size_stream_dropped_during_later_stream() {
        let (_client, _io, shared, sink) = setup(4);
        let most_once = sink.publish("a").stream_at_most_once(0).await.unwrap();
        let (send, least_once) = sink.publish("a").stream_at_least_once(0);
        let mut send = pin!(send);
        assert!(is_pending(&mut send).await);
        for zero in [&most_once, &least_once] {
            assert_eq!(
                zero.send(Bytes::new()).await,
                Err(SendPacketError::Encode(EncodeError::UnexpectedPayload))
            );
        }

        let stream = sink.publish("b").stream_at_most_once(2).await.unwrap();
        drop(most_once);
        assert!(sink.is_open());
        drop(least_once);
        assert!(sink.is_open());
        assert_eq!(stream.send(Bytes::from_static(b"ab")).await, Ok(()));
        assert!(!shared.is_streaming());
    }

    /// STATEMENT: Closing a backpressured sink cancels sends without encoding new packets.
    ///
    /// HOW:
    /// - Fill the blocked transport and poll a publication, subscription, and unsubscription until pending.
    /// - Force-close the sink and assert `Disconnected` for all three sends and false readiness.
    /// - Assert that the pending sends add nothing to the write buffer, and that it stays empty
    ///   after the close discards it.
    #[ntex::test]
    async fn test_backpressured_sends_disconnect() {
        let (client, io, _shared, sink) = setup(4);
        block_writes(&client, &io);
        let written = io.with_write_dst(|buf| buf.len());
        let mut publish = pin!(sink.publish("a").send_at_least_once(Bytes::new()));
        let mut subscribe = pin!(
            sink.subscribe()
                .topic_filter("a".into(), QoS::AtMostOnce)
                .send()
        );
        let mut unsubscribe = pin!(sink.unsubscribe().topic_filter("a".into()).send());
        assert!(is_pending(&mut publish).await);
        assert!(is_pending(&mut subscribe).await);
        assert!(is_pending(&mut unsubscribe).await);
        // queued sends reserve credit
        assert_eq!(sink.credit(), 1);
        assert_eq!(io.with_write_dst(|buf| buf.len()), written);
        sink.force_close();
        assert_eq!(publish.await, Err(SendPacketError::Disconnected));
        assert_eq!(subscribe.await, Err(SendPacketError::Disconnected));
        assert_eq!(unsubscribe.await, Err(SendPacketError::Disconnected));
        assert!(!sink.ready().await);
        assert_eq!(io.with_write_dst(|buf| buf.len()), 0);
    }
}
