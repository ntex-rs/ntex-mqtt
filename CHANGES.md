# Changes

## [10.1.0] - 2027-01-01

* v3, v5: Fix a stalled streamed publish keeping the connection open forever. A part
  of the packet received together with a keep-alive or frame-read timer expiry
  disabled both timeouts, it is now delivered and the timeout applies

* v3, v5: Fix `StreamingPayload` of a failed or zero-size publish affecting another
  stream. Its chunk could be written to the other publish, or dropping it closed the
  connection

* v3, v5: Close the connection if `StreamingPayload` is dropped after the `QoS 1`
  header is sent but before the first chunk. The publish stayed incomplete, later
  publishes failed or waited forever

* v5: Fix lost send credit if the reason string or user properties set on
  `PublishReceived` are invalid. `PublishRelease` is now sent without them,
  `release()` still returns the error [MQTT-4.3.3-4]

* v3, v5: Fix `set_min_chunk_size(0)`. Payload chunks after the first one are now
  processed as they arrive, previously the rest of the payload was buffered in full

* v3: Client payload readers get the error that stopped the connection instead of
  `Disconnected`. A control service that waits for a payload reader on `Stop` no
  longer hangs

* v5: Client accepts topic aliases up to the `topic_alias_max` it sends in `CONNECT`,
  the limit was always 16. The default is 0, set `topic_alias_max` if the server
  uses topic aliases [MQTT-3.3.2-10]

* v5: `MqttSink` does not exceed the peer's `topic_alias_max`, the peer closed the
  connection. A larger alias is removed if the topic is present, otherwise sending
  fails with the new `EncodeError::OverMaxTopicAlias` [MQTT-3.3.2-9, MQTT-3.3.2-11]

* v5: Sending a publish with an empty topic and an alias that is not set on this
  connection fails with the new `EncodeError::UnknownTopicAlias`. Previously it was
  sent and the peer closed the connection

* v5: `DISCONNECT` for an unknown topic alias uses `0x82` (protocol error), previously
  it was `0x94` (MQTT 5.0, 3.3.4)

* v3, v5: Packets received before the connection closed are no longer dropped if reading
  is paused, for example by `set_max_queue`. The service has the io shutdown timeout to
  become ready for each of them. Publishes are handled according to
  `set_handle_qos_after_disconnect`

* v3, v5: Running handlers are no longer cancelled as soon as the connection closes,
  they can finish until `Control::Stop` is handled. Broken since 9.1.0

* v3, v5: Publish handlers allowed by `set_handle_qos_after_disconnect` are no longer
  cancelled after `Control::Stop`, they can run without a time limit. A publish with an
  incomplete payload is still cancelled

* v3, v5: Fix a connection that never stops if the `Control::WrBackpressure` handler does
  not complete. The handler is cancelled after the io shutdown timeout and `Control::Stop`
  is delivered

* v3, v5: Set the io close reason for timeouts, protocol and service errors, failed
  handshakes and a received `DISCONNECT`

* v5: Server rejects a will above its `max_qos` (`AtLeastOnce` by default), or a retained
  will if `retain_available` is `false`, previously the connection was accepted
  [MQTT-3.2.2-12, MQTT-3.2.2-13]

* v3, v5: Fix server sink sends and `ready()` waiting forever if the handshake or
  service creation fails, or the connection future is dropped. They now fail

* v3, v5: Fix client sink sends and `ready()` waiting forever if the client is dropped,
  before or after it is started, or `into_inner()` is called. They now fail

* v5: Client publishes above the server's `max_qos`, or retained if `retain_available`
  is `false`, fail with the new `EncodeError::QosNotSupported` or `RetainNotSupported`,
  previously the server closed the connection [MQTT-3.2.2-11, MQTT-3.2.2-14]

* v3, v5: Fix `set_max_send(0)`, `QoS 1` and `QoS 2` publishes waited forever. `0` now
  disables the limit, for v5 the peer's receive maximum still applies

* v5: Client applies `set_max_send()`, previously only the server's receive maximum was
  used. If it is not set, nothing changes

* v3, v5: Generated packet ids skip the ones in flight. Sends failed with
  `PacketIdInUse` if an id was still in use after the ids wrapped at 65535, or was set
  with `packet_id()`

* v5: `Router` and `ClientRouter` reuse the matched route of a topic alias, previously it
  was stored but never used. Topics longer than 23 bytes no longer keep their read
  buffer in memory

* `Decoded::Publish` holds a `Box<Publish>` in v3 and v5, code that builds it or moves the
  packet out of it must be updated. Incoming publishes are processed faster, and one
  waiting in a handler uses about 30% less memory in v5 and 12% less in v3

* v3, v5: Fix an overflow panic in debug builds if more than 65535 publishes are handled
  at once on a connection without limits

* v3, v5: Server answers `PINGREQ` while another protocol message is being handled. A slow
  subscribe handler delayed `PINGRESP`, and the client could close the connection. The
  protocol service can now be called with `Ping` while it handles another message

* v5: Server ignores `PINGREQ` received after `DISCONNECT`

* v3, v5: A received `DISCONNECT` is handled before `Control::Stop` and its handler is not
  cancelled, it could be cancelled, skipped or delivered after `Control::Stop`. If the
  message waits for other handlers longer than the io shutdown timeout, they are cancelled.
  Packets after `DISCONNECT` are ignored [MQTT-3.14.4-1]

* v3, v5: Limit memory used by responses that wait for an outgoing streamed publish to
  complete. Reading pauses once they reach `IoConfig::set_write_backpressure()`

* v3: Server does not close idle clients that disable keep-alive (`0`), previously they were
  closed after 30 seconds. Use `IoConfig::set_keepalive_timeout()` or
  `ConnectAck::idle_timeout()` to limit them

* v3, v5: Stop a paused connection after the peer closed, it could stay open forever.
  The service has `IoConfig::set_read_closed_timeout()` (15 seconds by default) to become
  ready, then unread packets are dropped, except for `DISCONNECT` [MQTT-3.14.4-3]

* v3, v5: A `QoS 2` publish sent again without DUP is acked by `PUBREC` and is not delivered
  twice. Previously the v3 client closed the connection and the v5 client answered `0x91`,
  servers did so only while the first copy was being handled [MQTT-4.3.3-2, MQTT-4.3.3-10]

* v3, v5: Client frees the connection state as soon as the connection closes, it was kept
  until the end of the keep-alive interval

* v5: `DISCONNECT` for an invalid packet uses `0x81` (malformed packet), `0x82` (protocol
  error) or `0x94` (topic alias `0`), previously it was `0x83`. Adds
  `DecodeError::ProtocolError` and `DecodeError::InvalidTopicAlias`

* v5: Client closes the connection if `CONNACK` reports a session after a clean start, or
  does not assign a client id when the client sent an empty one, or if the number of reason
  codes in `SUBACK` or `UNSUBACK` differs from the number of topic filters. Previously these
  were accepted [MQTT-3.2.2-4, MQTT-3.2.2-16, MQTT-3.8.4-6, MQTT-3.11.3-2]

* v3: Client closes the connection if `CONNACK` reports a session after a clean session
  request, or if the number of return codes in `SUBACK` differs from the number of topic
  filters. Previously these were accepted [MQTT-3.2.2-1, MQTT-3.8.4-6]

* v3: `MqttServiceConfig::set_max_size()`, `ConnectAck::max_packet_size()` and
  `Codec::set_max_size()` limit only inbound packets. They also limited outgoing publishes,
  so sending more than 256 KB failed by default. Adds `Codec::set_max_outbound_size()` for
  code that uses the codec directly

* v5: Server does not send `response_info` in `CONNACK` unless the client requested it
  [MQTT-3.1.2-28]

* v5: Server does not send `auth_method` and `auth_data` in `CONNACK` if the client did not
  send an authentication method [MQTT-4.12.0-6]

* v5: Client reports that the `AUTH` exchange is not supported if the server sends `AUTH`
  before `CONNACK`, the error was about a missing `CONNACK`

* v5: Client publishes with `subscription_ids` fail with `EncodeError::MalformedPacket`,
  previously the server closed the connection [MQTT-3.3.4-6]

* v3, v5: Add `ClientRouter::start_with_control()`, the control service gets the reason the
  connection stopped

* v3, v5: Do not log "Control service is not configured" for every connection that uses the
  default control service

* Deprecate `MqttServiceConfig::set_max_send_size()`, it has no effect. Use
  `IoConfig::set_write_backpressure()`

* v5: Successful `PUBACK`, `PUBREC`, `PUBREL` and `PUBCOMP` without properties are encoded in
  4 bytes instead of 6, the reason code and property length are omitted

* v3, v5: Keep the keep-alive timer registered while a packet is handled, previously it
  was removed and registered again for every packet

* v5: `DISCONNECT` returned by a protocol handler is sent before the connection closes, it was
  always dropped. The client does not send it if the server already sent one

* v3, v5: `QoS 0` publishes started in the handshake service are sent after `CONNACK`, previously
  they were sent before it. Do not await them in the handshake service, it would never finish
  [MQTT-3.2.0-1]

* v5: A packet other than `DISCONNECT` returned by the control service no longer prevents the
  `DISCONNECT` of a later error

* v3, v5: The `publish_ack_cb` callback is no longer called on disconnect for a `QoS 2` publish
  whose `send_exactly_once()` future was dropped

* v5: `MqttSink::is_disconnect_recv()` of a client returns `true` after the server sends
  `DISCONNECT`

## [10.0.2] - 2026-11-17

* Decode input received together with a keep-alive or frame-read timer expiry before
  handling the timeout, a packet that arrived in time is dispatched instead of closing
  the connection with `KeepAliveTimeout`

## [10.0.1] - 2026-11-16

* Fix undefined behavior in v3/v5 `Subscribe::iter_mut()` and v5
  `Unsubscribe::iter_mut()`. The iterators no longer write through a pointer
  derived from a shared reference

## [10.0.0] - 2026-11-13

* Add `Ticket`, a per-connection arrival ticket. The v3/v5 codecs issue one to each
  incoming `QoS 1` and `QoS 2` publish in decode order. `Publish::ticket()` and
  `Publish::take_ticket()` expose it; dropping a ticket passes or skips its turn

* `Decoded::Publish` gets a fourth field `Option<Ticket>`. `Decoded` no
  longer implements `Clone`. A cloned `Codec` starts its own ticket sequence

* `Ticket` is re-exported from `ntex_util::services::ordered` (ntex-util 4.11),
  `Ticket::turn()` returns `Result<(), Canceled>`

* v3, v5: A SUBSCRIBE or UNSUBSCRIBE that fails to encode no longer keeps its packet id
  in flight, so it no longer leaks send credit or causes `PacketIdInUse` on reuse

* v3, v5: Fix `QoS 1` and `QoS 2` publish order under write backpressure. Sends wait
  in one FIFO send queue, and only the queue head waits for send credit and write
  capacity. A send keeps its credit until it is encoded

* v3: The sink uses the v5 send-credit queue: credit is reserved in waiter order,
  and queued sends count against `MqttSink::credit()`

## [9.5.0] - 2026-11-04

* Use `ReadyBinding` instead of the removed `ServiceBinding` alias, require ntex-service 5.5

* v3, v5: Router services shut down their handlers. Client publish routing waits for
  handler readiness and shuts down handlers

* Implement `bind`, `ready`, and `shutdown` forwarding manually instead of using
  `ntex_service` forwarding macros

## [9.4.0] - 2026-10-30

* InFlightService applies its limits once the last payload chunk of a streaming
  publish is received, instead of when the publish completes. A publish that
  stalls after receiving its payload no longer lets reading continue without
  limits. Add `SizedRequest::is_last_chunk()`.

## [9.3.2] - 2026-10-29

* v3, v5: Validate incoming QoS 1 PUBACKs in PUBLISH send order. An out-of-order
  PUBACK closes the connection with a protocol error. Acks of different flows
  remain independent.

## [9.3.1] - 2026-10-27

* Use optimized spawn_detached()

## [9.3.0] - 2026-10-21

* Reuse notification-invalidated readiness across MQTT packets and calls. Wire
  handshake, routing, publish, protocol-message, and connection-control services
  into the bind-time readiness graph. Custom mutable readiness must notify changes.

* Replace the in-flight limiter's once-per-call readiness flag with an independent
  inner service cache. Preserve publish-slot ordering, ack/ping progress, and the
  size-limit exception until a streaming publish's handler completes.

* Notify payload backpressure, terminal states, and receiver drops through a
  stable source shared by successive streams and every bound dispatcher.

* Require `ntex-service` 5.3, `ntex-util` 4.5, and `ntex-io` 4.5. Use the unified
  io filter-pause state to suspend read and write timeouts.

## [9.2.1] - 2026-10-07

* `InFlightService` ignores the size limit until a streaming publish completes, the
  readiness check after the last payload chunk waited for the limit held by the publish

## [9.2.0] - 2026-10-07

* `InFlightService` checks readiness of the inner service once per call, the call skips
  the check if no call entered the service since its last readiness check and the call
  did not wait for a slot

## [9.1.1] - 2026-10-05

* Suspend keep-alive and frame read timers while the filter chain pauses reads, and the
  write timeout while it pauses writes, the peer is not charged for the pause

* v5: Add `MqttServiceConfig::set_check_subs_availability()`, disabled check passes
  shared and wildcard subscriptions to the control service when `ConnectAck` reported
  them as not available, instead of closing the connection with a protocol error

## [9.1.0] - 2026-10-05

* A failed call during write backpressure stops the dispatcher, previously the stop
  waited until the peer read enough to release backpressure

* v3, v5: Acks are matched by packet id, acks of different flows may arrive in any
  order (MQTT 3.1.1 and 5.0, 4.6). Previously an ack that did not match the oldest
  in-flight packet closed the connection with a protocol error. An ack of a packet id
  that is not in flight is a protocol error. On disconnect, the in-flight publishes are
  reported to the ack callback in no particular order

* Sink uses the io write backpressure state directly, waiting publishes and payload
  chunks are released as soon as the write buffer drains. Previously the state was
  updated by `Control::WrBackpressure` messages that wait behind pending control calls,
  a slow control handler kept the sink blocked after backpressure was released.
  `Control::WrBackpressure` no longer changes sink readiness

* v3: Woken sink waiters check send credit and write backpressure again, previously a
  packet sent without waiting could take the freed credit and the woken waiter exceeded
  the receive maximum. A larger receive maximum wakes waiters within the new credit only

* Document read pause, handlers that await acks from the same peer can stall the
  connection while reading is paused

* v3, v5: Publish service and publish middleware return `Option<Packet>` instead of
  `Option<Encoded>` (breaking), the response queue keeps packets, a queue slot is 32 bytes
  instead of 64 for v3. v5 queue keeps publish acks, other responses of ordered calls are
  boxed, a queue slot is 64 bytes instead of 200

* v3, v5: Response of an unordered call that completes immediately is written right away,
  previously it waited for pending ordered calls when the response queue was not empty

* v3, v5: Response queue releases its memory once it drains after a burst of more than
  16 responses, previously it kept the capacity of the largest burst

* v5: `Packet::Disconnect` and `Packet::Auth` keep boxed packets (breaking)

* v5: AUTH responses are not ordered behind pending publish acks, MQTT orders publish
  acks only and allows other packets during re-authentication

* v3, v5: `send_at_most_once()` and `stream_at_most_once()` are async (breaking), they wait
  for write backpressure to be released and for an outgoing streaming payload to complete,
  previously QoS 0 publishes ignored write backpressure and failed during streaming

* v3, v5: Client closes the connection with DISCONNECT when PINGRESP is not received
  within the keep-alive interval, the interval starts once PINGREQ can be written

* v3, v5: A QoS 2 PUBLISH with a packet id awaiting PUBREL is acked by PUBREC and is not
  delivered whether or not DUP is set, previously a PUBLISH without DUP was a protocol error

* v3, v5: Publishes waiting for write backpressure behind a streaming publish payload
  are released once the payload is complete, previously they waited for the next ack

* v3, v5: Server sink does not send SUBSCRIBE and UNSUBSCRIBE packets, these are client
  packets, the builders' `send()` returns the new `SendPacketError::NotAllowed` error

* v3, v5: Client returns a protocol error for a payload chunk without a pending publish,
  such as the chunks of a rejected streaming publish, instead of panicking

* v3, v5: Payload chunks do not keep response queue slots, previously each chunk received
  while the publish handler was pending kept a slot until the publish completed, filled
  the queue and paused reading

* v3, v5: Payload of a streaming publish is read while the publish fills the response
  queue, previously reading paused and the publish handler waiting for the payload stalled
  the connection

* v3, v5: Restore payload backpressure, reading pauses while the unread part of a streamed
  payload reaches `max_payload_buffer_size`, the connection is closed if the publish handler
  drops the payload before the stream ends. Previously the whole payload was buffered and
  the readiness error of a service waited for the payload handler

* v3, v5: Payload chunk of a streaming publish that waits for write backpressure fails
  with `Disconnected` when the connection is closed, previously it waited forever

* v5: Send credit released by an ack is reserved for the first waiting publish, waiting
  publishes, `ready()` and `stream_at_least_once` get the credit in the order of the calls,
  previously a new publish could take the credit of a woken one and the peer received more
  publishes than its Receive Maximum [MQTT-4.9.0-1]. `is_ready()` is false while publishes
  wait, a cancelled waiter passes the credit on and waiters fail on disconnect

* v3: `max_receive` limits incoming PUBLISH packets only, publishes over the limit wait
  for a slot while acks, pings and other packets are still read, previously a publish
  handler that awaited the ack of its own publish deadlocked at the limit. The v3 client
  no longer blocks the payload chunks of a streaming publish, and `0` disables its limit
  instead of blocking every packet

* v5: Receive Maximum counts `QoS 1` and `QoS 2` PUBLISH packets only, pending SUBSCRIBE and
  UNSUBSCRIBE packets no longer use send credit or cause a false 0x93 disconnect, and
  SUBSCRIBE/UNSUBSCRIBE wait for io write backpressure only (`IoRef::write_ready()`)

* v3: Round up 1.5 times of the client keep-alive, previously odd keep-alive values
  closed the connection early

* v3, v5: Release `QoS 2` publish if `send_exactly_once` future is dropped, previously
  PUBREL was never sent and the packet id and in-flight slot leaked

* v3: Default protocol-message service no longer logs a "Subscribe is not supported" warning
  for every message, only unsupported messages are logged

* v3, v5: Drop the payload chunks of a PUBLISH that is dropped after disconnect, previously
  the next chunk failed with an unexpected payload error

* v5: Use DISCONNECT 0x94 (Topic Alias invalid) for a Topic Alias greater than the maximum
  and the error's reason code, 0x82 (Protocol Error), for invalid acks instead of 0x83
  (MQTT 5.0, 3.3.2.3.4, 4.13.1)

* v5: PUBREC with a reason code of 0x80 or greater ends the QoS 2 flow, PUBREL is not sent,
  the packet id is released and `PublishReceived::release()` returns `UnexpectedRelease`
  (MQTT 5.0, 4.3.3)

* v3, v5: Several received QoS 2 publishes can be released at the same time, previously
  only the most recent PUBREC could be released and earlier ones never sent PUBREL

* v3, v5: Close the connection with a protocol error when PUBREC or PUBCOMP does not match
  the type of the in-flight packet, previously publish and subscribe futures could panic

* v5: Server closes the connection with DISCONNECT 0x9E or 0xA2 when a SUBSCRIBE contains
  a Shared or Wildcard Subscription that is not available in CONNACK
  (MQTT 5.0, 3.2.2.3.11, 3.2.2.3.13)

* v5: Server rejects a QoS 0 PUBLISH with RETAIN set when retain is not available
  [MQTT-3.2.2-14], previously only QoS 1 and QoS 2 were checked

* v3, v5: Server closes the connection on a second CONNECT [MQTT-3.1.0-2] and on CONNACK,
  SUBACK, UNSUBACK or PINGRESP from client, client closes the connection on CONNECT or a second
  CONNACK from server, control service is called with an unexpected packet protocol error,
  previously these packets were ignored

* v3: Client handles a re-delivered PUBLISH (DUP) with a packet id in use instead of closing
  the connection, it is ignored until PUBACK [MQTT-4.3.2-2] or acked by PUBREC without delivery
  until PUBREL [MQTT-4.3.3-2], payload chunks of a not delivered PUBLISH are discarded

* v5: Server and client handle a re-delivered PUBLISH (DUP) with a packet id in use, it is
  ignored until PUBACK [MQTT-4.3.2-5] or acked by PUBREC without delivery until PUBREL
  [MQTT-4.3.3-10]. Other packet id conflicts are answered by PUBREC for QoS 2 (server sent
  PUBACK) and payload chunks of a not delivered PUBLISH are discarded

* v3, v5: Server default protocol service acknowledges PUBREL instead of closing the connection

* v5: Server releases the packet id of a received QoS 2 PUBLISH after PUBCOMP [MQTT-4.3.3-12]
  or after PUBREC with an error reason code [MQTT-4.3.3-9], previously the id stayed in use and
  consumed receive maximum quota. PUBREL before PUBREC is a protocol violation

* v5: Client acknowledges a received QoS 2 PUBLISH with PUBREC instead of PUBACK, the packet
  id stays in use until PUBCOMP [MQTT-4.3.3-10] or is released after PUBREC with an error
  reason code [MQTT-4.3.3-9], PUBREL before PUBREC is a protocol violation.
  `ClientRouter::start_default()` acknowledges PUBREL instead of closing the connection

* v3: Client acknowledges a received QoS 2 PUBLISH with PUBREC instead of PUBACK, the packet
  id stays in use until PUBREL [MQTT-4.3.3-2], PUBREL before PUBREC is a protocol violation.
  `ClientRouter::start_default()` acknowledges PUBREL instead of closing the connection

* v3: Server accepts a re-delivered PUBLISH (DUP) with a packet id in use instead of closing
  the connection, it is ignored until PUBACK [MQTT-4.3.2-2] or acked by PUBREC until PUBREL
  without delivery [MQTT-4.3.3-2], PUBREL before PUBREC is a protocol violation

* v3: Reply with PUBCOMP to a PUBREL with an unknown packet id instead of closing the
  connection, PUBREL is re-sent after a session resumes [MQTT-4.4.0-1]

* `TopicFilter` supports Shared Subscriptions `$share/{ShareName}/{filter}`, malformed ones
  are rejected [MQTT-4.8.2-1], [MQTT-4.8.2-2], matching uses the filter after the prefix,
  a `$` first level of the filter is a `System` level, add `TopicFilter::share_name()`

* `TopicFilter` created from levels rejects a single `Blank` level, an empty topic filter

* Fix `TopicFilter::matches_filter()` matching a filter that starts with a `$` level by
  a wildcard at the first level [MQTT-4.7.2-1]

* Encoders reject SUBSCRIBE and UNSUBSCRIBE with malformed topic filters, misplaced
  wildcards [MQTT-4.7.1-*] and, for v5, malformed Shared Subscriptions [MQTT-4.8.2-1],
  [MQTT-4.8.2-2]

* Client dispatchers reject PUBLISH with wildcards in the Topic Name [MQTT-3.3.2-2] and,
  for v5, in the Response Topic [MQTT-3.3.2-14]

* Fix `TopicFilter` panicking in `Display` when created without levels, `TryFrom` rejects
  an empty list of levels and `Deserialize` validates the levels like `TryFrom`

* `TopicFilter` created from levels rejects levels that parsing never produces, an empty or
  `/`-containing `Normal` level, a `Normal` first level starting with `$` and a `System` level
  without `$`

* Fix in-flight limits being skipped for the request after a PUBLISH with a complete payload
  or after the last payload chunk, `SizedRequest::is_publish()` and `is_chunk()` are replaced
  by `has_more_chunks()`

* Default `MqttServiceConfig::max_size` is 256 KB instead of unlimited, the v5 server
  advertises it as Maximum Packet Size in CONNACK, use `set_max_size(0)` for no limit

* v5: Reject a non-minimal Variable Byte Integer encoding [MQTT-1.5.5-1]

* codec: Reject a QoS 0 PUBLISH with the DUP flag set [MQTT-3.3.1-2]

* codec: Reject a CONNACK with Session Present set and a non-zero return code
  [MQTT-3.2.2-4] (v3), [MQTT-3.2.2-6] (v5)

* v5: Send `server_keepalive_sec` if the client's keep-alive is 0 [MQTT-3.2.2-22], and close
  the connection after 1.2 times of the advertised `server_keepalive_sec` instead of exactly it,
  a not advertised `ConnectAck::keep_alive()` timeout is enforced as is

* v5: Default keep-alive timeout is 1.2 times of the client's keep-alive rounded up

* codec: v5 `Codec::clone()` copies the decode state and flags, the codec returned by client
  `into_inner()` keeps the limits from the server's CONNACK

* codec: Accept a v5 Message Expiry Interval of 0, `PublishProperties::message_expiry_interval`
  and `LastWill::message_expiry_interval` are `Option<u32>`

* Reject a CONNECT with an empty Will Topic or a Will Topic with wildcards,
  v5 server also rejects a Will Response Topic with wildcards and sends CONNACK 0x82 Protocol Error,
  v3 server closes the connection without CONNACK

* codec: Check the v5 max inbound and outbound packet size against the total packet size,
  `Codec::max_outbound_size()` returns the configured size, `DecodeError::MaxSizeExceeded`
  reports the total packet size

* codec: Fix limit underflow for v5 PUBACK, PUBREC, PUBREL, PUBCOMP and SUBACK with small max packet size

* Reject a v5 PUBLISH from a client with a Subscription Identifier or a Response Topic
  with wildcards, reject a malformed ShareName and No Local on a Shared Subscription

* codec: Clear Session Present in a CONNACK with a non-zero reason code

* codec: Drop Session Expiry Interval from a v5 DISCONNECT sent by the server

* codec: Require a v5 Authentication Method in AUTH and with CONNECT Authentication Data,
  encode AUTH Success without properties with a Remaining Length of 0

* codec: Reject a v5 CONNACK Maximum QoS other than 0 or 1

* codec: Reject a v5 CONNACK Maximum Packet Size of zero on decode and encode

* codec: Reject encoding a v5 Shared Subscription with No Local set

* codec: Reject encoding a v5 Response Topic with wildcard characters

* codec: Check string and binary data lengths before encoding, packets with fields over
  65,535 bytes fail without writing partial data

* codec: Fail encoding subscription identifiers over 268,435,455 instead of panicking

* v5: Send CONNACK 0x84 for an unsupported protocol level, v3 CONNACK 0x01 for MQTT 3.1.1 clients

* codec: Reject publish packets with a header longer than the packet, reject
  encoding a publish with a payload bigger than its payload size

* codec: Fail encoding packets over the protocol size limit instead of panicking

* codec: Fail encoding packets while a publish payload is incomplete

* Write acks, pings and other packets sent while a publish payload is streamed after the payload
  instead of failing with ExpectPayload

* codec: Reserve at most 8kb of read buffer ahead for non-publish packets

* codec: Reject SUBSCRIBE packets with reserved subscription options bits set

* codec: Reject SUBSCRIBE and UNSUBSCRIBE packets without topic filters

* codec: Reject CONNECT packets with invalid will or password flags

* codec: Reject trailing bytes in CONNECT, CONNACK, PINGREQ, PINGRESP and DISCONNECT packets

* codec: Reject PUBLISH packets with an empty topic name (v5: unless a topic alias is set)

* codec: Enforce sender-side rules in the encoder: valid topic names in PUBLISH and Will, no DUP flag
  for QoS 0, non-empty topic filter lists, v3 password requires username and empty client id requires
  clean session

* Fix sink being stuck in streaming state after a failed publish encode

* codec: Reject strings containing the null character U+0000, on decode and encode

* v3: Send CONNACK 0x01 for an unsupported protocol level and CONNACK 0x02 for an empty
  client id without clean session before closing the connection

* Update to ntex-io 4.1, ntex-codec 2.0

* Stop the dispatcher on clean peer eof while the service is not ready

* Api docs fixes

* Support IoConfig::write_timeout(), add MqttProtocolError::WriteTimeout

* Limit dispatcher response queue, add MqttServiceConfig::set_max_queue()

* Refactor dispatcher timers, frame read rate counts bytes consumed by the codec

* Keep-alive and frame read rate timeouts apply to the whole streamed publish, not each payload chunk

* v5: Send PacketIdentifierInUse publish acks in the order packets are received

* Control service readiness pauses reading only, readiness errors shut down the service and io

* Report the first service call error to the control service, later errors no longer overwrite it

* Release write backpressure and stop the write timer once output is flushed, even if the service is not ready

* Deliver write backpressure changes to the control service in order and before the stop message, write their responses, control errors shut down the dispatcher

* Stop dispatcher on response encode errors in spawned service calls

* Only publish acks keep the order of incoming packets, other responses are sent once ready, pending ones count towards max queue

* Set default MqttServiceConfig connect timeout to 5 seconds

## [9.0.0] - 2026-09-14

* Refactor state management

* Update to ntex-service 5.0

## [8.2.1] - 2026-06-18

* Fix keep-alive flag setting #253

## [8.2.0] - 2026-06-13

* Fix tight loop when service is not ready and write back-pressure is enabled

## [8.1.0] - 2026-06-05

* Allow to specify ConnectAckReason for failed v3 handshake

## [8.0.0] - 2026-05-12

* Update to ntex-io 3.11

## [8.0.0-beta.5] - 2026-05-05

* Use new codec api with BytePages support

## [8.0.0-beta.4] - 2026-04-30

* Include MaxSize error parameters

## [8.0.0-beta.3] - 2026-04-24

* Add control service support for client

## [8.0.0-beta.2] - 2026-04-24

* Restore Handshake::packet_mut()

## [8.0.0-beta.1] - 2026-04-18

* Introduce new control service only for network level messages

* Split control messages to protocol control messages and
  connection control messages.

* v5: MqttSink::close_with_no_reason() propery close io

## [7.6.1] - 2026-03-28

* Fix deadlock in io::dispatcher if disconnect happen during long in-flight
  publish and Disconnect packet.

## [7.6.0] - 2026-03-14

* Add support for ntex-error

## [7.5.0] - 2026-02-23

* Close connection after Receiving Disconnect packet

* Handle MQTT-3.14.2-2 error cases

* Better handling for protocol spec violation errors

## [7.4.0] - 2026-02-22

* Do not send `DISCONNECT` if `DISCONNECT` packet is already received

## [7.3.2] - 2026-02-20

* `HandshakeAck::max_send()` uses `Option`

## [7.3.1] - 2026-02-20

* Enforces an upper bound for max concurrent outbound messages

## [7.3.0] - 2026-02-18

* Allow to set max_send for v5 handshake

## [7.2.0] - 2026-02-16

* MqttServiceConfig is not Clone

## [7.1.0] - 2026-02-16

* SharedCfg is not Copy

## [7.0.0] - 2026-01-30

* Better disconnect handling on control service failure

## [7.0.0-pre.2] - 2026-01-29

* Send `Disconnect` packet once

## [7.0.0-pre.1] - 2026-01-29

* Use ntex_dispatcher::DispatchItem instead of ntex_io

## [7.0.0-pre.0] - 2026-01-28

* Refactor `control` message

* Send control stop message out of order

## [6.6.2] - 2026-01-20

* Fix in-flight handling after drop

## [6.6.1] - 2026-01-17

* Update bytes dependency

## [6.6.0] - 2026-01-12

* Wait control service handling completion before dropping in-flight
  publish handlers on error or disconnect.

## [6.5.0] - 2026-01-04

* Use .split_to_bytes()

## [6.4.1] - 2025-12-18

* Add v5::MqttServer::replace_middleware() helper method.

## [6.4.0] - 2025-12-17

* Upgrade to ntex-service v4

## [6.3.3] - 2025-12-16

* Use proper context for control service call

## [6.3.2] - 2025-12-16

* Use call_nowait() for service only if it is ready

## [6.3.1] - 2025-12-15

* Expose ProtocolViolationError info

## [6.3.0] - 2025-12-14

* Update ntex-io primitives

## [6.2.1] - 2025-12-09

* Drop first handler future on stop

## [6.2.0] - 2025-12-08

* Update bstream

* Allow to configure payload buffer size

## [6.1.1] - 2025-12-04

* Add helper method for Connect message

## [6.1.0] - 2025-12-04

* Refactor service configuration

## [6.0.0] - 2025-12-03

* Update edition

## [6.0.0-pre.0] - 2025-11-28

* Use shared configuration

* Update MSRV to 1.85

## [5.5.0] - 2025-10-07

* Drop payload stream on service error

## [5.4.0] - 2025-10-02

* Cancel packet handling on stop

## [5.3.0] - 2025-08-15

* Added v3::HandshakeAck.max_packet_size(..) to allow overriding maximum supported packet size on per connection basis

## [5.2.1] - 2025-05-21

* Try to fix docs.rs build

## [5.2.0] - 2025-05-08

* Refactor stream support in publish builder

## [5.1.0] - 2025-05-05

* Fix .read_all() method return type

## [5.0.0] - 2025-04-28

* Raise ProtocolError for unexpected PublishRelease

## [5.0.0-beta.2] - 2025-04-21

* Add QoS::ExactlyOnce support

## [5.0.0-beta.1] - 2025-04-16

* Cleanup payload errors

## [5.0.0-beta.0] - 2025-04-15

* Add publish packet streaming

## [4.6.0] - 2025-04-02

* Remove "client-id" check for v5

## [4.5.1] - 2024-12-04

* Check service readiness for every turn

## [4.5.0] - 2024-12-04

* Use updated Service trait

## [4.4.0] - 2024-11-10

* Check service readiness once per decoded item

* Run un-readiness check in separate task

## [4.3.1] - 2024-11-05

* Do not rely on not_ready(), always check service readiness

## [4.3.0] - 2024-11-04

* Use updated Service trait

## [4.2.1] - 2024-11-01

* Better rediness error handling

## [4.2.0] - 2024-10-31

* Call control service on readiness error

## [4.1.1] - 2024-10-15

* Disconnect on error from service readiness check

## [4.1.0] - 2024-10-10

* Do not check readiness for call

* Handle service readiness errors during shutdown

## [4.0.0] - 2024-10-05

* Middlewares support for mqtt server

## [3.1.0] - 2024-08-23

* Derive Hash for the QoS enum #175

## [3.0.0] - 2024-05-28

* Switch to individual ntex_* crates

* Use ntex-service 3.0

## [2.0.2] - 2024-05-15

* Remove non_exhaustive marker

## [2.0.1] - 2024-05-14

* Better naming

## [2.0.0] - 2024-05-1x

* Mark `Control` type as `non exhaustive`

* Rename `ControlMessage` to `Control`

* Remove protocol variant services

* Disable keep-alive timer if not configured

* Add write back-pressure to io dispatcher

## [1.1.0] - 2024-03-07

* Use MqttService::connect_timeout() only for reading protocol version

## [1.0.0] - 2024-01-09

* Release

## [1.0.0-b.0] - 2024-01-07

* Use "async fn" in trait for Service definition

## [0.12.16] - 2023-12-25

* Handle QoS 0 messages when the client disconnect #164

* Use io tags

## [0.12.15] - 2023-12-10

* Fix KEEP-ALIVE timer handling

## [0.12.14] - 2023-12-03

* Optimize KEEP-ALIVE timer

## [0.12.13] - 2023-11-29

* Refactor io timers

## [0.12.12] - 2023-11-25

* Fix keep-alive timeout handling

## [0.12.11] - 2023-11-23

* Refactor slow frame timeout handling

## [0.12.10] - 2023-11-21

* Remove slow frame timer if service is not ready

## [0.12.9] - 2023-11-17

* Do not process data in read buffer after disconnect

## [0.12.8] - 2023-11-12

* Use new ntex-io apis

## [0.12.7] - 2023-11-04

* Fix v5::Subscribe/Unsubscribe packet properties encoding

## [0.12.6] - 2023-10-31

* Send server ConnectAck without io flushing

## [0.12.5] - 2023-10-23

* Fix typo

## [0.12.4] - 2023-10-03

* Fix nested error handling for control service

## [0.12.3] - 2023-10-01

* Fix Publish and Control error type

## [0.12.2] - 2023-09-25

* Drop unneeded HandshakeError::Server

## [0.12.1] - 2023-09-25

* Change handshake timeout behavior (renamed to connect timeout).
  Timeout handles slow client's Control frame.

## [0.12.0] - 2023-09-18

* Refactor MqttError type

## [0.11.4] - 2023-08-10

* Update ntex deps

## [0.11.3] - 2023-06-26

* Update BufferService usage

## [0.11.2] - 2023-06-23

* Fix client connector usage, fixes lifetime constraint

## [0.11.1] - 2023-06-23

* `PipelineCall` is static

## [0.11.0] - 2023-06-22

* Release v0.11.0

## [0.11.0-beta.3] - 2023-06-21

* Use ContainerCall, remove unsafe

## [0.11.0-beta.2] - 2023-06-19

* Fix Dispatcher impl, poll Container<S> instead of S

## [0.11.0-beta.1] - 2023-06-19

* Use ServiceCtx instead of Ctx

## [0.11.0-beta.0] - 2023-06-17

* Migrate to ntex-0.7

## [0.10.4] - 2023-05-12

* Expose size of prepared packet

* Return packet and packet size from decoder

## [0.10.3] - 2023-04-06

* Adds non-blocking qos1 publish sender

* Adds validation of topic filters in SUBSCRIBE and UNSUBSCRIBE (#136)

## [0.10.2] - 2023-03-15

* Sink readiness depends on write back-pressure

## [0.10.1] - 2023-01-31

* Fix missing ready wakes up from InFlightService

* Register Dispatcher waker when service is not ready

## [0.10.0] - 2023-01-24

* Change ConnectAck session_expiry_interval_secs type to Option<u32>

* Introduce EncodeError::OverMaxPacketSize to differentiate failure to encode due to going over peer's Maximum packet size

## [0.10.0-beta.3] - 2023-01-20

* Revert builders refactoring

## [0.10.0-beta.2] - 2023-01-20

* Fix dispatcher leak during stop process

* Refactor client error

* Drop derive_more dep

* Exposed QoS at crate's level, disbanded types module

* Added v5::Sink::force_close()

* Added v5::Client::into_inner()

* packet properties with clear defaults per spec are represented without Option, use default when absent; for example, Session Expiry Interval, Maximum QoS, Retain Available, etc. in Connect and ConnectAck

* server-level settings for Maximum QoS, Topic Alias Maximum and Receive Maximum are now applied at ConnectAck construction. Any changes to ConnectAck in Handshake service are honored on connection level.

* Setting RETAIN on PUBLISH when CONNACK stated `Retain Available: 0` triggers Protocol Error

* Setting Subscription Identifier on SUBSCRIBE when CONNACK stated `Subscription Identifier Available: 0` triggers Protocol Error

* Topic name with `+` or `#` in it will trigger Protocol Error

* Protocol violation errors are now grouped under opaque ProtocolViolationError

* Removed Client re-export under v3 module. Use v3::client::Client instead.

## [0.10.0-beta.1] - 2023-01-04

* Migrate to ntex-0.6

* Use thiserror::Error for error definitions

## [0.10.0-beta.0] - 2022-12-28

* Migrate to ntex-service 1.0

## [0.9.2] - 2022-12-16

* v5: Fix topic alias handling #122

* v3: Allow to change outgoing in-flight limit

* v3/v5: Fix sink inflight messages handling after local codec error #123

## [0.9.1] - 2022-11-17

* v5: allow omitting properties length if it is 0 in packets without payload regardless of reason code or its presence.

## [0.9.0] - 2022-11-01

* Rename `Level` to `TopicFilterLevel` for better spec compliance

* v5: Use correct reason code for MaxQosViolated error #117

## [0.9.0-b.2] - 2022-10-28

* v3/v5: MqttSink::ready() is not ready until CONNACK get sent to peer

## [0.9.0-b.1] - 2022-10-17

* Remove deprecated methods

## [0.9.0-b.0] - 2022-10-10

* Renamed Topic into TopicFilter, TopicError into TopicFilterError
* Changes to topic filter validation: levels starting with `$` are allowed at any level and are recognized as system
  only at first position
* Changes to topic matching logic: when topic filter is matched against another topic filter via TopicFilter.match_filter(),
  left hand side topic filter must be strict superset of all topics allowed with topic filter on right hand side
* Changes to topic matching logic: having `+/#` in the end of topic filter does not wrongly recover failed match on `+` level
* Validation is now part of TopicFilter instantiation, e.g. it is impossible to create non-validated topic filter from
  set of Levels.
* Level API is removed completely as level itself is not a valuable concept.

## [0.8.11] - 2022-10-07

* v3/v5: Allow to create `PublishBuilder` with predefined Publish packet

* v3: Allow to specify max allowed qos for server publishes

* v5: Check max qos violations in server dispatcher

## [0.8.10] - 2022-09-25

* Add .into_inner() client's helper for publish control message

## [0.8.9] - 2022-09-16

* v3: Send disconnect packet on sink close

* v3: Treat disconnect packet as error on client side

## [0.8.8] - 2022-08-22

* Allow to get inner io stream and codec for negotiated clients

* Remove inflight limit for client's control service

* v3: Add Debug trait for client's ControlMessage

## [0.8.7] - 2022-06-09

* v5: Encoding missing will properties: will_delay_interval_sec, is_utf8_payload, message_expiry_interval, content_type, response_topic, correlation_data, user_properties

## [0.8.6] - 2022-05-05

* v5: Account for property type byte in property length when encoding Subscribe packet

* v5: Add Router::finish() helper method, it converts router to service factory

* v3/v3: Clearify session type for Router

## [0.8.5] - 2022-04-20

* v3: Make topic generic type for MqttSink::publish() method

* v5: Correct receive max value for v5 connector when broker omits value #100

## [0.8.4] - 2022-03-14

* Add support in-flight messages size back-pressure

* Refactor handshake timeout handling

* Add serializer and deserializer derive (#89)

* Correct spelling of SubscribeAckReason::SharedSubsriptionNotSupported and DisconnectReasonCode::SharedSubsriptionNotSupported (#93)

* Removed PubAckReason::ReceiveMaximumExceeded as this error code is only valid for DISCONNECT packets (#95)

* Update subs.rs example to use confirm instead of subscribe (#97)

## [0.8.3] - 2022-01-10

* Cleanup v3/v5 client connectors

## [0.8.2] - 2022-01-04

* Optimize compilation times

## [0.8.1] - 2022-01-03

* Cleanup MqttError types

## [0.8.0] - 2021-12-30

* Upgrade to ntex 0.5.0

## [0.8.0-b.6] - 2021-12-30

* Update to ntex-io 0.1.0-b.10

## [0.8.0-b.5] - 2021-12-28

* Shutdown io stream after failed handshake

## [0.8.0-b.4] - 2021-12-27

* Use IoBoxed for all server interfaces

## [0.8.0-b.3] - 2021-12-27

* Upgrade to ntex 0.5 b4

## [0.8.0-b.2] - 2021-12-24

* Upgrade to ntex-service 0.3.0

## [0.8.0-b.1] - 2021-12-22

* Better handling for io::Error

* Upgrade to ntex 0.5.0-b.2

## [0.8.0-b.0] - 2021-12-21

* Upgrade to ntex 0.5

## [0.7.7] - 2021-12-17

* Wait for close control message and inner services on dispatcher shutdown #78

* Use default keepalive from Connect packet. #75

## [0.7.6] - 2021-12-02

* Add memory pools support

## [0.7.5] - 2021-11-04

* v5: Use variable length byte to encode the subscription ID #73

## [0.7.4] - 2021-10-29

* Expose some control plane type constructors

## [0.7.3] - 2021-10-20

* Do not poll service for readiness if it failed before

## [0.7.2] - 2021-10-01

* Serialize control message handling

## [0.7.1] - 2021-09-18

* Allow to extract error from control message

## [0.7.0] - 2021-09-17

* Update ntex to 0.4

## [0.7.0-b.10] - 2021-09-07

* v3: add ControlMessage::Error and ControlMessage::ProtocolError

## [0.7.0-b.9] - 2021-09-07

* v5: add helper methods to client control publish message

## [0.7.0-b.8] - 2021-08-28

* use new ntex's timer api

## [0.7.0-b.7] - 2021-08-16

* v3: Boxed Packet::Connect to trim down Packet size
* v5: Boxed Packet::Connect and Packet::ConnAck variants to trim down Packet size

## [0.7.0-b.6] - 2021-07-28

* v3/v5: Fixed nested with_queues calls in sink impl

## [0.7.0-b.5] - 2021-07-15

* v3/v5: PublishBuilder::send_at_least_once initiates publish synchronously

* v3/v5: Publish::take_payload() replaces payload with empty bytes, returns existing

## [0.7.0-b.4] - 2021-07-12

* v3: avoid nested borrow_mut() calls in sink on puback mismatch

## [0.7.0-b.3] - 2021-07-04

* Re-export ClientRouter, SubscribeBuilder, UnsubscribeBuilder

## [0.7.0-b.2] - 2021-06-30

* v3: Remove special treatment for "?" in publish's topic

## [0.7.0-b.1] - 2021-06-27

* Upgrade to ntex-0.4

## [0.6.9] - 2021-06-17

* Use `Handshake<Io>` instead of `codec::Connect` for selector

## [0.6.8] - 2021-06-17

* Add coonditional mqtt server selector

## [0.6.7] - 2021-05-17

* Process unhandled data on disconnect #51

* Fix for panic while parsing MQTT version #52

## [0.6.6] - 2021-04-29

* v5: Fix reason string encoding

* v5: Allow to set reason and properties to SUBACK

## [0.6.5] - 2021-04-03

* v5: Add a `packet()` function to `Subscribe` and `Unsubscribe`

* upgrade ntex, drop direct futures dependency

## [0.6.4] - 2021-03-15

* `HandshakeAck::buffer_params()` replaces individual methods for buffer sizes

## [0.6.2] - 2021-03-04

* Allow to override io buffer params

## [0.6.1] - 2021-02-25

* Cleanup dependencies

## [0.6.0] - 2021-02-24

* Upgrade to ntex v0.3

## [0.5.0] - 2021-02-21

* Upgrade to ntex v0.2

## [0.5.0-b.5] - 2021-01-25

* Upgrade to ntex v0.2-b.7

## [0.5.0-b.4] - 2021-01-23

* Use ntex v0.2-b.5 framed types

## [0.5.0-b.3] - 2021-01-21

* v5: Flush io stream before disconnect

## [0.5.0-b.2] - 2021-01-20

* v5: Restore `set_properties` sink method

## [0.5.0-b.1] - 2021-01-19

* Use ntex 0.2

## [0.4.7] - 2021-01-13

* v5: Add ping and disconnect support to default control service

## [0.4.6] - 2021-01-12

* Use pin-project-lite instead of pin-project

## [0.4.5] - 2021-01-12

* v5: Check publish service readiness error

* io: Fix potential BorrowMut error in io dispatcher

## [0.4.4] - 2021-01-09

* Fix public re-exports

## [0.4.3] - 2021-01-09

* Fix out of bounds panic

## [0.4.2] - 2021-01-05

* Better read back-pressure support

## [0.4.1] - 2021-01-04

* Use ashash instead on fxhash

* Drop unneeded InOrder service usage

## [0.4.0] - 2021-01-03

* Refactor io dispatcher

* Rename Connect/ConnectAck to Handshake/HandshakeAck

## [0.3.17] - 2020-11-04

* v5: Allow to configure ConnectAck::max_qos value

## [0.3.16] - 2020-10-28

* Do not print publish payload in debug fmt

* v5: Create topic handlers on firse use

## [0.3.15] - 2020-10-20

* v5: Handle "Request Problem Information" flag

## [0.3.14] - 2020-10-07

* v3: Fix borrow error in sink impl

## [0.3.13] - 2020-10-07

* Allow to set packet id for sink operations

## [0.3.12] - 2020-10-05

* v5: Add helper method Connect::fail_with()

* v5: Better name SubscribeIter::confirm()

## [0.3.11] - 2020-09-29

* v5: Fix borrow error in MqttSink::close_with_reason()

## [0.3.10] - 2020-09-22

* Add async fn `MqttSink::ready()` returns when there is available client credit.

## [0.3.9] - 2020-09-18

* `ControlMessage` (v3/v5) and referenced types have `#[derive(Debug)]` added

* Add `Deref` impl for `Session<_>`

* v5: Do not override `max_packet_size`, `receive_max` and `topic_alias_max`

## [0.3.8] - 2020-09-03

* Fix packet ordering

* Check default router service readiness

* v5: Fix in/out bound frame size checks in codec

## [0.3.7] - 2020-09-02

* v5: Add PublishBuilder::set_properties() helper method

* v3: Fix PublishBuilder methods

## [0.3.6] - 2020-09-02

* v5: Add Error::ack_with() helper method

## [0.3.5] - 2020-08-31

* v3: New client api

* v5: New client api

* v5: Send publish packet returns ack or publish error

## [0.3.4] - 2020-08-14

* v5: set `max_qos` to `AtLeastOnce` for server `ConnectAck` response

* v5: do not set `session_expiry_interval_secs` prop

## [0.3.3] - 2020-08-13

* v5: do not convert publish error to ack for QoS0 packets

## [0.3.2] - 2020-08-13

* v5: Handle packet id in use for publish, subscribe and unsubscribe packets

* v5: Handle 16 concurrent control service requests

* v3: Handle packet id in use for subscribe and unsubscribe packets

* v3: Handle 16 concurrent control service requests

* Removed ProtocolError::DuplicatedPacketId error

## [0.3.1] - 2020-08-12

* v5: Fix max inflight check

## [0.3.0] - 2020-08-12

* v5: Add topic aliases support

* v5: Forward publish errors to control service

* Move keep-alive timeout to Framed dispatcher

* Rename PublishBuilder::at_most_once/at_least_once into send_at_most_once/send_at_least_once

* Replace ConnectAck::properties with ConnectAck::with

## [0.2.1] - 2020-08-03

* Fix v5 decoding for properties going beyond properties boundary

## [0.2.0] - 2020-07-28

* Fix v5 server constraints

* Add v3::Connect::service_unavailable()

* Refactor Topics matching

## [0.2.0-beta.2] - 2020-07-22

* Add Publish::packet_mut() method

## [0.2.0-beta.1] - 2020-07-06

* Add mqtt v5 protocol support

* Refactor control packets handling

## [0.1.3] - 2020-05-26

* Check for duplicated in-flight packet ids

## [0.1.2] - 2020-04-20

* Update ntex

## [0.1.1] - 2020-04-07

* Add disconnect timeout

## [0.1.0] - 2020-04-01

* For to ntex namespace

## [0.2.3] - 2020-03-10

* Add server handshake timeout

## [0.2.2] - 2020-02-04

* Fix server keep-alive impl

## [0.2.1] - 2019-12-25

* Allow to specify multi-pattern for topics

## [0.2.0] - 2019-12-11

* Migrate to `std::future`

* Support publish with QoS 1

## [0.1.0] - 2019-09-25

* Initial release
