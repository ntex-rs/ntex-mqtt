use super::*;

/// STATEMENT: A connected client can publish to a valid topic but rejects a wildcard topic.
///
/// HOW:
/// - Start an acknowledging server and the default client dispatcher.
/// - Send QoS 1 messages to `test` and `#`; assert success for the former and an encoding error
///   for the latter.
/// - Assert the sink is still open and the server handled only the valid publish.
#[ntex::test]
async fn test_simple() -> std::io::Result<()> {
    let topics = Arc::new(Mutex::new(Vec::new()));
    let topics2 = topics.clone();
    let srv = server::test_server(async move |_| {
        let topics = topics2.clone();
        MqttServer::new(async move |p: Publish| {
            topics.lock().unwrap().push(p.publish_topic().to_string());
            Ok::<_, TestError>(p.ack())
        })
        .build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    let res = sink
        .publish(ByteString::from_static("test"))
        .send_at_least_once(Bytes::new())
        .await;
    assert!(res.is_ok());

    let res = sink
        .publish(ByteString::from_static("#"))
        .send_at_least_once(Bytes::new())
        .await;
    assert_eq!(
        res,
        Err(error::SendPacketError::Encode(
            error::EncodeError::MalformedPacket
        ))
    );
    assert!(sink.is_open());
    assert_eq!(*topics.lock().unwrap(), ["test"]);

    sink.close();
    Ok(())
}

/// STATEMENT: A rejected connection exposes the server's refusal reason to the client.
///
/// HOW:
/// - Reject the handshake with `NotAuthorized`.
/// - Connect with `try_connect_client` and assert that the returned acknowledgment error
///   carries that reason.
#[ntex::test]
async fn test_connect_failed() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
            async move |hnd: Connect| {
                Ok::<_, ()>(hnd.failed::<St>(codec::ConnectAckReason::NotAuthorized))
            },
        )
    });

    // connect to server
    let err = try_connect_client(client::Connect::new(srv.addr()).client_id("user"))
        .await
        .unwrap_err();
    match &*err {
        error::MqttClientError::Ack(pkt) => {
            assert_eq!(pkt.reason_code, codec::ConnectAckReason::NotAuthorized);
        }
        _ => panic!("error"),
    }

    Ok(())
}

/// Publishes to a server whose publish handler calls `close` before the acknowledgment, asserts
/// that the client publish fails with `Disconnected`, and returns the received disconnect.
async fn close_on_publish(close: impl Fn(&MqttSink) + Send + Clone + 'static) -> codec::Disconnect {
    let srv = server::test_server(async move |_| {
        let close = close.clone();
        MqttServer::new(async move |con: &Session<St>| {
            let (sink, close) = (con.sink().clone(), close.clone());
            Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                close(&sink);
                sleep(Duration::from_millis(100)).await;
                Ok::<_, TestError>(p.ack())
            }))
        })
        .build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();
    let received = Rc::new(RefCell::new(Vec::new()));
    let received2 = received.clone();
    ntex::rt::spawn(
        client.start(fn_service(async move |msg: client::ProtocolMessage| {
            if let client::ProtocolMessage::Disconnect(ref msg) = msg {
                received2.borrow_mut().push(msg.packet().clone());
            }
            Ok::<_, ()>(msg.ack())
        })),
    );

    let res = sink
        .publish(ByteString::from_static("test"))
        .send_at_least_once(Bytes::new())
        .await;
    assert_eq!(res, Err(error::SendPacketError::Disconnected));
    assert!(!sink.is_open());
    assert_eq!(received.borrow().len(), 1);
    received.take().remove(0)
}

/// STATEMENT: A client publish fails when the server closes its sink before the acknowledgment.
///
/// HOW:
/// - Use a publish handler that closes its sink before delaying its acknowledgment.
/// - Publish to `test` and assert that the send fails with `Disconnected`.
/// - Assert that the client received exactly one, default, disconnect.
#[ntex::test]
async fn test_disconnect() {
    let pkt = close_on_publish(MqttSink::close).await;
    assert_eq!(pkt, codec::Disconnect::default());
}

/// STATEMENT: A client publish fails when the server closes its sink with `ServerMoved`, and the
/// client receives that reason.
///
/// HOW:
/// - Configure a publish handler to call `close_with_reason` with `ServerMoved` before
///   acknowledging.
/// - Publish to `test` from a running client and assert that the send fails with `Disconnected`.
/// - Compare the only disconnect received by the client with the packet given to the sink.
#[ntex::test]
async fn test_disconnect_with_reason() {
    let pkt = codec::Disconnect {
        reason_code: codec::DisconnectReasonCode::ServerMoved,
        ..Default::default()
    };
    let pkt2 = pkt.clone();
    let received = close_on_publish(move |sink| sink.close_with_reason(pkt2.clone())).await;
    assert_eq!(received, pkt);
}

/// STATEMENT: An error from the control service while reporting a protocol-service error closes
/// the connection.
///
/// HOW:
/// - Make the protocol handler fail on `PINGREQ` and the control handler fail on the resulting
///   error notification.
/// - Send `PINGREQ` after the handshake, assert end of stream without a reply, and check that
///   both handlers were called once.
#[ntex::test]
async fn test_nested_errors_handling() -> std::io::Result<()> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();
    let srv = server::test_server(async move |_| {
        let (log, log2) = (log2.clone(), log2.clone());
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack()))
            .protocol(async move |msg| {
                if let ProtocolMessage::Ping(_) = msg {
                    log.lock().unwrap().push("protocol");
                    Err(TestError)
                } else {
                    Ok(msg.ack())
                }
            })
            .control(async move |msg| match msg {
                Control::Stop(Reason::Error(_)) => {
                    log2.lock().unwrap().push("control");
                    Err(TestError)
                }
                _ => panic!("{:?}", msg),
            })
            .build(connect)
    });

    // connect to server
    let (io, codec) = handshake(&srv).await;

    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    let res = timeout(Millis(2000), io.recv(&codec)).await.unwrap();
    assert!(res.unwrap().is_none());
    assert_eq!(*log.lock().unwrap(), ["protocol", "control"]);

    Ok(())
}

/// STATEMENT: A protocol-handler error while processing a disconnect closes the connection
/// without a reply.
///
/// HOW:
/// - Fail the disconnect handler and let the control handler propose an
///   `ImplementationSpecificError` disconnect.
/// - Send a disconnect and assert that the peer closes without sending a packet.
/// - Check that the disconnect handler was called, and then the control handler with the error.
#[ntex::test]
async fn test_disconnect_on_error() -> std::io::Result<()> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();
    let srv = server::test_server(async move |_| {
        let (log, log2) = (log2.clone(), log2.clone());
        MqttServer::new(async move |p: Publish| Ok::<_, TestError>(p.ack()))
            .protocol(async move |msg| {
                if let ProtocolMessage::Disconnect(_) = msg {
                    log.lock().unwrap().push("protocol");
                    Err(TestError)
                } else {
                    Ok(msg.ack())
                }
            })
            .control(async move |msg| match msg {
                Control::Stop(Reason::Error(_)) => {
                    log2.lock().unwrap().push("control");
                    Ok::<_, TestError>(Some(
                        codec::Packet::from(codec::Disconnect {
                            reason_code: codec::DisconnectReasonCode::ImplementationSpecificError,
                            ..Default::default()
                        })
                        .into(),
                    ))
                }
                _ => panic!("{:?}", msg),
            })
            .build(connect)
    });

    // connect to server
    let (io, codec) = handshake(&srv).await;

    // disconnect
    io.send(Encoded::Packet(codec::Disconnect::default().into()), &codec)
        .await
        .unwrap();
    let res = timeout(Millis(2000), io.recv(&codec)).await.unwrap();
    assert!(res.unwrap().is_none());
    assert_eq!(*log.lock().unwrap(), ["protocol", "control"]);

    Ok(())
}

/// STATEMENT: The default control service disconnects a client when subscription handling fails.
///
/// HOW:
/// - Return `TestError` from the subscribe protocol handler.
/// - Send a subscription after the handshake and assert that the next packet is a disconnect.
#[ntex::test]
async fn test_disconnect_after_control_error() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack()))
            .protocol(async move |msg| match msg {
                ProtocolMessage::Subscribe(_) => Err(TestError),
                _ => Ok(msg.disconnect()),
            })
            .build(connect)
    });

    let (io, codec) = handshake(&srv).await;

    io.send(
        Encoded::Packet(
            codec::Subscribe {
                id: None,
                packet_id: pid(2),
                user_properties: Default::default(),
                topic_filters: vec![(
                    ByteString::from("topic1"),
                    codec::SubscriptionOptions {
                        qos: codec::QoS::AtLeastOnce,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: codec::RetainHandling::AtSubscribe,
                    },
                )],
            }
            .into(),
        ),
        &codec,
    )
    .await
    .unwrap();

    let result = io.recv(&codec).await.unwrap().unwrap();
    assert!(matches!(packet(result), Packet::Disconnect(_)));
    Ok(())
}

/// STATEMENT: A second connect or a client-sent ping response is reported as a protocol violation.
///
/// HOW:
/// - For each unexpected packet, complete a handshake and send that packet.
/// - Assert a `ProtocolError` disconnect, connection closure, and the corresponding violation
///   message captured by the control service.
#[ntex::test]
async fn test_unexpected_packet() -> std::io::Result<()> {
    let connect_pkt = || Encoded::Packet(codec::Connect::default().client_id("user").into());
    for (pkt, message) in [
        // a second CONNECT is a protocol error [MQTT-3.1.0-2]
        (
            connect_pkt(),
            "[MQTT-3.1.0-2] Second CONNECT packet is received",
        ),
        (
            Encoded::Packet(Packet::PingResponse),
            "Packet of the type is not expected from client",
        ),
    ] {
        let error = Arc::new(Mutex::new(None));
        let error2 = error.clone();
        let srv = server::test_server(async move |_| {
            let error = error2.clone();
            MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack()))
                .control(async move |msg| {
                    if let Control::Stop(Reason::Protocol(err)) = msg {
                        let pkt = codec::Disconnect::from_proto_error(err.get_ref());
                        if let error::MqttProtocolError::ProtocolViolation(e) = err.get_ref() {
                            *error.lock().unwrap() = Some(e.message());
                        }
                        Ok::<_, TestError>(Some(codec::Packet::from(pkt).into()))
                    } else {
                        Ok(None)
                    }
                })
                .build(connect)
        });

        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::new();
        io.send(connect_pkt(), &codec).await.unwrap();
        let _ = io.recv(&codec).await.unwrap().unwrap();

        // control service is called with the protocol error
        io.send(pkt, &codec).await.unwrap();
        let result = io.recv(&codec).await;
        assert!(
            matches!(result, Ok(Some(Decoded::Packet(Packet::Disconnect(ref d), _)))
                     if d.reason_code == codec::DisconnectReasonCode::ProtocolError
            ),
            "Unexpected result: {result:#?}"
        );
        assert!(matches!(io.recv(&codec).await, Ok(None) | Err(_)));

        let err = error.lock().unwrap().take();
        assert!(err == Some(message), "{err:?}");
    }
    Ok(())
}

/// STATEMENT: The advertised topic-alias maximum is inclusive and larger aliases are rejected.
///
/// HOW:
/// - Advertise a maximum alias of `2` and verify it in the connection acknowledgment.
/// - Publish with alias `2` and expect an acknowledgment; publish with alias `3` and expect
///   `TopicAliasInvalid`.
#[ntex::test]
async fn test_topic_alias_max() -> std::io::Result<()> {
    let srv = server::TestServerBuilder::new(async |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_topic_alias(2)))
    .start();

    let (io, codec) = connect_raw(&srv).await;
    let ack = io.recv(&codec).await.unwrap().unwrap();
    assert!(
        matches!(ack, Decoded::Packet(Packet::ConnectAck(ref ack), _) if ack.topic_alias_max == 2),
        "{ack:?}"
    );

    // alias equal to the maximum is accepted
    let mut pkt = pkt_publish();
    pkt.properties.topic_alias = NonZeroU16::new(2);
    io.send(Encoded::Publish(pkt, None), &codec).await.unwrap();
    let pkt = io.recv(&codec).await.unwrap().unwrap();
    assert!(
        matches!(pkt, Decoded::Packet(Packet::PublishAck(_), _)),
        "{pkt:?}"
    );

    // alias greater than the maximum, DISCONNECT 0x94 (MQTT 5.0, 3.3.2.3.4)
    let mut pkt = codec::Publish {
        packet_id: NonZeroU16::new(2),
        ..pkt_publish()
    };
    pkt.properties.topic_alias = NonZeroU16::new(3);
    io.send(Encoded::Publish(pkt, None), &codec).await.unwrap();
    let pkt = io.recv(&codec).await;
    assert!(
        matches!(pkt, Ok(Some(Decoded::Packet(Packet::Disconnect(ref d), _)))
                 if d.reason_code == codec::DisconnectReasonCode::TopicAliasInvalid),
        "{pkt:?}"
    );
    Ok(())
}

/// STATEMENT: Acknowledging a QoS 1 publish with a QoS 2 acknowledgment terminates the
/// connection without panicking.
///
/// HOW:
/// - Trigger a server QoS 1 publish and answer it with either a publish-received or
///   publish-complete packet.
/// - Assert a `ProtocolError` disconnect, the expected-acknowledgment violation message, and a
///   pending-send result of `Disconnected`.
#[ntex::test]
async fn test_unexpected_ack_type() -> std::io::Result<()> {
    // QoS 1 PUBLISH acknowledged with PUBREC or PUBCOMP (MQTT 5.0, 4.3.2, 4.3.3)
    for (ack, message) in [
        (
            Packet::PublishReceived(codec::PublishAck {
                packet_id: pid(1),
                ..Default::default()
            }),
            "Expected PUBACK packet",
        ),
        (
            Packet::PublishComplete(codec::PublishAck2 {
                packet_id: pid(1),
                reason_code: codec::PublishAck2Reason::Success,
                properties: Default::default(),
                reason_string: None,
            }),
            "Expected PUBACK packet",
        ),
    ] {
        let error = Arc::new(Mutex::new(None));
        let result = Arc::new(Mutex::new(None));
        let (error2, result2) = (error.clone(), result.clone());
        let srv = server::test_server(async move |_| {
            let error = error2.clone();
            let result = result2.clone();
            MqttServer::new(async move |ses: &Session<St>| {
                let sink = ses.sink().clone();
                let result = result.clone();
                Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                    let sink = sink.clone();
                    let result = result.clone();
                    rt::spawn(async move {
                        let res = sink.publish("test").send_at_least_once(Bytes::new()).await;
                        *result.lock().unwrap() = Some(res.map(|_| ()));
                    });
                    Ok::<_, TestError>(p.ack())
                }))
            })
            .control(async move |msg| {
                if let Control::Stop(Reason::Protocol(err)) = msg {
                    let pkt = codec::Disconnect::from_proto_error(err.get_ref());
                    if let error::MqttProtocolError::ProtocolViolation(e) = err.get_ref() {
                        *error.lock().unwrap() = Some(e.message());
                    }
                    Ok::<_, TestError>(Some(codec::Packet::from(pkt).into()))
                } else {
                    Ok(None)
                }
            })
            .build(connect)
        });

        let (io, codec) = handshake(&srv).await;

        // trigger server QoS 1 PUBLISH
        io.send(
            Encoded::Publish(
                codec::Publish {
                    qos: codec::QoS::AtMostOnce,
                    packet_id: None,
                    ..pkt_publish()
                },
                None,
            ),
            &codec,
        )
        .await
        .unwrap();
        let pkt = io.recv(&codec).await.unwrap().unwrap();
        assert!(
            matches!(pkt, Decoded::Publish(ref p, ..) if p.qos == codec::QoS::AtLeastOnce),
            "{pkt:?}"
        );

        io.send(Encoded::Packet(ack), &codec).await.unwrap();
        let pkt = io.recv(&codec).await;
        assert!(
            matches!(pkt, Ok(Some(Decoded::Packet(Packet::Disconnect(ref d), _)))
                     if d.reason_code == codec::DisconnectReasonCode::ProtocolError),
            "{pkt:?}"
        );
        assert!(matches!(io.recv(&codec).await, Ok(None) | Err(_)));
        assert_eq!(error.lock().unwrap().take(), Some(message));

        // publish fails instead of panicking
        let mut res = None;
        for _ in 0..50 {
            res = result.lock().unwrap().take();
            if res.is_some() {
                break;
            }
            sleep(Millis(10)).await;
        }
        assert_eq!(res, Some(Err(error::SendPacketError::Disconnected)));
    }
    Ok(())
}

/// STATEMENT: A ping request reaches the protocol service and receives a ping response.
///
/// HOW:
/// - Set a flag when the server handles `ProtocolMessage::Ping` and acknowledge it.
/// - Send a ping request and assert both the ping response and the handler flag.
#[ntex::test]
async fn test_ping() -> std::io::Result<()> {
    let ping = Arc::new(AtomicBool::new(false));
    let ping2 = ping.clone();

    let srv = server::test_server(async move |_| {
        let ping = ping2.clone();
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack()))
            .protocol(async move |msg| match msg {
                ProtocolMessage::Ping(msg) => {
                    ping.store(true, Relaxed);
                    Ok::<_, TestError>(msg.ack())
                }
                _ => Ok(msg.disconnect_with(codec::Disconnect::default())),
            })
            .build(connect)
    });

    let (io, codec) = handshake(&srv).await;

    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    let pkt = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(packet(pkt), Packet::PingResponse);
    assert!(ping.load(Relaxed));

    Ok(())
}

/// STATEMENT: A ping response does not wait for a running subscribe handler, subscriptions
/// are still handled one at a time.
///
/// HOW:
/// - Send two subscriptions and a ping, the subscribe handler waits until the ping is handled.
/// - Assert the ping response arrives before both acknowledgments, and the second
///   subscription starts after the first one is done.
#[ntex::test]
async fn test_ping_during_subscribe() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::test_server(async move |_| {
        let log = log2.clone();
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack()))
            .protocol(async move |msg| match msg {
                ProtocolMessage::Ping(msg) => {
                    log.lock().unwrap().push("ping");
                    Ok(msg.ack())
                }
                ProtocolMessage::Subscribe(msg) => {
                    log.lock().unwrap().push("subscribe");
                    while !log.lock().unwrap().contains(&"ping") {
                        sleep(Millis(10)).await;
                    }
                    log.lock().unwrap().push("done");
                    Ok::<_, TestError>(msg.ack())
                }
                _ => Ok(msg.disconnect()),
            })
            .build(connect)
    });

    let (io, codec) = handshake(&srv).await;
    for id in [1, 2] {
        io.encode(
            Encoded::Packet(Packet::Subscribe(codec::Subscribe {
                packet_id: pid(id),
                id: None,
                user_properties: Default::default(),
                topic_filters: vec![(
                    ByteString::from_static("a"),
                    sub_opts(QoS::AtLeastOnce, false),
                )],
            })),
            &codec,
        )
        .unwrap();
    }
    io.encode(Encoded::Packet(Packet::PingRequest), &codec)
        .unwrap();

    let recv = async || {
        let pkt = timeout(Millis(2000), io.recv(&codec)).await;
        packet(pkt.expect("packet is not received").unwrap().unwrap())
    };
    assert_eq!(recv().await, Packet::PingResponse);
    for id in [1, 2] {
        assert!(matches!(recv().await, Packet::SubscribeAck(ack) if ack.packet_id == pid(id)));
    }
    assert_eq!(
        *log.lock().unwrap(),
        ["subscribe", "ping", "done", "subscribe", "done"]
    );
}

/// STATEMENT: Disabling problem information omits acknowledgment properties and reason strings.
///
/// HOW:
/// - Connect with `request_problem_info` disabled and no packet-size limit, and repeat with it
///   enabled.
/// - Have the server attach a user property and a reason to a QoS 1 acknowledgment; assert both
///   are absent in the first acknowledgment and present in the second one.
#[ntex::test]
async fn test_request_problem_info() {
    let srv = server::test_server(async move |_| {
        MqttServer::new(async move |p: Publish| {
            Ok::<_, TestError>(
                p.ack()
                    .properties(|props| props.push(("name".into(), "value".into())))
                    .reason("TEST".into()),
            )
        })
        .build(async move |con: Connect| Ok::<_, ()>(con.ack(St)))
    });

    for enabled in [false, true] {
        let client = try_connect_client(
            client::Connect::new(srv.addr())
                .client_id("user")
                .packet(|pkt| pkt.request_problem_info = enabled),
        )
        .await
        .unwrap();

        let sink = client.sink();

        ntex::rt::spawn(client.start_default());

        let res = sink
            .publish(ByteString::from_static("topic"))
            .send_at_least_once(Bytes::new())
            .await
            .unwrap();
        if enabled {
            assert_eq!(res.properties, [("name".into(), "value".into())]);
            assert_eq!(res.reason_string, Some("TEST".into()));
        } else {
            assert!(res.properties.is_empty());
            assert!(res.reason_string.is_none());
        }
    }
}

/// STATEMENT: Subscription rejection acknowledgments preserve the configured status and reason
/// string.
///
/// HOW:
/// - Fail the requested filter with `ImplementationSpecificError` and set an acknowledgment
///   reason.
/// - Send a subscription and compare the complete acknowledgment, including its packet
///   identifier and reason string.
#[ntex::test]
async fn test_suback_with_reason() -> std::io::Result<()> {
    let srv = server::test_server(async move |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack()))
            .protocol(async move |msg| match msg {
                ProtocolMessage::Subscribe(mut msg) => {
                    msg.iter_mut().for_each(|mut s| {
                        s.fail(codec::SubscribeAckReason::ImplementationSpecificError)
                    });
                    Ok::<_, TestError>(msg.ack_reason("some reason".into()).ack())
                }
                _ => Ok(msg.disconnect()),
            })
            .build(connect)
    });

    let (io, codec) = handshake(&srv).await;

    io.send(
        Packet::Subscribe(codec::Subscribe {
            packet_id: pid(1),
            topic_filters: vec![(
                "topic1".into(),
                codec::SubscriptionOptions {
                    qos: codec::QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: codec::RetainHandling::AtSubscribe,
                },
            )],
            id: None,
            user_properties: codec::UserProperties::default(),
        })
        .into(),
        &codec,
    )
    .await
    .unwrap();
    let pkt = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(
        packet(pkt),
        Packet::SubscribeAck(codec::SubscribeAck {
            packet_id: pid(1),
            status: vec![codec::SubscribeAckReason::ImplementationSpecificError],
            properties: codec::UserProperties::default(),
            reason_string: Some("some reason".into()),
        })
    );

    Ok(())
}

/// STATEMENT: A buffered publish and following disconnect are both delivered to the configured
/// handlers.
///
/// HOW:
/// - Send a connect, then buffer a publish and disconnect before flushing and dropping the raw
///   connection.
/// - Assert that both the publish flag and disconnect flag were set.
#[ntex::test]
async fn test_handle_incoming() -> std::io::Result<()> {
    let publish = Arc::new(AtomicBool::new(false));
    let publish2 = publish.clone();
    let disconnect = Arc::new(AtomicBool::new(false));
    let disconnect2 = disconnect.clone();

    let srv = server::test_server(async move |_| {
        let publish = publish2.clone();
        let disconnect = disconnect2.clone();
        MqttServer::new(async move |p: Publish| {
            publish.store(true, Relaxed);
            Ok::<_, TestError>(p.ack())
        })
        .protocol(async move |msg| match msg {
            ProtocolMessage::Disconnect(msg) => {
                disconnect.store(true, Relaxed);
                Ok::<_, TestError>(msg.ack())
            }
            _ => Ok(msg.disconnect()),
        })
        .build(connect)
    });

    let (io, codec) = connect_raw(&srv).await;
    io.encode(Encoded::Publish(pkt_publish(), Some(Bytes::new())), &codec)
        .unwrap();
    io.encode(
        Packet::Disconnect(Box::new(codec::Disconnect {
            reason_code: codec::DisconnectReasonCode::ReceiveMaximumExceeded,
            session_expiry_interval_secs: None,
            server_reference: None,
            reason_string: None,
            user_properties: Default::default(),
        }))
        .into(),
        &codec,
    )
    .unwrap();
    io.flush(true).await.unwrap();
    sleep(Duration::from_millis(50)).await;
    drop(io);
    sleep(Duration::from_millis(50)).await;

    assert!(publish.load(Relaxed));
    assert!(disconnect.load(Relaxed));

    Ok(())
}

/// Closes a connection while the server cannot take more publishes and reports whether the
/// waiting publish was handled after that.
async fn publish_handled_after_close(
    publish_qos: QoS,
    handle_qos_after_disconnect: Option<QoS>,
) -> bool {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let (log, log2) = (log2.clone(), log2.clone());
        MqttServer::new(async move |con: &Session<St>| {
            let (sink, log) = (con.sink().clone(), log.clone());
            Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                // the first publish exceeds the size limit until the connection is closed,
                // packets sent to the closed peer reset the connection
                if p.publish_topic() == "first" {
                    while sink
                        .publish("test")
                        .send_at_most_once(Bytes::new())
                        .await
                        .is_ok()
                    {
                        sleep(Millis(10)).await;
                    }
                }
                log.lock().unwrap().push(p.publish_topic().to_string());
                Ok::<_, TestError>(p.ack())
            }))
        })
        .protocol(async move |msg| match msg {
            ProtocolMessage::Disconnect(msg) => {
                log2.lock().unwrap().push("disconnect".to_string());
                Ok::<_, TestError>(msg.ack())
            }
            _ => Ok(msg.disconnect()),
        })
        .build(connect)
    })
    .config(
        SharedCfg::new("MQTT").add(
            MqttServiceConfig::new()
                .set_max_qos(QoS::ExactlyOnce)
                .set_max_receive_size(1)
                .set_handle_qos_after_disconnect(handle_qos_after_disconnect),
        ),
    )
    .start();

    let (io, codec) = handshake(&srv).await;
    let packet_id = (publish_qos != QoS::AtMostOnce).then_some(1);
    for pkt in [
        pkt_publish_to("first", QoS::AtMostOnce, None),
        pkt_publish_to("second", publish_qos, packet_id),
    ] {
        io.encode(Encoded::Publish(pkt, None), &codec).unwrap();
    }
    io.encode(Encoded::Packet(codec::Disconnect::default().into()), &codec)
        .unwrap();
    io.flush(true).await.unwrap();
    io.close();
    drop(io);

    // DISCONNECT is handled after both publishes
    wait_until(|| log.lock().unwrap().iter().any(|p| p == "disconnect")).await;
    let log = log.lock().unwrap();
    match log.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["first", "second", "disconnect"] => true,
        ["first", "disconnect"] => false,
        _ => panic!("unexpected order {log:?}"),
    }
}

/// STATEMENT: A publish received before the connection closes is handled after that only if its
/// QoS does not exceed the configured threshold, and is dropped by default.
///
/// HOW:
/// - Let the first publish exceed the receive size limit until the connection is closed, so the
///   second one is dispatched after that.
/// - Combine every publish QoS with every threshold, including none, and check whether the second
///   publish is handled.
/// - In all cases the helper requires the first publish and the disconnect to be handled, in the
///   order they were sent.
#[ntex::test]
async fn test_handle_incoming_after_disconnect() {
    let all = [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce];
    for max_qos in [None, Some(all[0]), Some(all[1]), Some(all[2])] {
        for qos in all {
            assert_eq!(
                publish_handled_after_close(qos, max_qos).await,
                max_qos.is_some_and(|max_qos| qos <= max_qos),
                "publish {qos:?}, threshold {max_qos:?}"
            );
        }
    }
}

/// STATEMENT: Publishing above the server's maximum QoS produces a protocol violation and a
/// specific disconnect reason.
///
/// HOW:
/// - Limit the server to QoS 0 and capture protocol violations in its control service.
/// - Send a QoS 1 publish and assert `QosNotSupported` together with the violation flag.
#[ntex::test]
async fn test_max_qos() -> std::io::Result<()> {
    let violated = Arc::new(AtomicBool::new(false));
    let violated2 = violated.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let violated = violated2.clone();
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack()))
            .control(async move |msg| {
                if let Control::Stop(Reason::Protocol(err)) = msg
                    && let error::MqttProtocolError::ProtocolViolation(_) = err.get_ref()
                {
                    violated.store(true, Relaxed);
                    Ok(Some(
                        codec::Packet::from(codec::Disconnect::from_proto_error(err.get_ref()))
                            .into(),
                    ))
                } else {
                    Ok::<_, TestError>(None)
                }
            })
            .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_qos(QoS::AtMostOnce)))
    .start();

    let (io, codec) = handshake(&srv).await;

    io.encode(Encoded::Publish(pkt_publish(), None), &codec)
        .unwrap();
    let pkt = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(
        packet(pkt),
        Packet::Disconnect(Box::new(codec::Disconnect {
            reason_code: codec::DisconnectReasonCode::QosNotSupported,
            ..Default::default()
        }))
    );
    assert!(violated.load(Relaxed));

    Ok(())
}

/// STATEMENT: A server that advertises no retained-message support rejects retained QoS 0 and
/// QoS 1 publishes.
///
/// HOW:
/// - Set `retain_available` to `false` and verify the advertised capability on each connection.
/// - Send retained messages at both QoS levels and assert `RetainNotSupported` disconnects.
#[ntex::test]
async fn test_retain_not_available() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
            async |msg: Connect| {
                Ok::<_, TestError>(msg.ack(St).with(|ack| ack.retain_available = false))
            },
        )
    });

    // RETAIN is not allowed for any QoS [MQTT-3.2.2-14]
    for qos in [QoS::AtMostOnce, QoS::AtLeastOnce] {
        let (io, codec) = connect_raw(&srv).await;
        let ack = io.recv(&codec).await.unwrap().unwrap();
        let Packet::ConnectAck(ack) = packet(ack) else {
            panic!()
        };
        assert!(!ack.retain_available);

        let pkt = codec::Publish {
            retain: true,
            qos,
            packet_id: if qos == QoS::AtMostOnce {
                None
            } else {
                NonZeroU16::new(1)
            },
            ..pkt_publish()
        };
        io.send(Encoded::Publish(pkt, None), &codec).await.unwrap();
        let pkt = io.recv(&codec).await.unwrap().unwrap();
        assert_eq!(
            packet(pkt),
            Packet::Disconnect(Box::new(codec::Disconnect {
                reason_code: codec::DisconnectReasonCode::RetainNotSupported,
                ..Default::default()
            })),
            "{qos:?}"
        );
    }

    Ok(())
}

/// STATEMENT: Unavailable shared and wildcard subscription capabilities produce distinct
/// disconnect reasons.
///
/// HOW:
/// - Disable shared and wildcard subscriptions in the connection acknowledgment and verify
///   both flags.
/// - Subscribe to a shared filter and a wildcard filter on separate connections; assert the
///   matching unsupported-capability reason.
#[ntex::test]
async fn test_subscription_not_available() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
            async |msg: Connect| {
                Ok::<_, TestError>(msg.ack(St).with(|ack| {
                    ack.shared_subscription_available = false;
                    ack.wildcard_subscription_available = false;
                }))
            },
        )
    });

    for (tf, reason_code) in [
        // (MQTT 5.0, 3.2.2.3.13)
        (
            "$share/group/test",
            codec::DisconnectReasonCode::SharedSubscriptionNotSupported,
        ),
        // (MQTT 5.0, 3.2.2.3.11)
        (
            "test/#",
            codec::DisconnectReasonCode::WildcardSubscriptionsNotSupported,
        ),
    ] {
        let (io, codec) = connect_raw(&srv).await;
        let ack = io.recv(&codec).await.unwrap().unwrap();
        let Packet::ConnectAck(ack) = packet(ack) else {
            panic!()
        };
        assert!(!ack.shared_subscription_available);
        assert!(!ack.wildcard_subscription_available);

        io.send(
            Encoded::Packet(Packet::Subscribe(codec::Subscribe {
                packet_id: pid(1),
                id: None,
                user_properties: codec::UserProperties::default(),
                topic_filters: vec![(
                    ByteString::from_static(tf),
                    codec::SubscriptionOptions::default(),
                )],
            })),
            &codec,
        )
        .await
        .unwrap();
        let pkt = io.recv(&codec).await.unwrap().unwrap();
        let Packet::Disconnect(pkt) = packet(pkt) else {
            panic!("{tf}")
        };
        assert_eq!(pkt.reason_code, reason_code, "{tf}");
    }

    Ok(())
}

/// STATEMENT: Closing the sink from an error handler sends one disconnect before the
/// connection ends.
///
/// HOW:
/// - Fail a server publish handler and close its sink with `ServerMoved` from the control service.
/// - Send a QoS 0 publish over a framed connection; assert one matching disconnect followed by
///   end of stream.
#[ntex::test]
async fn test_disconnect_once() -> std::io::Result<()> {
    let srv = server::test_server(async move |_| {
        MqttServer::new(async |_: Publish| Err(TestError))
            .control(async move |con: &Session<St>| {
                let sink = con.sink().clone();
                Ok::<_, Infallible>(fn_service(async move |pkt: Control<_>| {
                    if let Control::Stop(Reason::Error(_)) = pkt {
                        sink.close_with_reason(codec::Disconnect {
                            reason_code: codec::DisconnectReasonCode::ServerMoved,
                            ..Default::default()
                        });
                    }
                    Ok::<_, TestError>(None)
                }))
            })
            .build(connect)
    });

    // connect to server
    let cl = Pipeline::new(
        SharedCfg::new("client").build(),
        client::MqttConnector::new(),
    )
    .call(client::Connect::new(srv.addr()).client_id("user"))
    .await
    .unwrap()
    .into_inner();
    let client = Framed::new(cl.0, cl.1);

    client
        .send(Encoded::Publish(
            codec::Publish {
                qos: QoS::AtMostOnce,
                packet_id: None,
                topic: "test/test".into(),
                ..pkt_publish()
            },
            None,
        ))
        .await
        .unwrap();

    // Receive DISCONNECT
    let res = client.recv().await.unwrap().unwrap();
    assert!(matches!(
        res,
        codec::Decoded::Packet(codec::Packet::Disconnect(ref pkt), _)
            if pkt.reason_code == codec::DisconnectReasonCode::ServerMoved
    ));
    // IO Close
    let res = client.recv().await.unwrap();
    assert_eq!(res, None);

    Ok(())
}

/// STATEMENT: A disconnect cannot increase an initially zero session-expiry interval.
///
/// HOW:
/// - Connect with zero session expiry, then send a disconnect requesting ten seconds.
/// - Assert a `ProtocolError` disconnect, notification of the control service, and subsequent
///   connection closure.
#[ntex::test]
async fn protocol_error_session_expiry() -> std::io::Result<()> {
    let val = Arc::new(AtomicBool::new(false));
    let val2 = val.clone();
    let (tx, rx) = oneshot::channel();
    let tx = Arc::new(Mutex::new(Some(tx)));

    let srv = server::test_server(async move |_| {
        let tx = tx.clone();
        let val = val2.clone();
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack()))
            .control(async move |msg| {
                if let Control::Stop(Reason::Protocol(err)) = msg {
                    val.store(true, Relaxed);
                    let _ = tx.lock().unwrap().take().unwrap().send(());
                    Ok(Some(
                        codec::Packet::from(codec::Disconnect::from_proto_error(err.get_ref()))
                            .into(),
                    ))
                } else {
                    Ok::<_, TestError>(None)
                }
            })
            .build(connect)
    });

    // connect to server, session expiry to 0
    let io = srv.connect().await.unwrap();
    let codec = codec::Codec::default();
    io.send(
        Encoded::Packet(
            codec::Connect {
                session_expiry_interval_secs: 0,
                ..Default::default()
            }
            .client_id("user")
            .into(),
        ),
        &codec,
    )
    .await
    .unwrap();
    let _ = io.recv(&codec).await.unwrap().unwrap();

    // disconnect, session expiry is not zero
    io.send(
        Encoded::Packet(
            codec::Disconnect {
                session_expiry_interval_secs: Some(10),
                ..Default::default()
            }
            .into(),
        ),
        &codec,
    )
    .await
    .unwrap();

    let result = io.recv(&codec).await;
    assert!(
        matches!(result, Ok(Some(codec::Decoded::Packet(codec::Packet::Disconnect(ref d), _)))
                 if d.reason_code == codec::DisconnectReasonCode::ProtocolError
        ),
        "Unexpected result: {:#?}",
        result
    );

    let _ = rx.await;
    assert!(val.load(Relaxed));

    let result = io.recv(&codec).await.unwrap();
    assert_eq!(result, None);

    Ok(())
}

/// STATEMENT: Unsupported protocol levels receive a version-appropriate refusal before the
/// connection closes.
///
/// HOW:
/// - Send hand-built connect packets using protocol levels `3`, `4`, `0`, `6`, and `0xff`.
/// - Assert v3 refusal packets for levels `3` and `4`, v5 `UnsupportedProtocolVersion` packets
///   for the others, and end of stream in every case.
#[ntex::test]
async fn test_handshake_unsupported_protocol_level() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(connect)
    });
    let connect_pkt = |level| {
        [
            0x10, 0x0c, 0x00, 0x04, b'M', b'Q', b'T', b'T', level, 0x02, 0x00, 0x3c, 0x00, 0x00,
        ]
    };

    // MQTT 3.1 and 3.1.1 clients get v3 CONNACK 0x01
    for level in [3, 4] {
        let io = srv.connect().await.unwrap();
        let codec = ntex_mqtt::v3::codec::Codec::default();
        io.encode_slice(&connect_pkt(level)).unwrap();

        let ack = io.recv(&codec).await.unwrap().unwrap();
        assert_eq!(
            ack,
            ntex_mqtt::v3::codec::Decoded::Packet(
                ntex_mqtt::v3::codec::Packet::ConnectAck(ntex_mqtt::v3::codec::ConnectAck {
                    session_present: false,
                    return_code:
                        ntex_mqtt::v3::codec::ConnectAckReason::UnacceptableProtocolVersion,
                }),
                2
            )
        );
        assert!(io.recv(&codec).await.unwrap().is_none());
    }

    // other levels get v5 CONNACK 0x84
    for level in [0, 6, 0xff] {
        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::default();
        io.encode_slice(&connect_pkt(level)).unwrap();

        let ack = io.recv(&codec).await.unwrap().unwrap();
        assert_eq!(
            ack,
            Decoded::Packet(
                Packet::ConnectAck(Box::new(codec::ConnectAck {
                    reason_code: codec::ConnectAckReason::UnsupportedProtocolVersion,
                    ..Default::default()
                })),
                3
            )
        );
        assert!(io.recv(&codec).await.unwrap().is_none());
    }

    Ok(())
}

/// STATEMENT: Response Information is sent in `CONNACK` only if the client requested it.
///
/// HOW:
/// - Set Response Information in accepted and refused acknowledgments, and the opposite request
///   flag in the packet owned by the handshake service.
/// - Connect with and without the request; assert the reason code and that only the received
///   request counts.
#[ntex::test]
async fn test_handshake_response_info() {
    use codec::ConnectAckReason::{NotAuthorized, Success};

    for reason_code in [Success, NotAuthorized] {
        let srv = server::test_server(async move |_| {
            MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
                async move |mut msg: Connect| {
                    let requested = msg.packet().request_response_info;
                    msg.packet_mut().request_response_info = !requested;
                    let response_info = Some(ByteString::from_static("resp/"));
                    Ok::<_, TestError>(if reason_code == Success {
                        msg.ack(St).with(|ack| ack.response_info = response_info)
                    } else {
                        msg.fail_with(codec::ConnectAck {
                            reason_code,
                            response_info,
                            ..Default::default()
                        })
                    })
                },
            )
        });

        for (requested, expected) in [(false, None), (true, Some("resp/"))] {
            let io = srv.connect().await.unwrap();
            let codec = codec::Codec::default();
            let mut pkt = codec::Connect::default().client_id("user");
            pkt.request_response_info = requested;
            let Packet::ConnectAck(ack) = send_recv(&io, &codec, Encoded::Packet(pkt.into())).await
            else {
                panic!("CONNACK is expected");
            };
            assert_eq!(ack.reason_code, reason_code);
            assert_eq!(ack.response_info.as_deref(), expected);
        }
    }
}

/// STATEMENT: Authentication properties are sent in `CONNACK` only if the client sent an
/// authentication method.
///
/// HOW:
/// - Set the authentication method and data in accepted and refused acknowledgments, and remove
///   or add the method in the packet owned by the handshake service.
/// - Connect with and without a method; assert the reason code and that only the received method
///   counts.
#[ntex::test]
async fn test_handshake_auth_method() {
    use codec::ConnectAckReason::{NotAuthorized, Success};

    const METHOD: ByteString = ByteString::from_static("m");

    for reason_code in [Success, NotAuthorized] {
        let srv = server::test_server(async move |_| {
            MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
                async move |mut msg: Connect| {
                    let pkt = msg.packet_mut();
                    pkt.auth_method = pkt.auth_method.is_none().then_some(METHOD);
                    let ack = codec::ConnectAck {
                        reason_code,
                        auth_method: Some(METHOD),
                        auth_data: Some(Bytes::from_static(b"d")),
                        ..Default::default()
                    };
                    Ok::<_, TestError>(if reason_code == Success {
                        msg.ack(St).with(|pkt| *pkt = ack)
                    } else {
                        msg.fail_with(ack)
                    })
                },
            )
        });

        for method in [None, Some(METHOD)] {
            let io = srv.connect().await.unwrap();
            let codec = codec::Codec::default();
            let mut pkt = codec::Connect::default().client_id("user");
            pkt.auth_method = method.clone();
            let Packet::ConnectAck(ack) = send_recv(&io, &codec, Encoded::Packet(pkt.into())).await
            else {
                panic!("CONNACK is expected");
            };
            assert_eq!(ack.reason_code, reason_code);
            assert_eq!(
                ack.auth_data.as_deref(),
                method.as_ref().map(|_| b"d".as_slice())
            );
            assert_eq!(ack.auth_method, method);
        }
    }
}

/// STATEMENT: Invalid will topics and will response topics are rejected before the handshake
/// service is called.
///
/// HOW:
/// - Send raw connect packets with empty or wildcard will topics and wildcard response topics.
/// - Assert `ProtocolError` acknowledgments containing the violated requirement, connection
///   closure, and an untouched handshake flag.
/// - Send a valid will and response topic; assert a successful acknowledgment and a set
///   handshake flag.
#[ntex::test]
async fn test_handshake_invalid_will_topic() -> std::io::Result<()> {
    let called = Arc::new(AtomicBool::new(false));
    let called2 = called.clone();
    let srv = server::test_server(async move |_| {
        let called = called2.clone();
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
            async move |msg: Connect| {
                called.store(true, Relaxed);
                Ok::<_, TestError>(msg.ack(St))
            },
        )
    });
    let connect_pkt = |topic: &str, response_topic: Option<&str>| {
        let mut will_props = Vec::new();
        if let Some(t) = response_topic {
            will_props.push(0x08);
            will_props.extend_from_slice(&(t.len() as u16).to_be_bytes());
            will_props.extend_from_slice(t.as_bytes());
        }
        let mut body = vec![
            0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x06, 0x00, 0x3c, 0x00, 0x00, 0x02, b'i',
            b'd',
        ];
        body.push(will_props.len() as u8);
        body.extend(will_props);
        body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
        body.extend_from_slice(topic.as_bytes());
        body.extend_from_slice(&[0x00, 0x00]);
        let mut pkt = vec![0x10, body.len() as u8];
        pkt.extend(body);
        pkt
    };

    for (topic, response_topic, err) in [
        ("", None, error::SpecViolation::Will_4_7_3_1),
        ("a/#", None, error::SpecViolation::Will_4_7_0_1),
        ("+", Some("r/t"), error::SpecViolation::Will_4_7_0_1),
        ("t", Some("r/+"), error::SpecViolation::Will_3_3_2_14),
        ("t", Some("#"), error::SpecViolation::Will_3_3_2_14),
    ] {
        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::default();
        io.encode_slice(&connect_pkt(topic, response_topic))
            .unwrap();

        let Decoded::Packet(Packet::ConnectAck(ack), _) = io.recv(&codec).await.unwrap().unwrap()
        else {
            panic!()
        };
        assert_eq!(
            *ack,
            codec::ConnectAck {
                reason_code: codec::ConnectAckReason::ProtocolError,
                reason_string: Some(ByteString::from(err.to_string())),
                ..Default::default()
            }
        );
        assert!(io.recv(&codec).await.unwrap().is_none());
    }
    assert!(!called.load(Relaxed));

    let io = srv.connect().await.unwrap();
    let codec = codec::Codec::default();
    io.encode_slice(&connect_pkt("t", Some("r/t"))).unwrap();
    let Decoded::Packet(Packet::ConnectAck(ack), _) = io.recv(&codec).await.unwrap().unwrap()
    else {
        panic!()
    };
    assert_eq!(ack.reason_code, codec::ConnectAckReason::Success);
    assert!(called.load(Relaxed));

    Ok(())
}

/// STATEMENT: A will above the limits of the accepted `CONNACK` is rejected with the matching
/// reason and the server's limits.
///
/// HOW:
/// - Connect with wills below, at, and above the default limits and limits set by `with()`.
/// - Remove the will from the packet in the handshake service; the received will still counts.
/// - Assert the complete failed `CONNACK` and connection closure, or a successful `CONNACK`.
#[ntex::test]
async fn test_handshake_will_limits() -> std::io::Result<()> {
    use codec::ConnectAckReason::{QosNotSupported, RetainNotSupported};
    use error::SpecViolation::{Will_3_2_2_12, Will_3_2_2_13};

    let qos_err = Some((QosNotSupported, Will_3_2_2_12));
    let retain_err = Some((RetainNotSupported, Will_3_2_2_13));

    for (qos, retain, limits, expected) in [
        // default limits
        (QoS::AtLeastOnce, true, None, None),
        (QoS::ExactlyOnce, false, None, qos_err),
        // raised and lowered max qos
        (QoS::ExactlyOnce, true, Some((QoS::ExactlyOnce, true)), None),
        (
            QoS::AtLeastOnce,
            false,
            Some((QoS::AtMostOnce, true)),
            qos_err,
        ),
        // retain is not available
        (QoS::AtMostOnce, false, Some((QoS::AtMostOnce, false)), None),
        (
            QoS::AtMostOnce,
            true,
            Some((QoS::ExactlyOnce, false)),
            retain_err,
        ),
    ] {
        let srv = server::test_server(async move |_| {
            MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
                async move |mut msg: Connect| {
                    msg.packet_mut().last_will = None;
                    Ok::<_, TestError>(msg.ack(St).with(|ack| {
                        if let Some((max_qos, retain_available)) = limits {
                            ack.max_qos = max_qos;
                            ack.retain_available = retain_available;
                        }
                    }))
                },
            )
        });

        let ctx = format!("{qos:?} retain:{retain} {limits:?}");
        let (io, codec) = connect_will(&srv, qos, retain).await;
        let Packet::ConnectAck(ack) = packet(io.recv(&codec).await.unwrap().unwrap()) else {
            panic!("{ctx}")
        };
        let Some((reason_code, err)) = expected else {
            assert_eq!(ack.reason_code, codec::ConnectAckReason::Success, "{ctx}");
            continue;
        };
        let (max_qos, retain_available) = limits.unwrap_or((QoS::AtLeastOnce, true));
        assert_eq!(
            *ack,
            codec::ConnectAck {
                reason_code,
                max_qos,
                retain_available,
                reason_string: Some(ByteString::from(err.to_string())),
                ..Default::default()
            },
            "{ctx}"
        );
        assert!(io.recv(&codec).await.unwrap().is_none(), "{ctx}");
    }

    Ok(())
}

/// STATEMENT: QoS 0 publishes started by the handshake service are written after `CONNACK`
/// [MQTT-3.2.0-1].
///
/// HOW:
/// - Start a complete and a streamed QoS 0 publish from the handshake service and delay its
///   acknowledgment.
/// - Assert that a raw client receives `CONNACK` first, then both publishes.
#[ntex::test]
async fn test_handshake_publish_order() {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
            async |msg: Connect| {
                let sink = msg.sink();
                rt::spawn(async move { sink.publish("a").send_at_most_once("1".into()).await });
                let sink = msg.sink();
                rt::spawn(async move {
                    let stream = sink.publish("b").stream_at_most_once(1).await.unwrap();
                    stream.send("2".into()).await.unwrap();
                });
                sleep(Millis(50)).await;
                Ok::<_, TestError>(msg.ack(St))
            },
        )
    });

    let (io, codec) = connect_raw(&srv).await;
    assert!(matches!(
        io.recv(&codec).await.unwrap().unwrap(),
        Decoded::Packet(Packet::ConnectAck(_), _)
    ));
    let mut topics = Vec::new();
    while topics.len() < 2 {
        let pkt = timeout(Millis(1000), io.recv(&codec)).await.unwrap();
        if let Decoded::Publish(pkt, ..) = pkt.unwrap().unwrap() {
            topics.push(pkt.topic);
        }
    }
    topics.sort();
    assert_eq!(topics, ["a", "b"]);
}

/// STATEMENT: Sends started by the handshake service fail if the handshake does not complete.
///
/// HOW:
/// - Start a readiness wait, a QoS 0 and a QoS 1 publish from the handshake service, all of them
///   wait for the handshake.
/// - Accept a connection with a will above the maximum QoS, refuse the connection, return a
///   service error, or drop the connection future.
/// - Assert that the wait returns `false` and both publishes fail.
#[ntex::test]
async fn test_failed_handshake_releases_sink() {
    for stage in ["will", "refused", "error", "dropped"] {
        let failed = Rc::new(Cell::new(0));
        let failed2 = failed.clone();
        let srv = MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
            async move |msg: Connect| {
                let (sink, cnt) = (msg.sink(), failed2.clone());
                rt::spawn(async move {
                    let ready = sink.ready().await;
                    cnt.set(cnt.get() + usize::from(!ready));
                });
                let (sink, cnt) = (msg.sink(), failed2.clone());
                rt::spawn(async move {
                    let res = sink.publish("test").send_at_most_once(Bytes::new()).await;
                    cnt.set(cnt.get() + usize::from(res.is_err()));
                });
                let (sink, cnt) = (msg.sink(), failed2.clone());
                rt::spawn(async move {
                    let res = sink.publish("test").send_at_least_once(Bytes::new()).await;
                    cnt.set(cnt.get() + usize::from(res.is_err()));
                });
                sleep(Millis(25)).await;
                assert_eq!(failed2.get(), 0);
                match stage {
                    "will" => Ok(msg.ack(St)),
                    "refused" => Ok(msg.failed(codec::ConnectAckReason::NotAuthorized)),
                    "error" => Err(TestError),
                    _ => std::future::pending().await,
                }
            },
        );

        let (client, server) = IoTest::create();
        client.remote_buffer_cap(1024);
        server.remote_buffer_cap(1024);
        let client = ntex::io::Io::new(client, SharedCfg::default());
        let mut pkt = codec::Connect::default().client_id("user");
        pkt.last_will = Some(last_will(QoS::ExactlyOnce, false));
        client
            .send(Encoded::Packet(pkt.into()), &codec::Codec::default())
            .await
            .unwrap();

        let server = ntex::io::Io::new(server, SharedCfg::default());
        let srv = Pipeline::new((), srv);
        let res = timeout(Millis(250), srv.call(server.boxed())).await;
        assert_eq!(res.is_err(), stage == "dropped");
        assert!(!matches!(res, Ok(Ok(()))));
        assert!(
            poll_until(|| failed.get() == 3).await,
            "{stage}: {} of 3 sends failed",
            failed.get()
        );
    }
}

/// STATEMENT: Subscription and unsubscription sends are allowed on client sinks but not server
/// sinks.
///
/// HOW:
/// - Attempt both sends from the server session and record their results.
/// - Perform both operations from the client and assert successful acknowledgment statuses and
///   two server-side `NotAllowed` errors.
#[ntex::test]
async fn test_subscribe_client_only() {
    let server_res = Arc::new(Mutex::new(Vec::new()));
    let server_res2 = server_res.clone();
    let srv = server::test_server(async move |_| {
        let server_res = server_res2.clone();
        MqttServer::new(move |ses: &Session<St>| {
            let sink = ses.sink().clone();
            let server_res = server_res.clone();
            async move {
                // MQTT 5.0, 3.8 and 3.10: a server does not send SUBSCRIBE or UNSUBSCRIBE
                let res = sink
                    .subscribe(None)
                    .topic_filter("a".into(), codec::SubscriptionOptions::default())
                    .send()
                    .await
                    .map(|_| ());
                server_res.lock().unwrap().push(res);
                let res = sink
                    .unsubscribe()
                    .topic_filter("a".into())
                    .send()
                    .await
                    .map(|_| ());
                server_res.lock().unwrap().push(res);
                Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                    Ok::<_, TestError>(p.ack())
                }))
            }
        })
        .protocol(async move |msg| match msg {
            ProtocolMessage::Subscribe(mut msg) => {
                for mut sub in &mut msg {
                    sub.subscribe(codec::QoS::AtLeastOnce);
                }
                Ok::<_, TestError>(msg.ack())
            }
            msg => Ok(msg.ack()),
        })
        .build(connect)
    });

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    let ack = sink
        .subscribe(None)
        .topic_filter("a".into(), codec::SubscriptionOptions::default())
        .send()
        .await
        .unwrap();
    assert_eq!(ack.status, vec![codec::SubscribeAckReason::GrantedQos1]);
    let ack = sink
        .unsubscribe()
        .topic_filter("a".into())
        .send()
        .await
        .unwrap();
    assert_eq!(ack.status, vec![codec::UnsubscribeAckReason::Success]);

    assert_eq!(
        &server_res.lock().unwrap()[..],
        [
            Err(error::SendPacketError::NotAllowed),
            Err(error::SendPacketError::NotAllowed)
        ]
    );
}

/// STATEMENT: Invalid handshake traffic is rejected without invoking the handshake service or
/// preventing later connections.
///
/// HOW:
/// - Send non-connect first packets, malformed connects, an unsupported level, invalid wills,
///   and an early peer close.
/// - Check silent closure where appropriate, version or protocol refusal acknowledgments
///   otherwise, and no handshake-service calls.
/// - Complete a valid handshake, exchange a ping, and assert exactly one handshake-service call.
#[ntex::test]
async fn test_handshake_rejected() {
    let called = Arc::new(AtomicUsize::new(0));
    let called2 = called.clone();
    let srv = server::test_server(async move |_| {
        let called = called2.clone();
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
            async move |msg: Connect| {
                called.fetch_add(1, Relaxed);
                Ok::<_, TestError>(msg.ack(St))
            },
        )
    });

    // the first packet must be CONNECT, the connection is closed without a response
    for pkt in [
        Encoded::Packet(Packet::PingRequest),
        Encoded::Packet(Packet::PingResponse),
        Encoded::Publish(pkt_publish(), None),
    ] {
        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::default();
        io.send(pkt, &codec).await.unwrap();
        assert!(io.recv(&codec).await.unwrap().is_none());
    }

    // a malformed CONNECT is not answered with a CONNACK, only an unsupported
    // protocol level is
    let io = srv.connect().await.unwrap();
    let codec = codec::Codec::default();
    io.encode_slice(&[
        0x10, 0x0c, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x01, 0x00, 0x3c, 0x00, 0x00,
    ])
    .unwrap();
    assert!(io.recv(&codec).await.unwrap().is_none());

    // an unsupported protocol level is answered with a CONNACK
    let io = srv.connect().await.unwrap();
    let codec = codec::Codec::default();
    io.encode_slice(&[
        0x10, 0x0d, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x06, 0x02, 0x00, 0x3c, 0x00, 0x00, 0x00,
    ])
    .unwrap();
    let Some(Decoded::Packet(Packet::ConnectAck(ack), _)) = io.recv(&codec).await.unwrap() else {
        panic!("connect ack is expected")
    };
    assert_eq!(
        ack.reason_code,
        codec::ConnectAckReason::UnsupportedProtocolVersion
    );
    assert!(io.recv(&codec).await.unwrap().is_none());

    // a last will that violates the specification is rejected with a CONNACK,
    // such a CONNECT is built by hand, the encoder rejects it
    for connect in [
        // the will topic contains a wildcard
        &[
            0x10, 0x16, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x06, 0x00, 0x3c, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x03, b'a', b'/', b'#', 0x00, 0x01, b'x',
        ][..],
        // the response topic of the will contains a wildcard
        &[
            0x10, 0x1a, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x06, 0x00, 0x3c, 0x00, 0x00,
            0x00, 0x06, 0x08, 0x00, 0x03, b'b', b'/', b'+', 0x00, 0x01, b'a', 0x00, 0x01, b'x',
        ][..],
    ] {
        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::default();
        io.encode_slice(connect).unwrap();
        let Some(Decoded::Packet(Packet::ConnectAck(ack), _)) = io.recv(&codec).await.unwrap()
        else {
            panic!("connect ack is expected")
        };
        assert_eq!(ack.reason_code, codec::ConnectAckReason::ProtocolError);
        assert!(
            ack.reason_string.unwrap().starts_with("[MQTT-"),
            "the violated requirement is reported"
        );
        assert!(io.recv(&codec).await.unwrap().is_none());
    }

    // the peer is gone before CONNECT is received
    let io = srv.connect().await.unwrap();
    io.shutdown().await.unwrap();

    // the handshake service was never called, the server is still usable
    assert_eq!(called.load(Relaxed), 0);
    let (io, codec) = handshake(&srv).await;
    assert_eq!(
        send_recv(&io, &codec, Encoded::Packet(Packet::PingRequest)).await,
        Packet::PingResponse
    );
    assert_eq!(called.load(Relaxed), 1);
}

/// STATEMENT: Packets following a disconnect in the same buffered write are ignored.
///
/// HOW:
/// - Buffer a disconnect followed by ping, authentication, subscription, unsubscription, and
///   publish packets.
/// - Assert closure without acknowledgments, no publish-handler calls, and only the disconnect
///   in the protocol log.
#[ntex::test]
async fn test_packets_after_disconnect() {
    let published = Arc::new(AtomicUsize::new(0));
    let published2 = published.clone();
    let proto = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let proto2 = proto.clone();

    let srv = server::test_server(async move |_| {
        let (published, proto) = (published2.clone(), proto2.clone());
        MqttServer::new(move |p: Publish| {
            let published = published.clone();
            async move {
                published.fetch_add(1, Relaxed);
                Ok::<_, TestError>(p.ack())
            }
        })
        .protocol(move |msg: ProtocolMessage| {
            let proto = proto.clone();
            async move {
                proto.lock().unwrap().push(match msg {
                    ProtocolMessage::Auth(_) => "auth",
                    ProtocolMessage::Subscribe(_) => "subscribe",
                    ProtocolMessage::Unsubscribe(_) => "unsubscribe",
                    ProtocolMessage::Disconnect(_) => "disconnect",
                    ProtocolMessage::Ping(_) => "ping",
                    ProtocolMessage::PublishRelease(_) => "pubrel",
                });
                Ok::<_, TestError>(msg.ack())
            }
        })
        .build(async |msg: Connect| Ok::<_, TestError>(msg.ack(St)))
    });

    let (io, codec) = handshake(&srv).await;
    // the packets are written at once, the server decodes them all
    for pkt in [
        Encoded::Packet(Packet::Disconnect(Box::default())),
        Encoded::Packet(Packet::PingRequest),
        Encoded::Packet(Packet::Auth(Box::new(codec::Auth {
            auth_method: Some(ByteString::from_static("m")),
            ..Default::default()
        }))),
        Encoded::Packet(Packet::Subscribe(codec::Subscribe {
            packet_id: pid(1),
            id: None,
            user_properties: Default::default(),
            topic_filters: vec![(
                ByteString::from_static("a"),
                sub_opts(QoS::AtLeastOnce, false),
            )],
        })),
        Encoded::Packet(Packet::Unsubscribe(codec::Unsubscribe {
            packet_id: pid(2),
            user_properties: Default::default(),
            topic_filters: vec![ByteString::from_static("a")],
        })),
        Encoded::Publish(pkt_publish_to("a", QoS::AtLeastOnce, Some(3)), None),
    ] {
        io.encode(pkt, &codec).unwrap();
    }

    // no ack is sent for any of them and the connection is closed
    assert!(
        timeout(Millis(500), io.recv(&codec))
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    assert_eq!(published.load(Relaxed), 0);
    assert_eq!(*proto.lock().unwrap(), vec!["disconnect"]);
}

/// STATEMENT: `DISCONNECT` returned by a protocol handler is sent before the connection closes,
/// unless the peer already sent one.
///
/// HOW:
/// - Return `disconnect` for a ping, `disconnect_with` for a subscription and for an incoming
///   disconnect.
/// - Send each packet on a separate connection. Assert the returned `DISCONNECT` and the end of
///   stream, and only the end of stream for the incoming disconnect.
#[ntex::test]
async fn test_protocol_disconnect() {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack()))
            .protocol(async |msg: ProtocolMessage| {
                Ok::<_, TestError>(match msg {
                    ProtocolMessage::Ping(_) => msg.disconnect(),
                    _ => msg.disconnect_with(codec::Disconnect::new(
                        codec::DisconnectReasonCode::ServerBusy,
                    )),
                })
            })
            .build(connect)
    });

    let subscribe = Packet::Subscribe(codec::Subscribe {
        packet_id: pid(1),
        id: None,
        user_properties: Default::default(),
        topic_filters: vec![("a".into(), sub_opts(QoS::AtMostOnce, false))],
    });
    for (pkt, reason) in [
        (
            Packet::PingRequest,
            codec::DisconnectReasonCode::NormalDisconnection,
        ),
        (subscribe, codec::DisconnectReasonCode::ServerBusy),
    ] {
        let (io, codec) = handshake(&srv).await;
        assert_eq!(
            send_recv(&io, &codec, Encoded::Packet(pkt)).await,
            codec::Disconnect::new(reason).into()
        );
        assert!(io.recv(&codec).await.unwrap().is_none());
    }

    // a DISCONNECT is never answered with a DISCONNECT
    let (io, codec) = handshake(&srv).await;
    io.send(Encoded::Packet(Packet::Disconnect(Box::default())), &codec)
        .await
        .unwrap();
    assert!(io.recv(&codec).await.unwrap().is_none());
}
