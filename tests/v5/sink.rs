use super::*;

/// STATEMENT: An oversized server QoS 1 publish reports a local encoding error without
/// breaking client-to-server publishing.
///
/// HOW:
/// - Connect with a 30-byte packet maximum and attempt a server publish containing oversized
///   user properties.
/// - Assert `EncodeError::OverMaxPacketSize` for the server send and a successful client QoS 1
///   publish.
#[ntex::test]
async fn test_sink_encoder_error_pub_qos1() {
    let result = Arc::new(Mutex::new(None));
    let result2 = result.clone();
    let srv = server::test_server(async move |_| {
        let result = result2.clone();
        MqttServer::new(async move |p: Publish| {
            sleep(Duration::from_millis(50)).await;
            Ok::<_, TestError>(p.ack())
        })
        .control(async move |msg| {
            if let Control::Stop(Reason::Protocol(_)) = msg {
                Ok::<_, TestError>(None)
            } else {
                Ok(Some(
                    codec::Packet::from(codec::Disconnect::default()).into(),
                ))
            }
        })
        .build(async move |con: Connect| {
            let builder = con.sink().publish("test").properties(|props| {
                props.user_properties.push((
                    "ssssssssssssssssssssssssssssssssssss".into(),
                    "ssssssssssssssssssssssssssssssssssss".into(),
                ));
            });
            let result = result.clone();
            ntex::rt::spawn(async move {
                let res = builder.send_at_least_once(Bytes::new()).await;
                *result.lock().unwrap() = Some(res);
            });
            Ok::<_, TestError>(con.ack(St))
        })
    });

    // connect to server
    let client = try_connect_client(
        client::Connect::new(srv.addr())
            .client_id("user")
            .max_packet_size(30),
    )
    .await
    .unwrap();

    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    let res = sink
        .publish(ByteString::from_static("topic"))
        .send_at_least_once(Bytes::new())
        .await;
    assert!(res.is_ok());
    assert_eq!(
        *result.lock().unwrap(),
        Some(Err(error::SendPacketError::Encode(
            error::EncodeError::OverMaxPacketSize
        )))
    );
}

/// STATEMENT: An oversized server QoS 0 publish reports a local encoding error without
/// preventing a later client publish.
///
/// HOW:
/// - Start a server publish during the handshake, with properties exceeding the client's 30-byte
///   packet maximum.
/// - Finish connecting, assert `EncodeError::OverMaxPacketSize` and a successful client QoS 1
///   publish.
#[ntex::test]
async fn test_sink_encoder_error_pub_qos0() {
    let result = Arc::new(Mutex::new(None));
    let result2 = result.clone();
    let srv = server::test_server(async move |_| {
        let result = result2.clone();
        MqttServer::new(async move |p: Publish| {
            sleep(Duration::from_millis(50)).await;
            Ok::<_, TestError>(p.ack())
        })
        .control(async move |msg| {
            if let Control::Stop(Reason::Protocol(_)) = msg {
                Ok::<_, TestError>(None)
            } else {
                Ok(Some(
                    codec::Packet::from(codec::Disconnect::default()).into(),
                ))
            }
        })
        .build(async move |con: Connect| {
            let builder = con.sink().publish("test").properties(|props| {
                props.user_properties.push((
                    "ssssssssssssssssssssssssssssssssssss".into(),
                    "ssssssssssssssssssssssssssssssssssss".into(),
                ));
            });
            let result = result.clone();
            rt::spawn(async move {
                let res = builder.send_at_most_once(Bytes::new()).await;
                *result.lock().unwrap() = Some(res);
            });
            Ok::<_, TestError>(con.ack(St))
        })
    });

    // connect to server
    let client = try_connect_client(
        client::Connect::new(srv.addr())
            .client_id("user")
            .max_packet_size(30),
    )
    .await
    .unwrap();

    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    let res = sink
        .publish(ByteString::from_static("topic"))
        .send_at_least_once(Bytes::new())
        .await;
    assert!(res.is_ok());
    assert_eq!(
        *result.lock().unwrap(),
        Some(Err(error::SendPacketError::Encode(
            error::EncodeError::OverMaxPacketSize
        )))
    );
}

/// STATEMENT: A server sink can publish successfully after a local QoS 1 encoding failure.
///
/// HOW:
/// - Connect with a 30-byte packet maximum and install a client route that acknowledges server
///   publishes.
/// - Have the server send an oversized publish followed by a valid one; assert the encoding
///   error and subsequent success.
/// - Send a client QoS 1 message and assert both its success and the server recovery flag.
#[ntex::test]
async fn test_sink_success_after_encoder_error_qos1() {
    let success = Arc::new(AtomicBool::new(false));
    let success2 = success.clone();

    let srv = server::test_server(async move |_| {
        let success = success2.clone();
        MqttServer::new(async move |p: Publish| {
            sleep(Duration::from_millis(50)).await;
            Ok::<_, TestError>(p.ack())
        })
        .control(async move |msg| {
            if let Control::Stop(Reason::Protocol(_)) = msg {
                Ok::<_, TestError>(None)
            } else {
                Ok(Some(
                    codec::Packet::from(codec::Disconnect::default()).into(),
                ))
            }
        })
        .build(async move |con: Connect| {
            let sink = con.sink().clone();
            let success = success.clone();

            ntex::rt::spawn(async move {
                let builder = sink.publish("test").properties(|props| {
                    props.user_properties.push((
                        "ssssssssssssssssssssssssssssssssssss".into(),
                        "ssssssssssssssssssssssssssssssssssss".into(),
                    ));
                });
                let res = builder.send_at_least_once(Bytes::new()).await;
                assert_eq!(
                    res,
                    Err(error::SendPacketError::Encode(
                        error::EncodeError::OverMaxPacketSize
                    ))
                );

                let res = sink.publish("test").send_at_least_once(Bytes::new()).await;
                assert!(res.is_ok());
                success.store(true, Relaxed);
            });
            Ok::<_, TestError>(con.ack(St))
        })
    });

    // connect to server
    let client = try_connect_client(
        client::Connect::new(srv.addr())
            .client_id("user")
            .max_packet_size(30),
    )
    .await
    .unwrap();

    let sink = client.sink();

    /// Acknowledges server publishes routed to the recovery test client.
    async fn publish(pkt: Publish) -> Result<PublishAck, TestError> {
        Ok(pkt.ack())
    }

    let router = client.resource("test", publish);
    ntex::rt::spawn(router.start_default());

    let res = sink
        .publish(ByteString::from_static("topic"))
        .send_at_least_once(Bytes::new())
        .await;
    assert!(res.is_ok());
    assert!(success.load(Relaxed));
}

/// STATEMENT: A server sink remains unready during the handshake and becomes ready after
/// connection acknowledgment.
///
/// HOW:
/// - Spawn a waiter that polls `ready` during the handshake, assert that it is pending and
///   `is_ready` is `false` before the handshake completes.
/// - The waiter publishes once `ready` completes, with the readiness state as the payload.
/// - Compare the connection acknowledgment and assert that the next packet is that publish.
#[ntex::test]
async fn test_sink_ready() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
            async move |packet: Connect| {
                let sink = packet.sink().clone();
                let (tx, rx) = oneshot::channel();
                ntex::rt::spawn(async move {
                    let mut ready = Box::pin(sink.ready());
                    let pending = lazy(|cx| ready.as_mut().poll(cx)).await.is_pending();
                    tx.send(pending && !sink.is_ready()).unwrap();

                    let ready = ready.await && sink.is_ready();
                    sink.publish("/test")
                        .send_at_most_once(Bytes::from(format!("ready: {ready}")))
                        .await
                        .unwrap();
                });
                assert!(rx.await.unwrap());

                Ok::<_, TestError>(packet.ack(St))
            },
        )
    });

    // connect to server
    let (io, codec) = connect_raw(&srv).await;
    let ack = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(
        packet(ack),
        Packet::ConnectAck(Box::new(codec::ConnectAck {
            max_qos: QoS::AtLeastOnce,
            receive_max: pid(16),
            topic_alias_max: 32,
            server_keepalive_sec: Some(30),
            max_packet_size: Some(256 * 1024),
            ..Default::default()
        }))
    );

    let res = timeout(Millis(2000), io.recv(&codec)).await.unwrap();
    let Some(Decoded::Publish(pkt, payload, ..)) = res.unwrap() else {
        panic!("publish is not received");
    };
    assert_eq!(pkt.topic, "/test");
    assert_eq!(payload, Bytes::from_static(b"ready: true"));

    Ok(())
}

/// STATEMENT: Nonblocking QoS 1 publishes report their acknowledgments through the registered
/// callback.
///
/// HOW:
/// - Register `publish_ack_cb` and queue two publishes with `send_at_least_once_no_block`.
/// - Await a third ordinary publish and assert success for every send.
/// - Check that the callback received identifiers `1` and `2` without a disconnected indication.
#[ntex::test]
async fn test_sink_publish_noblock() -> std::io::Result<()> {
    let srv = server::test_server(async move |_| {
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    let results = Rc::new(RefCell::new(Vec::new()));
    let results2 = results.clone();

    sink.publish_ack_cb(move |pkt, disconnected| {
        assert!(!disconnected);
        results2.borrow_mut().push(pkt.packet_id);
    });

    let res = sink
        .publish(ByteString::from_static("test1"))
        .send_at_least_once_no_block(Bytes::new());
    assert!(res.is_ok());

    let res = sink
        .publish(ByteString::from_static("test2"))
        .send_at_least_once_no_block(Bytes::new());
    assert!(res.is_ok());

    let res = sink
        .publish(ByteString::from_static("test3"))
        .send_at_least_once(Bytes::new())
        .await;
    assert!(res.is_ok());

    assert_eq!(*results.borrow(), &[pid(1), pid(2)]);

    sink.close();
    Ok(())
}

/// Marks cancellation and consumes its one-shot notification sender when the handler is dropped.
struct SetOnDrop(Arc<AtomicBool>, Option<::oneshot::Sender<()>>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Relaxed);
        let _ = self.1.take().unwrap().send(());
    }
}

/// STATEMENT: Closing the server sink drops an in-flight publish handler rather than waiting
/// for its long sleep.
///
/// HOW:
/// - Hold a `SetOnDrop` guard in a publish handler, close its sink, and sleep for 999 seconds.
/// - Trigger a client publish, wait for the guard's notification, and assert its drop flag.
#[ntex::test]
async fn test_publish_sink_disconnect() -> std::io::Result<()> {
    let val = Arc::new(AtomicBool::new(false));
    let val2 = val.clone();
    let (tx, rx) = ::oneshot::channel();
    let tx = Arc::new(Mutex::new(Some(tx)));

    let srv = server::test_server(async move |_| {
        let tx = tx.clone();
        let val = val2.clone();
        MqttServer::new(async move |con: &Session<St>| {
            let tx = tx.clone();
            let val = val.clone();
            let sink = con.sink().clone();

            Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                let _st = SetOnDrop(val.clone(), tx.lock().unwrap().take());
                sink.close();
                sleep(Seconds(999)).await;
                Ok::<_, TestError>(p.ack())
            }))
        })
        .build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    let _ = sink
        .publish(ByteString::from_static("test1"))
        .send_at_least_once(Bytes::new())
        .await;

    let _ = rx.await;
    assert!(val.load(Relaxed));

    Ok(())
}

/// STATEMENT: Closing the server sink eventually reports peer loss to the control service.
///
/// HOW:
/// - Schedule server sink closure one second after session creation and perform a client publish.
/// - Wait for the control service to receive `Reason::PeerGone` and assert its notification flag.
#[ntex::test]
async fn test_peergone_after_sink_disconnect() -> std::io::Result<()> {
    let val = Arc::new(AtomicBool::new(false));
    let val2 = val.clone();
    let (tx, rx) = oneshot::channel();
    let tx = Arc::new(Mutex::new(Some(tx)));

    let srv = server::test_server(async move |_| {
        let tx = tx.clone();
        let val = val2.clone();
        MqttServer::new(async move |con: &Session<St>| {
            let sink = con.sink().clone();
            rt::spawn(async move {
                sleep(Seconds(1)).await;
                sink.close();
            });
            Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                Ok::<_, TestError>(p.ack())
            }))
        })
        .control(async move |pkt: Control<_>| {
            if let Control::Stop(Reason::PeerGone(_)) = pkt {
                val.store(true, Relaxed);
                let _ = tx.lock().unwrap().take().unwrap().send(());
            }
            Ok::<_, TestError>(None)
        })
        .build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    let _ = sink
        .publish(ByteString::from_static("test1"))
        .send_at_least_once(Bytes::new())
        .await;

    let _ = rx.await;
    assert!(val.load(Relaxed));

    Ok(())
}

/// STATEMENT: Closing a server sink without a reason still drops its pending publish handler.
///
/// HOW:
/// - Hold a notifying drop guard in a publish handler that calls `close_with_no_reason` before
///   a long sleep.
/// - Trigger the handler with a client publish, wait for the drop notification, and assert its
///   flag.
#[ntex::test]
async fn test_sink_close_with_no_reason() -> std::io::Result<()> {
    let val = Arc::new(AtomicBool::new(false));
    let val2 = val.clone();
    let (tx, rx) = ::oneshot::channel();
    let tx = Arc::new(Mutex::new(Some(tx)));

    let srv = server::test_server(async move |_| {
        let tx = tx.clone();
        let val = val2.clone();
        MqttServer::new(async move |con: &Session<St>| {
            let tx = tx.clone();
            let val = val.clone();
            let sink = con.sink().clone();

            Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                let _st = SetOnDrop(val.clone(), tx.lock().unwrap().take());
                sink.close_with_no_reason();
                sleep(Seconds(999)).await;
                Ok::<_, TestError>(p.ack())
            }))
        })
        .build(connect)
    });

    // connect to server
    let client = Pipeline::new(
        SharedCfg::new("client").build(),
        client::MqttConnector::new(),
    )
    .call(client::Connect::new(srv.addr()).client_id("user"))
    .await
    .unwrap();

    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    let _ = sink
        .publish(ByteString::from_static("test1"))
        .send_at_least_once(Bytes::new())
        .await;

    let _ = rx.await;
    assert!(val.load(Relaxed));

    Ok(())
}

/// STATEMENT: Client sink builders preserve packet options and streamed payloads, and
/// readiness ends after forced closure.
///
/// HOW:
/// - Check initial readiness and credit, then send subscriptions and unsubscriptions with
///   explicit identifiers and properties.
/// - Assert acknowledgment identifiers and statuses, then send retained and streamed QoS 1 and
///   QoS 0 publishes.
/// - Compare the server log for all options and complete payloads; force closure and assert
///   both readiness checks fail.
#[ntex::test]
async fn test_client_sink_api() {
    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let log2 = log.clone();

    let srv = server::test_server(async move |_| {
        let (log, log3) = (log2.clone(), log2.clone());
        MqttServer::new(move |p: Publish| {
            let log = log.clone();
            async move {
                let pkt = p.packet().clone();
                let payload = p.read_all().await.unwrap();
                log.lock().unwrap().push(format!(
                    "publish {} retain={} expiry={:?} props={:?} {payload:?}",
                    pkt.topic,
                    pkt.retain,
                    pkt.properties.message_expiry_interval,
                    pkt.properties.user_properties
                ));
                Ok::<_, TestError>(p.ack())
            }
        })
        .protocol(move |msg: ProtocolMessage| {
            let log = log3.clone();
            async move {
                Ok::<_, TestError>(match msg {
                    ProtocolMessage::Subscribe(mut sub) => {
                        log.lock().unwrap().push(format!(
                            "subscribe id={:?} props={:?}",
                            sub.packet().id,
                            sub.packet().user_properties
                        ));
                        for mut s in sub.iter_mut() {
                            let qos = s.options().qos;
                            s.confirm(qos);
                        }
                        sub.ack()
                    }
                    ProtocolMessage::Unsubscribe(unsub) => {
                        log.lock().unwrap().push(format!(
                            "unsubscribe props={:?}",
                            unsub.packet().user_properties
                        ));
                        unsub.ack()
                    }
                    msg => msg.ack(),
                })
            }
        })
        .build(connect)
    });

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    rt::spawn(client.start(async |msg: client::ProtocolMessage| Ok::<_, ()>(msg.ack())));

    // the sink is ready for a new publish
    assert!(sink.is_ready());
    assert!(sink.ready().await);
    assert!(!sink.is_disconnect_recv());
    assert_eq!(sink.credit(), 16);
    assert!(format!("{sink:?}").contains("MqttSink"));

    // subscribe builder
    let sub = sink
        .subscribe(NonZeroU32::new(7))
        .packet_id(3)
        .topic_filter(
            ByteString::from_static("a"),
            sub_opts(QoS::AtLeastOnce, false),
        )
        .topic_filter(
            ByteString::from_static("b"),
            sub_opts(QoS::AtMostOnce, false),
        )
        .property(ByteString::from_static("k"), ByteString::from_static("v"));
    assert!(format!("{sub:?}").contains("SubscribeBuilder"));
    assert!(sub.size() > 0);
    let ack = sub.send().await.unwrap();
    assert_eq!(ack.packet_id, pid(3));
    assert_eq!(
        ack.status,
        vec![
            codec::SubscribeAckReason::GrantedQos1,
            codec::SubscribeAckReason::GrantedQos0
        ]
    );

    // unsubscribe builder
    let unsub = sink
        .unsubscribe()
        .packet_id(4)
        .topic_filter(ByteString::from_static("a"))
        .property(ByteString::from_static("k"), ByteString::from_static("v"));
    assert!(format!("{unsub:?}").contains("UnsubscribeBuilder"));
    assert!(unsub.size() > 0);
    let ack = unsub.send().await.unwrap();
    assert_eq!(ack.packet_id, pid(4));
    assert_eq!(ack.status, vec![codec::UnsubscribeAckReason::Success]);

    // publish builder, properties are set before and after it is built
    let mut builder = sink
        .publish("p")
        .dup(false)
        .retain(true)
        .properties(|p| p.message_expiry_interval = Some(30));
    builder.set_properties(|p| {
        p.user_properties
            .push((ByteString::from_static("k"), ByteString::from_static("v")))
    });
    assert!(format!("{builder:?}").contains("PublishBuilder"));
    assert!(builder.size(3) > 3);
    builder
        .send_at_least_once(Bytes::from_static(b"abc"))
        .await
        .unwrap();

    // streamed publish, the payload is sent in chunks
    let (fut, stream) = sink.publish("stream").packet_id(9).stream_at_least_once(6);
    assert!(format!("{stream:?}").contains("StreamingPayload"));
    let send = async {
        stream.send(Bytes::from_static(b"abc")).await.unwrap();
        stream.send(Bytes::from_static(b"def")).await.unwrap();
    };
    let (ack, ()) = join(fut, send).await;
    assert_eq!(ack.unwrap().packet_id, pid(9));

    // QoS0 streamed publish
    let stream = sink
        .publish("stream0")
        .stream_at_most_once(3)
        .await
        .unwrap();
    stream.send(Bytes::from_static(b"xyz")).await.unwrap();

    wait_until(|| log.lock().unwrap().len() == 5).await;
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "subscribe id=Some(7) props=[(\"k\", \"v\")]".to_owned(),
            "unsubscribe props=[(\"k\", \"v\")]".to_owned(),
            "publish p retain=true expiry=Some(30) props=[(\"k\", \"v\")] b\"abc\"".to_owned(),
            "publish stream retain=false expiry=None props=[] b\"abcdef\"".to_owned(),
            "publish stream0 retain=false expiry=None props=[] b\"xyz\"".to_owned(),
        ]
    );

    // the connection is aborted
    sink.force_close();
    wait_until(|| !sink.is_open()).await;
    assert!(!sink.is_ready());
    assert!(!sink.ready().await);
}

/// STATEMENT: The client sink does not exceed the topic alias maximum from `CONNACK`. A larger
/// alias is removed if the topic is present, otherwise only that publish fails.
///
/// HOW:
/// - Connect to a server that accepts aliases up to `5` and records received topics and aliases.
/// - Send aliases `5` and `6` with a topic, then alias `5` without one, and check that the server
///   gets every topic, but not alias `6`.
/// - Send alias `6` without a topic using every send method, and expect `OverMaxTopicAlias`.
/// - Check that send credit is unchanged and the next publish is delivered.
#[ntex::test]
async fn test_client_sink_topic_alias_max() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let log = log2.clone();
        MqttServer::new(async move |p: Publish| {
            let alias = p.packet().properties.topic_alias.map(NonZeroU16::get);
            log.lock()
                .unwrap()
                .push((p.publish_topic().to_owned(), alias));
            Ok::<_, TestError>(p.ack())
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_topic_alias(5)))
    .start();

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    rt::spawn(client.start_default());

    let publish = |topic: &'static str, alias| {
        sink.publish(topic)
            .properties(|props| props.topic_alias = Some(pid(alias)))
    };
    let payload = Bytes::from_static(b"data");

    for (topic, alias) in [("a", 5), ("b", 6), ("", 5)] {
        publish(topic, alias)
            .send_at_least_once(payload.clone())
            .await
            .unwrap();
    }

    let credit = sink.credit();
    let err = error::SendPacketError::Encode(error::EncodeError::OverMaxTopicAlias);

    let res = publish("", 6).send_at_most_once(payload.clone()).await;
    assert_eq!(res.unwrap_err(), err);
    let res = publish("", 6).stream_at_most_once(4).await;
    assert_eq!(res.err(), Some(err));
    let res = publish("", 6).send_at_least_once(payload.clone()).await;
    assert_eq!(res.unwrap_err(), err);
    let res = publish("", 6).send_at_least_once_no_block(payload.clone());
    assert_eq!(res.unwrap_err(), err);
    let res = publish("", 6).send_exactly_once(payload.clone()).await;
    assert_eq!(res.err(), Some(err));
    let (fut, stream) = publish("", 6).stream_at_least_once(4);
    let (res, sent) = join(fut, stream.send(payload.clone())).await;
    assert_eq!(res.unwrap_err(), err);
    assert_eq!(sent, Err(error::SendPacketError::StreamingCancelled));

    assert_eq!(sink.credit(), credit);
    sink.publish("c").send_at_least_once(payload).await.unwrap();

    assert_eq!(
        *log.lock().unwrap(),
        [
            ("a".to_owned(), Some(5)),
            ("b".to_owned(), None),
            ("a".to_owned(), Some(5)),
            ("c".to_owned(), None),
        ]
    );
}

/// STATEMENT: A publish with only a topic alias fails if no publish has set the alias on this
/// connection, and the connection stays open.
///
/// HOW:
/// - Connect to a server that accepts aliases up to `70` and packets up to `64` bytes, and
///   records received topics.
/// - Send alias `1` alone before it is set, and after a publish that sets it is rejected as too
///   big. Expect `UnknownTopicAlias` and unchanged send credit.
/// - Set alias `65` with a streamed publish, and check that alias `1` still fails.
/// - Set alias `1`. Check that both work alone, while their neighbours `2` and `66` still fail.
/// - Check that alias `1` is unknown to a second connection, and that the server gets every
///   successful publish.
#[ntex::test]
async fn test_client_sink_unknown_topic_alias() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let log = log2.clone();
        MqttServer::new(async move |p: Publish| {
            log.lock().unwrap().push(p.publish_topic().to_owned());
            p.read_all().await.unwrap();
            Ok::<_, TestError>(p.ack())
        })
        .build(connect)
    })
    .config(
        SharedCfg::new("MQTT").add(
            MqttServiceConfig::new()
                .set_max_topic_alias(70)
                .set_max_size(64),
        ),
    )
    .start();

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    rt::spawn(client.start_default());

    let publish = |topic: &'static str, alias| {
        sink.publish(topic)
            .properties(|props| props.topic_alias = Some(pid(alias)))
    };
    let payload = Bytes::from_static(b"data");
    let credit = sink.credit();
    let err = error::SendPacketError::Encode(error::EncodeError::UnknownTopicAlias);

    let res = publish("", 1).send_at_most_once(payload.clone()).await;
    assert_eq!(res, Err(err));

    // the publish that sets the alias is not sent
    let res = publish("a", 1)
        .send_at_least_once(Bytes::from(vec![0; 64]))
        .await;
    assert_eq!(
        res.unwrap_err(),
        error::SendPacketError::Encode(error::EncodeError::OverMaxPacketSize)
    );
    let res = publish("", 1).send_at_least_once(payload.clone()).await;
    assert_eq!(res.unwrap_err(), err);
    assert_eq!(sink.credit(), credit);

    let stream = publish("b", 65).stream_at_most_once(4).await.unwrap();
    stream.send(payload.clone()).await.unwrap();
    let res = publish("", 1).send_at_most_once(payload.clone()).await;
    assert_eq!(res, Err(err));
    for (topic, alias) in [("a", 1), ("", 1), ("", 65)] {
        publish(topic, alias)
            .send_at_least_once(payload.clone())
            .await
            .unwrap();
    }
    for alias in [2, 66] {
        let res = publish("", alias).send_at_most_once(payload.clone()).await;
        assert_eq!(res, Err(err), "alias: {alias}");
    }

    let client = connect_client(srv.addr()).await;
    let sink2 = client.sink();
    rt::spawn(client.start_default());
    let res = sink2
        .publish("")
        .properties(|props| props.topic_alias = Some(pid(1)))
        .send_at_most_once(payload.clone())
        .await;
    assert_eq!(res, Err(err));

    for (sink, topic) in [(&sink, "c"), (&sink2, "d")] {
        sink.publish(topic)
            .send_at_least_once(payload.clone())
            .await
            .unwrap();
    }
    assert_eq!(*log.lock().unwrap(), ["b", "a", "a", "b", "c", "d"]);
}

/// STATEMENT: A topic alias is not usable alone while the publish that sets it waits for send
/// credit, so a later `QoS 0` publish does not reach the peer before it.
///
/// HOW:
/// - Connect to a server that allows one publish in flight, and keep it in flight with a gate.
/// - Queue a QoS 1 publish that sets alias `1`, then send the alias alone with `QoS 0` and
///   expect `UnknownTopicAlias`.
/// - Open the gate, wait for the queued publish, and check that the alias alone is delivered.
#[ntex::test]
async fn test_client_sink_topic_alias_waits_for_credit() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(AtomicBool::new(false));
    let (log2, gate2) = (log.clone(), gate.clone());

    let srv = server::TestServerBuilder::new(async move |_| {
        let (log, gate) = (log2.clone(), gate2.clone());
        MqttServer::new(async move |p: Publish| {
            log.lock().unwrap().push(p.publish_topic().to_owned());
            wait_until(|| gate.load(Relaxed)).await;
            Ok::<_, TestError>(p.ack())
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_receive(1)))
    .start();

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    rt::spawn(client.start_default());

    let publish = |topic: &'static str| {
        sink.publish(topic)
            .properties(|props| props.topic_alias = Some(pid(1)))
    };

    let first = rt::spawn(sink.publish("first").send_at_least_once(Bytes::new()));
    wait_until(|| sink.credit() == 0).await;

    let set = publish("a").send_at_least_once(Bytes::new());
    let (set, ()) = join(set, async {
        let res = publish("").send_at_most_once(Bytes::new()).await;
        assert_eq!(
            res,
            Err(error::SendPacketError::Encode(
                error::EncodeError::UnknownTopicAlias
            ))
        );
        gate.store(true, Relaxed);
    })
    .await;
    set.unwrap();
    first.await.unwrap().unwrap();

    publish("").send_at_least_once(Bytes::new()).await.unwrap();
    assert_eq!(*log.lock().unwrap(), ["first", "a", "a"]);
}

/// STATEMENT: The client sink does not send a publish above the maximum QoS from `CONNACK`, or a
/// retained publish if the server does not support them. Only that publish fails.
///
/// HOW:
/// - Connect to servers without retain support, with maximum QoS `0` and `1`, that record received
///   publishes.
/// - Use every send method above the maximum QoS, then every other one with the retain flag, and
///   expect `QosNotSupported` or `RetainNotSupported`.
/// - Check that send credit is unchanged and the server gets only the next valid publish.
#[ntex::test]
async fn test_client_sink_connack_limits() {
    for max_qos in [QoS::AtMostOnce, QoS::AtLeastOnce] {
        let log = Arc::new(Mutex::new(Vec::new()));
        let log2 = log.clone();

        let srv = server::test_server(async move |_| {
            let log = log2.clone();
            MqttServer::new(async move |p: Publish| {
                log.lock().unwrap().push(p.publish_topic().to_owned());
                Ok::<_, TestError>(p.ack())
            })
            .build(async move |msg: Connect| {
                Ok::<_, TestError>(msg.ack(St).with(|ack| {
                    ack.max_qos = max_qos;
                    ack.retain_available = false;
                }))
            })
        });

        let client = connect_client(srv.addr()).await;
        let sink = client.sink();
        rt::spawn(client.start_default());

        let payload = Bytes::from_static(b"data");
        let credit = sink.credit();
        let qos_err = error::SendPacketError::Encode(error::EncodeError::QosNotSupported);
        let retain_err = error::SendPacketError::Encode(error::EncodeError::RetainNotSupported);

        let publish = || sink.publish("a").retain(true);
        let res = publish().send_at_most_once(payload.clone()).await;
        assert_eq!(res, Err(retain_err));
        let res = publish().stream_at_most_once(4).await;
        assert_eq!(res.err(), Some(retain_err));

        let (retain, err) = if max_qos == QoS::AtMostOnce {
            (false, qos_err)
        } else {
            (true, retain_err)
        };
        let publish = || sink.publish("a").retain(retain);
        let res = publish().send_at_least_once(payload.clone()).await;
        assert_eq!(res.unwrap_err(), err);
        let res = publish().send_at_least_once_no_block(payload.clone());
        assert_eq!(res, Err(err));
        let (fut, stream) = publish().stream_at_least_once(4);
        let (res, sent) = join(fut, stream.send(payload.clone())).await;
        assert_eq!(res.unwrap_err(), err);
        assert_eq!(sent, Err(error::SendPacketError::StreamingCancelled));

        let res = sink.publish("a").send_exactly_once(payload.clone()).await;
        assert_eq!(res.err(), Some(qos_err));

        assert_eq!(sink.credit(), credit);
        if max_qos == QoS::AtMostOnce {
            sink.publish("b").send_at_most_once(payload).await.unwrap();
        } else {
            sink.publish("b").send_at_least_once(payload).await.unwrap();
        }
        wait_until(|| !log.lock().unwrap().is_empty()).await;
        assert_eq!(*log.lock().unwrap(), ["b"]);
        assert!(sink.is_open());
    }
}

/// STATEMENT: A client publish with subscription identifiers fails without closing the
/// connection, a server can send them.
///
/// HOW:
/// - Let the server accept any QoS, record received topics, and answer each publish with one that
///   has an identifier.
/// - Use every client send method with an identifier; expect `MalformedPacket` and unchanged send
///   credit.
/// - Send a publish without identifiers; check that the server gets only this one, and the client
///   receives the identifier of the answer.
#[ntex::test]
async fn test_client_sink_subscription_ids() {
    let id = NonZeroU32::new(7).unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::test_server(async move |_| {
        let log = log2.clone();
        MqttServer::new(async move |con: &Session<St>| {
            let sink = con.sink().clone();
            let log = log.clone();
            Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                log.lock().unwrap().push(p.publish_topic().to_owned());
                sink.publish("answer")
                    .properties(|props| props.subscription_ids.push(id))
                    .send_at_most_once(Bytes::new())
                    .await
                    .unwrap();
                Ok::<_, TestError>(p.ack())
            }))
        })
        .build(async |msg: Connect| {
            Ok::<_, TestError>(msg.ack(St).with(|ack| ack.max_qos = QoS::ExactlyOnce))
        })
    });

    let answers = Rc::new(RefCell::new(Vec::new()));
    let answers2 = answers.clone();
    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    let router = client.resource("answer", async move |p: Publish| {
        answers2
            .borrow_mut()
            .push(p.packet().properties.subscription_ids.clone());
        Ok::<_, TestError>(p.ack())
    });
    rt::spawn(router.start_default());

    let payload = Bytes::from_static(b"data");
    let credit = sink.credit();
    let err = error::SendPacketError::Encode(error::EncodeError::MalformedPacket);
    let publish = || {
        sink.publish("a")
            .properties(|props| props.subscription_ids.push(id))
    };

    let res = publish().send_at_most_once(payload.clone()).await;
    assert_eq!(res, Err(err));
    let res = publish().stream_at_most_once(4).await;
    assert_eq!(res.err(), Some(err));
    let res = publish().send_at_least_once(payload.clone()).await;
    assert_eq!(res.unwrap_err(), err);
    let res = publish().send_at_least_once_no_block(payload.clone());
    assert_eq!(res, Err(err));
    let (fut, stream) = publish().stream_at_least_once(4);
    let (res, sent) = join(fut, stream.send(payload.clone())).await;
    assert_eq!(res.unwrap_err(), err);
    assert_eq!(sent, Err(error::SendPacketError::StreamingCancelled));
    let res = publish().send_exactly_once(payload.clone()).await;
    assert_eq!(res.err(), Some(err));
    assert_eq!(sink.credit(), credit);

    sink.publish("b").send_at_least_once(payload).await.unwrap();
    wait_until(|| !answers.borrow().is_empty()).await;
    assert_eq!(*log.lock().unwrap(), ["b"]);
    assert_eq!(*answers.borrow(), [[id]]);
    assert!(sink.is_open());
}

/// STATEMENT: The maximum QoS and retain support sent in `CONNACK` limit only the client, the
/// server can still send any publish.
///
/// HOW:
/// - Connect a client that records publishes to a server with maximum QoS `0` and no retain support.
/// - Send a retained QoS 1 publish from the server, and expect it to be delivered and acknowledged.
#[ntex::test]
async fn test_server_sink_ignores_connack_limits() {
    let result = Arc::new(Mutex::new(None));
    let result2 = result.clone();

    let srv = server::test_server(async move |_| {
        let result = result2.clone();
        MqttServer::new(async |p: Publish| Ok::<_, TestError>(p.ack())).build(
            async move |msg: Connect| {
                let sink = msg.sink();
                let result = result.clone();
                rt::spawn(async move {
                    sink.ready().await;
                    let publish = sink.publish("a").retain(true);
                    let res = publish.send_at_least_once(Bytes::new()).await;
                    *result.lock().unwrap() = Some(res.map(|ack| ack.reason_code));
                });
                Ok::<_, TestError>(msg.ack(St).with(|ack| {
                    ack.max_qos = QoS::AtMostOnce;
                    ack.retain_available = false;
                }))
            },
        )
    });

    let log = Rc::new(RefCell::new(Vec::new()));
    let log2 = log.clone();
    let client = connect_client(srv.addr()).await;
    let router = client.resource("a", async move |p: Publish| {
        log2.borrow_mut().push((p.qos(), p.retain()));
        Ok::<_, TestError>(p.ack())
    });
    rt::spawn(router.start_default());

    wait_until(|| result.lock().unwrap().is_some()).await;
    let res = result.lock().unwrap().take();
    assert_eq!(res, Some(Ok(codec::PublishAckReason::Success)));
    assert_eq!(*log.borrow(), [(QoS::AtLeastOnce, true)]);
}

/// STATEMENT: The server sink does not exceed the topic alias maximum from `CONNECT`, so a
/// received publish with an alias can be forwarded to any client.
///
/// HOW:
/// - Let the server send every received packet back unchanged, then send its alias without a topic.
/// - Publish topic `a` with alias `1` from raw clients that accept no aliases, and aliases up to `1`.
/// - Expect the forwarded topic without the alias and `OverMaxTopicAlias` for the first client,
///   and both publishes with the alias for the second one.
#[ntex::test]
async fn test_server_sink_topic_alias_max() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::test_server(async move |_| {
        let log = log2.clone();
        MqttServer::new(async move |con: &Session<St>| {
            let sink = con.sink().clone();
            let log = log.clone();
            Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                let mut pkt = p.packet().clone();
                sink.publish_pkt(pkt.clone())
                    .send_at_most_once(Bytes::new())
                    .await
                    .unwrap();

                pkt.topic = ByteString::new();
                let res = sink.publish_pkt(pkt).send_at_most_once(Bytes::new()).await;
                log.lock().unwrap().push(res);
                Ok::<_, TestError>(p.ack())
            }))
        })
        .build(connect)
    });

    let err = error::SendPacketError::Encode(error::EncodeError::OverMaxTopicAlias);
    for (max, forwarded, result) in [
        (0, vec![("a", None)], Err(err)),
        (1, vec![("a", Some(pid(1))), ("", Some(pid(1)))], Ok(())),
    ] {
        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::default();
        let mut pkt = codec::Connect::default().client_id("user");
        pkt.topic_alias_max = max;
        let res = send_recv(&io, &codec, Encoded::Packet(pkt.into())).await;
        assert!(matches!(res, Packet::ConnectAck(_)), "{res:?}");

        let mut pkt = pkt_publish_to("a", QoS::AtMostOnce, None);
        pkt.properties.topic_alias = Some(pid(1));
        io.send(Encoded::Publish(pkt, None), &codec).await.unwrap();

        for (topic, alias) in forwarded {
            let Decoded::Publish(pkt, ..) = io.recv(&codec).await.unwrap().unwrap() else {
                panic!("PUBLISH is expected");
            };
            assert_eq!(pkt.topic, topic);
            assert_eq!(pkt.properties.topic_alias, alias);
        }

        wait_until(|| !log.lock().unwrap().is_empty()).await;
        assert_eq!(log.lock().unwrap().pop(), Some(result));
        // the connection is still open
        let res = send_recv(&io, &codec, Encoded::Packet(Packet::PingRequest)).await;
        assert_eq!(res, Packet::PingResponse);
    }
}
