#![allow(clippy::unwrap_used)] // Test harness helpers fail fast.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

use mqtt_blood_facade::{BridgeClient, BridgeResult, BridgeWrite, Broker, bridge_options};

fn await_write(client: &BridgeClient) -> BridgeWrite {
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(write) = client.take_write().unwrap() {
            return write;
        }
        assert!(Instant::now() < end, "missing bridge write");
        thread::sleep(Duration::from_millis(1));
    }
}
fn await_result(client: &BridgeClient) -> BridgeResult {
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(result) = client.poll_result().unwrap() {
            return result;
        }
        assert!(Instant::now() < end, "missing bridge result");
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn partial_writes_remain_single_flight_and_eof_follows_buffered_bytes() {
    let mut options = bridge_options("script".into(), false);
    options.input_capacity = 8;
    let client = BridgeClient::new(options).unwrap();
    client.start_connect().unwrap();
    assert!(client.start_poll(0).is_err());
    let mut sent = Vec::new();
    loop {
        let pending = await_write(&client);
        assert!(client.take_write().unwrap().is_none());
        sent.push(pending.bytes[0]);
        assert!(client.complete_write(pending.id, 1, false).unwrap());
        assert!(!client.complete_write(pending.id, 1, false).unwrap());
        // CONNECT announces its fixed-header frame length in byte 1 here.
        if sent.len() >= 2 && sent.len() == usize::from(sent[1]) + 2 {
            break;
        }
    }
    assert_eq!(sent[0], 0x10);
    assert_eq!(client.feed_input(vec![0x20, 2, 0, 0]).unwrap(), 4);
    client.finish_input().unwrap();
    assert!(client.feed_input(vec![0]).is_err());
    assert!(matches!(
        await_result(&client),
        BridgeResult::Connected {
            session_present: false
        }
    ));
    client.start_poll(10).unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Failed { .. }));
    assert!(client.start_poll(10).is_err());
}

#[test]
fn bounded_input_and_close_cancel_idle_or_queued_operations() {
    let mut options = bridge_options("bounded".into(), false);
    options.input_capacity = 4;
    let client = BridgeClient::new(options).unwrap();
    assert_eq!(client.input_remaining().unwrap(), 4);
    assert_eq!(client.feed_input(vec![1, 2, 3]).unwrap(), 3);
    assert_eq!(client.input_remaining().unwrap(), 1);
    assert!(client.feed_input(vec![4, 5]).is_err());
    assert_eq!(client.feed_input(vec![4]).unwrap(), 4);
    assert_eq!(client.input_remaining().unwrap(), 0);
    client.start_connect().unwrap();
    client.close();
    assert!(matches!(await_result(&client), BridgeResult::Failed { .. }));
    assert!(client.poll_result().is_err());
    assert!(client.start_connect().is_err());
}

#[test]
fn timed_out_or_invalid_write_never_reopens_session() {
    for invalid in [false, true] {
        let mut options = bridge_options("deadline".into(), false);
        options.write_timeout_ms = if invalid { 1000 } else { 20 };
        let client = BridgeClient::new(options).unwrap();
        client.start_connect().unwrap();
        let pending = await_write(&client);
        if invalid {
            assert!(client.complete_write(pending.id, 0, false).is_err());
        } else {
            thread::sleep(Duration::from_millis(100));
            assert!(!client.complete_write(pending.id, 1, false).unwrap());
        }
        assert!(matches!(await_result(&client), BridgeResult::Failed { .. }));
        assert!(client.start_connect().is_err());
    }
}

fn drive(client: &BridgeClient, socket: &mut TcpStream) -> BridgeResult {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(Instant::now() < deadline, "bridge did not complete");
        if let Some(result) = client.poll_result().unwrap() {
            return result;
        }
        if let Some(write) = client.take_write().unwrap() {
            // Deliberately report partial progress to exercise write_all.
            let n = socket
                .write(&write.bytes[..write.bytes.len().min(4096)])
                .unwrap();
            assert!(client.complete_write(write.id, n as u32, false).unwrap());
        }
        let mut input = [0; 4096];
        match socket.read(&mut input) {
            Ok(0) => {
                if client.finish_input().is_err() {
                    return client
                        .poll_result()
                        .unwrap()
                        .expect("terminal result after EOF race");
                }
            }
            Ok(n) => {
                if client.feed_input(input[..n].to_vec()).is_err() {
                    return client
                        .poll_result()
                        .unwrap()
                        .expect("terminal result after input race");
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("socket error {e}"),
        }
        thread::sleep(Duration::from_millis(1));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bridge_transfers_real_broker_traffic_without_foreign_callbacks() {
    let broker = Broker::new("127.0.0.1".into(), 0, true);
    broker.start().await.unwrap();
    let port = broker.bound_port().unwrap();
    tokio::task::spawn_blocking(move || {
        let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
        socket.set_nonblocking(true).unwrap();
        let client = BridgeClient::new(bridge_options("bridge-real".into(), false)).unwrap();
        client.start_connect().unwrap();
        assert!(matches!(
            drive(&client, &mut socket),
            BridgeResult::Connected { .. }
        ));
        client.start_subscribe("bridge/topic".into(), 1).unwrap();
        assert!(matches!(
            drive(&client, &mut socket),
            BridgeResult::Subscribed
        ));
        client
            .start_publish("bridge/topic".into(), b"hello".to_vec(), 1, false)
            .unwrap();
        assert!(matches!(
            drive(&client, &mut socket),
            BridgeResult::Published
        ));
        client.start_poll(1000).unwrap();
        let BridgeResult::Polled {
            message: Some(message),
        } = drive(&client, &mut socket)
        else {
            panic!("missing message")
        };
        assert_eq!(message.payload, b"hello");
        assert!(
            client
                .start_publish("bridge/topic".into(), vec![7; 65_537], 0, false)
                .is_err()
        );
        let large = vec![0x5a; 65_536];
        client
            .start_publish("bridge/topic".into(), large.clone(), 1, false)
            .unwrap();
        assert!(matches!(
            drive(&client, &mut socket),
            BridgeResult::Published
        ));
        client.start_poll(1000).unwrap();
        let BridgeResult::Polled {
            message: Some(message),
        } = drive(&client, &mut socket)
        else {
            panic!("missing large message")
        };
        assert_eq!(message.payload, large);
        client.start_unsubscribe("bridge/topic".into()).unwrap();
        assert!(matches!(
            drive(&client, &mut socket),
            BridgeResult::Unsubscribed
        ));
        client.start_disconnect().unwrap();
        assert!(matches!(
            drive(&client, &mut socket),
            BridgeResult::Disconnected
        ));
    })
    .await
    .unwrap();
    broker.stop().await.unwrap();
}

#[test]
fn close_wakes_a_claimed_write_and_fences_late_completion() {
    let client = BridgeClient::new(bridge_options("close-write".into(), false)).unwrap();
    client.start_connect().unwrap();
    let pending = await_write(&client);
    client.close();
    assert!(matches!(await_result(&client), BridgeResult::Failed { .. }));
    assert!(!client.complete_write(pending.id, 1, false).unwrap());
    assert!(client.take_write().unwrap().is_none());
    assert!(client.poll_result().is_err());
}

#[test]
fn read_timeout_does_not_discard_data_arriving_later() {
    let client = BridgeClient::new(bridge_options("late-read".into(), false)).unwrap();
    client.start_connect().unwrap();
    let request = await_write(&client);
    assert!(
        client
            .complete_write(request.id, request.bytes.len() as u32, false)
            .unwrap()
    );
    // The blocking client performs 50ms reads while waiting for CONNACK. This
    // response arrives after at least one such timeout but must not be lost.
    thread::sleep(Duration::from_millis(100));
    client.feed_input(vec![0x20, 2, 0, 0]).unwrap();
    assert!(matches!(
        await_result(&client),
        BridgeResult::Connected { .. }
    ));
    client.close();
}

#[test]
fn bridge_recovers_acknowledged_message_after_inbox_overflow() {
    let mut options = bridge_options("drain".into(), false);
    options.max_inbox_messages = 1;
    let client = BridgeClient::new(options).unwrap();
    client.start_connect().unwrap();
    let connect = await_write(&client);
    assert!(
        client
            .complete_write(connect.id, connect.bytes.len() as u32, false)
            .unwrap()
    );
    // Coalesced CONNACK and two QoS 1 messages in one input batch.
    client
        .feed_input(vec![
            0x20, 2, 0, 0, 0x32, 6, 0, 1, b'a', 0, 41, b'X', 0x32, 6, 0, 1, b'b', 0, 42, b'Y',
        ])
        .unwrap();
    assert!(matches!(
        await_result(&client),
        BridgeResult::Connected { .. }
    ));
    client.start_poll(100).unwrap();
    let ack = await_write(&client);
    assert_eq!(ack.bytes, [0x40, 2, 0, 41]);
    assert!(
        client
            .complete_write(ack.id, ack.bytes.len() as u32, false)
            .unwrap()
    );
    assert!(matches!(
        await_result(&client),
        BridgeResult::DrainRequired { .. }
    ));
    assert!(
        client
            .start_publish("out".into(), vec![], 0, false)
            .is_err()
    );
    client.start_poll(100).unwrap();
    let BridgeResult::Polled {
        message: Some(message),
    } = await_result(&client)
    else {
        panic!("lost acknowledged message")
    };
    assert_eq!(message.topic, "a");
    assert_eq!(message.payload, [b'X']);
    client.start_poll(100).unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Drained));
    assert!(client.start_poll(100).is_err());
}

#[test]
fn bridge_write_failure_preserves_queued_messages_for_drain() {
    let client = BridgeClient::new(bridge_options("write-fail-drain".into(), false)).unwrap();
    client.start_connect().unwrap();
    let connect = await_write(&client);
    client
        .complete_write(connect.id, connect.bytes.len() as u32, false)
        .unwrap();
    client
        .feed_input(vec![
            0x20, 2, 0, 0, 0x32, 6, 0, 1, b'a', 0, 41, b'X', 0x32, 6, 0, 1, b'b', 0, 42, b'Y',
        ])
        .unwrap();
    assert!(matches!(
        await_result(&client),
        BridgeResult::Connected { .. }
    ));
    client.start_poll(100).unwrap();
    let first_ack = await_write(&client);
    assert_eq!(first_ack.bytes, [0x40, 2, 0, 41]);
    client
        .complete_write(first_ack.id, first_ack.bytes.len() as u32, false)
        .unwrap();
    let second_ack = await_write(&client);
    assert_eq!(second_ack.bytes, [0x40, 2, 0, 42]);
    assert!(client.complete_write(second_ack.id, 0, true).is_err());
    assert!(matches!(
        await_result(&client),
        BridgeResult::DrainRequired { .. }
    ));
    assert!(client.feed_input(vec![0]).is_err());
    for payload in *b"XY" {
        client.start_poll(100).unwrap();
        let BridgeResult::Polled {
            message: Some(message),
        } = await_result(&client)
        else {
            panic!("lost queued message")
        };
        assert_eq!(message.payload, [payload]);
    }
    client.start_poll(100).unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Drained));
}

#[test]
fn disconnect_reports_pending_messages_before_closing() {
    let client = BridgeClient::new(bridge_options("disconnect-drain".into(), false)).unwrap();
    client.start_connect().unwrap();
    let connect = await_write(&client);
    client
        .complete_write(connect.id, connect.bytes.len() as u32, false)
        .unwrap();
    client
        .feed_input(vec![
            0x20, 2, 0, 0, 0x30, 4, 0, 1, b'a', b'X', 0x30, 4, 0, 1, b'b', b'Y',
        ])
        .unwrap();
    assert!(matches!(
        await_result(&client),
        BridgeResult::Connected { .. }
    ));
    client.start_poll(10).unwrap();
    assert!(matches!(
        await_result(&client),
        BridgeResult::Polled { message: Some(_) }
    ));
    client.start_disconnect().unwrap();
    assert!(matches!(
        await_result(&client),
        BridgeResult::PendingMessages { count: 1 }
    ));
    client.start_poll(10).unwrap();
    let BridgeResult::Polled {
        message: Some(message),
    } = await_result(&client)
    else {
        panic!("lost pending message")
    };
    assert_eq!(message.payload, [b'Y']);
    client.start_disconnect().unwrap();
    let disconnect = await_write(&client);
    assert_eq!(disconnect.bytes, [0xe0, 0]);
    client
        .complete_write(disconnect.id, disconnect.bytes.len() as u32, false)
        .unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Disconnected));
}

fn scripted_mqtt5_bridge() -> std::sync::Arc<BridgeClient> {
    let client = BridgeClient::new(bridge_options("mqtt5-strict".into(), true)).unwrap();
    client.start_connect().unwrap();
    let connect = await_write(&client);
    client
        .complete_write(connect.id, connect.bytes.len() as u32, false)
        .unwrap();
    client.feed_input(vec![0x20, 3, 0, 0, 0]).unwrap();
    assert!(matches!(
        await_result(&client),
        BridgeResult::Connected { .. }
    ));
    client
}

#[test]
fn bridge_refuses_qos2_subscription_and_unsolicited_qos2() {
    let client = BridgeClient::new(bridge_options("no-qos2".into(), false)).unwrap();
    assert!(client.start_subscribe("x".into(), 2).is_err());
    client.start_connect().unwrap();
    let connect = await_write(&client);
    client
        .complete_write(connect.id, connect.bytes.len() as u32, false)
        .unwrap();
    client.feed_input(vec![0x20, 2, 0, 0]).unwrap();
    assert!(matches!(
        await_result(&client),
        BridgeResult::Connected { .. }
    ));
    // Replayed or unsolicited QoS 2 from a persistent/misbehaving peer must
    // neither be delivered twice nor receive PUBREC from this bridge.
    client
        .feed_input(vec![
            0x34, 6, 0, 1, b'a', 0, 1, b'X', 0x3c, 6, 0, 1, b'a', 0, 1, b'X',
        ])
        .unwrap();
    client.start_poll(100).unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Failed { .. }));
    assert!(client.take_write().unwrap().is_none());
}

#[test]
fn bridge_mqtt5_negative_puback_is_not_published() {
    let client = scripted_mqtt5_bridge();
    client
        .start_publish("denied".into(), vec![1], 1, false)
        .unwrap();
    let publish = await_write(&client);
    client
        .complete_write(publish.id, publish.bytes.len() as u32, false)
        .unwrap();
    client.feed_input(vec![0x40, 4, 0, 1, 0x87, 0]).unwrap();
    let BridgeResult::Failed { message } = await_result(&client) else {
        panic!("negative PUBACK reported success")
    };
    assert!(message.contains("0x87"));
}

#[test]
fn bridge_mqtt5_negative_unsuback_is_not_unsubscribed() {
    let client = scripted_mqtt5_bridge();
    client.start_unsubscribe("denied".into()).unwrap();
    let unsubscribe = await_write(&client);
    client
        .complete_write(unsubscribe.id, unsubscribe.bytes.len() as u32, false)
        .unwrap();
    client.feed_input(vec![0xb0, 4, 0, 1, 0, 0x87]).unwrap();
    let BridgeResult::Failed { message } = await_result(&client) else {
        panic!("negative UNSUBACK reported success")
    };
    assert!(message.contains("0x87"));
}

#[tokio::test(flavor = "multi_thread")]
async fn mqtt5_real_broker_denied_publish_returns_failure() {
    let broker = Broker::new("127.0.0.1".into(), 0, true);
    broker.set_topic_acl(vec![]).unwrap();
    broker.start().await.unwrap();
    let port = broker.bound_port().unwrap();
    tokio::task::spawn_blocking(move || {
        let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
        socket.set_nonblocking(true).unwrap();
        let client = BridgeClient::new(bridge_options("real-denied".into(), true)).unwrap();
        client.start_connect().unwrap();
        assert!(matches!(
            drive(&client, &mut socket),
            BridgeResult::Connected { .. }
        ));
        assert!(client.start_subscribe("denied".into(), 2).is_err());
        client
            .start_publish("denied".into(), vec![1], 1, false)
            .unwrap();
        let BridgeResult::Failed { message } = drive(&client, &mut socket) else {
            panic!("real broker rejection reported success")
        };
        assert!(message.contains("0x87"));
    })
    .await
    .unwrap();
    broker.stop().await.unwrap();
}

#[test]
fn mqtt5_negative_unsuback_over_real_loopback_stream() {
    use std::net::TcpListener;
    fn frame(socket: &mut TcpStream) -> Vec<u8> {
        let mut fixed = [0; 2];
        socket.read_exact(&mut fixed).unwrap();
        assert!(fixed[1] < 128, "test frames use one-byte remaining length");
        let mut out = vec![0; usize::from(fixed[1]) + 2];
        out[..2].copy_from_slice(&fixed);
        socket.read_exact(&mut out[2..]).unwrap();
        out
    }
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        assert_eq!(frame(&mut socket)[0], 0x10);
        socket.write_all(&[0x20, 3, 0, 0, 0]).unwrap();
        let unsubscribe = frame(&mut socket);
        assert_eq!(unsubscribe[0], 0xa2);
        socket
            .write_all(&[0xb0, 4, unsubscribe[2], unsubscribe[3], 0, 0x87])
            .unwrap();
    });
    let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
    socket.set_nonblocking(true).unwrap();
    let client = BridgeClient::new(bridge_options("real-negative-unsub".into(), true)).unwrap();
    client.start_connect().unwrap();
    assert!(matches!(
        drive(&client, &mut socket),
        BridgeResult::Connected { .. }
    ));
    client.start_unsubscribe("denied".into()).unwrap();
    let BridgeResult::Failed { message } = drive(&client, &mut socket) else {
        panic!("negative network UNSUBACK reported success")
    };
    assert!(message.contains("0x87"));
    server.join().unwrap();
}

#[test]
fn mqtt5_success_reason_codes_and_suback_overgrant() {
    let client = scripted_mqtt5_bridge();
    client.start_publish("a".into(), vec![], 1, false).unwrap();
    let write = await_write(&client);
    client
        .complete_write(write.id, write.bytes.len() as u32, false)
        .unwrap();
    client.feed_input(vec![0x40, 4, 0, 1, 0x10, 0]).unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Published));
    client.start_unsubscribe("a".into()).unwrap();
    let write = await_write(&client);
    client
        .complete_write(write.id, write.bytes.len() as u32, false)
        .unwrap();
    client.feed_input(vec![0xb0, 4, 0, 2, 0, 0x11]).unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Unsubscribed));
    client.start_subscribe("a".into(), 1).unwrap();
    let write = await_write(&client);
    client
        .complete_write(write.id, write.bytes.len() as u32, false)
        .unwrap();
    client.feed_input(vec![0x90, 4, 0, 3, 0, 2]).unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Failed { .. }));
}

#[test]
fn bridge_refuses_resumed_qos2_pubrel_without_pubcomp() {
    let client = BridgeClient::new(bridge_options("old-qos2-session".into(), false)).unwrap();
    client.start_connect().unwrap();
    let connect = await_write(&client);
    client
        .complete_write(connect.id, connect.bytes.len() as u32, false)
        .unwrap();
    client.feed_input(vec![0x20, 2, 0, 0]).unwrap();
    assert!(matches!(
        await_result(&client),
        BridgeResult::Connected { .. }
    ));
    client.feed_input(vec![0x62, 2, 0, 1]).unwrap();
    client.start_poll(100).unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Failed { .. }));
    assert!(client.take_write().unwrap().is_none());
}

#[test]
fn negative_puback_preserves_messages_for_drain() {
    let client = scripted_mqtt5_bridge();
    client
        .start_publish("denied".into(), vec![], 1, false)
        .unwrap();
    let publish = await_write(&client);
    client
        .complete_write(publish.id, publish.bytes.len() as u32, false)
        .unwrap();
    // QoS 0 PUBLISH with empty properties, then negative PUBACK.
    client
        .feed_input(vec![0x30, 5, 0, 1, b'a', 0, b'X', 0x40, 4, 0, 1, 0x87, 0])
        .unwrap();
    let BridgeResult::DrainRequired { message } = await_result(&client) else {
        panic!("rejection or queued message lost")
    };
    assert!(message.contains("0x87"));
    client.start_poll(0).unwrap();
    let BridgeResult::Polled {
        message: Some(message),
    } = await_result(&client)
    else {
        panic!("queued message lost")
    };
    assert_eq!(message.payload, [b'X']);
    client.start_poll(0).unwrap();
    assert!(matches!(await_result(&client), BridgeResult::Drained));
}
