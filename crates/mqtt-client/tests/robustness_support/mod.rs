//! Shared wire helpers for client robustness integration tests.
#![allow(clippy::unwrap_used)] // Test harness: setup failures must fail the test.
use bytes::BytesMut;
use mqtt_client::protocol::connect::{ConnAckPacket, ConnectReasonCode};
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::properties::Properties;
use mqtt_client::{ConnectOptions, MqttVersion};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, timeout};

pub async fn read_packet(stream: &mut TcpStream, buf: &mut BytesMut) -> Packet {
    timeout(Duration::from_secs(5), async {
        loop {
            if let Some(p) = Packet::decode(buf, MqttVersion::V5).unwrap() {
                return p;
            }
            assert!(stream.read_buf(buf).await.unwrap() > 0, "peer closed");
        }
    })
    .await
    .expect("timed out waiting for a packet")
}

#[derive(Debug)]
pub struct AcceptAuth;
impl mqtt_client::MqttAuthVerifier for AcceptAuth {
    fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
        true
    }
}

pub async fn auth_reply_server(reply: Packet) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Connect(_)
        ));
        stream
            .write_all(&reply.encode(MqttVersion::V5).unwrap())
            .await
            .unwrap();
        // Keep a successful session alive until the client disconnects.
        let mut byte = [0; 1];
        let _ = timeout(Duration::from_secs(3), stream.read(&mut byte)).await;
    });
    port
}

pub fn auth_ack(properties: Properties) -> Packet {
    Packet::ConnAck(ConnAckPacket {
        session_present: false,
        reason_code: ConnectReasonCode::SUCCESS,
        properties,
    })
}

pub fn auth_options(port: u16) -> ConnectOptions {
    let mut options = ConnectOptions::new("127.0.0.1", port, "test-auth", MqttVersion::V5);
    options.auth_method = Some("X".into());
    options
}
