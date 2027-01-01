use mqtt_blood_facade::{
    WireAck, WireControl as C, WireProperty as P, WireReason, codec_decode_control,
    codec_encode_control,
};

fn ack(id: u16, code: u8, properties: Vec<P>) -> WireAck {
    WireAck {
        packet_id: id,
        reason_code: code,
        properties,
    }
}
fn reason(code: u8, properties: Vec<P>) -> WireReason {
    WireReason {
        reason_code: code,
        properties,
    }
}

#[test]
fn known_wire_frames_roundtrip_both_versions_and_all_families() {
    for (mqtt5, packet, bytes) in [
        (
            false,
            C::PubAck {
                ack: ack(42, 0, vec![]),
            },
            vec![0x40, 2, 0, 42],
        ),
        (
            false,
            C::PubRec {
                ack: ack(42, 0, vec![]),
            },
            vec![0x50, 2, 0, 42],
        ),
        (
            false,
            C::PubRel {
                ack: ack(42, 0, vec![]),
            },
            vec![0x62, 2, 0, 42],
        ),
        (
            false,
            C::PubComp {
                ack: ack(42, 0, vec![]),
            },
            vec![0x70, 2, 0, 42],
        ),
        (false, C::PingReq, vec![0xc0, 0]),
        (false, C::PingResp, vec![0xd0, 0]),
        (
            false,
            C::Disconnect {
                reason: reason(0, vec![]),
            },
            vec![0xe0, 0],
        ),
        (
            true,
            C::PubAck {
                ack: ack(42, 0x80, vec![P::ReasonString { value: "x".into() }]),
            },
            vec![0x40, 8, 0, 42, 0x80, 4, 31, 0, 1, b'x'],
        ),
        (
            true,
            C::PubRec {
                ack: ack(42, 0, vec![]),
            },
            vec![0x50, 2, 0, 42],
        ),
        (
            true,
            C::PubRel {
                ack: ack(42, 0, vec![]),
            },
            vec![0x62, 2, 0, 42],
        ),
        (
            true,
            C::PubComp {
                ack: ack(42, 0, vec![]),
            },
            vec![0x70, 2, 0, 42],
        ),
        (true, C::PingReq, vec![0xc0, 0]),
        (true, C::PingResp, vec![0xd0, 0]),
        (
            true,
            C::Disconnect {
                reason: reason(0x80, vec![]),
            },
            vec![0xe0, 2, 0x80, 0],
        ),
        (
            true,
            C::Auth {
                reason: reason(
                    0x18,
                    vec![
                        P::AuthenticationMethod { value: "X".into() },
                        P::AuthenticationData { value: vec![] },
                    ],
                ),
            },
            vec![0xf0, 9, 0x18, 7, 21, 0, 1, b'X', 22, 0, 0],
        ),
    ] {
        assert_eq!(codec_encode_control(packet.clone(), mqtt5).unwrap(), bytes);
        for n in 0..bytes.len() {
            assert!(
                codec_decode_control(bytes[..n].to_vec(), mqtt5, 1024)
                    .unwrap()
                    .is_none()
            );
        }
        let mut pipeline = bytes.clone();
        pipeline.extend_from_slice(&[0xc0, 0]);
        let decoded = codec_decode_control(pipeline, mqtt5, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(decoded.consumed as usize, bytes.len());
        assert_eq!(decoded.frame, bytes);
        assert_eq!(decoded.control, packet);
    }
}

#[test]
fn rejects_lossy_wrong_version_invalid_id_and_malformed_frames() {
    for packet in [
        C::PubAck {
            ack: ack(0, 0, vec![]),
        },
        C::PubRel {
            ack: ack(1, 0x80, vec![]),
        },
        C::PubComp {
            ack: ack(1, 0, vec![P::ReasonString { value: "x".into() }]),
        },
        C::Disconnect {
            reason: reason(1, vec![]),
        },
        C::Disconnect {
            reason: reason(0, vec![P::ReasonString { value: "x".into() }]),
        },
        C::Auth {
            reason: reason(0, vec![]),
        },
    ] {
        assert!(codec_encode_control(packet, false).is_err());
    }
    assert!(
        codec_encode_control(
            C::PubRec {
                ack: ack(0, 0, vec![])
            },
            true
        )
        .is_err()
    );
    assert!(codec_decode_control(vec![0xf0, 0], false, 100).is_err());
    assert!(codec_decode_control(vec![0xc1, 0], true, 100).is_err());
    assert!(codec_decode_control(vec![0x40, 1, 1], true, 100).is_err());
    assert!(codec_decode_control(vec![0x40, 2, 0, 1], true, 3).is_err());
    assert!(codec_decode_control(vec![0x30, 3, 0, 1, b'a'], false, 100).is_err());
    assert!(codec_decode_control(vec![], true, 0).is_err());
}

#[test]
fn original_frame_and_debug_redaction_are_preserved() {
    // The Rust parser accepts an omitted zero property length after a reason;
    // typed re-encoding canonicalizes it, while the frame remains unchanged.
    let input = vec![0xf0, 1, 0x18];
    let decoded = codec_decode_control(input.clone(), true, 100)
        .unwrap()
        .unwrap();
    assert_eq!(decoded.frame, input);
    assert_eq!(
        codec_encode_control(decoded.control.clone(), true).unwrap(),
        [0xf0, 2, 0x18, 0]
    );
    let secret = codec_encode_control(
        C::Auth {
            reason: reason(
                0x18,
                vec![P::AuthenticationMethod {
                    value: "secret".into(),
                }],
            ),
        },
        true,
    )
    .unwrap();
    let decoded = codec_decode_control(secret, true, 100).unwrap().unwrap();
    assert!(!format!("{decoded:?}").contains("secret"));
}

#[test]
fn permissive_underlying_parser_is_not_a_validator() {
    // These are not valid MQTT messages; the first-frame parser currently
    // accepts them. Preserve the exact bytes so callers can inspect them.
    let ping = codec_decode_control(vec![0xc0, 1, 42], true, 100)
        .unwrap()
        .unwrap();
    assert_eq!(ping.frame, [0xc0, 1, 42]);
    assert_eq!(codec_encode_control(ping.control, true).unwrap(), [0xc0, 0]);
    let zero = codec_decode_control(vec![0x40, 2, 0, 0], true, 100)
        .unwrap()
        .unwrap();
    assert!(matches!(
        zero.control,
        C::PubAck {
            ack: WireAck { packet_id: 0, .. }
        }
    ));
    assert!(codec_encode_control(zero.control, true).is_err());
}
