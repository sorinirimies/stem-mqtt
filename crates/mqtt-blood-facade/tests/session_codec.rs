use mqtt_blood_facade::{
    WireConnAck, WireConnect, WireConnectWill, WireProperty as P, WireSession as S, WireSubAck,
    WireSubscribe, WireSubscribeFilter, WireUnsubAck, WireUnsubscribe, codec_decode_session,
    codec_encode_session,
};

fn connect(mqtt5: bool) -> WireConnect {
    WireConnect {
        mqtt5,
        client_id: "c".into(),
        clean_start: true,
        keep_alive: 60,
        username: None,
        password: None,
        will: None,
        properties: vec![],
    }
}
fn filter() -> WireSubscribeFilter {
    WireSubscribeFilter {
        topic_filter: "a".into(),
        qos: 1,
        no_local: false,
        retain_as_published: false,
        retain_handling: 0,
    }
}

#[test]
fn known_frames_all_six_families_versions_and_pipeline() {
    for (mqtt5, packet, bytes) in [
        (
            false,
            S::Connect {
                packet: connect(false),
            },
            vec![
                0x10, 13, 0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 60, 0, 1, b'c',
            ],
        ),
        (
            true,
            S::Connect {
                packet: connect(true),
            },
            vec![
                0x10, 14, 0, 4, b'M', b'Q', b'T', b'T', 5, 2, 0, 60, 0, 0, 1, b'c',
            ],
        ),
        (
            false,
            S::ConnAck {
                packet: WireConnAck {
                    session_present: false,
                    reason_code: 0x84,
                    properties: vec![],
                },
            },
            vec![0x20, 2, 0, 1],
        ),
        (
            true,
            S::ConnAck {
                packet: WireConnAck {
                    session_present: true,
                    reason_code: 0,
                    properties: vec![],
                },
            },
            vec![0x20, 3, 1, 0, 0],
        ),
        (
            false,
            S::Subscribe {
                packet: WireSubscribe {
                    packet_id: 7,
                    filters: vec![filter()],
                    properties: vec![],
                },
            },
            vec![0x82, 6, 0, 7, 0, 1, b'a', 1],
        ),
        (
            true,
            S::Subscribe {
                packet: WireSubscribe {
                    packet_id: 7,
                    filters: vec![filter()],
                    properties: vec![],
                },
            },
            vec![0x82, 7, 0, 7, 0, 0, 1, b'a', 1],
        ),
        (
            false,
            S::SubAck {
                packet: WireSubAck {
                    packet_id: 7,
                    reason_codes: vec![1],
                    properties: vec![],
                },
            },
            vec![0x90, 3, 0, 7, 1],
        ),
        (
            true,
            S::SubAck {
                packet: WireSubAck {
                    packet_id: 7,
                    reason_codes: vec![1],
                    properties: vec![],
                },
            },
            vec![0x90, 4, 0, 7, 0, 1],
        ),
        (
            false,
            S::Unsubscribe {
                packet: WireUnsubscribe {
                    packet_id: 7,
                    topic_filters: vec!["a".into()],
                    properties: vec![],
                },
            },
            vec![0xa2, 5, 0, 7, 0, 1, b'a'],
        ),
        (
            true,
            S::Unsubscribe {
                packet: WireUnsubscribe {
                    packet_id: 7,
                    topic_filters: vec!["a".into()],
                    properties: vec![],
                },
            },
            vec![0xa2, 6, 0, 7, 0, 0, 1, b'a'],
        ),
        (
            false,
            S::UnsubAck {
                packet: WireUnsubAck {
                    packet_id: 7,
                    reason_codes: vec![],
                    properties: vec![],
                },
            },
            vec![0xb0, 2, 0, 7],
        ),
        (
            true,
            S::UnsubAck {
                packet: WireUnsubAck {
                    packet_id: 7,
                    reason_codes: vec![0],
                    properties: vec![],
                },
            },
            vec![0xb0, 4, 0, 7, 0, 0],
        ),
    ] {
        assert_eq!(codec_encode_session(packet.clone(), mqtt5).unwrap(), bytes);
        for n in 0..bytes.len() {
            assert!(
                codec_decode_session(bytes[..n].to_vec(), mqtt5, 1024)
                    .unwrap()
                    .is_none()
            );
        }
        let mut pipeline = bytes.clone();
        pipeline.extend_from_slice(&[0xc0, 0]);
        let decoded = codec_decode_session(pipeline, mqtt5, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(decoded.frame, bytes);
        assert_eq!(decoded.consumed as usize, bytes.len());
        assert_eq!(decoded.packet, packet);
    }
}

#[test]
fn connect_will_password_and_properties_preserve_absent_and_empty() {
    let mut p = connect(true);
    p.username = Some("alice".into());
    p.password = Some(vec![]);
    p.properties = vec![
        P::AuthenticationMethod { value: "X".into() },
        P::AuthenticationData { value: vec![] },
    ];
    p.will = Some(WireConnectWill {
        topic: "w".into(),
        payload: vec![0, 255],
        qos: 2,
        retain: true,
        properties: vec![
            P::WillDelayInterval { value: 15 },
            P::UserProperty {
                name: "k".into(),
                value: "v".into(),
            },
        ],
    });
    let packet = S::Connect { packet: p };
    let wire = codec_encode_session(packet.clone(), true).unwrap();
    // CONNECT gets its own version from the wire, not the caller's flag.
    let decoded = codec_decode_session(wire, false, 1024).unwrap().unwrap();
    assert_eq!(decoded.packet, packet);
    assert!(!format!("{decoded:?}").contains("alice"));
    assert!(!format!("{decoded:?}").contains("AuthenticationMethod"));
}

#[test]
fn rejects_unrepresentable_values_versions_and_wrong_families() {
    assert!(
        codec_encode_session(
            S::Connect {
                packet: connect(true)
            },
            false
        )
        .is_err()
    );
    let mut p = connect(false);
    p.properties.push(P::ReceiveMaximum { value: 4 });
    assert!(codec_encode_session(S::Connect { packet: p }, false).is_err());
    assert!(
        codec_encode_session(
            S::ConnAck {
                packet: WireConnAck {
                    session_present: false,
                    reason_code: 0x97,
                    properties: vec![]
                }
            },
            false
        )
        .is_err()
    );
    let mut f = filter();
    f.no_local = true;
    assert!(
        codec_encode_session(
            S::Subscribe {
                packet: WireSubscribe {
                    packet_id: 1,
                    filters: vec![f],
                    properties: vec![]
                }
            },
            false
        )
        .is_err()
    );
    let mut f = filter();
    f.retain_handling = 3;
    assert!(
        codec_encode_session(
            S::Subscribe {
                packet: WireSubscribe {
                    packet_id: 1,
                    filters: vec![f],
                    properties: vec![]
                }
            },
            true
        )
        .is_err()
    );
    let mut f = filter();
    f.qos = 3;
    assert!(
        codec_encode_session(
            S::Subscribe {
                packet: WireSubscribe {
                    packet_id: 1,
                    filters: vec![f],
                    properties: vec![]
                }
            },
            true
        )
        .is_err()
    );
    assert!(
        codec_encode_session(
            S::Subscribe {
                packet: WireSubscribe {
                    packet_id: 1,
                    filters: vec![],
                    properties: vec![]
                }
            },
            true
        )
        .is_err()
    );
    assert!(
        codec_encode_session(
            S::Unsubscribe {
                packet: WireUnsubscribe {
                    packet_id: 1,
                    topic_filters: vec![],
                    properties: vec![]
                }
            },
            true
        )
        .is_err()
    );
    assert!(
        codec_encode_session(
            S::SubAck {
                packet: WireSubAck {
                    packet_id: 1,
                    reason_codes: vec![0x97],
                    properties: vec![]
                }
            },
            false
        )
        .is_err()
    );
    assert!(
        codec_encode_session(
            S::UnsubAck {
                packet: WireUnsubAck {
                    packet_id: 1,
                    reason_codes: vec![0],
                    properties: vec![]
                }
            },
            false
        )
        .is_err()
    );
    assert!(
        codec_encode_session(
            S::UnsubAck {
                packet: WireUnsubAck {
                    packet_id: 0,
                    reason_codes: vec![],
                    properties: vec![]
                }
            },
            true
        )
        .is_err()
    );
    assert!(codec_decode_session(vec![0xc0, 0], true, 100).is_err());
    assert!(codec_decode_session(vec![0x82, 2, 0, 1], true, 100).is_err());
    assert!(codec_decode_session(vec![0x20, 3, 1, 0, 0], true, 4).is_err());
}

#[test]
fn parser_permissiveness_and_normalization_are_visible() {
    // The Rust CONNECT decoder ignores the reserved flag and trailing body.
    let wire = vec![
        0x10, 14, 0, 4, b'M', b'Q', b'T', b'T', 4, 3, 0, 60, 0, 1, b'c', 0x42,
    ];
    let decoded = codec_decode_session(wire.clone(), false, 1024)
        .unwrap()
        .unwrap();
    assert_eq!(decoded.frame, wire);
    assert_ne!(codec_encode_session(decoded.packet, false).unwrap(), wire);
    // Unknown 3.1.1 CONNACK return code maps to a 5.0 unspecified error;
    // it cannot be faithfully re-encoded as a 3.1.1 result.
    let unknown = codec_decode_session(vec![0x20, 2, 0, 99], false, 1024)
        .unwrap()
        .unwrap();
    assert!(codec_encode_session(unknown.packet, false).is_err());
}
