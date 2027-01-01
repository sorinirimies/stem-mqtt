use mqtt_blood_facade::{
    WirePublish, codec_decode_packet, codec_encode_publish, codec_is_valid_filter,
    codec_is_valid_topic_name, codec_topic_matches,
};

#[test]
fn topic_validation_and_matching_follow_the_rust_codec() {
    assert!(codec_is_valid_topic_name("sensors/温度".into()));
    assert!(!codec_is_valid_topic_name("sensors/+".into()));
    assert!(codec_is_valid_filter("sensors/+".into()));
    assert!(!codec_is_valid_filter("sensors/#/more".into()));
    assert!(codec_topic_matches(
        "sensors/+".into(),
        "sensors/温度".into()
    ));
    assert!(!codec_topic_matches("#".into(), "$SYS/status".into()));
}

fn publish(qos: u8, mqtt5: bool) -> WirePublish {
    WirePublish {
        dup: qos > 0,
        qos,
        retain: true,
        topic: "codec/温度".into(),
        packet_id: (qos > 0).then_some(42),
        payload: vec![0, 128, 255],
        // Content Type 'x', Correlation Data [255]; ordered and length-prefixed.
        properties: if mqtt5 {
            vec![8, 3, 0, 1, b'x', 9, 0, 1, 255]
        } else {
            vec![]
        },
    }
}

#[test]
fn publish_roundtrips_both_versions_all_qos_and_pipelining() {
    for mqtt5 in [false, true] {
        for qos in 0..=2 {
            let expected = publish(qos, mqtt5);
            let frame = codec_encode_publish(expected.clone(), mqtt5).unwrap();
            // Every truncated prefix must remain incomplete, not be consumed.
            for i in 0..frame.len() {
                assert!(
                    codec_decode_packet(frame[..i].to_vec(), mqtt5, 65_536)
                        .unwrap()
                        .is_none()
                );
            }
            let mut pipeline = frame.clone();
            pipeline.extend_from_slice(&[0xc0, 0]);
            let decoded = codec_decode_packet(pipeline, mqtt5, 65_536)
                .unwrap()
                .unwrap();
            assert_eq!(decoded.packet_type, 3);
            assert_eq!(decoded.consumed as usize, frame.len());
            assert_eq!(decoded.frame, frame);
            assert_eq!(decoded.publish, Some(expected));
        }
    }
}

#[test]
fn framing_all_control_packets_and_exact_input() {
    let frames: &[&[u8]] = &[
        &[
            0x10, 13, 0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 0, 0, 1, b'a',
        ],
        &[0x20, 2, 0, 0],
        &[0x30, 3, 0, 1, b'a'],
        &[0x40, 2, 0, 1],
        &[0x50, 2, 0, 1],
        &[0x62, 2, 0, 1],
        &[0x70, 2, 0, 1],
        &[0x82, 6, 0, 1, 0, 1, b'a', 0],
        &[0x90, 3, 0, 1, 0],
        &[0xa2, 5, 0, 1, 0, 1, b'a'],
        &[0xb0, 2, 0, 1],
        &[0xc0, 0],
        &[0xd0, 0],
        &[0xe0, 0],
        &[0xf0, 0],
    ];
    for (i, frame) in frames.iter().enumerate() {
        let mqtt5 = i == 14;
        let result = codec_decode_packet(frame.to_vec(), mqtt5, 100)
            .unwrap()
            .unwrap();
        assert_eq!(result.packet_type as usize, i + 1);
        assert_eq!(result.frame, *frame);
        assert_eq!(result.publish.is_some(), i == 2);
    }
    assert!(codec_decode_packet(vec![0xf0, 0], false, 100).is_err());
}

#[test]
fn malformed_bounds_and_bad_publishes_are_rejected() {
    assert!(codec_decode_packet(vec![], true, 0).is_err());
    assert!(codec_decode_packet(vec![0], true, 1024).is_err());
    assert!(codec_decode_packet(vec![0xc1], true, 1024).is_err());
    assert!(codec_decode_packet(vec![0x30, 0x80, 0x80, 0x80, 0x80], true, u32::MAX).is_err());
    assert!(codec_decode_packet(vec![0x30, 0xff, 0x7f], true, 100).is_err());
    assert!(codec_decode_packet(vec![0x32, 5, 0, 1, b'x', 0, 0], false, 100).is_err());
    for id in [None, Some(0)] {
        let mut p = publish(1, true);
        p.packet_id = id;
        assert!(codec_encode_publish(p, true).is_err());
    }
    let mut p = publish(0, true);
    p.packet_id = Some(1);
    assert!(codec_encode_publish(p, true).is_err());
    let mut p = publish(3, true);
    p.packet_id = Some(1);
    assert!(codec_encode_publish(p, true).is_err());
    let mut p = publish(0, true);
    p.properties.push(0);
    assert!(codec_encode_publish(p, true).is_err());
    let mut p = publish(0, true);
    p.properties = vec![1, 0xff];
    assert!(codec_encode_publish(p, true).is_err());
    assert!(codec_encode_publish(publish(0, true), false).is_err());
}

#[test]
fn preserves_original_frame_and_canonicalizes_property_length() {
    let raw = vec![0x30, 6, 0, 1, b'a', 0x80, 0, b'x'];
    let decoded = codec_decode_packet(raw.clone(), true, 100)
        .unwrap()
        .unwrap();
    assert_eq!(decoded.frame, raw);
    let publish = decoded.publish.unwrap();
    assert_eq!(publish.properties, vec![0]);
    assert_eq!(
        codec_encode_publish(publish, true).unwrap(),
        vec![0x30, 5, 0, 1, b'a', 0, b'x']
    );
}

#[test]
fn large_payload_and_first_frame_limit() {
    let mut p = publish(2, true);
    p.payload = vec![0x5a; 1_048_576];
    let encoded = codec_encode_publish(p.clone(), true).unwrap();
    assert!(codec_decode_packet(encoded.clone(), true, encoded.len() as u32 - 1).is_err());
    let decoded = codec_decode_packet(encoded.clone(), true, encoded.len() as u32)
        .unwrap()
        .unwrap();
    assert_eq!(decoded.publish, Some(p));
    let mut pipeline = vec![0xc0, 0];
    pipeline.extend_from_slice(&encoded);
    assert_eq!(
        codec_decode_packet(pipeline, true, 2)
            .unwrap()
            .unwrap()
            .frame,
        vec![0xc0, 0]
    );
}

#[test]
fn debug_redacts_publish_payload_properties_and_connect_frame() {
    let publish = WirePublish {
        dup: false,
        qos: 0,
        retain: false,
        topic: "topic".into(),
        packet_id: None,
        payload: b"secret-payload".to_vec(),
        properties: b"secret-property".to_vec(),
    };
    let debug = format!("{publish:?}");
    assert!(!debug.contains("115, 101, 99, 114, 101, 116"));
    assert!(debug.contains("[REDACTED]"));
    // CONNECT carries username and password. Debug output must not print frame
    // bytes, even though frame is intentionally available to the caller.
    let connect = vec![
        0x10, 20, 0, 4, b'M', b'Q', b'T', b'T', 4, 0xc2, 0, 0, 0, 1, b'c', 0, 1, b'u', 0, 2, b'p',
        b'w',
    ];
    let decoded = codec_decode_packet(connect, false, 1024).unwrap().unwrap();
    let debug = format!("{decoded:?}");
    assert!(!debug.contains("112, 119"));
    assert!(debug.contains("[REDACTED]"));
}
