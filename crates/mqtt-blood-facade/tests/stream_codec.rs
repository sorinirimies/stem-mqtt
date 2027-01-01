use mqtt_blood_facade::CodecStream;

#[test]
fn chunked_frames_pipeline_and_version_are_caller_controlled() {
    let stream = CodecStream::new(64, 64).unwrap();
    assert!(stream.next(false).unwrap().is_none());
    assert_eq!(stream.feed(vec![0xc0]).unwrap(), 1);
    assert!(stream.next(false).unwrap().is_none());
    assert_eq!(stream.buffered_len().unwrap(), 1);
    assert_eq!(stream.feed(vec![0, 0xd0, 0, 0xf0, 0]).unwrap(), 6);
    let first = stream.next(false).unwrap().unwrap();
    assert_eq!(first.frame, [0xc0, 0]);
    let second = stream.next(false).unwrap().unwrap();
    assert_eq!(second.frame, [0xd0, 0]);
    assert!(stream.next(false).is_err()); // AUTH is not MQTT 3.1.1
    assert_eq!(stream.buffered_len().unwrap(), 2);
    assert_eq!(stream.next(true).unwrap().unwrap().frame, [0xf0, 0]);
    assert_eq!(stream.buffered_len().unwrap(), 0);
}

#[test]
fn full_buffer_rejects_whole_feed_and_clear_recovers() {
    let stream = CodecStream::new(4, 5).unwrap();
    assert_eq!(stream.feed(vec![0xc0, 0, 0xd0, 0]).unwrap(), 4);
    assert!(stream.feed(vec![0xe0, 0]).is_err());
    assert_eq!(stream.buffered_len().unwrap(), 4);
    assert_eq!(stream.next(false).unwrap().unwrap().frame, [0xc0, 0]);
    assert_eq!(stream.feed(vec![0xe0, 0]).unwrap(), 4);
    assert_eq!(stream.next(false).unwrap().unwrap().frame, [0xd0, 0]);
    assert_eq!(stream.clear().unwrap(), 2);
    assert_eq!(stream.buffered_len().unwrap(), 0);
}

#[test]
fn malformed_and_oversize_first_frames_remain_until_cleared() {
    let stream = CodecStream::new(4, 16).unwrap();
    stream.feed(vec![0xc1, 0, 0xc0, 0]).unwrap();
    assert!(stream.next(false).is_err());
    assert_eq!(stream.buffered_len().unwrap(), 4);
    assert_eq!(stream.clear().unwrap(), 4);
    stream.feed(vec![0x30, 8]).unwrap();
    assert!(stream.next(false).is_err()); // header alone exceeds frame limit
    assert_eq!(stream.buffered_len().unwrap(), 2);
    assert_eq!(stream.clear().unwrap(), 2);
    stream.feed(vec![0xc0, 0]).unwrap();
    assert_eq!(stream.next(false).unwrap().unwrap().packet_type, 12);
}

#[test]
fn rejects_invalid_configurations_and_redacts_buffer_debug() {
    assert!(CodecStream::new(0, 10).is_err());
    assert!(CodecStream::new(10, 9).is_err());
    assert!(CodecStream::new(1, 16_777_217).is_err());
    let stream = CodecStream::new(128, 128).unwrap();
    stream.feed(b"secret-value".to_vec()).unwrap();
    assert!(!format!("{stream:?}").contains("secret-value"));
}

#[test]
fn chunked_large_publish_and_pipeline() {
    use mqtt_blood_facade::{WirePublish, codec_encode_publish};
    let publish = WirePublish {
        dup: false,
        qos: 0,
        retain: false,
        topic: "large".into(),
        packet_id: None,
        payload: vec![0x5a; 1_048_576],
        properties: vec![],
    };
    let wire = codec_encode_publish(publish.clone(), false).unwrap();
    let stream = CodecStream::new(1_100_000, 1_100_000).unwrap();
    let mut decoded = None;
    for chunk in wire.chunks(8192) {
        stream.feed(chunk.to_vec()).unwrap();
        let next = stream.next(false).unwrap();
        if next.is_some() {
            assert!(decoded.is_none());
            decoded = next;
        }
    }
    let decoded = decoded.unwrap();
    assert_eq!(decoded.publish, Some(publish));
    assert_eq!(stream.buffered_len().unwrap(), 0);
}
