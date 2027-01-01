use bytes::{Bytes, BytesMut};
use mqtt_blood_facade::{WireProperty as W, codec_decode_properties, codec_encode_properties};
use mqtt_client::protocol::properties::{Properties, Property as P};

#[test]
fn every_property_matches_rust_wire_format_and_round_trips() {
    // Deliberately cover each variant and preserve duplicate/order, including
    // both absent (no property) and present-empty binary authentication data.
    let typed = vec![
        W::PayloadFormatIndicator { value: 1 },
        W::MessageExpiryInterval { value: 42 },
        W::ContentType {
            value: "text/plain".into(),
        },
        W::ResponseTopic {
            value: "reply".into(),
        },
        W::CorrelationData {
            value: vec![0, 255],
        },
        W::SubscriptionIdentifier { value: 16_384 },
        W::SessionExpiryInterval { value: 100 },
        W::AssignedClientIdentifier {
            value: "client".into(),
        },
        W::ServerKeepAlive { value: 60 },
        W::AuthenticationMethod {
            value: "test".into(),
        },
        W::AuthenticationData { value: vec![] },
        W::RequestProblemInformation { value: 1 },
        W::WillDelayInterval { value: 7 },
        W::RequestResponseInformation { value: 0 },
        W::ResponseInformation {
            value: "info".into(),
        },
        W::ServerReference {
            value: "server".into(),
        },
        W::ReasonString {
            value: "reason".into(),
        },
        W::ReceiveMaximum { value: 16 },
        W::TopicAliasMaximum { value: 32 },
        W::TopicAlias { value: 4 },
        W::MaximumQos { value: 1 },
        W::RetainAvailable { value: 1 },
        W::UserProperty {
            name: "k".into(),
            value: "v".into(),
        },
        W::MaximumPacketSize { value: 9999 },
        W::WildcardSubscriptionAvailable { value: 1 },
        W::SubscriptionIdentifierAvailable { value: 1 },
        W::SharedSubscriptionAvailable { value: 1 },
        W::UserProperty {
            name: "k".into(),
            value: "v2".into(),
        },
    ];
    let expected = Properties(vec![
        P::PayloadFormatIndicator(1),
        P::MessageExpiryInterval(42),
        P::ContentType("text/plain".into()),
        P::ResponseTopic("reply".into()),
        P::CorrelationData(Bytes::from_static(&[0, 255])),
        P::SubscriptionIdentifier(16_384),
        P::SessionExpiryInterval(100),
        P::AssignedClientIdentifier("client".into()),
        P::ServerKeepAlive(60),
        P::AuthenticationMethod("test".into()),
        P::AuthenticationData(Bytes::new()),
        P::RequestProblemInformation(1),
        P::WillDelayInterval(7),
        P::RequestResponseInformation(0),
        P::ResponseInformation("info".into()),
        P::ServerReference("server".into()),
        P::ReasonString("reason".into()),
        P::ReceiveMaximum(16),
        P::TopicAliasMaximum(32),
        P::TopicAlias(4),
        P::MaximumQos(1),
        P::RetainAvailable(1),
        P::UserProperty(("k".into(), "v".into())),
        P::MaximumPacketSize(9999),
        P::WildcardSubscriptionAvailable(1),
        P::SubscriptionIdentifierAvailable(1),
        P::SharedSubscriptionAvailable(1),
        P::UserProperty(("k".into(), "v2".into())),
    ]);
    let mut wire = BytesMut::new();
    expected.encode(&mut wire).unwrap();
    assert_eq!(
        codec_encode_properties(typed.clone()).unwrap(),
        wire.as_ref()
    );
    assert_eq!(codec_decode_properties(wire.to_vec()).unwrap(), typed);
    assert_eq!(codec_encode_properties(vec![]).unwrap(), [0]);
    assert!(codec_decode_properties(vec![0]).unwrap().is_empty());
    assert_eq!(
        codec_decode_properties(vec![3, 22, 0, 0]).unwrap(),
        vec![W::AuthenticationData { value: vec![] }]
    );
}

#[test]
fn rejects_malformed_and_unrepresentable_blocks() {
    for input in [
        vec![],
        vec![0, 0],
        vec![1, 127],
        vec![2, 21, 0],
        vec![0x80, 0x80, 0x80, 0x80],
        vec![4, 21, 0, 1, 0],
    ] {
        assert!(
            codec_decode_properties(input.clone()).is_err(),
            "accepted {input:?}"
        );
    }
    for property in [
        W::ContentType {
            value: "x\0y".into(),
        },
        W::ContentType {
            value: "x".repeat(65_536),
        },
        W::CorrelationData {
            value: vec![0; 65_536],
        },
        W::SubscriptionIdentifier { value: 268_435_456 },
    ] {
        assert!(codec_encode_properties(vec![property]).is_err());
    }
    let large = vec![W::CorrelationData {
        value: vec![42; 65_535],
    }];
    assert_eq!(
        codec_decode_properties(codec_encode_properties(large.clone()).unwrap()).unwrap(),
        large
    );
}

#[test]
fn debug_does_not_expose_sensitive_property_values() {
    let property = W::AuthenticationMethod {
        value: "secret-method".into(),
    };
    assert!(!format!("{property:?}").contains("secret-method"));
}

#[test]
fn noncanonical_length_is_canonicalized_on_reencode() {
    let decoded = codec_decode_properties(vec![0x83, 0, 22, 0, 0]).unwrap();
    assert_eq!(decoded, vec![W::AuthenticationData { value: vec![] }]);
    assert_eq!(codec_encode_properties(decoded).unwrap(), [3, 22, 0, 0]);
}
