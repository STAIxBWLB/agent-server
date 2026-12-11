use asrv_server::broker::protocol::{
    BrokerChallenge, BrokerControl, BrokerProtocolCode, decode_broker_challenge,
    decode_broker_control, encode_broker_challenge, encode_broker_control, verify_broker_auth,
};
use serde_json::Value;

const FIXTURE: &str = include_str!("fixtures/broker/protocol-vectors.json");

fn fixture() -> Value {
    let fixture: Value = serde_json::from_str(FIXTURE).expect("protocol fixture JSON");
    assert_eq!(fixture["tag"], "agent-hub/v0.55.0");
    assert_eq!(fixture["sourceFile"], "test/broker-protocol.test.ts");
    fixture
}

fn vector(fixture: &Value, name: &str) -> Vec<u8> {
    fixture["vectors"][name]
        .as_str()
        .expect("wire vector")
        .as_bytes()
        .to_vec()
}

#[test]
fn broker_challenge_and_received_controls_replay_tagged_canonical_vectors() {
    let fixture = fixture();
    let challenge_wire = vector(&fixture, "fixedChallenge");
    let challenge = decode_broker_challenge(&challenge_wire).expect("decode challenge vector");
    assert_eq!(
        challenge.room,
        "BAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQ"
    );
    assert_eq!(challenge.broker, "wss://broker.example/");
    assert_eq!(challenge.expires_at, 1_900_000_000_000);
    assert_eq!(
        encode_broker_challenge(&challenge).expect("encode challenge"),
        challenge_wire
    );

    let received_wire = vector(&fixture, "receivedControl");
    let received = decode_broker_control(&received_wire).expect("decode received vector");
    assert_eq!(
        received,
        BrokerControl::Received {
            digest: "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE".into()
        }
    );
    assert_eq!(
        encode_broker_control(&received).expect("encode received"),
        received_wire
    );
}

#[test]
fn broker_initial_and_existing_auth_vectors_verify_the_roster_and_challenge_signature() {
    let fixture = fixture();
    let challenge = decode_broker_challenge(&vector(&fixture, "initialChallenge"))
        .expect("decode initial challenge");
    let auth = vector(&fixture, "initialAuth");
    let initial = verify_broker_auth(&auth, &challenge, None).expect("verify owner bootstrap");
    assert!(initial.initial);
    assert_eq!(initial.member, initial.roster.owner());
    assert_eq!(initial.roster.room(), challenge.room);

    let existing = decode_broker_challenge(&vector(&fixture, "existingChallenge"))
        .expect("decode existing challenge");
    let existing_auth = vector(&fixture, "existingAuth");
    let member = verify_broker_auth(&existing_auth, &existing, Some(&initial.roster))
        .expect("verify existing member");
    assert!(!member.initial);
    assert_ne!(member.member, member.roster.owner());
    assert_eq!(
        member.roster.digest(),
        existing.roster_digest.as_deref().unwrap()
    );

    let mut changed_nonce = existing;
    changed_nonce.nonce = "CAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAg".into();
    assert_eq!(
        verify_broker_auth(&existing_auth, &changed_nonce, Some(&initial.roster))
            .unwrap_err()
            .code,
        BrokerProtocolCode::AuthenticationFailed
    );
}

#[test]
fn broker_controls_refuse_noncanonical_unknown_and_wrong_audience_wire() {
    let fixture = fixture();
    let challenge = decode_broker_challenge(&vector(&fixture, "fixedChallenge"))
        .expect("decode challenge vector");
    let encoded = encode_broker_challenge(&challenge).expect("encode challenge vector");
    let mut noncanonical = b" ".to_vec();
    noncanonical.extend_from_slice(&encoded);
    assert_eq!(
        decode_broker_challenge(&noncanonical).unwrap_err().code,
        BrokerProtocolCode::InvalidWire
    );

    let unknown = br#"{"code":"failed","type":"error","v":1}"#;
    assert_eq!(
        decode_broker_control(unknown).unwrap_err().code,
        BrokerProtocolCode::InvalidWire
    );
    assert_eq!(
        decode_broker_challenge(&vec![0; 8_193]).unwrap_err().code,
        BrokerProtocolCode::Limit
    );

    let bad_audience = BrokerChallenge {
        broker: "wss://broker.example/?token=x".into(),
        ..challenge
    };
    assert_eq!(
        encode_broker_challenge(&bad_audience).unwrap_err().code,
        BrokerProtocolCode::InvalidWire
    );
}
