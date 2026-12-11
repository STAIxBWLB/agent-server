//! Broker v1 wire contracts used by the room transport.

pub mod blind_room;
pub mod protocol;

pub use protocol::{
    BrokerAuth, BrokerChallenge, BrokerControl, BrokerProtocolCode, BrokerProtocolError,
    VerifiedBrokerAuth, decode_broker_challenge, decode_broker_control, decode_frame,
    decode_roster, encode_broker_challenge, encode_broker_control, encode_frame,
    verify_broker_auth, verify_public_frame, verify_public_roster,
};
