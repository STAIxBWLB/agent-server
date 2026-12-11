//! Canonical broker v1 controls and the public room wire proofs used by the relay.

use std::{error::Error, fmt};

use asrv_storage::sqlite::rooms::{
    self, DecodedRoster, FrameWire, OwnerPin, RoomWireCode, RoomWireError, VerifiedPublicFrame,
    VerifiedPublicRoster,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::signature::{ED25519, UnparsedPublicKey};
use serde_json::{Map, Value, json};
use url::{Host, Url};

pub const BROKER_CODEC_FEATURES_OPT_IN: &str = "1";
pub const BROKER_CONTROL_LIMIT: usize = 1_048_576;
pub const BROKER_CHALLENGE_LIMIT: usize = 8_192;
pub const BROKER_NONCE_BYTES: usize = 32;
const ROOM_WIRE_MAX_ROSTER: usize = 524_288;
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BrokerProtocolCode {
    InvalidWire,
    Limit,
    Untrusted,
    WrongEpoch,
    Expired,
    AuthenticationFailed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BrokerProtocolError {
    pub code: BrokerProtocolCode,
}

impl fmt::Display for BrokerProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "broker protocol: {:?}", self.code)
    }
}

impl Error for BrokerProtocolError {}

pub type BrokerResult<T> = std::result::Result<T, BrokerProtocolError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerChallenge {
    pub room: String,
    pub broker: String,
    pub nonce: String,
    pub expires_at: u64,
    pub roster_digest: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerAuth {
    pub member: String,
    pub roster: Option<String>,
    pub signature: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BrokerControl {
    Auth(BrokerAuth),
    RosterReady { digest: String },
    Received { digest: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedBrokerAuth {
    pub member: String,
    pub roster: VerifiedPublicRoster,
    pub initial: bool,
}

fn fail<T>(code: BrokerProtocolCode) -> BrokerResult<T> {
    Err(BrokerProtocolError { code })
}

fn map_wire_error(error: RoomWireError) -> BrokerProtocolError {
    let code = match error.code {
        RoomWireCode::InvalidWire => BrokerProtocolCode::InvalidWire,
        RoomWireCode::Limit => BrokerProtocolCode::Limit,
        RoomWireCode::Untrusted => BrokerProtocolCode::Untrusted,
        RoomWireCode::WrongEpoch => BrokerProtocolCode::WrongEpoch,
        RoomWireCode::AuthenticationFailed => BrokerProtocolCode::AuthenticationFailed,
    };
    BrokerProtocolError { code }
}

fn canonical_check(value: &Value, depth: usize) -> BrokerResult<()> {
    if depth > 12 {
        return fail(BrokerProtocolCode::Limit);
    }
    match value {
        Value::Null | Value::Bool(_) | Value::String(_) => Ok(()),
        Value::Number(number) => {
            let unsigned = number.as_u64();
            let signed = number.as_i64();
            if unsigned.is_none() && signed.is_none()
                || unsigned.is_some_and(|n| n > MAX_SAFE_INTEGER)
                || signed.is_some_and(|n| n.unsigned_abs() > MAX_SAFE_INTEGER)
            {
                fail(BrokerProtocolCode::InvalidWire)
            } else {
                Ok(())
            }
        }
        Value::Array(items) => {
            for item in items {
                canonical_check(item, depth + 1)?;
            }
            Ok(())
        }
        Value::Object(items) => {
            for (key, item) in items {
                if matches!(key.as_str(), "__proto__" | "constructor" | "prototype") {
                    return fail(BrokerProtocolCode::InvalidWire);
                }
                canonical_check(item, depth + 1)?;
            }
            Ok(())
        }
    }
}

fn canonical_bytes(value: &Value) -> BrokerResult<Vec<u8>> {
    canonical_check(value, 0)?;
    serde_json::to_vec(value).map_err(|_| BrokerProtocolError {
        code: BrokerProtocolCode::InvalidWire,
    })
}

fn canonical_decode(bytes: &[u8], max: usize) -> BrokerResult<Value> {
    if bytes.is_empty() || bytes.len() > max {
        return fail(BrokerProtocolCode::Limit);
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|_| BrokerProtocolError {
        code: BrokerProtocolCode::InvalidWire,
    })?;
    if canonical_bytes(&value)? != bytes {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    Ok(value)
}

fn exact_object<'a>(value: &'a Value, fields: &[&str]) -> BrokerResult<&'a Map<String, Value>> {
    let object = value.as_object().ok_or(BrokerProtocolError {
        code: BrokerProtocolCode::InvalidWire,
    })?;
    if object.len() != fields.len() || fields.iter().any(|field| !object.contains_key(*field)) {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    Ok(object)
}

fn base64_decode(value: &str, expected: Option<usize>, max: usize) -> BrokerResult<Vec<u8>> {
    if value.len() > max.saturating_mul(4).div_ceil(3) {
        return fail(BrokerProtocolCode::Limit);
    }
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| BrokerProtocolError {
            code: BrokerProtocolCode::InvalidWire,
        })?;
    if URL_SAFE_NO_PAD.encode(&decoded) != value
        || decoded.len() > max
        || expected.is_some_and(|len| decoded.len() != len)
    {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    Ok(decoded)
}

fn fingerprint(value: &Value) -> BrokerResult<String> {
    let text = value.as_str().ok_or(BrokerProtocolError {
        code: BrokerProtocolCode::InvalidWire,
    })?;
    if text.len() != 64
        || !text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    Ok(text.to_owned())
}

fn digest_text(value: &Value) -> BrokerResult<String> {
    let text = value.as_str().ok_or(BrokerProtocolError {
        code: BrokerProtocolCode::InvalidWire,
    })?;
    base64_decode(text, Some(32), 32)?;
    if text.len() != 43 {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    Ok(text.to_owned())
}

fn broker_audience(input: &str) -> BrokerResult<String> {
    if input.len() > 2_048 || !input.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    let url = Url::parse(input).map_err(|_| BrokerProtocolError {
        code: BrokerProtocolCode::InvalidWire,
    })?;
    if url.as_str() != input
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
        || url.query().is_some()
    {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    let allowed = match (url.scheme(), url.host()) {
        ("wss", Some(_)) => true,
        ("ws", Some(Host::Ipv4(ip))) => ip.octets() == [127, 0, 0, 1],
        ("ws", Some(Host::Ipv6(ip))) => ip.is_loopback(),
        _ => false,
    };
    if !allowed {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    Ok(input.to_owned())
}

fn challenge_value(challenge: &BrokerChallenge) -> BrokerResult<Value> {
    if challenge.expires_at == 0 || challenge.expires_at > MAX_SAFE_INTEGER {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    base64_decode(&challenge.room, Some(32), 32)?;
    broker_audience(&challenge.broker)?;
    base64_decode(
        &challenge.nonce,
        Some(BROKER_NONCE_BYTES),
        BROKER_NONCE_BYTES,
    )?;
    if let Some(digest) = &challenge.roster_digest {
        base64_decode(digest, Some(32), 32)?;
    }
    Ok(json!({
        "broker": challenge.broker,
        "expiresAt": challenge.expires_at,
        "nonce": challenge.nonce,
        "rosterDigest": challenge.roster_digest,
        "room": challenge.room,
        "type": "challenge",
        "v": 1,
    }))
}

fn parse_challenge(value: &Value) -> BrokerResult<BrokerChallenge> {
    let object = exact_object(
        value,
        &[
            "v",
            "type",
            "room",
            "broker",
            "nonce",
            "expiresAt",
            "rosterDigest",
        ],
    )?;
    if object["v"].as_u64() != Some(1) || object["type"].as_str() != Some("challenge") {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    let room = object["room"]
        .as_str()
        .ok_or(BrokerProtocolError {
            code: BrokerProtocolCode::InvalidWire,
        })?
        .to_owned();
    base64_decode(&room, Some(32), 32)?;
    let broker = object["broker"]
        .as_str()
        .ok_or(BrokerProtocolError {
            code: BrokerProtocolCode::InvalidWire,
        })?
        .to_owned();
    broker_audience(&broker)?;
    let nonce = object["nonce"]
        .as_str()
        .ok_or(BrokerProtocolError {
            code: BrokerProtocolCode::InvalidWire,
        })?
        .to_owned();
    base64_decode(&nonce, Some(BROKER_NONCE_BYTES), BROKER_NONCE_BYTES)?;
    let expires_at = object["expiresAt"]
        .as_u64()
        .filter(|value| *value > 0 && *value <= MAX_SAFE_INTEGER)
        .ok_or(BrokerProtocolError {
            code: BrokerProtocolCode::InvalidWire,
        })?;
    let roster_digest = match &object["rosterDigest"] {
        Value::Null => None,
        value => Some(digest_text(value)?),
    };
    Ok(BrokerChallenge {
        room,
        broker,
        nonce,
        expires_at,
        roster_digest,
    })
}

pub fn encode_broker_challenge(challenge: &BrokerChallenge) -> BrokerResult<Vec<u8>> {
    canonical_bytes(&challenge_value(challenge)?)
}

pub fn decode_broker_challenge(bytes: &[u8]) -> BrokerResult<BrokerChallenge> {
    let value = canonical_decode(bytes, BROKER_CHALLENGE_LIMIT)?;
    let challenge = parse_challenge(&value)?;
    if challenge_value(&challenge)? != value {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    Ok(challenge)
}

fn parse_auth(value: &Value) -> BrokerResult<BrokerAuth> {
    let object = exact_object(value, &["v", "type", "member", "roster", "signature"])?;
    if object["v"].as_u64() != Some(1) || object["type"].as_str() != Some("auth") {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    let member = fingerprint(&object["member"])?;
    let roster = match &object["roster"] {
        Value::Null => None,
        Value::String(wire) => {
            if wire.len() > 524_288usize.saturating_mul(4).div_ceil(3) {
                return fail(BrokerProtocolCode::Limit);
            }
            let bytes = base64_decode(wire, None, ROOM_WIRE_MAX_ROSTER)?;
            rooms::decode_roster(&bytes).map_err(map_wire_error)?;
            Some(wire.clone())
        }
        _ => return fail(BrokerProtocolCode::InvalidWire),
    };
    let signature = object["signature"]
        .as_str()
        .ok_or(BrokerProtocolError {
            code: BrokerProtocolCode::InvalidWire,
        })?
        .to_owned();
    base64_decode(&signature, Some(64), 64)?;
    Ok(BrokerAuth {
        member,
        roster,
        signature,
    })
}

fn control_value(control: &BrokerControl) -> BrokerResult<Value> {
    match control {
        BrokerControl::Auth(auth) => {
            if auth.member.len() != 64
                || !auth
                    .member
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return fail(BrokerProtocolCode::InvalidWire);
            }
            let mut roster_value = Value::Null;
            if let Some(roster) = &auth.roster {
                let bytes = base64_decode(roster, None, ROOM_WIRE_MAX_ROSTER)?;
                rooms::decode_roster(&bytes).map_err(map_wire_error)?;
                roster_value = Value::String(roster.clone());
            }
            base64_decode(&auth.signature, Some(64), 64)?;
            Ok(
                json!({"member":auth.member,"roster":roster_value,"signature":auth.signature,"type":"auth","v":1}),
            )
        }
        BrokerControl::RosterReady { digest } => {
            base64_decode(digest, Some(32), 32)?;
            Ok(json!({"digest":digest,"type":"roster_ready","v":1}))
        }
        BrokerControl::Received { digest } => {
            base64_decode(digest, Some(32), 32)?;
            Ok(json!({"digest":digest,"type":"received","v":1}))
        }
    }
}

fn parse_control(value: &Value) -> BrokerResult<BrokerControl> {
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or(BrokerProtocolError {
            code: BrokerProtocolCode::InvalidWire,
        })?;
    match kind {
        "auth" => Ok(BrokerControl::Auth(parse_auth(value)?)),
        "roster_ready" | "received" => {
            let object = exact_object(value, &["v", "type", "digest"])?;
            if object["v"].as_u64() != Some(1) || object["type"].as_str() != Some(kind) {
                return fail(BrokerProtocolCode::InvalidWire);
            }
            let digest = digest_text(&object["digest"])?;
            if kind == "received" {
                Ok(BrokerControl::Received { digest })
            } else {
                Ok(BrokerControl::RosterReady { digest })
            }
        }
        _ => fail(BrokerProtocolCode::InvalidWire),
    }
}

pub fn encode_broker_control(control: &BrokerControl) -> BrokerResult<Vec<u8>> {
    let wire = canonical_bytes(&control_value(control)?)?;
    if wire.len() > BROKER_CONTROL_LIMIT {
        return fail(BrokerProtocolCode::Limit);
    }
    Ok(wire)
}

pub fn decode_broker_control(bytes: &[u8]) -> BrokerResult<BrokerControl> {
    let value = canonical_decode(bytes, BROKER_CONTROL_LIMIT)?;
    let control = parse_control(&value)?;
    if control_value(&control)? != value {
        return fail(BrokerProtocolCode::InvalidWire);
    }
    Ok(control)
}

fn challenge_transcript(
    challenge: &BrokerChallenge,
    member: &str,
    initial_roster_digest: Option<&str>,
) -> BrokerResult<Vec<u8>> {
    let challenge = challenge_value(challenge)?;
    canonical_bytes(&json!([
        "agent-hub.rooms.broker.v1",
        "auth",
        challenge,
        member,
        initial_roster_digest
    ]))
}

pub fn verify_broker_auth(
    wire: &[u8],
    challenge: &BrokerChallenge,
    current_roster: Option<&VerifiedPublicRoster>,
) -> BrokerResult<VerifiedBrokerAuth> {
    let challenge_wire = encode_broker_challenge(challenge)?;
    let challenge = decode_broker_challenge(&challenge_wire)?;
    let auth = match decode_broker_control(wire)? {
        BrokerControl::Auth(auth) => auth,
        _ => return fail(BrokerProtocolCode::InvalidWire),
    };
    let (roster, signed_roster_digest, initial) = match challenge.roster_digest.as_deref() {
        None => {
            if auth.roster.is_none() || current_roster.is_some() {
                return fail(BrokerProtocolCode::Untrusted);
            }
            let roster_wire = base64_decode(
                auth.roster.as_deref().unwrap_or_default(),
                None,
                ROOM_WIRE_MAX_ROSTER,
            )?;
            let decoded = rooms::decode_roster(&roster_wire).map_err(map_wire_error)?;
            let roster = rooms::verify_public_roster(
                &roster_wire,
                &OwnerPin {
                    room: decoded.room.clone(),
                    owner: decoded.owner.clone(),
                    min_epoch: "0".into(),
                    digest: None,
                },
            )
            .map_err(map_wire_error)?;
            if roster.room() != challenge.room || roster.owner() != auth.member {
                return fail(BrokerProtocolCode::Untrusted);
            }
            let digest = roster.digest().to_owned();
            (roster, Some(digest), true)
        }
        Some(expected_digest) => {
            if auth.roster.is_some() {
                return fail(BrokerProtocolCode::Untrusted);
            }
            let Some(roster) = current_roster else {
                return fail(BrokerProtocolCode::Untrusted);
            };
            if roster.room() != challenge.room || roster.digest() != expected_digest {
                return fail(BrokerProtocolCode::Untrusted);
            }
            (roster.clone(), None, false)
        }
    };
    let member = roster
        .members()
        .iter()
        .find(|member| member.fingerprint == auth.member)
        .ok_or(BrokerProtocolError {
            code: BrokerProtocolCode::Untrusted,
        })?;
    let transcript =
        challenge_transcript(&challenge, &auth.member, signed_roster_digest.as_deref())?;
    let public_key = base64_decode(&member.signing_key, Some(32), 32)?;
    let key_bytes: [u8; 32] = public_key.try_into().map_err(|_| BrokerProtocolError {
        code: BrokerProtocolCode::InvalidWire,
    })?;
    let signature = base64_decode(&auth.signature, Some(64), 64)?;
    UnparsedPublicKey::new(&ED25519, key_bytes)
        .verify(&transcript, &signature)
        .map_err(|_| BrokerProtocolError {
            code: BrokerProtocolCode::AuthenticationFailed,
        })?;
    Ok(VerifiedBrokerAuth {
        member: auth.member,
        roster,
        initial,
    })
}

pub fn decode_frame(input: &[u8]) -> BrokerResult<FrameWire> {
    rooms::decode_frame(input).map_err(map_wire_error)
}

pub fn encode_frame(frame: &FrameWire) -> BrokerResult<Vec<u8>> {
    rooms::encode_frame(frame).map_err(map_wire_error)
}

pub fn decode_roster(input: &[u8]) -> BrokerResult<DecodedRoster> {
    rooms::decode_roster(input).map_err(map_wire_error)
}

pub fn verify_public_roster(input: &[u8], pin: &OwnerPin) -> BrokerResult<VerifiedPublicRoster> {
    rooms::verify_public_roster(input, pin).map_err(map_wire_error)
}

pub fn verify_public_frame(
    input: &[u8],
    roster: &VerifiedPublicRoster,
) -> BrokerResult<VerifiedPublicFrame> {
    rooms::verify_public_frame(input, roster).map_err(map_wire_error)
}
