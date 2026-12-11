//! Ciphertext-only room broker persistence and the public X1 wire proofs it trusts.

use std::{
    collections::{HashMap, HashSet},
    error::Error,
    fmt,
    fs::{self, OpenOptions},
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::signature::{ED25519, UnparsedPublicKey};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

const ROOM_WIRE_MAX_FRAME: usize = 131_072;
const ROOM_WIRE_MAX_ROSTER: usize = 524_288;
const MAX_MEMBERS: usize = 64;
const MAX_RECIPIENTS: usize = 64;
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const BROKER_SCHEMA_VERSION: u32 = 2;
const PREVIOUS_EPOCH_GRACE_MS: i64 = 60_000;

pub type RoomsResult<T> = std::result::Result<T, BrokerStoreError>;
pub type RoomWireResult<T> = std::result::Result<T, RoomWireError>;
type WireResult<T> = RoomWireResult<T>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoomWireCode {
    InvalidWire,
    Limit,
    Untrusted,
    WrongEpoch,
    AuthenticationFailed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RoomWireError {
    pub code: RoomWireCode,
}

impl fmt::Display for RoomWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "room wire: {:?}", self.code)
    }
}

impl Error for RoomWireError {}

fn wire_fail<T>(code: RoomWireCode) -> WireResult<T> {
    Err(RoomWireError { code })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BrokerStoreCode {
    Invalid,
    Busy,
    Corrupt,
    Unsupported,
    Limit,
    Untrusted,
    Conflict,
    Full,
    Expired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BrokerStoreError {
    pub code: BrokerStoreCode,
}

impl BrokerStoreError {
    const fn new(code: BrokerStoreCode) -> Self {
        Self { code }
    }
}

impl fmt::Display for BrokerStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "room store: {:?}", self.code)
    }
}

impl Error for BrokerStoreError {}

fn store_fail<T>(code: BrokerStoreCode) -> RoomsResult<T> {
    Err(BrokerStoreError::new(code))
}

fn store_sql_error(error: rusqlite::Error) -> BrokerStoreError {
    let text = error.to_string().to_ascii_lowercase();
    let code = if text.contains("busy") || text.contains("locked") {
        BrokerStoreCode::Busy
    } else if text.contains("malformed")
        || text.contains("not a database")
        || text.contains("corrupt")
    {
        BrokerStoreCode::Corrupt
    } else if text.contains("no such table")
        || text.contains("no such column")
        || text.contains("schema")
    {
        BrokerStoreCode::Unsupported
    } else {
        BrokerStoreCode::Invalid
    };
    BrokerStoreError::new(code)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicIdentity {
    pub fingerprint: String,
    pub signing_key: String,
    pub agreement_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameWire {
    pub room: String,
    pub epoch: String,
    pub sender: String,
    pub recipients: Vec<String>,
    pub seq: String,
    pub ephemeral: bool,
    pub codec_features: bool,
    pub nonce: String,
    pub ciphertext: String,
    pub signature: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedRoster {
    pub room: String,
    pub epoch: String,
    pub owner: String,
    pub members: Vec<PublicIdentity>,
    wire: Vec<u8>,
    value: Value,
}

impl DecodedRoster {
    pub fn wire(&self) -> Vec<u8> {
        self.wire.clone()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerPin {
    pub room: String,
    pub owner: String,
    pub min_epoch: String,
    pub digest: Option<String>,
}

/// An unforgeable, public-only result of signature and owner-pin verification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedPublicRoster {
    room: String,
    epoch: String,
    owner: String,
    digest: String,
    members: Vec<PublicIdentity>,
    wire: Vec<u8>,
}

impl VerifiedPublicRoster {
    pub fn room(&self) -> &str {
        &self.room
    }
    pub fn epoch(&self) -> &str {
        &self.epoch
    }
    pub fn owner(&self) -> &str {
        &self.owner
    }
    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn members(&self) -> &[PublicIdentity] {
        &self.members
    }
    pub fn wire(&self) -> Vec<u8> {
        self.wire.clone()
    }
}

/// An unforgeable, public-only result of frame signature and roster verification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedPublicFrame {
    room: String,
    epoch: String,
    sender: String,
    seq: String,
    digest: String,
    roster_digest: String,
    recipients: Vec<String>,
    ephemeral: bool,
    codec_features: bool,
    wire: Vec<u8>,
}

impl VerifiedPublicFrame {
    pub fn room(&self) -> &str {
        &self.room
    }
    pub fn epoch(&self) -> &str {
        &self.epoch
    }
    pub fn sender(&self) -> &str {
        &self.sender
    }
    pub fn seq(&self) -> &str {
        &self.seq
    }
    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn roster_digest(&self) -> &str {
        &self.roster_digest
    }
    pub fn recipients(&self) -> &[String] {
        &self.recipients
    }
    pub fn is_ephemeral(&self) -> bool {
        self.ephemeral
    }
    pub fn has_codec_features(&self) -> bool {
        self.codec_features
    }
    pub fn wire(&self) -> Vec<u8> {
        self.wire.clone()
    }
}

fn b64_encode(input: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(input)
}

fn b64_decode(input: &str, exact_len: Option<usize>, max_len: usize) -> WireResult<Vec<u8>> {
    if input.len() > max_len.saturating_mul(4).div_ceil(3) {
        return wire_fail(RoomWireCode::Limit);
    }
    if !input
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    let decoded = URL_SAFE_NO_PAD.decode(input).map_err(|_| RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    if b64_encode(&decoded) != input
        || decoded.len() > max_len
        || exact_len.is_some_and(|len| decoded.len() != len)
    {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    Ok(decoded)
}

fn is_fingerprint(input: &str) -> bool {
    input.len() == 64
        && input
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn valid_fingerprint(value: &Value) -> WireResult<String> {
    let text = value.as_str().ok_or(RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    if !is_fingerprint(text) {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    Ok(text.to_owned())
}

fn positive_u64(value: &Value) -> WireResult<String> {
    let text = value.as_str().ok_or(RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    if text.is_empty()
        || text.len() > 20
        || text.starts_with('0')
        || !text.bytes().all(|b| b.is_ascii_digit())
    {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    let number = text.parse::<u64>().map_err(|_| RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    if number == 0 {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    Ok(text.to_owned())
}

fn b64_field(value: &Value, exact_len: Option<usize>, max_len: usize) -> WireResult<String> {
    let text = value.as_str().ok_or(RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    b64_decode(text, exact_len, max_len)?;
    Ok(text.to_owned())
}

fn exact_object<'a>(value: &'a Value, keys: &[&str]) -> WireResult<&'a Map<String, Value>> {
    let object = value.as_object().ok_or(RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    if object.len() != keys.len() || keys.iter().any(|key| !object.contains_key(*key)) {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    Ok(object)
}

fn canonical_check(value: &Value, depth: usize) -> WireResult<()> {
    if depth > 12 {
        return wire_fail(RoomWireCode::Limit);
    }
    match value {
        Value::Null | Value::Bool(_) | Value::String(_) => Ok(()),
        Value::Number(number) => {
            let integer = number.as_i64().is_some() || number.as_u64().is_some();
            if !integer
                || number
                    .as_i64()
                    .is_some_and(|n| n.unsigned_abs() > MAX_SAFE_INTEGER)
                || number.as_u64().is_some_and(|n| n > MAX_SAFE_INTEGER)
            {
                wire_fail(RoomWireCode::InvalidWire)
            } else {
                Ok(())
            }
        }
        Value::Array(values) => {
            for item in values {
                canonical_check(item, depth + 1)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            for (key, item) in map {
                if matches!(key.as_str(), "__proto__" | "constructor" | "prototype") {
                    return wire_fail(RoomWireCode::InvalidWire);
                }
                canonical_check(item, depth + 1)?;
            }
            Ok(())
        }
    }
}

fn canonical_value(value: &Value) -> WireResult<Vec<u8>> {
    canonical_check(value, 0)?;
    serde_json::to_vec(value).map_err(|_| RoomWireError {
        code: RoomWireCode::InvalidWire,
    })
}

fn canonical_decode(input: &[u8], max_len: usize) -> WireResult<Value> {
    if input.is_empty() || input.len() > max_len {
        return wire_fail(RoomWireCode::Limit);
    }
    let value: Value = serde_json::from_slice(input).map_err(|_| RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    if canonical_value(&value)? != input {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    Ok(value)
}

fn canonical_digest(value: &Value) -> WireResult<String> {
    Ok(b64_encode(&Sha256::digest(canonical_value(value)?)))
}

fn verify_signature(public_key: &str, message: &[u8], signature: &str) -> WireResult<()> {
    let raw_key = b64_decode(public_key, Some(32), 32)?;
    let signature = b64_decode(signature, Some(64), 64)?;
    let key_bytes: [u8; 32] = raw_key.try_into().map_err(|_| RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    UnparsedPublicKey::new(&ED25519, key_bytes)
        .verify(message, &signature)
        .map_err(|_| RoomWireError {
            code: RoomWireCode::AuthenticationFailed,
        })
}

fn parse_identity(value: &Value) -> WireResult<PublicIdentity> {
    let object = exact_object(value, &["fingerprint", "signingKey", "agreementKey"])?;
    let identity = PublicIdentity {
        fingerprint: valid_fingerprint(&object["fingerprint"])?,
        signing_key: b64_field(&object["signingKey"], Some(32), 32)?,
        agreement_key: b64_field(&object["agreementKey"], Some(32), 32)?,
    };
    let key = b64_decode(&identity.signing_key, Some(32), 32)?;
    let digest = Sha256::digest(key);
    if hex::encode(digest) != identity.fingerprint {
        return wire_fail(RoomWireCode::Untrusted);
    }
    Ok(identity)
}

fn sorted_unique_strings(values: &[String]) -> bool {
    values.windows(2).all(|pair| pair[0] < pair[1])
}

fn valid_room_id(value: &Value) -> WireResult<String> {
    let room = b64_field(value, Some(32), 32)?;
    Ok(room)
}

fn parse_frame_value(value: &Value) -> WireResult<FrameWire> {
    let object = value.as_object().ok_or(RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    let ephemeral = object.contains_key("ephemeral");
    let codec_features = object.contains_key("codecFeatures");
    let mut keys = vec![
        "v",
        "type",
        "room",
        "epoch",
        "sender",
        "recipients",
        "seq",
        "nonce",
        "ciphertext",
        "signature",
    ];
    if ephemeral {
        keys.push("ephemeral");
    }
    if codec_features {
        keys.push("codecFeatures");
    }
    let object = exact_object(value, &keys)?;
    if object["v"].as_u64() != Some(1) || object["type"].as_str() != Some("frame") {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    if ephemeral && object["ephemeral"].as_bool() != Some(true)
        || codec_features && (object["codecFeatures"].as_bool() != Some(true) || !ephemeral)
    {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    let recipients_value = object["recipients"].as_array().ok_or(RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    if recipients_value.is_empty() || recipients_value.len() > MAX_RECIPIENTS {
        return wire_fail(RoomWireCode::Limit);
    }
    let recipients = recipients_value
        .iter()
        .map(valid_fingerprint)
        .collect::<WireResult<Vec<_>>>()?;
    if !sorted_unique_strings(&recipients) {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    let ciphertext = b64_field(&object["ciphertext"], None, 65_552)?;
    let ciphertext_len = b64_decode(&ciphertext, None, 65_552)?.len();
    if !(16..=65_552).contains(&ciphertext_len) {
        return wire_fail(RoomWireCode::Limit);
    }
    Ok(FrameWire {
        room: valid_room_id(&object["room"])?,
        epoch: positive_u64(&object["epoch"])?,
        sender: valid_fingerprint(&object["sender"])?,
        recipients,
        seq: positive_u64(&object["seq"])?,
        ephemeral,
        codec_features,
        nonce: b64_field(&object["nonce"], Some(12), 12)?,
        ciphertext,
        signature: b64_field(&object["signature"], Some(64), 64)?,
    })
}

fn frame_value(frame: &FrameWire) -> WireResult<Value> {
    if frame.codec_features && !frame.ephemeral
        || !is_fingerprint(&frame.sender)
        || frame.recipients.is_empty()
        || frame.recipients.len() > MAX_RECIPIENTS
        || !sorted_unique_strings(&frame.recipients)
        || frame
            .recipients
            .iter()
            .any(|recipient| !is_fingerprint(recipient))
    {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    let room = b64_decode(&frame.room, Some(32), 32)?;
    let nonce = b64_decode(&frame.nonce, Some(12), 12)?;
    let ciphertext = b64_decode(&frame.ciphertext, None, 65_552)?;
    let signature = b64_decode(&frame.signature, Some(64), 64)?;
    if room.len() != 32
        || nonce.len() != 12
        || !(16..=65_552).contains(&ciphertext.len())
        || signature.len() != 64
    {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    if !is_positive_decimal(&frame.epoch) || !is_positive_decimal(&frame.seq) {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    let mut object = serde_json::Map::new();
    object.insert("ciphertext".into(), Value::String(frame.ciphertext.clone()));
    object.insert("epoch".into(), Value::String(frame.epoch.clone()));
    if frame.ephemeral {
        object.insert("ephemeral".into(), Value::Bool(true));
    }
    if frame.codec_features {
        object.insert("codecFeatures".into(), Value::Bool(true));
    }
    object.insert("nonce".into(), Value::String(frame.nonce.clone()));
    object.insert("recipients".into(), json!(frame.recipients));
    object.insert("room".into(), Value::String(frame.room.clone()));
    object.insert("sender".into(), Value::String(frame.sender.clone()));
    object.insert("seq".into(), Value::String(frame.seq.clone()));
    object.insert("signature".into(), Value::String(frame.signature.clone()));
    object.insert("type".into(), Value::String("frame".into()));
    object.insert("v".into(), Value::Number(1.into()));
    Ok(Value::Object(object))
}

pub fn decode_frame(input: &[u8]) -> WireResult<FrameWire> {
    let value = canonical_decode(input, ROOM_WIRE_MAX_FRAME)?;
    parse_frame_value(&value)
}

pub fn encode_frame(frame: &FrameWire) -> WireResult<Vec<u8>> {
    let value = frame_value(frame)?;
    let wire = canonical_value(&value)?;
    if wire.len() > ROOM_WIRE_MAX_FRAME {
        return wire_fail(RoomWireCode::Limit);
    }
    Ok(wire)
}

fn parse_roster_value(value: &Value, wire: &[u8]) -> WireResult<DecodedRoster> {
    let object = exact_object(
        value,
        &[
            "v",
            "type",
            "room",
            "epoch",
            "owner",
            "members",
            "wraps",
            "privateNonce",
            "privateCiphertext",
            "signature",
        ],
    )?;
    if object["v"].as_u64() != Some(1) || object["type"].as_str() != Some("roster") {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    let members_value = object["members"].as_array().ok_or(RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    let wraps_value = object["wraps"].as_array().ok_or(RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    if members_value.is_empty()
        || members_value.len() > MAX_MEMBERS
        || wraps_value.len() != members_value.len()
    {
        return wire_fail(RoomWireCode::Limit);
    }
    let members = members_value
        .iter()
        .map(parse_identity)
        .collect::<WireResult<Vec<_>>>()?;
    let member_ids = members
        .iter()
        .map(|member| member.fingerprint.clone())
        .collect::<Vec<_>>();
    if !sorted_unique_strings(&member_ids) {
        return wire_fail(RoomWireCode::InvalidWire);
    }
    let owner = valid_fingerprint(&object["owner"])?;
    if !member_ids.contains(&owner) {
        return wire_fail(RoomWireCode::Untrusted);
    }
    let mut recipients = Vec::with_capacity(wraps_value.len());
    for wrap in wraps_value {
        let row = exact_object(
            wrap,
            &[
                "v",
                "owner",
                "recipient",
                "ephemeralKey",
                "salt",
                "nonce",
                "ciphertext",
                "signature",
            ],
        )?;
        if row["v"].as_u64() != Some(1) || valid_fingerprint(&row["owner"])? != owner {
            return wire_fail(RoomWireCode::Untrusted);
        }
        recipients.push(valid_fingerprint(&row["recipient"])?);
        b64_field(&row["ephemeralKey"], Some(32), 32)?;
        b64_field(&row["salt"], Some(32), 32)?;
        b64_field(&row["nonce"], Some(12), 12)?;
        let ciphertext = b64_field(&row["ciphertext"], Some(48), 48)?;
        if b64_decode(&ciphertext, Some(48), 48)?.len() != 48 {
            return wire_fail(RoomWireCode::InvalidWire);
        }
        b64_field(&row["signature"], Some(64), 64)?;
    }
    if !sorted_unique_strings(&recipients) || recipients != member_ids {
        return wire_fail(RoomWireCode::Untrusted);
    }
    b64_field(&object["privateNonce"], Some(12), 12)?;
    let private_ciphertext = b64_field(&object["privateCiphertext"], None, 524_288)?;
    let private_len = b64_decode(&private_ciphertext, None, 524_288)?.len();
    if !(16..=524_288).contains(&private_len) {
        return wire_fail(RoomWireCode::Limit);
    }
    Ok(DecodedRoster {
        room: valid_room_id(&object["room"])?,
        epoch: positive_u64(&object["epoch"])?,
        owner,
        members,
        wire: wire.to_vec(),
        value: value.clone(),
    })
}

pub fn decode_roster(input: &[u8]) -> WireResult<DecodedRoster> {
    let value = canonical_decode(input, ROOM_WIRE_MAX_ROSTER)?;
    parse_roster_value(&value, input)
}

pub fn verify_public_roster(input: &[u8], pin: &OwnerPin) -> WireResult<VerifiedPublicRoster> {
    let roster = decode_roster(input)?;
    if roster.room != pin.room || roster.owner != pin.owner {
        return wire_fail(RoomWireCode::Untrusted);
    }
    let min_epoch = if pin.min_epoch == "0" {
        0
    } else if is_positive_decimal(&pin.min_epoch) {
        pin.min_epoch.parse::<u64>().map_err(|_| RoomWireError {
            code: RoomWireCode::InvalidWire,
        })?
    } else {
        return wire_fail(RoomWireCode::InvalidWire);
    };
    let epoch = roster.epoch.parse::<u64>().map_err(|_| RoomWireError {
        code: RoomWireCode::InvalidWire,
    })?;
    if epoch < min_epoch {
        return wire_fail(RoomWireCode::WrongEpoch);
    }
    let digest = canonical_digest(&roster.value)?;
    if epoch == min_epoch
        && (pin
            .digest
            .as_deref()
            .is_none_or(|expected| expected != digest))
    {
        return wire_fail(RoomWireCode::Untrusted);
    }
    let owner_identity = roster
        .members
        .iter()
        .find(|member| member.fingerprint == roster.owner)
        .ok_or(RoomWireError {
            code: RoomWireCode::Untrusted,
        })?;
    let mut unsigned = roster.value.clone();
    let signature = unsigned
        .as_object_mut()
        .and_then(|object| object.remove("signature"))
        .and_then(|value| value.as_str().map(str::to_owned))
        .ok_or(RoomWireError {
            code: RoomWireCode::InvalidWire,
        })?;
    let transcript = canonical_value(&json!(["agent-hub.rooms.v1", "roster-signature", unsigned]))?;
    verify_signature(&owner_identity.signing_key, &transcript, &signature)?;
    Ok(VerifiedPublicRoster {
        room: roster.room,
        epoch: roster.epoch,
        owner: roster.owner,
        digest,
        members: roster.members,
        wire: roster.wire,
    })
}

pub fn verify_public_frame(
    input: &[u8],
    roster: &VerifiedPublicRoster,
) -> WireResult<VerifiedPublicFrame> {
    let value = canonical_decode(input, ROOM_WIRE_MAX_FRAME)?;
    let frame = parse_frame_value(&value)?;
    if frame.room != roster.room || frame.epoch != roster.epoch {
        return wire_fail(RoomWireCode::WrongEpoch);
    }
    let sender = roster
        .members
        .iter()
        .find(|member| member.fingerprint == frame.sender)
        .ok_or(RoomWireError {
            code: RoomWireCode::Untrusted,
        })?;
    if frame.recipients.iter().any(|recipient| {
        !roster
            .members
            .iter()
            .any(|member| member.fingerprint == *recipient)
    }) {
        return wire_fail(RoomWireCode::Untrusted);
    }
    let mut unsigned = value.clone();
    let signature = unsigned
        .as_object_mut()
        .and_then(|object| object.remove("signature"))
        .and_then(|value| value.as_str().map(str::to_owned))
        .ok_or(RoomWireError {
            code: RoomWireCode::InvalidWire,
        })?;
    let transcript = canonical_value(&json!(["agent-hub.rooms.v1", "frame-signature", unsigned]))?;
    verify_signature(&sender.signing_key, &transcript, &signature)?;
    Ok(VerifiedPublicFrame {
        room: frame.room,
        epoch: frame.epoch,
        sender: frame.sender,
        seq: frame.seq,
        digest: canonical_digest(&value)?,
        roster_digest: roster.digest.clone(),
        recipients: frame.recipients,
        ephemeral: frame.ephemeral,
        codec_features: frame.codec_features,
        wire: input.to_vec(),
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerLimits {
    pub rooms: u64,
    pub queued_per_room: u64,
    pub queued_global: u64,
    pub packet_bytes: u64,
    pub queued_bytes_per_room: u64,
    pub queue_ttl_ms: u64,
}

impl BrokerLimits {
    pub const MAX: Self = Self {
        rooms: 64,
        queued_per_room: 200,
        queued_global: 1_000,
        packet_bytes: 32 * 1024 * 1024,
        queued_bytes_per_room: 4 * 1024 * 1024,
        queue_ttl_ms: 24 * 60 * 60 * 1000,
    };

    fn validate(&self) -> RoomsResult<()> {
        let values = [
            (self.rooms, Self::MAX.rooms),
            (self.queued_per_room, Self::MAX.queued_per_room),
            (self.queued_global, Self::MAX.queued_global),
            (self.packet_bytes, Self::MAX.packet_bytes),
            (self.queued_bytes_per_room, Self::MAX.queued_bytes_per_room),
            (self.queue_ttl_ms, Self::MAX.queue_ttl_ms),
        ];
        if values
            .iter()
            .any(|(value, ceiling)| *value == 0 || *value > *ceiling || *value > i64::MAX as u64)
        {
            return store_fail(BrokerStoreCode::Limit);
        }
        Ok(())
    }
}

impl Default for BrokerLimits {
    fn default() -> Self {
        Self::MAX
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerRoomState {
    pub current: VerifiedPublicRoster,
    pub previous: Option<PreviousRoster>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreviousRoster {
    pub roster: VerifiedPublicRoster,
    pub expires_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallResult {
    pub changed: bool,
    pub revoked: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnqueueResult {
    pub digest: String,
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueuedFrame {
    pub digest: String,
    pub wire: Vec<u8>,
    pub expires_at: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BrokerStoreStats {
    pub rooms: u64,
    pub queued_frames: u64,
    pub queued_bytes: u64,
}

struct StoreInner {
    connection: Connection,
    rooms: HashMap<String, BrokerRoomState>,
}

/// Durable ciphertext-only queue and monotonic public roster pins for one server process.
pub struct RoomsStore {
    inner: Mutex<StoreInner>,
    limits: BrokerLimits,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
}

impl RoomsStore {
    pub fn open(data_dir: &Path, limits: BrokerLimits) -> RoomsResult<Self> {
        Self::open_with_clock(data_dir, limits, Arc::new(now_ms))
    }

    /// Opens the store with an injected millisecond clock. The relay passes its own clock so
    /// challenge, roster and queue deadlines share one time source.
    pub fn open_with_clock(
        data_dir: &Path,
        limits: BrokerLimits,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    ) -> RoomsResult<Self> {
        limits.validate()?;
        fs::create_dir_all(data_dir)
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))?;
        let metadata = fs::symlink_metadata(data_dir)
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return store_fail(BrokerStoreCode::Invalid);
        }
        let file = data_dir.join("rooms.db");
        let created = create_private_file(&file)?;
        let file_meta = fs::symlink_metadata(&file)
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))?;
        if file_meta.file_type().is_symlink() || !file_meta.is_file() {
            return store_fail(BrokerStoreCode::Invalid);
        }
        set_private_file_mode(&file)
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))?;
        let mut connection =
            Connection::open_with_flags(&file, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)
                .map_err(store_sql_error)?;
        connection
            .busy_timeout(std::time::Duration::from_millis(1))
            .map_err(store_sql_error)?;
        connection
            .pragma_update(None, "journal_mode", "DELETE")
            .map_err(store_sql_error)?;
        connection
            .pragma_update(None, "synchronous", "EXTRA")
            .map_err(store_sql_error)?;
        connection
            .pragma_update(None, "locking_mode", "EXCLUSIVE")
            .map_err(store_sql_error)?;
        connection
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(store_sql_error)?;
        initialize_schema(&mut connection, created)?;
        set_private_file_mode(&file)
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))?;
        let now = clock();
        if now < 0 {
            return store_fail(BrokerStoreCode::Invalid);
        }
        let rooms = restore(&mut connection, &limits, now)?;
        Ok(Self {
            inner: Mutex::new(StoreInner { connection, rooms }),
            limits,
            clock,
        })
    }

    fn lock(&self) -> RoomsResult<MutexGuard<'_, StoreInner>> {
        self.inner
            .lock()
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))
    }

    fn now(&self) -> RoomsResult<i64> {
        let value = (self.clock)();
        if value < 0 {
            store_fail(BrokerStoreCode::Invalid)
        } else {
            Ok(value)
        }
    }

    pub fn current(&self, room: &str) -> RoomsResult<Option<BrokerRoomState>> {
        let inner = self.lock()?;
        let now = self.now()?;
        let Some(state) = inner.rooms.get(room) else {
            return Ok(None);
        };
        let previous = state
            .previous
            .as_ref()
            .filter(|previous| previous.expires_at > now)
            .cloned();
        Ok(Some(BrokerRoomState {
            current: state.current.clone(),
            previous,
        }))
    }

    pub fn install(
        &self,
        proof: &VerifiedPublicRoster,
        authorized_owner: &str,
    ) -> RoomsResult<InstallResult> {
        let mut inner = self.lock()?;
        if authorized_owner != proof.owner {
            return store_fail(BrokerStoreCode::Untrusted);
        }
        let now = self.now()?;
        let before = inner.rooms.get(&proof.room).cloned();
        if let Some(existing) = &before {
            if proof.owner != existing.current.owner {
                return store_fail(BrokerStoreCode::Untrusted);
            }
            let current_epoch = existing
                .current
                .epoch
                .parse::<u64>()
                .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
            let next_epoch = proof
                .epoch
                .parse::<u64>()
                .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Untrusted))?;
            if next_epoch == current_epoch {
                if proof.digest != existing.current.digest {
                    return store_fail(BrokerStoreCode::Conflict);
                }
                return Ok(InstallResult {
                    changed: false,
                    revoked: Vec::new(),
                });
            }
            if next_epoch < current_epoch {
                return store_fail(BrokerStoreCode::Conflict);
            }
        } else if inner.rooms.len() as u64 >= self.limits.rooms {
            return store_fail(BrokerStoreCode::Full);
        }
        let adjacent = before.as_ref().is_some_and(|state| {
            proof
                .epoch
                .parse::<u64>()
                .ok()
                .zip(state.current.epoch.parse::<u64>().ok())
                .is_some_and(|(next, current)| current.checked_add(1) == Some(next))
        });
        let grace_expiry = now
            .checked_add(PREVIOUS_EPOCH_GRACE_MS)
            .ok_or(BrokerStoreError::new(BrokerStoreCode::Invalid))?;
        let previous = if adjacent {
            before.as_ref().map(|state| PreviousRoster {
                roster: state.current.clone(),
                expires_at: grace_expiry,
            })
        } else {
            None
        };
        let next_state = BrokerRoomState {
            current: proof.clone(),
            previous,
        };
        let prior_keys = before
            .as_ref()
            .map(|state| member_key_map(&state.current.members))
            .unwrap_or_default();
        let next_keys = member_key_map(&proof.members);
        let mut revoked = prior_keys
            .keys()
            .filter(|id| next_keys.get(*id) != prior_keys.get(*id))
            .cloned()
            .collect::<Vec<_>>();
        revoked.sort();
        {
            let tx = inner
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(store_sql_error)?;
            if before.is_some() {
                tx.execute(
                    "UPDATE rooms SET current_epoch=?1,current_digest=?2,current_wire=?3,previous_epoch=?4,previous_digest=?5,previous_wire=?6,previous_expires_at=?7 WHERE room=?8",
                    params![proof.epoch, proof.digest, proof.wire, next_state.previous.as_ref().map(|p| p.roster.epoch.as_str()),
                        next_state.previous.as_ref().map(|p| p.roster.digest.as_str()), next_state.previous.as_ref().map(|p| p.roster.wire.as_slice()),
                        next_state.previous.as_ref().map(|p| p.expires_at), proof.room],
                ).map_err(store_sql_error)?;
            } else {
                tx.execute(
                    "INSERT INTO rooms(room,owner,current_epoch,current_digest,current_wire) VALUES(?1,?2,?3,?4,?5)",
                    params![proof.room, proof.owner, proof.epoch, proof.digest, proof.wire],
                ).map_err(store_sql_error)?;
            }
            for fingerprint in prior_keys.keys() {
                if next_keys.get(fingerprint) != prior_keys.get(fingerprint) {
                    tx.execute(
                        "DELETE FROM sender_floors WHERE room=?1 AND sender=?2",
                        params![proof.room, fingerprint],
                    )
                    .map_err(store_sql_error)?;
                }
            }
            purge_invalid_rows(&tx, &proof.room, &next_state, now)?;
            tx.commit().map_err(store_sql_error)?;
        }
        inner.rooms.insert(proof.room.clone(), next_state);
        Ok(InstallResult {
            changed: true,
            revoked,
        })
    }

    pub fn enqueue(
        &self,
        proof: &VerifiedPublicFrame,
        authorized_sender: &str,
        online_recipients: &[String],
    ) -> RoomsResult<EnqueueResult> {
        if authorized_sender != proof.sender {
            return store_fail(BrokerStoreCode::Untrusted);
        }
        self.sweep()?;
        let mut inner = self.lock()?;
        let wire = proof.wire.clone();
        let byte_len = wire.len() as u64;
        let mut result = None;
        let mut expired_previous = false;
        let now = self.now()?;
        let mut state = inner.rooms.get(&proof.room).cloned();
        {
            let tx = inner
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(store_sql_error)?;
            tx.execute("DELETE FROM queued_frames WHERE expires_at<=?1", [now])
                .map_err(store_sql_error)?;
            if state
                .as_ref()
                .and_then(|s| s.previous.as_ref())
                .is_some_and(|p| p.expires_at <= now)
            {
                let old_epoch = state
                    .as_ref()
                    .and_then(|s| s.previous.as_ref())
                    .map(|p| p.roster.epoch.as_str())
                    .unwrap_or("");
                tx.execute(
                    "DELETE FROM queued_frames WHERE room=?1 AND epoch=?2",
                    params![proof.room, old_epoch],
                )
                .map_err(store_sql_error)?;
                tx.execute("UPDATE rooms SET previous_epoch=NULL,previous_digest=NULL,previous_wire=NULL,previous_expires_at=NULL WHERE room=?1", [&proof.room]).map_err(store_sql_error)?;
                if let Some(previous_state) = state.as_mut() {
                    previous_state.previous = None;
                }
                expired_previous = true;
            }
            let roster = roster_for_proof(state.as_ref(), proof, now);
            let Some(state_ref) = state.as_ref() else {
                return store_fail(BrokerStoreCode::Untrusted);
            };
            let Some(roster) = roster else {
                return store_fail(BrokerStoreCode::Untrusted);
            };
            if !roster
                .members
                .iter()
                .any(|member| member.fingerprint == proof.sender)
                || proof.recipients.is_empty()
                || proof.recipients.iter().any(|recipient| {
                    !roster
                        .members
                        .iter()
                        .any(|member| member.fingerprint == *recipient)
                })
            {
                return store_fail(BrokerStoreCode::Untrusted);
            }
            let current_keys = member_key_map(&state_ref.current.members);
            let proof_keys = member_key_map(&roster.members);
            let online = online_recipients
                .iter()
                .map(String::as_str)
                .collect::<HashSet<_>>();
            let mut recipients = proof
                .recipients
                .iter()
                .filter(|recipient| {
                    current_keys.contains_key(*recipient)
                        && current_keys.get(*recipient) == proof_keys.get(*recipient)
                })
                .cloned()
                .collect::<Vec<_>>();
            recipients.sort();
            recipients.dedup();
            if recipients.is_empty() {
                return store_fail(BrokerStoreCode::Untrusted);
            }
            let retained: Option<String> = tx
                .query_row(
                    "SELECT digest FROM queued_frames WHERE room=?1 AND sender=?2 AND seq=?3",
                    params![proof.room, proof.sender, proof.seq],
                    |row| row.get(0),
                )
                .optional()
                .map_err(store_sql_error)?;
            if let Some(digest) = retained {
                if digest != proof.digest {
                    return store_fail(BrokerStoreCode::Conflict);
                }
                result = Some(EnqueueResult {
                    digest: proof.digest.clone(),
                    duplicate: true,
                });
            } else {
                let floor: Option<(String, String)> = tx
                    .query_row(
                        "SELECT seq,digest FROM sender_floors WHERE room=?1 AND sender=?2",
                        params![proof.room, proof.sender],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()
                    .map_err(store_sql_error)?;
                if let Some((floor_seq, floor_digest)) = floor {
                    let next_seq = proof
                        .seq
                        .parse::<u64>()
                        .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Untrusted))?;
                    let prior_seq = floor_seq
                        .parse::<u64>()
                        .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
                    if next_seq == prior_seq {
                        if floor_digest != proof.digest {
                            return store_fail(BrokerStoreCode::Conflict);
                        }
                        result = Some(EnqueueResult {
                            digest: proof.digest.clone(),
                            duplicate: true,
                        });
                    } else if next_seq < prior_seq {
                        return store_fail(BrokerStoreCode::Conflict);
                    }
                }
                if result.is_none() {
                    if proof.ephemeral {
                        remove_ephemeral(
                            &tx,
                            Some(&proof.room),
                            Some(&proof.sender),
                            None,
                            Some(proof.codec_features),
                        )?;
                        recipients.retain(|recipient| online.contains(recipient.as_str()));
                    }
                    let (total_count, total_bytes): (i64, i64) = tx
                        .query_row(
                            "SELECT COUNT(*),COALESCE(SUM(length(wire)),0) FROM queued_frames",
                            [],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .map_err(store_sql_error)?;
                    let (room_count, room_bytes): (i64, i64) = tx.query_row(
                        "SELECT COUNT(*),COALESCE(SUM(length(wire)),0) FROM queued_frames WHERE room=?1", [&proof.room],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    ).map_err(store_sql_error)?;
                    if byte_len > self.limits.packet_bytes
                        || byte_len > self.limits.queued_bytes_per_room
                        || (!recipients.is_empty()
                            && (room_count as u64 >= self.limits.queued_per_room
                                || room_bytes as u64 + byte_len
                                    > self.limits.queued_bytes_per_room
                                || total_count as u64 >= self.limits.queued_global
                                || total_bytes as u64 + byte_len > self.limits.packet_bytes))
                    {
                        return store_fail(BrokerStoreCode::Full);
                    }
                    let expires_at = now
                        .checked_add(self.limits.queue_ttl_ms as i64)
                        .ok_or(BrokerStoreError::new(BrokerStoreCode::Invalid))?;
                    tx.execute(
                        "INSERT INTO sender_floors(room,sender,seq,digest) VALUES(?1,?2,?3,?4) ON CONFLICT(room,sender) DO UPDATE SET seq=excluded.seq,digest=excluded.digest",
                        params![proof.room, proof.sender, proof.seq, proof.digest],
                    ).map_err(store_sql_error)?;
                    if !recipients.is_empty() {
                        let recipients_json = serde_json::to_string(&recipients)
                            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))?;
                        tx.execute(
                            "INSERT INTO queued_frames(room,sender,seq,digest,wire,recipients,created_at,expires_at,epoch) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                            params![proof.room, proof.sender, proof.seq, proof.digest, wire, recipients_json, now, expires_at, proof.epoch],
                        ).map_err(store_sql_error)?;
                    }
                    result = Some(EnqueueResult {
                        digest: proof.digest.clone(),
                        duplicate: false,
                    });
                }
            }
            tx.commit().map_err(store_sql_error)?;
        }
        if expired_previous && let Some(state) = inner.rooms.get_mut(&proof.room) {
            state.previous = None;
        }
        result.ok_or(BrokerStoreError::new(BrokerStoreCode::Invalid))
    }

    pub fn disconnect(&self, room: &str, recipient: &str) -> RoomsResult<()> {
        let mut inner = self.lock()?;
        let tx = inner
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(store_sql_error)?;
        remove_ephemeral(&tx, Some(room), None, Some(recipient), None)?;
        tx.commit().map_err(store_sql_error)
    }

    pub fn next(&self, room: &str, recipient: &str) -> RoomsResult<Option<QueuedFrame>> {
        let mut inner = self.lock()?;
        let Some(mut state) = inner.rooms.get(room).cloned() else {
            return Ok(None);
        };
        let now = self.now()?;
        let mut expired_previous = false;
        let selected_state;
        {
            let tx = inner
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(store_sql_error)?;
            tx.execute(
                "DELETE FROM queued_frames WHERE room=?1 AND expires_at<=?2",
                params![room, now],
            )
            .map_err(store_sql_error)?;
            if state
                .previous
                .as_ref()
                .is_some_and(|previous| previous.expires_at <= now)
            {
                let old_epoch = state
                    .previous
                    .as_ref()
                    .map(|previous| previous.roster.epoch.as_str())
                    .unwrap_or("");
                tx.execute(
                    "DELETE FROM queued_frames WHERE room=?1 AND epoch=?2",
                    params![room, old_epoch],
                )
                .map_err(store_sql_error)?;
                tx.execute("UPDATE rooms SET previous_epoch=NULL,previous_digest=NULL,previous_wire=NULL,previous_expires_at=NULL WHERE room=?1", [room]).map_err(store_sql_error)?;
                state.previous = None;
                expired_previous = true;
            }
            tx.commit().map_err(store_sql_error)?;
            selected_state = state.clone();
        }
        if expired_previous {
            inner.rooms.insert(room.to_owned(), state.clone());
        }
        if !state
            .current
            .members
            .iter()
            .any(|member| member.fingerprint == recipient)
        {
            return Ok(None);
        }
        let previous_epoch = state
            .previous
            .as_ref()
            .filter(|previous| previous.expires_at > now)
            .map(|previous| previous.roster.epoch.as_str())
            .unwrap_or(state.current.epoch.as_str());
        let mut statement = inner.connection.prepare(
            "SELECT rowid,digest,recipients,epoch,expires_at FROM queued_frames WHERE room=?1 AND expires_at>?2 AND epoch IN (?3,?4) ORDER BY rowid",
        ).map_err(store_sql_error)?;
        let rows = statement
            .query_map(
                params![room, now, state.current.epoch, previous_epoch],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, i64>(4)?,
                    ))
                },
            )
            .map_err(store_sql_error)?;
        for row in rows {
            let (rowid, digest, recipients, epoch, expires_at) = row.map_err(store_sql_error)?;
            if !parse_recipients(&recipients)?
                .iter()
                .any(|member| member == recipient)
            {
                continue;
            }
            let wire: Vec<u8> = inner
                .connection
                .query_row(
                    "SELECT wire FROM queued_frames WHERE rowid=?1",
                    [rowid],
                    |row| row.get(0),
                )
                .map_err(store_sql_error)?;
            let expires_at = if epoch == selected_state.current.epoch {
                expires_at
            } else {
                state
                    .previous
                    .as_ref()
                    .map_or(expires_at, |previous| expires_at.min(previous.expires_at))
            };
            return Ok(Some(QueuedFrame {
                digest,
                wire: wire.clone(),
                expires_at,
            }));
        }
        Ok(None)
    }

    pub fn ack(&self, room: &str, recipient: &str, digest: &str) -> RoomsResult<()> {
        let mut inner = self.lock()?;
        let Some(mut state) = inner.rooms.get(room).cloned() else {
            return store_fail(BrokerStoreCode::Untrusted);
        };
        let now = self.now()?;
        let tx = inner
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(store_sql_error)?;
        tx.execute(
            "DELETE FROM queued_frames WHERE room=?1 AND expires_at<=?2",
            params![room, now],
        )
        .map_err(store_sql_error)?;
        if state
            .previous
            .as_ref()
            .is_some_and(|previous| previous.expires_at <= now)
        {
            let old_epoch = state
                .previous
                .as_ref()
                .map(|previous| previous.roster.epoch.as_str())
                .unwrap_or("");
            tx.execute(
                "DELETE FROM queued_frames WHERE room=?1 AND epoch=?2",
                params![room, old_epoch],
            )
            .map_err(store_sql_error)?;
            tx.execute("UPDATE rooms SET previous_epoch=NULL,previous_digest=NULL,previous_wire=NULL,previous_expires_at=NULL WHERE room=?1", [room]).map_err(store_sql_error)?;
            state.previous = None;
        }
        if !state
            .current
            .members
            .iter()
            .any(|member| member.fingerprint == recipient)
        {
            return store_fail(BrokerStoreCode::Untrusted);
        }
        let previous_epoch = state
            .previous
            .as_ref()
            .filter(|previous| previous.expires_at > now)
            .map(|previous| previous.roster.epoch.as_str())
            .unwrap_or(state.current.epoch.as_str());
        let row: Option<(i64, String)> = tx.query_row(
            "SELECT rowid,recipients FROM queued_frames WHERE room=?1 AND digest=?2 AND expires_at>?3 AND epoch IN (?4,?5) LIMIT 1",
            params![room, digest, now, state.current.epoch, previous_epoch], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional().map_err(store_sql_error)?;
        if let Some((rowid, recipients)) = row {
            let members = parse_recipients(&recipients)?;
            if members.iter().any(|member| member == recipient) {
                let remaining = members
                    .into_iter()
                    .filter(|member| member != recipient)
                    .collect::<Vec<_>>();
                if remaining.is_empty() {
                    tx.execute("DELETE FROM queued_frames WHERE rowid=?1", [rowid])
                        .map_err(store_sql_error)?;
                } else {
                    let encoded = serde_json::to_string(&remaining)
                        .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
                    tx.execute(
                        "UPDATE queued_frames SET recipients=?1 WHERE rowid=?2",
                        params![encoded, rowid],
                    )
                    .map_err(store_sql_error)?;
                }
            }
        }
        tx.commit().map_err(store_sql_error)?;
        inner.rooms.insert(room.to_owned(), state);
        Ok(())
    }

    pub fn sweep(&self) -> RoomsResult<()> {
        let mut inner = self.lock()?;
        let now = self.now()?;
        let expired = inner
            .rooms
            .iter()
            .filter_map(|(room, state)| {
                state
                    .previous
                    .as_ref()
                    .filter(|previous| previous.expires_at <= now)
                    .map(|previous| (room.clone(), previous.roster.epoch.clone()))
            })
            .collect::<Vec<_>>();
        let tx = inner
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(store_sql_error)?;
        tx.execute("DELETE FROM queued_frames WHERE expires_at<=?1", [now])
            .map_err(store_sql_error)?;
        for (room, epoch) in &expired {
            tx.execute(
                "DELETE FROM queued_frames WHERE room=?1 AND epoch=?2",
                params![room, epoch],
            )
            .map_err(store_sql_error)?;
            tx.execute("UPDATE rooms SET previous_epoch=NULL,previous_digest=NULL,previous_wire=NULL,previous_expires_at=NULL WHERE room=?1", [room]).map_err(store_sql_error)?;
        }
        tx.commit().map_err(store_sql_error)?;
        for (room, _) in expired {
            if let Some(state) = inner.rooms.get_mut(&room) {
                state.previous = None;
            }
        }
        Ok(())
    }

    pub fn stats(&self) -> RoomsResult<BrokerStoreStats> {
        let inner = self.lock()?;
        store_stats(&inner.connection)
    }

    pub fn drop_room(&self, room: &str) -> RoomsResult<bool> {
        b64_decode(room, Some(32), 32)
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))?;
        let mut inner = self.lock()?;
        let tx = inner
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(store_sql_error)?;
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM rooms WHERE room=?1)",
                [room],
                |row| row.get(0),
            )
            .map_err(store_sql_error)?;
        if exists {
            tx.execute("DELETE FROM queued_frames WHERE room=?1", [room])
                .map_err(store_sql_error)?;
            tx.execute("DELETE FROM sender_floors WHERE room=?1", [room])
                .map_err(store_sql_error)?;
            tx.execute("DELETE FROM rooms WHERE room=?1", [room])
                .map_err(store_sql_error)?;
        }
        tx.commit().map_err(store_sql_error)?;
        inner.rooms.remove(room);
        Ok(exists)
    }

    pub fn close(self) -> RoomsResult<()> {
        let inner = self
            .inner
            .into_inner()
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))?;
        inner
            .connection
            .close()
            .map_err(|(_, error)| store_sql_error(error))
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(-1)
}

fn create_private_file(path: &Path) -> RoomsResult<bool> {
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    match options.open(path) {
        Ok(file) => {
            drop(file);
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(_) => store_fail(BrokerStoreCode::Invalid),
    }
}

fn set_private_file_mode(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn initialize_schema(connection: &mut Connection, created: bool) -> RoomsResult<()> {
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Exclusive)
        .map_err(store_sql_error)?;
    let version: u32 = tx
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(store_sql_error)?;
    if ![0, 1, BROKER_SCHEMA_VERSION].contains(&version) {
        return store_fail(BrokerStoreCode::Unsupported);
    }
    if version == 0 {
        if !created {
            return store_fail(BrokerStoreCode::Corrupt);
        }
        let tables = user_tables(&tx)?;
        if !tables.is_empty() {
            return store_fail(BrokerStoreCode::Unsupported);
        }
        create_schema(&tx)?;
        tx.pragma_update(None, "user_version", BROKER_SCHEMA_VERSION)
            .map_err(store_sql_error)?;
    } else if version == 1 {
        validate_schema(&tx, 1)?;
        tx.execute_batch("ALTER TABLE queued_frames ADD COLUMN epoch TEXT NOT NULL DEFAULT '0';")
            .map_err(store_sql_error)?;
        let legacy = {
            let mut statement = tx
                .prepare("SELECT room,sender,seq,wire FROM queued_frames")
                .map_err(store_sql_error)?;
            statement
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Vec<u8>>(3)?,
                    ))
                })
                .map_err(store_sql_error)?
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(store_sql_error)?
        };
        for (room, sender, seq, wire) in legacy {
            let frame =
                decode_frame(&wire).map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
            if frame.room != room || frame.sender != sender || frame.seq != seq {
                return store_fail(BrokerStoreCode::Corrupt);
            }
            tx.execute(
                "UPDATE queued_frames SET epoch=?1 WHERE room=?2 AND sender=?3 AND seq=?4",
                params![frame.epoch, room, sender, seq],
            )
            .map_err(store_sql_error)?;
        }
        tx.execute_batch("CREATE INDEX IF NOT EXISTS queued_frames_room ON queued_frames(room); CREATE INDEX queued_frames_expiry ON queued_frames(expires_at);").map_err(store_sql_error)?;
        tx.pragma_update(None, "user_version", BROKER_SCHEMA_VERSION)
            .map_err(store_sql_error)?;
        validate_schema(&tx, BROKER_SCHEMA_VERSION)?;
    } else {
        validate_schema(&tx, BROKER_SCHEMA_VERSION)?;
    }
    let check: Vec<String> = tx
        .prepare("PRAGMA quick_check")
        .map_err(store_sql_error)?
        .query_map([], |row| row.get(0))
        .map_err(store_sql_error)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(store_sql_error)?;
    if check.iter().any(|value| value != "ok") {
        return store_fail(BrokerStoreCode::Corrupt);
    }
    tx.commit().map_err(store_sql_error)
}

fn create_schema(tx: &Transaction<'_>) -> RoomsResult<()> {
    tx.execute_batch(
        "CREATE TABLE rooms (
            room TEXT PRIMARY KEY, owner TEXT NOT NULL, current_epoch TEXT NOT NULL, current_digest TEXT NOT NULL,
            current_wire BLOB NOT NULL, previous_epoch TEXT, previous_digest TEXT, previous_wire BLOB,
            previous_expires_at INTEGER,
            CHECK ((previous_epoch IS NULL AND previous_digest IS NULL AND previous_wire IS NULL AND previous_expires_at IS NULL)
              OR (previous_epoch IS NOT NULL AND previous_digest IS NOT NULL AND previous_wire IS NOT NULL AND previous_expires_at IS NOT NULL))
          ) WITHOUT ROWID;
          CREATE TABLE sender_floors (
            room TEXT NOT NULL, sender TEXT NOT NULL, seq TEXT NOT NULL, digest TEXT NOT NULL,
            PRIMARY KEY (room,sender), FOREIGN KEY (room) REFERENCES rooms(room) ON DELETE CASCADE
          ) WITHOUT ROWID;
          CREATE TABLE queued_frames (
            room TEXT NOT NULL, sender TEXT NOT NULL, seq TEXT NOT NULL, digest TEXT NOT NULL,
            wire BLOB NOT NULL, recipients TEXT NOT NULL, created_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, epoch TEXT NOT NULL,
            PRIMARY KEY (room,sender,seq), FOREIGN KEY (room) REFERENCES rooms(room) ON DELETE CASCADE
          );
          CREATE INDEX queued_frames_room ON queued_frames(room);
          CREATE INDEX queued_frames_expiry ON queued_frames(expires_at);",
    ).map_err(store_sql_error)
}

fn user_tables(connection: &Connection) -> RoomsResult<Vec<String>> {
    let mut statement = connection.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").map_err(store_sql_error)?;
    statement
        .query_map([], |row| row.get(0))
        .map_err(store_sql_error)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(store_sql_error)
}

fn validate_schema(connection: &Connection, version: u32) -> RoomsResult<()> {
    let mut tables = user_tables(connection)?;
    tables.sort();
    let mut expected_tables = vec![
        "queued_frames".to_owned(),
        "rooms".to_owned(),
        "sender_floors".to_owned(),
    ];
    expected_tables.sort();
    if tables != expected_tables {
        return store_fail(BrokerStoreCode::Unsupported);
    }
    let queued_columns = if version >= 2 {
        vec![
            "room",
            "sender",
            "seq",
            "digest",
            "wire",
            "recipients",
            "created_at",
            "expires_at",
            "epoch",
        ]
    } else {
        vec![
            "room",
            "sender",
            "seq",
            "digest",
            "wire",
            "recipients",
            "created_at",
            "expires_at",
        ]
    };
    let schemas: [(&str, &[&str]); 3] = [
        (
            "rooms",
            &[
                "room",
                "owner",
                "current_epoch",
                "current_digest",
                "current_wire",
                "previous_epoch",
                "previous_digest",
                "previous_wire",
                "previous_expires_at",
            ],
        ),
        ("sender_floors", &["room", "sender", "seq", "digest"]),
        ("queued_frames", &queued_columns),
    ];
    for (table, expected) in schemas {
        let mut statement = connection
            .prepare(&format!("PRAGMA table_info({table})"))
            .map_err(store_sql_error)?;
        let columns = statement
            .query_map([], |row| row.get::<_, String>(1))
            .map_err(store_sql_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(store_sql_error)?;
        if columns.iter().map(String::as_str).collect::<Vec<_>>() != expected {
            return store_fail(BrokerStoreCode::Unsupported);
        }
    }
    let queued_sql: Option<String> = connection
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='queued_frames'",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(store_sql_error)?;
    if queued_sql
        .as_deref()
        .is_none_or(|sql| sql.to_ascii_uppercase().contains("WITHOUT ROWID"))
    {
        return store_fail(BrokerStoreCode::Unsupported);
    }
    connection
        .prepare("SELECT rowid FROM queued_frames LIMIT 0")
        .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Unsupported))?;
    if version >= 2 {
        let indexes = {
            let mut statement = connection.prepare("SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='queued_frames'").map_err(store_sql_error)?;
            statement
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(store_sql_error)?
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(store_sql_error)?
        };
        if !indexes.iter().any(|name| name == "queued_frames_room")
            || !indexes.iter().any(|name| name == "queued_frames_expiry")
        {
            return store_fail(BrokerStoreCode::Unsupported);
        }
        for (index, expected) in [
            ("queued_frames_room", "room"),
            ("queued_frames_expiry", "expires_at"),
        ] {
            let column: Option<String> = connection
                .query_row(&format!("PRAGMA index_info({index})"), [], |row| row.get(2))
                .optional()
                .map_err(store_sql_error)?;
            if column.as_deref() != Some(expected) {
                return store_fail(BrokerStoreCode::Unsupported);
            }
        }
    }
    Ok(())
}

fn restore(
    connection: &mut Connection,
    limits: &BrokerLimits,
    now: i64,
) -> RoomsResult<HashMap<String, BrokerRoomState>> {
    let rows = {
        let mut statement = connection.prepare("SELECT room,owner,current_epoch,current_digest,current_wire,previous_epoch,previous_digest,previous_wire,previous_expires_at FROM rooms ORDER BY room").map_err(store_sql_error)?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, Option<Vec<u8>>>(7)?,
                    row.get::<_, Option<i64>>(8)?,
                ))
            })
            .map_err(store_sql_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(store_sql_error)?
    };
    if rows.len() as u64 > limits.rooms {
        return store_fail(BrokerStoreCode::Corrupt);
    }
    let mut rooms = HashMap::new();
    for (
        room,
        owner,
        epoch,
        digest,
        wire,
        previous_epoch,
        previous_digest,
        previous_wire,
        previous_expires_at,
    ) in rows
    {
        if wire.is_empty() {
            return store_fail(BrokerStoreCode::Corrupt);
        }
        let current = verify_public_roster(
            &wire,
            &OwnerPin {
                room: room.clone(),
                owner: owner.clone(),
                min_epoch: epoch.clone(),
                digest: Some(digest.clone()),
            },
        )
        .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        if current.digest != digest || current.epoch != epoch {
            return store_fail(BrokerStoreCode::Corrupt);
        }
        let previous = match (
            previous_epoch,
            previous_digest,
            previous_wire,
            previous_expires_at,
        ) {
            (Some(epoch), Some(digest), Some(wire), Some(expires_at)) => {
                if wire.is_empty()
                    || expires_at <= 0
                    || expires_at > now.saturating_add(PREVIOUS_EPOCH_GRACE_MS)
                {
                    return store_fail(BrokerStoreCode::Corrupt);
                }
                let prior = verify_public_roster(
                    &wire,
                    &OwnerPin {
                        room: room.clone(),
                        owner: owner.clone(),
                        min_epoch: epoch.clone(),
                        digest: Some(digest.clone()),
                    },
                )
                .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
                let prior_epoch = prior
                    .epoch
                    .parse::<u64>()
                    .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
                let current_epoch = current
                    .epoch
                    .parse::<u64>()
                    .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
                if current.owner != prior.owner
                    || prior.digest != digest
                    || prior_epoch.checked_add(1) != Some(current_epoch)
                {
                    return store_fail(BrokerStoreCode::Corrupt);
                }
                Some(PreviousRoster {
                    roster: prior,
                    expires_at,
                })
            }
            (None, None, None, None) => None,
            _ => return store_fail(BrokerStoreCode::Corrupt),
        };
        rooms.insert(room, BrokerRoomState { current, previous });
    }

    let floors = {
        let mut statement = connection
            .prepare("SELECT room,sender,seq,digest FROM sender_floors")
            .map_err(store_sql_error)?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .map_err(store_sql_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(store_sql_error)?
    };
    if floors.len() as u64 > limits.rooms * MAX_MEMBERS as u64 {
        return store_fail(BrokerStoreCode::Corrupt);
    }
    let mut floor_by_sender = HashMap::new();
    for (room, sender, seq, digest) in floors {
        let state = rooms
            .get(&room)
            .ok_or(BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        if !state
            .current
            .members
            .iter()
            .any(|member| member.fingerprint == sender)
            || b64_decode(&digest, Some(32), 32).is_err()
            || !is_positive_decimal(&seq)
            || floor_by_sender
                .insert((room, sender), (seq, digest))
                .is_some()
        {
            return store_fail(BrokerStoreCode::Corrupt);
        }
    }

    let queued = {
        let mut statement = connection.prepare("SELECT room,sender,seq,digest,wire,recipients,created_at,expires_at,epoch FROM queued_frames").map_err(store_sql_error)?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, String>(8)?,
                ))
            })
            .map_err(store_sql_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(store_sql_error)?
    };
    for (room, sender, seq, digest, wire, recipients_json, created_at, expires_at, epoch) in queued
    {
        let state = rooms
            .get(&room)
            .ok_or(BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        if wire.is_empty()
            || created_at < 0
            || expires_at <= created_at
            || expires_at - created_at > BrokerLimits::MAX.queue_ttl_ms as i64
        {
            return store_fail(BrokerStoreCode::Corrupt);
        }
        let frame_header =
            decode_frame(&wire).map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        if frame_header.epoch != epoch {
            return store_fail(BrokerStoreCode::Corrupt);
        }
        let roster = if epoch == state.current.epoch {
            Some(&state.current)
        } else {
            state
                .previous
                .as_ref()
                .filter(|previous| previous.roster.epoch == epoch)
                .map(|previous| &previous.roster)
        };
        let roster = roster.ok_or(BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        let proof = verify_public_frame(&wire, roster)
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        let recipients = parse_recipients(&recipients_json)?;
        if proof.room != room
            || proof.epoch != epoch
            || proof.sender != sender
            || proof.seq != seq
            || proof.digest != digest
            || b64_decode(&digest, Some(32), 32).is_err()
            || recipients.is_empty()
            || recipients
                .iter()
                .any(|recipient| !proof.recipients.contains(recipient))
            || !is_positive_decimal(&seq)
        {
            return store_fail(BrokerStoreCode::Corrupt);
        }
        let floor = floor_by_sender
            .get(&(room.clone(), sender.clone()))
            .ok_or(BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        let floor_seq = floor
            .0
            .parse::<u64>()
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        let queued_seq = seq
            .parse::<u64>()
            .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        if floor_seq < queued_seq || floor_seq == queued_seq && floor.1 != digest {
            return store_fail(BrokerStoreCode::Corrupt);
        }
    }

    {
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(store_sql_error)?;
        remove_ephemeral(&tx, None, None, None, None)?;
        tx.execute("DELETE FROM queued_frames WHERE expires_at<=?1", [now])
            .map_err(store_sql_error)?;
        for (room, state) in &rooms {
            if let Some(previous) = &state.previous
                && previous.expires_at <= now
            {
                tx.execute(
                    "DELETE FROM queued_frames WHERE room=?1 AND epoch=?2",
                    params![room, previous.roster.epoch],
                )
                .map_err(store_sql_error)?;
                tx.execute("UPDATE rooms SET previous_epoch=NULL,previous_digest=NULL,previous_wire=NULL,previous_expires_at=NULL WHERE room=?1", [room]).map_err(store_sql_error)?;
            }
        }
        tx.commit().map_err(store_sql_error)?;
    }
    for state in rooms.values_mut() {
        if state
            .previous
            .as_ref()
            .is_some_and(|previous| previous.expires_at <= now)
        {
            state.previous = None;
        }
    }
    let stats = store_stats(connection)?;
    if stats.queued_frames > limits.queued_global || stats.queued_bytes > limits.packet_bytes {
        return store_fail(BrokerStoreCode::Corrupt);
    }
    for room in rooms.keys() {
        let count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM queued_frames WHERE room=?1",
                [room],
                |row| row.get(0),
            )
            .map_err(store_sql_error)?;
        if count as u64 > limits.queued_per_room {
            return store_fail(BrokerStoreCode::Corrupt);
        }
    }
    Ok(rooms)
}

fn store_stats(connection: &Connection) -> RoomsResult<BrokerStoreStats> {
    let (queued_frames, queued_bytes): (i64, i64) = connection
        .query_row(
            "SELECT COUNT(*),COALESCE(SUM(length(wire)),0) FROM queued_frames",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(store_sql_error)?;
    let rooms: i64 = connection
        .query_row("SELECT COUNT(*) FROM rooms", [], |row| row.get(0))
        .map_err(store_sql_error)?;
    Ok(BrokerStoreStats {
        rooms: rooms as u64,
        queued_frames: queued_frames as u64,
        queued_bytes: queued_bytes as u64,
    })
}

fn is_positive_decimal(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with('0')
        && value.len() <= 20
        && value.bytes().all(|byte| byte.is_ascii_digit())
        && value.parse::<u64>().is_ok_and(|number| number > 0)
}

fn member_key_map(members: &[PublicIdentity]) -> HashMap<String, (String, String)> {
    members
        .iter()
        .map(|member| {
            (
                member.fingerprint.clone(),
                (member.signing_key.clone(), member.agreement_key.clone()),
            )
        })
        .collect()
}

fn same_keys(a: &VerifiedPublicRoster, b: &VerifiedPublicRoster, fingerprints: &[String]) -> bool {
    let left = member_key_map(&a.members);
    let right = member_key_map(&b.members);
    fingerprints.iter().all(|fingerprint| {
        left.contains_key(fingerprint) && left.get(fingerprint) == right.get(fingerprint)
    })
}

fn parse_recipients(value: &str) -> RoomsResult<Vec<String>> {
    let parsed: Value =
        serde_json::from_str(value).map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
    let Some(values) = parsed.as_array() else {
        return store_fail(BrokerStoreCode::Corrupt);
    };
    let mut recipients = Vec::with_capacity(values.len());
    let mut seen = HashSet::new();
    for value in values {
        let Some(recipient) = value.as_str() else {
            return store_fail(BrokerStoreCode::Corrupt);
        };
        if !seen.insert(recipient.to_owned()) {
            return store_fail(BrokerStoreCode::Corrupt);
        }
        recipients.push(recipient.to_owned());
    }
    Ok(recipients)
}

fn roster_for_proof<'a>(
    state: Option<&'a BrokerRoomState>,
    proof: &VerifiedPublicFrame,
    now: i64,
) -> Option<&'a VerifiedPublicRoster> {
    let state = state?;
    if proof.epoch == state.current.epoch && proof.roster_digest == state.current.digest {
        return Some(&state.current);
    }
    let previous = state.previous.as_ref()?;
    if previous.expires_at > now
        && proof.epoch == previous.roster.epoch
        && proof.roster_digest == previous.roster.digest
        && state.current.owner == previous.roster.owner
        && same_keys(
            &previous.roster,
            &state.current,
            std::slice::from_ref(&proof.sender),
        )
    {
        Some(&previous.roster)
    } else {
        None
    }
}

fn purge_invalid_rows(
    tx: &Transaction<'_>,
    room: &str,
    state: &BrokerRoomState,
    now: i64,
) -> RoomsResult<()> {
    let rows = {
        let mut statement = tx
            .prepare(
                "SELECT rowid,sender,recipients,expires_at,epoch FROM queued_frames WHERE room=?1",
            )
            .map_err(store_sql_error)?;
        statement
            .query_map([room], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })
            .map_err(store_sql_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(store_sql_error)?
    };
    for (rowid, sender, recipients, expires_at, epoch) in rows {
        let recipients = parse_recipients(&recipients)?;
        let previous = state
            .previous
            .as_ref()
            .filter(|previous| previous.expires_at > now && previous.roster.epoch == epoch)
            .map(|previous| &previous.roster);
        let is_current = epoch == state.current.epoch;
        let sender_current = state
            .current
            .members
            .iter()
            .any(|member| member.fingerprint == sender);
        let sender_retained = sender_current
            && previous.is_none_or(|prior| {
                same_keys(prior, &state.current, std::slice::from_ref(&sender))
            });
        let keep = if expires_at > now && sender_retained {
            recipients
                .iter()
                .filter(|recipient| {
                    state
                        .current
                        .members
                        .iter()
                        .any(|member| member.fingerprint == **recipient)
                        && previous.is_none_or(|prior| {
                            same_keys(prior, &state.current, std::slice::from_ref(recipient))
                        })
                })
                .cloned()
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        if (!is_current && previous.is_none()) || keep.is_empty() {
            tx.execute("DELETE FROM queued_frames WHERE rowid=?1", [rowid])
                .map_err(store_sql_error)?;
        } else if keep.len() != recipients.len() {
            tx.execute(
                "UPDATE queued_frames SET recipients=?1 WHERE rowid=?2",
                params![
                    serde_json::to_string(&keep)
                        .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?,
                    rowid
                ],
            )
            .map_err(store_sql_error)?;
        }
    }
    Ok(())
}

fn remove_ephemeral(
    tx: &Transaction<'_>,
    room: Option<&str>,
    sender: Option<&str>,
    recipient: Option<&str>,
    codec_features: Option<bool>,
) -> RoomsResult<()> {
    let rows = {
        let mut statement = tx.prepare(
            "SELECT rowid,wire,recipients FROM queued_frames WHERE (?1 IS NULL OR room=?1) AND (?2 IS NULL OR sender=?2)",
        ).map_err(store_sql_error)?;
        statement
            .query_map(params![room, sender], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(store_sql_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(store_sql_error)?
    };
    for (rowid, wire, recipients_json) in rows {
        let frame =
            decode_frame(&wire).map_err(|_| BrokerStoreError::new(BrokerStoreCode::Corrupt))?;
        if !frame.ephemeral
            || codec_features.is_some_and(|features| frame.codec_features != features)
        {
            continue;
        }
        let remaining = if let Some(recipient) = recipient {
            parse_recipients(&recipients_json)?
                .into_iter()
                .filter(|member| member != recipient)
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        if remaining.is_empty() {
            tx.execute("DELETE FROM queued_frames WHERE rowid=?1", [rowid])
                .map_err(store_sql_error)?;
        } else {
            tx.execute(
                "UPDATE queued_frames SET recipients=?1 WHERE rowid=?2",
                params![
                    serde_json::to_string(&remaining)
                        .map_err(|_| BrokerStoreError::new(BrokerStoreCode::Invalid))?,
                    rowid
                ],
            )
            .map_err(store_sql_error)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering};
    use tempfile::tempdir;

    const FIXTURE: &str = include_str!("../../tests/fixtures/broker/store-vectors.json");
    const CIPHERTEXT_CANARY: &[u8] = b"ciphertext only canary";

    fn fixture() -> Value {
        let fixture: Value = serde_json::from_str(FIXTURE).expect("store fixture JSON");
        assert_eq!(fixture["tag"], "agent-hub/v0.55.0");
        assert_eq!(fixture["sourceFile"], "test/broker-store.test.ts");
        fixture
    }

    fn wire(fixture: &Value, name: &str) -> Vec<u8> {
        fixture["frames"][name]["wire"]
            .as_str()
            .expect("frame vector")
            .as_bytes()
            .to_vec()
    }

    fn roster(fixture: &Value, rotated: bool) -> VerifiedPublicRoster {
        let wire = fixture[if rotated {
            "rotatedRosterWire"
        } else {
            "rosterWire"
        }]
        .as_str()
        .expect("roster vector")
        .as_bytes();
        if rotated {
            let prior = roster(fixture, false);
            verify_public_roster(
                wire,
                &OwnerPin {
                    room: prior.room.clone(),
                    owner: prior.owner.clone(),
                    min_epoch: prior.epoch.clone(),
                    digest: Some(prior.digest.clone()),
                },
            )
            .expect("verify rotated roster vector")
        } else {
            verify_public_roster(
                wire,
                &OwnerPin {
                    room: fixture["room"].as_str().unwrap().to_owned(),
                    owner: fixture["owner"].as_str().unwrap().to_owned(),
                    min_epoch: "0".into(),
                    digest: None,
                },
            )
            .expect("verify initial roster vector")
        }
    }

    fn frame(fixture: &Value, roster: &VerifiedPublicRoster, name: &str) -> VerifiedPublicFrame {
        verify_public_frame(&wire(fixture, name), roster).expect("verify frame vector")
    }

    fn test_clock(now: Arc<AtomicI64>) -> Arc<dyn Fn() -> i64 + Send + Sync> {
        Arc::new(move || now.load(Ordering::SeqCst))
    }

    fn open_with_time(
        path: &Path,
        limits: BrokerLimits,
        now: Arc<AtomicI64>,
    ) -> RoomsResult<RoomsStore> {
        RoomsStore::open_with_clock(path, limits, test_clock(now))
    }

    fn expect_open_error(result: RoomsResult<RoomsStore>) -> BrokerStoreError {
        match result {
            Err(error) => error,
            Ok(store) => {
                store.close().unwrap();
                panic!("expected rooms store open to fail");
            }
        }
    }

    #[test]
    fn tagged_wire_proofs_round_trip_and_verify() {
        let fixture = fixture();
        let roster = roster(&fixture, false);
        let wire = wire(&fixture, "seq1");
        let decoded = decode_frame(&wire).expect("decode TypeScript frame vector");
        assert_eq!(encode_frame(&decoded).expect("encode frame"), wire);
        let proof = verify_public_frame(&wire, &roster).expect("verify TypeScript frame signature");
        assert_eq!(proof.digest, fixture["frames"]["seq1"]["digest"]);
        assert_eq!(proof.sender, fixture["owner"]);
        assert_eq!(proof.recipients, vec![fixture["guest"].as_str().unwrap()]);
        assert_eq!(
            verify_public_roster(
                &roster.wire,
                &OwnerPin {
                    room: roster.room.clone(),
                    owner: roster.owner.clone(),
                    min_epoch: "01".into(),
                    digest: None,
                },
            )
            .unwrap_err()
            .code,
            RoomWireCode::InvalidWire
        );
    }

    #[test]
    fn ciphertext_queue_dedupes_acknowledges_and_restores_without_plaintext() {
        let fixture = fixture();
        let dir = tempdir().unwrap();
        let now = Arc::new(AtomicI64::new(10_000));
        let current = roster(&fixture, false);
        let first = frame(&fixture, &current, "seq1");
        let second = frame(&fixture, &current, "seq2");
        let owner = fixture["owner"].as_str().unwrap();
        let guest = fixture["guest"].as_str().unwrap().to_owned();
        let mut store = open_with_time(dir.path(), BrokerLimits::default(), now.clone()).unwrap();
        assert_eq!(
            store.install(&current, owner).unwrap(),
            InstallResult {
                changed: true,
                revoked: vec![]
            }
        );
        assert_eq!(
            store.install(&current, owner).unwrap(),
            InstallResult {
                changed: false,
                revoked: vec![]
            }
        );
        assert!(
            !store
                .enqueue(&first, owner, std::slice::from_ref(&guest))
                .unwrap()
                .duplicate
        );
        assert!(
            store
                .enqueue(&first, owner, std::slice::from_ref(&guest))
                .unwrap()
                .duplicate
        );
        assert_eq!(
            store.next(current.room(), &guest).unwrap().unwrap().wire,
            first.wire
        );
        store.ack(current.room(), &guest, "unknown-digest").unwrap();
        store.ack(current.room(), &guest, first.digest()).unwrap();
        assert_eq!(store.stats().unwrap().queued_frames, 0);
        assert!(
            store
                .enqueue(&first, owner, std::slice::from_ref(&guest))
                .unwrap()
                .duplicate
        );
        assert!(
            !store
                .enqueue(&second, owner, std::slice::from_ref(&guest))
                .unwrap()
                .duplicate
        );
        let database = dir.path().join("rooms.db");
        store.close().unwrap();
        let persisted = fs::read(database).unwrap();
        assert!(
            !persisted
                .windows(CIPHERTEXT_CANARY.len())
                .any(|window| window == CIPHERTEXT_CANARY)
        );

        store = open_with_time(dir.path(), BrokerLimits::default(), now).unwrap();
        assert_eq!(
            store
                .current(current.room())
                .unwrap()
                .unwrap()
                .current
                .digest(),
            current.digest()
        );
        let queued = store.next(current.room(), &guest).unwrap().unwrap();
        assert_eq!(queued.wire, second.wire);
        assert_eq!(queued.expires_at, 86_410_000);
        store.ack(current.room(), &guest, second.digest()).unwrap();
        assert_eq!(store.stats().unwrap().queued_bytes, 0);
        store.close().unwrap();
    }

    #[test]
    fn fifo_queue_caps_ttl_and_previous_epoch_grace_match_the_reference_store() {
        let fixture = fixture();
        let dir = tempdir().unwrap();
        let now = Arc::new(AtomicI64::new(10_000));
        let current = roster(&fixture, false);
        let owner = fixture["owner"].as_str().unwrap();
        let guest = fixture["guest"].as_str().unwrap().to_owned();
        let store = open_with_time(
            dir.path(),
            BrokerLimits {
                queued_per_room: 3,
                queued_global: 3,
                ..BrokerLimits::default()
            },
            now.clone(),
        )
        .unwrap();
        store.install(&current, owner).unwrap();
        let seq2 = frame(&fixture, &current, "seq2");
        let seq10 = frame(&fixture, &current, "seq10");
        store
            .enqueue(&seq2, owner, std::slice::from_ref(&guest))
            .unwrap();
        store
            .enqueue(&seq10, owner, std::slice::from_ref(&guest))
            .unwrap();
        assert_eq!(
            store.next(current.room(), &guest).unwrap().unwrap().digest,
            seq2.digest
        );
        store.ack(current.room(), &guest, seq2.digest()).unwrap();
        assert_eq!(
            store.next(current.room(), &guest).unwrap().unwrap().digest,
            seq10.digest
        );
        store.close().unwrap();

        let dir = tempdir().unwrap();
        let limited = BrokerLimits {
            queued_per_room: 1,
            queued_global: 1,
            packet_bytes: seq2.wire.len() as u64,
            queued_bytes_per_room: seq2.wire.len() as u64,
            queue_ttl_ms: 500,
            ..BrokerLimits::default()
        };
        let store = open_with_time(dir.path(), limited, now.clone()).unwrap();
        store.install(&current, owner).unwrap();
        store
            .enqueue(&seq2, owner, std::slice::from_ref(&guest))
            .unwrap();
        assert_eq!(
            store
                .enqueue(&seq10, owner, std::slice::from_ref(&guest))
                .unwrap_err()
                .code,
            BrokerStoreCode::Full
        );
        now.fetch_add(500, Ordering::SeqCst);
        assert!(store.next(current.room(), &guest).unwrap().is_none());
        assert_eq!(store.stats().unwrap().queued_frames, 0);
        store.close().unwrap();

        let dir = tempdir().unwrap();
        now.store(20_000, Ordering::SeqCst);
        let store = open_with_time(dir.path(), BrokerLimits::default(), now.clone()).unwrap();
        store.install(&current, owner).unwrap();
        let rotated = roster(&fixture, true);
        store.install(&rotated, owner).unwrap();
        let previous = frame(&fixture, &current, "previousSeq3");
        store
            .enqueue(&previous, owner, std::slice::from_ref(&guest))
            .unwrap();
        assert_eq!(
            store
                .next(current.room(), &guest)
                .unwrap()
                .unwrap()
                .expires_at,
            80_000
        );
        now.fetch_add(60_000, Ordering::SeqCst);
        assert!(store.next(current.room(), &guest).unwrap().is_none());
        assert!(
            store
                .current(current.room())
                .unwrap()
                .unwrap()
                .previous
                .is_none()
        );
        assert_eq!(
            store
                .enqueue(&previous, owner, std::slice::from_ref(&guest))
                .unwrap_err()
                .code,
            BrokerStoreCode::Untrusted
        );
        store.close().unwrap();
    }

    #[test]
    fn durable_frame_with_only_revoked_recipients_is_refused_before_sender_floor() {
        let fixture = fixture();
        let dir = tempdir().unwrap();
        let now = Arc::new(AtomicI64::new(20_000));
        let current = roster(&fixture, false);
        let owner = fixture["owner"].as_str().unwrap();
        let guest = fixture["guest"].as_str().unwrap().to_owned();
        let store = open_with_time(dir.path(), BrokerLimits::default(), now).unwrap();
        store.install(&current, owner).unwrap();

        // Narrow this in-module proof to model the post-rotation member map after guest revocation.
        let mut rotated = roster(&fixture, true);
        rotated.members.retain(|member| member.fingerprint == owner);
        store.install(&rotated, owner).unwrap();
        let previous = frame(&fixture, &current, "previousSeq3");
        let online = std::slice::from_ref(&guest);

        for _ in 0..2 {
            assert_eq!(
                store.enqueue(&previous, owner, online).unwrap_err().code,
                BrokerStoreCode::Untrusted
            );
        }
        assert_eq!(store.stats().unwrap().queued_frames, 0);
        store.close().unwrap();
    }

    #[test]
    fn ephemeral_frame_may_filter_to_no_online_recipients() {
        let fixture = fixture();
        let dir = tempdir().unwrap();
        let now = Arc::new(AtomicI64::new(20_000));
        let current = roster(&fixture, false);
        let owner = fixture["owner"].as_str().unwrap();
        let store = open_with_time(dir.path(), BrokerLimits::default(), now).unwrap();
        store.install(&current, owner).unwrap();

        // This unit test toggles the private marker to exercise the online filter;
        // verify_public_frame derives the production proof bit from its signed wire.
        let mut ephemeral = frame(&fixture, &current, "seq1");
        ephemeral.ephemeral = true;
        let no_online_recipients = [];
        assert!(
            !store
                .enqueue(&ephemeral, owner, &no_online_recipients)
                .unwrap()
                .duplicate
        );
        assert_eq!(store.stats().unwrap().queued_frames, 0);
        assert!(
            store
                .enqueue(&ephemeral, owner, &no_online_recipients)
                .unwrap()
                .duplicate
        );
        store.close().unwrap();
    }

    #[test]
    fn corrupt_empty_unsupported_and_second_process_state_refuse_without_reset() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("rooms.db");
        fs::write(&file, b"").unwrap();
        let error = expect_open_error(RoomsStore::open(dir.path(), BrokerLimits::default()));
        assert_eq!(error.code, BrokerStoreCode::Corrupt);
        assert_eq!(fs::read(&file).unwrap(), Vec::<u8>::new());

        fs::remove_file(&file).unwrap();
        let now = Arc::new(AtomicI64::new(1_000));
        let first = open_with_time(dir.path(), BrokerLimits::default(), now.clone()).unwrap();
        let second = expect_open_error(open_with_time(dir.path(), BrokerLimits::default(), now));
        assert_eq!(second.code, BrokerStoreCode::Busy);
        first.close().unwrap();

        let connection = Connection::open(&file).unwrap();
        connection.pragma_update(None, "user_version", 99).unwrap();
        drop(connection);
        assert_eq!(
            expect_open_error(RoomsStore::open(dir.path(), BrokerLimits::default())).code,
            BrokerStoreCode::Unsupported
        );
        let connection = Connection::open(&file).unwrap();
        let version: u32 = connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 99);
    }

    #[test]
    fn schema_v1_migration_preserves_roster_floor_and_queued_ciphertext() {
        let fixture = fixture();
        let dir = tempdir().unwrap();
        let database = dir.path().join("rooms.db");
        let roster = roster(&fixture, false);
        let packet = frame(&fixture, &roster, "seq1");
        let recipients = serde_json::to_string(&packet.recipients).unwrap();
        let connection = Connection::open(&database).unwrap();
        connection.execute_batch(
            "CREATE TABLE rooms (
                room TEXT PRIMARY KEY, owner TEXT NOT NULL, current_epoch TEXT NOT NULL, current_digest TEXT NOT NULL,
                current_wire BLOB NOT NULL, previous_epoch TEXT, previous_digest TEXT, previous_wire BLOB,
                previous_expires_at INTEGER,
                CHECK ((previous_epoch IS NULL AND previous_digest IS NULL AND previous_wire IS NULL AND previous_expires_at IS NULL)
                  OR (previous_epoch IS NOT NULL AND previous_digest IS NOT NULL AND previous_wire IS NOT NULL AND previous_expires_at IS NOT NULL))
              ) WITHOUT ROWID;
              CREATE TABLE sender_floors (
                room TEXT NOT NULL, sender TEXT NOT NULL, seq TEXT NOT NULL, digest TEXT NOT NULL,
                PRIMARY KEY (room,sender), FOREIGN KEY (room) REFERENCES rooms(room) ON DELETE CASCADE
              ) WITHOUT ROWID;
              CREATE TABLE queued_frames (
                room TEXT NOT NULL, sender TEXT NOT NULL, seq TEXT NOT NULL, digest TEXT NOT NULL,
                wire BLOB NOT NULL, recipients TEXT NOT NULL, created_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
                PRIMARY KEY (room,sender,seq), FOREIGN KEY (room) REFERENCES rooms(room) ON DELETE CASCADE
              );
              CREATE INDEX queued_frames_room ON queued_frames(room);
              PRAGMA user_version=1;",
        )
        .unwrap();
        connection.execute(
            "INSERT INTO rooms(room,owner,current_epoch,current_digest,current_wire) VALUES(?1,?2,?3,?4,?5)",
            params![roster.room, roster.owner, roster.epoch, roster.digest, roster.wire],
        ).unwrap();
        connection
            .execute(
                "INSERT INTO sender_floors(room,sender,seq,digest) VALUES(?1,?2,?3,?4)",
                params![packet.room, packet.sender, packet.seq, packet.digest],
            )
            .unwrap();
        connection.execute(
            "INSERT INTO queued_frames(room,sender,seq,digest,wire,recipients,created_at,expires_at) VALUES(?1,?2,?3,?4,?5,?6,10000,86410000)",
            params![packet.room, packet.sender, packet.seq, packet.digest, packet.wire, recipients],
        ).unwrap();
        drop(connection);

        let now = Arc::new(AtomicI64::new(10_000));
        let store = open_with_time(dir.path(), BrokerLimits::default(), now).unwrap();
        let guest = fixture["guest"].as_str().unwrap();
        assert_eq!(
            store.next(roster.room(), guest).unwrap().unwrap().wire,
            packet.wire
        );
        store.close().unwrap();
        let connection = Connection::open(&database).unwrap();
        let version: u32 = connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 2);
    }
}
