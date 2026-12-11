//! Blind room relay at `/v1/rooms/<room>`: agent-hub v0.55.0 `src/broker/server.ts` parity.
//!
//! Only public roster proofs and sealed frame bytes cross this boundary. Room traffic lives in
//! the separate `rooms.db` store and never reaches ingest, search or job storage.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    future::Future,
    net::SocketAddr,
    path::Path,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use asrv_storage::sqlite::rooms::{
    BrokerLimits, BrokerStoreCode, BrokerStoreError, OwnerPin, RoomsStore, VerifiedPublicFrame,
    VerifiedPublicRoster,
};
use axum::{
    extract::ws::{CloseFrame, Message, WebSocket},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use url::{Host, Url};

use super::protocol::{
    BROKER_CONTROL_LIMIT, BrokerChallenge, BrokerControl, BrokerProtocolCode, BrokerProtocolError,
    BrokerResult, decode_broker_control, decode_frame, decode_roster, encode_broker_challenge,
    verify_broker_auth, verify_public_frame, verify_public_roster,
};

/// Socket limits copied from `BROKER_SOCKET_LIMITS` at agent-hub v0.55.0.
pub struct RoomSocketLimits {
    pub connections: usize,
    pub verifications: usize,
    pub auth_ms: u64,
    pub roster_ack_ms: u64,
    pub backpressure_bytes: usize,
    pub queued_messages: usize,
    pub queued_bytes: usize,
    pub global_queued_bytes: usize,
}

pub const ROOM_SOCKET_LIMITS: RoomSocketLimits = RoomSocketLimits {
    connections: 128,
    verifications: 16,
    auth_ms: 10_000,
    roster_ack_ms: 30_000,
    backpressure_bytes: 1_048_576,
    queued_messages: 8,
    queued_bytes: 2_097_152,
    global_queued_bytes: 33_554_432,
};

/// Close code for every relay-initiated close, as in the TypeScript broker.
pub const ROOM_CLOSE_CODE: u16 = 4403;
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const PING_INTERVAL: Duration = Duration::from_secs(30);
const SWEEP_INTERVAL: Duration = Duration::from_secs(1);
const MAX_OWNERS: usize = 64;

/// `rooms` in the data directory's `config.json`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RoomsConfig {
    #[serde(default)]
    pub enabled: bool,
    pub public_url: Option<String>,
    pub owners: Option<Vec<String>>,
    #[serde(default)]
    pub limits: RoomLimitsConfig,
    /// Allows creating an empty `rooms.db` once although server storage records an earlier one.
    #[serde(default)]
    pub initialize: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RoomLimitsConfig {
    pub rooms: Option<u64>,
    pub queued_per_room: Option<u64>,
    pub queued_global: Option<u64>,
    pub packet_bytes: Option<u64>,
    pub queued_bytes_per_room: Option<u64>,
    pub queue_ttl_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RoomsConfigError {
    #[error("rooms in config.json is not a valid object")]
    Invalid,
    #[error("rooms.publicUrl is required when asrv listens beyond loopback")]
    PublicUrlRequired,
    #[error("rooms.publicUrl must be a wss:// origin URL with path / (ws:// only on loopback)")]
    InvalidPublicUrl,
    #[error("rooms.owners must hold at most 64 lowercase hex SHA-256 signing fingerprints")]
    InvalidOwner,
    #[error("rooms.owners must name at least one owner fingerprint for a public audience")]
    OwnerAllowlistRequired,
    #[error("rooms.limits values must be positive and within the broker ceilings")]
    InvalidLimits,
}

/// A validated, enabled relay configuration. Validation precedes every state or listener effect.
#[derive(Clone, Debug)]
pub struct RoomsSettings {
    pub(crate) initialize: bool,
    public_url: Option<String>,
    owners: Option<HashSet<String>>,
    limits: BrokerLimits,
}

impl RoomsConfig {
    /// Reads `rooms` from `config.json`; a missing file or key leaves rooms disabled.
    pub fn load(config_file: &Path) -> Result<Self, RoomsConfigError> {
        let Ok(bytes) = std::fs::read(config_file) else {
            return Ok(Self::default());
        };
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| RoomsConfigError::Invalid)?;
        match value.get("rooms") {
            None | Some(Value::Null) => Ok(Self::default()),
            Some(rooms) => {
                serde_json::from_value(rooms.clone()).map_err(|_| RoomsConfigError::Invalid)
            }
        }
    }

    /// Returns `None` while rooms are disabled.
    pub fn validate(&self, listen: SocketAddr) -> Result<Option<RoomsSettings>, RoomsConfigError> {
        if !self.enabled {
            return Ok(None);
        }
        let loopback = listen.ip().is_loopback();
        if !loopback && self.public_url.is_none() {
            return Err(RoomsConfigError::PublicUrlRequired);
        }
        let public_url = self
            .public_url
            .as_deref()
            .map(|url| audience(url, loopback))
            .transpose()?;
        let owners = match &self.owners {
            None => None,
            Some(list) => {
                if list.len() > MAX_OWNERS || list.iter().any(|owner| !is_fingerprint(owner)) {
                    return Err(RoomsConfigError::InvalidOwner);
                }
                Some(list.iter().cloned().collect::<HashSet<_>>())
            }
        };
        let public = !loopback
            || public_url
                .as_deref()
                .is_some_and(|url| url.starts_with("wss:"));
        if public && owners.as_ref().is_none_or(HashSet::is_empty) {
            return Err(RoomsConfigError::OwnerAllowlistRequired);
        }
        let max = BrokerLimits::MAX;
        let pick = |value: Option<u64>, ceiling: u64| match value {
            None => Ok(ceiling),
            Some(value) if value > 0 && value <= ceiling => Ok(value),
            Some(_) => Err(RoomsConfigError::InvalidLimits),
        };
        let limits = BrokerLimits {
            rooms: pick(self.limits.rooms, max.rooms)?,
            queued_per_room: pick(self.limits.queued_per_room, max.queued_per_room)?,
            queued_global: pick(self.limits.queued_global, max.queued_global)?,
            packet_bytes: pick(self.limits.packet_bytes, max.packet_bytes)?,
            queued_bytes_per_room: pick(
                self.limits.queued_bytes_per_room,
                max.queued_bytes_per_room,
            )?,
            queue_ttl_ms: pick(self.limits.queue_ttl_ms, max.queue_ttl_ms)?,
        };
        Ok(Some(RoomsSettings {
            initialize: self.initialize,
            public_url,
            owners,
            limits,
        }))
    }
}

fn audience(input: &str, loopback_listener: bool) -> Result<String, RoomsConfigError> {
    let url = Url::parse(input).map_err(|_| RoomsConfigError::InvalidPublicUrl)?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.query().is_some()
        || url.path() != "/"
        || url.host().is_none()
    {
        return Err(RoomsConfigError::InvalidPublicUrl);
    }
    let loopback_host = match url.host() {
        Some(Host::Ipv4(ip)) => ip.octets() == [127, 0, 0, 1],
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    match url.scheme() {
        "wss" => Ok(url.as_str().to_owned()),
        // The broker audience grammar admits ws:// only for a loopback literal.
        "ws" if loopback_listener && loopback_host => Ok(url.as_str().to_owned()),
        _ => Err(RoomsConfigError::InvalidPublicUrl),
    }
}

fn is_fingerprint(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// A room ID: canonical unpadded base64url of 32 bytes.
pub fn valid_room_id(value: &str) -> bool {
    value.len() == 43
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        && URL_SAFE_NO_PAD
            .decode(value)
            .is_ok_and(|bytes| bytes.len() == 32 && URL_SAFE_NO_PAD.encode(&bytes) == value)
}

pub type FrameVerifyFuture =
    Pin<Box<dyn Future<Output = BrokerResult<VerifiedPublicFrame>> + Send>>;
pub type FrameVerifier =
    Arc<dyn Fn(Vec<u8>, VerifiedPublicRoster) -> FrameVerifyFuture + Send + Sync>;
pub type RoomClock = Arc<dyn Fn() -> u64 + Send + Sync>;
pub type RoomLog = Arc<dyn Fn(RoomEvent, &RoomLogIds) + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoomEvent {
    Started,
    Stopped,
    Connected,
    Buffered,
    Disconnected,
    Refused,
    RosterInstalled,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RoomLogIds {
    pub room: Option<String>,
    pub member: Option<String>,
    pub code: Option<String>,
}

/// Trusted host and test seams, never read from config. A frame verifier must return proofs
/// from the real [`verify_public_frame`]: `VerifiedPublicFrame` cannot be constructed otherwise.
#[derive(Clone, Default)]
pub struct RoomPorts {
    pub clock: Option<RoomClock>,
    pub log: Option<RoomLog>,
    pub verify_frame: Option<FrameVerifier>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RoomStats {
    pub rooms: u64,
    pub queued_frames: u64,
    pub queued_bytes: u64,
    pub connections: usize,
    pub authenticated: usize,
    pub verifications: usize,
}

type ClientId = u64;
type Code = String;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Challenge,
    Authenticating,
    Roster,
    Ready,
    Closed,
}

enum Outbound {
    Binary(Vec<u8>),
    Close(String),
}

struct Client {
    room: String,
    ephemeral: bool,
    codec_features: bool,
    codec_session: String,
    pending_codec_members: Vec<String>,
    codec_flush_queued: bool,
    challenge: BrokerChallenge,
    phase: Phase,
    busy: bool,
    inbox: VecDeque<Vec<u8>>,
    inbox_bytes: usize,
    member: Option<String>,
    key: Option<String>,
    roster_digest: Option<String>,
    roster_deadline: Option<u64>,
    in_flight: Option<String>,
    in_flight_ephemeral: bool,
    in_flight_expires_at: i64,
    in_flight_epoch: Option<String>,
    out: mpsc::UnboundedSender<Outbound>,
    out_bytes: Arc<AtomicUsize>,
}

struct State {
    store: Option<RoomsStore>,
    clients: BTreeMap<ClientId, Client>,
    members: HashMap<String, ClientId>,
    next_id: ClientId,
    stopping: bool,
    verifications: usize,
    queued_bytes: usize,
    flush_queue: VecDeque<ClientId>,
    cached: asrv_storage::sqlite::rooms::BrokerStoreStats,
}

/// The relay shared by the HTTP route, the sweep timer and every room socket.
pub struct RoomRelay {
    state: Mutex<State>,
    public_url: String,
    owners: Option<HashSet<String>>,
    ports: RoomPorts,
}

fn system_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

fn random_b64(len: usize) -> Result<String, Code> {
    let mut bytes = vec![0; len];
    getrandom::fill(&mut bytes).map_err(|_| "random_unavailable".to_owned())?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn member_key(room: &str, member: &str) -> String {
    format!("{room}|{member}")
}

fn identity_key(signing: &str, agreement: &str) -> String {
    format!("{signing}:{agreement}")
}

fn protocol_code(error: BrokerProtocolError) -> Code {
    match error.code {
        BrokerProtocolCode::InvalidWire => "invalid_wire",
        BrokerProtocolCode::Limit => "limit",
        BrokerProtocolCode::Untrusted => "untrusted",
        BrokerProtocolCode::WrongEpoch => "wrong_epoch",
        BrokerProtocolCode::Expired => "expired",
        BrokerProtocolCode::AuthenticationFailed => "authentication_failed",
    }
    .to_owned()
}

fn store_code(error: BrokerStoreError) -> Code {
    match error.code {
        BrokerStoreCode::Full | BrokerStoreCode::Limit => "queue_full",
        BrokerStoreCode::Conflict => "replay_refused",
        BrokerStoreCode::Untrusted => "untrusted",
        BrokerStoreCode::Expired => "expired",
        _ => "storage_error",
    }
    .to_owned()
}

fn code(value: &str) -> Code {
    value.to_owned()
}

fn canonical(value: &Value) -> Vec<u8> {
    // serde_json maps are sorted, matching the TypeScript canonical encoding.
    serde_json::to_vec(value).unwrap_or_default()
}

enum Step {
    Done,
    VerifyFrame(Vec<u8>, VerifiedPublicRoster),
}

impl RoomRelay {
    /// Opens `rooms.db` in `data_dir`. Call only after [`RoomsConfig::validate`] succeeded.
    pub fn open(
        data_dir: &Path,
        settings: RoomsSettings,
        bound: SocketAddr,
        ports: RoomPorts,
    ) -> Result<Arc<Self>, BrokerStoreError> {
        let clock = ports.clock.clone();
        let store_clock: Arc<dyn Fn() -> i64 + Send + Sync> = match clock {
            Some(clock) => Arc::new(move || i64::try_from(clock()).unwrap_or(-1)),
            None => Arc::new(|| i64::try_from(system_now()).unwrap_or(-1)),
        };
        let store = RoomsStore::open_with_clock(data_dir, settings.limits, store_clock)?;
        let cached = store.stats()?;
        let public_url = settings.public_url.unwrap_or_else(|| match bound {
            SocketAddr::V4(address) => format!("ws://{}:{}/", address.ip(), address.port()),
            SocketAddr::V6(address) => format!("ws://[{}]:{}/", address.ip(), address.port()),
        });
        let relay = Arc::new(Self {
            state: Mutex::new(State {
                store: Some(store),
                clients: BTreeMap::new(),
                members: HashMap::new(),
                next_id: 1,
                stopping: false,
                verifications: 0,
                queued_bytes: 0,
                flush_queue: VecDeque::new(),
                cached,
            }),
            public_url,
            owners: settings.owners,
            ports,
        });
        relay.emit(RoomEvent::Started, RoomLogIds::default());
        Ok(relay)
    }

    pub fn public_url(&self) -> &str {
        &self.public_url
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn now(&self) -> u64 {
        self.ports
            .clock
            .as_ref()
            .map_or_else(system_now, |clock| clock())
    }

    fn emit(&self, event: RoomEvent, ids: RoomLogIds) {
        if let Some(log) = &self.ports.log {
            // Diagnostics never change admission or delivery.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| log(event, &ids)));
        }
    }

    fn ids(state: &State, id: ClientId, code: Option<&str>) -> RoomLogIds {
        let client = state.clients.get(&id);
        RoomLogIds {
            room: client.map(|client| client.room.clone()),
            member: client.and_then(|client| client.member.clone()),
            code: code.map(str::to_owned),
        }
    }

    pub fn stats(&self) -> RoomStats {
        let mut state = self.lock();
        if !state.stopping
            && let Some(stats) = state.store.as_ref().and_then(|store| store.stats().ok())
        {
            state.cached = stats;
        }
        RoomStats {
            rooms: state.cached.rooms,
            queued_frames: state.cached.queued_frames,
            queued_bytes: state.cached.queued_bytes,
            connections: state.clients.len(),
            authenticated: state.members.len(),
            verifications: state.verifications,
        }
    }

    pub fn is_stopping(&self) -> bool {
        self.lock().stopping
    }

    /// Admission checks that precede the WebSocket upgrade.
    pub(crate) fn admit(&self) -> Option<Response> {
        let state = self.lock();
        if state.stopping {
            return Some((StatusCode::NOT_FOUND, "not found").into_response());
        }
        if state.clients.len() >= ROOM_SOCKET_LIMITS.connections {
            return Some((StatusCode::SERVICE_UNAVAILABLE, "busy").into_response());
        }
        None
    }

    /// Drives one upgraded room socket until it closes.
    pub(crate) async fn run_socket(
        self: Arc<Self>,
        socket: WebSocket,
        room: String,
        ephemeral: bool,
        codec_features: bool,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        let out_bytes = Arc::new(AtomicUsize::new(0));
        let Some(id) = self.register(room, ephemeral, codec_features, tx, Arc::clone(&out_bytes))
        else {
            let mut socket = socket;
            let _ = socket
                .send(Message::Close(Some(CloseFrame {
                    code: ROOM_CLOSE_CODE,
                    reason: "busy".into(),
                })))
                .await;
            return;
        };
        let (sink, stream) = futures_util::StreamExt::split(socket);
        let writer = tokio::spawn(write_loop(sink, rx, out_bytes));
        read_loop(Arc::clone(&self), id, stream).await;
        {
            let mut state = self.lock();
            let ids = Self::ids(&state, id, None);
            self.close(&mut state, id, "disconnected");
            state.clients.remove(&id);
            self.run_flushes(&mut state);
            drop(state);
            self.emit(RoomEvent::Disconnected, ids);
        }
        let _ = writer.await;
    }

    fn register(
        self: &Arc<Self>,
        room: String,
        ephemeral: bool,
        codec_features: bool,
        out: mpsc::UnboundedSender<Outbound>,
        out_bytes: Arc<AtomicUsize>,
    ) -> Option<ClientId> {
        let now = self.now();
        let mut state = self.lock();
        if state.stopping || state.clients.len() >= ROOM_SOCKET_LIMITS.connections {
            return None;
        }
        let current = state
            .store
            .as_ref()?
            .current(&room)
            .ok()?
            .map(|state| state.current.digest().to_owned());
        let challenge = BrokerChallenge {
            room: room.clone(),
            broker: self.public_url.clone(),
            nonce: random_b64(32).ok()?,
            expires_at: now.checked_add(ROOM_SOCKET_LIMITS.auth_ms)?,
            roster_digest: current,
        };
        let wire = encode_broker_challenge(&challenge).ok()?;
        let id = state.next_id;
        state.next_id += 1;
        state.clients.insert(
            id,
            Client {
                room,
                ephemeral,
                codec_features: ephemeral && codec_features,
                codec_session: random_b64(32).ok()?,
                pending_codec_members: Vec::new(),
                codec_flush_queued: false,
                challenge,
                phase: Phase::Challenge,
                busy: false,
                inbox: VecDeque::new(),
                inbox_bytes: 0,
                member: None,
                key: None,
                roster_digest: None,
                roster_deadline: None,
                in_flight: None,
                in_flight_ephemeral: false,
                in_flight_expires_at: 0,
                in_flight_epoch: None,
                out,
                out_bytes,
            },
        );
        self.send(&mut state, id, wire);
        Some(id)
    }

    fn close(&self, state: &mut State, id: ClientId, reason: &str) {
        let Some(client) = state.clients.get_mut(&id) else {
            return;
        };
        if client.phase == Phase::Closed {
            return;
        }
        client.phase = Phase::Closed;
        client.pending_codec_members.clear();
        client.codec_flush_queued = false;
        client.in_flight = None;
        client.in_flight_ephemeral = false;
        client.in_flight_expires_at = 0;
        client.in_flight_epoch = None;
        let inbox_bytes = std::mem::take(&mut client.inbox_bytes);
        client.inbox.clear();
        let _ = client.out.send(Outbound::Close(reason.to_owned()));
        let room = client.room.clone();
        let member = client.member.clone();
        state.queued_bytes -= inbox_bytes;
        if let Some(member) = member {
            let key = member_key(&room, &member);
            if state.members.get(&key) == Some(&id) {
                state.members.remove(&key);
                let disconnected = state
                    .store
                    .as_ref()
                    .map(|store| store.disconnect(&room, &member));
                if !matches!(disconnected, Some(Ok(()))) {
                    let ids = Self::ids(state, id, Some("state_unavailable"));
                    self.emit(RoomEvent::Refused, ids);
                }
                self.notify_codec_peers(state, &room, &member);
            }
        }
    }

    fn send(&self, state: &mut State, id: ClientId, wire: Vec<u8>) -> bool {
        let stopping = state.stopping;
        let Some(client) = state.clients.get(&id) else {
            return false;
        };
        if stopping || client.phase == Phase::Closed {
            return false;
        }
        let queued = client.out_bytes.load(Ordering::Acquire);
        // Queued output is never resent; past the backpressure ceiling the socket closes.
        if queued + wire.len() <= ROOM_SOCKET_LIMITS.backpressure_bytes {
            client.out_bytes.fetch_add(wire.len(), Ordering::AcqRel);
            if client.out.send(Outbound::Binary(wire)).is_ok() {
                return true;
            }
        }
        self.close(state, id, "backpressure");
        false
    }

    fn control(&self, state: &mut State, id: ClientId, value: Value) -> bool {
        self.send(state, id, canonical(&value))
    }

    fn refused(
        &self,
        state: &mut State,
        id: ClientId,
        code: &str,
        terminal: bool,
        digest: Option<String>,
    ) {
        self.emit(RoomEvent::Refused, Self::ids(state, id, Some(code)));
        let mut packet = json!({"v": 1, "type": "error", "code": code});
        if code == "queue_full"
            && let Some(digest) = digest
        {
            packet["digest"] = Value::String(digest);
        }
        self.control(state, id, packet);
        if terminal {
            self.close(state, id, code);
        }
    }

    fn store(state: &State) -> Result<&RoomsStore, Code> {
        state.store.as_ref().ok_or_else(|| code("state_changed"))
    }

    fn active(&self, state: &State, id: ClientId) -> Result<VerifiedPublicRoster, Code> {
        let client = state
            .clients
            .get(&id)
            .ok_or_else(|| code("state_changed"))?;
        let member = client
            .member
            .as_deref()
            .ok_or_else(|| code("state_changed"))?;
        if state.stopping
            || client.phase == Phase::Closed
            || state.members.get(&member_key(&client.room, member)) != Some(&id)
        {
            return Err(code("state_changed"));
        }
        let roster = Self::store(state)?
            .current(&client.room)
            .map_err(store_code)?
            .map(|room| room.current)
            .ok_or_else(|| code("untrusted"))?;
        let row = roster
            .members()
            .iter()
            .find(|row| row.fingerprint == member)
            .ok_or_else(|| code("untrusted"))?;
        if Some(identity_key(&row.signing_key, &row.agreement_key)) != client.key {
            return Err(code("untrusted"));
        }
        Ok(roster)
    }

    /// Connection evidence only: the sender must still echo its session in signed presence.
    fn send_codec_peers(&self, state: &mut State, recipient: ClientId, members: &[String]) {
        let Some(client) = state.clients.get(&recipient) else {
            return;
        };
        if !client.codec_features || client.phase != Phase::Ready {
            return;
        }
        let room = client.room.clone();
        let own = client.member.clone();
        let result = (|| -> Result<Option<Value>, Code> {
            let roster = self.active(state, recipient)?;
            let mut peers = Vec::new();
            for member in members {
                if Some(member) == own.as_ref()
                    || !roster
                        .members()
                        .iter()
                        .any(|row| &row.fingerprint == member)
                {
                    continue;
                }
                let source = state
                    .members
                    .get(&member_key(&room, member))
                    .copied()
                    .and_then(|source| state.clients.get(&source).map(|client| (source, client)));
                let current = match source {
                    Some((source_id, source)) if source.phase == Phase::Ready => {
                        (self.active(state, source_id)?.digest() == roster.digest())
                            .then_some(source)
                    }
                    _ => None,
                };
                peers.push(json!({
                    "member": member,
                    "session": current.map(|client| Value::String(client.codec_session.clone())).unwrap_or(Value::Null),
                    "supported": current.is_some_and(|client| client.codec_features),
                }));
            }
            Ok((!peers.is_empty()).then(|| {
                json!({"v": 1, "type": "codec_peers", "digest": roster.digest(), "peers": peers})
            }))
        })();
        match result {
            Ok(Some(packet)) => {
                self.control(state, recipient, packet);
            }
            Ok(None) => {}
            Err(_) => self.close(state, recipient, "state_changed"),
        }
    }

    fn flush_codec_peers(&self, state: &mut State, id: ClientId) {
        let Some(client) = state.clients.get_mut(&id) else {
            return;
        };
        let pending = std::mem::take(&mut client.pending_codec_members);
        if !pending.is_empty() {
            self.send_codec_peers(state, id, &pending);
        }
    }

    fn notify_codec_peers(&self, state: &mut State, room: &str, member: &str) {
        let recipients: Vec<ClientId> = state
            .clients
            .iter()
            .filter(|(_, client)| {
                client.room == room && client.codec_features && client.phase == Phase::Ready
            })
            .map(|(id, _)| *id)
            .collect();
        for recipient in recipients {
            match self.active(state, recipient) {
                Ok(roster) => {
                    let current: HashSet<&str> = roster
                        .members()
                        .iter()
                        .map(|row| row.fingerprint.as_str())
                        .collect();
                    let Some(client) = state.clients.get_mut(&recipient) else {
                        continue;
                    };
                    // At most the signed roster's members can wait; churn replaces evidence.
                    client
                        .pending_codec_members
                        .retain(|pending| current.contains(pending.as_str()));
                    if client.member.as_deref() == Some(member) || !current.contains(member) {
                        continue;
                    }
                    if !client.pending_codec_members.iter().any(|row| row == member) {
                        client.pending_codec_members.push(member.to_owned());
                    }
                    if !client.codec_flush_queued {
                        client.codec_flush_queued = true;
                        state.flush_queue.push_back(recipient);
                    }
                }
                Err(_) => self.close(state, recipient, "state_changed"),
            }
        }
    }

    /// The TypeScript broker flushes codec evidence in a microtask; this runs at the end of
    /// every locked step, before another socket event can interleave.
    fn run_flushes(&self, state: &mut State) {
        while let Some(id) = state.flush_queue.pop_front() {
            let Some(client) = state.clients.get_mut(&id) else {
                continue;
            };
            if !client.codec_flush_queued {
                continue;
            }
            client.codec_flush_queued = false;
            self.flush_codec_peers(state, id);
        }
    }

    fn codec_inventory(&self, state: &mut State, id: ClientId) -> Result<(), Code> {
        let Some(client) = state.clients.get_mut(&id) else {
            return Ok(());
        };
        if !client.codec_features || client.phase != Phase::Ready {
            return Ok(());
        }
        client.pending_codec_members.clear();
        let members: Vec<String> = self
            .active(state, id)?
            .members()
            .iter()
            .map(|row| row.fingerprint.clone())
            .collect();
        self.send_codec_peers(state, id, &members);
        Ok(())
    }

    fn send_roster(&self, state: &mut State, id: ClientId) -> Result<(), Code> {
        let roster = self.active(state, id)?;
        let deadline = self.now().saturating_add(ROOM_SOCKET_LIMITS.roster_ack_ms);
        let client = state
            .clients
            .get_mut(&id)
            .ok_or_else(|| code("state_changed"))?;
        client.phase = Phase::Roster;
        client.roster_digest = Some(roster.digest().to_owned());
        client.roster_deadline = Some(deadline);
        // Legacy hubs have a closed ready grammar; advertise only after HTTP opt-in.
        let mut ready = json!({
            "v": 1, "type": "ready", "room": client.room, "member": client.member,
            "epoch": roster.epoch(), "digest": roster.digest(),
        });
        if client.ephemeral {
            ready["ephemeral"] = Value::Bool(true);
        }
        if client.codec_features {
            ready["codecFeatures"] = Value::Bool(true);
            ready["codecSession"] = Value::String(client.codec_session.clone());
        }
        if self.send(state, id, roster.wire()) {
            self.control(state, id, ready);
        }
        Ok(())
    }

    fn clear_in_flight(client: &mut Client) {
        client.in_flight = None;
        client.in_flight_ephemeral = false;
        client.in_flight_expires_at = 0;
        client.in_flight_epoch = None;
    }

    fn pump(&self, state: &mut State, id: ClientId) -> Result<(), Code> {
        let stopping = state.stopping;
        let Some(client) = state.clients.get(&id) else {
            return Ok(());
        };
        if stopping || client.phase == Phase::Closed || client.member.is_none() {
            return Ok(());
        }
        // Source-session invalidation always precedes ciphertext handoff.
        self.flush_codec_peers(state, id);
        let Some(client) = state.clients.get(&id) else {
            return Ok(());
        };
        let room = client.room.clone();
        let member = client.member.clone().unwrap_or_default();
        if state.members.get(&member_key(&room, &member)) != Some(&id) {
            return Ok(());
        }
        let roster = self.active(state, id)?;
        let store = Self::store(state)?;
        let next = store.next(&room, &member).map_err(store_code)?;
        let previous = store
            .current(&room)
            .map_err(store_code)?
            .and_then(|s| s.previous);
        let now = i64::try_from(self.now()).unwrap_or(i64::MAX);
        let Some(client) = state.clients.get_mut(&id) else {
            return Ok(());
        };
        if client.in_flight_ephemeral && client.in_flight_epoch.as_deref() != Some(roster.epoch()) {
            client.in_flight_expires_at = match previous {
                Some(previous)
                    if Some(previous.roster.epoch()) == client.in_flight_epoch.as_deref() =>
                {
                    client.in_flight_expires_at.min(previous.expires_at)
                }
                _ => 0,
            };
        }
        // Replacement retires an ephemeral queue row, not the packet already handed to this
        // socket: keep its slot until ACK or its original TTL or grace deadline.
        if client.in_flight.is_some()
            && (client.in_flight_ephemeral && now < client.in_flight_expires_at
                || next.as_ref().map(|next| &next.digest) == client.in_flight.as_ref())
        {
            return Ok(());
        }
        Self::clear_in_flight(client);
        let Some(next) = next else {
            return Ok(());
        };
        if client.phase != Phase::Ready {
            return Ok(());
        }
        if self.send(state, id, next.wire.clone()) {
            let frame = decode_frame(&next.wire).map_err(protocol_code)?;
            if let Some(client) = state.clients.get_mut(&id) {
                client.in_flight = Some(next.digest);
                client.in_flight_ephemeral = frame.ephemeral;
                client.in_flight_expires_at = next.expires_at;
                client.in_flight_epoch = Some(frame.epoch);
            }
        }
        Ok(())
    }

    fn safe_pump(&self, state: &mut State, id: ClientId) {
        if let Err(code) = self.pump(state, id) {
            self.refused(state, id, &code, true, None);
        }
    }

    fn announce(&self, state: &mut State, room: &str) {
        let ids: Vec<ClientId> = state
            .clients
            .iter()
            .filter(|(_, client)| {
                client.room == room && client.member.is_some() && client.phase != Phase::Closed
            })
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            if let Err(code) = self.send_roster(state, id) {
                self.refused(state, id, &code, true, None);
            }
        }
    }

    fn authenticate(&self, state: &mut State, id: ClientId, bytes: &[u8]) -> Result<(), Code> {
        let now = self.now();
        let client = state
            .clients
            .get_mut(&id)
            .ok_or_else(|| code("state_changed"))?;
        if client.phase != Phase::Challenge || now >= client.challenge.expires_at {
            return Err(code("expired"));
        }
        // Consume this socket's one-use challenge before verification.
        client.phase = Phase::Authenticating;
        let challenge = client.challenge.clone();
        let room = client.room.clone();
        let store = Self::store(state)?;
        let before = store
            .current(&room)
            .map_err(store_code)?
            .map(|room| room.current);
        let auth = verify_broker_auth(bytes, &challenge, before.as_ref()).map_err(protocol_code)?;
        if state.stopping {
            return Err(code("expired"));
        }
        if auth.initial {
            if self
                .owners
                .as_ref()
                .is_some_and(|owners| !owners.contains(&auth.member))
            {
                return Err(code("owner_not_allowed"));
            }
            store
                .install(&auth.roster, &auth.member)
                .map_err(store_code)?;
        } else if store
            .current(&room)
            .map_err(store_code)?
            .map(|room| room.current.digest().to_owned())
            .as_deref()
            != Some(auth.roster.digest())
        {
            return Err(code("state_changed"));
        }
        let current = store
            .current(&room)
            .map_err(store_code)?
            .map(|room| room.current)
            .ok_or_else(|| code("untrusted"))?;
        let row = current
            .members()
            .iter()
            .find(|row| row.fingerprint == auth.member)
            .ok_or_else(|| code("untrusted"))?;
        if current.digest() != auth.roster.digest() {
            return Err(code("untrusted"));
        }
        let key = identity_key(&row.signing_key, &row.agreement_key);
        let client = state
            .clients
            .get_mut(&id)
            .ok_or_else(|| code("state_changed"))?;
        client.member = Some(auth.member.clone());
        client.key = Some(key);
        let slot = member_key(&room, &auth.member);
        if let Some(previous) = state.members.get(&slot).copied()
            && previous != id
        {
            self.close(state, previous, "replaced");
        }
        state.members.insert(slot, id);
        if let Some(client) = state.clients.get_mut(&id) {
            client.phase = Phase::Roster;
        }
        self.notify_codec_peers(state, &room, &auth.member);
        self.send_roster(state, id)?;
        self.emit(RoomEvent::Connected, Self::ids(state, id, None));
        Ok(())
    }

    fn message(&self, state: &mut State, id: ClientId, bytes: Vec<u8>) -> Result<Step, Code> {
        let phase = state.clients.get(&id).map(|client| client.phase);
        if phase == Some(Phase::Challenge) {
            self.authenticate(state, id, &bytes)?;
            return Ok(Step::Done);
        }
        let current = self.active(state, id)?;
        let kind = std::str::from_utf8(&bytes)
            .ok()
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
            .ok_or_else(|| code("invalid_wire"))?
            .get("type")
            .cloned();
        let client = state
            .clients
            .get(&id)
            .ok_or_else(|| code("state_changed"))?;
        let room = client.room.clone();
        let member = client.member.clone().unwrap_or_default();
        match kind.as_ref().and_then(Value::as_str) {
            Some("roster") => {
                if member != current.owner() {
                    return Err(code("not_owner"));
                }
                let decoded = decode_roster(&bytes).map_err(protocol_code)?;
                let proof = verify_public_roster(
                    &bytes,
                    &OwnerPin {
                        room: current.room().to_owned(),
                        owner: current.owner().to_owned(),
                        min_epoch: current.epoch().to_owned(),
                        digest: Some(current.digest().to_owned()),
                    },
                )
                .map_err(protocol_code)?;
                self.active(state, id)?;
                if decoded.room != room {
                    return Err(code("untrusted"));
                }
                let installed = Self::store(state)?
                    .install(&proof, &member)
                    .map_err(store_code)?;
                if installed.changed {
                    self.announce(state, &room);
                    self.emit(RoomEvent::RosterInstalled, Self::ids(state, id, None));
                }
                self.control(
                    state,
                    id,
                    json!({"v": 1, "type": "roster_installed", "epoch": proof.epoch(), "digest": proof.digest(), "changed": installed.changed}),
                );
                Ok(Step::Done)
            }
            Some("frame") => {
                let header = decode_frame(&bytes).map_err(protocol_code)?;
                let room_state = Self::store(state)?
                    .current(&room)
                    .map_err(store_code)?
                    .ok_or_else(|| code("wrong_epoch"))?;
                let selected = if header.epoch == room_state.current.epoch() {
                    room_state.current
                } else {
                    room_state
                        .previous
                        .map(|previous| previous.roster)
                        .ok_or_else(|| code("wrong_epoch"))?
                };
                Ok(Step::VerifyFrame(bytes, selected))
            }
            _ => match decode_broker_control(&bytes).map_err(protocol_code)? {
                BrokerControl::Auth(_) => Err(code("challenge_used")),
                BrokerControl::RosterReady { digest } => {
                    let latest = self.active(state, id)?;
                    let expected = state
                        .clients
                        .get(&id)
                        .and_then(|client| client.roster_digest.clone());
                    if Some(&digest) != expected.as_ref() || digest != latest.digest() {
                        self.send_roster(state, id)?;
                        return Ok(Step::Done);
                    }
                    if let Some(client) = state.clients.get_mut(&id) {
                        client.phase = Phase::Ready;
                        client.roster_deadline = None;
                    }
                    self.codec_inventory(state, id)?;
                    self.notify_codec_peers(state, &room, &member);
                    self.safe_pump(state, id);
                    Ok(Step::Done)
                }
                BrokerControl::Received { digest } => {
                    let in_flight = state
                        .clients
                        .get(&id)
                        .and_then(|client| client.in_flight.clone());
                    if Some(&digest) != in_flight.as_ref() {
                        self.refused(state, id, "unexpected_ack", false, None);
                        return Ok(Step::Done);
                    }
                    self.active(state, id)?;
                    Self::store(state)?
                        .ack(&room, &member, &digest)
                        .map_err(store_code)?;
                    if let Some(client) = state.clients.get_mut(&id) {
                        Self::clear_in_flight(client);
                    }
                    self.control(
                        state,
                        id,
                        json!({"v": 1, "type": "queue_ack", "digest": digest}),
                    );
                    self.safe_pump(state, id);
                    Ok(Step::Done)
                }
            },
        }
    }

    fn after_frame(
        &self,
        state: &mut State,
        id: ClientId,
        proof: VerifiedPublicFrame,
    ) -> Result<(), Code> {
        let client = state
            .clients
            .get(&id)
            .ok_or_else(|| code("state_changed"))?;
        let room = client.room.clone();
        let member = client.member.clone().unwrap_or_default();
        let sender_ephemeral = client.ephemeral;
        let online: Vec<String> = proof
            .recipients()
            .iter()
            .filter(|recipient| {
                state
                    .members
                    .get(&member_key(&room, recipient))
                    .and_then(|target| state.clients.get(target))
                    .is_some_and(|target| {
                        target.phase == Phase::Ready
                            && (!proof.is_ephemeral() || target.ephemeral)
                            && (!proof.has_codec_features() || target.codec_features)
                    })
            })
            .cloned()
            .collect();
        // Revocation, replacement or shutdown may have happened during verification.
        self.active(state, id)?;
        match Self::store(state)?.enqueue(&proof, &member, &online) {
            Ok(result) => {
                self.control(
                    state,
                    id,
                    json!({"v": 1, "type": "stored", "digest": result.digest, "seq": proof.seq(), "duplicate": result.duplicate}),
                );
            }
            Err(error) => {
                let code = store_code(error);
                if code != "queue_full" {
                    return Err(code);
                }
                let digest = sender_ephemeral.then(|| proof.digest().to_owned());
                self.refused(state, id, "queue_full", false, digest);
                return Ok(());
            }
        }
        for recipient in proof.recipients() {
            if let Some(target) = state.members.get(&member_key(&room, recipient)).copied() {
                self.safe_pump(state, target);
            }
        }
        Ok(())
    }

    async fn process(self: Arc<Self>, id: ClientId, bytes: Vec<u8>) {
        let step = {
            let mut state = self.lock();
            let step = self.message(&mut state, id, bytes);
            self.run_flushes(&mut state);
            step
        };
        let outcome = match step {
            Ok(Step::Done) => Ok(()),
            Err(code) => Err(code),
            Ok(Step::VerifyFrame(wire, roster)) => {
                let verified = match &self.ports.verify_frame {
                    Some(verify) => verify(wire, roster).await,
                    None => verify_public_frame(&wire, &roster),
                };
                let mut state = self.lock();
                let outcome = verified
                    .map_err(protocol_code)
                    .and_then(|proof| self.after_frame(&mut state, id, proof));
                self.run_flushes(&mut state);
                outcome
            }
        };
        let mut state = self.lock();
        if let Err(code) = outcome
            && !state.stopping
            && state
                .clients
                .get(&id)
                .is_some_and(|client| client.phase != Phase::Closed)
        {
            let terminal = !matches!(code.as_str(), "queue_full" | "replay_refused");
            self.refused(&mut state, id, &code, terminal, None);
        }
        if let Some(client) = state.clients.get_mut(&id) {
            client.busy = false;
        }
        state.verifications -= 1;
        // A bounded per-socket FIFO admits transport ACKs during an awaited outgoing
        // verification without concurrent mutation of one socket's state.
        let ids: Vec<ClientId> = state.clients.keys().copied().collect();
        for waiting in ids {
            self.schedule(&mut state, waiting);
        }
        self.run_flushes(&mut state);
    }

    fn schedule(self: &Arc<Self>, state: &mut State, id: ClientId) {
        if state.stopping || state.verifications >= ROOM_SOCKET_LIMITS.verifications {
            return;
        }
        let Some(client) = state.clients.get_mut(&id) else {
            return;
        };
        if client.phase == Phase::Closed || client.busy {
            return;
        }
        let Some(bytes) = client.inbox.pop_front() else {
            return;
        };
        client.inbox_bytes -= bytes.len();
        client.busy = true;
        state.queued_bytes -= bytes.len();
        state.verifications += 1;
        tokio::spawn(Arc::clone(self).process(id, bytes));
    }

    fn receive(self: &Arc<Self>, id: ClientId, message: Message) {
        let mut state = self.lock();
        let stopping = state.stopping;
        let Some(client) = state.clients.get(&id) else {
            return;
        };
        if stopping || client.phase == Phase::Closed {
            return;
        }
        let bytes = match message {
            Message::Binary(bytes) => bytes.to_vec(),
            Message::Text(_) => {
                self.refused(&mut state, id, "binary_required", true, None);
                self.run_flushes(&mut state);
                return;
            }
            _ => return,
        };
        if bytes.len() > BROKER_CONTROL_LIMIT {
            self.refused(&mut state, id, "limit", true, None);
            self.run_flushes(&mut state);
            return;
        }
        if client.inbox.len() >= ROOM_SOCKET_LIMITS.queued_messages
            || client.inbox_bytes + bytes.len() > ROOM_SOCKET_LIMITS.queued_bytes
            || state.queued_bytes + bytes.len() > ROOM_SOCKET_LIMITS.global_queued_bytes
        {
            self.refused(&mut state, id, "busy", true, None);
            self.run_flushes(&mut state);
            return;
        }
        let len = bytes.len();
        let busy = client.busy;
        if let Some(client) = state.clients.get_mut(&id) {
            client.inbox.push_back(bytes);
            client.inbox_bytes += len;
        }
        state.queued_bytes += len;
        if busy {
            self.emit(RoomEvent::Buffered, Self::ids(&state, id, None));
        }
        self.schedule(&mut state, id);
    }

    /// Expires store rows, unauthenticated sockets and unacknowledged rosters, then pumps.
    pub fn sweep(&self) {
        let now = self.now();
        let mut state = self.lock();
        if state.stopping {
            return;
        }
        let swept = state.store.as_ref().map(RoomsStore::sweep);
        let ids: Vec<ClientId> = state.clients.keys().copied().collect();
        if !matches!(swept, Some(Ok(()))) {
            for id in ids {
                self.close(&mut state, id, "storage_error");
            }
            self.run_flushes(&mut state);
            return;
        }
        for id in ids {
            let Some(client) = state.clients.get(&id) else {
                continue;
            };
            match client.phase {
                Phase::Closed => {}
                Phase::Challenge | Phase::Authenticating if now >= client.challenge.expires_at => {
                    self.close(&mut state, id, "expired");
                }
                _ if client
                    .roster_deadline
                    .is_some_and(|deadline| now >= deadline) =>
                {
                    self.close(&mut state, id, "roster_timeout");
                }
                _ if client.member.is_some() => self.safe_pump(&mut state, id),
                _ => {}
            }
        }
        self.run_flushes(&mut state);
    }

    /// Closes every socket and the store. Idempotent.
    pub fn stop(&self) {
        let mut state = self.lock();
        if state.stopping {
            return;
        }
        if let Some(stats) = state.store.as_ref().and_then(|store| store.stats().ok()) {
            state.cached = stats;
        }
        state.stopping = true;
        let ids: Vec<ClientId> = state.clients.keys().copied().collect();
        for id in ids {
            self.close(&mut state, id, "stopped");
        }
        state.flush_queue.clear();
        if let Some(store) = state.store.take() {
            let _ = store.close();
        }
        drop(state);
        self.emit(RoomEvent::Stopped, RoomLogIds::default());
    }

    /// Runs the one-second sweep until the relay stops.
    pub(crate) fn spawn_sweeper(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let relay = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(SWEEP_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let Some(relay) = relay.upgrade() else {
                    return;
                };
                if relay.is_stopping() {
                    return;
                }
                relay.sweep();
            }
        })
    }
}

async fn read_loop(
    relay: Arc<RoomRelay>,
    id: ClientId,
    mut stream: futures_util::stream::SplitStream<WebSocket>,
) {
    use futures_util::StreamExt;
    loop {
        match tokio::time::timeout(IDLE_TIMEOUT, stream.next()).await {
            Ok(Some(Ok(Message::Close(_)))) | Ok(Some(Err(_))) | Ok(None) | Err(_) => return,
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => {}
            Ok(Some(Ok(message))) => relay.receive(id, message),
        }
        let closed = relay
            .lock()
            .clients
            .get(&id)
            .is_none_or(|client| client.phase == Phase::Closed);
        if closed {
            // Let the writer deliver the close frame; the peer's close ends the stream.
            match tokio::time::timeout(Duration::from_secs(5), async {
                while let Some(Ok(message)) = stream.next().await {
                    if matches!(message, Message::Close(_)) {
                        break;
                    }
                }
            })
            .await
            {
                Ok(()) | Err(_) => return,
            }
        }
    }
}

async fn write_loop(
    mut sink: futures_util::stream::SplitSink<WebSocket, Message>,
    mut rx: mpsc::UnboundedReceiver<Outbound>,
    out_bytes: Arc<AtomicUsize>,
) {
    use futures_util::SinkExt;
    let mut ping = tokio::time::interval(PING_INTERVAL);
    ping.tick().await;
    loop {
        tokio::select! {
            outbound = rx.recv() => match outbound {
                Some(Outbound::Binary(wire)) => {
                    let len = wire.len();
                    let sent = sink.send(Message::Binary(wire.into())).await;
                    out_bytes.fetch_sub(len, Ordering::AcqRel);
                    if sent.is_err() {
                        return;
                    }
                }
                Some(Outbound::Close(reason)) => {
                    let _ = sink
                        .send(Message::Close(Some(CloseFrame {
                            code: ROOM_CLOSE_CODE,
                            reason: reason.into(),
                        })))
                        .await;
                    return;
                }
                None => {
                    let _ = sink.close().await;
                    return;
                }
            },
            _ = ping.tick() => {
                if sink.send(Message::Ping(Vec::new().into())).await.is_err() {
                    return;
                }
            }
        }
    }
}
