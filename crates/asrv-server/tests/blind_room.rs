//! Blind room relay scenarios ported from agent-hub v0.55.0 `test/broker-server.test.ts` and
//! `test/broker-ephemeral-732.test.ts`, run against a loopback asrv bound on 127.0.0.1:0.
//!
//! Not ported: the startup crypto readiness probe (Rust verification has no asynchronous
//! readiness step) and the published N-1 package scenarios (they need the npm release fixture).

use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use asrv_server::{
    Running, ServerConfig,
    broker::{
        blind_room::{FrameVerifier, RoomEvent, RoomLog, RoomPorts, RoomRelay, RoomsConfigError},
        protocol::{decode_broker_challenge, verify_public_frame, verify_public_roster},
    },
    start,
};
use asrv_storage::{
    SqliteStorageBackend, StorageBackend,
    sqlite::rooms::{BrokerLimits, BrokerStoreCode, OwnerPin, RoomsStore},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::{SinkExt, StreamExt};
use ring::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{net::TcpStream, sync::mpsc, sync::watch};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

const WAIT: Duration = Duration::from_secs(10);

fn b64(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

fn random(len: usize) -> Vec<u8> {
    let mut bytes = vec![0; len];
    getrandom::fill(&mut bytes).unwrap();
    bytes
}

fn canonical(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap()
}

fn digest(wire: &[u8]) -> String {
    b64(&Sha256::digest(wire))
}

fn packet(wire: &[u8]) -> Value {
    serde_json::from_slice(wire).unwrap()
}

/// A hub's public signing and agreement identity with its private signing key.
struct Identity {
    key: Ed25519KeyPair,
    signing_key: String,
    agreement_key: String,
    fingerprint: String,
}

impl Identity {
    fn generate() -> Self {
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let key = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let public = key.public_key().as_ref().to_vec();
        Self {
            signing_key: b64(&public),
            agreement_key: b64(&random(32)),
            fingerprint: hex::encode(Sha256::digest(&public)),
            key,
        }
    }

    fn sign(&self, transcript: &Value) -> String {
        b64(self.key.sign(&canonical(transcript)).as_ref())
    }
}

#[derive(Clone)]
struct Epoch {
    room: String,
    epoch: String,
    digest: String,
    wire: Vec<u8>,
}

/// A signed public roster with opaque wraps and private ciphertext the relay never opens.
fn create_epoch(owner: &Identity, members: &[&Identity], previous: Option<&Epoch>) -> Epoch {
    let room = previous.map_or_else(|| b64(&random(32)), |previous| previous.room.clone());
    let epoch = previous.map_or(1, |previous| previous.epoch.parse::<u64>().unwrap() + 1);
    let mut rows: Vec<&Identity> = members.to_vec();
    rows.sort_by(|a, b| a.fingerprint.cmp(&b.fingerprint));
    let member_rows: Vec<Value> = rows
        .iter()
        .map(|member| {
            json!({"fingerprint": member.fingerprint, "signingKey": member.signing_key, "agreementKey": member.agreement_key})
        })
        .collect();
    let wraps: Vec<Value> = rows
        .iter()
        .map(|member| {
            json!({"v": 1, "owner": owner.fingerprint, "recipient": member.fingerprint,
                "ephemeralKey": b64(&random(32)), "salt": b64(&random(32)), "nonce": b64(&random(12)),
                "ciphertext": b64(&random(48)), "signature": b64(&random(64))})
        })
        .collect();
    let mut value = json!({
        "v": 1, "type": "roster", "room": room, "epoch": epoch.to_string(), "owner": owner.fingerprint,
        "members": member_rows, "wraps": wraps, "privateNonce": b64(&random(12)),
        "privateCiphertext": b64(&random(64)),
    });
    let signature = owner.sign(&json!(["agent-hub.rooms.v1", "roster-signature", value]));
    value["signature"] = Value::String(signature);
    let wire = canonical(&value);
    Epoch {
        room,
        epoch: epoch.to_string(),
        digest: digest(&wire),
        wire,
    }
}

#[derive(Default)]
struct Sequence(AtomicU64);

impl Sequence {
    fn next(&self) -> String {
        (self.0.fetch_add(1, Ordering::SeqCst) + 1).to_string()
    }
}

/// A signed frame whose ciphertext is opaque bytes derived from, but never containing, the text.
fn seal(
    epoch: &Epoch,
    sender: &Identity,
    recipients: &[&str],
    text: &str,
    seq: &Sequence,
    ephemeral: bool,
    codec_features: bool,
) -> Vec<u8> {
    let mut recipients: Vec<&str> = recipients.to_vec();
    recipients.sort();
    let mut ciphertext = Sha256::digest(text.as_bytes()).to_vec();
    ciphertext.extend(random(16));
    let mut value = json!({
        "v": 1, "type": "frame", "room": epoch.room, "epoch": epoch.epoch, "sender": sender.fingerprint,
        "recipients": recipients, "seq": seq.next(), "nonce": b64(&random(12)), "ciphertext": b64(&ciphertext),
    });
    if ephemeral {
        value["ephemeral"] = Value::Bool(true);
    }
    if codec_features {
        value["codecFeatures"] = Value::Bool(true);
    }
    let signature = sender.sign(&json!(["agent-hub.rooms.v1", "frame-signature", value]));
    value["signature"] = Value::String(signature);
    canonical(&value)
}

fn chat(epoch: &Epoch, sender: &Identity, recipient: &str, text: &str, seq: &Sequence) -> Vec<u8> {
    seal(epoch, sender, &[recipient], text, seq, false, false)
}

fn presence(epoch: &Epoch, sender: &Identity, recipient: &str, seq: &Sequence) -> Vec<u8> {
    seal(epoch, sender, &[recipient], "presence", seq, true, false)
}

fn create_auth(challenge_wire: &[u8], identity: &Identity, initial: Option<&[u8]>) -> Vec<u8> {
    decode_broker_challenge(challenge_wire).expect("canonical challenge");
    let challenge = packet(challenge_wire);
    let initial_digest = initial.map(digest);
    let signature = identity.sign(&json!([
        "agent-hub.rooms.broker.v1",
        "auth",
        challenge,
        identity.fingerprint,
        initial_digest
    ]));
    canonical(&json!({
        "v": 1, "type": "auth", "member": identity.fingerprint,
        "roster": initial.map(b64), "signature": signature,
    }))
}

enum Event {
    Packet(Vec<u8>),
    Closed(u16),
}

type Sink = futures_util::stream::SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;

/// Test-only transport client. Queue ACKs are not application-delivery receipts.
struct BrokerClient {
    sink: Sink,
    events: mpsc::UnboundedReceiver<Event>,
    packets: VecDeque<Vec<u8>>,
    order: Arc<Mutex<Vec<String>>>,
    closed: Option<u16>,
}

impl BrokerClient {
    async fn connect(url: &str, room: &str, headers: &[(&str, &str)]) -> Result<Self, String> {
        let mut request = format!("{url}v1/rooms/{room}")
            .into_client_request()
            .unwrap();
        for (name, value) in headers {
            request.headers_mut().insert(
                tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(name.as_bytes())
                    .unwrap(),
                value.parse().unwrap(),
            );
        }
        let (socket, _) = tokio::time::timeout(WAIT, connect_async(request))
            .await
            .map_err(|_| "open timeout".to_owned())?
            .map_err(|error| format!("refused: {error}"))?;
        let (sink, mut stream) = socket.split();
        let (tx, events) = mpsc::unbounded_channel();
        let order = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&order);
        tokio::spawn(async move {
            while let Some(message) = stream.next().await {
                match message {
                    Ok(Message::Binary(bytes)) => {
                        if let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
                            seen.lock()
                                .unwrap()
                                .push(value["type"].as_str().unwrap_or_default().to_owned());
                        }
                        let _ = tx.send(Event::Packet(bytes.to_vec()));
                    }
                    Ok(Message::Close(frame)) => {
                        let code = frame.map_or(1005, |frame| u16::from(frame.code));
                        let _ = tx.send(Event::Closed(code));
                        return;
                    }
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            let _ = tx.send(Event::Closed(1006));
        });
        Ok(Self {
            sink,
            events,
            packets: VecDeque::new(),
            order,
            closed: None,
        })
    }

    fn kind(wire: &[u8]) -> String {
        serde_json::from_slice::<Value>(wire)
            .ok()
            .and_then(|value| value["type"].as_str().map(str::to_owned))
            .unwrap_or_default()
    }

    async fn take(&mut self, kind: &str) -> Vec<u8> {
        self.try_take(kind)
            .await
            .unwrap_or_else(|error| panic!("broker packet {kind}: {error}"))
    }

    async fn try_take(&mut self, kind: &str) -> Result<Vec<u8>, String> {
        if let Some(index) = self
            .packets
            .iter()
            .position(|wire| Self::kind(wire) == kind)
        {
            return Ok(self.packets.remove(index).unwrap());
        }
        loop {
            if self.closed.is_some() {
                return Err("closed".into());
            }
            match tokio::time::timeout(WAIT, self.events.recv()).await {
                Err(_) => return Err("timeout".into()),
                Ok(None) => self.closed = Some(1006),
                Ok(Some(Event::Closed(code))) => self.closed = Some(code),
                Ok(Some(Event::Packet(wire))) => {
                    if Self::kind(&wire) == kind {
                        return Ok(wire);
                    }
                    self.packets.push_back(wire);
                }
            }
        }
    }

    /// Takes the first of two packet types, as `Promise.race` in the TypeScript tests.
    async fn take_either(&mut self, first: &str, second: &str) -> Vec<u8> {
        if let Some(index) = self
            .packets
            .iter()
            .position(|wire| [first, second].contains(&Self::kind(wire).as_str()))
        {
            return self.packets.remove(index).unwrap();
        }
        loop {
            match tokio::time::timeout(WAIT, self.events.recv()).await {
                Ok(Some(Event::Packet(wire))) => {
                    if [first, second].contains(&Self::kind(&wire).as_str()) {
                        return wire;
                    }
                    self.packets.push_back(wire);
                }
                other => panic!("no {first} or {second}: closed={}", other.is_ok()),
            }
        }
    }

    async fn closed(&mut self) -> u16 {
        loop {
            if let Some(code) = self.closed {
                return code;
            }
            match tokio::time::timeout(WAIT, self.events.recv())
                .await
                .expect("close timeout")
            {
                None => self.closed = Some(1006),
                Some(Event::Closed(code)) => self.closed = Some(code),
                Some(Event::Packet(wire)) => self.packets.push_back(wire),
            }
        }
    }

    /// Drains already-delivered events without waiting.
    fn drain(&mut self) {
        while let Ok(event) = self.events.try_recv() {
            match event {
                Event::Packet(wire) => self.packets.push_back(wire),
                Event::Closed(code) => self.closed = Some(code),
            }
        }
    }

    fn is_open(&mut self) -> bool {
        self.drain();
        self.closed.is_none()
    }

    fn frames(&mut self) -> usize {
        self.drain();
        self.packets
            .iter()
            .filter(|wire| Self::kind(wire) == "frame")
            .count()
    }

    async fn send(&mut self, wire: Vec<u8>) {
        let _ = self.sink.send(Message::Binary(wire.into())).await;
    }

    async fn control(&mut self, value: Value) {
        self.send(canonical(&value)).await;
    }

    async fn authenticate(&mut self, identity: &Identity, initial: Option<&[u8]>) -> Vec<u8> {
        let challenge = self.take("challenge").await;
        self.send(create_auth(&challenge, identity, initial)).await;
        self.roster_ready().await
    }

    async fn roster_ready(&mut self) -> Vec<u8> {
        let roster = self.take("roster").await;
        let ready = packet(&self.take("ready").await);
        self.control(json!({"v": 1, "type": "roster_ready", "digest": ready["digest"]}))
            .await;
        roster
    }

    async fn ack(&mut self, digest: &str) {
        self.control(json!({"v": 1, "type": "received", "digest": digest}))
            .await;
        self.take("queue_ack").await;
    }

    async fn close(mut self) {
        let _ = self.sink.close().await;
    }
}

#[derive(Default)]
struct Options {
    owners: Option<Vec<String>>,
    rooms_limit: Option<u64>,
    queued_per_room: Option<u64>,
    queue_ttl_ms: Option<u64>,
    ports: RoomPorts,
}

struct Server {
    running: Option<Running>,
    relay: Arc<RoomRelay>,
    url: String,
}

impl Server {
    async fn stop(&mut self) {
        if let Some(running) = self.running.take() {
            running.stop().await.unwrap();
        }
    }
}

fn write_config(dir: &Path, rooms: Value) {
    std::fs::write(
        dir.join("config.json"),
        serde_json::to_vec(&json!({ "rooms": rooms })).unwrap(),
    )
    .unwrap();
}

fn rooms_config(options: &Options) -> Value {
    let mut limits = json!({});
    if let Some(value) = options.rooms_limit {
        limits["rooms"] = value.into();
    }
    if let Some(value) = options.queued_per_room {
        limits["queuedPerRoom"] = value.into();
    }
    if let Some(value) = options.queue_ttl_ms {
        limits["queueTtlMs"] = value.into();
    }
    let mut rooms = json!({"enabled": true, "limits": limits});
    if let Some(owners) = &options.owners {
        rooms["owners"] = json!(owners);
    }
    rooms
}

fn server_config(dir: &Path, address: &str) -> ServerConfig {
    ServerConfig {
        address: address.parse().unwrap(),
        data_dir: dir.to_path_buf(),
        token_file: None,
        no_worker: true,
    }
}

async fn setup(dir: &Path, options: Options) -> Server {
    write_config(dir, rooms_config(&options));
    let running = start(server_config(dir, "127.0.0.1:0"), options.ports)
        .await
        .unwrap();
    let relay = Arc::clone(running.rooms().expect("rooms enabled"));
    let url = format!("ws://127.0.0.1:{}/", running.port());
    assert_eq!(relay.public_url(), url);
    Server {
        running: Some(running),
        relay,
        url,
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    server: Server,
    owner: Identity,
    guest: Identity,
    epoch: Epoch,
    owner_client: BrokerClient,
    seq: Sequence,
}

async fn fixture(options: Options) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let owner = Identity::generate();
    let guest = Identity::generate();
    let epoch = create_epoch(&owner, &[&owner, &guest], None);
    let server = setup(dir.path(), options).await;
    let mut owner_client = BrokerClient::connect(&server.url, &epoch.room, &[])
        .await
        .unwrap();
    owner_client.authenticate(&owner, Some(&epoch.wire)).await;
    Fixture {
        dir,
        server,
        owner,
        guest,
        epoch,
        owner_client,
        seq: Sequence::default(),
    }
}

impl Fixture {
    async fn connect(&self, headers: &[(&str, &str)]) -> BrokerClient {
        BrokerClient::connect(&self.server.url, &self.epoch.room, headers)
            .await
            .unwrap()
    }

    fn queued(&self) -> u64 {
        self.server.relay.stats().queued_frames
    }
}

/// Holds frame verification of chosen senders until released, as the TypeScript tests do.
#[derive(Clone)]
struct Gate {
    entered: Arc<tokio::sync::Notify>,
    release: watch::Sender<bool>,
    sender: Arc<Mutex<Option<String>>>,
}

impl Gate {
    fn new(sender: Option<String>) -> Self {
        Self {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: watch::channel(false).0,
            sender: Arc::new(Mutex::new(sender)),
        }
    }

    fn block_all() -> Self {
        Self::new(Some(String::new()))
    }

    fn verifier(&self) -> FrameVerifier {
        let gate = self.clone();
        Arc::new(move |wire, roster| {
            let gate = gate.clone();
            Box::pin(async move {
                let proof = verify_public_frame(&wire, &roster)?;
                let blocked = gate
                    .sender
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|sender| sender.is_empty() || sender == proof.sender());
                if blocked {
                    gate.entered.notify_one();
                    let mut release = gate.release.subscribe();
                    let _ = release.wait_for(|released| *released).await;
                }
                Ok(proof)
            })
        })
    }

    async fn started(&self) {
        tokio::time::timeout(WAIT, self.entered.notified())
            .await
            .expect("verification entered");
    }

    fn open(&self) {
        let _ = self.release.send(true);
    }
}

async fn settled(relay: &RoomRelay) {
    for _ in 0..200 {
        if relay.stats().verifications == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(relay.stats().verifications, 0);
}

fn read_files(dir: &Path) -> Vec<(String, Vec<u8>)> {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            entry.file_type().ok()?.is_file().then(|| {
                (
                    entry.file_name().to_string_lossy().into_owned(),
                    std::fs::read(entry.path()).unwrap(),
                )
            })
        })
        .collect()
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blind_relay_persists_and_fans_out_only_sealed_bytes_with_queue_ack_separate_from_completion()
 {
    let events: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = Arc::clone(&events);
    let log: RoomLog = Arc::new(move |event, ids| {
        seen.lock().unwrap().push(format!("{event:?} {ids:?}"));
    });
    let mut f = fixture(Options {
        ports: RoomPorts {
            log: Some(log),
            ..RoomPorts::default()
        },
        ..Options::default()
    })
    .await;
    let canary = "BROKER-PLAINTEXT-CANARY-446";
    let wire = chat(&f.epoch, &f.owner, &f.guest.fingerprint, canary, &f.seq);
    f.owner_client.send(wire.clone()).await;
    let accepted = packet(&f.owner_client.take("stored").await);
    assert_eq!(accepted["type"], "stored");
    assert!(accepted.get("completed").is_none());
    assert_eq!(f.queued(), 1);
    assert!(!events.lock().unwrap().join("\n").contains(canary));
    assert!(!format!("{:?}", f.server.relay.stats()).contains(canary));
    for (_, bytes) in read_files(f.dir.path()) {
        assert!(!contains(&bytes, canary.as_bytes()));
    }
    let mut guest = f.connect(&[]).await;
    guest.authenticate(&f.guest, None).await;
    let delivered = guest.take("frame").await;
    assert_eq!(delivered, wire);
    assert!(!contains(&delivered, canary.as_bytes()));
    guest.ack(accepted["digest"].as_str().unwrap()).await;
    assert_eq!(f.queued(), 0);
}

/// AC4: relayed room traffic never reaches the ingest, search, lineage, proposal or job tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ac4_relayed_frames_leave_ingest_search_and_job_storage_empty() {
    let mut f = fixture(Options::default()).await;
    let mut guest = f.connect(&[]).await;
    guest.authenticate(&f.guest, None).await;
    let mut wires = Vec::new();
    for n in 0..4 {
        let wire = chat(
            &f.epoch,
            &f.owner,
            &f.guest.fingerprint,
            &format!("ac4 {n}"),
            &f.seq,
        );
        f.owner_client.send(wire.clone()).await;
        f.owner_client.take("stored").await;
        let delivered = guest.take("frame").await;
        assert_eq!(delivered, wire);
        guest.ack(&digest(&wire)).await;
        wires.push(wire);
    }
    let ephemeral = presence(&f.epoch, &f.owner, &f.guest.fingerprint, &f.seq);
    f.owner_client.send(ephemeral.clone()).await;
    f.owner_client.take("stored").await;
    wires.push(ephemeral);
    f.server.stop().await;

    let storage = SqliteStorageBackend::open(f.dir.path()).unwrap();
    let stats = storage.stats().unwrap();
    assert_eq!(stats.machine_count, 0);
    assert_eq!(
        (
            stats.jobs.queued,
            stats.jobs.leased,
            stats.jobs.failed,
            stats.jobs.dead_letter,
            stats.jobs.retry_exhausted
        ),
        (0, 0, 0, 0, 0)
    );
    assert!(storage.ingest_cursors("").unwrap().is_empty());
    storage.close().unwrap();
    // Room ids, member fingerprints and ciphertext appear in rooms.db only.
    let room_id = f.epoch.room.as_bytes();
    let mut checked = 0;
    for (name, bytes) in read_files(f.dir.path()) {
        if name.starts_with("rooms.db") {
            assert!(contains(&bytes, room_id));
            continue;
        }
        checked += 1;
        assert!(!contains(&bytes, room_id), "{name} holds room traffic");
        assert!(!contains(&bytes, f.guest.fingerprint.as_bytes()), "{name}");
        for wire in &wires {
            let ciphertext = packet(wire)["ciphertext"].as_str().unwrap().to_owned();
            assert!(!contains(&bytes, ciphertext.as_bytes()), "{name}");
        }
    }
    assert!(checked > 0, "server.db exists beside rooms.db");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn browser_origin_requests_refuse_before_roster_admission() {
    let dir = tempfile::tempdir().unwrap();
    let server = setup(dir.path(), Options::default()).await;
    let owner = Identity::generate();
    let room = create_epoch(&owner, &[&owner], None);
    let refused = BrokerClient::connect(
        &server.url,
        &room.room,
        &[("origin", "https://attacker.example")],
    )
    .await;
    assert!(refused.err().unwrap().contains("refused"));
    let http = server.url.replace("ws:", "http:");
    let response = reqwest::Client::new()
        .get(format!("{http}v1/rooms/{}", room.room))
        .header("origin", "https://attacker.example")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    assert_eq!(server.relay.stats().rooms, 0);
    // The root audience serves the reference broker's health probe.
    let root = reqwest::get(format!("{http}health")).await.unwrap();
    assert_eq!(root.status(), 200);
    assert_eq!(
        root.json::<Value>().await.unwrap(),
        json!({"v": 1, "status": "ok"})
    );
    let origin = reqwest::Client::new()
        .get(format!("{http}health"))
        .header("origin", "https://attacker.example")
        .send()
        .await
        .unwrap();
    assert_eq!(origin.status(), 403);
    let query = reqwest::get(format!("{http}health?x=1")).await.unwrap();
    assert_eq!(query.status(), 404);
    // GET /v1/health keeps its semantics with rooms enabled.
    let health = reqwest::get(format!("{http}v1/health")).await.unwrap();
    assert_eq!(health.status(), 200);
}

/// A restore that omits rooms.db refuses to start instead of forgetting owner and epoch pins.
/// The evidence is a marker in server storage; `http::tests` covers storage held outside the
/// data directory, as with PostgreSQL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_rooms_store_with_a_storage_marker_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    // Enabling rooms on existing server state without a marker creates the store.
    let running = start(
        server_config(dir.path(), "127.0.0.1:0"),
        RoomPorts::default(),
    )
    .await
    .unwrap();
    running.stop().await.unwrap();
    let mut server = setup(dir.path(), Options::default()).await;
    server.stop().await;
    let storage = SqliteStorageBackend::open(dir.path()).unwrap();
    assert!(storage.room_store_marked().unwrap());
    storage.close().unwrap();

    std::fs::remove_file(dir.path().join("rooms.db")).unwrap();
    let refused = start(
        server_config(dir.path(), "127.0.0.1:0"),
        RoomPorts::default(),
    )
    .await
    .err()
    .expect("refused");
    assert!(matches!(
        refused,
        asrv_server::ServerError::RoomsStateMissing
    ));
    assert!(!dir.path().join("rooms.db").exists());

    // An explicit one-time initialize creates an empty store; later starts need no flag.
    write_config(dir.path(), json!({"enabled": true, "initialize": true}));
    let running = start(
        server_config(dir.path(), "127.0.0.1:0"),
        RoomPorts::default(),
    )
    .await
    .unwrap();
    running.stop().await.unwrap();
    write_config(dir.path(), json!({"enabled": true}));
    let running = start(
        server_config(dir.path(), "127.0.0.1:0"),
        RoomPorts::default(),
    )
    .await
    .unwrap();
    running.stop().await.unwrap();
}

/// Room sockets return their HTTP connection slot, so a full relay never starves the API.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_set_of_room_sockets_leaves_the_http_listener_available() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = setup(dir.path(), Options::default()).await;
    let room = b64(&random(32));
    let mut sockets = Vec::new();
    for _ in 0..128 {
        let mut socket = BrokerClient::connect(&server.url, &room, &[])
            .await
            .unwrap();
        socket.take("challenge").await;
        sockets.push(socket);
    }
    assert_eq!(server.relay.stats().connections, 128);
    let http = server.url.replace("ws:", "http:");
    let health = tokio::time::timeout(WAIT, reqwest::get(format!("{http}v1/health")))
        .await
        .expect("HTTP listener has free slots")
        .unwrap();
    assert_eq!(health.status(), 200);
    let busy = reqwest::get(format!("{http}v1/rooms/{room}"))
        .await
        .unwrap();
    assert_eq!(busy.status(), 503);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn route_is_absent_while_disabled_and_refuses_queries_bad_rooms_and_plain_http() {
    let dir = tempfile::tempdir().unwrap();
    let room = b64(&random(32));
    let running = start(
        server_config(dir.path(), "127.0.0.1:0"),
        RoomPorts::default(),
    )
    .await
    .unwrap();
    assert!(running.rooms().is_none());
    let http = format!("http://127.0.0.1:{}/", running.port());
    let disabled = reqwest::get(format!("{http}v1/rooms/{room}"))
        .await
        .unwrap();
    assert_eq!(disabled.status(), 404);
    let root_health = reqwest::get(format!("{http}health")).await.unwrap();
    assert_eq!(root_health.status(), 404);
    assert!(!dir.path().join("rooms.db").exists());
    running.stop().await.unwrap();

    let dir = tempfile::tempdir().unwrap();
    let mut server = setup(dir.path(), Options::default()).await;
    let http = server.url.replace("ws:", "http:");
    let plain = reqwest::get(format!("{http}v1/rooms/{room}"))
        .await
        .unwrap();
    assert_eq!(plain.status(), 400);
    let query = reqwest::get(format!("{http}v1/rooms/{room}?x=1"))
        .await
        .unwrap();
    assert_eq!(query.status(), 404);
    let bad = reqwest::get(format!("{http}v1/rooms/not-a-room"))
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);
    let ws = BrokerClient::connect(&server.url, "not-a-room", &[]).await;
    assert!(ws.is_err());
    // Bearer-protected routes stay protected; the room route asks for no bearer.
    let status = reqwest::get(format!("{http}v1/status")).await.unwrap();
    assert_eq!(status.status(), 401);
    let mut text = BrokerClient::connect(&server.url, &room, &[])
        .await
        .unwrap();
    text.take("challenge").await;
    let _ = text.sink.send(Message::Text("{}".into())).await;
    let error = packet(&text.take("error").await);
    assert_eq!(error["code"], "binary_required");
    assert_eq!(text.closed().await, 4403);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_rejects_nonmembers_cross_socket_replay_expired_proofs_and_a_second_auth() {
    let time = Arc::new(AtomicU64::new(1));
    let clock = Arc::clone(&time);
    let f = fixture(Options {
        ports: RoomPorts {
            clock: Some(Arc::new(move || clock.load(Ordering::SeqCst))),
            ..RoomPorts::default()
        },
        ..Options::default()
    })
    .await;
    let stranger = Identity::generate();
    let mut outsider = f.connect(&[]).await;
    let challenge = outsider.take("challenge").await;
    outsider
        .send(create_auth(&challenge, &stranger, None))
        .await;
    assert_eq!(outsider.closed().await, 4403);

    let mut a = f.connect(&[]).await;
    let mut b = f.connect(&[]).await;
    let challenge = a.take("challenge").await;
    b.take("challenge").await;
    let auth = create_auth(&challenge, &f.guest, None);
    b.send(auth.clone()).await;
    assert_eq!(b.closed().await, 4403);
    time.store(10_001, Ordering::SeqCst);
    a.send(auth).await;
    assert_eq!(a.closed().await, 4403);

    let mut repeat = f.connect(&[]).await;
    let challenge = repeat.take("challenge").await;
    let again = create_auth(&challenge, &f.guest, None);
    repeat.send(again.clone()).await;
    repeat.roster_ready().await;
    repeat.send(again).await;
    assert_eq!(repeat.closed().await, 4403);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unauthenticated_sockets_expire_on_the_sweep_deadline() {
    let time = Arc::new(AtomicU64::new(1));
    let clock = Arc::clone(&time);
    let f = fixture(Options {
        ports: RoomPorts {
            clock: Some(Arc::new(move || clock.load(Ordering::SeqCst))),
            ..RoomPorts::default()
        },
        ..Options::default()
    })
    .await;
    let mut idle = f.connect(&[]).await;
    idle.take("challenge").await;
    let mut slow = f.connect(&[]).await;
    let challenge = slow.take("challenge").await;
    slow.send(create_auth(&challenge, &f.guest, None)).await;
    slow.take("ready").await;
    time.store(10_001, Ordering::SeqCst);
    f.server.relay.sweep();
    assert_eq!(idle.closed().await, 4403);
    time.store(40_001, Ordering::SeqCst);
    f.server.relay.sweep();
    // A member that never acknowledges its roster times out too.
    assert_eq!(slow.closed().await, 4403);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_capacity_refuses_without_evicting_an_accepted_offline_frame_and_forged_sender_closes()
 {
    let f = fixture(Options {
        queued_per_room: Some(1),
        ..Options::default()
    })
    .await;
    let mut producer = f.connect(&[("x-agent-hub-ephemeral", "1")]).await;
    producer.authenticate(&f.owner, None).await;
    producer
        .send(chat(
            &f.epoch,
            &f.owner,
            &f.guest.fingerprint,
            "one",
            &f.seq,
        ))
        .await;
    producer.take("stored").await;
    let refused_wire = chat(&f.epoch, &f.owner, &f.guest.fingerprint, "two", &f.seq);
    producer.send(refused_wire.clone()).await;
    let refusal = packet(&producer.take("error").await);
    assert_eq!(refusal["code"], "queue_full");
    assert_eq!(refusal["digest"], digest(&refused_wire));
    assert_eq!(f.queued(), 1);
    let forged = chat(
        &f.epoch,
        &f.guest,
        &f.owner.fingerprint,
        "forged socket sender",
        &Sequence::default(),
    );
    producer.send(forged).await;
    assert_eq!(producer.closed().await, 4403);
    assert_eq!(f.queued(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owner_rotation_disconnects_revoked_members_purges_traffic_and_survives_restart() {
    let mut f = fixture(Options::default()).await;
    let mut guest = f.connect(&[]).await;
    guest.authenticate(&f.guest, None).await;
    f.owner_client
        .send(chat(
            &f.epoch,
            &f.owner,
            &f.guest.fingerprint,
            "queued",
            &f.seq,
        ))
        .await;
    f.owner_client.take("stored").await;
    guest.take("frame").await;
    let next = create_epoch(&f.owner, &[&f.owner], Some(&f.epoch));
    f.owner_client.send(next.wire.clone()).await;
    f.owner_client.take("roster_installed").await;
    assert_eq!(guest.closed().await, 4403);
    assert_eq!(f.queued(), 0);
    f.server.stop().await;

    let restarted = setup(f.dir.path(), Options::default()).await;
    let mut revoked = BrokerClient::connect(&restarted.url, &f.epoch.room, &[])
        .await
        .unwrap();
    let challenge = revoked.take("challenge").await;
    assert_eq!(packet(&challenge)["rosterDigest"], next.digest);
    revoked.send(create_auth(&challenge, &f.guest, None)).await;
    assert_eq!(revoked.closed().await, 4403);
    let mut owner = BrokerClient::connect(&restarted.url, &f.epoch.room, &[])
        .await
        .unwrap();
    owner.authenticate(&f.owner, None).await;
    owner.send(f.epoch.wire.clone()).await;
    assert_eq!(owner.closed().await, 4403);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revocation_during_an_awaited_frame_verification_refuses_before_queue_or_fanout() {
    let gate = Gate::block_all();
    let mut f = fixture(Options {
        ports: RoomPorts {
            verify_frame: Some(gate.verifier()),
            ..RoomPorts::default()
        },
        ..Options::default()
    })
    .await;
    let mut guest = f.connect(&[]).await;
    guest.authenticate(&f.guest, None).await;
    guest
        .send(chat(
            &f.epoch,
            &f.guest,
            &f.owner.fingerprint,
            "stale",
            &Sequence::default(),
        ))
        .await;
    gate.started().await;
    let next = create_epoch(&f.owner, &[&f.owner], Some(&f.epoch));
    f.owner_client.send(next.wire.clone()).await;
    f.owner_client.take("roster_installed").await;
    gate.open();
    assert_eq!(guest.closed().await, 4403);
    settled(&f.server.relay).await;
    assert_eq!(f.queued(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_explicit_recipient_set_fans_out_one_sealed_packet_with_independent_queue_acks() {
    let dir = tempfile::tempdir().unwrap();
    let owner = Identity::generate();
    let a = Identity::generate();
    let b = Identity::generate();
    let epoch = create_epoch(&owner, &[&owner, &a, &b], None);
    let server = setup(dir.path(), Options::default()).await;
    let mut producer = BrokerClient::connect(&server.url, &epoch.room, &[])
        .await
        .unwrap();
    producer.authenticate(&owner, Some(&epoch.wire)).await;
    let mut ca = BrokerClient::connect(&server.url, &epoch.room, &[])
        .await
        .unwrap();
    let mut cb = BrokerClient::connect(&server.url, &epoch.room, &[])
        .await
        .unwrap();
    ca.authenticate(&a, None).await;
    cb.authenticate(&b, None).await;
    let wire = seal(
        &epoch,
        &owner,
        &[&a.fingerprint, &b.fingerprint],
        "multicast ciphertext",
        &Sequence::default(),
        false,
        false,
    );
    producer.send(wire.clone()).await;
    let stored = packet(&producer.take("stored").await);
    let stored = stored["digest"].as_str().unwrap();
    assert_eq!(ca.take("frame").await, wire);
    assert_eq!(cb.take("frame").await, wire);
    ca.ack(stored).await;
    assert_eq!(server.relay.stats().queued_frames, 1);
    cb.ack(stored).await;
    assert_eq!(server.relay.stats().queued_frames, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bidirectional_queue_acks_wait_behind_an_outgoing_verification_without_closing() {
    let gate = Gate::new(None);
    let buffered = Arc::new(tokio::sync::Notify::new());
    let blocked = Arc::clone(&gate.sender);
    let on_buffered = Arc::clone(&buffered);
    let log: RoomLog = Arc::new(move |event, ids| {
        let sender = blocked.lock().unwrap().clone();
        if event == RoomEvent::Buffered && sender.is_some() && ids.member == sender {
            on_buffered.notify_one();
        }
    });
    let f = fixture(Options {
        ports: RoomPorts {
            verify_frame: Some(gate.verifier()),
            log: Some(log),
            ..RoomPorts::default()
        },
        ..Options::default()
    })
    .await;
    let mut owner_client = f.owner_client;
    let mut guest = BrokerClient::connect(&f.server.url, &f.epoch.room, &[])
        .await
        .unwrap();
    guest.authenticate(&f.guest, None).await;
    owner_client
        .send(chat(
            &f.epoch,
            &f.owner,
            &f.guest.fingerprint,
            "inbound",
            &f.seq,
        ))
        .await;
    let inbound = packet(&owner_client.take("stored").await);
    guest.take("frame").await;
    *gate.sender.lock().unwrap() = Some(f.guest.fingerprint.clone());
    guest
        .send(chat(
            &f.epoch,
            &f.guest,
            &f.owner.fingerprint,
            "outbound",
            &Sequence::default(),
        ))
        .await;
    gate.started().await;
    guest
        .control(json!({"v": 1, "type": "received", "digest": inbound["digest"]}))
        .await;
    tokio::time::timeout(WAIT, buffered.notified())
        .await
        .expect("ACK buffered behind the verification");
    assert!(guest.is_open());
    gate.open();
    guest.take("stored").await;
    guest.take("queue_ack").await;
    assert!(guest.is_open());
    // The outbound frame remains until the owner acknowledges it.
    assert_eq!(f.server.relay.stats().queued_frames, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn socket_replacement_and_shutdown_fence_a_verified_packet_before_store_effects() {
    for shutdown in [false, true] {
        let gate = Gate::block_all();
        let mut f = fixture(Options {
            ports: RoomPorts {
                verify_frame: Some(gate.verifier()),
                ..RoomPorts::default()
            },
            ..Options::default()
        })
        .await;
        let mut old = f.connect(&[]).await;
        old.authenticate(&f.guest, None).await;
        old.send(chat(
            &f.epoch,
            &f.guest,
            &f.owner.fingerprint,
            "late generation",
            &Sequence::default(),
        ))
        .await;
        gate.started().await;
        let relay = Arc::clone(&f.server.relay);
        if shutdown {
            f.server.stop().await;
        } else {
            let mut next = f.connect(&[]).await;
            next.authenticate(&f.guest, None).await;
        }
        assert_eq!(old.closed().await, 4403);
        gate.open();
        settled(&relay).await;
        assert_eq!(relay.stats().queued_frames, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forged_frame_signatures_and_non_owner_roster_publication_refuse_before_effects() {
    let mut f = fixture(Options::default()).await;
    let wire = chat(
        &f.epoch,
        &f.owner,
        &f.guest.fingerprint,
        "signed ciphertext",
        &f.seq,
    );
    let mut forged = packet(&wire);
    forged["signature"] = Value::String(b64(&[0; 64]));
    f.owner_client.send(canonical(&forged)).await;
    let outcome = packet(&f.owner_client.take_either("error", "stored").await);
    assert_eq!(outcome["type"], "error");
    assert_eq!(outcome["code"], "authentication_failed");
    assert_eq!(f.queued(), 0);
    let mut guest = f.connect(&[]).await;
    guest.authenticate(&f.guest, None).await;
    let rotated = create_epoch(&f.owner, &[&f.owner, &f.guest], Some(&f.epoch));
    guest.send(rotated.wire).await;
    assert_eq!(packet(&guest.take("error").await)["code"], "not_owner");
    let mut probe = f.connect(&[]).await;
    assert_eq!(
        packet(&probe.take("challenge").await)["rosterDigest"],
        f.epoch.digest
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_audience_requires_wss_and_an_owner_allowlist_before_state_or_listener_effects() {
    let cases = [
        (
            "0.0.0.0:0",
            json!({"enabled": true}),
            RoomsConfigError::PublicUrlRequired,
        ),
        (
            "0.0.0.0:0",
            json!({"enabled": true, "publicUrl": "wss://relay.example/"}),
            RoomsConfigError::OwnerAllowlistRequired,
        ),
        (
            "127.0.0.1:0",
            json!({"enabled": true, "publicUrl": "wss://relay.example/"}),
            RoomsConfigError::OwnerAllowlistRequired,
        ),
        (
            "0.0.0.0:0",
            json!({"enabled": true, "publicUrl": "ws://relay.example/", "owners": ["a".repeat(64)]}),
            RoomsConfigError::InvalidPublicUrl,
        ),
        (
            "127.0.0.1:0",
            json!({"enabled": true, "publicUrl": "wss://relay.example/rooms"}),
            RoomsConfigError::InvalidPublicUrl,
        ),
        (
            "127.0.0.1:0",
            json!({"enabled": true, "owners": ["NOT-HEX"]}),
            RoomsConfigError::InvalidOwner,
        ),
        (
            "127.0.0.1:0",
            json!({"enabled": true, "limits": {"queuedPerRoom": 0}}),
            RoomsConfigError::InvalidLimits,
        ),
    ];
    for (address, rooms, expected) in cases {
        let root = tempfile::tempdir().unwrap();
        write_config(root.path(), rooms);
        let refused = start(server_config(root.path(), address), RoomPorts::default())
            .await
            .err()
            .expect("refused");
        assert!(
            matches!(refused, asrv_server::ServerError::Rooms(code) if code == expected),
            "{refused:?}"
        );
        let names: Vec<String> = read_files(root.path())
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert_eq!(names, ["config.json"]);
    }
    // A public wss audience with owners starts; the challenge names that audience.
    let root = tempfile::tempdir().unwrap();
    let owner = Identity::generate();
    write_config(
        root.path(),
        json!({"enabled": true, "publicUrl": "wss://relay.example/", "owners": [owner.fingerprint]}),
    );
    let running = start(
        server_config(root.path(), "127.0.0.1:0"),
        RoomPorts::default(),
    )
    .await
    .unwrap();
    let url = format!("ws://127.0.0.1:{}/", running.port());
    let room = create_epoch(&owner, &[&owner], None);
    let mut client = BrokerClient::connect(&url, &room.room, &[]).await.unwrap();
    assert_eq!(
        packet(&client.take("challenge").await)["broker"],
        "wss://relay.example/"
    );
    running.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unapproved_owners_consume_no_room_slots_and_offline_drop_frees_a_named_slot() {
    let owner = Identity::generate();
    let attacker = Identity::generate();
    let dir = tempfile::tempdir().unwrap();
    let options = || Options {
        owners: Some(vec![owner.fingerprint.clone()]),
        rooms_limit: Some(1),
        ..Options::default()
    };
    let mut server = setup(dir.path(), options()).await;
    for _ in 0..3 {
        let room = create_epoch(&attacker, &[&attacker], None);
        let mut client = BrokerClient::connect(&server.url, &room.room, &[])
            .await
            .unwrap();
        let challenge = client.take("challenge").await;
        client
            .send(create_auth(&challenge, &attacker, Some(&room.wire)))
            .await;
        let refused = packet(&client.take_either("error", "ready").await);
        assert_eq!(refused["type"], "error");
        assert_eq!(refused["code"], "owner_not_allowed");
        client.closed().await;
        assert_eq!(server.relay.stats().rooms, 0);
    }
    let room = create_epoch(&owner, &[&owner], None);
    let mut client = BrokerClient::connect(&server.url, &room.room, &[])
        .await
        .unwrap();
    client.authenticate(&owner, Some(&room.wire)).await;
    assert_eq!(server.relay.stats().rooms, 1);
    let busy = RoomsStore::open(dir.path(), BrokerLimits::default())
        .err()
        .expect("one process holds rooms.db");
    assert_eq!(busy.code, BrokerStoreCode::Busy);
    server.stop().await;
    let offline = RoomsStore::open(dir.path(), BrokerLimits::default()).unwrap();
    assert!(offline.drop_room(&room.room).unwrap());
    assert_eq!(offline.stats().unwrap().rooms, 0);
    offline.close().unwrap();
    let next = setup(dir.path(), options()).await;
    let fresh = create_epoch(&owner, &[&owner], None);
    let mut producer = BrokerClient::connect(&next.url, &fresh.room, &[])
        .await
        .unwrap();
    producer.authenticate(&owner, Some(&fresh.wire)).await;
    assert_eq!(next.relay.stats().rooms, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relay_advertises_ephemeral_only_to_opted_in_clients_and_preserves_legacy_ready_keys() {
    let f = fixture(Options::default()).await;
    for value in [None, Some("0"), Some("1"), Some("future-unknown")] {
        let headers: Vec<(&str, &str)> = value
            .map(|value| vec![("x-agent-hub-ephemeral", value)])
            .unwrap_or_default();
        let mut client = f.connect(&headers).await;
        let challenge = client.take("challenge").await;
        client.send(create_auth(&challenge, &f.guest, None)).await;
        client.take("roster").await;
        let ready = packet(&client.take("ready").await);
        let mut keys: Vec<&String> = ready.as_object().unwrap().keys().collect();
        keys.sort();
        let mut expected = vec!["digest", "epoch", "member", "room", "type", "v"];
        if value == Some("1") {
            expected.insert(1, "ephemeral");
        }
        assert_eq!(keys, expected);
        if value != Some("1") {
            assert_eq!(
                ready,
                json!({"v": 1, "type": "ready", "room": f.epoch.room, "member": f.guest.fingerprint, "epoch": f.epoch.epoch, "digest": f.epoch.digest})
            );
        }
        client
            .control(json!({"v": 1, "type": "roster_ready", "digest": ready["digest"]}))
            .await;
        client.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_broker_clients_keep_the_closed_queue_full_error_shape() {
    let mut f = fixture(Options {
        queued_per_room: Some(1),
        ..Options::default()
    })
    .await;
    f.owner_client
        .send(chat(
            &f.epoch,
            &f.owner,
            &f.guest.fingerprint,
            "one",
            &f.seq,
        ))
        .await;
    f.owner_client.take("stored").await;
    f.owner_client
        .send(chat(
            &f.epoch,
            &f.owner,
            &f.guest.fingerprint,
            "two",
            &f.seq,
        ))
        .await;
    let refusal = packet(&f.owner_client.take("error").await);
    assert_eq!(
        refusal,
        json!({"v": 1, "type": "error", "code": "queue_full"})
    );
    assert!(f.owner_client.is_open());
}

async fn ephemeral_guest(f: &mut Fixture) -> (BrokerClient, Sequence) {
    let mut guest = f.connect(&[("x-agent-hub-ephemeral", "1")]).await;
    guest.authenticate(&f.guest, None).await;
    let sequence = Sequence::default();
    // A signed guest probe after roster_ready proves the socket is ready.
    guest
        .send(chat(
            &f.epoch,
            &f.guest,
            &f.owner.fingerprint,
            "ready probe",
            &sequence,
        ))
        .await;
    let probe = packet(&guest.take("stored").await);
    f.owner_client.take("frame").await;
    f.owner_client.ack(probe["digest"].as_str().unwrap()).await;
    (guest, sequence)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replaced_ephemeral_frames_keep_a_slow_recipients_one_packet_slot_until_its_ack() {
    let mut f = fixture(Options::default()).await;
    let (mut guest, guest_seq) = ephemeral_guest(&mut f).await;
    let first = presence(&f.epoch, &f.owner, &f.guest.fingerprint, &f.seq);
    f.owner_client.send(first.clone()).await;
    let first_stored = packet(&f.owner_client.take("stored").await);
    assert_eq!(guest.take("frame").await, first);
    let mut latest = first;
    let mut latest_digest = String::new();
    for _ in 0..12 {
        latest = presence(&f.epoch, &f.owner, &f.guest.fingerprint, &f.seq);
        f.owner_client.send(latest.clone()).await;
        latest_digest = packet(&f.owner_client.take("stored").await)["digest"]
            .as_str()
            .unwrap()
            .to_owned();
    }
    let message = chat(
        &f.epoch,
        &f.owner,
        &f.guest.fingerprint,
        "chat after presence",
        &f.seq,
    );
    f.owner_client.send(message.clone()).await;
    let chat_stored = packet(&f.owner_client.take("stored").await);
    // This same-socket response follows all prior relay sends to the guest.
    guest
        .send(chat(
            &f.epoch,
            &f.guest,
            &f.owner.fingerprint,
            "delivery barrier",
            &guest_seq,
        ))
        .await;
    let barrier = packet(&guest.take("stored").await);
    assert_eq!(guest.frames(), 0);
    assert!(guest.is_open());
    guest.ack(first_stored["digest"].as_str().unwrap()).await;
    assert_eq!(guest.take("frame").await, latest);
    guest.ack(&latest_digest).await;
    assert_eq!(guest.take("frame").await, message);
    guest.ack(chat_stored["digest"].as_str().unwrap()).await;
    f.owner_client.take("frame").await;
    f.owner_client
        .ack(barrier["digest"].as_str().unwrap())
        .await;
    assert_eq!(f.queued(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_unacknowledged_ephemeral_slot_expires_at_its_original_queue_deadline() {
    let now = Arc::new(AtomicU64::new(1_000));
    let clock = Arc::clone(&now);
    let mut f = fixture(Options {
        queue_ttl_ms: Some(500),
        ports: RoomPorts {
            clock: Some(Arc::new(move || clock.load(Ordering::SeqCst))),
            ..RoomPorts::default()
        },
        ..Options::default()
    })
    .await;
    let (mut guest, guest_seq) = ephemeral_guest(&mut f).await;
    let first = presence(&f.epoch, &f.owner, &f.guest.fingerprint, &f.seq);
    f.owner_client.send(first.clone()).await;
    f.owner_client.take("stored").await;
    // No ACK: this slot's original deadline is 1_500.
    assert_eq!(guest.take("frame").await, first);
    now.store(1_200, Ordering::SeqCst);
    let latest = presence(&f.epoch, &f.owner, &f.guest.fingerprint, &f.seq);
    f.owner_client.send(latest.clone()).await;
    let latest_stored = packet(&f.owner_client.take("stored").await);
    now.store(1_300, Ordering::SeqCst);
    let message = chat(
        &f.epoch,
        &f.owner,
        &f.guest.fingerprint,
        "queued chat",
        &f.seq,
    );
    f.owner_client.send(message.clone()).await;
    let chat_stored = packet(&f.owner_client.take("stored").await);
    now.store(1_499, Ordering::SeqCst);
    f.server.relay.sweep();
    guest
        .send(chat(
            &f.epoch,
            &f.guest,
            &f.owner.fingerprint,
            "signed barrier",
            &guest_seq,
        ))
        .await;
    let stored = packet(&guest.take("stored").await);
    f.owner_client.take("frame").await;
    f.owner_client.ack(stored["digest"].as_str().unwrap()).await;
    assert_eq!(guest.frames(), 0);
    assert_eq!(f.queued(), 2);
    now.store(1_500, Ordering::SeqCst);
    f.server.relay.sweep();
    assert_eq!(guest.take("frame").await, latest);
    // Slot expiry never evicts the retained replacement or chat.
    assert_eq!(f.queued(), 2);
    guest.ack(latest_stored["digest"].as_str().unwrap()).await;
    assert_eq!(guest.take("frame").await, message);
    guest.ack(chat_stored["digest"].as_str().unwrap()).await;
    assert_eq!(f.queued(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ephemeral_presence_is_withheld_from_legacy_members_while_their_chat_remains_usable() {
    let f = fixture(Options::default()).await;
    let mut producer = f.connect(&[("x-agent-hub-ephemeral", "1")]).await;
    producer.authenticate(&f.owner, None).await;
    let mut legacy = f.connect(&[]).await;
    legacy.authenticate(&f.guest, None).await;
    let request = chat(
        &f.epoch,
        &f.guest,
        &f.owner.fingerprint,
        "presence request",
        &Sequence::default(),
    );
    legacy.send(request.clone()).await;
    let probe = packet(&legacy.take("stored").await);
    assert_eq!(producer.take("frame").await, request);
    producer.ack(probe["digest"].as_str().unwrap()).await;
    producer
        .send(presence(&f.epoch, &f.owner, &f.guest.fingerprint, &f.seq))
        .await;
    producer.take("stored").await;
    let message = chat(
        &f.epoch,
        &f.owner,
        &f.guest.fingerprint,
        "legacy member chat",
        &f.seq,
    );
    producer.send(message.clone()).await;
    let stored = packet(&producer.take("stored").await);
    assert_eq!(legacy.take("frame").await, message);
    legacy.ack(stored["digest"].as_str().unwrap()).await;
    assert!(legacy.is_open());
    assert_eq!(f.queued(), 0);
}

async fn ready_client(
    url: &str,
    epoch: &Epoch,
    identity: &Identity,
    codecs: bool,
    initial: Option<&[u8]>,
) -> (BrokerClient, Value) {
    let mut headers = vec![("x-agent-hub-ephemeral", "1")];
    if codecs {
        headers.push(("x-agent-hub-codecs", "1"));
    }
    let mut client = BrokerClient::connect(url, &epoch.room, &headers)
        .await
        .unwrap();
    let challenge = client.take("challenge").await;
    client
        .send(create_auth(&challenge, identity, initial))
        .await;
    client.take("roster").await;
    let ready = packet(&client.take("ready").await);
    client.order.lock().unwrap().clear();
    client
        .control(json!({"v": 1, "type": "roster_ready", "digest": ready["digest"]}))
        .await;
    (client, ready)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codec_presence_adds_an_ignored_codec_header_without_changing_the_legacy_opt_in() {
    let owner = Identity::generate();
    let legacy = Identity::generate();
    let upgraded = Identity::generate();
    let epoch = create_epoch(&owner, &[&owner, &legacy, &upgraded], None);
    let dir = tempfile::tempdir().unwrap();
    let server = setup(dir.path(), Options::default()).await;
    let (mut sender, sender_ready) =
        ready_client(&server.url, &epoch, &owner, true, Some(&epoch.wire)).await;
    let (mut old, old_ready) = ready_client(&server.url, &epoch, &legacy, false, None).await;
    let (mut current, current_ready) =
        ready_client(&server.url, &epoch, &upgraded, true, None).await;
    let base = json!({"v": 1, "type": "ready", "room": epoch.room, "epoch": epoch.epoch, "digest": epoch.digest});
    let mut expected = base.clone();
    expected["member"] = legacy.fingerprint.clone().into();
    expected["ephemeral"] = true.into();
    assert_eq!(old_ready, expected);
    let session = current_ready["codecSession"].as_str().unwrap();
    assert_eq!(session.len(), 43);
    let mut expected = base;
    expected["member"] = upgraded.fingerprint.clone().into();
    expected["ephemeral"] = true.into();
    expected["codecFeatures"] = true.into();
    expected["codecSession"] = session.into();
    assert_eq!(current_ready, expected);
    let seq = Sequence::default();
    let recipients = [legacy.fingerprint.as_str(), upgraded.fingerprint.as_str()];
    let legacy_presence = seal(&epoch, &owner, &recipients, "presence", &seq, true, false);
    sender.send(legacy_presence.clone()).await;
    let first = packet(&sender.take("stored").await);
    let first = first["digest"].as_str().unwrap();
    assert_eq!(old.take("frame").await, legacy_presence);
    assert_eq!(current.take("frame").await, legacy_presence);
    old.ack(first).await;
    current.ack(first).await;
    assert!(sender_ready["codecSession"].is_string());
    let codec_presence = seal(
        &epoch,
        &owner,
        &recipients,
        "codec presence",
        &seq,
        true,
        true,
    );
    sender.send(codec_presence.clone()).await;
    let advertised = packet(&sender.take("stored").await);
    assert_eq!(current.take("frame").await, codec_presence);
    current.ack(advertised["digest"].as_str().unwrap()).await;
    // A durable FIFO barrier proves the legacy recipient had no feature frame waiting.
    let message = seal(
        &epoch,
        &owner,
        &recipients,
        "legacy chat barrier",
        &seq,
        false,
        false,
    );
    sender.send(message.clone()).await;
    let stored = packet(&sender.take("stored").await);
    let stored = stored["digest"].as_str().unwrap();
    assert_eq!(old.take("frame").await, message);
    assert_eq!(current.take("frame").await, message);
    old.ack(stored).await;
    current.ack(stored).await;
    old.drain();
    assert!(
        old.packets
            .iter()
            .all(|wire| packet(wire).get("codecFeatures").is_none())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codec_session_inventory_precedes_queued_frames_and_replacement_invalidates_only_its_own() {
    let mut f = fixture(Options::default()).await;
    let url = f.server.url.clone();
    let (mut owner, owner_ready) = ready_client(&url, &f.epoch, &f.owner, true, None).await;
    let absent = json!({"member": f.guest.fingerprint, "session": null, "supported": false});
    let codec = |peers: Value| json!({"v": 1, "type": "codec_peers", "digest": f.epoch.digest, "peers": peers});
    assert_eq!(
        packet(&owner.take("codec_peers").await),
        codec(json!([absent]))
    );
    let (mut legacy, _) = ready_client(&url, &f.epoch, &f.guest, false, None).await;
    assert_eq!(
        packet(&owner.take("codec_peers").await),
        codec(json!([absent]))
    );
    let legacy_ready = packet(&owner.take("codec_peers").await);
    let legacy_peer = &legacy_ready["peers"][0];
    assert_eq!(legacy_peer["member"], f.guest.fingerprint);
    assert_eq!(legacy_peer["supported"], false);
    assert_eq!(legacy_peer["session"].as_str().unwrap().len(), 43);
    let message = chat(
        &f.epoch,
        &f.owner,
        &f.guest.fingerprint,
        "inventory must precede queued frame",
        &f.seq,
    );
    owner.send(message.clone()).await;
    owner.take("stored").await;
    // Keep its durable ACK pending across replacement.
    legacy.take("frame").await;
    let (mut replacement, replacement_ready) =
        ready_client(&url, &f.epoch, &f.guest, true, None).await;
    // The old close and the replacement's pending state coalesce into one invalidation.
    assert_eq!(
        packet(&owner.take("codec_peers").await),
        codec(json!([absent]))
    );
    assert_eq!(
        packet(&owner.take("codec_peers").await),
        codec(
            json!([{"member": f.guest.fingerprint, "session": replacement_ready["codecSession"], "supported": true}])
        )
    );
    assert_ne!(replacement_ready["codecSession"], legacy_peer["session"]);
    let inventory = packet(&replacement.take("codec_peers").await);
    assert_eq!(
        inventory,
        codec(
            json!([{"member": f.owner.fingerprint, "session": owner_ready["codecSession"], "supported": true}])
        )
    );
    assert_eq!(replacement.take("frame").await, message);
    {
        let order = replacement.order.lock().unwrap();
        let inventory_at = order.iter().position(|kind| kind == "codec_peers").unwrap();
        let frame_at = order.iter().position(|kind| kind == "frame").unwrap();
        assert!(inventory_at < frame_at);
    }
    assert_eq!(legacy.closed().await, 4403);
    // The old socket's later close cannot remove or invalidate its replacement.
    replacement.ack(&digest(&message)).await;
    // The fixture's first owner socket was replaced by `owner`; two members remain.
    f.owner_client.closed().await;
    assert_eq!(f.server.relay.stats().authenticated, 2);
    owner.drain();
    assert!(
        owner
            .packets
            .iter()
            .all(|wire| packet(wire)["type"] != "codec_peers")
    );
    replacement.close().await;
    assert_eq!(
        packet(&owner.take("codec_peers").await),
        codec(json!([absent]))
    );
    f.server.stop().await;
}

// Store scenarios from test/broker-ephemeral-732.test.ts, against the T3b-1 rooms store.

struct StoreFixture {
    owner: Identity,
    online: Identity,
    offline: Identity,
    epoch: Epoch,
    roster: asrv_storage::sqlite::rooms::VerifiedPublicRoster,
    dir: tempfile::TempDir,
    store: Option<RoomsStore>,
    seq: Sequence,
}

impl StoreFixture {
    fn new() -> Self {
        let owner = Identity::generate();
        let online = Identity::generate();
        let offline = Identity::generate();
        let epoch = create_epoch(&owner, &[&owner, &online, &offline], None);
        let roster = verify_public_roster(
            &epoch.wire,
            &OwnerPin {
                room: epoch.room.clone(),
                owner: owner.fingerprint.clone(),
                min_epoch: "0".into(),
                digest: None,
            },
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let store = RoomsStore::open(
            dir.path(),
            BrokerLimits {
                queued_per_room: 2,
                queued_global: 2,
                ..BrokerLimits::default()
            },
        )
        .unwrap();
        store.install(&roster, &owner.fingerprint).unwrap();
        Self {
            owner,
            online,
            offline,
            epoch,
            roster,
            dir,
            store: Some(store),
            seq: Sequence::default(),
        }
    }

    fn store(&self) -> &RoomsStore {
        self.store.as_ref().unwrap()
    }

    fn frame(
        &self,
        ephemeral: bool,
        codec: bool,
    ) -> asrv_storage::sqlite::rooms::VerifiedPublicFrame {
        let wire = seal(
            &self.epoch,
            &self.owner,
            &[&self.online.fingerprint, &self.offline.fingerprint],
            "presence-or-chat",
            &self.seq,
            ephemeral,
            codec,
        );
        verify_public_frame(&wire, &self.roster).unwrap()
    }

    fn next(&self, member: &Identity) -> Option<String> {
        self.store()
            .next(&self.epoch.room, &member.fingerprint)
            .unwrap()
            .map(|frame| frame.digest)
    }
}

#[test]
fn ephemeral_frames_replace_one_sender_exclude_offline_recipients_and_share_caps() {
    let f = StoreFixture::new();
    let owner = f.owner.fingerprint.clone();
    let online = [f.online.fingerprint.clone()];
    let message = f.frame(false, false);
    f.store().enqueue(&message, &owner, &[]).unwrap();
    let mut latest = f.frame(true, false);
    f.store().enqueue(&latest, &owner, &online).unwrap();
    for _ in 0..1000 {
        latest = f.frame(true, false);
        f.store().enqueue(&latest, &owner, &online).unwrap();
    }
    assert_eq!(f.store().stats().unwrap().queued_frames, 2);
    assert_eq!(f.next(&f.offline).as_deref(), Some(message.digest()));
    f.store()
        .ack(&f.epoch.room, &f.online.fingerprint, message.digest())
        .unwrap();
    f.store()
        .ack(&f.epoch.room, &f.offline.fingerprint, message.digest())
        .unwrap();
    assert_eq!(f.next(&f.offline), None);
    assert_eq!(f.next(&f.online).as_deref(), Some(latest.digest()));
    assert!(
        f.store()
            .enqueue(&latest, &owner, &online)
            .unwrap()
            .duplicate
    );
    f.store()
        .disconnect(&f.epoch.room, &f.online.fingerprint)
        .unwrap();
    assert_eq!(f.store().stats().unwrap().queued_frames, 0);
    let no_recipient = f.frame(true, false);
    f.store().enqueue(&no_recipient, &owner, &[]).unwrap();
    assert_eq!(f.store().stats().unwrap().queued_frames, 0);
    assert!(
        f.store()
            .enqueue(&no_recipient, &owner, &[])
            .unwrap()
            .duplicate
    );
}

#[test]
fn store_reopen_discards_ephemeral_recipients_but_preserves_durable_traffic_and_floors() {
    let mut f = StoreFixture::new();
    let owner = f.owner.fingerprint.clone();
    let online = [f.online.fingerprint.clone()];
    let message = f.frame(false, false);
    let ephemeral = f.frame(true, false);
    f.store().enqueue(&message, &owner, &[]).unwrap();
    f.store().enqueue(&ephemeral, &owner, &online).unwrap();
    f.store.take().unwrap().close().unwrap();
    f.store = Some(RoomsStore::open(f.dir.path(), BrokerLimits::default()).unwrap());
    assert_eq!(f.store().stats().unwrap().queued_frames, 1);
    assert_eq!(f.next(&f.online).as_deref(), Some(message.digest()));
    assert!(
        f.store()
            .enqueue(&ephemeral, &owner, &online)
            .unwrap()
            .duplicate
    );
    assert_eq!(f.store().stats().unwrap().queued_frames, 1);
}

#[test]
fn codec_advertisements_coalesce_separately_from_an_undelivered_legacy_presence_snapshot() {
    let f = StoreFixture::new();
    let owner = f.owner.fingerprint.clone();
    let online = [f.online.fingerprint.clone()];
    let legacy = f.frame(true, false);
    let first_codec = f.frame(true, true);
    f.store().enqueue(&legacy, &owner, &online).unwrap();
    f.store().enqueue(&first_codec, &owner, &online).unwrap();
    assert_eq!(f.store().stats().unwrap().queued_frames, 2);
    assert_eq!(f.next(&f.online).as_deref(), Some(legacy.digest()));
    let codec = f.frame(true, true);
    f.store().enqueue(&codec, &owner, &online).unwrap();
    assert_eq!(f.store().stats().unwrap().queued_frames, 2);
    assert_eq!(f.next(&f.online).as_deref(), Some(legacy.digest()));
    let newer_legacy = f.frame(true, false);
    f.store().enqueue(&newer_legacy, &owner, &online).unwrap();
    assert_eq!(f.store().stats().unwrap().queued_frames, 2);
    assert_eq!(f.next(&f.online).as_deref(), Some(codec.digest()));
    f.store()
        .ack(&f.epoch.room, &f.online.fingerprint, codec.digest())
        .unwrap();
    assert_eq!(f.next(&f.online).as_deref(), Some(newer_legacy.digest()));
    f.store()
        .disconnect(&f.epoch.room, &f.online.fingerprint)
        .unwrap();
    assert_eq!(f.store().stats().unwrap().queued_frames, 0);
}
