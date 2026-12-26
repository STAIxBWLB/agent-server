use std::{
    fs::{File, OpenOptions},
    future::Future,
    io,
    net::SocketAddr,
    ops::{Deref, DerefMut},
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

#[cfg(test)]
use asrv_storage::SqliteStorageBackend;
use asrv_storage::{EMBED_BATCH, JobErrorClass, StorageBackend};
use axum::{
    Json, Router,
    body::Body,
    extract::{
        ConnectInfo, DefaultBodyLimit, FromRequestParts, Path, Request, State, WebSocketUpgrade,
        connect_info::Connected,
    },
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    serve::{IncomingStream, Listener},
};
use serde_json::json;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedRwLockWriteGuard, OwnedSemaphorePermit, RwLock, Semaphore},
    time::{MissedTickBehavior, Sleep, sleep},
};

use crate::{
    ServerConfig, ServerError,
    access_jwt::AccessVerifier,
    auth::{Authenticated, Principal},
    broker::{
        blind_room::{RoomPorts, RoomRelay, RoomsConfig, valid_room_id},
        protocol::{BROKER_CODEC_FEATURES_OPT_IN, BROKER_CONTROL_LIMIT},
    },
    enrichment::amem_hygiene::HygieneStatus,
    log, read_token,
};

const MAX_CONNECTIONS: usize = 128;
const CONNECTION_LIFETIME: Duration = Duration::from_secs(30);
const MAX_REQUESTS: usize = 16;
// A primary and batch request can each take up to 30 seconds.
const JOB_LEASE: Duration = Duration::from_secs(75);

pub(crate) struct AppState {
    pub(crate) data_dir: PathBuf,
    pub(crate) load_embedding_config:
        fn(
            &std::path::Path,
        ) -> Result<asrv_providers::EmbeddingConfig, asrv_providers::ProviderError>,
    // Readers may dispatch provider requests; destructive writes wait for those readers.
    pub(crate) screen_policy: Arc<RwLock<asrv_index::ScreenPolicy>>,
    pub(crate) storage: Arc<dyn StorageBackend>,
    pub(crate) storage_driver: crate::storage_config::StorageDriver,
    pub(crate) hygiene_status: Arc<RwLock<HygieneStatus>>,
    access: Option<Arc<AccessVerifier>>,
    started: Instant,
}

pub async fn serve(config: ServerConfig) -> Result<(), ServerError> {
    let running = start(config, RoomPorts::default()).await?;
    running.run_until(shutdown_signal()).await
}

/// A started server: the bound port, the optional room relay and its shutdown trigger.
pub struct Running {
    port: u16,
    rooms: Option<Arc<RoomRelay>>,
    shutdown: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), ServerError>>,
}

impl Running {
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The room relay, present only while `rooms.enabled` is true.
    pub fn rooms(&self) -> Option<&Arc<RoomRelay>> {
        self.rooms.as_ref()
    }

    /// Stops the relay and the server, then waits for the embedded worker and storage.
    pub async fn stop(self) -> Result<(), ServerError> {
        if let Some(rooms) = &self.rooms {
            rooms.stop();
        }
        let _ = self.shutdown.send(());
        self.task.await.map_err(|_| ServerError::Listen)?
    }

    async fn run_until(mut self, signal: impl Future<Output = ()>) -> Result<(), ServerError> {
        tokio::select! {
            () = signal => self.stop().await,
            finished = &mut self.task => {
                if let Some(rooms) = &self.rooms {
                    rooms.stop();
                }
                finished.map_err(|_| ServerError::Listen)?
            }
        }
    }
}

/// Binds the listener and serves until [`Running::stop`]. `ports` are trusted host and test
/// seams for the room relay and are never read from configuration.
pub async fn start(config: ServerConfig, ports: RoomPorts) -> Result<Running, ServerError> {
    let rooms_config = RoomsConfig::load(&config.data_dir.join("config.json"))
        .and_then(|rooms| rooms.validate(config.address))
        .map_err(ServerError::Rooms)?;
    let bearer = Principal::load(&config.data_dir)?;
    if let Some(path) = config.token_file {
        let principal = bearer.as_ref().ok_or(ServerError::PrincipalMissing)?;
        let token = read_token(&path)?;
        if principal.authenticate(&token).is_none() {
            return Err(ServerError::TokenMismatch);
        }
    }
    let access = AccessVerifier::from_env().await?.map(Arc::new);
    let screen_policy = crate::ingest::load_screen_policy(&config.data_dir.join("config.json"))
        .map_err(ServerError::ScreenPolicy)?;
    if !config.address.ip().is_loopback()
        && !bearer.as_ref().is_some_and(Principal::has_keys)
        && access.is_none()
    {
        return Err(ServerError::AuthenticationRequired);
    }

    let (storage, storage_driver) = open_worker_storage(config.data_dir.clone()).await?;
    let tcp = match TcpListener::bind(config.address).await {
        Ok(tcp) => tcp,
        Err(_) => {
            let _ = tokio::task::spawn_blocking(move || drop(storage)).await;
            return Err(ServerError::Listen);
        }
    };
    let bound = tcp.local_addr().unwrap_or(config.address);
    // Report the bound port, which differs from the configured one for --port 0.
    let port = bound.port();
    let rooms = match rooms_config {
        None => None,
        Some(settings) => {
            match open_rooms(&storage, &config.data_dir, settings, bound, ports).await {
                Ok(relay) => Some(relay),
                Err(error) => {
                    let _ = tokio::task::spawn_blocking(move || drop(storage)).await;
                    return Err(error);
                }
            }
        }
    };
    let listener = BoundedListener {
        tcp,
        slots: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
        lifetime: CONNECTION_LIFETIME,
    };
    let screen_policy = Arc::new(RwLock::new(screen_policy));
    log::emit(
        log::Level::Info,
        "server.start",
        &[
            ("port", port.into()),
            ("storage", storage_driver.as_str().into()),
            ("worker", (!config.no_worker).into()),
            ("rooms", rooms.is_some().into()),
        ],
    );
    let hygiene_status = Arc::new(RwLock::new(HygieneStatus::Disabled));
    let worker = (!config.no_worker).then(|| {
        EmbeddedWorker::spawn(
            Arc::clone(&storage),
            config.data_dir.clone(),
            Arc::clone(&screen_policy),
            Arc::clone(&hygiene_status),
        )
    });
    let mut app = router(AppState {
        data_dir: config.data_dir,
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy,
        storage: Arc::clone(&storage),
        storage_driver,
        hygiene_status,
        access: access.clone(),
        started: Instant::now(),
    });
    let sweeper = rooms.as_ref().map(|relay| {
        app = app.clone().merge(rooms_router(Arc::clone(relay), access));
        relay.spawn_sweeper()
    });
    let (shutdown, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let result = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<ConnectionLifetime>(),
        )
        .with_graceful_shutdown(async move {
            let _ = stopped.await;
        })
        .await
        .map_err(|_| ServerError::Listen);
        if let Some(sweeper) = sweeper {
            sweeper.abort();
        }
        if let Some(worker) = worker {
            worker.stop(EMBEDDED_WORKER_GRACE).await;
        }
        // The synchronous PostgreSQL client owns a runtime and closes on a blocking thread.
        let _ = tokio::task::spawn_blocking(move || drop(storage)).await;
        log::emit(
            if result.is_ok() {
                log::Level::Info
            } else {
                log::Level::Error
            },
            "server.stop",
            &[("clean", result.is_ok().into())],
        );
        result
    });
    Ok(Running {
        port,
        rooms,
        shutdown,
        task,
    })
}

/// Opens the relay store. A marker in server storage (either driver) records that this
/// deployment created `rooms.db`, so a restore that omitted it refuses to start instead of
/// silently forgetting owner and epoch pins. `rooms.initialize` overrides that once.
async fn open_rooms(
    storage: &Arc<dyn StorageBackend>,
    data_dir: &std::path::Path,
    settings: crate::broker::blind_room::RoomsSettings,
    bound: SocketAddr,
    ports: RoomPorts,
) -> Result<Arc<RoomRelay>, ServerError> {
    let marker = Arc::clone(storage);
    let marked = tokio::task::spawn_blocking(move || marker.room_store_marked())
        .await
        .map_err(|_| ServerError::Storage)?
        .map_err(|_| ServerError::Storage)?;
    if marked && !settings.initialize && !data_dir.join("rooms.db").exists() {
        return Err(ServerError::RoomsStateMissing);
    }
    if settings.initialize && data_dir.join("rooms.db").exists() {
        // A left-over override would disable the guard on every later start.
        log::emit(
            log::Level::Warn,
            "rooms.initialize_set",
            &[(
                "next",
                "Remove rooms.initialize from config.json; rooms.db already exists.".into(),
            )],
        );
    }
    let relay =
        RoomRelay::open(data_dir, settings, bound, ports).map_err(|_| ServerError::RoomsStore)?;
    if !marked {
        let now = crate::unix_seconds()?;
        let marker = Arc::clone(storage);
        let written = tokio::task::spawn_blocking(move || marker.mark_room_store(now)).await;
        if !matches!(written, Ok(Ok(()))) {
            relay.stop();
            return Err(ServerError::Storage);
        }
    }
    Ok(relay)
}

#[derive(Clone)]
struct RoomsRoute {
    relay: Arc<RoomRelay>,
    access: Option<Arc<AccessVerifier>>,
}

/// `/v1/rooms/<room>`: the only non-health route without bearer auth. It accepts only the
/// broker v1 protocol over a binary WebSocket, authenticated by challenge and signed roster.
fn rooms_router(relay: Arc<RoomRelay>, access: Option<Arc<AccessVerifier>>) -> Router {
    Router::new()
        .route("/v1/rooms/{room}", get(room_upgrade))
        .route("/health", get(room_health))
        // Bun's reference broker caps request bodies at 8 KiB.
        .layer(DefaultBodyLimit::max(8192))
        .with_state(RoomsRoute { relay, access })
}

/// `GET /health` at the root audience, as the pinned broker serves it: hubs probe
/// `rooms.publicUrl` + `health`. `/v1/health` keeps its own semantics.
async fn room_health(parts: axum::http::request::Parts) -> Response {
    if parts.headers.contains_key(header::ORIGIN) {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }
    if parts.uri.query().is_some() {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    Json(json!({"v": 1, "status": "ok"})).into_response()
}

async fn room_upgrade(
    State(route): State<RoomsRoute>,
    Path(room): Path<String>,
    mut parts: axum::http::request::Parts,
) -> Response {
    // Browser origins never reach roster admission.
    if parts.headers.contains_key(header::ORIGIN) {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }
    if parts.uri.query().is_some() || route.relay.is_stopping() {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    if !valid_room_id(&room) {
        return (StatusCode::BAD_REQUEST, "invalid request").into_response();
    }
    // Cloudflare Access still applies at this origin when it is configured.
    if let Some(verifier) = &route.access {
        let mut claims = parts.headers.get_all("cf-access-jwt-assertion").iter();
        let verified = match (claims.next(), claims.next()) {
            (Some(assertion), None) => match assertion.to_str() {
                Ok(token) => verifier.verifies(token).await,
                Err(_) => false,
            },
            _ => false,
        };
        if !verified {
            return (StatusCode::FORBIDDEN, "forbidden").into_response();
        }
    }
    if let Some(response) = route.relay.admit() {
        return response;
    }
    let ephemeral = parts
        .headers
        .get("x-agent-hub-ephemeral")
        .is_some_and(|value| value.as_bytes() == b"1");
    let codecs = parts
        .headers
        .get("x-agent-hub-codecs")
        .is_some_and(|value| value.as_bytes() == BROKER_CODEC_FEATURES_OPT_IN.as_bytes());
    let upgrade = match WebSocketUpgrade::from_request_parts(&mut parts, &route).await {
        Ok(upgrade) => upgrade,
        Err(_) => return (StatusCode::BAD_REQUEST, "websocket required").into_response(),
    };
    // Room sockets outlive the HTTP connection deadline; liveness is the relay's ping and
    // idle timeout instead.
    if let Some(ConnectInfo(lifetime)) = parts.extensions.get::<ConnectInfo<ConnectionLifetime>>() {
        lifetime.release();
    }
    let relay = route.relay;
    upgrade
        .max_message_size(BROKER_CONTROL_LIMIT)
        .max_frame_size(BROKER_CONTROL_LIMIT)
        .on_upgrade(move |socket| relay.run_socket(socket, room, ephemeral, codecs))
}

/// How long `serve` waits for the embedded worker to finish its job after shutdown.
const EMBEDDED_WORKER_GRACE: Duration = Duration::from_secs(10);

/// The worker `serve` runs beside the API, stopped through the same path as `asrv worker`.
struct EmbeddedWorker {
    stop: tokio::sync::oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<()>,
}

impl EmbeddedWorker {
    fn spawn(
        storage: Arc<dyn StorageBackend>,
        data_dir: PathBuf,
        policy: Arc<RwLock<asrv_index::ScreenPolicy>>,
        hygiene_status: Arc<RwLock<HygieneStatus>>,
    ) -> Self {
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(log::inherit(work_loop(
            storage,
            data_dir,
            policy,
            hygiene_status,
            async move {
                let _ = stopped.await;
            },
        )));
        Self { stop, handle }
    }

    /// Signal shutdown and wait for the loop to log `worker.stop`, aborting after `grace`.
    async fn stop(self, grace: Duration) {
        let _ = self.stop.send(());
        let mut handle = self.handle;
        if tokio::time::timeout(grace, &mut handle).await.is_err() {
            handle.abort();
            // The worker may have completed normally just as the timeout fired.
            if handle.await.is_err_and(|error| error.is_cancelled()) {
                log::emit(log::Level::Warn, "worker.stop", &[("forced", true.into())]);
            }
        }
    }
}

pub async fn worker(data_dir: PathBuf) -> Result<(), ServerError> {
    let policy = crate::ingest::load_screen_policy(&data_dir.join("config.json"))
        .map_err(ServerError::ScreenPolicy)?;
    let (storage, _) = open_worker_storage(data_dir.clone()).await?;
    work_loop(
        Arc::clone(&storage),
        data_dir,
        Arc::new(RwLock::new(policy)),
        Arc::new(RwLock::new(HygieneStatus::Disabled)),
        shutdown_signal(),
    )
    .await;
    let _ = tokio::task::spawn_blocking(move || drop(storage)).await;
    Ok(())
}

async fn open_worker_storage(
    data_dir: PathBuf,
) -> Result<
    (
        Arc<dyn StorageBackend>,
        crate::storage_config::StorageDriver,
    ),
    ServerError,
> {
    let (storage, storage_driver) =
        tokio::task::spawn_blocking(move || crate::storage_config::open(&data_dir))
            .await
            .map_err(|_| ServerError::Storage)??;
    let normalized = Arc::clone(&storage);
    let normalized =
        tokio::task::spawn_blocking(move || normalized.normalize_retry_budgets()).await;
    if !matches!(normalized, Ok(Ok(_))) {
        let _ = tokio::task::spawn_blocking(move || drop(storage)).await;
        return Err(ServerError::Storage);
    }
    Ok((storage, storage_driver))
}

// Keep this file in place so API writes and worker dispatch lock the same inode.
async fn dispatch_lock(data_dir: PathBuf, shared: bool) -> io::Result<File> {
    tokio::task::spawn_blocking(move || {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(data_dir.join("dispatch.lock"))?;
        if shared {
            file.lock_shared()?;
        } else {
            file.lock()?;
        }
        Ok(file)
    })
    .await
    .map_err(io::Error::other)?
}

pub(crate) struct ScreenPolicyWrite {
    policy: OwnedRwLockWriteGuard<asrv_index::ScreenPolicy>,
    _dispatch: File,
}

impl Deref for ScreenPolicyWrite {
    type Target = asrv_index::ScreenPolicy;

    fn deref(&self) -> &Self::Target {
        &self.policy
    }
}

impl DerefMut for ScreenPolicyWrite {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.policy
    }
}

impl AppState {
    pub(crate) async fn write_screen_policy(&self) -> io::Result<ScreenPolicyWrite> {
        let policy = Arc::clone(&self.screen_policy).write_owned().await;
        let dispatch = dispatch_lock(self.data_dir.clone(), false).await?;
        Ok(ScreenPolicyWrite {
            policy,
            _dispatch: dispatch,
        })
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    if let Ok(mut terminate) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn router(state: AppState) -> Router {
    let state = Arc::new(state);
    let tools_api = Router::new()
        .route("/v1/proposals", get(crate::proposals_routes::list))
        .route(
            "/v1/proposals/{id}/ack",
            post(crate::proposals_routes::ack).layer(DefaultBodyLimit::max(4096)),
        )
        .route("/v1/lineage", get(crate::lineage::get_lineage))
        .route(
            "/v1/insights/skill-candidates",
            get(crate::skill_candidate_routes::list),
        )
        .route(
            "/v1/insights/skill-candidates/{id}",
            post(crate::skill_candidate_routes::decide).layer(DefaultBodyLimit::max(4096)),
        )
        .route(
            "/v1/search",
            post(crate::search::search).layer(DefaultBodyLimit::max(8192)),
        )
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_auth,
        ))
        .route("/v1/status", get(status));
    let tool_dispatch: Router = tools_api.clone().with_state(Arc::clone(&state));
    let protected = Router::new()
        .route(
            "/v1/mcp",
            post(crate::mcp::http)
                .layer::<_, std::convert::Infallible>(DefaultBodyLimit::max(
                    crate::mcp::MAX_MESSAGE,
                ))
                .layer(axum::Extension(tool_dispatch)),
        )
        .route(
            "/v1/ingest/amem/capture",
            post(crate::ingest::capture::ingest).layer(DefaultBodyLimit::max(
                asrv_storage::MAX_CAPTURE_BYTES + 1024,
            )),
        )
        .route(
            "/v1/ingest/amem",
            post(crate::ingest::ingest_amem)
                .layer(DefaultBodyLimit::max(crate::ingest::MAX_INGEST_BYTES)),
        )
        .route(
            "/v1/vaults/takeover",
            post(crate::vault::takeover).layer(DefaultBodyLimit::max(4096)),
        )
        .route(
            "/v1/ingest/vmem",
            post(crate::ingest::ingest_vmem)
                .layer(DefaultBodyLimit::max(crate::ingest::MAX_INGEST_BYTES)),
        )
        .route(
            "/v1/index/items",
            delete(crate::index_maintenance::delete_indexed).layer(DefaultBodyLimit::max(4096)),
        )
        .route(
            "/v1/index/rescreen",
            post(crate::index_maintenance::rescreen),
        )
        .route(
            "/v1/ingest/amem/reconcile/begin",
            post(crate::index_maintenance::begin).layer(DefaultBodyLimit::max(4096)),
        )
        .route(
            "/v1/ingest/amem/reconcile",
            post(crate::index_maintenance::reconcile)
                .layer(DefaultBodyLimit::max(crate::ingest::MAX_INGEST_BYTES)),
        )
        .route("/v1/ingest/cursors", get(crate::ingest::cursors))
        .route(
            "/v1/ingest/arev",
            post(crate::ingest::ingest_arev)
                .layer(DefaultBodyLimit::max(crate::ingest::MAX_INGEST_BYTES)),
        )
        .route("/v1/ingest/arev/cursor", get(crate::ingest::arev_cursor))
        .route(
            "/v1/ingest/adec",
            post(crate::ingest::ingest_adec)
                .layer(DefaultBodyLimit::max(crate::ingest::MAX_INGEST_BYTES)),
        )
        .route("/v1/ingest/adec/cursor", get(crate::ingest::adec_cursor))
        .route(
            "/v1/ingest/ahub",
            post(crate::ingest::ingest_ahub)
                .layer(DefaultBodyLimit::max(crate::ingest::MAX_INGEST_BYTES)),
        )
        .route("/v1/ingest/ahub/cursor", get(crate::ingest::ahub_cursor))
        .route(
            "/v1/ingest/ahub/execution",
            post(crate::ingest::ingest_ahub_execution)
                .layer(DefaultBodyLimit::max(crate::ingest::MAX_INGEST_BYTES)),
        )
        .route(
            "/v1/ingest/ahub/execution/cursor",
            get(crate::ingest::ahub_execution_cursor),
        )
        .route(
            "/v1/ingest/ares",
            post(crate::ingest::ingest_ares)
                .layer(DefaultBodyLimit::max(crate::ingest::MAX_INGEST_BYTES)),
        )
        .route(
            "/v1/studies/takeover",
            post(crate::ingest::take_over_study).layer(DefaultBodyLimit::max(4096)),
        )
        .route("/v1/ingest/ares/cursor", get(crate::ingest::ares_cursor))
        .route("/v1/jobs", get(crate::jobs_routes::list))
        .route("/v1/jobs/{id}/retry", post(crate::jobs_routes::retry))
        .route("/v1/usage/summary", get(crate::jobs_routes::usage_summary))
        .route("/v1/insights/digest", get(crate::digest::digest))
        .route(
            "/v1/insights/specs",
            get(crate::spec_insights::specs)
                .head(crate::adec_dataset::refuse_head)
                .layer(axum::Extension(
                    crate::spec_insights::SpecsCursors::default(),
                )),
        )
        .route(
            "/v1/insights/routing",
            get(crate::routing_insights::routing)
                .head(crate::adec_dataset::refuse_head)
                .layer(axum::Extension(
                    crate::routing_insights::RoutingCursors::default(),
                )),
        )
        .route(
            "/v1/export/adec-dataset",
            get(crate::adec_dataset::adec_dataset)
                .head(crate::adec_dataset::refuse_head)
                .layer(axum::Extension(
                    crate::adec_dataset::ExportCursors::default(),
                )),
        )
        .route(
            "/v1/vmem/{vault}/enrichment-delta",
            get(crate::search::delta),
        )
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_auth,
        ));
    Router::new()
        .merge(protected)
        .route("/v1/health", get(health))
        .merge(tools_api)
        .layer(middleware::from_fn_with_state(
            Arc::new(Semaphore::new(MAX_REQUESTS)),
            bound_requests,
        ))
        .with_state(state)
}

async fn require_auth(
    State(state): State<Arc<AppState>>,
    mut request: Request,
    next: Next,
) -> Response {
    if let Some(identity) = authenticated(&state, request.headers()).await {
        request.extensions_mut().insert(identity);
        next.run(request).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"unauthorized"})),
        )
            .into_response()
    }
}

async fn bound_requests(
    State(slots): State<Arc<Semaphore>>,
    request: Request,
    next: Next,
) -> Response {
    let Ok(_permit) = slots.try_acquire() else {
        return unavailable();
    };
    next.run(request).await
}

async fn health(State(state): State<Arc<AppState>>) -> Response {
    let storage = Arc::clone(&state.storage);
    let Ok(Ok(schema_version)) = tokio::task::spawn_blocking(move || storage.ping()).await else {
        return unavailable();
    };
    Json(json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
        "storage": state.storage_driver.as_str(),
        "schemaVersion": schema_version,
    }))
    .into_response()
}

async fn status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if authenticated(&state, &headers).await.is_none() {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            Json(json!({ "error": "unauthorized" })),
        )
            .into_response();
    }
    let storage = Arc::clone(&state.storage);
    let data_dir = state.data_dir.clone();
    let Ok(Ok((stats, enrichment, batch, reasons, active_namespace))) =
        tokio::task::spawn_blocking(move || {
            let stats = storage.stats()?;
            let mut reasons = serde_json::Map::new();
            for (class, exhausted, count) in storage.dead_letter_classes()? {
                let entry = reasons
                    .entry(class.dead_letter_reason(exhausted))
                    .or_insert(json!(0));
                *entry = json!(entry.as_u64().unwrap_or_default() + count);
            }
            let active_namespace = storage.active_embedding_namespace()?;
            let enrichment = crate::enrichment::vmem_enrich::configuration_status(&data_dir);
            let batch = crate::enrichment::batch_status(
                &data_dir,
                storage.as_ref(),
                crate::unix_seconds()?,
            )?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
                stats,
                enrichment,
                batch,
                reasons,
                active_namespace,
            ))
        })
        .await
    else {
        return unavailable();
    };
    Json(json!({
        "uptimeSeconds": state.started.elapsed().as_secs(),
        "schemaVersion": stats.schema_version,
        "storage": state.storage_driver.as_str(),
        "machineCount": stats.machine_count,
        "storageSizeBytes": stats.storage_size_bytes,
        "vmemEnrichment": enrichment,
        "batch": batch,
        "amemHygiene": state.hygiene_status.read().await.report(),
        "jobs": {
            "queued": stats.jobs.queued,
            "leased": stats.jobs.leased,
            "failed": stats.jobs.failed,
            "deadLetter": stats.jobs.dead_letter,
            "retryExhausted": stats.jobs.retry_exhausted,
            "deadLetterReasons": reasons,
        },
        "activeEmbeddingNamespace": active_namespace,
    }))
    .into_response()
}

async fn authenticated(state: &AppState, headers: &HeaderMap) -> Option<Authenticated> {
    let access_ok = if let Some(verifier) = &state.access {
        let mut claims = headers.get_all("cf-access-jwt-assertion").iter();
        if let Some(assertion) = claims.next() {
            if claims.next().is_some() || !verifier.verifies(assertion.to_str().ok()?).await {
                return None;
            }
            true
        } else {
            false
        }
    } else {
        // A tunnel can forward an assertion even when this origin uses bearer auth only.
        false
    };
    let mut authorization = headers.get_all(header::AUTHORIZATION).iter();
    if let Some(value) = authorization.next() {
        if authorization.next().is_some() {
            return None;
        }
        let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("Bearer") || token.len() != 64 {
            return None;
        }
        let dir = state.data_dir.clone();
        let token = token.to_owned();
        return tokio::task::spawn_blocking(move || {
            Principal::load(&dir).ok().flatten()?.authenticate(&token)
        })
        .await
        .ok()
        .flatten();
    }
    access_ok.then_some(Authenticated::Access)
}

fn unavailable() -> Response<Body> {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "error": "service_unavailable" })),
    )
        .into_response()
}

async fn work_loop(
    storage: Arc<dyn StorageBackend>,
    data_dir: PathBuf,
    policy: Arc<RwLock<asrv_index::ScreenPolicy>>,
    hygiene_status: Arc<RwLock<HygieneStatus>>,
    shutdown: impl Future<Output = ()>,
) {
    tokio::pin!(shutdown);
    log::emit(log::Level::Info, "worker.start", &[]);
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut last_config_error = None;
    let mut dispatch_lock_failed = false;
    let mut hygiene_after = 0;
    let mut hygiene_skipped = 0usize;
    let mut last_hygiene_skipped = 0usize;
    let mut last_skill_scan: Option<Instant> = None;
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            _ = tick.tick() => {},
        }
        let read_storage = Arc::clone(&storage);
        // ponytail: reload the provider each tick so edits take effect without a restart.
        // Cache by config file stamp and provider environment override if this becomes hot.
        let worker_dir = data_dir.clone();
        let worker_storage = Arc::clone(&storage);
        let loaded = tokio::task::spawn_blocking(move || {
            let worker = crate::enrichment::vmem_enrich::VmemEnricher::load(&worker_dir)?;
            if let Some(worker) = &worker {
                let _ = worker.queue(worker_storage.as_ref());
            }
            Ok::<_, asrv_providers::ProviderError>(worker)
        })
        .await;
        let enricher = match loaded {
            Ok(Ok(worker)) => {
                last_config_error = None;
                worker
            }
            Ok(Err(error)) => {
                let cause = error.to_string();
                if last_config_error.as_deref() != Some(cause.as_str()) {
                    let mut fields = vec![("worker", log::Value::Str(asrv_storage::VMEM_ENRICH))];
                    fields.extend(log::provider_fields(&error));
                    fields.push(("next", crate::enrichment::vmem_enrich::CONFIG_NEXT.into()));
                    log::emit(log::Level::Error, "provider.config_error", &fields);
                    last_config_error = Some(cause);
                }
                None
            }
            Err(_) => None,
        };
        let hygiene_storage = Arc::clone(&storage);
        let hygiene_dir = data_dir.clone();
        let hygiene = tokio::task::spawn_blocking(move || {
            let worker = crate::enrichment::amem_hygiene::AmemHygiene::load(&hygiene_dir)?;
            let scan = worker
                .as_ref()
                .map(|worker| worker.scan(hygiene_storage.as_ref(), hygiene_after));
            Ok::<_, asrv_providers::ProviderError>((worker, scan))
        })
        .await;
        let (hygiene, status) = match hygiene {
            Ok(Ok((worker, scan))) => {
                let status = match &scan {
                    None => HygieneStatus::Disabled,
                    Some(Ok(_)) => HygieneStatus::Active,
                    Some(Err(_)) => HygieneStatus::ScanFailed,
                };
                if let Some(Ok(scan)) = scan {
                    let previous = hygiene_after;
                    hygiene_after = scan.next_after;
                    hygiene_skipped = hygiene_skipped.saturating_add(scan.skipped_missing_time);
                    if previous > 0 && hygiene_after == 0 {
                        if hygiene_skipped != last_hygiene_skipped {
                            log::emit(
                                log::Level::Warn,
                                "hygiene.skipped_missing_time",
                                &[
                                    (
                                        "count",
                                        i64::try_from(hygiene_skipped).unwrap_or(i64::MAX).into(),
                                    ),
                                    (
                                        "next",
                                        "Re-push the original entries to restore their authored timestamps.".into(),
                                    ),
                                ],
                            );
                            last_hygiene_skipped = hygiene_skipped;
                        }
                        hygiene_skipped = 0;
                    }
                }
                (worker, status)
            }
            Ok(Err(error)) => (None, HygieneStatus::Misconfigured(error.to_string())),
            Err(_) => (None, HygieneStatus::ScanFailed),
        };
        hygiene_status.write().await.update(status);
        let allow_hygiene = hygiene.is_some();
        let allow_vmem = enricher.is_some();
        let distill_dir = data_dir.clone();
        let distiller = tokio::task::spawn_blocking(move || {
            crate::enrichment::distill_session::Distiller::load(&distill_dir)
        })
        .await
        .ok()
        .and_then(Result::ok)
        .flatten();
        let allow_distill = distiller.is_some();
        let skill_miner_dir = data_dir.clone();
        let skill_miner = tokio::task::spawn_blocking(move || {
            crate::enrichment::skill_candidates::SkillCandidateMiner::load(&skill_miner_dir)
        })
        .await
        .ok()
        .and_then(Result::ok)
        .flatten();
        let allow_skill_miner = skill_miner.is_some();
        let _policy_guard = policy.read().await;
        let Ok(_dispatch_guard) = dispatch_lock(data_dir.clone(), true).await else {
            if !dispatch_lock_failed {
                log::emit(
                    log::Level::Error,
                    "worker.dispatch_lock_failed",
                    &[(
                        "next",
                        "Check data directory permissions and available resources. The worker will retry.".into(),
                    )],
                );
                dispatch_lock_failed = true;
            }
            continue;
        };
        dispatch_lock_failed = false;
        if let Some(worker) = &skill_miner
            && last_skill_scan.is_none_or(|last| last.elapsed() >= Duration::from_secs(60))
        {
            if worker
                .scan(Arc::clone(&storage), data_dir.clone())
                .await
                .is_err()
            {
                log::emit(log::Level::Warn, "skill_miner.scan_failed", &[]);
            }
            last_skill_scan = Some(Instant::now());
        }
        let Ok(Some(job)) = tokio::task::spawn_blocking(move || {
            read_storage
                .lease_enrichment_job(
                    crate::unix_seconds().ok()?,
                    JOB_LEASE,
                    allow_vmem,
                    allow_hygiene,
                    allow_distill,
                    allow_skill_miner,
                )
                .ok()
                .flatten()
        })
        .await
        else {
            continue;
        };
        let slow = if job.kind == asrv_storage::DISTILL_SESSION {
            distiller
                .as_ref()
                .map(|worker| worker.job_lease())
                .filter(|duration| *duration > JOB_LEASE)
        } else {
            slow_lease(
                &job.kind,
                enricher.as_ref().map(|worker| worker.job_lease()),
                hygiene.as_ref().map(|worker| worker.job_lease()),
                skill_miner.as_ref().map(|worker| worker.job_lease()),
            )
        };
        let outcome = dispatch_leased(&storage, &job, slow, || async {
            if job.kind == EMBED_BATCH {
                crate::embed_worker::run_embed_batch(
                    Arc::clone(&storage),
                    data_dir.clone(),
                    job.clone(),
                )
                .await
                .map_err(|error| {
                    let provider = match &error {
                        ServerError::EmbeddingProvider(error) => Some(log::provider_fields(error)),
                        _ => None,
                    };
                    (crate::embed_worker::failure_class(&error), provider)
                })
            } else if job.kind == asrv_storage::VMEM_ENRICH {
                let worker = enricher.expect("enrichment leases require a loaded enricher");
                let result = worker.run(&storage, job.clone()).await;
                result.map_err(enrichment_failure)
            } else if job.kind == asrv_storage::AMEM_HYGIENE {
                let worker = hygiene.expect("hygiene leases require a loaded provider");
                let result = worker.run(&storage, job.clone()).await;
                result.map_err(enrichment_failure)
            } else if job.kind == asrv_storage::DISTILL_SESSION {
                let worker = distiller.expect("distill leases require a loaded provider");
                worker
                    .run(&storage, job.clone())
                    .await
                    .map_err(enrichment_failure)
            } else if job.kind == asrv_storage::SKILL_MINER {
                let worker = skill_miner.expect("skill miner leases require a configured provider");
                worker
                    .run(&storage, data_dir.clone(), job.clone())
                    .await
                    .map_err(enrichment_failure)
            } else {
                Err((JobErrorClass::UnsupportedKind, None))
            }
        })
        .await;
        let kind = log::job_kind(&job.kind);
        let job_fields = [
            ("kind", log::Value::Str(kind)),
            ("jobId", job.id.into()),
            ("attempt", job.attempt.into()),
        ];
        let (error, provider) = match outcome {
            None => {
                log::emit(log::Level::Warn, "job.lease_refused", &job_fields);
                continue;
            }
            Some(Ok(finish)) => {
                let (level, event) = finish_event(finish);
                log::emit(level, event, &job_fields);
                continue;
            }
            Some(Err(failure)) => failure,
        };
        if let Some(provider) = provider {
            let mut fields = job_fields.to_vec();
            fields.extend(provider);
            log::emit(log::Level::Warn, "provider.error", &fields);
        }
        let storage = Arc::clone(&storage);
        let failed = tokio::task::spawn_blocking(move || {
            let now = crate::unix_seconds().ok()?;
            storage.fail_job(&job, now, error).ok()
        })
        .await;
        let mut fields = job_fields.to_vec();
        fields.push(("class", error.as_str().into()));
        // Whether the class alone is terminal; a retryable class can still dead-letter at max_attempts.
        fields.push(("errorClassTerminal", error.is_terminal().into()));
        fields.push(("recorded", matches!(failed, Ok(Some(true))).into()));
        let level = if error.is_terminal() {
            log::Level::Error
        } else {
            log::Level::Warn
        };
        log::emit(level, "job.failed", &fields);
    }
    log::emit(log::Level::Info, "worker.stop", &[]);
}

/// Report what storage committed, not merely that the runner returned.
fn finish_event(finish: asrv_storage::JobFinish) -> (log::Level, &'static str) {
    match finish {
        asrv_storage::JobFinish::Completed => (log::Level::Info, "job.completed"),
        asrv_storage::JobFinish::Requeued => (log::Level::Info, "job.requeued"),
        asrv_storage::JobFinish::LeaseLost => (log::Level::Warn, "job.lease_lost"),
    }
}

type JobFailure = (JobErrorClass, Option<Vec<(&'static str, log::Value)>>);

fn enrichment_failure(error: crate::enrichment::vmem_enrich::EnrichmentError) -> JobFailure {
    let provider = match &error {
        crate::enrichment::vmem_enrich::EnrichmentError::Provider(error) => {
            Some(log::provider_fields(error))
        }
        _ => None,
    };
    (error.job_class(), provider)
}

/// Only LLM-backed jobs wait on a slow provider, so only they get its longer lease.
fn slow_lease(
    kind: &str,
    vmem: Option<Duration>,
    hygiene: Option<Duration>,
    skill_miner: Option<Duration>,
) -> Option<Duration> {
    let slow = if kind == asrv_storage::VMEM_ENRICH {
        vmem
    } else if kind == asrv_storage::AMEM_HYGIENE {
        hygiene
    } else if kind == asrv_storage::SKILL_MINER {
        skill_miner
    } else {
        None
    };
    slow.filter(|slow| *slow > JOB_LEASE)
}

/// Whether the job may be dispatched. A job whose longer lease was not granted is left to
/// expire and retry, not run on the short default lease.
async fn hold_slow_lease(
    storage: &Arc<dyn StorageBackend>,
    job: &asrv_storage::JobLease,
    slow: Option<Duration>,
) -> bool {
    let Some(slow) = slow else {
        return true;
    };
    let (held, lease) = (Arc::clone(storage), job.clone());
    let extended = tokio::task::spawn_blocking(move || {
        let now = crate::unix_seconds().ok()?;
        held.extend_job_lease(&lease, now, slow).ok()
    })
    .await;
    matches!(extended, Ok(Some(true)))
}

/// Runs `handler` only once any longer lease the job needs has been granted.
async fn dispatch_leased<F, Fut>(
    storage: &Arc<dyn StorageBackend>,
    job: &asrv_storage::JobLease,
    slow: Option<Duration>,
    handler: F,
) -> Option<Fut::Output>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future,
{
    if !hold_slow_lease(storage, job, slow).await {
        return None;
    }
    Some(handler().await)
}

struct BoundedListener {
    tcp: TcpListener,
    slots: Arc<Semaphore>,
    lifetime: Duration,
}

impl Listener for BoundedListener {
    type Io = BoundedStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let permit = Arc::clone(&self.slots)
            .acquire_owned()
            .await
            .expect("listener owns an open semaphore");
        loop {
            if let Ok((tcp, address)) = self.tcp.accept().await {
                return (
                    BoundedStream {
                        tcp,
                        deadline: Box::pin(sleep(self.lifetime)),
                        released: Arc::new(AtomicBool::new(false)),
                        permit: Arc::new(std::sync::Mutex::new(Some(permit))),
                    },
                    address,
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.tcp.local_addr()
    }
}

struct BoundedStream {
    tcp: TcpStream,
    deadline: Pin<Box<Sleep>>,
    /// Set once a room WebSocket upgrade takes over this connection's liveness.
    released: Arc<AtomicBool>,
    /// The HTTP connection slot; a room upgrade returns it so sockets never starve HTTP.
    permit: Arc<std::sync::Mutex<Option<OwnedSemaphorePermit>>>,
}

/// Per-connection handle that lets a room upgrade lift the HTTP connection deadline.
#[derive(Clone)]
pub(crate) struct ConnectionLifetime {
    released: Arc<AtomicBool>,
    permit: Arc<std::sync::Mutex<Option<OwnedSemaphorePermit>>>,
}

impl ConnectionLifetime {
    /// Lifts the HTTP deadline and frees the HTTP connection slot. Room sockets are bounded
    /// by the relay's own connection limit instead.
    fn release(&self) {
        self.released.store(true, Ordering::Release);
        drop(
            self.permit
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .take(),
        );
    }
}

impl Connected<IncomingStream<'_, BoundedListener>> for ConnectionLifetime {
    fn connect_info(stream: IncomingStream<'_, BoundedListener>) -> Self {
        Self {
            released: Arc::clone(&stream.io().released),
            permit: Arc::clone(&stream.io().permit),
        }
    }
}

impl BoundedStream {
    // An absolute deadline also covers peers that slowly trickle bytes.
    fn check_deadline(&mut self, context: &mut Context<'_>) -> io::Result<()> {
        if self.released.load(Ordering::Acquire) {
            return Ok(());
        }
        if self.deadline.as_mut().poll(context).is_ready() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "HTTP connection expired",
            ));
        }
        Ok(())
    }
}

impl AsyncRead for BoundedStream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let stream = self.get_mut();
        stream.check_deadline(context)?;
        Pin::new(&mut stream.tcp).poll_read(context, buffer)
    }
}

impl AsyncWrite for BoundedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let stream = self.get_mut();
        stream.check_deadline(context)?;
        Pin::new(&mut stream.tcp).poll_write(context, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let stream = self.get_mut();
        stream.check_deadline(context)?;
        Pin::new(&mut stream.tcp).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().tcp).poll_shutdown(context)
    }
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use tower::ServiceExt;

    use std::future::pending;

    use super::*;

    /// PostgreSQL-style layout: server storage lives outside the data directory, so only the
    /// storage marker can show that a missing rooms.db was lost rather than never created.
    #[tokio::test]
    async fn room_store_marker_guards_a_data_directory_without_server_db() {
        let database = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StorageBackend> =
            Arc::new(SqliteStorageBackend::open(database.path()).unwrap());
        let settings = |rooms: serde_json::Value| {
            serde_json::from_value::<RoomsConfig>(rooms)
                .unwrap()
                .validate("127.0.0.1:0".parse().unwrap())
                .unwrap()
                .unwrap()
        };
        let bound: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let relay = open_rooms(
            &storage,
            data.path(),
            settings(json!({"enabled": true})),
            bound,
            RoomPorts::default(),
        )
        .await
        .unwrap();
        relay.stop();
        assert!(storage.room_store_marked().unwrap());
        assert!(!data.path().join("server.db").exists());
        std::fs::remove_file(data.path().join("rooms.db")).unwrap();
        let refused = open_rooms(
            &storage,
            data.path(),
            settings(json!({"enabled": true})),
            bound,
            RoomPorts::default(),
        )
        .await
        .err()
        .unwrap();
        assert!(matches!(refused, ServerError::RoomsStateMissing));
        assert!(!data.path().join("rooms.db").exists());
        let relay = open_rooms(
            &storage,
            data.path(),
            settings(json!({"enabled": true, "initialize": true})),
            bound,
            RoomPorts::default(),
        )
        .await
        .unwrap();
        relay.stop();
    }

    #[test]
    fn job_events_follow_the_committed_finish() {
        use asrv_storage::JobFinish;
        let names: Vec<_> = [
            JobFinish::Completed,
            JobFinish::Requeued,
            JobFinish::LeaseLost,
        ]
        .map(|finish| finish_event(finish).1)
        .into();
        assert_eq!(names, ["job.completed", "job.requeued", "job.lease_lost"]);
        assert!(matches!(
            finish_event(JobFinish::LeaseLost).0,
            log::Level::Warn
        ));
    }

    #[tokio::test]
    async fn embedded_worker_logs_stop_on_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StorageBackend> =
            Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
        let ((), lines) = log::capture::lines(async {
            let worker = EmbeddedWorker::spawn(
                storage,
                dir.path().to_path_buf(),
                Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
                Arc::new(RwLock::new(HygieneStatus::Disabled)),
            );
            sleep(Duration::from_millis(100)).await;
            tokio::time::timeout(Duration::from_secs(5), worker.stop(Duration::from_secs(5)))
                .await
                .expect("the embedded worker stops within its grace period");
        })
        .await;
        let events: Vec<String> = lines
            .iter()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).unwrap()["event"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        assert_eq!(events, ["worker.start", "worker.stop"]);
    }

    #[tokio::test]
    async fn embedded_worker_logs_forced_stop_after_grace() {
        let ((), lines) = log::capture::lines(async {
            let (stop, stopped) = tokio::sync::oneshot::channel();
            let (started, running) = tokio::sync::oneshot::channel();
            let handle = tokio::spawn(async move {
                let _ = started.send(());
                let _ = stopped.await;
                std::future::pending::<()>().await;
            });
            running.await.unwrap();
            EmbeddedWorker { stop, handle }
                .stop(Duration::from_millis(10))
                .await;
        })
        .await;

        assert_eq!(lines.len(), 1);
        let event: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        assert_eq!(event["event"], "worker.stop");
        assert_eq!(event["level"], "warn");
        assert_eq!(event["forced"], true);
    }

    #[tokio::test]
    async fn worker_logs_are_content_free_json() {
        const NOTE: &str = "Sentinel note text 7f3c about the quarterly plan.";
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StorageBackend> =
            Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
        let seen = Arc::new(std::sync::Mutex::new(String::new()));
        let received = Arc::clone(&seen);
        // The fake provider echoes the whole prompt back, so a leak would reach the worker.
        let app = Router::new().route(
            "/v1/chat/completions",
            axum::routing::post(move |body: String| {
                received.lock().unwrap().push_str(&body);
                async move {
                    Json(json!({
                        "model": "served-model",
                        "usage": {"prompt_tokens": 9, "completion_tokens": 4},
                        "choices": [{"finish_reason": "stop", "message": {"content": body}}]
                    }))
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        std::fs::write(
            dir.path().join("config.json"),
            json!({
                "activeVmemEnrichment": "fixture",
                "llmProviders": {"fixture": {
                    "endpoint": endpoint, "model": "requested-model", "version": "1",
                    "onPrem": true, "allowGatewayFallback": false,
                    "acceptedResponseModels": ["served-model"]
                }}
            })
            .to_string(),
        )
        .unwrap();
        let key = asrv_storage::ItemKey {
            scope: asrv_storage::ItemScope::Vmem,
            scope_id: "vault".into(),
            item_id: "note".into(),
        };
        let sha = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(NOTE));
        storage
            .upsert_items(&[asrv_storage::IndexItem {
                key: &key,
                machine_id: "test",
                session_id: None,
                content_sha256: &sha,
                body: NOTE,
                privacy_tier: asrv_storage::PrivacyTier::Standard,
            }])
            .unwrap();

        let watched = Arc::clone(&storage);
        let done = async move {
            // A response failure is retryable now; its first recorded failure is enough here.
            while watched.stats().unwrap().jobs.failed == 0 {
                sleep(Duration::from_millis(25)).await;
            }
        };
        let ((), lines) = tokio::time::timeout(
            Duration::from_secs(20),
            log::capture::lines(work_loop(
                Arc::clone(&storage),
                dir.path().to_path_buf(),
                Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
                Arc::new(RwLock::new(HygieneStatus::Disabled)),
                done,
            )),
        )
        .await
        .expect("the enrichment job fails");
        server.abort();

        assert!(seen.lock().unwrap().contains("Sentinel note text 7f3c"));
        let events: Vec<serde_json::Value> = lines
            .iter()
            .map(|line| serde_json::from_str(line).expect("each log line is one JSON object"))
            .collect();
        let names: Vec<&str> = events
            .iter()
            .map(|event| event["event"].as_str().unwrap())
            .collect();
        assert_eq!(names.first(), Some(&"worker.start"));
        assert_eq!(names.last(), Some(&"worker.stop"));
        let provider = events
            .iter()
            .find(|event| event["event"] == "provider.error")
            .expect("provider error logged");
        assert_eq!(provider["kind"], asrv_storage::VMEM_ENRICH);
        assert_eq!(provider["providerError"], "response");
        let failed = events
            .iter()
            .find(|event| event["event"] == "job.failed")
            .expect("job outcome logged");
        assert_eq!(failed["class"], "enrichment_response");
        assert_eq!(failed["errorClassTerminal"], false);
        assert_eq!(failed["recorded"], true);
        let all = lines.join("\n");
        for secret in [
            "Sentinel",
            "7f3c",
            "quarterly",
            sha.as_str(),
            "served-model",
        ] {
            assert!(!all.contains(secret), "log leaked {secret}: {all}");
        }
    }

    #[tokio::test]
    async fn work_loop_retries_after_dispatch_lock_failure() {
        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join("dispatch.lock");
        std::fs::create_dir(&lock).unwrap();
        let storage: Arc<dyn StorageBackend> =
            Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
        storage
            .enqueue_job(
                asrv_storage::NewJob {
                    dedupe_key: "lock-recovery",
                    kind: "unsupported-fixture",
                    max_attempts: 1,
                },
                0,
            )
            .unwrap();

        let worker = work_loop(
            Arc::clone(&storage),
            dir.path().to_path_buf(),
            Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
            Arc::new(RwLock::new(HygieneStatus::Disabled)),
            pending(),
        );
        tokio::pin!(worker);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut worker)
                .await
                .is_err(),
            "work_loop exited during the lock failure"
        );
        let jobs = storage.stats().unwrap().jobs;
        assert_eq!((jobs.queued, jobs.leased), (1, 0));

        std::fs::remove_dir(&lock).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = &mut worker => panic!("work_loop exited while recovering"),
                () = async {
                    while storage.stats().unwrap().jobs.dead_letter == 0 {
                        sleep(Duration::from_millis(25)).await;
                    }
                } => {}
            }
        })
        .await
        .expect("the same work loop dispatched the job after lock recovery");
        let jobs = storage.list_dead_letter_jobs(1).unwrap();
        assert_eq!(jobs[0].attempts, 1);
        assert_eq!(jobs[0].error, JobErrorClass::UnsupportedKind);
    }

    #[test]
    fn slow_lease_matches_each_job_kind_to_its_own_worker() {
        let (vmem, hygiene, skill_miner) = (
            Duration::from_secs(120),
            Duration::from_secs(300),
            Duration::from_secs(240),
        );
        let pick = |kind| slow_lease(kind, Some(vmem), Some(hygiene), Some(skill_miner));
        assert_eq!(pick(asrv_storage::VMEM_ENRICH), Some(vmem));
        assert_eq!(pick(asrv_storage::AMEM_HYGIENE), Some(hygiene));
        assert_eq!(pick(asrv_storage::SKILL_MINER), Some(skill_miner));
        assert_eq!(pick(EMBED_BATCH), None);
        assert_eq!(pick("unknown"), None);
        // A worker lease no longer than the default needs no extension.
        assert_eq!(
            slow_lease(
                asrv_storage::VMEM_ENRICH,
                Some(JOB_LEASE),
                Some(hygiene),
                None
            ),
            None
        );
        assert_eq!(
            slow_lease(asrv_storage::AMEM_HYGIENE, Some(vmem), None, None),
            None
        );
    }

    #[tokio::test]
    async fn failed_lease_extension_blocks_dispatch() {
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StorageBackend> =
            Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
        let now = crate::unix_seconds().unwrap();
        storage
            .enqueue_job(
                asrv_storage::NewJob {
                    dedupe_key: "job",
                    kind: asrv_storage::VMEM_ENRICH,
                    max_attempts: 3,
                },
                now - 1000,
            )
            .unwrap();
        let slow = Some(Duration::from_secs(600));
        let expired = storage
            .lease_next_job(now - 1000, Duration::from_secs(10))
            .unwrap()
            .unwrap();
        assert!(!hold_slow_lease(&storage, &expired, slow).await);
        let live = storage.lease_next_job(now, JOB_LEASE).unwrap().unwrap();
        assert_eq!(live.id, expired.id);
        assert_eq!(
            dispatch_leased(&storage, &live, None, || async { 1 }).await,
            Some(1)
        );
        assert_eq!(
            dispatch_leased(&storage, &live, slow, || async { 2 }).await,
            Some(2)
        );
        // The stale attempt stays fenced after the live one is extended, and its
        // handler never runs.
        let ran = std::sync::atomic::AtomicBool::new(false);
        let refused = dispatch_leased(&storage, &expired, slow, || async {
            ran.store(true, std::sync::atomic::Ordering::SeqCst);
        })
        .await;
        assert!(refused.is_none());
        assert!(!ran.load(std::sync::atomic::Ordering::SeqCst));
        // The granted extension outlasts the default lease.
        let after_default = now + JOB_LEASE.as_secs() as i64 + 1;
        assert!(
            storage
                .lease_next_job(after_default, JOB_LEASE)
                .unwrap()
                .is_none()
        );
        assert!(storage.complete_job(&live, after_default).unwrap());
    }

    #[tokio::test]
    async fn incomplete_connections_expire_and_release_all_slots() {
        use tokio::io::AsyncWriteExt;

        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = tcp.local_addr().unwrap();
        let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let listener = BoundedListener {
            tcp,
            slots: Arc::clone(&slots),
            lifetime: Duration::from_secs(2),
        };
        let app = Router::new().route("/v1/health", get(|| async { StatusCode::OK }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let health = tokio::time::timeout(Duration::from_secs(6), async {
            let mut incomplete = Vec::with_capacity(MAX_CONNECTIONS);
            for _ in 0..MAX_CONNECTIONS {
                let mut stream = TcpStream::connect(address).await.unwrap();
                stream
                    .write_all(b"GET /v1/health HTTP/1.1\r\n")
                    .await
                    .unwrap();
                incomplete.push(stream);
            }
            while slots.available_permits() > 0 {
                tokio::task::yield_now().await;
            }

            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let response = client
                .get(format!("http://{address}/v1/health"))
                .send()
                .await;
            drop(incomplete);
            response
        })
        .await;
        server.abort();
        assert_eq!(health.unwrap().unwrap().status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn jobs_and_usage_routes_report_dead_letters_retry_and_summarize() {
        let dir = tempfile::tempdir().unwrap();
        let token = crate::create_token(dir.path(), None)
            .unwrap()
            .token
            .unwrap();
        let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
        let now = crate::unix_seconds().unwrap();
        let mut dead = Vec::new();
        for (key, error) in [
            ("exhausted", JobErrorClass::Transient),
            ("terminal", JobErrorClass::EnrichmentInput),
        ] {
            let id = storage
                .enqueue_job(
                    asrv_storage::NewJob {
                        dedupe_key: key,
                        kind: "fixture",
                        max_attempts: 1,
                    },
                    now,
                )
                .unwrap();
            let lease = storage.lease_next_job(now, JOB_LEASE).unwrap().unwrap();
            assert!(storage.fail_job(&lease, now, error).unwrap());
            dead.push(id);
        }
        storage
            .record_llm_usage(&asrv_storage::LlmUsage {
                job_id: dead[0],
                task_class: asrv_storage::LlmTaskClass::VmemEnrich,
                provider: "local".into(),
                model: "fixture".into(),
                prompt_tokens: Some(13),
                completion_tokens: Some(2),
                latency_ms: 1,
                recorded_at: Some(now),
                status: asrv_storage::LlmUsageStatus::Generated,
            })
            .unwrap();
        let app = router(AppState {
            data_dir: dir.path().to_path_buf(),
            load_embedding_config: asrv_providers::EmbeddingConfig::load,
            screen_policy: Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
            storage,
            access: None,
            started: Instant::now(),
            hygiene_status: Arc::new(RwLock::new(HygieneStatus::Disabled)),
            storage_driver: Default::default(),
        });
        let call = |method: &str, uri: &str, bearer: bool| {
            let mut request = axum::http::Request::builder().method(method).uri(uri);
            if bearer {
                request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
            }
            let app = app.clone();
            let request = request.body(Body::empty()).unwrap();
            async move {
                let response = app.oneshot(request).await.unwrap();
                let status = response.status();
                let body = to_bytes(response.into_body(), 65536).await.unwrap();
                (
                    status,
                    serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
                )
            }
        };

        for (method, uri) in [
            ("GET", "/v1/jobs?state=dead_letter"),
            ("POST", "/v1/jobs/1/retry"),
            ("GET", "/v1/usage/summary"),
        ] {
            assert_eq!(call(method, uri, false).await.0, StatusCode::UNAUTHORIZED);
        }
        for uri in [
            "/v1/jobs",
            "/v1/jobs?state=queued",
            "/v1/jobs?state=dead_letter&limit=0",
            "/v1/jobs?state=dead_letter&limit=201",
        ] {
            assert_eq!(
                call("GET", uri, true).await.0,
                StatusCode::BAD_REQUEST,
                "{uri}"
            );
        }

        let (status, page) = call("GET", "/v1/jobs?state=dead_letter", true).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            page["jobs"],
            json!([
                {"id": dead[0], "kind": "fixture", "state": "dead_letter", "attempts": 1,
                 "errorClass": "transient", "reason": "retry_exhausted"},
                {"id": dead[1], "kind": "fixture", "state": "dead_letter", "attempts": 1,
                 "errorClass": "enrichment_input", "reason": "enrichment_input"},
            ])
        );
        let (status, report) = call("GET", "/v1/status", true).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            report["jobs"]["deadLetterReasons"],
            json!({"enrichment_input": 1, "retry_exhausted": 1})
        );
        assert_eq!(report["activeEmbeddingNamespace"], json!(null));

        let retry = format!("/v1/jobs/{}/retry", dead[0]);
        let (status, body) = call("POST", &retry, true).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"id": dead[0], "state": "queued"}));
        assert_eq!(call("POST", &retry, true).await.0, StatusCode::NOT_FOUND);
        assert_eq!(
            call("POST", "/v1/jobs/x/retry", true).await.0,
            StatusCode::BAD_REQUEST
        );
        let (_, page) = call("GET", "/v1/jobs?state=dead_letter&limit=5", true).await;
        assert_eq!(page["jobs"].as_array().unwrap().len(), 1);

        let (status, usage) = call("GET", "/v1/usage/summary", true).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            usage["since"],
            json!(asrv_storage::utc_month_start(now).unwrap())
        );
        assert_eq!(
            usage["entries"],
            json!([{"provider": "local", "model": "fixture", "taskClass": "vmem_enrich",
                    "status": "generated", "calls": 1, "promptTokens": 13,
                    "completionTokens": 2}])
        );
        let later = format!("/v1/usage/summary?since={}", now + 1);
        assert_eq!(call("GET", &later, true).await.1["entries"], json!([]));
        assert_eq!(
            call("GET", "/v1/usage/summary?since=soon", true).await.0,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn status_requires_valid_bearer_and_does_not_echo_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let token = crate::create_token(dir.path(), None)
            .unwrap()
            .token
            .unwrap();
        let hygiene_status = Arc::new(RwLock::new(HygieneStatus::Disabled));
        let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
        let now = crate::unix_seconds().unwrap();
        let job_id = storage
            .enqueue_job(
                asrv_storage::NewJob {
                    dedupe_key: "batch-status",
                    kind: "vmem_enrich",
                    max_attempts: 1,
                },
                now,
            )
            .unwrap();
        storage
            .record_llm_usage(&asrv_storage::LlmUsage {
                job_id,
                task_class: asrv_storage::LlmTaskClass::VmemEnrich,
                provider: "batch".into(),
                model: "fixture".into(),
                prompt_tokens: Some(13),
                completion_tokens: Some(2),
                latency_ms: 1,
                recorded_at: Some(now),
                status: asrv_storage::LlmUsageStatus::Generated,
            })
            .unwrap();
        std::fs::write(
            dir.path().join("config.json"),
            json!({
                "batchProvider":"batch",
                "llmProviders":{"batch":{
                    "endpoint":"http://127.0.0.1:1/v1", "model":"fixture", "version":"1",
                    "onPrem":false, "acceptedResponseModels":["fixture"], "monthlyTokenCap":15
                }},
            })
            .to_string(),
        )
        .unwrap();
        let app = router(AppState {
            data_dir: dir.path().to_path_buf(),
            load_embedding_config: asrv_providers::EmbeddingConfig::load,
            screen_policy: Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
            storage,
            access: None,
            started: Instant::now(),
            hygiene_status: Arc::clone(&hygiene_status),
            storage_driver: Default::default(),
        });

        for (auth, expected) in [
            (None, StatusCode::UNAUTHORIZED),
            (
                Some("Bearer malformed".to_owned()),
                StatusCode::UNAUTHORIZED,
            ),
            (
                Some(format!("Bearer {}", "a".repeat(64))),
                StatusCode::UNAUTHORIZED,
            ),
            (Some(format!("Bearer {token}")), StatusCode::OK),
        ] {
            let mut req = axum::http::Request::builder().uri("/v1/status");
            if let Some(auth) = &auth {
                req = req.header(header::AUTHORIZATION, auth.as_str());
            }
            let response = app
                .clone()
                .oneshot(req.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
            let body = to_bytes(response.into_body(), 4096).await.unwrap();
            let body = String::from_utf8_lossy(&body);
            assert!(!body.contains(&token));
            if expected == StatusCode::OK {
                let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
                assert_eq!(
                    payload["batch"],
                    json!({"state":"stopped","provider":"batch","usedTokens":15,"cap":15})
                );
            }
            if let Some(auth) = auth {
                assert!(!body.contains(&auth));
            }
        }

        hygiene_status
            .write()
            .await
            .update(HygieneStatus::ScanFailed);
        std::fs::write(dir.path().join("config.json"), json!({
            "activeVmemEnrichment":"fixture",
            "llmProviders":{"fixture":{
                "endpoint":"http://127.0.0.1:1/v1", "model":"fixture:latest", "version":"1",
                "onPrem":true, "allowGatewayFallback":false, "acceptedResponseModels":["fixture"]
            }},
        }).to_string()).unwrap();
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/v1/status")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let hygiene = &payload["amemHygiene"];
        assert_eq!(hygiene["state"], "scan_failed");
        assert!(
            hygiene["cause"]
                .as_str()
                .unwrap()
                .contains("could not scan")
        );
        assert!(hygiene["next"].as_str().unwrap().contains("storage health"));
        let diagnostic = &payload["vmemEnrichment"];
        assert_eq!(diagnostic["state"], "misconfigured");
        assert!(
            diagnostic["cause"]
                .as_str()
                .unwrap()
                .contains("must be pinned")
        );
        assert!(
            diagnostic["next"]
                .as_str()
                .unwrap()
                .contains("activeVmemEnrichment")
        );
        assert!(!diagnostic.to_string().contains("fixture:latest"));

        // A proxy-supplied assertion is ignored on a bearer-only origin.
        for (bearer, expected) in [
            (None, StatusCode::UNAUTHORIZED),
            (Some(&token), StatusCode::OK),
        ] {
            let mut request = axum::http::Request::builder()
                .uri("/v1/status")
                .header("cf-access-jwt-assertion", "fixture-forwarded-assertion");
            if let Some(token) = bearer {
                request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }

        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(payload.as_object().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn documented_restore_preserves_indexed_data_principals_and_config() {
        let source = tempfile::tempdir().unwrap();
        let original = SqliteStorageBackend::open(source.path()).unwrap();
        original
            .upsert_machine(asrv_storage::MachineMeta {
                machine_id: "fixture",
                last_seen_at: 1,
            })
            .unwrap();
        let token = crate::create_token(source.path(), None)
            .unwrap()
            .token
            .unwrap();
        let machine_token = crate::rotate_token(source.path(), "fixture", Some("fixture"), None)
            .unwrap()
            .token
            .unwrap();
        let config = r#"{"piiPatterns":["fixture-policy-marker"]}"#;
        std::fs::write(source.path().join("config.json"), config).unwrap();

        let restore = tempfile::tempdir().unwrap();
        SqliteStorageBackend::backup_read_only(source.path(), &restore.path().join("server.db"))
            .unwrap();
        std::fs::create_dir(restore.path().join("auth")).unwrap();
        for file in ["auth/principal.json", "config.json"] {
            std::fs::copy(source.path().join(file), restore.path().join(file)).unwrap();
        }
        let storage = Arc::new(SqliteStorageBackend::open(restore.path()).unwrap());
        let config_path = restore.path().join("config.json");
        assert_eq!(std::fs::read_to_string(&config_path).unwrap(), config);
        let app = router(AppState {
            data_dir: restore.path().to_owned(),
            load_embedding_config: asrv_providers::EmbeddingConfig::load,
            screen_policy: Arc::new(RwLock::new(
                crate::ingest::load_screen_policy(&config_path).unwrap(),
            )),
            storage,
            access: None,
            started: Instant::now(),
            hygiene_status: Default::default(),
            storage_driver: Default::default(),
        });
        for credential in [token, machine_token] {
            let response = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .uri("/v1/status")
                        .header(header::AUTHORIZATION, format!("Bearer {credential}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), 4096).await.unwrap();
            let status: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(status["machineCount"], 1);
        }
    }
}

#[cfg(test)]
#[path = "../tests/s2/routes.rs"]
mod s2_tests;

#[cfg(test)]
#[path = "../tests/s3/capture.rs"]
mod capture_tests;
#[cfg(test)]
#[path = "../tests/s3/proposals.rs"]
mod proposal_tests;

#[cfg(test)]
#[path = "../tests/s4/skill_candidates.rs"]
mod skill_candidate_tests;

#[cfg(test)]
#[path = "../tests/s4/index_maintenance.rs"]
mod index_maintenance_tests;

#[cfg(test)]
#[path = "../tests/s4/ares_ingest.rs"]
mod ares_ingest_tests;

#[cfg(test)]
#[path = "../tests/s4/arev_ingest.rs"]
mod arev_ingest_tests;

#[cfg(test)]
#[path = "../tests/s4/adec_ingest.rs"]
mod adec_ingest_tests;

#[cfg(test)]
#[path = "../tests/s4/ahub_ingest.rs"]
mod ahub_ingest_tests;

#[cfg(test)]
#[path = "../tests/s4/ahub_execution_ingest.rs"]
mod ahub_execution_ingest_tests;

#[cfg(test)]
#[path = "../tests/s4/digest.rs"]
mod digest_tests;

#[cfg(test)]
#[path = "../tests/s4/adec_dataset.rs"]
mod adec_dataset_tests;

#[cfg(test)]
#[path = "../tests/s4/spec_insights.rs"]
mod spec_insights_tests;

#[cfg(test)]
#[path = "../tests/s4/routing_insights.rs"]
mod routing_insights_tests;
