//! The synthetic hub page is the output of exportEvents in agent-hub v0.64.0
//! (0b2dd70a397bf73fc44c9679a8996d7b8eae025a). All timestamps deliberately tie.

use super::*;
use serde_json::Value;
use tower::ServiceExt;

const PROJECT: &str = "example/demo";
const URL: &str = "/v1/export/adec-dataset?projectId=example%2Fdemo";
const HUB: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.64.0-routes.jsonl");
const ADEC: &str = include_str!("../../../asrv-cli/tests/fixtures/adec-v0.3.1-first.jsonl");
const GOLDEN: &str = include_str!("../../../asrv-cli/tests/fixtures/adec-dataset.jsonl");

fn app(dir: &std::path::Path) -> (Router, String, Arc<RwLock<asrv_index::ScreenPolicy>>) {
    app_with_storage(dir, Arc::new(SqliteStorageBackend::open(dir).unwrap()))
}

pub(super) fn app_with_storage(
    dir: &std::path::Path,
    storage: Arc<dyn asrv_storage::StorageBackend>,
) -> (Router, String, Arc<RwLock<asrv_index::ScreenPolicy>>) {
    let token = crate::create_token(dir, None).unwrap().token.unwrap();
    let policy = Arc::new(RwLock::new(asrv_index::ScreenPolicy::default()));
    let app = router(AppState {
        data_dir: dir.into(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::clone(&policy),
        storage,
        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    (app, token, policy)
}

pub(super) async fn request(
    app: &Router,
    token: &str,
    url: &str,
    body: Option<Value>,
    expected: StatusCode,
) -> Value {
    let request = axum::http::Request::builder()
        .method(if body.is_some() { "POST" } else { "GET" })
        .uri(url)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.map_or_else(Body::empty, |v| Body::from(v.to_string())))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status, expected, "{value}");
    value
}

/// `app` with less read per request: pages of `rows`, and no time after the first.
pub(super) fn sliced(app: &Router, rows: usize) -> Router {
    let time = Duration::ZERO;
    app.clone()
        .layer(axum::Extension(crate::spec_insights::Slice { rows, time }))
}

/// Follow a report's cursors to its end. Returns it and the number of requests.
pub(super) async fn continued(
    app: &Router,
    token: &str,
    url: &str,
    mut cursor: Option<String>,
) -> (Value, usize) {
    for requests in 1..200 {
        let url = cursor.map_or(url.to_owned(), |next| format!("{url}&cursor={next}"));
        let response = send(app, token, "GET", &url).await;
        let status = response.status();
        let close = response.headers().get(header::CONNECTION).cloned();
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        if status == StatusCode::OK {
            assert!(close.is_none());
            return (body, requests);
        }
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(close.unwrap(), "close");
        let next = body["nextCursor"].as_str().unwrap().to_owned();
        assert_eq!(body, json!({"projectId":PROJECT,"nextCursor":next}));
        cursor = Some(next);
    }
    panic!("the report did not finish");
}

pub(super) async fn send(app: &Router, token: &str, method: &str, url: &str) -> Response {
    let request = axum::http::Request::builder()
        .method(method)
        .uri(url)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    app.clone().oneshot(request).await.unwrap()
}

fn pinned_rows() -> Vec<Value> {
    let mut rows: Vec<Value> = HUB
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let trailer = rows.pop().unwrap();
    assert_eq!(trailer["exported"], rows.len());
    assert_eq!(trailer["complete"], true);
    rows
}

pub(super) fn hub_rows() -> Vec<Value> {
    let mut rows = pinned_rows();
    // The pinned excerpt starts at acceptance. Model a complete history at
    // the same offsets without changing the upstream fixture.
    for row in &mut rows {
        if row["event"] == "accepted" {
            row["event"] = json!("proposed");
            row["state"] = json!("proposed");
        }
    }
    rows
}

pub(super) fn shadow(id: u8) -> Value {
    let mut row: Value = serde_json::from_str(ADEC.lines().nth(1).unwrap()).unwrap();
    row["id"] = id.to_string().repeat(32).into();
    row["pii"] = false.into();
    row
}

pub(super) fn outcome(id: u8, label: &str) -> Value {
    json!({"v":1,"kind":"outcome","id":id.to_string().repeat(32),
        "at":"2026-12-15T10:05:00.000Z","pii":false,"label":label})
}

pub(super) async fn ingest(
    app: &Router,
    token: &str,
    source: &str,
    machine: &str,
    project: &str,
    rows: Vec<Value>,
) {
    let bundle = json!({"machineId":machine,"projectId":project,"rows":rows});
    let result = request(
        app,
        token,
        &format!("/v1/ingest/{source}"),
        Some(bundle),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        result["uploaded"].as_u64().unwrap() + result["deduped"].as_u64().unwrap(),
        rows.len() as u64
    );
}

#[tokio::test]
async fn adec_dataset_requires_a_collected_start_even_for_explicit_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    ingest(&app, &token, "ahub", "fixture", PROJECT, pinned_rows()).await;
    ingest(
        &app,
        &token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(1), shadow(3), outcome(3, "failed")],
    )
    .await;
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn ahub_invalid_losses_leave_the_cursor_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, policy) = app(dir.path());
    let epoch = "a".repeat(32);
    let denied = "c".repeat(32);
    *policy.write().await = asrv_index::ScreenPolicy::new(&[], &[&denied]).unwrap();
    for loss in [
        json!({"epoch":epoch,"from":10,"to":10}),
        json!({"epoch":epoch,"from":10,"to":9}),
        json!({"epoch":epoch,"from":10,"to":u64::MAX}),
        json!({"epoch":"invalid","from":10,"to":11}),
        json!({"epoch":epoch,"from":10,"to":11,"extra":"unsupported"}),
        json!({"epoch":denied,"from":10,"to":11}),
    ] {
        let result = request(
            &app,
            &token,
            "/v1/ingest/ahub",
            Some(json!({
                "machineId":"fixture","projectId":PROJECT,"rows":[],"losses":[loss],
                "cursor":{"expected":null,"next":"uncommitted"}
            })),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(!result.to_string().contains(&denied));
    }
    // Derived losses must meet the same envelope and offset bounds.
    for (stream, offset) in [(&denied, 0), (&epoch, i64::MAX)] {
        let mut row = hub_rows().remove(0);
        row["epoch"] = json!(stream);
        row["offset"] = json!(offset);
        row["turnId"] = json!("TOKEN = fixture-secret-value");
        let result = request(
            &app,
            &token,
            "/v1/ingest/ahub",
            Some(
                json!({"machineId":"fixture","projectId":PROJECT,"rows":[row],
                "cursor":{"expected":null,"next":"uncommitted"}}),
            ),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(!result.to_string().contains(&denied));
    }
    let state = request(
        &app,
        &token,
        "/v1/ingest/ahub/cursor?machineId=fixture&projectId=example%2Fdemo",
        None,
        StatusCode::OK,
    )
    .await;
    assert!(state["cursor"].is_null());
}

#[tokio::test]
async fn adec_dataset_withholds_only_routes_crossing_a_loss_in_the_same_stream() {
    for late in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token, _) = app(dir.path());
        check_loss_scope(&app, &token, late).await;
    }
}

#[cfg(feature = "postgres")]
pub(super) fn postgres_storage(url: &str) -> Arc<dyn asrv_storage::StorageBackend> {
    let schema = format!(
        "asrv_test_{}",
        hex::encode(getrandom::u64().unwrap().to_le_bytes())
    );
    Arc::new(asrv_storage::PostgresStorageBackend::connect(url, &schema).unwrap())
}

#[cfg(feature = "postgres")]
pub(super) fn postgres_app(url: &str) -> (tempfile::TempDir, Router, String) {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app_with_storage(dir.path(), postgres_storage(url));
    (dir, app, token)
}

#[cfg(feature = "postgres")]
#[test]
fn adec_dataset_postgres_loss_scope() {
    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    // Drop the synchronous PostgreSQL pool outside the request runtime.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let storage = postgres_storage(&url);
    runtime.block_on(check_screened_task_losses(&storage));
    let (_dir, app, token) = postgres_app(&url);
    runtime.block_on(check_route_pages(&app, &token));
    let (_dir, app, token) = postgres_app(&url);
    runtime.block_on(check_changed_evidence(&app, &token));
    let (_dir, app, token) = postgres_app(&url);
    runtime.block_on(check_snapshot_retention(&app, &token));
    for late in [false, true] {
        let (_dir, app, token) = postgres_app(&url);
        runtime.block_on(check_loss_scope(&app, &token, late));
    }
    for lost in [false, true] {
        let (_dir, app, token) = postgres_app(&url);
        runtime.block_on(check_pre_route_rework(&app, &token, lost));
    }
}

#[tokio::test]
async fn adec_dataset_screened_tasks_leave_only_offset_losses() {
    let dir = tempfile::tempdir().unwrap();
    let storage: Arc<dyn asrv_storage::StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    check_screened_task_losses(&storage).await;
}

async fn check_screened_task_losses(storage: &Arc<dyn asrv_storage::StorageBackend>) {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app_with_storage(dir.path(), Arc::clone(storage));
    let rows: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 1 || r["taskId"] == 3)
        .collect();
    let mut hidden = rows[0].clone();
    let epoch = hidden["epoch"].as_str().unwrap().to_owned();
    ingest(&app, &token, "ahub", "fixture", PROJECT, rows).await;
    ingest(
        &app,
        &token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(1), shadow(3), outcome(3, "failed")],
    )
    .await;
    let control = request(&app, &token, URL, None, StatusCode::OK).await;
    assert_eq!(control[0]["outcomeLabel"], "completed_first_pass");
    assert_eq!(control[1]["outcomeLabel"], "failed");

    hidden["event"] = json!("reopened");
    hidden["state"] = json!("in_progress");
    hidden["offset"] = json!(4000);
    hidden["turnId"] = json!("TOKEN = fixture-secret-value");
    let mut second = hidden.clone();
    second["offset"] = json!(4010);
    let counts = request(
        &app,
        &token,
        "/v1/ingest/ahub",
        Some(
            json!({"machineId":"fixture","projectId":PROJECT,"rows":[hidden,second],
            "cursor":{"expected":null,"next":"after-screening"}}),
        ),
        StatusCode::OK,
    )
    .await;
    assert_eq!(counts["droppedSecret"], 2);
    assert_eq!(counts["uploaded"], 0);
    assert!(!counts.to_string().contains("fixture-secret-value"));
    // The range is stream-wide, including routes with explicit outcomes and no approval.
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
    let storage = Arc::clone(storage);
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            storage
                .ahub_cursor("fixture", &format!("ahub:{PROJECT}"))
                .unwrap()
                .as_deref(),
            Some("after-screening")
        );
        assert_eq!(
            storage.ahub_losses(PROJECT).unwrap(),
            [4000, 4010].map(|from| (
                "fixture".into(),
                asrv_storage::AhubLoss {
                    epoch: epoch.clone(),
                    from,
                    to: from + 1
                }
            ))
        );
        assert!(
            storage
                .ahub_kind_page(PROJECT, &["task", "route"], None, 1000)
                .unwrap()
                .iter()
                .all(|r| r.offset < 4000)
        );
    })
    .await
    .unwrap();
}

async fn check_loss_scope(app: &Router, token: &str, late: bool) {
    let mut rows: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 1)
        .collect();
    rows[0]["event"] = json!("backlogged");
    rows[0]["state"] = json!("backlog");
    let epoch = rows[0]["epoch"].clone();
    let start = rows[0]["offset"].as_u64().unwrap();
    let route = rows[1]["offset"].as_u64().unwrap();
    let approved = rows[3]["offset"].as_u64().unwrap();
    let mut confirmation = rows[3].clone();
    confirmation["event"] = json!("merge observed");
    ingest(app, token, "ahub", "fixture", PROJECT, rows).await;
    ingest(app, token, "adec", "fixture", PROJECT, vec![shadow(1)]).await;
    let control = request(app, token, URL, None, StatusCode::OK).await;
    assert_eq!(control[0]["outcomeLabel"], "completed_first_pass");

    let gap = if late {
        json!({"epoch":epoch,"from":approved+1,"to":approved+2})
    } else {
        json!({"epoch":epoch,"from":route+1,"to":approved})
    };
    for (machine, project, losses) in [
        ("other", PROJECT, json!([gap])),
        ("fixture", "other/project", json!([gap])),
        (
            "fixture",
            PROJECT,
            json!([
                {"epoch":"b".repeat(32),"from":route+1,"to":approved},
                {"epoch":epoch,"from":0,"to":start}
            ]),
        ),
    ] {
        request(
            app,
            token,
            "/v1/ingest/ahub",
            Some(json!({"machineId":machine,"projectId":project,"rows":[],"losses":losses})),
            StatusCode::OK,
        )
        .await;
        assert_eq!(
            request(app, token, URL, None, StatusCode::OK).await,
            control
        );
    }
    for _ in 0..2 {
        request(
            app,
            token,
            "/v1/ingest/ahub",
            Some(json!({"machineId":"fixture","projectId":PROJECT,"rows":[],"losses":[gap]})),
            StatusCode::OK,
        )
        .await;
        assert_eq!(
            request(app, token, URL, None, StatusCode::OK).await,
            json!([])
        );
    }
    // A later approved state cannot recover the review history inside the gap.
    confirmation["offset"] = json!(approved + 2);
    ingest(app, token, "ahub", "fixture", PROJECT, vec![confirmation]).await;
    assert!(paged(app, token).await.is_empty());
    assert_eq!(
        request(app, token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn adec_dataset_withholds_later_routes_when_pre_route_rework_is_lost() {
    for lost in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token, _) = app(dir.path());
        check_pre_route_rework(&app, &token, lost).await;
    }
}

// Follow even pages that produced no label. A discarded candidate or a
// partially read task can consume an entire page.
async fn paged(app: &Router, token: &str) -> Vec<Value> {
    let mut url = format!("{URL}&limit=1");
    let mut result = Vec::new();
    for _ in 0..100 {
        let page = request(app, token, &url, None, StatusCode::OK).await;
        let rows = page["rows"].as_array().unwrap();
        assert!(rows.len() <= 1);
        result.extend_from_slice(rows);
        if page["nextCursor"].is_null() {
            return result;
        }
        let next = page["nextCursor"].as_str().unwrap();
        url = format!("{URL}&limit=1&cursor={next}");
    }
    panic!("dataset cursor did not terminate");
}

#[tokio::test]
async fn adec_dataset_expired_deadlines_still_advance_routes_and_history() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let (app, token, policy) = app_with_storage(dir.path(), storage.clone());
    let events: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 1 || r["taskId"] == 2)
        .collect();
    // Each task has one route. Allow one page per event plus a final
    // history exhaustion check for each route.
    let max_pages = events.len() + 2;
    ingest(&app, &token, "ahub", "fixture", PROJECT, events).await;
    ingest(
        &app,
        &token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(1), shadow(2)],
    )
    .await;
    let expected = request(&app, &token, URL, None, StatusCode::OK).await;
    assert_eq!(expected.as_array().unwrap().len(), 2);

    let policy = policy.read().await;
    let mut scan = crate::adec_dataset::Scan::default();
    let snapshot = asrv_storage::DatasetSnapshot {
        project: PROJECT,
        revision: asrv_storage::StorageBackend::adec_dataset_revision(storage.as_ref(), PROJECT)
            .unwrap(),
    };
    let mut actual = Vec::new();
    let expired = Instant::now();
    for page in 1..=max_pages {
        let (rows, done) = scan
            .page(storage.as_ref(), snapshot, &policy, 16, expired)
            .unwrap();
        actual.extend(rows);
        if done {
            assert!(page > 1);
            assert_eq!(json!(actual), expected);
            return;
        }
    }
    panic!("an expired deadline stalled the dataset scan");
}

#[tokio::test]
async fn adec_dataset_pages_default_limit_and_ambiguous_claims() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    check_route_pages(&app, &token).await;
}

async fn check_route_pages(app: &Router, token: &str) {
    let mut rows: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 1)
        .collect();
    let template = rows.remove(1);
    let mut shadows = Vec::new();
    let mut expected = Vec::new();
    // Reverse log order, with a duplicate claim on either side of the
    // default route limit. An unapplied claim is still ambiguous.
    for n in (1..=260).rev() {
        let id = format!("{n:032x}");
        let mut route = template.clone();
        route["offset"] = json!(1500 + 260 - n);
        route["adecId"] = json!(id);
        let mut proposal = shadow(1);
        proposal["id"] = json!(id);
        if n == 256 {
            let mut duplicate = route.clone();
            duplicate["offset"] = json!(1762);
            duplicate["adecApplied"] = json!(false);
            rows.push(duplicate);
        } else if n == 257 {
            route.as_object_mut().unwrap().remove("adecApplied");
        } else {
            expected.push(id);
        }
        rows.push(route);
        shadows.push(proposal);
    }
    ingest(app, token, "ahub", "fixture", PROJECT, rows).await;
    ingest(app, token, "adec", "fixture", PROJECT, shadows).await;
    expected.reverse();
    let mut url = URL.to_owned();
    let mut ids = Vec::new();
    for page_number in 0..10 {
        let start = Instant::now();
        let page = request(app, token, &url, None, StatusCode::OK).await;
        assert!(start.elapsed() < std::time::Duration::from_secs(15));
        assert!(serde_json::to_vec(&page).unwrap().len() < 16 * 1024 * 1024);
        let items = page["rows"].as_array().unwrap();
        assert!(items.len() <= 256);
        for row in items {
            assert_eq!(row["outcomeLabel"], "completed_first_pass");
            ids.push(row["id"].as_str().unwrap().to_owned());
        }
        if page["nextCursor"].is_null() {
            assert!(page_number > 0);
            assert_eq!(ids, expected);
            return;
        }
        url = format!("{URL}&cursor={}", page["nextCursor"].as_str().unwrap());
    }
    panic!("too many requests");
}

#[tokio::test]
async fn adec_dataset_pins_evidence_during_collection() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    check_changed_evidence(&app, &token).await;
}

async fn check_changed_evidence(app: &Router, token: &str) {
    // Independent streams keep a late loss from masking other changes.
    let template: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 1)
        .collect();
    let mut events = Vec::new();
    let mut changes = Vec::new();
    let mut enrichments = Vec::new();
    let mut decisions = Vec::new();
    for id in 1..=9 {
        let mut rows = template.clone();
        for row in &mut rows {
            row["epoch"] = json!(format!("{id:032x}"));
        }
        rows[1]["adecId"] = json!(id.to_string().repeat(32));
        match id {
            3 => {
                let mut duplicate = rows[1].clone();
                duplicate["offset"] = json!(3000);
                changes.push(duplicate);
            }
            4 => {
                let mut reset = rows[0].clone();
                reset["offset"] = json!(3000);
                changes.push(reset);
            }
            5 => {
                enrichments.push(rows[1].clone());
                rows[1].as_object_mut().unwrap().remove("adecApplied");
            }
            6 => {
                enrichments.push(rows[3].clone());
                rows[3].as_object_mut().unwrap().remove("event");
            }
            9 => {
                // An existing anonymous row becomes a second claim.
                let mut duplicate = rows[1].clone();
                duplicate["offset"] = json!(3000);
                enrichments.push(duplicate.clone());
                duplicate.as_object_mut().unwrap().remove("adecId");
                duplicate.as_object_mut().unwrap().remove("adecApplied");
                rows.push(duplicate);
            }
            _ => {}
        }
        events.extend(rows);
        if id == 7 {
            decisions.push(outcome(id, "failed"));
        } else {
            decisions.push(shadow(id));
        }
    }
    ingest(app, token, "ahub", "fixture", PROJECT, events).await;
    ingest(app, token, "adec", "fixture", PROJECT, decisions).await;
    let expected = request(app, token, URL, None, StatusCode::OK).await;
    let ids = |rows: &Value| {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap().chars().next().unwrap())
            .collect::<String>()
    };
    assert_eq!(ids(&expected), "123489");
    let first = request(app, token, &format!("{URL}&limit=1"), None, StatusCode::OK).await;
    let mut actual = first["rows"].as_array().unwrap().clone();
    let mut next = first["nextCursor"].as_str().unwrap().to_owned();

    let mut late_route = template[1].clone();
    late_route["epoch"] = json!(format!("{:032x}", 1));
    late_route["offset"] = json!(1600);
    late_route["adecId"] = json!("a".repeat(32));
    changes.push(late_route);
    ingest(app, token, "ahub", "fixture", PROJECT, changes).await;
    ingest(app, token, "ahub", "fixture", PROJECT, enrichments).await;
    request(
        app,
        token,
        "/v1/ingest/ahub",
        Some(json!({
            "machineId":"fixture","projectId":PROJECT,"rows":[],
            "losses":[{"epoch":format!("{:032x}", 2),"from":9000,"to":9100}]
        })),
        StatusCode::OK,
    )
    .await;
    let mut late_shadow = shadow(1);
    late_shadow["id"] = json!("a".repeat(32));
    ingest(
        app,
        token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(7), outcome(8, "retried"), late_shadow],
    )
    .await;

    for n in 0..20 {
        let mut task = template[0].clone();
        task["offset"] = json!(10000 + n);
        ingest(app, token, "ahub", "fixture", PROJECT, vec![task]).await;
        let url = format!("{URL}&limit=1&cursor={next}");
        let page = request(app, token, &url, None, StatusCode::OK).await;
        actual.extend_from_slice(page["rows"].as_array().unwrap());
        if page["nextCursor"].is_null() {
            assert_eq!(json!(actual), expected);
            let fresh = request(app, token, URL, None, StatusCode::OK).await;
            assert_eq!(ids(&fresh), "15678a");
            assert_eq!(fresh[3]["outcomeLabel"], "failed");
            assert_eq!(fresh[4]["outcomeLabel"], "retried");
            return;
        }
        next = page["nextCursor"].as_str().unwrap().to_owned();
    }
    panic!("collection prevented export from completing");
}

#[tokio::test]
async fn adec_dataset_restarts_only_after_snapshot_history_expires() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    check_snapshot_retention(&app, &token).await;
}

async fn check_snapshot_retention(app: &Router, token: &str) {
    ingest(app, token, "ahub", "fixture", PROJECT, hub_rows()).await;
    ingest(
        app,
        token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(1), shadow(2)],
    )
    .await;
    let start = async || {
        let page = request(app, token, &format!("{URL}&limit=1"), None, StatusCode::OK).await;
        format!("{URL}&cursor={}", page["nextCursor"].as_str().unwrap())
    };
    let relabel = async |i: usize| {
        let mut row = outcome(
            2,
            if i.is_multiple_of(2) {
                "retried"
            } else {
                "failed"
            },
        );
        row["at"] = json!(format!("2026-12-15T10:10:00.{i:03}Z"));
        ingest(app, token, "adec", "fixture", PROJECT, vec![row]).await;
    };

    let oldest = start().await;
    let expires = start().await;
    relabel(0).await;
    let boundary = start().await;
    for i in 1..128 {
        relabel(i).await;
    }
    let retained = request(app, token, &oldest, None, StatusCode::OK).await;
    assert_eq!(
        retained["rows"][0]["outcomeLabel"],
        "completed_after_rework"
    );
    relabel(128).await;
    let conflict = request(app, token, &expires, None, StatusCode::CONFLICT).await;
    assert_eq!(conflict["error"], "dataset_changed");
    assert!(
        conflict["nextStep"]
            .as_str()
            .unwrap()
            .contains("Restart the export")
    );
    let retained = request(app, token, &boundary, None, StatusCode::OK).await;
    assert_eq!(retained["rows"][0]["outcomeLabel"], "retried");
}

#[tokio::test]
async fn adec_dataset_full_cursor_table_expires_only_the_oldest_export() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    ingest(&app, &token, "ahub", "fixture", PROJECT, hub_rows()).await;
    ingest(
        &app,
        &token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(1), shadow(2)],
    )
    .await;
    let expected = request(&app, &token, URL, None, StatusCode::OK).await;
    assert_eq!(expected.as_array().unwrap().len(), 2);

    // Leave the first page of each export outstanding, as interrupted clients do.
    let mut pending = Vec::new();
    for _ in 0..128 {
        let page = request(
            &app,
            &token,
            &format!("{URL}&limit=1"),
            None,
            StatusCode::OK,
        )
        .await;
        let cursor = page["nextCursor"].as_str().unwrap();
        pending.push(format!("{URL}&cursor={cursor}"));
    }
    assert_eq!(json!(paged(&app, &token).await), expected);

    let expired = request(&app, &token, &pending[0], None, StatusCode::BAD_REQUEST).await;
    assert_eq!(expired["error"], "invalid_dataset_cursor");
    assert!(expired["cause"].as_str().unwrap().contains("expired"));
    assert_eq!(
        expired["nextStep"],
        "Restart the export from its first page."
    );
    for url in &pending[1..] {
        let page = request(&app, &token, url, None, StatusCode::OK).await;
        assert_eq!(page["rows"], json!([expected[1]]));
        assert!(page["nextCursor"].is_null());
    }
}

#[tokio::test]
async fn adec_dataset_cursors_are_project_policy_and_request_bound() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, policy) = app(dir.path());
    ingest(&app, &token, "ahub", "fixture", PROJECT, hub_rows()).await;
    let first = request(
        &app,
        &token,
        &format!("{URL}&limit=1"),
        None,
        StatusCode::OK,
    )
    .await;
    let cursor = first["nextCursor"].as_str().unwrap();
    let next = format!("{URL}&cursor={cursor}");
    let other = format!("/v1/export/adec-dataset?projectId=other&cursor={cursor}");
    request(&app, &token, &other, None, StatusCode::BAD_REQUEST).await;
    let second = request(
        &app,
        &token,
        &format!("{next}&limit=1"),
        None,
        StatusCode::OK,
    )
    .await;
    request(&app, &token, &next, None, StatusCode::BAD_REQUEST).await;
    *policy.write().await = asrv_index::ScreenPolicy::new(&[], &["fast"]).unwrap();
    let next = format!("{URL}&cursor={}", second["nextCursor"].as_str().unwrap());
    request(&app, &token, &next, None, StatusCode::BAD_REQUEST).await;
}

async fn check_pre_route_rework(app: &Router, token: &str, lost: bool) {
    let mut rows: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 2)
        .collect();
    // Replace the reopening with a second route. Only the change request
    // between reviews shows that these are two distinct rounds.
    let mut later = rows[1].clone();
    later["offset"] = rows[4]["offset"].clone();
    later["adecId"] = "3".repeat(32).into();
    later["turnId"] = "later".into();
    rows[4] = later;
    let mut losses = Vec::new();
    if lost {
        let change = rows.remove(3);
        assert_eq!(change["event"], "changes_requested");
        losses.push(json!({
            "epoch":change["epoch"],"from":change["offset"],"to":rows[3]["offset"]
        }));
    }
    // More than one history slice before the change request. Each extra
    // observation is still part of the first review, not a new round.
    for offset in 422..445 {
        let mut review = rows[2].clone();
        review["offset"] = json!(offset);
        rows.push(review);
    }
    request(
        app,
        token,
        "/v1/ingest/ahub",
        Some(json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,"losses":losses})),
        StatusCode::OK,
    )
    .await;
    ingest(
        app,
        token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(2), shadow(3)],
    )
    .await;
    let result = request(app, token, URL, None, StatusCode::OK).await;
    assert_eq!(json!(paged(app, token).await), result);
    if lost {
        assert_eq!(result, json!([]));
    } else {
        let routes = result.as_array().unwrap();
        assert_eq!(routes.len(), 2);
        for row in routes {
            assert_eq!(row["outcomeLabel"], "completed_after_rework");
        }
    }
}

#[tokio::test]
async fn adec_dataset_matches_golden_after_replay_and_respects_active_policy() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, policy) = app(dir.path());
    let mut rows: Vec<_> = (1..=8).map(shadow).collect();
    rows[1]["alias"] = "review/large".into();
    rows[1]["margin"] = json!(0.75);
    rows[1].as_object_mut().unwrap().remove("effort");
    let mut decision: Value = serde_json::from_str(ADEC.lines().next().unwrap()).unwrap();
    decision["id"] = "9".repeat(32).into();
    decision["questionId"] = "ahub.task-model".into();
    decision["pii"] = false.into();
    rows.extend([
        decision,
        outcome(3, "failed"),
        outcome(4, "retried"),
        outcome(5, "failed"),
        outcome(6, "retried"),
        outcome(8, "completed"),
    ]);
    let golden: Vec<Value> = GOLDEN
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for _ in 0..2 {
        ingest(&app, &token, "ahub", "fixture", PROJECT, hub_rows()).await;
        ingest(&app, &token, "adec", "fixture", PROJECT, rows.clone()).await;
        let exported = request(&app, &token, URL, None, StatusCode::OK).await;
        assert_eq!(exported, json!(golden));
        assert_eq!(paged(&app, &token).await, golden);
    }
    // Even values admitted under an older policy are screened again on export.
    *policy.write().await = asrv_index::ScreenPolicy::new(&["review/large"], &["fast"]).unwrap();
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn adec_dataset_requires_owner_and_one_project_and_never_joins_across_scopes() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    let machine = crate::rotate_token(dir.path(), "collector", Some("fixture"), None)
        .unwrap()
        .token
        .unwrap();
    request(&app, &machine, URL, None, StatusCode::FORBIDDEN).await;
    for url in [
        "/v1/export/adec-dataset",
        "/v1/export/adec-dataset?projectId=one&projectId=two",
        "/v1/export/adec-dataset?projectId=one&limit=0",
        "/v1/export/adec-dataset?projectId=one&limit=257",
        "/v1/export/adec-dataset?projectId=one&cursor=invalid",
    ] {
        request(&app, &token, url, None, StatusCode::BAD_REQUEST).await;
    }
    ingest(&app, &token, "ahub", "fixture", PROJECT, hub_rows()).await;
    ingest(
        &app,
        &token,
        "adec",
        "fixture",
        "example/other",
        vec![shadow(1)],
    )
    .await;
    ingest(&app, &token, "adec", "other", PROJECT, vec![shadow(2)]).await;
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn adec_dataset_counts_transitions_into_review_and_respects_task_id_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    let mut rows: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 1)
        .collect();
    let mut again = rows[0].clone();
    again["event"] = json!("accepted");
    again["state"] = json!("in_progress");
    again["offset"] = json!(9997);
    let mut review = rows[2].clone();
    review["offset"] = json!(9998);
    rows[3]["offset"] = json!(9999);
    rows.extend([again, review]);
    ingest(&app, &token, "ahub", "fixture", PROJECT, rows.clone()).await;
    ingest(&app, &token, "adec", "fixture", PROJECT, vec![shadow(1)]).await;
    let result = request(&app, &token, URL, None, StatusCode::OK).await;
    assert_eq!(result[0]["outcomeLabel"], "completed_after_rework");
    let mut reset = rows[0].clone();
    reset["offset"] = json!(10000);
    reset["event"] = "proposed".into();
    reset["state"] = "proposed".into();
    let mut approval = rows[3].clone();
    approval["offset"] = json!(10001);
    ingest(
        &app,
        &token,
        "ahub",
        "fixture",
        PROJECT,
        vec![reset, approval],
    )
    .await;
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn adec_dataset_skips_incomplete_private_ambiguous_or_unreviewed_evidence() {
    for case in [
        "legacy",
        "private",
        "pii",
        "no-task",
        "ambiguous",
        "unknown-privacy",
        "bad-alias",
        "bad-effort",
        "bad-policy",
        "no-review",
        "bad-margin",
        "cancelled",
        "reopened",
        "other-epoch",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token, _) = app(dir.path());
        let mut rows: Vec<_> = hub_rows()
            .into_iter()
            .filter(|r| r["taskId"] == 1)
            .collect();
        let mut proposal = shadow(1);
        match case {
            "legacy" => {
                rows[0]
                    .as_object_mut()
                    .unwrap()
                    .retain(|k, _| !matches!(k.as_str(), "state" | "event" | "class"));
            }
            "private" => rows[1]["private"] = true.into(),
            "pii" => proposal["pii"] = true.into(),
            "no-task" => rows[1]["taskId"] = Value::Null,
            "ambiguous" => {
                let mut other = rows[1].clone();
                other["offset"] = json!(9999);
                other["taskId"] = json!(21);
                rows.push(other);
            }
            "unknown-privacy" => proposal["pii"] = Value::Null,
            "bad-alias" => proposal["alias"] = "invalid+alias".into(),
            "bad-effort" => proposal["effort"] = "high.effort".into(),
            "bad-policy" => proposal["policyId"] = "a".repeat(51).into(),
            "no-review" => {
                rows.pop();
            }
            "bad-margin" => proposal["margin"] = json!(1.01),
            "cancelled" => {
                rows[3]["event"] = "cancelled".into();
                rows[3]["state"] = "cancelled".into();
            }
            "reopened" => {
                let mut reopen = rows[3].clone();
                reopen["offset"] = json!(9999);
                reopen["event"] = "reopened".into();
                reopen["state"] = "in_progress".into();
                rows.push(reopen);
            }
            "other-epoch" => rows[3]["epoch"] = "b".repeat(32).into(),
            _ => unreachable!(),
        }
        ingest(&app, &token, "ahub", "fixture", PROJECT, rows).await;
        ingest(&app, &token, "adec", "fixture", PROJECT, vec![proposal]).await;
        assert_eq!(
            request(&app, &token, URL, None, StatusCode::OK).await,
            json!([]),
            "{case}"
        );
    }
}
