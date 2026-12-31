//! `POST /v1/ingest/ahub` round trips rows exported by agent-hub v0.58.0 and v0.62.0.

use tower::ServiceExt;

use super::*;

const PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.58.0-page.jsonl");
const V062_PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.62.0-page.jsonl");
const ADEC_PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-adec-route-page.jsonl");
const PROJECT: &str = "local:0123456789abcdef";

pub(super) async fn call(
    app: &Router,
    token: &str,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let response = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(method)
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

pub(super) fn app(dir: &std::path::Path) -> (Router, String) {
    app_with_policy(dir, asrv_index::ScreenPolicy::default())
}

pub(super) fn app_with_policy(
    dir: &std::path::Path,
    policy: asrv_index::ScreenPolicy,
) -> (Router, String) {
    let token = crate::create_token(dir, None).unwrap().token.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorageBackend::open(dir).unwrap());
    let app = router(AppState {
        data_dir: dir.to_owned(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::new(RwLock::new(policy)),
        storage,
        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    (app, token)
}

fn rows() -> (Vec<serde_json::Value>, serde_json::Value) {
    let mut lines: Vec<serde_json::Value> = PAGE
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let trailer = lines.pop().unwrap();
    (lines, trailer)
}

fn v062_rows() -> (Vec<serde_json::Value>, serde_json::Value) {
    let mut lines: Vec<serde_json::Value> = V062_PAGE
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let trailer = lines.pop().unwrap();
    (lines, trailer)
}

#[tokio::test]
async fn ahub_rows_round_trip_with_attribution_and_fence_the_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let (rows, trailer) = rows();
    let cursor_path = format!("/v1/ingest/ahub/cursor?machineId=fixture&projectId={PROJECT}");
    let (status, state) = call(&app, &token, "GET", &cursor_path, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(state["cursor"], serde_json::Value::Null);

    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,
        "cursor":{"expected":null,"next":trailer["nextCursor"]}});
    let (status, counts) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ahub",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 4);
    let (_, state) = call(&app, &token, "GET", &cursor_path, None).await;
    assert_eq!(state["cursor"], trailer["nextCursor"]);

    // Replaying from the old cursor is fenced; without a cursor it dedupes.
    let (status, _) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ahub",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let mut replay = bundle.clone();
    replay.as_object_mut().unwrap().remove("cursor");
    let (status, counts) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ahub",
        Some(replay.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        (counts["uploaded"].clone(), counts["deduped"].clone()),
        (json!(0), json!(4))
    );

    // A changed row at the same stream position is refused.
    replay["rows"][1]["usage"]["tokens"] = json!(1);
    let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(replay)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "entry_conflict");
}

#[tokio::test]
async fn ahub_v062_optional_fields_round_trip_and_dedupe() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let (rows, _) = v062_rows();
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
    let (status, counts) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ahub",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"].as_u64(), Some(2));
    assert_eq!(counts["deduped"].as_u64(), Some(0));

    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"].as_u64(), Some(0));
    assert_eq!(counts["deduped"].as_u64(), Some(2));
}

fn adec_rows() -> Vec<serde_json::Value> {
    let mut lines: Vec<serde_json::Value> = ADEC_PAGE
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    lines.pop().unwrap();
    lines
}

#[tokio::test]
async fn ahub_adec_route_fields_round_trip_and_dedupe() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let rows = adec_rows();
    assert_eq!(rows[0]["adecApplied"], json!(true));
    assert!(rows[1].get("adecId").is_some() && rows[1].get("adecApplied").is_none());
    assert!(rows[2].get("adecId").is_none());
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
    let (status, counts) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ahub",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"].as_u64(), Some(3));
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"].as_u64(), Some(0));
    assert_eq!(counts["deduped"].as_u64(), Some(3));
}

#[tokio::test]
async fn ahub_adec_route_fields_are_refused_out_of_contract() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let rows = adec_rows();
    let (v062, _) = v062_rows();
    let mut cases = Vec::new();
    let mut unknown = rows.clone();
    unknown[0]["adecMargin"] = json!(1);
    cases.push(unknown);
    for bad in [
        json!("0123456789ABCDEF0123456789ABCDEF"),
        json!("0123456789abcdef"),
        json!("0123456789abcdef0123456789abcdefaa"),
        json!("g123456789abcdef0123456789abcdef"),
        json!(7),
    ] {
        let mut malformed = rows.clone();
        malformed[0]["adecId"] = bad;
        cases.push(malformed);
    }
    let mut applied_alone = rows.clone();
    applied_alone[2]["adecApplied"] = json!(false);
    cases.push(applied_alone);
    let mut applied_text = rows.clone();
    applied_text[0]["adecApplied"] = json!("true");
    cases.push(applied_text);
    for index in [0, 1] {
        let mut other_kind = v062.clone();
        other_kind[index]["adecId"] = json!("0123456789abcdef0123456789abcdef");
        cases.push(other_kind);
        let mut other_kind = v062.clone();
        other_kind[index]["adecId"] = json!("0123456789abcdef0123456789abcdef");
        other_kind[index]["adecApplied"] = json!(true);
        cases.push(other_kind);
    }
    let mut pii_id = rows.clone();
    pii_id[1]["pii"] = json!(true);
    cases.push(pii_id);
    let mut pii_both = rows.clone();
    pii_both[0]["pii"] = json!(true);
    cases.push(pii_both);
    for rows in cases {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "invalid_ahub_bundle");
    }
}

#[tokio::test]
async fn ahub_v062_provider_and_served_model_are_screened() {
    for (field, value) in [
        ("provider", format!("ghp_{}", "a".repeat(30))),
        ("servedModel", format!("sk-{}", "a".repeat(24))),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token) = app(dir.path());
        let (mut rows, _) = v062_rows();
        rows[1][field] = json!(value);
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(counts["droppedSecret"], 1);
        assert_eq!(counts["uploaded"], 1);
    }
}

/// Explicit JSON nulls are read as absent, the same as for the v0.62.0 fields: the row
/// is stored without the key under the hash of the absent form. A null `adecId` still
/// makes a present `adecApplied` an orphan and is refused.
#[tokio::test]
async fn ahub_adec_explicit_nulls_read_as_absent() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let mut rows = adec_rows();
    rows[1]["adecApplied"] = json!(null);
    rows[2]["adecId"] = json!(null);
    rows[2]["adecApplied"] = json!(null);
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 3);
    // The fixture without nulls has the same content hashes: a pure dedupe.
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":adec_rows()});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(
        (counts["uploaded"].clone(), counts["deduped"].clone()),
        (json!(0), json!(3))
    );

    let mut orphan = adec_rows();
    orphan[0]["adecId"] = json!(null);
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":orphan});
    let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "invalid_ahub_bundle");
}

/// #115 AC6 over HTTP: a stored `adecApplied: false` refuses `true`, a changed `adecId`
/// alone is refused, the unchanged original still dedupes, and explicit null behaves
/// exactly like omission, including a flag without an ID.
#[tokio::test]
async fn ahub_adec_http_replay_conflicts_and_dedupes() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let push = |rows: Vec<serde_json::Value>| {
        let app = app.clone();
        let token = token.clone();
        async move {
            let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
            call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await
        }
    };
    let mut original = adec_rows()[0].clone();
    original["adecApplied"] = json!(false);
    let (status, counts) = push(vec![original.clone()]).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 1);

    let mut applied = original.clone();
    applied["adecApplied"] = json!(true);
    let mut changed_id = original.clone();
    changed_id["adecId"] = json!("fedcba9876543210fedcba9876543210");
    for changed in [applied, changed_id] {
        let (status, body) = push(vec![changed]).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"], "entry_conflict");
    }
    let (status, counts) = push(vec![original]).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(
        (counts["uploaded"].clone(), counts["deduped"].clone()),
        (json!(0), json!(1))
    );

    // Explicit null and omission store the same row: each form dedupes the other.
    let rows = adec_rows();
    let id_only = rows[1].clone();
    let mut id_null_flag = id_only.clone();
    id_null_flag["adecApplied"] = json!(null);
    let bare = rows[2].clone();
    let mut bare_nulls = bare.clone();
    bare_nulls["adecId"] = json!(null);
    bare_nulls["adecApplied"] = json!(null);
    let (status, counts) = push(vec![id_null_flag.clone(), bare_nulls.clone()]).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 2);
    for rows in [vec![id_only, bare], vec![id_null_flag, bare_nulls]] {
        let (status, counts) = push(rows).await;
        assert_eq!(status, StatusCode::OK, "{counts}");
        assert_eq!(
            (counts["uploaded"].clone(), counts["deduped"].clone()),
            (json!(0), json!(2))
        );
    }

    // A non-null flag without an ID is refused whether the ID is omitted or null.
    for id in [None, Some(json!(null))] {
        let mut orphan = rows[2].clone();
        orphan["adecApplied"] = json!(true);
        if let Some(id) = id {
            orphan["adecId"] = id;
        }
        let (status, body) = push(vec![orphan]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "invalid_ahub_bundle");
    }
}

#[tokio::test]
async fn ahub_adec_id_is_screened() {
    let dir = tempfile::tempdir().unwrap();
    let id = "0123456789abcdef0123456789abcdef";
    let policy = asrv_index::ScreenPolicy::new(&[], &[id]).unwrap();
    let (app, token) = app_with_policy(dir.path(), policy);
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":adec_rows()});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["droppedPii"], 1, "{counts}");
    assert_eq!(counts["uploaded"], 2);
}

#[tokio::test]
async fn ahub_ingest_refuses_text_foreign_projects_bad_epochs_and_other_machines() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let (old_rows, _) = rows();
    let mut with_text = old_rows.clone();
    with_text[0]["body"] = json!("event prose");
    let mut foreign = old_rows.clone();
    foreign[0]["projectId"] = json!("local:other");
    let mut epoch = old_rows.clone();
    epoch[0]["epoch"] = json!("session-1");
    let mut schema = old_rows.clone();
    schema[0]["schema"] = json!("agent-hub.events-export/v2");
    for rows in [with_text, foreign, epoch, schema] {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid_ahub_bundle");
    }

    let (v062, _) = v062_rows();
    let mut invalid_event = v062.clone();
    invalid_event[0]["event"] = json!("arbitrary event text");
    let mut invalid_state = v062.clone();
    invalid_state[0]["state"] = json!("finished");
    let mut invalid_class = v062.clone();
    invalid_class[0]["class"] = json!("unknown");
    let mut invalid_provider = v062.clone();
    invalid_provider[1]["provider"] = json!("not a label");
    let mut invalid_served_model = v062.clone();
    invalid_served_model[1]["servedModel"] = json!("m".repeat(161));
    let mut wrong_task_field = v062.clone();
    wrong_task_field[0]["provider"] = json!("synthetic-provider");
    let mut wrong_usage_field = v062.clone();
    wrong_usage_field[1]["class"] = json!("implement");
    let pii_rows = old_rows.clone();
    let mut pii_cases = Vec::new();
    for (field, value) in [
        ("event", json!("done")),
        ("state", json!("approved")),
        ("class", json!("implement")),
        ("provider", json!("synthetic-provider")),
        ("servedModel", json!("synthetic-model-1")),
    ] {
        let mut pii = pii_rows.clone();
        pii[3][field] = value;
        pii_cases.push(pii);
    }
    for rows in [
        invalid_event,
        invalid_state,
        invalid_class,
        invalid_provider,
        invalid_served_model,
        wrong_task_field,
        wrong_usage_field,
    ]
    .into_iter()
    .chain(pii_cases)
    {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "invalid_ahub_bundle");
    }
    let machine = crate::rotate_token(dir.path(), "machine-one", Some("machine-one"), None)
        .unwrap()
        .token
        .unwrap();
    let bundle = json!({"machineId":"machine-two","projectId":PROJECT,"rows":old_rows.clone()});
    let (status, body) = call(&app, &machine, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "machine_forbidden");

    let mut secret = old_rows.clone();
    secret[1]["turnId"] = json!("TOKEN = fixture-secret-value");
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":secret});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(counts["droppedSecret"], 1);
    assert_eq!(counts["uploaded"], 3);
}

const SPEC_PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.65.0-spec.jsonl");
const COVERING_PAGE: &str =
    include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.66.0-spec.jsonl");
// Synthetic: no agent-hub release writes `specsFreshness` yet.
const FRESHNESS_PAGE: &str =
    include_str!("../../../asrv-cli/tests/fixtures/ahub-specs-freshness-page.jsonl");
const SKILL_PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.65.0-skill.jsonl");

fn receipt_rows(page: &str) -> Vec<serde_json::Value> {
    let mut rows: Vec<_> = page
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows.pop();
    rows
}

#[tokio::test]
async fn ahub_receipts_round_trip_and_replay_as_distinct_snapshots() {
    for page in [SPEC_PAGE, COVERING_PAGE, FRESHNESS_PAGE, SKILL_PAGE] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token) = app(dir.path());
        let rows = receipt_rows(page);
        let trailer: serde_json::Value =
            serde_json::from_str(page.lines().last().unwrap()).unwrap();
        let mut bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,
            "cursor":{"expected":null,"next":trailer["nextCursor"]}});
        for (uploaded, deduped) in [(rows.len(), 0), (0, rows.len())] {
            let (status, counts) = call(
                &app,
                &token,
                "POST",
                "/v1/ingest/ahub",
                Some(bundle.clone()),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{counts}");
            assert_eq!(counts["uploaded"], uploaded);
            assert_eq!(counts["deduped"], deduped);
            bundle.as_object_mut().unwrap().remove("cursor");
        }
        // A different digest on the same snapshot conflicts even if its counts match.
        let field = if rows[3]["kind"] == "spec_read" {
            "specsRead"
        } else {
            "skillsRead"
        };
        bundle["rows"][3][field][0]["sha256"] = json!("a".repeat(64));
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "entry_conflict");
    }
}

#[tokio::test]
async fn ahub_covering_replay_deduplicates_a_rounded_row() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let mut new = receipt_rows(COVERING_PAGE)[3].clone();
    let mut ids: Vec<_> = (0..10).map(|i| json!(format!("{i:064x}"))).collect();
    ids.push(new["specsRead"][1]["id"].clone());
    new["specsCovering"] = json!(ids);
    new["specsCoveringCount"] = json!(11);
    new["specsReadRatio"] = json!(1.0 / 11.0);
    let mut fresh = new.clone();
    fresh["specsFreshness"] = json!([{"id":new["specsCovering"][0],"state":"stale"}]);
    // Asrv 0.7.4 and earlier rounded the ratio and never stored either field.
    let mut old = new.clone();
    old.as_object_mut().unwrap().remove("specsCovering");
    old["specsReadRatio"] = json!(0.09090909090909093);
    assert_ne!(old["specsReadRatio"], new["specsReadRatio"]);
    for (row, uploaded) in [(&old, 1), (&new, 0), (&fresh, 0), (&old, 0)] {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":[row]});
        let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::OK, "{counts}");
        assert_eq!(counts["uploaded"], uploaded);
        assert_eq!(counts["deduped"], 1 - uploaded);
    }
}

#[tokio::test]
async fn ahub_freshness_replays_in_either_direction_but_a_changed_state_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let full = receipt_rows(FRESHNESS_PAGE)[2].clone();
    let mut without = full.clone();
    without.as_object_mut().unwrap().remove("specsFreshness");
    let mut changed = full.clone();
    changed["specsFreshness"][0]["state"] = json!("stale");
    assert_ne!(changed, full);
    // The conflict after the older replay shows that the fuller row was kept.
    for (row, expected) in [
        (&without, Some(1)),
        (&full, Some(0)),
        (&without, Some(0)),
        (&changed, None),
        (&full, Some(0)),
    ] {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":[row]});
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        if let Some(uploaded) = expected {
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["uploaded"], uploaded);
            assert_eq!(body["deduped"], 1 - uploaded);
        } else {
            assert_eq!(status, StatusCode::CONFLICT);
            assert_eq!(body["error"], "entry_conflict");
        }
    }
}

async fn receipt_refused(app: &Router, token: &str, row: serde_json::Value) -> serde_json::Value {
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":[rows().0[0],row],
        "cursor":{"expected":null,"next":"must-not-advance"}});
    let (status, body) = call(app, token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "invalid_ahub_bundle");
    let cursor = format!("/v1/ingest/ahub/cursor?machineId=fixture&projectId={PROJECT}");
    let (status, state) = call(app, token, "GET", &cursor, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(state, json!({"cursor":null}));
    body
}

#[tokio::test]
async fn ahub_invalid_receipts_reject_the_page_without_echo_or_cursor_movement() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let spec = receipt_rows(SPEC_PAGE);
    let covering = receipt_rows(COVERING_PAGE);
    let freshness = receipt_rows(FRESHNESS_PAGE);
    let skill = receipt_rows(SKILL_PAGE);
    let ids = covering[3]["specsCovering"].as_array().unwrap();
    // Same size, but holding both reads: the ratio would be 2/3, not 1/3.
    let mut both = ids.clone();
    let outside = both
        .iter()
        .position(|id| *id != covering[3]["specsRead"][1]["id"])
        .unwrap();
    both[outside] = covering[3]["specsRead"][0]["id"].clone();
    let mut cases = Vec::new();
    for (base, key, bad) in [
        (&spec[0], "specsReadRatio", json!(null)),
        (&spec[0], "skillsRead", json!([])),
        (&spec[1], "skillsReadCount", json!(0)),
        (&spec[1], "specsCoveringCount", json!(65)),
        (&spec[1], "specsReadRatio", json!(1)),
        (&spec[1], "specsCovering", json!(["raw"])),
        (&covering[0], "specsCovering", json!([])),
        (&covering[1], "specsCovering", json!(null)),
        (&covering[1], "specsCovering", json!([])),
        (&covering[3], "specsCovering", json!(ids[..2])),
        (
            &covering[3],
            "specsCovering",
            json!([ids[0], ids[1], ids[1]]),
        ),
        (
            &covering[3],
            "specsCovering",
            json!([ids[0], ids[1], "raw"]),
        ),
        (
            &covering[3],
            "specsCovering",
            json!([ids[0], ids[1], "A".repeat(64)]),
        ),
        (&covering[3], "specsCovering", json!(both)),
        (&covering[3], "specsReadRatio", json!(0)),
        // One representable step away: rows without the field tolerate it, these do not.
        (
            &covering[3],
            "specsReadRatio",
            json!((1.0_f64 / 3.0).next_up()),
        ),
        (&covering[4], "specsCovering", json!([ids[0]])),
        (&covering[5], "specsCovering", json!([ids[0]])),
        (&covering[6], "specsCovering", json!(ids)),
        (&skill[1], "specsCovering", json!([])),
        (&spec[2], "turnId", json!(null)),
        (&spec[2], "specsReadRatio", json!(0.5)),
        (&spec[3], "specsReadCount", json!(1)),
        (&spec[3], "private", json!(true)),
        (&spec[4], "specsReadRatio", json!(0)),
        (&spec[5], "specsRead", json!([])),
        (&spec[5], "specsReadCount", json!(65)),
        (&spec[6], "turnId", json!("turn")),
        (&spec[6], "specsReadRatio", json!(0)),
        (&skill[1], "skillsAvailableCount", json!(0)),
        (&skill[1], "skillsReadCount", json!("unknown")),
        (&skill[1], "skillsReadRatio", json!(0)),
        (&skill[1], "skillsAvailable", json!([])),
        (&skill[2], "taskId", json!(null)),
        (&skill[2], "turnId", json!("invalid turn")),
        (&skill[2], "turnId", json!(null)),
        (&skill[2], "skillsAvailableCount", json!(4)),
        (&skill[3], "skillsReadRatio", json!(0.5)),
        (&skill[3], "skillsReadRatio", json!(null)),
        (&skill[3], "skillsReadCount", json!(2)),
        (&skill[3], "pii", json!(true)),
        (&skill[4], "usage", json!({"tokens":1})),
        (&skill[5], "skillsReadRatio", json!(0)),
        (&skill[5], "skillsRead", json!(null)),
        (&skill[6], "skillsRead", json!([])),
        (&skill[6], "skillsAvailableCount", json!(129)),
        (&skill[6], "skillsReadCount", json!(4)),
        (&skill[7], "turnId", json!("turn")),
        (&skill[7], "skillsReadRatio", json!(0)),
        (&skill[7], "skillsAvailable", json!([])),
    ] {
        let mut row = base.clone();
        row[key] = bad;
        cases.push(row);
    }
    for (base, field, ratio) in [
        (&spec[3], "specsRead", "specsReadRatio"),
        (&skill[4], "skillsRead", "skillsReadRatio"),
    ] {
        let mut missing = base.clone();
        missing.as_object_mut().unwrap().remove(ratio);
        cases.push(missing);
        let mut repeated = base.clone();
        repeated[field][1]["id"] = base[field][0]["id"].clone();
        cases.push(repeated);
        let mut tuple = base.clone();
        tuple[field][0] = json!([base[field][0]["id"], base[field][0]["sha256"]]);
        cases.push(tuple);
        for (key, bad) in [
            ("id", "raw-id".to_owned()),
            ("sha256", "A".repeat(64)),
            ("text", "private detail".to_owned()),
        ] {
            let mut row = base.clone();
            row[field][0][key] = json!(bad);
            cases.push(row);
        }
    }
    let mut outside = skill[3].clone();
    outside["skillsRead"][0]["id"] = json!("a".repeat(64));
    cases.push(outside);
    for bad in [json!("raw-id"), skill[2]["skillsAvailable"][1].clone()] {
        let mut invalid = skill[2].clone();
        invalid["skillsAvailable"][0] = bad;
        cases.push(invalid);
    }
    let mut oversized = skill[2].clone();
    oversized["skillsAvailableCount"] = json!(129);
    oversized["skillsAvailable"] = json!((0..129).map(|i| format!("{i:064x}")).collect::<Vec<_>>());
    cases.push(oversized);
    let fresh = &freshness[2];
    let (id, other) = (&ids[0], &ids[1]);
    let entry = json!({"id":id,"state":"fresh"});
    let too_many: Vec<_> = (0..65)
        .map(|i| json!({"id":format!("{i:064x}"),"state":"fresh"}))
        .collect();
    for bad in [
        json!(null),
        json!([]),
        json!({}),
        json!(too_many),
        json!([null]),
        json!([[id, "fresh"]]),
        json!([{"id":id}]),
        json!([{"state":"fresh"}]),
        json!([{"id":id,"state":"fresh","path":"private detail"}]),
        json!([{"id":id,"state":null}]),
        json!([{"id":id,"state":"Stale"}]),
        json!([{"id":id,"state":"private detail"}]),
        json!([{"id":"raw-id","state":"fresh"}]),
        json!([{"id":id.as_str().unwrap().to_uppercase(),"state":"fresh"}]),
        json!([{"id":"a".repeat(64),"state":"fresh"}]),
        json!([entry, {"id":other,"state":"fresh"}, {"id":id,"state":"stale"}]),
    ] {
        let mut row = fresh.clone();
        row["specsFreshness"] = bad;
        cases.push(row);
    }
    let mut unknown = fresh.clone();
    unknown["specsFresh"] = json!([entry]);
    cases.push(unknown);
    // Only a public spec receipt that names its covering IDs can carry the field.
    for base in [
        &spec[0],
        &spec[1],
        &covering[4],
        &covering[5],
        &covering[6],
        &skill[3],
    ] {
        let mut row = base.clone();
        row["specsFreshness"] = json!([entry]);
        cases.push(row);
    }
    for row in cases {
        let body = receipt_refused(&app, &token, row).await;
        assert_eq!(body, json!({"error":"invalid_ahub_bundle"}));
    }
    // A `Value` cannot hold a repeated key, so decode that row from text.
    let line = fresh.to_string();
    let state = r#""state":"fresh""#;
    let repeated = line.replacen(state, &format!("{state},{state}"), 1);
    assert_ne!(repeated, line);
    assert!(serde_json::from_str::<crate::ingest::AhubRow>(&line).is_ok());
    assert!(serde_json::from_str::<crate::ingest::AhubRow>(&repeated).is_err());
    // The valid prefix of each rejected page also stayed out of storage.
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":[rows().0[0]]});
    let (_, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(counts["uploaded"], 1);
}

#[tokio::test]
async fn ahub_receipts_screen_all_exported_strings_before_advancing() {
    let skill = receipt_rows(SKILL_PAGE);
    let spec = receipt_rows(SPEC_PAGE);
    let covering = receipt_rows(COVERING_PAGE);
    let freshness = receipt_rows(FRESHNESS_PAGE);
    for (row, needle) in [
        (&skill[1], "unobserved"),
        (&skill[2], skill[2]["skillsAvailable"][0].as_str().unwrap()),
        (
            &skill[3],
            skill[3]["skillsRead"][0]["sha256"].as_str().unwrap(),
        ),
        (&spec[2], spec[2]["specsRead"][0]["id"].as_str().unwrap()),
        (
            &covering[1],
            covering[1]["specsCovering"][0].as_str().unwrap(),
        ),
        (
            &spec[2],
            spec[2]["specsRead"][0]["sha256"].as_str().unwrap(),
        ),
        (&freshness[2], "unverified"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let policy = asrv_index::ScreenPolicy::new(&[], &[needle]).unwrap();
        let (app, token) = app_with_policy(dir.path(), policy);
        let body = receipt_refused(&app, &token, row.clone()).await;
        assert!(
            body["cause"]
                .as_str()
                .unwrap()
                .contains("receipt failed screening")
        );
        let next = body["next"].as_str().unwrap();
        for hint in [
            "config.json",
            "denyPaths",
            "piiPatterns",
            "cursor was kept",
            "resume",
        ] {
            assert!(next.contains(hint), "{body}");
        }
        assert!(!body.to_string().contains(needle));
    }
}
