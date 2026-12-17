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
    let token = crate::create_token(dir, None).unwrap().token.unwrap();
    let policy = Arc::new(RwLock::new(asrv_index::ScreenPolicy::default()));
    let app = router(AppState {
        data_dir: dir.into(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::clone(&policy),
        storage: Arc::new(SqliteStorageBackend::open(dir).unwrap()),
        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    (app, token, policy)
}

async fn request(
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

fn hub_rows() -> Vec<Value> {
    let mut rows: Vec<Value> = HUB
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let trailer = rows.pop().unwrap();
    assert_eq!(trailer["exported"], rows.len());
    assert_eq!(trailer["complete"], true);
    rows
}

fn shadow(id: u8) -> Value {
    let mut row: Value = serde_json::from_str(ADEC.lines().nth(1).unwrap()).unwrap();
    row["id"] = id.to_string().repeat(32).into();
    row["pii"] = false.into();
    row
}

fn outcome(id: u8, label: &str) -> Value {
    json!({"v":1,"kind":"outcome","id":id.to_string().repeat(32),
        "at":"2026-12-15T10:05:00.000Z","pii":false,"label":label})
}

async fn ingest(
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
