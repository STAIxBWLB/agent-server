//! Synthetic hub histories in the agent-hub v0.66.0 row shape.

use super::adec_dataset_tests::{app_with_storage, continued, ingest, request, sliced};
use super::*;
use serde_json::Value;
use std::sync::atomic::{AtomicUsize, Ordering};

const PROJECT: &str = "example/demo";
const URL: &str = "/v1/insights/specs?projectId=example%2Fdemo";
const EPOCH: &str = "03876007d28073e55187e0ea43aa8e93";

fn id(n: u8) -> String {
    format!("{n:02x}").repeat(32)
}

fn row(project: &str, offset: u64, kind: &str, task: u64) -> Value {
    json!({"schema":"agent-hub.events-export/v1","projectId":project,"epoch":EPOCH,
        "offset":offset,"at":"2026-12-17T00:00:00.000Z","kind":kind,"taskId":task,
        "pii":false,"private":false})
}

fn event(offset: u64, task: u64, event: &str, state: &str) -> Value {
    let mut row = row(PROJECT, offset, "task", task);
    row["event"] = event.into();
    row["state"] = state.into();
    row["class"] = "implement".into();
    row
}

// The exporter writes whole ratios as integers.
fn ratio(part: usize, whole: usize) -> Value {
    match part {
        0 => json!(0),
        n if n == whole => json!(1),
        n => json!(n as f64 / whole as f64),
    }
}

fn spec(offset: u64, task: u64, covering: &[u8], read: &[u8]) -> Value {
    let mut row = row(PROJECT, offset, "spec_read", task);
    let hits = read.iter().filter(|n| covering.contains(n)).count();
    if !read.is_empty() {
        row["turnId"] = "turn-1".into();
    }
    row["specsCoveringCount"] = covering.len().into();
    row["specsReadCount"] = read.len().into();
    row["specsReadRatio"] = ratio(hits, covering.len());
    row["specsRead"] = read
        .iter()
        .map(|n| json!({"id":id(*n),"sha256":id(200)}))
        .collect();
    row["specsCovering"] = covering.iter().map(|n| id(*n)).collect();
    row
}

fn skill(offset: u64, task: u64, available: &[u8], read: &[u8]) -> Value {
    let mut row = row(PROJECT, offset, "skill_read", task);
    row["turnId"] = "turn-1".into();
    row["skillsAvailableCount"] = available.len().into();
    row["skillsReadCount"] = read.len().into();
    row["skillsReadRatio"] = ratio(read.len(), available.len());
    row["skillsAvailable"] = available.iter().map(|n| id(*n)).collect();
    row["skillsRead"] = read
        .iter()
        .map(|n| json!({"id":id(*n),"sha256":id(200)}))
        .collect();
    row
}

fn item(n: u8, exposed: u64, read: u64, settled: u64, failed: u64) -> Value {
    let rate = |part: u64, whole: u64| (whole > 0).then(|| part as f64 / whole as f64);
    json!({"id":id(n),"exposedCount":exposed,"readCount":read,"readRate":rate(read, exposed),
        "unreadSettledCount":settled,"unreadFailedCount":failed,
        "unreadFailureRate":rate(failed, settled)})
}

/// A spec item, with the exposures that were stale and those without a measured state.
fn spec_item(counts: Value, stale: u64, unmeasured: u64) -> Value {
    let mut item = counts;
    item["staleSpecRefs"] = stale.into();
    item["unmeasuredSpecRefs"] = unmeasured.into();
    item
}

fn states(mut row: Value, states: &[(u8, &str)]) -> Value {
    row["specsFreshness"] = states
        .iter()
        .map(|(n, state)| json!({"id":id(*n),"state":state}))
        .collect();
    row
}

/// The report of one response, which a report continued row by row must equal.
async fn report(app: &Router, token: &str) -> Value {
    let whole = request(app, token, URL, None, StatusCode::OK).await;
    let (joined, requests) = continued(&sliced(app, 1), token, URL, None).await;
    assert!(requests > 10);
    assert_eq!(joined, whole);
    whole
}

async fn check_outcomes(app: &Router, token: &str) {
    let rows = vec![
        // 1: spec 1 is read before the approval, spec 2 never is.
        event(100, 1, "proposed", "proposed"),
        spec(110, 1, &[1, 2], &[]),
        skill(115, 1, &[8, 9], &[8]),
        // Its only read carries freshness, so a report that skipped it would differ.
        states(spec(120, 1, &[1, 2], &[1]), &[(1, "stale"), (2, "fresh")]),
        event(130, 1, "done", "in_review"),
        event(140, 1, "approved", "approved"),
        // 2: a rework precedes the read, and spec 3 appears only after it. The
        // follow-up review round is not a second failure.
        event(200, 2, "proposed", "proposed"),
        spec(210, 2, &[1], &[]),
        event(220, 2, "done", "in_review"),
        event(230, 2, "changes_requested", "changes_requested"),
        spec(240, 2, &[1, 3], &[1]),
        event(250, 2, "done", "in_review"),
        event(260, 2, "approved", "approved"),
        // 3: repeated rounds without any other rework event. Spec 4 is exposed
        // between the second and the third.
        event(300, 3, "proposed", "proposed"),
        event(310, 3, "done", "in_review"),
        event(320, 3, "accepted", "in_progress"),
        event(330, 3, "done", "in_review"),
        spec(340, 3, &[4], &[]),
        event(350, 3, "accepted", "in_progress"),
        event(360, 3, "done", "in_review"),
        event(370, 3, "approved", "approved"),
        // 4: unsettled, and its read names a spec that was never exposed.
        event(400, 4, "proposed", "proposed"),
        spec(410, 4, &[5], &[6]),
        // The number is reused: the new task has no receipt.
        event(420, 4, "proposed", "proposed"),
        // 5: approved, then reopened. The withdrawn approval is not the result.
        event(500, 5, "proposed", "proposed"),
        spec(510, 5, &[6], &[]),
        event(520, 5, "done", "in_review"),
        event(530, 5, "approved", "approved"),
        event(540, 5, "reopened", "in_progress"),
        event(550, 5, "done", "in_review"),
        event(560, 5, "approved", "approved"),
        // 6: sent back and not approved since, so it has no result yet.
        event(600, 6, "proposed", "proposed"),
        spec(610, 6, &[7], &[]),
        event(620, 6, "done", "in_review"),
        event(630, 6, "changes_requested", "changes_requested"),
    ];
    ingest(app, token, "ahub", "fixture", PROJECT, rows).await;
    let expected = json!({
        "projectId":PROJECT, "reviewFindingsStatus":"not_joined",
        "specs":{"measuredTaskCount":6,"excludedTaskCount":0,"withoutReceiptTaskCount":1,
            "items":[spec_item(item(1, 2, 2, 1, 1), 1, 1), spec_item(item(2, 1, 0, 1, 0), 0, 0),
                spec_item(item(3, 1, 0, 1, 0), 0, 1), spec_item(item(4, 1, 0, 1, 1), 0, 1),
                spec_item(item(5, 1, 0, 0, 0), 0, 1), spec_item(item(6, 1, 0, 1, 1), 0, 1),
                spec_item(item(7, 1, 0, 0, 0), 0, 1)]},
        "skills":{"measuredTaskCount":1,"excludedTaskCount":0,"withoutReceiptTaskCount":6,
            "items":[item(8, 1, 1, 0, 0), item(9, 1, 0, 1, 0)]},
    });
    assert_eq!(report(app, token).await, expected);

    // Another project repeats the same epoch, offsets and task numbers.
    let mut other = vec![
        event(100, 1, "proposed", "proposed"),
        spec(110, 1, &[1], &[]),
    ];
    for row in &mut other {
        row["projectId"] = "example/other".into();
    }
    ingest(app, token, "ahub", "fixture", "example/other", other).await;
    assert_eq!(report(app, token).await, expected);
    // Task 1 of another machine is a different task, here without a start.
    ingest(
        app,
        token,
        "ahub",
        "second",
        PROJECT,
        vec![event(1000, 1, "changes_requested", "changes_requested")],
    )
    .await;
    let result = report(app, token).await;
    assert_eq!(result["specs"]["excludedTaskCount"], 1);
    assert_eq!(result["specs"]["items"], expected["specs"]["items"]);
}

async fn check_exclusions(app: &Router, token: &str) {
    let mut private_task = event(210, 2, "accepted", "in_progress");
    private_task["private"] = true.into();
    let mut legacy = spec(310, 3, &[1], &[]);
    legacy.as_object_mut().unwrap().remove("specsCovering");
    let mut private_receipt = spec(410, 4, &[1], &[]);
    private_receipt["private"] = true.into();
    let mut pii_receipt = skill(510, 5, &[8], &[]);
    pii_receipt["pii"] = true.into();
    // Hidden receipts carry counts only.
    for (row, kind) in [
        (&mut private_receipt, "specs"),
        (&mut pii_receipt, "skills"),
    ] {
        let fields = row.as_object_mut().unwrap();
        fields.insert(format!("{kind}ReadRatio"), Value::Null);
        for field in [
            "specsRead",
            "specsCovering",
            "skillsAvailable",
            "skillsRead",
            "turnId",
        ] {
            fields.remove(field);
        }
    }
    let mut unobserved = row(PROJECT, 610, "skill_read", 6);
    unobserved["turnId"] = "turn-1".into();
    unobserved["skillsAvailableCount"] = "unobserved".into();
    unobserved["skillsReadCount"] = "unobserved".into();
    unobserved["skillsReadRatio"] = Value::Null;
    let rows = vec![
        // 1: no collected start.
        event(100, 1, "accepted", "in_progress"),
        spec(110, 1, &[1], &[]),
        event(200, 2, "proposed", "proposed"),
        private_task,
        spec(220, 2, &[1], &[]),
        event(300, 3, "proposed", "proposed"),
        legacy,
        spec(320, 3, &[1], &[]),
        event(400, 4, "proposed", "proposed"),
        private_receipt,
        skill(420, 4, &[8], &[]),
        event(500, 5, "proposed", "proposed"),
        pii_receipt,
        spec(520, 5, &[1], &[]),
        event(600, 6, "proposed", "proposed"),
        unobserved,
    ];
    ingest(app, token, "ahub", "fixture", PROJECT, rows).await;
    let result = report(app, token).await;
    // Specs: 1 to 4 are excluded, 5 is measured, 6 has no receipt.
    assert_eq!(
        result["specs"],
        json!({"measuredTaskCount":1,"excludedTaskCount":4,"withoutReceiptTaskCount":1,
            "items":[spec_item(item(1, 1, 0, 0, 0), 0, 1)]})
    );
    // Skills: 1, 2, 5 and 6 are excluded, 4 is measured, 3 has no receipt.
    assert_eq!(
        result["skills"],
        json!({"measuredTaskCount":1,"excludedTaskCount":4,"withoutReceiptTaskCount":1,
            "items":[item(8, 1, 0, 0, 0)]})
    );

    // A loss that ends after a start hides that task. The next one is intact. A report
    // that began before the loss sees it too.
    let begun = request(&sliced(app, 1), token, URL, None, StatusCode::ACCEPTED).await;
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,
        "rows":[event(900, 9, "proposed", "proposed"), spec(910, 9, &[1], &[])],
        "losses":[{"epoch":EPOCH,"from":700,"to":900}]});
    request(app, token, "/v1/ingest/ahub", Some(bundle), StatusCode::OK).await;
    let result = report(app, token).await;
    assert_eq!(
        result["specs"],
        json!({"measuredTaskCount":1,"excludedTaskCount":6,"withoutReceiptTaskCount":0,
            "items":[spec_item(item(1, 1, 0, 0, 0), 0, 1)]})
    );
    let cursor = begun["nextCursor"].as_str().map(str::to_owned);
    let (begun, _) = continued(&sliced(app, 1), token, URL, cursor).await;
    assert_eq!(begun, result);
}

async fn check_freshness(app: &Router, token: &str) {
    let start = |offset, task| event(offset, task, "proposed", "proposed");
    let mut hidden = event(630, 6, "accepted", "in_progress");
    hidden["private"] = true.into();
    let rows = vec![
        // 1: every state in one row, and spec 6 without an entry. The row with the
        // states follows a read, and a later row without them changes nothing.
        start(100, 1),
        spec(110, 1, &[1, 2, 3, 4, 5, 6], &[]),
        spec(120, 1, &[1, 2, 3, 4, 5, 6], &[2]),
        states(
            spec(130, 1, &[1, 2, 3, 4, 5, 6], &[]),
            &[
                (5, "unknown"),
                (4, "nonancestor"),
                (3, "unverified"),
                (2, "stale"),
                (1, "fresh"),
            ],
        ),
        spec(140, 1, &[1, 2, 3, 4, 5, 6], &[1]),
        // 2: no state at all.
        start(200, 2),
        spec(210, 2, &[1, 2], &[]),
        // 3: a second state for the same spec. The lower offset counts.
        start(300, 3),
        states(
            spec(310, 3, &[1, 2, 3], &[]),
            &[(1, "stale"), (2, "fresh"), (3, "unknown")],
        ),
        states(
            spec(320, 3, &[1, 2, 3], &[]),
            &[(1, "fresh"), (2, "stale"), (3, "stale")],
        ),
        // 4: spec 2 is stale again. The number is reused: the new task inherits no state.
        start(400, 4),
        states(spec(410, 4, &[2], &[]), &[(2, "stale")]),
        start(420, 4),
        spec(430, 4, &[2], &[]),
        // 5: spec 7 has no exposure with a measured state.
        start(500, 5),
        states(spec(510, 5, &[7], &[]), &[(7, "unverified")]),
        // 6: a private event excludes the task and its state.
        start(600, 6),
        states(spec(610, 6, &[2, 8], &[]), &[(2, "stale"), (8, "stale")]),
        hidden,
        skill(700, 5, &[9], &[9]),
    ];
    // The rows of task 3 arrive in the wrong order.
    let (late, rows): (Vec<_>, Vec<_>) = rows.into_iter().partition(|row| row["offset"] == 310);
    ingest(app, token, "ahub", "fixture", PROJECT, rows).await;
    ingest(app, token, "ahub", "fixture", PROJECT, late).await;
    let result = report(app, token).await;
    assert_eq!(
        result["specs"],
        json!({"measuredTaskCount":6,"excludedTaskCount":1,"withoutReceiptTaskCount":0,
            "items":[spec_item(item(1, 3, 1, 0, 0), 1, 1), spec_item(item(2, 5, 1, 0, 0), 2, 2),
                spec_item(item(3, 2, 0, 0, 0), 0, 2), spec_item(item(4, 1, 0, 0, 0), 0, 1),
                spec_item(item(5, 1, 0, 0, 0), 0, 1), spec_item(item(6, 1, 0, 0, 0), 0, 1),
                spec_item(item(7, 1, 0, 0, 0), 0, 1)]})
    );
    assert_eq!(result["skills"]["items"], json!([item(9, 1, 1, 0, 0)]));
}

#[tokio::test]
async fn spec_insights_count_stale_and_unmeasured_exposures() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let (app, token, _) = app_with_storage(dir.path(), storage);
    check_freshness(&app, &token).await;
}

#[tokio::test]
async fn spec_insights_count_reads_and_what_followed() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let (app, token, _) = app_with_storage(dir.path(), storage);
    check_outcomes(&app, &token).await;
}

#[tokio::test]
async fn spec_insights_exclude_what_cannot_be_measured() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let (app, token, _) = app_with_storage(dir.path(), storage);
    check_exclusions(&app, &token).await;
}

#[cfg(feature = "postgres")]
#[test]
fn spec_insights_match_on_postgres() {
    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    // Drop the synchronous PostgreSQL pool outside the request runtime.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_dir, app, token) = super::adec_dataset_tests::postgres_app(&url);
    runtime.block_on(check_outcomes(&app, &token));
    let (_dir, app, token) = super::adec_dataset_tests::postgres_app(&url);
    runtime.block_on(check_exclusions(&app, &token));
    let (_dir, app, token) = super::adec_dataset_tests::postgres_app(&url);
    runtime.block_on(check_freshness(&app, &token));
}

#[tokio::test]
async fn spec_insights_need_an_owner_and_one_project_and_call_no_model() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let provider = Router::new().fallback(move || {
        seen.fetch_add(1, Ordering::Relaxed);
        async { StatusCode::SERVICE_UNAVAILABLE }
    });
    let server = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("config.json"),
        json!({"activeSkillMiner":"fixture",
            "llmProviders":{"fixture":{"endpoint":endpoint,"model":"example-1","version":"1",
                "onPrem":true,"allowGatewayFallback":false,"acceptedResponseModels":["served-1"]}},
            "embeddingProviders":{"fixture":{"endpoint":endpoint,"model":"example-2",
                "version":"1","dimensions":2,"onPrem":true}}})
        .to_string(),
    )
    .unwrap();
    let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let (app, token, _) = app_with_storage(dir.path(), storage);
    let machine = crate::rotate_token(dir.path(), "collector", Some("fixture"), None)
        .unwrap()
        .token
        .unwrap();
    let refused = request(&app, &machine, URL, None, StatusCode::FORBIDDEN).await;
    assert_eq!(refused["error"], "owner_required");
    for url in [
        "/v1/insights/specs",
        "/v1/insights/specs?projectId=",
        "/v1/insights/specs?projectId=one&projectId=two",
        "/v1/insights/specs?projectId=one&window=7d",
    ] {
        request(&app, &token, url, None, StatusCode::BAD_REQUEST).await;
    }
    check_outcomes(&app, &token).await;
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    server.abort();
}
