//! The pinned agent-hub v0.64.0 routes with synthetic usage rows.

use super::adec_dataset_tests::{
    app_with_storage, continued, hub_rows, ingest, outcome, request, send, shadow, sliced,
};
use super::*;
use serde_json::Value;
use std::sync::atomic::{AtomicUsize, Ordering};

const PROJECT: &str = "example/demo";
const URL: &str = "/v1/insights/routing?projectId=example%2Fdemo";
const DATASET: &str = "/v1/export/adec-dataset?projectId=example%2Fdemo";

/// A hub row of another kind for turn `turn`, at an offset the fixture leaves free.
fn hub(offset: u64, kind: &str, turn: &str) -> Value {
    let mut row = hub_rows().swap_remove(0);
    for key in ["taskId", "event", "state", "class"] {
        row.as_object_mut().unwrap().remove(key);
    }
    row["offset"] = offset.into();
    row["kind"] = kind.into();
    row["turnId"] = turn.into();
    row
}

fn usage(offset: u64, turn: &str, counts: [u64; 2]) -> Value {
    let mut row = hub(offset, "usage", turn);
    row["usage"] = json!({"inputTokens":counts[0],"outputTokens":counts[1],
        "totalTokens":counts[0] + counts[1]});
    row
}

fn tokens(sum: Option<u64>, known: u64, unknown: u64) -> Value {
    json!({"sum":sum,"knownSum":known,"unknownRoutes":unknown})
}

fn decisions() -> Vec<Value> {
    // One alias under two policies, with and without an effort, and a second alias.
    let mut rows: Vec<_> = (1..=8).map(shadow).collect();
    rows[1].as_object_mut().unwrap().remove("effort");
    rows[2]["policyId"] = "review".into();
    rows[7]["alias"] = "strong".into();
    rows.extend([
        outcome(3, "failed"),
        outcome(4, "retried"),
        outcome(8, "failed"),
    ]);
    rows
}

async fn check_groups(app: &Router, token: &str) {
    let mut rows = hub_rows();
    // Turn 1 reports usage twice, and its token row repeats the same work.
    let mut repeated = hub(9000, "tokens", "t1");
    repeated["usage"] = json!({"tokens":165});
    rows.extend([
        usage(9001, "t1", [100, 10]),
        usage(9002, "t1", [50, 5]),
        repeated,
        usage(9003, "t2", [7, 3]),
        // Turn 3 has no usage. Another route shares turn 4.
        usage(9004, "t4", [1000, 1000]),
        usage(9008, "t8", [20, 2]),
        hub(9005, "route", "t4"),
    ]);
    ingest(app, token, "ahub", "fixture", PROJECT, rows).await;
    ingest(app, token, "adec", "fixture", PROJECT, decisions()).await;
    // The same turn name on another machine or in another project is another turn.
    let other = vec![usage(9006, "t1", [900, 900])];
    ingest(app, token, "ahub", "other", PROJECT, other).await;
    let mut other = hub_rows();
    other.push(usage(9001, "t1", [900, 900]));
    for row in &mut other {
        row["projectId"] = "example/other".into();
    }
    ingest(app, token, "ahub", "third", "example/other", other).await;
    ingest(app, token, "adec", "third", "example/other", decisions()).await;

    let result = request(app, token, URL, None, StatusCode::OK).await;
    assert_eq!(
        result,
        json!({"projectId":PROJECT,"unlabelledRoutes":3,"groups":[
            {"policyId":"coding","alias":"fast","effort":null,"routes":1,
                "completedFirstPass":0,"completedAfterRework":1,"failed":0,"retried":0,
                "inputTokens":tokens(Some(7), 7, 0),"outputTokens":tokens(Some(3), 3, 0),
                "totalTokens":tokens(Some(10), 10, 0),
                "spendUsd":null,"spendStatus":"not_recorded"},
            {"policyId":"coding","alias":"fast","effort":"low","routes":2,
                "completedFirstPass":1,"completedAfterRework":0,"failed":0,"retried":1,
                "inputTokens":tokens(None, 150, 1),"outputTokens":tokens(None, 15, 1),
                "totalTokens":tokens(None, 165, 1),
                "spendUsd":null,"spendStatus":"not_recorded"},
            {"policyId":"coding","alias":"strong","effort":"low","routes":1,
                "completedFirstPass":0,"completedAfterRework":0,"failed":1,"retried":0,
                "inputTokens":tokens(Some(20), 20, 0),"outputTokens":tokens(Some(2), 2, 0),
                "totalTokens":tokens(Some(22), 22, 0),
                "spendUsd":null,"spendStatus":"not_recorded"},
            {"policyId":"review","alias":"fast","effort":"low","routes":1,
                "completedFirstPass":0,"completedAfterRework":0,"failed":1,"retried":0,
                "inputTokens":tokens(None, 0, 1),"outputTokens":tokens(None, 0, 1),
                "totalTokens":tokens(None, 0, 1),
                "spendUsd":null,"spendStatus":"not_recorded"}]})
    );
    let dataset = request(app, token, DATASET, None, StatusCode::OK).await;
    for (label, field) in [
        ("completed_first_pass", "completedFirstPass"),
        ("completed_after_rework", "completedAfterRework"),
        ("failed", "failed"),
        ("retried", "retried"),
    ] {
        for group in result["groups"].as_array().unwrap() {
            let exported = dataset
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| {
                    row["outcomeLabel"] == label
                        && ["policyId", "alias", "effort"]
                            .iter()
                            .all(|key| row[*key] == group[*key])
                })
                .count();
            assert_eq!(group[field], exported, "{label}");
        }
    }

    // A count that a usage row leaves out makes only that sum unknown.
    let mut partial = hub(9007, "usage", "t2");
    partial["usage"] = json!({"inputTokens":1});
    ingest(app, token, "ahub", "fixture", PROJECT, vec![partial]).await;
    let result = request(app, token, URL, None, StatusCode::OK).await;
    let group = &result["groups"][0];
    assert_eq!(group["inputTokens"], tokens(Some(8), 8, 0));
    assert_eq!(group["totalTokens"], tokens(None, 0, 1));
}

/// Runs after `check_groups` over the same rows.
async fn check_slices(app: &Router, token: &str) {
    let slices = sliced(app, 1);
    let start = async || {
        let body = request(&slices, token, URL, None, StatusCode::ACCEPTED).await;
        body["nextCursor"].as_str().unwrap().to_owned()
    };
    let expected = request(app, token, URL, None, StatusCode::OK).await;
    let (report, before) = continued(&slices, token, URL, None).await;
    assert_eq!(report, expected);
    // Only the read of routes and usage sees usage rows, so there the time runs out too:
    // each row more is one request more.
    let idle = (9010..9013).map(|at| usage(at, "idle", [1, 1])).collect();
    ingest(app, token, "ahub", "fixture", PROJECT, idle).await;
    let (report, requests) = continued(&slices, token, URL, None).await;
    assert_eq!(requests, before + 3);
    assert_eq!(report, expected);

    // A cursor continues only its own report.
    let other = "/v1/insights/routing?projectId=example%2Fother";
    let page = format!("{DATASET}&limit=1");
    let page = request(app, token, &page, None, StatusCode::OK).await;
    let exported = page["nextCursor"].as_str().unwrap();
    for url in [
        format!("{other}&cursor={}", start().await),
        format!("{URL}&cursor={exported}"),
    ] {
        let refused = request(app, token, &url, None, StatusCode::BAD_REQUEST).await;
        assert_eq!(refused["error"], "invalid_insights_cursor");
    }

    // Compaction keeps 128 prior labels, so one more drops the pinned revision.
    let pinned = start().await;
    // The last cursor of a report has every outcome and needs no snapshot.
    let mut last = start().await;
    for _ in 2..requests {
        let url = format!("{URL}&cursor={last}");
        let body = request(&slices, token, &url, None, StatusCode::ACCEPTED).await;
        last = body["nextCursor"].as_str().unwrap().to_owned();
    }
    for i in 0..129 {
        let mut row = outcome(2, ["failed", "retried"][i % 2]);
        row["at"] = json!(format!("2026-12-15T10:10:00.{i:03}Z"));
        ingest(app, token, "adec", "fixture", PROJECT, vec![row]).await;
    }
    let url = format!("{URL}&cursor={pinned}");
    let body = request(app, token, &url, None, StatusCode::CONFLICT).await;
    assert_eq!(body["error"], "dataset_changed");
    assert!(body.get("groups").is_none());
    let url = format!("{URL}&cursor={last}");
    let report = request(app, token, &url, None, StatusCode::OK).await;
    assert_eq!(report, expected);
}

#[tokio::test]
async fn routing_insights_match_the_dataset_and_count_tokens_once() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let (app, token, _) = app_with_storage(dir.path(), storage);
    let empty = request(&app, &token, URL, None, StatusCode::OK).await;
    assert_eq!(
        empty,
        json!({"projectId":PROJECT,"unlabelledRoutes":0,"groups":[]})
    );
    check_groups(&app, &token).await;
    check_slices(&app, &token).await;
}

#[tokio::test]
async fn cursors_survive_head_and_work_once() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let (app, token, _) = app_with_storage(dir.path(), storage);
    check_groups(&app, &token).await;
    let slices = sliced(&app, 1);
    let specs = "/v1/insights/specs?projectId=example%2Fdemo";
    let export = format!("{DATASET}&limit=1");
    for url in [URL, specs, &export] {
        let response = send(&slices, &token, "GET", url).await;
        assert_eq!(response.headers()[header::CONNECTION], "close", "{url}");
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        let next = format!("{url}&cursor={}", body["nextCursor"].as_str().unwrap());

        let head = send(&slices, &token, "HEAD", &next).await;
        assert_eq!(head.status(), StatusCode::METHOD_NOT_ALLOWED, "{url}");
        assert_eq!(head.headers()[header::ALLOW], "GET");
        let twice = format!("{next}&cursor=again");
        let twice = request(&slices, &token, &twice, None, StatusCode::BAD_REQUEST).await;
        assert!(
            twice["nextStep"]
                .as_str()
                .unwrap()
                .contains("at most one cursor")
        );

        assert!(
            send(&slices, &token, "GET", &next)
                .await
                .status()
                .is_success()
        );
        let used = request(&slices, &token, &next, None, StatusCode::BAD_REQUEST).await;
        assert!(
            used["error"].as_str().unwrap().ends_with("_cursor"),
            "{used}"
        );
    }
}

/// One pooled client follows the cursors from `url`, each request taking 200 ms, over
/// connections that end after one second. Returns every body.
async fn pooled(app: Router, token: &str, url: &str) -> Vec<Value> {
    let lifetime = Duration::from_secs(1);
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = tcp.local_addr().unwrap();
    let listener = BoundedListener {
        tcp,
        slots: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
        lifetime,
    };
    let slow = app.layer(middleware::from_fn(async |request: Request, next: Next| {
        tokio::time::sleep(Duration::from_millis(200)).await;
        next.run(request).await
    }));
    let server = tokio::spawn(async move { axum::serve(listener, slow).await });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let started = Instant::now();
    let mut next = format!("http://{address}{url}");
    let mut bodies = Vec::new();
    loop {
        assert!(started.elapsed() < Duration::from_secs(60));
        let response = client.get(&next).bearer_auth(token).send().await.unwrap();
        assert!(response.status().is_success());
        let body: Value = response.json().await.unwrap();
        let cursor = body["nextCursor"].as_str().map(str::to_owned);
        bodies.push(body);
        let Some(cursor) = cursor else { break };
        next = format!("http://{address}{url}&cursor={cursor}");
    }
    server.abort();
    assert!(started.elapsed() > lifetime);
    bodies
}

#[tokio::test]
async fn reports_and_exports_outlast_the_connection_of_a_pooled_client() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let (app, token, _) = app_with_storage(dir.path(), storage);
    check_groups(&app, &token).await;
    let expected = request(&app, &token, URL, None, StatusCode::OK).await;
    let dataset = request(&app, &token, DATASET, None, StatusCode::OK).await;
    let export = format!("{DATASET}&limit=1");
    let (reports, pages) = tokio::join!(
        pooled(sliced(&app, 2), &token, URL),
        pooled(app.clone(), &token, &export)
    );
    assert_eq!(reports.last(), Some(&expected));
    let rows: Vec<_> = pages
        .iter()
        .flat_map(|page| page["rows"].as_array().unwrap().clone())
        .collect();
    assert_eq!(json!(rows), dataset);
}

#[cfg(feature = "postgres")]
#[test]
fn routing_insights_match_on_postgres() {
    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    // Drop the synchronous PostgreSQL pool outside the request runtime.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let storage = super::adec_dataset_tests::postgres_storage(&url);
    let (app, token, _) = app_with_storage(dir.path(), storage);
    runtime.block_on(async {
        check_groups(&app, &token).await;
        check_slices(&app, &token).await;
    });
}

#[tokio::test]
async fn routing_insights_need_an_owner_and_one_project_and_call_no_model() {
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
        "/v1/insights/routing",
        "/v1/insights/routing?projectId=one&projectId=two",
        "/v1/insights/routing?projectId=one&policyId=coding",
    ] {
        request(&app, &token, url, None, StatusCode::BAD_REQUEST).await;
    }
    check_groups(&app, &token).await;
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    server.abort();
}
