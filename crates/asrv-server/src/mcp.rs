//! Shared MCP tool catalog and JSON-RPC dispatcher.

use std::future::Future;

use asrv_storage::{ProposalAck, ProposalQuery, ProposalStatus};
use axum::{
    Extension, Json, Router,
    body::{Body, Bytes, to_bytes},
    http::{HeaderMap, Request, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tower::ServiceExt;

const PROTOCOL: &str = "2025-06-18";
pub const MAX_MESSAGE: usize = 64 * 1024;
const MAX_RESPONSE: usize = 16 * 1024 * 1024;

pub struct ApiCall {
    pub path: String,
    pub body: Option<Value>,
}

#[derive(Clone, Copy)]
enum Tool {
    Status,
    Search,
    Lineage,
    ProposalsList,
    ProposalAck,
}

impl Tool {
    const ALL: [Self; 5] = [
        Self::Status,
        Self::Search,
        Self::Lineage,
        Self::ProposalsList,
        Self::ProposalAck,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Status => "asrv_status",
            Self::Search => "asrv_search",
            Self::Lineage => "asrv_lineage",
            Self::ProposalsList => "asrv_proposals_list",
            Self::ProposalAck => "asrv_proposal_ack",
        }
    }

    fn read_only(self) -> bool {
        !matches!(self, Self::ProposalAck)
    }

    fn descriptor(self) -> Value {
        let string = || json!({"type":"string"});
        let integer = || json!({"type":"integer"});
        let (description, properties, required) = match self {
            Self::Status => ("Read server and queue status.", json!({}), json!([])),
            Self::Search => (
                "Search indexed notes.",
                json!({
                    "query":string(), "scope":{"enum":["amem","vmem","all"]},
                    "mode":{"enum":["hybrid","semantic","lexical"]},
                    "projectId":string(), "vaultId":string(), "limit":integer(),
                    "privacyTier":{"enum":["standard","private","pii"]}
                }),
                json!(["query"]),
            ),
            Self::Lineage => (
                "Read bounded lineage from a reference.",
                json!({
                    "ref": string()
                }),
                json!(["ref"]),
            ),
            Self::ProposalsList => (
                "List proposals in one project or vault.",
                json!({
                    "target":{"enum":["amem","vmem"]}, "scope":string(),
                    "status":{"enum":["pending","pulled","applied","rejected","stale"]},
                    "limit":integer(), "afterId":integer()
                }),
                json!(["target", "scope"]),
            ),
            Self::ProposalAck => (
                "Mark a proposal pulled or rejected.",
                json!({
                    "id":{"type":"integer","minimum":1}, "status":{"enum":["pulled","rejected"]},
                    "localReceiptId":string()
                }),
                json!(["id", "status"]),
            ),
        };
        json!({
            "name": self.name(), "description": description,
            "inputSchema": {"type":"object","additionalProperties":false,"properties":properties,"required":required},
            "annotations":{"readOnlyHint":self.read_only()}
        })
    }

    fn request(self, args: Map<String, Value>) -> Option<ApiCall> {
        let value = Value::Object(args);
        match self {
            Self::Status if value.as_object()?.is_empty() => Some(get("/v1/status")),
            Self::Status => None,
            Self::Search => {
                serde_json::from_value::<crate::SearchRequest>(value.clone()).ok()?;
                Some(ApiCall {
                    path: "/v1/search".into(),
                    body: Some(value),
                })
            }
            Self::Lineage => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Ref {
                    #[serde(rename = "ref")]
                    reference: String,
                }
                let args: Ref = serde_json::from_value(value).ok()?;
                Some(query("/v1/lineage", [("ref", args.reference)]))
            }
            Self::ProposalsList => {
                let args: ProposalQuery = serde_json::from_value(value).ok()?;
                args.validate().ok()?;
                Some(query(
                    "/v1/proposals",
                    [
                        ("target", args.target.as_str().into()),
                        ("scope", args.scope),
                        ("status", args.status.as_str().into()),
                        ("limit", args.limit.to_string()),
                        ("afterId", args.after_id.to_string()),
                    ],
                ))
            }
            Self::ProposalAck => {
                let mut args = value.as_object()?.clone();
                let id = args.remove("id")?.as_i64()?;
                let ack: ProposalAck = serde_json::from_value(Value::Object(args.clone())).ok()?;
                if id <= 0
                    || !matches!(
                        ack.status,
                        ProposalStatus::Pulled | ProposalStatus::Rejected
                    )
                {
                    return None;
                }
                Some(ApiCall {
                    path: format!("/v1/proposals/{id}/ack"),
                    body: Some(Value::Object(args)),
                })
            }
        }
    }
}

fn get(path: &str) -> ApiCall {
    ApiCall {
        path: path.into(),
        body: None,
    }
}

fn query<const N: usize>(path: &str, params: [(&str, String); N]) -> ApiCall {
    let mut url = reqwest::Url::parse("http://localhost").expect("static URL");
    url.set_path(path);
    url.query_pairs_mut().extend_pairs(params);
    get(&format!("{path}?{}", url.query().unwrap_or_default()))
}

pub fn manifest_tools() -> Vec<Value> {
    Tool::ALL
        .iter()
        .map(|tool| json!({"name":tool.name(),"readOnly":tool.read_only()}))
        .collect()
}

pub fn parse_error() -> Value {
    error(Value::Null, -32700, "Parse error")
}

fn error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Invocation {
    name: String,
    #[serde(default)]
    arguments: Map<String, Value>,
    #[serde(rename = "_meta")]
    _meta: Option<Map<String, Value>>,
}

pub async fn dispatch<F, Fut>(message: Value, call: F) -> Option<Value>
where
    F: FnOnce(ApiCall) -> Fut,
    Fut: Future<Output = Result<Value, ()>>,
{
    let id = message.get("id").cloned();
    if message["jsonrpc"] != "2.0"
        || !message["method"].is_string()
        || id
            .as_ref()
            .is_some_and(|id| !id.is_string() && !id.is_i64() && !id.is_u64())
    {
        return Some(error(Value::Null, -32600, "Invalid request"));
    }
    // Notifications never dispatch a tool or return a JSON-RPC reply.
    let id = id?;
    let method = message["method"].as_str().expect("validated method");
    let result = match method {
        "initialize"
            if message["params"]["protocolVersion"].is_string()
                && message["params"]["clientInfo"].is_object()
                && message["params"]["capabilities"].is_object() =>
        {
            json!({
                "protocolVersion":PROTOCOL,"capabilities":{"tools":{}},
                "serverInfo":{"name":"asrv","version":env!("CARGO_PKG_VERSION")}
            })
        }
        "initialize" => return Some(error(id, -32602, "Invalid initialize parameters")),
        "ping" => json!({}),
        "tools/list" => json!({"tools":Tool::ALL.map(Tool::descriptor)}),
        "tools/call" => {
            let invocation = serde_json::from_value::<Invocation>(message["params"].clone()).ok();
            let request = invocation.and_then(|args| {
                Tool::ALL
                    .into_iter()
                    .find(|tool| tool.name() == args.name)?
                    .request(args.arguments)
            });
            let Some(request) = request else {
                return Some(error(
                    id,
                    -32602,
                    "Check the tool name and arguments against tools/list",
                ));
            };
            match call(request).await {
                Ok(value) => json!({
                    "content":[{"type":"text","text":value.to_string()}],
                    "isError":false,
                }),
                Err(()) => json!({
                    "content":[{"type":"text","text":"The asrv API rejected the call or did not respond. Check the arguments, credentials and server status."}],
                    "isError":true,
                }),
            }
        }
        _ => return Some(error(id, -32601, "Method not found")),
    };
    Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
}

pub(crate) async fn http(
    Extension(api): Extension<Router>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // MCP over HTTP is stateless. Reject cross-origin browser requests.
    if headers.contains_key(header::ORIGIN) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if headers
        .get("mcp-protocol-version")
        .is_some_and(|version| version != PROTOCOL)
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Ok(message) = serde_json::from_slice(&body) else {
        return (StatusCode::BAD_REQUEST, Json(parse_error())).into_response();
    };
    match dispatch(message, |call| forward(api, headers, call)).await {
        Some(reply) => Json(reply).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

async fn forward(api: Router, incoming: HeaderMap, call: ApiCall) -> Result<Value, ()> {
    let mut request = Request::builder().uri(call.path);
    for name in [header::AUTHORIZATION.as_str(), "cf-access-jwt-assertion"] {
        for value in incoming.get_all(name) {
            request = request.header(name, value);
        }
    }
    let body = match call.body {
        Some(body) => {
            request = request
                .method("POST")
                .header(header::CONTENT_TYPE, "application/json");
            Body::from(body.to_string())
        }
        None => Body::empty(),
    };
    let response = api
        .oneshot(request.body(body).map_err(|_| ())?)
        .await
        .map_err(|_| ())?;
    if !response.status().is_success() {
        return Err(());
    }
    let bytes = to_bytes(response.into_body(), MAX_RESPONSE)
        .await
        .map_err(|_| ())?;
    serde_json::from_slice(&bytes).map_err(|_| ())
}
