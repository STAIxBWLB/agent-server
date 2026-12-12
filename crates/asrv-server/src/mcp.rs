//! Shared MCP tool catalog and JSON-RPC dispatcher.

use std::future::Future;

use asrv_storage::{ProposalAck, ProposalQuery, ProposalStatus};
use axum::{
    Extension, Json, Router,
    body::{Body, Bytes, to_bytes},
    http::{HeaderMap, Request, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tower::ServiceExt;

const PROTOCOL: &str = "2025-06-18";
const STATELESS: &str = "2026-07-28";
const META_VERSION: &str = "io.modelcontextprotocol/protocolVersion";
const META_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
pub const MAX_MESSAGE: usize = 64 * 1024;
const MAX_RESPONSE: usize = 16 * 1024 * 1024;

pub struct ApiCall {
    pub path: String,
    pub body: Option<Value>,
}

/// Bounded, actionable details for a failed tool call.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiFailure {
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<u16>,
    error: String,
    cause: String,
    next_step: String,
}

impl ApiFailure {
    pub fn response(
        status: u16,
        code: Option<String>,
        cause: Option<String>,
        next_step: Option<String>,
    ) -> Self {
        let error = code.filter(|code| {
            !code.is_empty()
                && code.len() <= 64
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
        });
        let fallback = error.as_ref().map_or_else(
            || format!("The asrv API returned HTTP {status}."),
            |code| format!("The asrv API returned HTTP {status} ({code})."),
        );
        let next = match status {
            400 | 413 | 422 => "Check the tool arguments and request size.",
            401 | 403 => "Check the bearer or Access credentials and their permissions.",
            404 => "Check the proposal ID or lineage reference.",
            409 => "Refresh the current server state before retrying.",
            _ => "Check the asrv server status and retry.",
        };
        let bounded = |value: &String| !value.trim().is_empty() && value.len() <= 1024;
        Self {
            status: Some(status),
            error: error.unwrap_or_else(|| "api_error".into()),
            cause: cause.filter(bounded).unwrap_or(fallback),
            next_step: next_step.filter(bounded).unwrap_or_else(|| next.into()),
        }
    }

    pub fn transport(cause: &str, next_step: &str) -> Self {
        Self {
            status: None,
            error: "transport_error".into(),
            cause: cause.into(),
            next_step: next_step.into(),
        }
    }
}

pub fn size_error() -> Value {
    error(
        Value::Null,
        -32600,
        "Request exceeds 64 KiB. Send a smaller JSON-RPC message.",
    )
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

/// A request follows the stateless 2026-07-28 revision when it is
/// `server/discover` or carries the protocol version in `params._meta`.
fn is_stateless(message: &Value) -> bool {
    message["method"] == "server/discover"
        || message["params"]["_meta"]
            .as_object()
            .is_some_and(|meta| meta.contains_key(META_VERSION))
}

/// Checks the stateless `_meta` and returns the JSON-RPC error when it is invalid.
fn stateless_meta_error(id: Value, message: &Value) -> Option<Value> {
    let meta = &message["params"]["_meta"];
    let Some(version) = meta[META_VERSION].as_str() else {
        return Some(error(
            id,
            -32602,
            "Send _meta with a string io.modelcontextprotocol/protocolVersion",
        ));
    };
    if !meta[META_CAPABILITIES].is_object() {
        return Some(error(
            id,
            -32602,
            "Send _meta with an object io.modelcontextprotocol/clientCapabilities",
        ));
    }
    if version != STATELESS {
        return Some(json!({"jsonrpc":"2.0","id":id,"error":{
            "code":-32022,"message":"Unsupported protocol version",
            "data":{"supported":[STATELESS],"requested":version}
        }}));
    }
    None
}

fn server_meta() -> Value {
    json!({"io.modelcontextprotocol/serverInfo":{"name":"asrv","version":env!("CARGO_PKG_VERSION")}})
}

fn complete(mut result: Value, cache: bool) -> Value {
    let object = result.as_object_mut().expect("object result");
    object.insert("resultType".into(), json!("complete"));
    if cache {
        object.insert("ttlMs".into(), json!(0));
        object.insert("cacheScope".into(), json!("private"));
    }
    object.insert("_meta".into(), server_meta());
    result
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
    Fut: Future<Output = Result<Value, ApiFailure>>,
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
    if is_stateless(&message) {
        if let Some(failure) = stateless_meta_error(id.clone(), &message) {
            return Some(failure);
        }
        let result = match method {
            "server/discover" => complete(
                json!({
                    "supportedVersions":[STATELESS],
                    "capabilities":{"tools":{"listChanged":false}},
                }),
                true,
            ),
            "tools/list" => complete(json!({"tools":Tool::ALL.map(Tool::descriptor)}), true),
            "tools/call" => match tool_call(id.clone(), &message, call).await {
                Ok(result) => complete(result, false),
                Err(failure) => return Some(failure),
            },
            _ => return Some(error(id, -32601, "Method not found")),
        };
        return Some(json!({"jsonrpc":"2.0","id":id,"result":result}));
    }
    let result = match method {
        "initialize"
            if message["params"]["protocolVersion"].is_string()
                && message["params"]["clientInfo"].is_object()
                && message["params"]["capabilities"].is_object() =>
        {
            json!({
                "protocolVersion":PROTOCOL,"capabilities":{"tools":{"listChanged":false}},
                "serverInfo":{"name":"asrv","version":env!("CARGO_PKG_VERSION")}
            })
        }
        "initialize" => return Some(error(id, -32602, "Invalid initialize parameters")),
        "ping" => json!({}),
        "tools/list" => json!({"tools":Tool::ALL.map(Tool::descriptor)}),
        "tools/call" => match tool_call(id.clone(), &message, call).await {
            Ok(result) => result,
            Err(failure) => return Some(failure),
        },
        _ => return Some(error(id, -32601, "Method not found")),
    };
    Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
}

async fn tool_call<F, Fut>(id: Value, message: &Value, call: F) -> Result<Value, Value>
where
    F: FnOnce(ApiCall) -> Fut,
    Fut: Future<Output = Result<Value, ApiFailure>>,
{
    let invocation = serde_json::from_value::<Invocation>(message["params"].clone()).ok();
    let request = invocation.and_then(|args| {
        Tool::ALL
            .into_iter()
            .find(|tool| tool.name() == args.name)?
            .request(args.arguments)
    });
    let Some(request) = request else {
        return Err(error(
            id,
            -32602,
            "Check the tool name and arguments against tools/list",
        ));
    };
    Ok(match call(request).await {
        Ok(value) => json!({
            "content":[{"type":"text","text":value.to_string()}],
            "isError":false,
        }),
        Err(failure) => {
            let details = json!(failure);
            json!({
                "content":[{"type":"text","text":details.to_string()}],
                "structuredContent":details,
                "isError":true,
            })
        }
    })
}

/// Decodes an `Mcp-Name` header, which may be sent as `=?base64?...?=`.
fn header_name(value: &str) -> Option<String> {
    use base64::Engine as _;
    match value
        .strip_prefix("=?base64?")
        .and_then(|rest| rest.strip_suffix("?="))
    {
        Some(encoded) => base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok()),
        None => Some(value.to_owned()),
    }
}

/// Checks the stateless HTTP headers against the body.
fn stateless_header_error(headers: &HeaderMap, message: &Value) -> Option<Value> {
    let id = message.get("id").cloned().unwrap_or(Value::Null);
    let text = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let mismatch = |name: &str| {
        Some(error(
            id.clone(),
            -32020,
            &format!("The {name} header is missing or does not match the request body"),
        ))
    };
    if text("mcp-protocol-version") != message["params"]["_meta"][META_VERSION].as_str() {
        return mismatch("MCP-Protocol-Version");
    }
    if text("mcp-method") != message["method"].as_str() {
        return mismatch("Mcp-Method");
    }
    if message["method"] == "tools/call"
        && text("mcp-name").and_then(header_name).as_deref() != message["params"]["name"].as_str()
    {
        return mismatch("Mcp-Name");
    }
    None
}

fn stateless_status(reply: &Value) -> StatusCode {
    match reply["error"]["code"].as_i64() {
        Some(-32601) => StatusCode::NOT_FOUND,
        Some(-32602 | -32022 | -32020 | -32600) => StatusCode::BAD_REQUEST,
        _ => StatusCode::OK,
    }
}

pub(crate) async fn http(
    Extension(api): Extension<Router>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // MCP over HTTP is stateless. Reject cross-origin browser requests.
    if headers.contains_key(header::ORIGIN) {
        return http_refusal(
            StatusCode::FORBIDDEN,
            "mcp_origin_forbidden",
            "This MCP endpoint does not accept browser Origin headers.",
            "Connect directly with an MCP client outside the browser.",
        );
    }
    let Ok(message) = serde_json::from_slice::<Value>(&body) else {
        return (StatusCode::BAD_REQUEST, Json(parse_error())).into_response();
    };
    if is_stateless(&message) {
        let id = message.get("id").cloned().unwrap_or(Value::Null);
        if let Some(failure) = stateless_meta_error(id, &message)
            .or_else(|| stateless_header_error(&headers, &message))
        {
            return (stateless_status(&failure), Json(failure)).into_response();
        }
        return match dispatch(message, |call| forward(api, headers, call)).await {
            Some(reply) => (stateless_status(&reply), Json(reply)).into_response(),
            None => StatusCode::ACCEPTED.into_response(),
        };
    }
    if headers
        .get("mcp-protocol-version")
        .is_some_and(|version| version != PROTOCOL)
    {
        return http_refusal(
            StatusCode::BAD_REQUEST,
            "mcp_protocol_version_unsupported",
            "The MCP-Protocol-Version header is unsupported.",
            "Initialize again and send MCP-Protocol-Version: 2025-06-18.",
        );
    }
    match dispatch(message, |call| forward(api, headers, call)).await {
        Some(reply) => Json(reply).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

fn http_refusal(status: StatusCode, error: &str, cause: &str, next_step: &str) -> Response {
    (
        status,
        Json(json!({"error":error,"cause":cause,"nextStep":next_step})),
    )
        .into_response()
}

async fn forward(api: Router, incoming: HeaderMap, call: ApiCall) -> Result<Value, ApiFailure> {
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
    let dispatch_failure = || {
        ApiFailure::transport(
            "The internal asrv request could not be dispatched.",
            "Check the server logs and retry.",
        )
    };
    let request = request.body(body).map_err(|_| dispatch_failure())?;
    let response = api.oneshot(request).await.map_err(|_| dispatch_failure())?;
    let status = response.status();
    if !status.is_success() {
        #[derive(Deserialize, Default)]
        #[serde(rename_all = "camelCase")]
        struct Details {
            error: Option<String>,
            cause: Option<String>,
            next_step: Option<String>,
        }
        let details: Details = to_bytes(response.into_body(), 4096)
            .await
            .ok()
            .and_then(|body| serde_json::from_slice(&body).ok())
            .unwrap_or_default();
        return Err(ApiFailure::response(
            status.as_u16(),
            details.error,
            details.cause,
            details.next_step,
        ));
    }
    let invalid_response = || {
        ApiFailure::transport(
            "The asrv API response was invalid or too large.",
            "Check the server and request a smaller page.",
        )
    };
    let bytes = to_bytes(response.into_body(), MAX_RESPONSE)
        .await
        .map_err(|_| invalid_response())?;
    serde_json::from_slice(&bytes).map_err(|_| invalid_response())
}
