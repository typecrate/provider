//! Behavioural coverage of the monitor (R1): the 20-entry ring, the capture points on BOTH POST
//! surfaces, and the SSE stream both hosts serve at `GET /providers/private/v1/monitor`.
//!
//! WHY THIS FILE OWNS THE WHOLE RING: `Monitor::process()` is process-wide by contract (the
//! crate's whole memory of traffic), and this test binary runs its tests in parallel threads.
//! Every test that captures or reads the ring therefore holds [`serial`] for its whole body -
//! the same discipline `tests/routes.rs` applies to its global log capture - so an assertion
//! about ids, counts or "the entry for model X" sees exactly the captures it made.
//!
//! The fixture is the scripted-upstream pattern of `tests/routes.rs` (a real axum listener behind
//! the provider, a real socket between the two), plus the `serve::gateway` layer on the provider
//! side so the CORS half of the contract (R1d: a cross-origin `EventSource` from a GitHub Pages
//! origin) is asserted on the wire, not on a unit.
//!
//! The lint allow at the head of the file is that discipline's cost: each `#[tokio::test]` is its
//! own runtime on its own thread, so a `std::sync::MutexGuard` held across an await here guards
//! TEST ORDERING between threads, never a resource shared across tasks - exactly the shape
//! `clippy::await_holding_lock` exists to flag in async-shared-state code and not this.
#![allow(clippy::await_holding_lock)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};

use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    http::{Method, StatusCode},
    middleware,
    response::Response,
    routing::any,
};
use futures_util::Stream;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use typecrate_provider::{
    client::{ClientSpec, ModelClient},
    registry::Registry,
    serve::{
        CHAT_COMPLETIONS_ROUTE, HANDLER_NOT_FOUND, JSON_CONTENT_TYPE, MISSING_MODEL_FIELD_MESSAGE,
        MONITOR_ROUTE, RESPONSES_ROUTE, ServeState, chat_completions, monitor, responses,
    },
    sse::DONE_FRAME,
    transport::{Credential, Endpoint, Policy, Target, Transport},
    vault::Secret,
};

// The vault value this suite dials with. It appears in assertion VALUES only, never in a message.
const SECRET: &str = "sk-test-credential-value";

/// The one lock every ring-touching test holds for its whole body (file doc: why).
fn serial() -> MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());

    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

// ---------------------------------------------------------------------------
// The scripted upstream (the `tests/routes.rs` pattern, restated for this file)
// ---------------------------------------------------------------------------

/// One scripted answer, as data rather than as code.
enum Reply {
    /// An answer with a status of its own; the JSON is written verbatim.
    Json(u16, Value),
    /// A `text/event-stream` answer whose body yields `frames` and then ENDS cleanly.
    Stream { frames: Vec<String> },
}

/// One request as the upstream received it.
struct Served {
    method: Method,
    path: String,
    body: Value,
}

/// The scripted upstream: answers from a queue, and remembers what it was asked.
struct Upstream {
    script: Mutex<VecDeque<Reply>>,
    seen: Mutex<Vec<Served>>,
}

/// Starts one scripted upstream and returns its `host:port` plus its ledger.
async fn upstream(script: Vec<Reply>) -> (String, Arc<Upstream>) {
    let served = Arc::new(Upstream {
        script: Mutex::new(script.into()),
        seen: Mutex::new(Vec::new()),
    });

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback listener for the scripted upstream");
    let address = listener
        .local_addr()
        .expect("the bound address of a loopback listener")
        .to_string();

    let served_upstream = Arc::clone(&served);
    tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new()
                .route("/{*path}", any(answer))
                .with_state(served_upstream),
        )
        .await
        .expect("the scripted upstream lives until the process ends");
    });

    (address, served)
}

/// Records the request, then answers with the next scripted reply.
async fn answer(State(up): State<Arc<Upstream>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX)
        .await
        .expect("the provider sends a whole body");
    let recorded: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    up.seen.lock().expect("a released ledger").push(Served {
        method: parts.method,
        path: parts.uri.path().to_owned(),
        body: recorded,
    });

    let reply = {
        let mut script = up.script.lock().expect("a released script");
        script.pop_front()
    };

    match reply {
        Some(Reply::Json(status, value)) => Response::builder()
            .status(StatusCode::from_u16(status).expect("a status a test can name explicitly"))
            .header("content-type", "application/json; charset=utf-8")
            .body(Body::from(value.to_string()))
            .expect("a static JSON answer"),
        Some(Reply::Stream { frames }) => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/event-stream")
            .body(Body::from_stream(yields(frames)))
            .expect("a streaming answer"),
        None => Response::builder()
            .status(StatusCode::IM_A_TEAPOT)
            .header("content-type", "text/plain")
            .body(Body::from("the scripted upstream ran out of answers"))
            .expect("a static text answer"),
    }
}

/// A one-shot stream that yields `frames` verbatim and then ends cleanly.
fn yields(
    frames: Vec<String>,
) -> std::pin::Pin<Box<dyn Stream<Item = Result<Vec<u8>, std::io::Error>> + Send>> {
    Box::pin(futures_util::stream::unfold(
        VecDeque::from(frames),
        |mut pending| async move {
            let frame = pending.pop_front()?;

            Some((Ok(frame.into_bytes()), pending))
        },
    ))
}

// ---------------------------------------------------------------------------
// The rows and the provider-side fixture
// ---------------------------------------------------------------------------

/// What the upstream answers for a settled request.
fn settled(model: &str, content: &str) -> Value {
    json!({
        "id": "chatcmpl-fixture",
        "object": "chat.completion",
        "model": model,
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": content },
            "finish_reason": "stop",
        }],
        "usage": {
            "prompt_tokens": 1000,
            "completion_tokens": 500,
            "total_tokens": 1500,
        },
    })
}

/// The row every test starts from: a Chat Completions row with a credential, so it is routable.
struct Row {
    id: &'static str,
    model: &'static str,
}

/// A row with a real credential: routable.
fn row(id: &'static str, model: &'static str) -> Row {
    Row { id, model }
}

/// A hermetic HTTP client; `no_proxy` is load-bearing (the `tests/routes.rs` reason, restated).
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("a proxy-free client")
}

/// Builds one row's client the way `src/registry.rs` builds a real row's.
fn client_for(r: &Row, address: &str) -> ModelClient {
    let spec = ClientSpec::plain(
        r.id,
        "Test",
        r.model,
        "test",
        "test_api_keys",
        "test_api_endpoints",
    );

    let target = Target::new(
        vec![Endpoint::new(&format!("http://{address}"))],
        vec![Credential::new(&Secret::new(SECRET))],
    );

    ModelClient::new(
        spec,
        Transport::with_http_client(target, Policy::standard(), http_client()),
    )
}

/// A registry over one row.
fn registry(r: &Row, address: &str) -> Registry {
    Registry::from_clients(vec![client_for(r, address)])
}

/// The POST surfaces plus the monitor, served over a real loopback listener behind the gateway
/// layer - the same layer order the bin's router uses, so the CORS assertions below are the wire
/// the container answers.
async fn bind(state: &ServeState) -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback listener for the provider routes");
    let address = listener
        .local_addr()
        .expect("the bound address of a loopback listener")
        .to_string();

    let served = state.clone();
    tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new()
                .route(CHAT_COMPLETIONS_ROUTE, any(chat_route))
                .route(RESPONSES_ROUTE, any(relay_route))
                .route(MONITOR_ROUTE, any(monitor_route))
                .layer(middleware::from_fn(typecrate_provider::serve::gateway))
                .with_state(served),
        )
        .await
        .expect("the provider listener lives until the process ends");
    });

    address
}

async fn chat_route(State(state): State<ServeState>, request: Request) -> Response {
    chat_completions(&state, request).await
}

async fn relay_route(State(state): State<ServeState>, request: Request) -> Response {
    responses(&state, request).await
}

async fn monitor_route(request: Request) -> Response {
    monitor(request).await
}

/// One answer as it arrived on the wire.
struct Answer {
    status: StatusCode,
    headers: Vec<(String, String)>,
    bytes: Vec<u8>,
}

impl Answer {
    async fn capture(response: reqwest::Response) -> Self {
        let status = response.status();
        let headers = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    value.to_str().unwrap_or("<bytes>").to_owned(),
                )
            })
            .collect();
        let bytes = response
            .bytes()
            .await
            .expect("the provider body is readable to the end")
            .to_vec();

        Self {
            status,
            headers,
            bytes,
        }
    }

    fn text(&self) -> String {
        String::from_utf8(self.bytes.clone()).expect("every provider answer is UTF-8")
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.bytes)
            .unwrap_or_else(|_| panic!("the answer is not JSON: {}", self.text()))
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

/// The whole provider-side fixture.
struct Provider {
    address: String,
    served: Arc<Upstream>,
}

impl Provider {
    /// Serves `r` against an upstream scripted with `script`.
    async fn start(r: &Row, script: Vec<Reply>) -> Self {
        let (upstream_address, served) = upstream(script).await;
        let address = bind(&ServeState::Ready(registry(r, &upstream_address))).await;

        Self { address, served }
    }

    /// Everything the upstream was asked, in arrival order - the proof that a pre-upstream
    /// refusal really is one, and that a stream test dialled exactly once.
    fn served(&self) -> Vec<Served> {
        self.served
            .seen
            .lock()
            .expect("a released ledger")
            .iter()
            .map(|request| Served {
                method: request.method.clone(),
                path: request.path.clone(),
                body: request.body.clone(),
            })
            .collect()
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }

    /// The streaming GET of the monitor route: the returned response's body is NOT drained, so
    /// the caller reads frames from it while the connection stays open.
    async fn monitor_feed(&self) -> reqwest::Response {
        http_client()
            .get(self.url(MONITOR_ROUTE))
            .send()
            .await
            .expect("the monitor GET is answered")
    }

    async fn post(&self, path: &str, body: Value) -> Answer {
        self.request(Method::POST, path, Some(body.to_string()))
            .await
    }

    async fn post_raw(&self, path: &str, body: &str) -> Answer {
        self.request(Method::POST, path, Some(body.to_owned()))
            .await
    }

    async fn request(&self, method: Method, path: &str, body: Option<String>) -> Answer {
        let mut request = http_client()
            .request(method.clone(), self.url(path))
            .header("content-type", JSON_CONTENT_TYPE);
        if let Some(body) = body {
            request = request.body(body);
        }

        Answer::capture(
            request
                .send()
                .await
                .unwrap_or_else(|error| panic!("the {method} {path} request failed: {error}")),
        )
        .await
    }
}

/// The chat body every test starts from.
fn chat_body(model: &str) -> Value {
    json!({
        "model": model,
        "messages": [{ "role": "user", "content": "hi" }],
        "max_tokens": 512,
    })
}

/// The Responses body every relay test starts with.
fn responses_body(model: &str) -> Value {
    json!({ "model": model, "input": "hi" })
}

/// The same body with `stream: true`.
fn streaming(mut body: Value) -> Value {
    body["stream"] = json!(true);

    body
}

/// One `data:` frame as the upstream writes it.
fn frame(payload: &str) -> String {
    format!("data: {payload}\n\n")
}

/// The keys of a JSON object, in the order the document spells them.
fn keys_of(value: &Value) -> Vec<&str> {
    value
        .as_object()
        .expect("the answer is a JSON object")
        .keys()
        .map(String::as_str)
        .collect()
}

// ---------------------------------------------------------------------------
// The SSE reader: frames off a live `EventSource`-shaped connection
// ---------------------------------------------------------------------------

/// One frame off the monitor stream: the `event:` name and the `data:` value.
fn parse_frame(frame: &str) -> Option<(String, Value)> {
    let mut event = String::new();
    let mut data = Value::Null;
    let mut saw_field = false;

    for line in frame.lines() {
        if let Some(rest) = line.strip_prefix("event: ") {
            event = rest.to_owned();
            saw_field = true;
        } else if let Some(rest) = line.strip_prefix("data: ") {
            data = serde_json::from_str(rest).expect("a frame's data is JSON");
            saw_field = true;
        }
    }

    // A `: ping` comment carries neither field, and it is not a frame this suite asserts on.
    if saw_field { Some((event, data)) } else { None }
}

/// Reads one frame at a time off an open monitor connection, across arbitrary chunk boundaries.
struct MonitorFeed {
    response: reqwest::Response,
    buffer: Vec<u8>,
}

impl MonitorFeed {
    /// The next real frame (heartbeat comments skipped), as (event name, data value).
    async fn next(&mut self) -> (String, Value) {
        loop {
            if let Some(position) = self.buffer.windows(2).position(|window| window == b"\n\n") {
                let frame = String::from_utf8(self.buffer[..position + 2].to_vec())
                    .expect("a frame is UTF-8");
                self.buffer.drain(..position + 2);

                if let Some(parsed) = parse_frame(&frame) {
                    return parsed;
                }

                continue;
            }

            match self.response.chunk().await {
                Ok(Some(bytes)) => self.buffer.extend_from_slice(&bytes),
                Ok(None) => panic!("the monitor stream ended before a frame arrived"),
                Err(error) => panic!("the monitor stream failed: {error}"),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The entry shape, asserted once per surface and reused by every test
// ---------------------------------------------------------------------------

/// The contract's key order, byte for byte.
const ENTRY_KEYS: [&str; 9] = [
    "id",
    "at",
    "endpoint",
    "model",
    "status",
    "durationMs",
    "request",
    "response",
    "truncated",
];

/// Asserts the fields of an entry whose exact values the caller knows: the shape keys and order,
/// the RFC3339 `at` (shape-only - the clock is not an input), a numeric `durationMs`, and the
/// caller's `endpoint` / `model` / `status` / `request` / `response` / `truncated`.
fn assert_entry(
    entry: &Value,
    endpoint: &str,
    model: &str,
    status: u16,
    request: &Value,
    response: &Value,
    truncated: bool,
) {
    assert_eq!(keys_of(entry), ENTRY_KEYS, "the contract's key order");

    let at = entry["at"].as_str().expect("an RFC3339 string");
    assert_eq!(at.len(), 20, "`{at}` is not `YYYY-MM-DDTHH:MM:SSZ`");
    assert!(
        at.starts_with("20") && at.ends_with('Z') && at.contains('T'),
        "{at}"
    );
    assert!(entry["durationMs"].is_u64(), "durationMs is a u64");
    assert!(entry["id"].is_u64(), "id is a u64");

    assert_eq!(entry["endpoint"], json!(endpoint));
    assert_eq!(entry["model"], json!(model));
    assert_eq!(entry["status"], json!(status));
    assert_eq!(entry["request"], *request);
    assert_eq!(entry["response"], *response);
    assert_eq!(entry["truncated"], json!(truncated));
}

/// The snapshot frame's `entries` array, asserted to be an array of well-formed entries.
fn entries_of(data: &Value) -> Vec<Value> {
    data["entries"]
        .as_array()
        .expect("the snapshot carries an entries array")
        .clone()
}

// ---------------------------------------------------------------------------
// The tests
// ---------------------------------------------------------------------------

/// R1a + R1b + R1c, end to end: 25 settled captures leave a 20-entry ring (the oldest five
/// evicted, ids contiguous, newest last), the snapshot frame carries it, and one more POST
/// arrives on the SAME open connection as an `entry` event.
#[tokio::test]
async fn the_snapshot_carries_the_ring_newest_last_and_a_live_entry_follows() {
    let _serial = serial();

    let provider = Provider::start(
        &row("mon/buffer", "upstream/alpha"),
        (0..26)
            .map(|_| Reply::Json(200, settled("upstream/alpha", "hello")))
            .collect(),
    )
    .await;

    for _ in 0..25 {
        let answer = provider
            .post(CHAT_COMPLETIONS_ROUTE, chat_body("mon/buffer"))
            .await;
        assert_eq!(answer.status, StatusCode::OK);
    }

    // The upstream's ledger proves the 25 dials: the wire path is the row's behaviour under the
    // version segment the endpoint normalizer appends, and the wire id replaces the routing id.
    let served = provider.served();
    assert_eq!(served.len(), 25);
    assert_eq!(served[0].method, Method::POST);
    assert_eq!(served[0].path, "/v1/chat/completions");
    assert_eq!(served[0].body["model"], json!("upstream/alpha"));

    let mut feed = MonitorFeed {
        response: provider.monitor_feed().await,
        buffer: Vec::new(),
    };

    let (event, data) = feed.next().await;
    assert_eq!(event, "snapshot", "one snapshot event on connect");

    let entries = entries_of(&data);
    assert_eq!(
        entries.len(),
        20,
        "the ring holds its capacity, newest last"
    );

    // Ids are contiguous with no gap: every capture between the 25 got an id, and the ring
    // evicted FIFO, so the survivors are consecutive. The exact absolute ids depend on how many
    // captures OTHER tests in this binary made first - the contiguity is the contract.
    let ids: Vec<u64> = entries
        .iter()
        .map(|entry| entry["id"].as_u64().expect("an id"))
        .collect();
    assert!(
        ids.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "the surviving ids are contiguous: {ids:?}"
    );
    assert!(
        ids[19] >= 25,
        "25 captures happened in THIS test, so the newest id is at least 25"
    );

    for entry in &entries {
        assert_entry(
            entry,
            "chat/completions",
            "mon/buffer",
            200,
            &chat_body("mon/buffer"),
            &settled("upstream/alpha", "hello"),
            false,
        );
    }

    // The live tail, on the SAME connection: one more capture arrives as an `entry` event whose
    // id is exactly one past the snapshot's newest.
    let answer = provider
        .post(CHAT_COMPLETIONS_ROUTE, chat_body("mon/buffer"))
        .await;
    assert_eq!(answer.status, StatusCode::OK);

    let (event, entry) = feed.next().await;
    assert_eq!(event, "entry");
    assert_eq!(
        entry["id"],
        json!(ids[19] + 1),
        "the entry directly follows the snapshot"
    );
    assert_entry(
        &entry,
        "chat/completions",
        "mon/buffer",
        200,
        &chat_body("mon/buffer"),
        &settled("upstream/alpha", "hello"),
        false,
    );
}

/// R1b, stream side: a streamed completion settles ONE entry when the stream ends, carrying the
/// accumulated relayed text (each chunk's re-serialised payload, newline-joined).
#[tokio::test]
async fn a_streamed_completion_settles_one_entry_with_the_relayed_text() {
    let _serial = serial();

    const FIRST: &str =
        r#"{"id":"c1","object":"chat.completion.chunk","choices":[{"delta":{"content":"he"}}]}"#;
    const SECOND: &str =
        r#"{"id":"c2","object":"chat.completion.chunk","choices":[{"delta":{"content":"llo"}}]}"#;

    let provider = Provider::start(
        &row("mon/stream", "upstream/alpha"),
        vec![Reply::Stream {
            frames: vec![frame(FIRST), frame(SECOND)],
        }],
    )
    .await;

    let answer = provider
        .post(CHAT_COMPLETIONS_ROUTE, streaming(chat_body("mon/stream")))
        .await;
    assert_eq!(answer.status, StatusCode::OK);
    assert!(
        answer.text().ends_with(DONE_FRAME),
        "the stream ran to its sentinel"
    );

    let mut feed = MonitorFeed {
        response: provider.monitor_feed().await,
        buffer: Vec::new(),
    };
    let (event, data) = feed.next().await;
    assert_eq!(event, "snapshot");

    let expected_text = [
        serde_json::to_string(&serde_json::from_str::<Value>(FIRST).expect("json"))
            .expect("serialises"),
        serde_json::to_string(&serde_json::from_str::<Value>(SECOND).expect("json"))
            .expect("serialises"),
    ]
    .join("\n");

    let entries = entries_of(&data);
    let captured: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry["model"] == json!("mon/stream"))
        .collect();
    let [entry] = captured.as_slice() else {
        panic!("exactly one entry for mon/stream, got {}", captured.len());
    };

    assert_entry(
        entry,
        "chat/completions",
        "mon/stream",
        200,
        &streaming(chat_body("mon/stream")),
        &json!(expected_text),
        false,
    );
}

/// R1b, failure side: an upstream refusal before the head is captured with the status and the
/// exact refusal body the caller received.
#[tokio::test]
async fn an_upstream_refusal_is_captured_with_its_status_and_error_body() {
    let _serial = serial();

    let refusal = json!({
        "error": {
            "code": 400,
            "message": "Unrecognized media type in data URI.",
            "type": "invalid_request_error",
        },
    });
    let provider = Provider::start(
        &row("mon/fail", "upstream/alpha"),
        vec![Reply::Json(400, refusal)],
    )
    .await;

    let answer = provider
        .post(CHAT_COMPLETIONS_ROUTE, chat_body("mon/fail"))
        .await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);

    let mut feed = MonitorFeed {
        response: provider.monitor_feed().await,
        buffer: Vec::new(),
    };
    let (event, data) = feed.next().await;
    assert_eq!(event, "snapshot");

    let entries = entries_of(&data);
    let captured: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry["model"] == json!("mon/fail"))
        .collect();
    let [entry] = captured.as_slice() else {
        panic!("exactly one entry for mon/fail, got {}", captured.len());
    };

    assert_entry(
        entry,
        "chat/completions",
        "mon/fail",
        400,
        &chat_body("mon/fail"),
        &json!({ "error": "Unrecognized media type in data URI." }),
        false,
    );
}

/// R1b, unparseable request: the entry's `request` side falls back to the raw body TEXT, and the
/// model-less 404 is captured too (the entry's `model` is the empty string - no usable model).
#[tokio::test]
async fn an_unparseable_request_is_captured_as_its_raw_text() {
    let _serial = serial();

    let provider = Provider::start(&row("mon/raw", "upstream/alpha"), vec![]).await;

    let answer = provider.post_raw(CHAT_COMPLETIONS_ROUTE, "not json").await;
    assert_eq!(answer.status, StatusCode::NOT_FOUND);

    let mut feed = MonitorFeed {
        response: provider.monitor_feed().await,
        buffer: Vec::new(),
    };
    let (event, data) = feed.next().await;
    assert_eq!(event, "snapshot");

    let entries = entries_of(&data);
    // The raw-text entry is identifiable by its request side being the raw string: no other test
    // in this binary posts a non-JSON body.
    let captured: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry["request"] == json!("not json"))
        .collect();
    let [entry] = captured.as_slice() else {
        panic!("exactly one raw-text entry, got {}", captured.len());
    };

    assert_entry(
        entry,
        "chat/completions",
        "",
        404,
        &json!("not json"),
        &json!({ "error": MISSING_MODEL_FIELD_MESSAGE }),
        false,
    );

    assert_eq!(
        provider.served().len(),
        0,
        "a malformed body is refused before the upstream is dialled"
    );
}

/// R1b, cap side: a request whose serialisation passes `MONITOR_BODY_CAP` is cut to exactly the
/// cap, stored as its text, and flagged; the response side (small) stays a value.
#[tokio::test]
async fn a_request_side_past_the_body_cap_is_cut_and_flagged() {
    let _serial = serial();

    let body = json!({
        "model": "mon/trunc",
        "messages": [{ "role": "user", "content": "a".repeat(70_000) }],
        "max_tokens": 512,
    });
    let serialized = serde_json::to_string(&body).expect("serialises");
    assert!(
        serialized.len() > typecrate_provider::monitor::MONITOR_BODY_CAP,
        "the fixture must cross the cap"
    );
    // Pure ASCII, so the cap lands on a char boundary and the cut is exact.
    let expected = serialized[..typecrate_provider::monitor::MONITOR_BODY_CAP].to_owned();

    let provider = Provider::start(
        &row("mon/trunc", "upstream/alpha"),
        vec![Reply::Json(200, settled("upstream/alpha", "hello"))],
    )
    .await;

    let answer = provider.post(CHAT_COMPLETIONS_ROUTE, body.clone()).await;
    assert_eq!(answer.status, StatusCode::OK);

    let mut feed = MonitorFeed {
        response: provider.monitor_feed().await,
        buffer: Vec::new(),
    };
    let (event, data) = feed.next().await;
    assert_eq!(event, "snapshot");

    let entries = entries_of(&data);
    let captured: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry["model"] == json!("mon/trunc"))
        .collect();
    let [entry] = captured.as_slice() else {
        panic!("exactly one entry for mon/trunc, got {}", captured.len());
    };

    assert_eq!(entry["truncated"], json!(true), "the cut is flagged");
    assert_eq!(
        entry["request"],
        json!(expected),
        "the request side is the cap-cut text"
    );
    assert_eq!(entry["response"], settled("upstream/alpha", "hello"));
    assert_eq!(entry["status"], json!(200));
    assert_eq!(entry["endpoint"], json!("chat/completions"));
}

/// R1b, second surface: the Responses POST captures under its own `endpoint` value.
#[tokio::test]
async fn the_responses_surface_captures_under_its_own_endpoint_label() {
    let _serial = serial();

    let provider = Provider::start(
        &row("mon/resp", "upstream/alpha"),
        vec![Reply::Json(200, settled("upstream/alpha", "hello"))],
    )
    .await;

    let answer = provider
        .post(RESPONSES_ROUTE, responses_body("mon/resp"))
        .await;
    assert_eq!(answer.status, StatusCode::OK);

    let mut feed = MonitorFeed {
        response: provider.monitor_feed().await,
        buffer: Vec::new(),
    };
    let (event, data) = feed.next().await;
    assert_eq!(event, "snapshot");

    let entries = entries_of(&data);
    let captured: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry["model"] == json!("mon/resp"))
        .collect();
    let [entry] = captured.as_slice() else {
        panic!("exactly one entry for mon/resp, got {}", captured.len());
    };

    assert_entry(
        entry,
        "responses",
        "mon/resp",
        200,
        &responses_body("mon/resp"),
        &settled("upstream/alpha", "hello"),
        false,
    );
}

/// R1b, stream-failure side: a stream that dies mid-flight settles with the text that arrived
/// before the error (and no entry at all for a stream that never produced a chunk carries the
/// classified payload - pinned here via the empty-text branch of a chunk-less failure).
#[tokio::test]
async fn a_mid_stream_failure_settles_with_the_text_that_arrived() {
    let _serial = serial();

    const CHUNK: &str =
        r#"{"id":"c1","object":"chat.completion.chunk","choices":[{"delta":{"content":"he"}}]}"#;
    const ERROR: &str =
        r#"{"error":{"message":"quota","type":"insufficient_quota","code":"insufficient_quota"}}"#;

    let provider = Provider::start(
        &row("mon/err", "upstream/alpha"),
        vec![Reply::Stream {
            frames: vec![frame(CHUNK), frame(ERROR)],
        }],
    )
    .await;

    let answer = provider
        .post(CHAT_COMPLETIONS_ROUTE, streaming(chat_body("mon/err")))
        .await;
    assert_eq!(
        answer.status,
        StatusCode::OK,
        "the head was already committed"
    );
    assert!(
        !answer.text().contains("[DONE]"),
        "the error frame IS the termination"
    );

    let mut feed = MonitorFeed {
        response: provider.monitor_feed().await,
        buffer: Vec::new(),
    };
    let (event, data) = feed.next().await;
    assert_eq!(event, "snapshot");

    let expected_text =
        serde_json::to_string(&serde_json::from_str::<Value>(CHUNK).expect("json")).expect("json");

    let entries = entries_of(&data);
    let captured: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry["model"] == json!("mon/err"))
        .collect();
    let [entry] = captured.as_slice() else {
        panic!("exactly one entry for mon/err, got {}", captured.len());
    };

    assert_entry(
        entry,
        "chat/completions",
        "mon/err",
        200,
        &streaming(chat_body("mon/err")),
        &json!(expected_text),
        false,
    );
}

/// R1c + R1d: the route is GET-only (the gateway's verb refusal otherwise), carries the stream
/// headers and the wildcard origin a cross-origin `EventSource` needs, and the snapshot frame
/// arrives on connect.
#[tokio::test]
async fn the_monitor_route_is_get_only_streams_sse_and_answers_the_wildcard_origin() {
    let _serial = serial();

    let provider = Provider::start(&row("mon/verb", "upstream/alpha"), vec![]).await;

    let refusal = provider
        .request(Method::POST, MONITOR_ROUTE, Some("{}".to_owned()))
        .await;
    assert_eq!(refusal.status, StatusCode::BAD_REQUEST);
    assert_eq!(refusal.json(), json!({ "error": HANDLER_NOT_FOUND }));
    assert_eq!(refusal.header("content-type"), Some(JSON_CONTENT_TYPE));

    let mut feed = MonitorFeed {
        response: provider.monitor_feed().await,
        buffer: Vec::new(),
    };

    // The stream headers, read off the live response before any frame: the `streamSSE` pair this
    // module writes for its relay streams, plus the gateway's wildcard origin - which is exactly
    // what a GitHub Pages `EventSource` dialling a container origin needs for a simple GET.
    assert_eq!(feed.response.status(), StatusCode::OK);
    assert_eq!(
        feed.response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
    assert_eq!(
        feed.response
            .headers()
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-cache")
    );
    assert_eq!(
        feed.response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("*"),
        "a cross-origin EventSource may read the stream"
    );

    let (event, data) = feed.next().await;
    assert_eq!(event, "snapshot");
    assert!(
        data["entries"].is_array(),
        "the snapshot always carries the array"
    );
}

/// The stream-failure twin of the above, for the branch a stream that died BEFORE its first
/// chunk takes: no text arrived, so the entry carries the classified frame's payload instead.
#[tokio::test]
async fn a_stream_that_died_before_its_first_chunk_settles_with_the_error_payload() {
    let _serial = serial();

    const ERROR: &str =
        r#"{"error":{"message":"quota","type":"insufficient_quota","code":"insufficient_quota"}}"#;

    let provider = Provider::start(
        &row("mon/dead", "upstream/alpha"),
        vec![Reply::Stream {
            frames: vec![frame(ERROR)],
        }],
    )
    .await;

    let answer = provider
        .post(CHAT_COMPLETIONS_ROUTE, streaming(chat_body("mon/dead")))
        .await;
    assert_eq!(answer.status, StatusCode::OK);

    let mut feed = MonitorFeed {
        response: provider.monitor_feed().await,
        buffer: Vec::new(),
    };
    let (event, data) = feed.next().await;
    assert_eq!(event, "snapshot");

    let entries = entries_of(&data);
    let captured: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry["model"] == json!("mon/dead"))
        .collect();
    let [entry] = captured.as_slice() else {
        panic!("exactly one entry for mon/dead, got {}", captured.len());
    };

    // The classified frame's payload is the error text: the frozen constant leads, the upstream's
    // sentence follows (the `unknown` class's rule, pinned byte-for-byte in tests/routes.rs).
    let payload = json!({
        "error": {
            "message": "Upstream stream terminated: quota",
            "type": "stream_error",
            "code": "unknown",
            "param": Value::Null,
        }
    });

    assert_eq!(entry["truncated"], json!(false));
    assert_eq!(entry["status"], json!(200));
    assert_eq!(entry["endpoint"], json!("chat/completions"));
    assert_eq!(
        entry["response"],
        json!(serde_json::to_string(&payload).expect("serialises")),
        "the empty-text branch carries the classified frame's payload"
    );
}
