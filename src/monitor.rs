//! The request/response monitor: a process-wide in-memory ring of the latest captured pairs,
//! plus the SSE fan-out the `GET /providers/private/v1/monitor` route streams from it.
//!
//! # What this is for
//!
//! The `@loadscript/provider` UI watches live traffic through this crate: it connects once with
//! `EventSource`, receives ONE `snapshot` event carrying the ring's contents (newest last), and
//! then one `entry` event per newly captured request/response pair. The ring is the crate's whole
//! memory of traffic: [`MONITOR_CAPACITY`] entries, FIFO-evicted, process lifetime, NEVER
//! persisted - so closing and reopening the UI starts from whatever the process still holds, and
//! a process restart starts from an empty ring. That is the contract the UI is built against; the
//! TypeScript provider has no counterpart (its `/stats` HTML dashboard is counters, not traffic),
//! so this module is a port ADDITION, recorded in `knowledge.md` and the README.
//!
//! # The entry shape (contract - the UI parses exactly this)
//!
//! ```json
//! {
//!   "id": 7,
//!   "at": "2026-12-19T12:34:56Z",
//!   "endpoint": "chat/completions",
//!   "model": "local/strata",
//!   "status": 200,
//!   "durationMs": 812,
//!   "request": { "...": "the parsed request body, or its raw text when it did not parse" },
//!   "response": { "...": "the settled completion JSON" },
//!   "truncated": false
//! }
//! ```
//!
//! Key order is insertion order (`serde_json`'s `preserve_order`), the same discipline every other
//! document on this surface follows. `endpoint` is the mount's path suffix (`chat/completions` or
//! `responses`), NOT the route folder name the log lines use (`chat-completion` / `responses`).
//!
//! # Capture rules (decided here, consumed by `serve.rs`)
//!
//!   * ONE entry per request that reaches routing: the two model-lookup 404s, a forwarded or
//!     constant upstream failure, the settled JSON completion, and the stream's terminal frame
//!     (clean exhaustion OR the classified error frame - the entry settles when the stream does).
//!     Refusals BEFORE a body is parsed (verb miss, 503 readiness, unreadable body, `null` body)
//!     are not completions and are not captured - the ring is traffic, not gate chatter.
//!   * `response` is the completion `Value` on the JSON path and the accumulated relayed chunk
//!     text (each relayed chunk's re-serialised payload, newline-joined) on the stream path.
//!   * Per-side body cap [`MONITOR_BODY_CAP`]: a side larger than the cap is cut at a char
//!     boundary and stored as its string, and `truncated` becomes `true` (either side, one flag).
//!     `request` falls back to the raw body TEXT when the body did not parse as JSON.
//!   * Capture never blocks request handling meaningfully: [`Monitor::capture`] takes the ring
//!     lock only to build and push the entry, and never across an await (every call site is a
//!     synchronous point in the handler or the relay's `poll_next`).
//!
//! # Why the fan-out is per-subscriber `tokio::sync::mpsc` channels
//!
//! Each connected monitor gets an unbounded channel; [`Monitor::capture`] sends the entry `Arc`
//! to every live sender and prunes the dead ones. `tokio`'s `sync` feature is already enabled in
//! this graph (hyper-util, under axum, turns it on - `cargo tree -e features -i tokio --depth 1`
//! shows `tokio feature "sync"`), so no new package enters the lockfile and the
//! sibling-lockfile subset rule (`tests/transport.rs::the_lock_package_set_is_a_strict_subset_of_the_siblings`)
//! is untouched. Unbounded on purpose: a monitor UI that stops reading must not be able to slow a
//! completion down, and the only thing it can pile up is frames this process already holds. The
//! stream dedupes by entry id, so a dropped connection costs nothing but a reconnect.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use futures_util::Stream;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc::{self, UnboundedReceiver, error::TryRecvError};

/// The ring's capacity: the latest [`MONITOR_CAPACITY`] captured entries, FIFO-evicted.
/// A contract constant - the UI's snapshot is "the few latest in memory".
pub const MONITOR_CAPACITY: usize = 20;

/// The per-side body cap, in bytes: a request or response larger than this is cut at a char
/// boundary, stored as its text, and flagged through the entry's `truncated`.
pub const MONITOR_BODY_CAP: usize = 64 * 1024;

/// The heartbeat cadence: one `: ping` comment frame per idle interval, so a proxy that reaps
/// silent connections does not cut a monitor the UI still has open. A comment line carries no
/// payload - this crate's own decoder skips it (`sse.rs`, recorded leniency 3), and so does any
/// `EventSource`.
const PING_EVERY: Duration = Duration::from_secs(15);

/// What one captured request's response side was: a settled JSON document, or relayed stream text.
pub enum CapturedResponse {
    /// The settled completion document (or a refusal's `{error: …}` body) as a JSON value.
    Json(Value),
    /// The accumulated relayed SSE text of a stream: each chunk's re-serialised payload,
    /// newline-joined, cut at the cap while the stream ran (hence the flag the caller passes).
    Text(String),
}

/// Everything a stream-path capture needs, handed to `serve::Relay` at the response head and
/// settled when the stream terminates. Built in `serve::completion` while the request is still
/// fully described; the relay owns it until settlement.
pub struct MonitorTap {
    /// The entry's `endpoint` value: the mount's path suffix (`chat/completions` / `responses`).
    pub surface: &'static str,
    /// The routing id the request named (`""` when the body named no usable model).
    pub model: String,
    /// The parsed request body (or its raw text when it did not parse), cloned for the entry.
    pub request: Value,
    /// When the handler started - `durationMs` is measured from here to settlement.
    pub started: Instant,
}

/// The ring, its id counter and the live subscribers, behind one short-lived lock.
struct Inner {
    entries: VecDeque<Arc<Value>>,
    next_id: u64,
    /// One sender per connected monitor stream, in connect order. A send that fails (the client
    /// dropped) prunes the sender on the next capture.
    senders: Vec<mpsc::UnboundedSender<Arc<Value>>>,
}

/// The process-wide monitor: the ring, the id counter, and the fan-out senders.
pub struct Monitor {
    inner: Mutex<Inner>,
}

impl Monitor {
    fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                entries: VecDeque::new(),
                next_id: 1,
                senders: Vec::new(),
            }),
        }
    }

    /// The one monitor of this process, built on first use. Process-wide by contract: both hosts
    /// (the standalone bin and the services route bridge) capture into the same ring, exactly as
    /// [`crate::serve::process_state`] is the one registry.
    #[must_use]
    pub fn process() -> &'static Monitor {
        static MONITOR: OnceLock<Monitor> = OnceLock::new();

        MONITOR.get_or_init(Monitor::new)
    }

    /// The ring's contents, NEWEST LAST - the snapshot one `EventSource` connection starts with.
    #[must_use]
    pub fn snapshot(&self) -> Vec<Value> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        inner
            .entries
            .iter()
            .map(|entry| (**entry).clone())
            .collect()
    }

    /// A receiver for the live entries. Subscribe BEFORE reading [`Monitor::snapshot`] so the
    /// two cannot disagree: entries captured in between land in the channel AND the ring, and
    /// the stream dedupes them by id (see [`MonitorStream`]).
    #[must_use]
    pub fn subscribe(&self) -> UnboundedReceiver<Arc<Value>> {
        let (sender, receiver) = mpsc::unbounded_channel();

        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .senders
            .push(sender);

        receiver
    }

    /// Captures one entry: builds it, pushes it into the ring (evicting the oldest past
    /// [`MONITOR_CAPACITY`]) and fans it out to every connected monitor. `pre_truncated` is the
    /// caller's own cut fact (the relay's text accumulator stops at the cap mid-stream); it is
    /// OR-ed with the size check this method performs on both sides.
    ///
    /// The lock is held only across entry construction, the push and the sends - an unbounded
    /// send never blocks, so no receiver can hold the ring, and there is no await anywhere in
    /// here (every call site is a synchronous point).
    // 8/7: the seven contract fields of one entry are the signature's shape; packing them into a
    // struct would move the contract one file away from the ring it describes.
    #[allow(clippy::too_many_arguments)]
    pub fn capture(
        &self,
        surface: &str,
        model: &str,
        status: u16,
        duration: Duration,
        request: Value,
        response: CapturedResponse,
        pre_truncated: bool,
    ) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let id = inner.next_id;
        inner.next_id += 1;

        let mut truncated = pre_truncated;
        let request = cap_value(request, &mut truncated);
        let response = match response {
            CapturedResponse::Json(value) => cap_value(value, &mut truncated),
            CapturedResponse::Text(text) => cap_value(Value::String(text), &mut truncated),
        };

        let mut entry = Map::new();
        entry.insert("id".to_owned(), Value::from(id));
        entry.insert("at".to_owned(), Value::String(rfc3339_now()));
        entry.insert("endpoint".to_owned(), Value::String(surface.to_owned()));
        entry.insert("model".to_owned(), Value::String(model.to_owned()));
        entry.insert("status".to_owned(), Value::from(u64::from(status)));
        entry.insert(
            "durationMs".to_owned(),
            Value::from(u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)),
        );
        entry.insert("request".to_owned(), request);
        entry.insert("response".to_owned(), response);
        entry.insert("truncated".to_owned(), Value::Bool(truncated));

        let entry = Arc::new(Value::Object(entry));
        inner.entries.push_back(Arc::clone(&entry));
        if inner.entries.len() > MONITOR_CAPACITY {
            inner.entries.pop_front();
        }

        // Fan out, pruning the senders whose clients dropped. An empty `senders` is the normal
        // idle state of a monitor nobody is watching.
        inner
            .senders
            .retain(|sender| sender.send(Arc::clone(&entry)).is_ok());
    }
}

/// Cuts one side at [`MONITOR_BODY_CAP`], flagging `truncated`. A string side is measured directly;
/// every other value is measured by its serialisation (which `preserve_order` keeps stable), and a
/// side over the cap becomes its text - the entry's shape contract allows a string on either side,
/// and a cut JSON value would not be a value at all.
fn cap_value(value: Value, truncated: &mut bool) -> Value {
    match &value {
        Value::String(text) if text.len() > MONITOR_BODY_CAP => {
            *truncated = true;
            Value::String(truncate_bytes(text))
        }
        Value::String(_) => value,
        other => match serde_json::to_string(other) {
            Ok(text) if text.len() > MONITOR_BODY_CAP => {
                *truncated = true;
                Value::String(truncate_bytes(&text))
            }
            _ => value,
        },
    }
}

/// The first [`MONITOR_BODY_CAP`] bytes of `text`, backed off to a char boundary. A serialised
/// `Value` is pure ASCII (`serde_json` escapes non-ASCII), and the relay accumulator only pushes
/// ASCII too, so in practice this never backs off - the guard is for raw-text fallbacks.
fn truncate_bytes(text: &str) -> String {
    let mut end = MONITOR_BODY_CAP.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }

    text[..end].to_owned()
}

/// The current UTC time as RFC3339 / ISO-8601 (`2026-12-19T12:34:56Z`), computed from the epoch
/// seconds with no date crate: Hinnant's civil-from-days algorithm, the same one `chrono` and
/// `time` run internally. Whole seconds - a monitor entry does not need sub-second precision, and
/// the `Z` suffix keeps the string unambiguous across the UI's timezones.
fn rfc3339_now() -> String {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or_default();

    rfc3339(seconds)
}

/// One epoch-second count -> the RFC3339 string. Split from [`rfc3339_now`] so the calendar
/// arithmetic is testable without a clock.
fn rfc3339(seconds: u64) -> String {
    let days = (seconds / 86_400) as i64;
    let time = seconds % 86_400;
    let (year, month, day) = civil_from_days(days);

    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        time / 3_600,
        (time / 60) % 60,
        time % 60
    )
}

/// Days-since-epoch -> the civil date, Hinnant's algorithm (era arithmetic, no division drift).
fn civil_from_days(days: i64) -> (i64, u64, u64) {
    let shifted = days + 719_468;
    let era = if shifted >= 0 {
        shifted
    } else {
        shifted - 146_096
    } / 146_097;
    let day_of_era = (shifted - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };

    (year + i64::from(month <= 2), month, day)
}

/// The SSE stream one `GET /providers/private/v1/monitor` connection reads: the snapshot frame,
/// then one frame per live entry, then `: ping` comments while idle, until the client drops.
///
/// Hand-framed like every other SSE body on this surface (`serve::sse`, `sse::data_frame`) - no
/// axum `sse` feature is involved. The snapshot is deduped against the live channel by entry id:
/// the stream subscribes BEFORE it snapshots, so an entry captured in that gap arrives twice and
/// only the channel copy is skipped.
pub struct MonitorStream {
    receiver: UnboundedReceiver<Arc<Value>>,
    /// The rendered snapshot frame, emitted exactly once.
    snapshot: Option<String>,
    /// The highest entry id already on the wire (snapshot included) - the dedupe high-water.
    last_id: u64,
    last_ping: Instant,
}

/// The stream for one new monitor connection: subscribe first, snapshot second, then render.
#[must_use]
pub fn monitor_stream() -> MonitorStream {
    let monitor = Monitor::process();

    // Subscribe BEFORE the snapshot read: entries captured between the two calls land in BOTH
    // the channel and the ring, and the id high-water below collapses the duplicate.
    let receiver = monitor.subscribe();
    let entries = monitor.snapshot();
    let last_id = entries
        .last()
        .and_then(|entry| entry.get("id"))
        .and_then(Value::as_u64)
        .unwrap_or_default();

    MonitorStream {
        receiver,
        snapshot: Some(frame("snapshot", &json!({ "entries": entries }))),
        last_id,
        last_ping: Instant::now(),
    }
}

/// One frame of this stream's dialect: `event: <name>\ndata: <json>\n\n`.
fn frame(name: &str, payload: &Value) -> String {
    format!(
        "event: {name}\ndata: {}\n\n",
        serde_json::to_string(payload).unwrap_or_else(|_| "null".to_owned())
    )
}

impl Stream for MonitorStream {
    /// `io::Error` is the shape `Body::from_stream` accepts; nothing here can fail to produce a
    /// frame (a `Value` serialisation that cannot fail falls back to `null`), so the error arm
    /// is never taken - the same totality rule `serve::Relay` states.
    type Item = Result<Bytes, io::Error>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        if let Some(snapshot) = this.snapshot.take() {
            return Poll::Ready(Some(Ok(Bytes::from(snapshot))));
        }

        // One loop wraps drain -> heartbeat -> park, so a deduped entry (the snapshot already
        // carried it) falls straight back to the drain instead of parking on a channel that
        // still has work for this stream.
        loop {
            match this.receiver.try_recv() {
                Ok(entry) => {
                    let id = entry.get("id").and_then(Value::as_u64).unwrap_or_default();
                    if id > this.last_id {
                        this.last_id = id;

                        return Poll::Ready(Some(Ok(Bytes::from(frame("entry", &entry)))));
                    }

                    // Deduped: drain again.
                    continue;
                }
                Err(TryRecvError::Empty) => {
                    // Nothing queued: fall through to the heartbeat and the park below.
                }
                Err(TryRecvError::Disconnected) => return Poll::Ready(None),
            }

            // Heartbeat: only when the channel is empty, so a busy stream never waits on the
            // timer. A comment frame is invisible to every SSE parser, proxy and `EventSource`
            // alike - it exists so an idle monitor is not a silent socket.
            if this.last_ping.elapsed() >= PING_EVERY {
                this.last_ping = Instant::now();

                return Poll::Ready(Some(Ok(Bytes::from_static(b": ping\n\n"))));
            }

            match this.receiver.poll_recv(context) {
                Poll::Ready(Some(entry)) => {
                    let id = entry.get("id").and_then(Value::as_u64).unwrap_or_default();
                    if id > this.last_id {
                        this.last_id = id;

                        return Poll::Ready(Some(Ok(Bytes::from(frame("entry", &entry)))));
                    }

                    // Deduped: back to the drain.
                    continue;
                }
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::{
        CapturedResponse, MONITOR_BODY_CAP, MONITOR_CAPACITY, Monitor, civil_from_days, rfc3339,
        truncate_bytes,
    };

    #[test]
    fn rfc3339_renders_the_calendar_and_the_clock() {
        // The epoch and its day boundary, then the two calendar facts the era arithmetic could
        // get wrong: 2000 IS a leap year (so 2000-02-29 exists and 2000-03-01 is the next day).
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339(86_399), "1970-01-01T23:59:59Z");
        assert_eq!(rfc3339(86_400), "1970-01-02T00:00:00Z");
        assert_eq!(rfc3339(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(rfc3339(951_868_800), "2000-03-01T00:00:00Z");
        // The contract doc's own example, checked against `date -u -d '2026-12-19T12:34:56Z'`.
        assert_eq!(rfc3339(1_797_683_696), "2026-12-19T12:34:56Z");
    }

    #[test]
    fn the_civil_algorithm_agrees_with_the_epoch_renderings() {
        // The decomposition the renderings above are built from, named directly: the day
        // boundaries and the leap day are where an off-by-one in the era arithmetic shows.
        // 10_957 is the day count of 2000-01-01 (30 years with 7 leap days); 11_016 is the
        // leap day itself, `date -u -d '2000-02-29' +%s` / 86_400.
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(1), (1970, 1, 2));
        assert_eq!(civil_from_days(10_957), (2000, 1, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
    }

    #[test]
    fn the_ring_keeps_the_latest_capacity_entries_newest_last() {
        let monitor = Monitor::new();

        for index in 0..(MONITOR_CAPACITY + 5) {
            monitor.capture(
                "chat/completions",
                "test/model",
                200,
                Duration::from_millis(1),
                json!({ "n": index }),
                CapturedResponse::Json(json!({ "ok": true })),
                false,
            );
        }

        let snapshot = monitor.snapshot();
        assert_eq!(snapshot.len(), MONITOR_CAPACITY);

        // ids are contiguous and newest last: the first five were evicted, so the ring starts
        // at 6 and ends at MONITOR_CAPACITY + 5.
        let ids: Vec<u64> = snapshot
            .iter()
            .map(|entry| entry["id"].as_u64().expect("an id"))
            .collect();
        assert_eq!(
            ids,
            (6..=(MONITOR_CAPACITY as u64 + 5)).collect::<Vec<u64>>()
        );

        // The eviction direction: the newest entry carries the LAST captured request.
        assert_eq!(
            snapshot.last().expect("a ring")["request"],
            json!({ "n": MONITOR_CAPACITY as u64 + 4 })
        );
    }

    #[test]
    fn a_side_past_the_body_cap_is_cut_and_flagged() {
        let monitor = Monitor::new();
        let wide = "a".repeat(MONITOR_BODY_CAP + 10);

        monitor.capture(
            "responses",
            "test/model",
            200,
            Duration::ZERO,
            json!({ "pad": wide.clone() }),
            CapturedResponse::Text(wide),
            false,
        );

        let entry = monitor.snapshot().pop().expect("an entry");
        assert_eq!(entry["truncated"], json!(true));
        assert_eq!(
            entry["request"].as_str().expect("a cut string").len(),
            MONITOR_BODY_CAP
        );
        assert_eq!(
            entry["response"].as_str().expect("a cut string").len(),
            MONITOR_BODY_CAP
        );
        assert!(
            entry["request"]
                .as_str()
                .expect("a cut string")
                .starts_with("{\"pad\":\"aaa"),
            "the cut keeps the head of the serialised side"
        );
    }

    #[test]
    fn the_cap_cut_backs_off_to_a_char_boundary() {
        // 3-byte characters: MONITOR_BODY_CAP is not a multiple of 3, so a cut at exactly the cap
        // lands mid-character without the boundary walk, and the result would not be valid UTF-8
        // at the intended length. 65_536 = 3 × 21_845 + 1, so the boundary below the cap is 1 byte
        // short of it.
        let wide = "あ".repeat(MONITOR_BODY_CAP);
        let cut = truncate_bytes(&wide);
        assert_eq!(cut.len(), MONITOR_BODY_CAP - 1);
        assert!(cut.is_char_boundary(cut.len()));
    }
}
