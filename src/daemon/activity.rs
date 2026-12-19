//! What the node serves, kept in the system collection `_activity` (wip/OBSERVABILITE.md).
//!
//! `OGD_ACTIVITY`: `off` (default: nothing is measured), `summary` (one row per minute for each operation, status,
//! error, Place, App instance and identity) or `all` (also one row per request, except `core.health` and `ping`,
//! counted in the minutes only). `OGD_ACTIVITY_KEEP`: the days a row is kept, 30 by default.
//!
//! Every request reaches [`end`] from `Serving::answer`, on the thread that ran it: what only its handler knows (its
//! Place, the error it answered, the bytes it sent) is noted on that thread meanwhile ([`note_place`], [`note_error`],
//! [`note_bytes`], [`note_statistics`], [`note_fields`]). Work done outside a request (a pass of the Files sync, a
//! computation of the usage) is told by [`internal`], in both modes. A worker writes the closed minutes and the waiting rows every minute in one batch, then purges
//! once an hour. A request never waits for it: past [`QUEUE`] rows waiting, a row is lost and counted (`dropped`).
//! The rows name their Place in `place`, not `_place`: they belong to no Place, and the history keeps none of their
//! past ([`crate::helpers::ACTIVITY_COLLECTION`]).
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::cell::RefCell;
use std::sync::atomic::AtomicU8;
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::OnceLock;

use super::*;
use crate::helpers::ACTIVITY_COLLECTION;

/// Rows of `all` waiting for the worker.
const QUEUE: usize = 65_536;
/// Rows of `all` that make the worker write before the minute ends.
const FLUSH_ROWS: usize = 16_384;
const FLUSH: Duration = Duration::from_secs(60);
const PURGE: Duration = Duration::from_secs(3_600);
/// Keys of the minutes not written yet, past which the identity of a new key is `*`.
const MINUTE_KEYS: usize = 10_000;
/// Upper bounds (µs) of the duration buckets of a minute: < 1 ms, 10 ms, 100 ms, 1 s, 10 s, and above.
const BUCKETS: [u64; 5] = [1_000, 10_000, 100_000, 1_000_000, 10_000_000];
/// Asked over and over by the Gateway and the Hub: counted in the minutes, never a row each.
const MINUTES_ONLY: [&str; 2] = ["core.health", "ping"];
/// The figures of a request's last frame (`statistics`) kept and summed in its minute: rows of a query, tokens of a
/// generation.
const STATISTICS: [&str; 8] = ["scanned", "returned", "inserted", "replaced", "deleted", "promptTokens", "cachedPromptTokens", "completionTokens"];

crate::helpers::named! {
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Level { Off => "off", Summary => "summary", All => "all" }
}

impl Level {
    fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() { "off" => Some(Self::Off), "summary" => Some(Self::Summary), "all" => Some(Self::All), _ => None }
    }
}

static LEVEL: AtomicU8 = AtomicU8::new(0);
/// `OGD_ACTIVITY_KEEP`, read at start, also the days the history of the system collections is kept ([`keep_days`]).
static KEEP_DAYS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(30);

/// The days an `_activity` row, and the past of a system collection (the audit of the administration), is kept.
pub(super) fn keep_days() -> u64 { KEEP_DAYS.load(Ordering::Relaxed) }

fn level() -> Level { match LEVEL.load(Ordering::Relaxed) { 0 => Level::Off, 1 => Level::Summary, _ => Level::All } }

/// What the handler of the request running on this thread tells.
#[derive(Debug, Default)]
struct Note { place: Option<String>, app: Option<String>, error: Option<String>, forwarded: bool, bytes_in: u64, bytes_out: u64, statistics: Option<[u64; STATISTICS.len()]>, fields: serde_json::Map<String, JsonValue> }

thread_local! { static NOTE: RefCell<Option<Note>> = const { RefCell::new(None) }; }

fn noted(change: impl FnOnce(&mut Note)) { NOTE.with(|note| if let Some(note) = note.borrow_mut().as_mut() { change(note) }); }

/// A request starts on this thread.
pub(super) fn begin() { if level() != Level::Off { NOTE.with(|note| *note.borrow_mut() = Some(Note::default())); } }

/// Whether the request running on this thread is noted: what costs to tell is told only then.
pub(super) fn active() -> bool { NOTE.with(|note| note.borrow().is_some()) }

/// Bytes the request sends.
pub(super) fn note_bytes(bytes: usize) { noted(|note| note.bytes_out += bytes as u64); }

/// Bytes the request receives after its message (a file uploaded raw).
pub(super) fn note_bytes_in(bytes: u64) { noted(|note| note.bytes_in += bytes); }

/// The `statistics` of the request's last frame.
pub(super) fn note_statistics(statistics: &JsonValue) {
    noted(|note| { let summed = note.statistics.get_or_insert_with(Default::default); for (sum, name) in summed.iter_mut().zip(STATISTICS) { *sum += statistics[name].as_u64().unwrap_or(0); } });
}

/// Fields of the request's own (an object; its `null` values are left out), built only when the request is noted.
pub(super) fn note_fields(fields: impl FnOnce() -> JsonValue) {
    noted(|note| if let JsonValue::Object(fields) = fields() { note.fields.extend(fields.into_iter().filter(|(_, value)| !value.is_null())); });
}

/// A query: the hash of its text as asked, what the result cache did, the time to prepare it.
pub(super) fn note_query(hash: u64, cache: &str, prepare_us: u64) { note_fields(|| serde_json::json!({"hash": format!("{hash:016x}"), "cache": cache, "prepareUs": prepare_us})); }

/// Work done outside a request, started at `started`, failed with `error`: one row, whatever the mode.
pub(super) fn internal(op: &'static str, started: Instant, error: Option<&str>, fields: JsonValue) {
    let Some(state) = STATE.get() else { return };
    let mut row = serde_json::json!({"at": unix_time_millis(), "kind": "internal", "op": op, "status": if error.is_some() { "error" } else { "ok" }, "us": elapsed_micros(started)});
    put(&mut row, &[("error", error.map(str::to_owned))]);
    if let (JsonValue::Object(row), JsonValue::Object(fields)) = (&mut row, fields) { row.extend(fields.into_iter().filter(|(_, value)| !value.is_null())); }
    let mut events = lock_unpoisoned(&state.events);
    if events.len() < QUEUE { events.push(row); } else { state.dropped.fetch_add(1, Ordering::Relaxed); }
}

/// The error the request answers.
pub(super) fn note_error(code: &str) { noted(|note| { note.error.get_or_insert_with(|| code.to_owned()); }); }

/// The Place and App instance the request names in its data (`placeId`, or those of its `context`), if any: the Places
/// its handler loads on its way (a list of Places, of Apps) are not the request's.
pub(super) fn note_asked(data: &JsonValue) {
    if !active() { return; }
    let field = |names: &[&str]| names.iter().find_map(|name| data[*name].as_str().or_else(|| data["context"][*name].as_str())).filter(|value| !value.is_empty());
    if let Some(place) = field(&["placeId"]) { note_place(place, field(&["appInstanceId", "targetInstanceId", "instanceId"])); }
}

/// The Place (and App instance) the request reads or changes: the first named.
pub(super) fn note_place(place: &str, app: Option<&str>) {
    noted(|note| { note.place.get_or_insert_with(|| place.to_owned()); if note.place.as_deref() == Some(place) && note.app.is_none() { note.app = app.map(str::to_owned); } });
}

/// A frame of the request: its error, or the `statistics` of its last frame.
pub(super) fn note_last_frame(frame: &crate::protocol::StreamResponse) {
    match frame {
        crate::protocol::StreamResponse::Error { error, .. } => note_error(&error.code),
        crate::protocol::StreamResponse::Complete { statistics: Some(statistics), .. } => note_statistics(statistics),
        _ => {}
    }
}

/// The upstream authority answered the request.
pub(super) fn note_forwarded() { noted(|note| note.forwarded = true); }

/// A request answered, as `Serving::answer` saw it.
pub(super) struct Served<'a> { pub op: &'static str, pub started: Instant, pub decode_us: u64, pub wait_us: u64, pub bytes_in: usize, pub connection: u64, pub gateway: bool, pub principal: &'a Principal }

#[derive(Debug)]
struct Record { at: u64, op: &'static str, status: &'static str, error: Option<String>, us: u64, decode_us: u64, wait_us: u64, bytes_in: u64, bytes_out: u64, connection: u64, transport: &'static str, identity: Option<String>, device: Option<String>, place: Option<String>, app: Option<String>, statistics: Option<[u64; STATISTICS.len()]>, fields: serde_json::Map<String, JsonValue> }

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key { minute: u64, op: &'static str, status: &'static str, error: Option<String>, place: Option<String>, app: Option<String>, identity: Option<String> }

#[derive(Debug, Default)]
struct Minute { count: u64, us_sum: u64, us_max: u64, buckets: [u64; BUCKETS.len() + 1], bytes_in: u64, bytes_out: u64, statistics: [u64; STATISTICS.len()], cache_hits: u64 }

struct State { minutes: Mutex<HashMap<Key, Minute>>, rows: Option<SyncSender<Record>>, events: Mutex<Vec<JsonValue>>, dropped: AtomicU64 }

impl State {
    fn new(rows: Option<SyncSender<Record>>) -> Self { Self { minutes: Mutex::new(HashMap::new()), rows, events: Mutex::new(Vec::new()), dropped: AtomicU64::new(0) } }
}

static STATE: OnceLock<State> = OnceLock::new();

/// The request started by [`begin`] on this thread is answered.
pub(super) fn end(served: Served<'_>) {
    let Some(note) = NOTE.with(|note| note.borrow_mut().take()) else { return };
    let Some(state) = STATE.get() else { return };
    let us = elapsed_micros(served.started);
    let (identity, device) = match served.principal {
        Principal::Identity { identity_id, device_id } => (Some(identity_id.clone()), (!device_id.is_empty()).then(|| device_id.clone())),
        Principal::Anonymous => (None, None),
    };
    let status = match note.error.as_deref() { Some("query.cancelled") => "cancelled", Some(_) => "error", None if note.forwarded => "forwarded", None => "ok" };
    let record = Record { at: unix_time_millis().saturating_sub(us / 1_000), op: served.op, status, error: note.error, us, decode_us: served.decode_us, wait_us: served.wait_us, bytes_in: served.bytes_in as u64 + note.bytes_in, bytes_out: note.bytes_out, connection: served.connection, transport: if served.gateway { "gateway" } else { "direct" }, identity, device, place: note.place, app: note.app, statistics: note.statistics, fields: note.fields };
    state.add(&record);
    if let Some(rows) = state.rows.as_ref().filter(|_| !MINUTES_ONLY.contains(&record.op)) {
        if rows.try_send(record).is_err() { state.dropped.fetch_add(1, Ordering::Relaxed); }
    }
}

impl State {
    fn add(&self, record: &Record) {
        let mut minutes = lock_unpoisoned(&self.minutes);
        let mut key = Key { minute: record.at / 60_000, op: record.op, status: record.status, error: record.error.clone(), place: record.place.clone(), app: record.app.clone(), identity: record.identity.clone() };
        if minutes.len() >= MINUTE_KEYS && !minutes.contains_key(&key) { key.identity = Some("*".to_owned()); }
        let minute = minutes.entry(key).or_default();
        minute.count += 1;
        minute.us_sum += record.us;
        minute.us_max = minute.us_max.max(record.us);
        minute.buckets[BUCKETS.iter().take_while(|bound| record.us >= **bound).count()] += 1;
        minute.bytes_in += record.bytes_in;
        minute.bytes_out += record.bytes_out;
        for (sum, value) in minute.statistics.iter_mut().zip(record.statistics.unwrap_or_default()) { *sum += value; }
        minute.cache_hits += u64::from(record.fields.get("cache").is_some_and(|cache| cache == "hit"));
    }

    /// The rows of the minutes before `now` (ms), or of all of them, taken out.
    fn minutes(&self, now: Option<u64>) -> Vec<JsonValue> {
        let mut minutes = lock_unpoisoned(&self.minutes);
        let closed: Vec<Key> = minutes.keys().filter(|key| now.is_none_or(|now| key.minute < now / 60_000)).cloned().collect();
        closed.into_iter().filter_map(|key| minutes.remove(&key).map(|minute| {
            let mut row = serde_json::json!({"at": key.minute * 60_000, "kind": "minute", "op": key.op, "status": key.status, "count": minute.count, "usSum": minute.us_sum, "usMax": minute.us_max, "usBuckets": minute.buckets, "bytesIn": minute.bytes_in, "bytesOut": minute.bytes_out});
            put(&mut row, &[("error", key.error), ("place", key.place), ("app", key.app), ("identity", key.identity)]);
            for (name, sum) in STATISTICS.iter().zip(minute.statistics).filter(|(_, sum)| *sum > 0) { row[*name] = sum.into(); }
            if minute.cache_hits > 0 { row["cacheHits"] = minute.cache_hits.into(); }
            row
        })).collect()
    }

    /// The rows to write now: those waiting, the minutes closed (or all of them) and what was lost.
    fn drain(&self, waiting: Option<&Receiver<Record>>, rows: &mut Vec<JsonValue>, now: Option<u64>) {
        rows.extend(waiting.into_iter().flat_map(Receiver::try_iter).map(Record::json));
        rows.extend(self.minutes(now));
        rows.append(&mut lock_unpoisoned(&self.events));
        let dropped = self.dropped.swap(0, Ordering::Relaxed);
        if dropped > 0 { rows.push(serde_json::json!({"at": unix_time_millis(), "kind": "dropped", "count": dropped})); }
    }
}

impl Record {
    fn json(self) -> JsonValue {
        let mut row = serde_json::json!({"at": self.at, "kind": "request", "op": self.op, "status": self.status, "us": self.us, "decodeUs": self.decode_us, "waitUs": self.wait_us, "bytesIn": self.bytes_in, "bytesOut": self.bytes_out, "connection": self.connection, "transport": self.transport});
        put(&mut row, &[("error", self.error), ("identity", self.identity), ("device", self.device), ("place", self.place), ("app", self.app)]);
        for (name, value) in STATISTICS.iter().zip(self.statistics.into_iter().flatten()) { row[*name] = value.into(); }
        if let JsonValue::Object(row) = &mut row { for (name, value) in self.fields { row.entry(name).or_insert(value); } }
        row
    }
}

/// Sets the fields given a value.
fn put(row: &mut JsonValue, fields: &[(&str, Option<String>)]) {
    for (name, value) in fields { if let Some(value) = value { row[*name] = value.as_str().into(); } }
}

fn write(engine: &Engine, rows: Vec<JsonValue>) {
    let count = rows.len();
    if let Err(error) = engine.insert_rows(None, ACTIVITY_COLLECTION, rows, &[]) { eprintln!("ogd: {count} activity rows lost: {error}"); }
}

fn purge(engine: &Engine, keep_days: u64) {
    let before = unix_time_millis().saturating_sub(keep_days.saturating_mul(86_400_000));
    if let Err(response) = Cx::node(engine).run(format!("on {ACTIVITY_COLLECTION} | where at < {before} | delete")) { eprintln!("ogd: activity purge failed: {response:?}"); }
}

/// Reads `OGD_ACTIVITY` and `OGD_ACTIVITY_KEEP`, then, unless off, writes the start of the node and starts the worker.
pub(super) fn start(engine: Arc<Engine>) -> Result<(), DaemonError> {
    let level = env_text("OGD_ACTIVITY").map_or(Ok(Level::Off), |value| Level::parse(&value).ok_or_else(|| DaemonError::Runtime(format!("invalid OGD_ACTIVITY {value:?}: off, summary or all"))))?;
    let keep_days = env_text("OGD_ACTIVITY_KEEP").map_or(Ok(30), |value| value.parse::<u64>().ok().filter(|days| *days > 0).ok_or_else(|| DaemonError::Runtime(format!("invalid OGD_ACTIVITY_KEEP {value:?}: a number of days"))))?;
    KEEP_DAYS.store(keep_days, Ordering::Relaxed);
    if level == Level::Off { return Ok(()); }
    let (rows, waiting) = if level == Level::All { let (rows, waiting) = sync_channel(QUEUE); (Some(rows), Some(waiting)) } else { (None, None) };
    if STATE.set(State::new(rows)).is_err() { return Ok(()); }
    write(&engine, vec![serde_json::json!({"at": unix_time_millis(), "kind": "node", "op": "start", "version": env!("CARGO_PKG_VERSION"), "features": build_profile::feature_names(), "maxThreads": crate::helpers::max_threads(), "activity": level.as_str(), "keepDays": keep_days})]);
    LEVEL.store(if level == Level::All { 2 } else { 1 }, Ordering::Relaxed);
    thread::Builder::new().name("og-activity".to_owned()).spawn(move || run(&engine, waiting.as_ref(), keep_days)).map_err(|error| DaemonError::Runtime(format!("activity worker: {error}")))?;
    Ok(())
}

fn run(engine: &Engine, waiting: Option<&Receiver<Record>>, keep_days: u64) {
    let state = STATE.get().expect("activity state is set before its worker starts");
    let (mut rows, mut flush_at, mut purge_at) = (Vec::new(), Instant::now() + FLUSH, Instant::now());
    loop {
        if Instant::now() >= purge_at { purge(engine, keep_days); purge_at = Instant::now() + PURGE; }
        let wait = flush_at.saturating_duration_since(Instant::now());
        match waiting {
            Some(waiting) => if let Ok(record) = waiting.recv_timeout(wait) { rows.push(record.json()); rows.extend(waiting.try_iter().take(FLUSH_ROWS).map(Record::json)); },
            None => thread::sleep(wait),
        }
        if rows.len() < FLUSH_ROWS && Instant::now() < flush_at { continue; }
        flush_at = Instant::now() + FLUSH;
        state.drain(None, &mut rows, Some(unix_time_millis()));
        if !rows.is_empty() { write(engine, std::mem::take(&mut rows)); }
    }
}

/// Test only: turns `all` on in this process (once), and gives the rows waiting and every minute, taken out.
#[cfg(test)]
pub(super) fn test_rows() -> Vec<JsonValue> {
    static WAITING: OnceLock<Mutex<Receiver<Record>>> = OnceLock::new();
    let waiting = WAITING.get_or_init(|| {
        let (rows, waiting) = sync_channel(QUEUE);
        let _ = STATE.set(State::new(Some(rows)));
        LEVEL.store(2, Ordering::Relaxed);
        Mutex::new(waiting)
    });
    let mut rows = Vec::new();
    STATE.get().expect("set above").drain(Some(&lock_unpoisoned(waiting)), &mut rows, None);
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(at: u64, us: u64) -> Record { Record { at, op: "query.execute", status: "ok", error: None, us, decode_us: 0, wait_us: 0, bytes_in: 10, bytes_out: 20, connection: 1, transport: "direct", identity: None, device: None, place: Some("p".to_owned()), app: None, statistics: Some([5, 2, 0, 0, 0, 0, 0, 0]), fields: serde_json::Map::from_iter([("cache".to_owned(), JsonValue::from(if us < 1_000 { "hit" } else { "run" }))]) } }

    #[test] fn a_minute_sums_its_requests_and_is_written_once_closed() { let state = State::new(None); for us in [500, 20_000] { state.add(&record(120_000 + us / 1_000, us)); } assert!(state.minutes(Some(150_000)).is_empty(), "the minute is still open"); let rows = state.minutes(Some(180_000)); assert_eq!(rows, [serde_json::json!({"at": 120_000, "kind": "minute", "op": "query.execute", "status": "ok", "place": "p", "count": 2, "usSum": 20_500, "usMax": 20_000, "usBuckets": [1, 0, 1, 0, 0, 0], "bytesIn": 20, "bytesOut": 40, "scanned": 10, "returned": 4, "cacheHits": 1})]); assert!(state.minutes(None).is_empty()); }
    #[test] fn levels_parse_and_nothing_is_noted_when_off() { assert_eq!(["off", "Summary", "ALL"].map(Level::parse), [Some(Level::Off), Some(Level::Summary), Some(Level::All)]); assert_eq!(Level::parse("on"), None); NOTE.with(|note| *note.borrow_mut() = None); note_error("x"); assert!(NOTE.with(|note| note.borrow().is_none())); }
}
