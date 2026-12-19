//! Several blocking stages in one query: the governed path chains them in
//! bounded memory, with and without spilling, and returns the rows the former
//! materialized executor returned (kept as a digest of each result).
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::sync::Arc;

use og_core::{
    engine::Engine,
    query::{parse, PlannerPipeline},
    storage::{CollectionId, DocumentId, GlacierStorage, MemoryStorage, StorageEngine},
    Document, MemoryGovernor, Value,
};

const ROWS: u64 = 30_000;

fn storage() -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    load(storage.as_ref(), &|| {});
    storage
}

/// The same rows on Glacier, a checkpoint after each eighth: rows come from
/// segments, read as partial documents, and from the delta; the workers of a
/// parallel scan each read several parts.
fn glacier() -> (Engine, std::path::PathBuf) {
    let nonce = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let directory = std::env::temp_dir().join(format!("og-compositions-{}-{nonce}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let storage = Arc::new(GlacierStorage::open(directory.join("compositions.glacier")).unwrap());
    load(storage.as_ref(), &|| storage.checkpoint().unwrap());
    (Engine::new(storage), directory)
}

fn load(storage: &dyn StorageEngine, between: &dyn Fn()) {
    let sales = CollectionId::parse("sales").unwrap();
    let mut transaction = storage.begin().unwrap();
    for n in 0..ROWS {
        if n > 0 && n % (ROWS / 8) == 0 {
            transaction.commit().unwrap();
            between();
            transaction = storage.begin().unwrap();
        }
        let mut document = Document::new();
        document.insert("n", n);
        document.insert("code", format!("A-{:05}", (n * 7919) % 9_000));
        document.insert("qty", n % 7);
        document.insert("period", format!("{:02}-2025", 1 + n % 12));
        if n % 5 == 0 {
            document.insert("note", format!("promo{}", n % 3));
        }
        let id = DocumentId::parse(format!("018bcfe5-6800-7000-8000-{n:012x}")).unwrap();
        transaction.insert(&sales, id, Arc::new(document)).unwrap();
        // Long texts repeated, in a collection of their own: a dictionary whose entries are compressed.
        let mut log = Document::new();
        log.insert("n", n);
        log.insert("qty", n % 7);
        log.insert("comment", format!("delivered to the north warehouse, pallet {} of the spring campaign", n % 211));
        let id = DocumentId::parse(format!("018bcfe5-6800-7000-a000-{n:012x}")).unwrap();
        transaction.insert(&CollectionId::parse("logs").unwrap(), id, Arc::new(log)).unwrap();
        // Articles spread over the segments too.
        if n % (ROWS / 40) == 0 {
            article(&mut *transaction, n / (ROWS / 40));
        }
    }
    transaction.commit().unwrap();
}

fn article(transaction: &mut dyn og_core::storage::StorageTransaction, n: u64) {
    let mut document = Document::new();
    document.insert("code", format!("A-{:05}", n * 10));
    document.insert("label", format!("article {n}"));
    let id = DocumentId::parse(format!("018bcfe5-6800-7000-9000-{n:012x}")).unwrap();
    transaction.insert(&CollectionId::parse("articles").unwrap(), id, Arc::new(document)).unwrap();
}

fn plan(engine: &Engine, text: &str) -> og_core::query::PhysicalPlan {
    let ast = parse(text).unwrap();
    engine.plan(&PlannerPipeline::from_ast(text, &ast).unwrap()).unwrap().physical().clone()
}

fn render(document: &Document) -> String {
    let mut fields = document.iter().map(|(name, value)| format!("{name}={value:?}")).collect::<Vec<_>>();
    fields.sort();
    fields.join(",")
}

fn governed(engine: &Engine, text: &str) -> Result<Vec<String>, String> {
    let physical = plan(engine, text);
    let mut rows = Vec::new();
    engine
        .stream_governed_blocking_pipeline(&physical, &mut |row| {
            rows.push(render(row.document()));
            Ok(())
        })
        .map_err(|error| error.to_string())?
        .unwrap_or_else(|| panic!("{text}: a governed streaming shape"));
    Ok(rows)
}

/// The rows of any query, governed or streamed, in no defined order (sorted).
fn streamed(engine: &Engine, text: &str) -> Result<Vec<String>, String> {
    let physical = plan(engine, text);
    if engine.supports_governed_blocking_streaming(&physical) {
        return governed(engine, text).map(|mut rows| { rows.sort(); rows });
    }
    let mut rows = Vec::new();
    engine.stream_read_pipeline(&physical, &mut |stored| { rows.push(render(stored.document())); Ok(()) }).map_err(|error| error.to_string())?.unwrap_or_else(|| panic!("{text}: a streaming shape"));
    rows.sort();
    Ok(rows)
}

fn digest(rows: &[String]) -> u64 { rows.iter().flat_map(|row| row.bytes().chain(*b"\n")).fold(0xcbf2_9ce4_8422_2325, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)) }

/// Queries whose rows come in a defined order, compared as they come.
const ORDERED: &[(&str, u64)] = &[
    ("on sales | sort qty desc, n | limit 500 | group code | sort count desc, code", 0xae6fa523c192b7b7),
    ("on sales | distinct code | sort code desc | limit 30", 0xe05c53dfb24a4599),
    ("on sales | distinct period | sort period", 0x75346dd63116fc0c),
    ("on sales | group code | where count > 3 | sort count desc, code", 0xa1e2532f8221b3c8),
    ("on sales | group code, qty | derive x = qty * 2 | sort x desc, code | limit 7", 0x7e22b8aa9a79d218),
    ("on sales | where qty == 3 | sort n desc | limit 40 | group period | sort period", 0x3ef2d2685a1de134),
    ("on sales | group period | sort period | distinct count", 0xbdda4aa57ac7ffb9),
    ("on sales | group code | sort count desc, code | limit 50 | sort code | first", 0xae1274fa0af80f1f),
    ("on sales | group code | select code, count | sort code desc | skip 5 | limit 5", 0x89e8fefd5e2bd427),
    ("on sales as s | where n < 400 | lookup articles as a | where a.code == s.code | into article | end | where n < 300 | sort n desc | limit 20", 0x279343b87cdebc29),
    ("on sales | where n < 50 | union | on articles | end | sort code, n", 0x3b59d27861cfeeea),
    ("on sales | where qty == 1 | sort n | distinct period", 0x0ea9a78331291a65),
    ("on sales | where qty == 2 | sort code, n | distinct code | sort n desc | limit 15", 0xbd89603a7330b78e),
    ("on sales | group code | group count | sort count", 0xc0860af20ad0af5c),
    ("on sales as s | group code | where count > 3 | lookup articles as a | where a.code == s.code | into article | end | sort code | limit 30", 0xbabd676b8efdf608),
    ("on sales | group period | union | on articles | where code < \"A-00100\" | end | sort period, code", 0x7d288a491e04434a),
    ("on sales | where qty == 5 | group period | sort count desc, period | group count | sort count", 0x937b54987cded8f6),
    ("on sales | group period, code, qty", 0xb8c9c02616ec3bcc),
    ("on sales | group qty, period", 0x17d8c0b742a53998),
    ("on sales | where qty > 3 | union | on sales | where qty < 2 | derive t = qty * 2 | end | group period, t | sort period, t", 0xeb5217813c903ebc),
    ("on sales | where n < 100 | union | on articles | where code < \"A-00050\" | end | group code | sort code", 0xab5dc3af10419642),
];

/// Queries whose final stage defines no order, compared as sets.
const UNORDERED: &[(&str, u64)] = &[
    ("on sales | sort n | limit 100 | group code", 0x01bada3001c9e95f),
    ("on sales | where qty == 4 | sort n desc | limit 300 | distinct code", 0xcea974d923511fa5),
    ("on sales | group code, period | group code", 0x13ed8371e6e28149),
    ("on sales | distinct code | count", 0xd6b1016033891f4a),
    ("on sales | distinct code, period, qty", 0x558b90c7285ba44d),
    ("on sales | group code | where count > 4 | count", 0xb654bd23eabd40d7),
    ("on sales | sort n | limit 2000 | pivot | rows period | columns qty | values n | aggregate sum | end", 0x9570478a90c77a53),
];

fn check(engine: &Engine) {
    for (list, ordered) in [(ORDERED, true), (UNORDERED, false)] {
        for (text, expected) in list {
            let mut rows = governed(engine, text).unwrap_or_else(|error| panic!("{text}: {error}"));
            if !ordered {
                rows.sort();
            }
            assert_eq!(digest(&rows), *expected, "{text}");
        }
    }
}

#[test] fn chained_blocking_stages_return_what_the_executor_returned() { check(&Engine::new(storage())); }

#[test] fn chained_blocking_stages_read_partial_documents_on_glacier() { let (engine, directory) = glacier(); check(&engine); drop(engine); let _ = std::fs::remove_dir_all(directory); }

/// Groups many workers folded that spill, by ranges of keys, then read in parallel by the stages after them.
#[test] fn chained_blocking_stages_spill_within_a_small_memory_on_glacier() { let (engine, directory) = glacier(); let limited = engine.with_memory_governor(MemoryGovernor::with_limit(6 * 1024 * 1024)); for text in ["on sales | group code, qty | group qty | sort qty", "on sales | group code, qty | select _id, code | sort code, _id | limit 50", "on sales | group code, qty | count"] { assert_eq!(governed(&limited, text), governed(&Engine::new(storage()), text), "{text}"); } drop(limited); let _ = std::fs::remove_dir_all(directory); }
#[test] fn chained_blocking_stages_spill_within_a_small_memory() { let limited = Engine::new(storage()).with_memory_governor(MemoryGovernor::with_limit(6 * 1024 * 1024)); check(&limited); assert_eq!(limited.memory_governor().reserved_bytes(), 0, "every stage returns its memory"); }

#[test] fn a_sample_after_a_blocking_stage_keeps_its_size() { let engine = Engine::new(storage()); let rows = governed(&engine, "on sales | group code | sample 10 | sort code").unwrap(); assert_eq!(rows.len(), 10); let mut sorted = rows.clone(); sorted.sort(); assert_eq!(rows, sorted); let rows = governed(&engine, "on sales | sort n | sample 5 | count").unwrap(); assert_eq!(rows, vec![format!("count={:?}", Value::from(5u64))]); }

#[test] fn later_sorts_and_groups_spill_to_runs() { use og_core::query::ExecutionStrategy::{ExternalGroup, ExternalSort}; let storage = storage(); let oracle = Engine::new(storage.clone()); let limited = Engine::new(storage).with_memory_governor(MemoryGovernor::with_limit(2 * 1024 * 1024)); for (text, strategy) in [("on sales | union | on articles | end | sort code, n", ExternalSort), ("on sales | union | on articles | end | group code, qty | sort code", ExternalGroup)] { let physical = plan(&limited, text); let mut rows = Vec::new(); let statistics = limited.stream_governed_blocking_pipeline(&physical, &mut |row| { rows.push(render(row.document())); Ok(()) }).unwrap().unwrap(); assert!(statistics.strategies().contains(strategy), "{text}: {:?}", statistics.strategies()); assert_eq!(rows, governed(&oracle, text).unwrap(), "{text}"); } }

/// Filters that keep few rows, or runs of rows, of a block: on Glacier only those rows are loaded.
#[test] fn selective_filters_on_glacier_return_the_rows_of_the_memory_store() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); for query in ["on sales | where code == \"A-00007\" | group period | sort period", "on sales | where qty == 3 | group code | sort code", "on sales | where n >= 100 and n < 1300 | group period | sort period", "on sales | where n >= 100 and n < 1300 and qty != 2 | sort n desc | limit 2000 | group qty | sort qty", "on sales | where period > \"11\" | group code | sort code | limit 20", "on sales | where code == \"absent\" | group period | sort period", "on sales | where note == \"promo1\" | group qty | sort qty", "on sales | where qty / (n - 20000) > 0 | group period | sort period"] { let expected = governed(&memory, query); assert!(expected.as_ref().map_or(true, |rows| !rows.is_empty() || query.contains("absent")), "{query}: {expected:?}"); assert_eq!(governed(&glacier, query), expected, "{query}"); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }

/// Top-N, `where | count` and the keys of a `lookup` read on the workers of a parallel scan: ties keep the order of one scan.
#[test] fn counts_of_rows_tested_against_the_empty_string_on_glacier_count_as_the_memory_store_does() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); for query in ["on sales | where code != \"\" | count", "on sales | where period == \"\" | count", "on sales | where code != \"\" and code != \"\" | count"] { assert_eq!(streamed(&glacier, query), streamed(&memory, query), "{query}"); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }
#[test] fn strings_of_compressed_dictionaries_on_glacier_are_read_as_the_memory_store_reads_them() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); for query in ["on logs | group | by comment | count as c | end | sort comment", "on logs | where qty == 3 | derive l = len(comment), c = upper(comment) | group | by l, c | count as k | end | sort l, c", "on logs | where comment != \"x\" | group | by qty | min comment as m | end | sort qty", "on logs | where contains(comment, \"pallet 7\") | select n, comment | sort n | limit 30", "on logs | where n < 5000 | derive d = if(qty > 2, comment, \"short\"), e = coalesce(none, comment), f = comment? | group | by d, e, f | count as k | end | sort d, e, f"] { assert_eq!(streamed(&glacier, query), streamed(&memory, query), "{query}"); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }
#[test] fn the_workers_of_a_scan_return_what_one_scan_returns() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); for query in ["on sales | sort qty | limit 50 | select n, qty", "on sales | sort qty desc, period | limit 300 | select n", "on sales as s | lookup articles as a | where a.code == s.code | into article | end | sort n | limit 20"] { assert_eq!(governed(&glacier, query), governed(&memory, query), "{query}"); } let count = |engine: &Engine| { let mut rows = Vec::new(); engine.stream_read_pipeline(&plan(engine, "on sales | where qty == 3 | count"), &mut |row| { rows.push(render(row.document())); Ok(()) }).unwrap().unwrap(); rows }; assert_eq!(count(&glacier), count(&memory)); drop(glacier); let _ = std::fs::remove_dir_all(directory); }

/// The stages after a `group` read its groups as a collection: by cells (a sum that saw no number is absent, `count` stands in when no measure has a value), by blocks, by row identifiers.
#[test] fn the_stages_after_a_group_read_its_groups_as_a_collection() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); for engine in [&memory, &glacier] { let count = |text: &str| governed(engine, text).unwrap(); assert_eq!(count("on sales | group code, period | count"), count("on sales | distinct code, period | count")); assert_eq!(count("on sales | group | by period | sum note as s | end | where count > 0 | count"), vec![format!("count={:?}", Value::from(12u64))]); assert_eq!(count("on sales | group | by period | sum note as s | end | where count > 0 | sort period | limit 1"), vec![format!("count={:?},period={:?}", Value::from(2500u64), Value::from("01-2025"))]); assert_eq!(count("on sales | group period | select _id | sort _id"), count("on sales | group period | sort period | select _id | sort _id")); assert_eq!(count("on sales | group period as k.y | where k.y == \"03-2025\" | select k"), vec![format!("k={:?}", Value::object(Document::from_fields([("y", Value::from("03-2025"))])))]); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }
#[test] fn a_limit_after_filters_keeps_the_first_rows_they_keep() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); let read = |engine: &Engine, text: &str| { let mut rows = Vec::new(); engine.stream_read_pipeline(&plan(engine, text), &mut |row| { rows.push(format!("{} {}", row.id(), render(row.document()))); Ok(()) }).unwrap().unwrap(); rows }; for (query, whole, skip, limit) in [("on sales | where qty == 3 | limit 5 | select n, qty", "on sales | where qty == 3 | select n, qty", 0, 5), ("on sales | where note? == \"promo1\" | skip 7 | limit 4 | select n", "on sales | where note? == \"promo1\" | select n", 7, 4), ("on sales | where qty == 3 and period > \"06\" | select code | limit 3", "on sales | where qty == 3 and period > \"06\" | select code", 0, 3), ("on sales | where qty == 3 | limit 6", "on sales | where qty == 3", 0, 6), ("on sales | where code == \"absent\" | limit 2", "on sales | where code == \"absent\"", 0, 2), ("on sales | where qty == 1 | limit 0 | select n", "on sales | where qty == 1 | select n", 0, 0)] { for engine in [&memory, &glacier] { let all = read(engine, whole); let expected = all.iter().skip(skip).take(limit).cloned().collect::<Vec<_>>(); assert_eq!(read(engine, query), expected, "{query}"); } } assert!(read(&glacier, "on sales | where qty == 3 | limit 6").iter().any(|row| !row.contains("note=")), "whole rows hold only their fields"); drop(glacier); let _ = std::fs::remove_dir_all(directory); }
/// Many groups sorted whole on their fields, merged by ranges of keys then sorted there, give the rows of the memory store (ties in key order, `_id` the key rank); bounded, the first of them.
#[test] fn sorted_groups_of_many_keys_on_glacier_return_the_rows_of_the_memory_store() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); for (query, bounded) in [("on sales | group | by n | count as c | sum qty as q | end | sort q desc", 5), ("on sales | group | by code, qty | count as c | end | sort c, code", 7), ("on sales | group n, qty | sort qty desc, n", 4), ("on sales | group | by n, qty | end | group | by count, n | end | sort count, n desc", 3), ("on sales | group | by n | max code as m | end | sort m | select _id, n, m", 6)] { let expected = governed(&memory, query); assert!(expected.as_ref().is_ok_and(|rows| rows.len() > 64), "{query}: {expected:?}"); assert_eq!(governed(&glacier, query), expected, "{query}"); let first = governed(&glacier, &format!("{query} | limit {bounded}")); assert_eq!(first, expected.map(|rows| rows.into_iter().take(bounded).collect()), "{query} | limit {bounded}"); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }
/// A group of the many groups of another, which reads them in any order (merged by ranges, left out of key order), gives the rows of the memory store; a `first` after them reads them in key order.
#[test] fn bounded_groups_on_glacier_leave_out_the_rows_past_their_frontier_as_the_memory_store_does() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); /* A full `group | limit` leaves out the rows whose first key sorts past its largest kept key, before they are loaded: by numbers, behind a filter that cannot fail, by a text or a field some rows lack (not decided there). */ for query in ["on sales | group | by qty, n | count as c | end | limit 9", "on sales | group n, qty | limit 25", "on sales | group | by qty, code | count as c | end | limit 12", "on sales | where qty != 3 | group | by qty, code | count as c | end | limit 12", "on sales | group | by note, qty | count as c | end | limit 5", "on sales | group | by period, n | count as c | end | limit 7"] { let expected = governed(&memory, query); assert!(expected.as_ref().is_ok_and(|rows| !rows.is_empty()), "{query}: {expected:?}"); assert_eq!(governed(&glacier, query), expected, "{query}"); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }
#[test] fn text_filters_on_glacier_decide_by_codes_as_the_memory_store_does() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); /* Tests against texts read the codes of the strings, each code's text once; the rows kept read the strings. A first test the codes cannot decide (computed) runs on rows whose coded column is read from its codes. */ for query in ["on sales | where contains(code, \"A-001\") | count", "on sales | where starts_with(code, \"A-00\") and period != \"\" | group | by period | count as c | end", "on sales | where code == \"A-00007\" | select n, code, period", "on sales | where code != \"A-00007\" and contains(period, \"1-20\") | count", "on sales | where ends_with(code, \"7\") | sort n desc | limit 5 | select n, code", "on sales | where contains(code, \"A-0\") | sort code | limit 5 | select n, code", "on sales | where contains(to_string(n), \"77\") and contains(code, \"A-00\") | select n, code", "on sales | where n > 100 and contains(code, \"9\") | group | by qty | min code as m | count as c | end"] { let expected = streamed(&memory, query); assert!(expected.as_ref().is_ok_and(|rows| !rows.is_empty()), "{query}: {expected:?}"); assert_eq!(streamed(&glacier, query), expected, "{query}"); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }
#[test] fn groups_of_many_groups_on_glacier_return_the_rows_of_the_memory_store() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); for query in ["on sales | distinct n, qty | group | by qty | count as u | end | sort u desc, qty", "on sales | group | by n, code | sum qty as q | count as c | end | group | by code | sum q | sum c | count as u | min n as m | end | sort code", "on sales | derive f = qty / 3 | group | by n, qty | sum f as s | end | group | by qty | sum s | avg s as a | end | sort qty", "on sales | group | by qty, n | count as c | end | group | by qty | first n as f | last n as l | end | sort qty", "on sales | group | by code, n | count as c | end | group | by code | first n as f | last n as l | end | sort code", "on sales | group | by n, qty | count as c | end | group | by qty | count as u | end | count"] { let expected = governed(&memory, query); assert!(expected.as_ref().is_ok_and(|rows| !rows.is_empty()), "{query}: {expected:?}"); assert_eq!(governed(&glacier, query), expected, "{query}"); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }
#[test] fn top_groups_of_many_keys_on_glacier_return_the_rows_of_the_memory_store() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); let queries = ["on sales | group | by n | count as c | sum qty as q | end | sort q desc | limit 7", "on sales | group | by code | count as c | sum qty as q | avg qty as a | min period as p | end | sort c desc | limit 9", "on sales | group | by code, qty | count as c | max n as m | end | sort m desc | limit 5", "on sales | group | by n, qty | count as c | end | sort c desc | limit 4", "on sales | derive f = qty / 3 | group | by code | sum f as s | count as c | end | sort s desc | limit 6", "on sales | group | by code | count as c | end | sort c desc | limit 5 | select _id, code, c", "on sales | group | by note, code | count as c | end | sort c desc | limit 5 | select _id, note, code, c", "on sales | group | by n | min code as m | max period as p | count as c | end | sort m desc | limit 5", "on sales | derive f = qty / 3 | group | by n | sum f as s | end | sort s desc | limit 6", "on sales | group | by qty, n | count as c | max code as m | end | sort m desc, c | limit 5 | select _id, qty, n, m"]; let expected = queries.map(|query| governed(&memory, query)); for (query, expected) in queries.iter().zip(&expected) { assert!(expected.as_ref().is_ok_and(|rows| !rows.is_empty()), "{query}: {expected:?}"); assert_eq!(&governed(&glacier, query), expected, "{query}"); } let limited = glacier.with_memory_governor(MemoryGovernor::with_limit(6 * 1024 * 1024)); for (query, expected) in queries.iter().zip(&expected) { assert_eq!(&governed(&limited, query), expected, "{query} in a small memory"); } drop(limited); let _ = std::fs::remove_dir_all(directory); }
#[test] fn rows_of_filters_on_glacier_come_in_the_order_of_the_memory_store() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); let queries = ["on sales | where qty > 4 | select n, code", "on sales | where code == \"A-00007\" or qty == 6 | select n, qty, note", "on sales | where qty == 2 and n > 100", "on sales | where n >= 29000 | select n | derive m = n * 2", "on sales | where qty != 3 | where 10 / (qty - 3) > 4 | select n, qty", "on sales | where note == \"promo1\" | select n, qty"]; let streamed = |engine: &Engine, query: &str| { let mut rows = Vec::new(); let streamed = engine.stream_read_pipeline(&plan(engine, query), &mut |stored| { rows.push(render(stored.document())); Ok(()) }).map_err(|error| error.to_string()); streamed.map(|statistics| (statistics.is_some(), rows)) }; for query in queries { let expected = streamed(&memory, query); assert!(expected.as_ref().map_or(query.contains("note"), |(_, rows)| !rows.is_empty()), "{query}: {expected:?}"); assert_eq!(streamed(&glacier, query).map(|(_, rows)| rows), expected.map(|(_, rows)| rows), "{query}"); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }
#[test] fn keys_computed_from_other_keys_after_a_bounded_sort_on_glacier_return_the_rows_of_the_memory_store() { let (memory, (glacier, directory)) = (Engine::new(storage()), glacier()); for query in ["on sales | group | by qty, qty - 1 as q1, qty * 2 as q2 | count as c | end | sort c desc, qty | limit 3", "on sales | group | by n, n + 1 as m | count as c | max code as k | end | sort k desc | skip 2 | limit 4", "on sales | group | by qty, qty + 1 as q | count as c | end | sort q desc | limit 2", "on sales | group | by 1 as one, code | count as c | end | sort c desc, code | limit 3", "on sales | where n < 0 | group | by 1 as one, code | count as c | end | sort c desc | limit 3"] { let expected = governed(&memory, query); assert!(expected.as_ref().is_ok_and(|rows| !rows.is_empty() || query.contains("n < 0")), "{query}: {expected:?}"); assert_eq!(governed(&glacier, query), expected, "{query}"); } drop(glacier); let _ = std::fs::remove_dir_all(directory); }
