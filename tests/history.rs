//! `on c as of …` and `on c history` on every backend, through the language.
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::{path::PathBuf, sync::Arc};

use og_core::{
    engine::Engine,
    query::{parse, DocumentScope, PlannerPipeline},
    storage::{
        history::{with_commit_author, with_history_floor, with_snapshots, CommitAuthor, HistoryBound, Retention},
        GlacierStorage, MemoryStorage, StorageEngine,
    },
    Document, Value,
};

fn pipeline(text: &str) -> PlannerPipeline {
    let ast = parse(text).unwrap_or_else(|error| panic!("{text}: {error}"));
    PlannerPipeline::from_ast(text, &ast).unwrap_or_else(|error| panic!("{text}: {error}"))
}

fn ids_desc(rows: &std::collections::HashMap<og_core::storage::DocumentId, Document>) -> Vec<og_core::storage::DocumentId> { let mut ids = rows.keys().copied().collect::<Vec<_>>(); ids.sort_unstable_by(|a, b| b.cmp(a)); ids.truncate(2); ids }

fn int(value: &Value) -> Option<u64> {
    match value.as_number()? {
        og_core::Number::Signed(value) => u64::try_from(*value).ok(),
        og_core::Number::Unsigned(value) => Some(*value),
        og_core::Number::Float(value) => (value.fract() == 0.0 && *value >= 0.0).then_some(*value as u64),
        _ => None,
    }
}

fn engine(storage: Arc<dyn StorageEngine>) -> Engine { Engine::new(storage) }

fn run(engine: &Engine, text: &str) -> Vec<Document> {
    let result = engine.execute(&pipeline(text)).unwrap_or_else(|error| panic!("{text}: {error}"));
    result.output().rows().iter().map(|row| row.document().clone()).collect()
}

/// A read the way `ogd` streams it, when it can.
fn stream(engine: &Engine, text: &str) -> Option<Vec<Document>> {
    let planned = engine.plan(&pipeline(text)).unwrap_or_else(|error| panic!("{text}: {error}"));
    let mut rows = Vec::new();
    let executed = if engine.supports_governed_blocking_streaming(planned.physical()) {
        engine.stream_governed_blocking_pipeline(planned.physical(), &mut |row| { rows.push(row.document().clone()); Ok(()) })
    } else {
        engine.stream_read_pipeline(planned.physical(), &mut |stored| { rows.push(stored.document().clone()); Ok(()) })
    };
    executed.unwrap_or_else(|error| panic!("{text}: {error}")).map(|_| rows)
}

fn error(engine: &Engine, text: &str) -> String {
    match engine.execute(&pipeline(text)) {
        Ok(_) => panic!("{text}: expected an error"),
        Err(error) => error.to_string(),
    }
}

/// `name:age` of each row, in name order.
fn people(rows: &[Document]) -> Vec<String> {
    let mut people = rows.iter().map(|row| format!("{}:{}", row.get("name").and_then(Value::as_str).unwrap_or("?"), row.get("age").and_then(int).map_or_else(|| "-".to_owned(), |age| age.to_string()))).collect::<Vec<_>>();
    people.sort();
    people
}

fn temp(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("og-history-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let _ = std::fs::remove_file(&path);
    path
}

/// Writes a few generations, checks `as of` against the state seen at each
/// of them and `history` against the writes. `generation` reads the store's
/// current generation; `between` runs between steps (checkpoints, reopen).
fn scenario(engine: &Engine, generation: &dyn Fn() -> u64, between: &mut dyn FnMut(usize)) {
    let mut states = vec![(generation(), Vec::<String>::new())];
    let steps = [
        r#"on users | insert [{name: "Alice", age: 31, _place: "p1"}, {name: "Bob", age: 17, _place: "p2"}]"#,
        r#"on users | insert {name: "Carol", age: 45, _place: "p1"}"#,
        r#"on users | where name == "Bob" | set age = 18"#,
        r#"on users | where name == "Alice" | delete"#,
        r#"on users | insert {name: "Dave", age: 52, _place: "p2"}"#,
        r#"on users | where name == "Carol" | set age = 46"#,
    ];
    let author = CommitAuthor { identity: Arc::from("identity-ada"), device: Some(Arc::from("device-1")) };
    for (index, step) in steps.iter().enumerate() {
        with_commit_author(Some(author.clone()), || run(engine, step));
        between(index);
        states.push((generation(), people(&run(engine, "on users"))));
    }
    assert_eq!(states.last().unwrap().1, ["Bob:18", "Carol:46", "Dave:52"]);

    for (at, expected) in &states {
        let query = format!("on users as of {at}");
        assert_eq!(&people(&run(engine, &query)), expected, "{query}");
        if let Some(streamed) = stream(engine, &format!("{query} | sort name")) {
            assert_eq!(&people(&streamed), expected, "{query} (streamed)");
        }
        let counted = run(engine, &format!("{query} | count"));
        assert_eq!(counted[0].get("count").and_then(int), Some(expected.len() as u64), "{query} | count");
        let filtered = run(engine, &format!("{query} | where age >= 18 | sort age desc | limit 1"));
        let oldest = expected.iter().max_by_key(|person| person.split(':').nth(1).unwrap().parse::<i64>().unwrap()).cloned();
        assert_eq!(people(&filtered).first().cloned(), oldest, "{query} | top age");
    }

    // History: one row per write, in generation order.
    let history = run(engine, "on users history");
    let ops = history.iter().map(|row| format!("{}:{}", row.get("_op").and_then(Value::as_str).unwrap(), row.get("name").and_then(Value::as_str).unwrap_or("?"))).collect::<Vec<_>>();
    assert_eq!(ops, ["insert:Alice", "insert:Bob", "insert:Carol", "replace:Bob", "delete:Alice", "insert:Dave", "replace:Carol"]);
    let generations = history.iter().map(|row| row.get("_generation").and_then(int).unwrap()).collect::<Vec<_>>();
    assert!(generations.windows(2).all(|pair| pair[0] <= pair[1]));
    let bob = run(engine, r#"on users history | where name == "Bob" | sort _version"#);
    assert_eq!(bob.iter().map(|row| row.get("_version").and_then(int).unwrap()).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(bob[0].get("_doc_id"), bob[1].get("_doc_id"));
    let ids = engine.execute(&pipeline(r#"on users history | where name == "Bob""#)).unwrap().output().rows().iter().map(|row| *row.id()).collect::<Vec<_>>();
    assert_eq!(ids.len(), 2);
    assert!(ids[0] < ids[1], "history rows have distinct, ordered identifiers");
    let deleted = run(engine, r#"on users history | where _op == "delete""#);
    assert_eq!(deleted[0].get("age").and_then(int), Some(31));
    assert_eq!(deleted[0].get("_version").and_then(int), Some(1));
    let counted = run(engine, "on users history | count");
    assert_eq!(counted[0].get("count").and_then(int), Some(7));
    let last = run(engine, "on users history | sort _generation desc, name | limit 1");
    assert_eq!(people(&last), ["Carol:46"]);

    // `_commits`: what each commit did, by collection and owner, as the history tells it (a delete is the Place's
    // of the version it removed); in a Place, its own commits only.
    let ops = ["insert", "replace", "delete"];
    let mut told = std::collections::BTreeMap::<(u64, String), [u64; 3]>::new();
    for row in &history {
        if let Some(op) = ops.iter().position(|op| row.get("_op").and_then(Value::as_str) == Some(op)) { told.entry((row.get("_generation").and_then(int).unwrap(), row.get("_place").and_then(Value::as_str).unwrap().to_owned())).or_default()[op] += 1; }
    }
    let commits = |rows: Vec<Document>| rows.iter().filter(|row| row.get("collection").and_then(Value::as_str) == Some("users")).map(|row| ((row.get("_generation").and_then(int).unwrap(), row.get("_place").and_then(Value::as_str).unwrap_or("").to_owned()), ops.map(|op| row.get(op).and_then(int).unwrap()))).collect::<std::collections::BTreeMap<_, _>>();
    let all = run(engine, "on _commits");
    assert_eq!(commits(all.clone()), told);
    assert!(told.iter().any(|((_, place), counts)| place == "p1" && *counts == [0, 0, 1]), "Alice's delete is p1's: {told:?}");
    assert!(all.iter().all(|row| row.get("_by").and_then(Value::as_str) == Some("identity-ada") && row.get("_at").and_then(Value::as_str).is_some()), "{all:?}");
    for place in ["p1", "p2"] {
        let scoped = engine.execute_physical_scoped(engine.plan(&pipeline("on _commits")).unwrap().physical(), &DocumentScope::for_place(place)).unwrap().rows().iter().map(|row| row.document().clone()).collect::<Vec<_>>();
        assert_eq!(commits(scoped), told.iter().filter(|((_, owner), _)| owner == place).map(|(key, counts)| (key.clone(), *counts)).collect(), "{place}");
    }

    // A Place scope applies to every version.
    let scoped = engine.execute_physical_scoped(engine.plan(&pipeline(&format!("on users as of {}", states[3].0))).unwrap().physical(), &DocumentScope::for_place("p1")).unwrap();
    assert_eq!(people(&scoped.rows().iter().map(|row| row.document().clone()).collect::<Vec<_>>()), ["Alice:31", "Carol:45"]);
    let scoped_history = engine.execute_physical_scoped(engine.plan(&pipeline("on users history")).unwrap().physical(), &DocumentScope::for_place("p2")).unwrap();
    assert_eq!(scoped_history.rows().len(), 3);
    // The storage leaves out the versions of other Places: the same rows as the whole history filtered, deletes included.
    for place in ["p1", "p2"] {
        let scoped = engine.execute_physical_scoped(engine.plan(&pipeline("on users history | sort _id")).unwrap().physical(), &DocumentScope::for_place(place)).unwrap();
        let whole = engine.execute(&pipeline(&format!(r#"on users history | where _place? == "{place}" | sort _id"#))).unwrap();
        assert_eq!(scoped.rows().iter().map(|row| (*row.id(), row.document().clone())).collect::<Vec<_>>(), whole.output().rows().iter().map(|row| (*row.id(), row.document().clone())).collect::<Vec<_>>(), "{place}: same rows, same identifiers");
        // Read again by identifier (a Top-N keeps its keys alone and reads its winners so): the rows of the history.
        let top = engine.execute_physical_scoped(engine.plan(&pipeline("on users history | sort _generation desc | limit 2")).unwrap().physical(), &DocumentScope::for_place(place)).unwrap();
        let by_id = scoped.rows().iter().map(|row| (*row.id(), row.document().clone())).collect::<std::collections::HashMap<_, _>>();
        assert!(top.rows().len() == 2 && top.rows().iter().all(|row| by_id.get(row.id()) == Some(row.document())), "{place}");
        // A query reading a few fields gets them as from whole documents (the others are not decoded).
        let few = |text: &str| engine.execute_physical_scoped(engine.plan(&pipeline(text)).unwrap().physical(), &DocumentScope::for_place(place)).unwrap().rows().iter().map(|row| row.document().clone()).collect::<Vec<_>>();
        let whole = scoped.rows().iter().map(|row| row.document().clone()).collect::<Vec<_>>();
        let project = |row: &Document| { let mut kept = Document::new(); for field in ["_generation", "_op", "name", "_place"] { if let Some(value) = row.get(field) { kept.insert(field, value.clone()); } } kept };
        assert_eq!(few("on users history | sort _id | select _generation, _op, name, _place"), whole.iter().map(project).collect::<Vec<_>>(), "{place}");
        let mut counts = std::collections::BTreeMap::<(u64, String), u64>::new();
        whole.iter().for_each(|row| *counts.entry((row.get("_generation").and_then(int).unwrap(), row.get("_op").and_then(Value::as_str).unwrap().to_owned())).or_default() += 1);
        // A profile filter of the scope is told on rows of a query that reads no field of theirs.
        let filtered = engine.execute_physical_scoped(engine.plan(&pipeline("on users history | count as n")).unwrap().physical(), &DocumentScope::for_place(place).with_filters([("name".to_owned(), vec![Value::from("Bob")])])).unwrap();
        let bob = whole.iter().filter(|row| row.get("name").is_none_or(|name| *name == Value::from("Bob"))).count() as u64;
        assert_eq!(filtered.rows()[0].document().get("n").and_then(int), Some(bob), "{place}");
        let grouped = few("on users history | group | by _generation, _op | count as n | end | sort _generation, _op");
        assert_eq!(grouped.iter().map(|row| ((row.get("_generation").and_then(int).unwrap(), row.get("_op").and_then(Value::as_str).unwrap().to_owned()), row.get("n").and_then(int).unwrap())).collect::<Vec<_>>(), counts.into_iter().collect::<Vec<_>>(), "{place}");
        let last = engine.execute_physical_scoped(engine.plan(&pipeline("on users history | sort _id desc | limit 2")).unwrap().physical(), &DocumentScope::for_place(place)).unwrap();
        assert_eq!(last.rows().iter().map(|row| *row.id()).collect::<Vec<_>>(), ids_desc(&by_id), "{place}: the last events");
    }

    // `as of` a later time is the current state; a terminal `into` restores a past state.
    assert_eq!(people(&run(engine, r#"on users as of "2999-01-01""#)), states.last().unwrap().1);
    run(engine, &format!("on users as of {} | into users_restored", states[3].0));
    assert_eq!(people(&run(engine, "on users_restored")), states[3].1);

    // Read-only, and not beyond the current generation.
    assert!(error(engine, &format!("on users as of {} | delete", states[3].0)).contains("read-only"));
    assert!(error(engine, "on users as of 999999").contains("after the current generation"));
}

/// The history reads back whole against its chain: no link broken, no commit altered or unchained.
fn whole(storage: &GlacierStorage) {
    let check = storage.verify_history().unwrap();
    assert!(check.broken.is_none() && check.altered.is_empty() && check.unchained.is_empty() && check.verified == check.commits && check.commits > 0, "{check:?}");
}

fn check_authors(engine: &Engine) {
    let history = run(engine, "on users history | where _op == \"replace\"");
    assert!(history.iter().all(|row| row.get("_by") == Some(&Value::from("identity-ada")) && row.get("_by_device") == Some(&Value::from("device-1"))));
    assert!(history.iter().all(|row| row.get("_at").and_then(Value::as_str).is_some_and(|at| at.ends_with('Z'))));
}

#[test] fn memory_keeps_history_when_asked() { let storage = Arc::new(MemoryStorage::with_history()); let engine = engine(storage.clone()); let current = storage.clone(); scenario(&engine, &move || current.generation().unwrap(), &mut |_| {}); check_authors(&engine); let plain = self::engine(Arc::new(MemoryStorage::new())); assert!(error(&plain, "on users as of 0").contains("does not keep history")); }

#[test] fn glacier_keeps_history_across_flushes_and_reopens() { let dir = temp("glacier"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); storage.record_history().unwrap(); let engine = engine(storage.clone()); let current = storage.clone(); let checkpoints = storage.clone(); scenario(&engine, &move || current.generation().unwrap(), &mut |step| if step % 2 == 1 { checkpoints.checkpoint().unwrap() }); check_authors(&engine); drop(engine); drop(checkpoints); drop(storage); let reopened = Arc::new(GlacierStorage::open(&dir).unwrap()); assert!(reopened.keeps_history()); let engine = self::engine(reopened.clone()); assert_eq!(people(&run(&engine, "on users as of 1")), ["Alice:31", "Bob:17"]); assert_eq!(people(&run(&engine, "on users as of 4")), ["Bob:18", "Carol:45"]); assert_eq!(run(&engine, "on users history").len(), 7); check_authors(&engine); whole(&reopened); commits_agree(&engine, reopened.as_ref()); let recorded = commit_rows(&engine); drop(engine); drop(reopened); changes_read_again(&dir, &recorded); let _ = std::fs::remove_dir_all(&dir); }

/// `_commits` holds what the history tells each commit changed, by collection and owner.
fn commits_agree(engine: &Engine, storage: &dyn StorageEngine) {
    let key = |generation: u64, collection: &str, place: Option<&str>, counts: [u64; 3]| format!("{generation} {collection} {place:?} {counts:?}");
    let mut written = run(engine, "on _commits").iter().map(|row| key(row.get("_generation").and_then(int).unwrap(), row.get("collection").and_then(Value::as_str).unwrap(), row.get("_place").and_then(Value::as_str), ["insert", "replace", "delete"].map(|op| row.get(op).and_then(int).unwrap()))).collect::<Vec<_>>();
    written.sort();
    let (_, source) = storage.history().unwrap();
    let mut told = og_core::storage::history::read_commit_changes(&*source, source.floor(), source.generation()).unwrap().into_iter().map(|change| key(change.generation, &change.collection, change.owner.0.as_deref(), change.counts)).collect::<Vec<_>>();
    told.sort();
    assert!(!told.is_empty());
    assert_eq!(written, told);
}

/// `_commits` as rows of text, in order.
fn commit_rows(engine: &Engine) -> Vec<String> { let mut rows = run(engine, "on _commits").iter().map(|row| format!("{:?}", ["_generation", "_by", "collection", "_place", "insert", "replace", "delete"].map(|field| row.get(field).cloned()))).collect::<Vec<_>>(); rows.sort(); rows }

/// Empties `_commits`, as in a store whose commits were made before it was written.
fn forget_commits(storage: &GlacierStorage) {
    let collection = og_core::storage::CollectionId::parse("_commits").unwrap();
    let rows = storage.read().unwrap().scan(&collection, og_core::storage::ScanOptions::default()).unwrap();
    let mut transaction = storage.begin().unwrap();
    for row in rows { transaction.delete(&collection, row.id(), og_core::storage::VersionPrecondition::Any).unwrap(); }
    transaction.commit().unwrap();
}

/// A store whose `_commits` lacks the commits made before it was written gives the same rows, read again from its
/// history and written there once: without a commit since, and with one first (which says `_commits` holds the
/// commits after the one before it).
fn changes_read_again(dir: &std::path::Path, recorded: &[String]) {
    let storage = Arc::new(GlacierStorage::open(dir).unwrap());
    forget_commits(&storage);
    assert_eq!(commit_rows(&self::engine(storage.clone())), recorded, "read again from the history");
    let generation = storage.generation().unwrap();
    assert_eq!(commit_rows(&self::engine(storage.clone())), recorded, "then kept");
    assert_eq!(storage.generation().unwrap(), generation, "written once");
    forget_commits(&storage);
    let engine = self::engine(storage.clone());
    run(&engine, r#"on users | insert {name: "Eve", age: 20, _place: "p2"}"#);
    let eve = format!("Unsigned({})", storage.generation().unwrap());
    let rows = commit_rows(&self::engine(storage.clone()));
    assert_eq!(rows.iter().filter(|row| !row.contains(&eve)).cloned().collect::<Vec<_>>(), recorded, "the commits before read again");
    assert_eq!(rows.iter().filter(|row| row.contains(&eve) && row.contains("\"p2\"")).count(), 1, "the new one written with it: {rows:?}");
}

#[test] fn glacier_history_starts_at_a_baseline_and_keeps_large_commits() { let dir = temp("glacier-base"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = engine(storage.clone()); run(&engine, r#"on items | insert [{k: 1}, {k: 2}]"#); run(&engine, r#"on items | where k == 1 | set k = 10"#); assert!(error(&engine, "on items as of 1").contains("does not keep history")); storage.record_history().unwrap(); let base = storage.generation().unwrap(); assert!(error(&engine, "on items as of 1").contains("keeps history from generation")); /* A commit of 20 000 puts skips the log: its rows are kept as a segment. */ let rows = (0..20_000).map(|index| format!("{{k: {}}}", 100 + index)).collect::<Vec<_>>().join(", "); run(&engine, &format!("on items | insert [{rows}]")); let large = storage.generation().unwrap(); run(&engine, r#"on items | where k == 2 | delete"#); run(&engine, r#"on items | where k >= 100 and k < 110 | set k = k + 100000"#); let count = |text: &str| run(&engine, &format!("{text} | count"))[0].get("count").and_then(int).unwrap(); assert_eq!(count(&format!("on items as of {base}")), 2); assert_eq!(count(&format!("on items as of {large}")), 20_002); assert_eq!(count(&format!("on items as of {large} | where k == 2")), 1); assert_eq!(count("on items | where k == 2"), 0); assert_eq!(count(&format!("on items as of {large} | where k >= 100000")), 0); assert_eq!(count("on items | where k >= 100000"), 10); let history = run(&engine, r#"on items history | where _op != "insert" | sort _generation, k"#); let ops = history.iter().map(|row| row.get("_op").and_then(Value::as_str).unwrap().to_owned()).collect::<Vec<_>>(); assert_eq!(ops.iter().filter(|op| *op == "baseline").count(), 2); assert_eq!(ops.iter().filter(|op| *op == "delete").count(), 1); assert_eq!(ops.iter().filter(|op| *op == "replace").count(), 10); assert_eq!(count("on items history"), 2 + 20_000 + 1 + 10); drop(engine); drop(storage); let reopened = Arc::new(GlacierStorage::open(&dir).unwrap()); whole(&reopened); let engine = self::engine(reopened); assert_eq!(run(&engine, &format!("on items as of {large} | count"))[0].get("count").and_then(int), Some(20_002)); let _ = std::fs::remove_dir_all(&dir); }

#[test] fn temporal_sources_parse_and_keep_aliases() { for text in [r#"on users as of "2026-09-01T00:00:00Z" | count"#, "on users as of 12 as u | where u.age > 3", "on users history as h | count", "on users as of | count"] { parse(text).unwrap_or_else(|error| panic!("{text}: {error}")); } assert!(parse(r#"on users as of where"#).is_err()); let storage: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::with_history()); let engine = engine(storage); run(&engine, r#"on users | insert {name: "Zoe", age: 3}"#); assert_eq!(people(&run(&engine, "on users as of 1 as u | where u.age > 1")), ["Zoe:3"]); /* `as of` without a value stays an alias named `of`. */ assert_eq!(people(&run(&engine, "on users as of | where of.age > 1")), ["Zoe:3"]); /* A text that is not a date names a snapshot of the Place read: without one, the read says what it expected. */ let message = error(&engine, r#"on users as of "yesterday""#); assert!(message.contains("neither a date (ISO-8601) nor a snapshot of this Place"), "{message}"); }

#[test] fn glacier_writes_past_the_query_memory_in_one_transaction() { let dir = temp("glacier-spill"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); storage.record_history().unwrap(); let rows = (0..20_000).map(|index| format!("{{k: {index}, p: \"{}\"}}", "x".repeat(100))).collect::<Vec<_>>().join(", "); run(&engine(storage.clone()), &format!("on items | insert [{rows}]")); let base = storage.generation().unwrap(); let limited = engine(storage.clone()).with_memory_governor(og_core::MemoryGovernor::with_limit(1 << 20)); run(&limited, "on items | into archive"); run(&limited, "on items | where k % 2 == 0 | delete"); let plan = |text: &str| (limited.plan(&pipeline(text)).unwrap().physical().clone(), None); limited.execute_together(&[plan("on archive | where k < 1000 | delete"), plan("on items | derive k = k + 100000 | into archive")]).unwrap(); let count = |engine: &Engine, text: &str| run(engine, &format!("{text} | count"))[0].get("count").and_then(int).unwrap(); assert_eq!([count(&limited, "on items"), count(&limited, "on archive"), count(&limited, "on archive | where k >= 100000"), count(&limited, &format!("on items as of {base}")), count(&limited, "on items history | where _op == \"delete\"")], [10_000, 29_000, 10_000, 20_000, 10_000]); assert!(limited.execute_together(&[plan("on archive | delete"), plan("on _views | delete")]).is_err()); assert_eq!(count(&limited, "on archive"), 29_000); commits_agree(&limited, storage.as_ref()); drop(limited); drop(storage); let reopened = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = engine(reopened.clone()); assert_eq!([count(&engine, "on items"), count(&engine, "on archive"), count(&engine, &format!("on items as of {base}"))], [10_000, 29_000, 20_000]); whole(&reopened); let _ = std::fs::remove_dir_all(&dir); }
#[test] fn glacier_backup_journal_gives_diffs_and_keeps_only_what_they_need() { use og_core::backup::{self, BackupMetadata, BackupSource}; let (dir, backups) = (temp("glacier-journal"), temp("glacier-journal-backups")); std::fs::create_dir_all(&backups).unwrap(); let at = |name: &str| backups.join(format!("{name}.ogb")); let metadata = || BackupMetadata { created_at: 1, source: BackupSource { instance_id: "i".into(), hostname: "h".into(), platform: "p".into(), arch: "a".into(), core_version: "0".into() } }; let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); storage.record_journal().unwrap(); assert!(!storage.keeps_history()); let engine = engine(storage.clone()); let count = |engine: &Engine, text: &str| run(engine, &format!("{text} | count"))[0].get("count").and_then(int).unwrap(); run(&engine, r#"on items | insert [{k: 1}, {k: 2}, {k: 3}]"#); storage.checkpoint().unwrap(); backup::create(storage.as_ref(), &at("full"), metadata()).unwrap(); /* The full backup released what came before it. */ assert!(std::fs::read_dir(dir.join("hist")).unwrap().flatten().all(|entry| !entry.file_name().to_string_lossy().starts_with("w-"))); /* A commit of 20 000 puts skips the log: the journal keeps its segment. */ let rows = (0..20_000).map(|index| format!("{{k: {}}}", 100 + index)).collect::<Vec<_>>().join(", "); run(&engine, &format!("on items | insert [{rows}]")); run(&engine, r#"on items | where k == 2 | delete"#); storage.checkpoint().unwrap(); let one = backup::create_diff(storage.as_ref(), &at("d1"), metadata(), &at("full")).unwrap(); assert_eq!((one.documents, one.removed), (20_000, 1)); run(&engine, r#"on items | where k >= 100 and k < 110 | set k = k + 100000"#); run(&engine, r#"on other | insert {v: 1}"#); assert!(error(&engine, "on items as of 1").contains("does not keep history")); drop(engine); drop(storage); /* The journal survives a reopen. */ let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); assert!(storage.record_history().is_err()); let two = backup::create_diff(storage.as_ref(), &at("d2"), metadata(), &at("d1")).unwrap(); assert_eq!((two.collections, two.documents, two.removed), (2, 11, 0)); let source = self::engine(storage.clone()); let target_dir = temp("glacier-journal-target"); let target = Arc::new(GlacierStorage::open(&target_dir).unwrap()); backup::restore(target.as_ref(), &at("d2"), false).unwrap(); let restored = self::engine(target.clone()); for text in ["on items", "on items | where k >= 100000", "on items | where k == 2", "on other"] { assert_eq!(count(&restored, text), count(&source, text), "{text}"); } /* A diff made from the restored store must start from a full backup. */ assert!(backup::create_diff(target.as_ref(), &at("d3"), metadata(), &at("d2")).is_err()); let _ = [std::fs::remove_dir_all(&dir), std::fs::remove_dir_all(&backups), std::fs::remove_dir_all(&target_dir)]; }
#[test] fn glacier_history_survives_a_backup_with_history() { use og_core::backup::{self, BackupMetadata, BackupSource}; let (dir, target_dir, backups) = (temp("glacier-full"), temp("glacier-full-target"), temp("glacier-full-backups")); std::fs::create_dir_all(&backups).unwrap(); let at = backups.join("full.ogb"); let metadata = BackupMetadata { created_at: 1, source: BackupSource { instance_id: "i".into(), hostname: "h".into(), platform: "p".into(), arch: "a".into(), core_version: "0".into() } }; let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let source = engine(storage.clone()); run(&source, r#"on items | insert [{k: 1}, {k: 2}]"#); run(&source, r#"on items | where k == 2 | set k = 20"#); storage.record_history().unwrap(); let base = storage.generation().unwrap(); let current = storage.clone(); let checkpoints = storage.clone(); scenario(&source, &move || current.generation().unwrap(), &mut |step| if step % 2 == 1 { checkpoints.checkpoint().unwrap() }); let rows = (0..20_000).map(|index| format!("{{k: {}}}", 100 + index)).collect::<Vec<_>>().join(", "); run(&source, &format!("on items | insert [{rows}]")); run(&source, r#"on scratch | insert [{v: 1}, {v: 2}]"#); run(&source, r#"on scratch | delete"#); run(&source, r#"on items | where k >= 100 and k < 105 | delete"#); let last = storage.generation().unwrap(); assert!(backup::create_with_history(&MemoryStorage::new(), &at, metadata.clone()).is_err()); let made = backup::create_with_history(storage.as_ref(), &at, metadata).unwrap(); assert!(made.events > 20_000); assert_eq!(backup::inspect(&at).unwrap().chain.unwrap().history, Some(base)); /* A live store gets the state; a new store, the history too. */ let state_only = Arc::new(MemoryStorage::new()); backup::restore(state_only.as_ref(), &at, false).unwrap(); assert_eq!(people(&run(&engine(state_only), "on users")), ["Bob:18", "Carol:46", "Dave:52"]); let target = Arc::new(GlacierStorage::open(&target_dir).unwrap()); backup::restore_history(target.as_ref(), &at).unwrap(); assert!(backup::restore_history(target.as_ref(), &at).is_err()); let compare = |restored: &Engine| { for generation in base..=last { for text in [format!("on users as of {generation}"), format!("on items as of {generation} | count"), format!("on scratch as of {generation} | count")] { assert_eq!(run(restored, &text), run(&source, &text), "{text}"); } } for text in ["on users history", "on items history | count", "on scratch history", "on items history | where _op == \"delete\" | count"] { assert_eq!(run(restored, text), run(&source, text), "{text}"); } check_authors(restored); }; compare(&engine(target.clone())); assert!(error(&engine(target.clone()), &format!("on users as of {}", base - 1)).contains("keeps history from generation")); drop(target); let restored = Arc::new(GlacierStorage::open(&target_dir).unwrap()); whole(&restored); compare(&engine(restored)); let _ = [std::fs::remove_dir_all(&dir), std::fs::remove_dir_all(&target_dir), std::fs::remove_dir_all(&backups)]; }

/// A floor on the history read (the retention of a Place's pool): `as of` before it is refused, `history` starts at it.
#[test] fn a_history_floor_refuses_an_earlier_as_of_and_leaves_earlier_versions_out() { let storage = Arc::new(MemoryStorage::with_history()); let engine = engine(storage.clone()); let now = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64; let pause = || std::thread::sleep(std::time::Duration::from_millis(5)); run(&engine, r#"on users | insert {name: "Alice", age: 31}"#); let first = storage.generation().unwrap(); pause(); run(&engine, r#"on users | insert {name: "Bob", age: 17}"#); let second = storage.generation().unwrap(); pause(); let floor = now(); pause(); run(&engine, r#"on users | where name == "Bob" | set age = 18"#); let ops = |rows: &[Document]| rows.iter().map(|row| format!("{}:{}", row.get("_op").and_then(Value::as_str).unwrap(), row.get("name").and_then(Value::as_str).unwrap_or("?"))).collect::<Vec<_>>(); let all = run(&engine, "on users history"); assert_eq!(ops(&all), ["insert:Alice", "insert:Bob", "replace:Bob"]); let early = all[0].get("_at").and_then(Value::as_str).unwrap().to_owned(); with_history_floor(Some(HistoryBound::Since(floor)), || { assert_eq!(ops(&run(&engine, "on users history")), ["replace:Bob"]); assert_eq!(run(&engine, "on users history | count")[0].get("count").and_then(int), Some(1)); assert_eq!(people(&run(&engine, &format!("on users as of {second}"))), ["Alice:31", "Bob:17"], "the state the floor found is kept"); assert_eq!(people(&run(&engine, "on users")), ["Alice:31", "Bob:18"]); for query in [format!("on users as of {first}"), format!("on users as of \"{early}\"")] { assert!(error(&engine, &query).contains("earlier than the history this Place keeps"), "{query}"); } }); assert_eq!(people(&run(&engine, &format!("on users as of {first}"))), ["Alice:31"], "no floor outside"); }

/// A purge with a floor per Place: superseded versions older than the floor go, every state from the floor on stays.
#[test] fn a_purge_removes_versions_superseded_before_the_floor_of_their_place() { let dir = temp("glacier-purge"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = engine(storage.clone()); let now = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64; let pause = || std::thread::sleep(std::time::Duration::from_millis(5)); run(&engine, r#"on users | insert [{name: "Alice", age: 31, _place: "p1"}, {name: "Bob", age: 17, _place: "p2"}]"#); storage.record_history().unwrap(); let base = storage.generation().unwrap(); run(&engine, r#"on users | where name == "Alice" | set age = 32"#); run(&engine, r#"on users | where name == "Bob" | set age = 18"#); storage.checkpoint().unwrap(); /* A large commit is kept as a segment of rows: its rows are purged by a list beside it. */ let rows = (0..20_000).map(|index| format!("{{k: {index}, _place: \"p1\"}}")).collect::<Vec<_>>().join(", "); run(&engine, &format!("on items | insert [{rows}]")); run(&engine, "on items | where k < 5 | set k = -1"); let middle = storage.generation().unwrap(); pause(); let floor = now(); pause(); run(&engine, r#"on users | where name == "Alice" | set age = 33"#); run(&engine, r#"on users | where name == "Bob" | delete"#); run(&engine, r#"on users | insert {name: "Carol", age: 45, _place: "p1"}"#); let last = storage.generation().unwrap(); let versions = |name: &str| run(&engine, &format!(r#"on users history | where name == "{name}" | sort _generation"#)).iter().map(|row| row.get("age").and_then(int).unwrap()).collect::<Vec<_>>(); let states = |generations: &[u64]| generations.iter().map(|generation| (people(&run(&engine, &format!("on users as of {generation}"))), run(&engine, &format!("on items as of {generation} | where k < 0 | count"))[0].get("count").and_then(int))).collect::<Vec<_>>(); let (bob, kept) = (versions("Bob"), states(&[middle, middle + 1, last])); assert_eq!((versions("Alice"), people(&run(&engine, &format!("on users as of {base}")))), (vec![31, 32, 33], vec!["Alice:31".to_owned(), "Bob:17".to_owned()])); /* p1 from the floor, p2 kept whole: Alice at the baseline and the 5 rows replaced go. */ let purged = storage.purge_history(&|place| (place == Some("p1")).then_some(Retention::Since(floor)), &|_| Vec::new()).unwrap(); assert_eq!(purged.versions, 6, "{purged:?}"); assert_eq!((versions("Alice"), versions("Bob"), states(&[middle, middle + 1, last])), (vec![32, 33], bob.clone(), kept.clone())); assert_eq!(storage.purge_history(&|place| (place == Some("p1")).then_some(Retention::Since(floor)), &|_| Vec::new()).unwrap().versions, 0, "nothing left to purge"); /* Everything up to now: one version left per live document, none of a deleted one. */ let purged = storage.purge_history(&|_| Some(Retention::Since(now())), &|_| Vec::new()).unwrap(); assert_eq!((purged.versions, versions("Alice"), versions("Bob"), versions("Carol")), (4, vec![33], vec![], vec![45]), "{purged:?}"); assert_eq!(states(&[last]), kept[2..]); /* Below one row in four a segment keeps the list of its purged rows beside it; a Place that keeps nothing has it written again, the list gone. */ let lists = || std::fs::read_dir(dir.join("hist")).unwrap().flatten().filter(|entry| entry.file_name().to_string_lossy().ends_with(".dead")).count(); assert_eq!(lists(), 1, "the 5 purged rows of the large commit"); run(&engine, "on items | where k >= 10 and k < 13 | set k = -2"); let last = storage.generation().unwrap(); let before = states(&[last]); let purged = storage.purge_history(&|_| Some(Retention::Since(i64::MAX)), &|_| Vec::new()).unwrap(); assert_eq!((purged.versions, lists(), states(&[last])), (3, 0, before), "{purged:?}"); assert_eq!(run(&engine, "on items history | count")[0].get("count").and_then(int), Some(20_000)); drop(engine); drop(storage); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = self::engine(storage.clone()); assert_eq!(people(&run(&engine, &format!("on users as of {last}"))), ["Alice:33", "Carol:45"]); assert_eq!(run(&engine, r#"on users history | where name == "Alice""#).len(), 1); assert!(GlacierStorage::open(temp("glacier-purge-plain")).unwrap().purge_history(&|_| None, &|_| Vec::new()).is_err(), "no history, no purge"); whole(&storage); let _ = std::fs::remove_dir_all(dir); }

/// Every past state Glacier reads by itself (live segments masked, history segments, logs) matches the state the
/// memory store rebuilds, whatever wrote it: a baseline of segments, large commits written to segments, small
/// commits, deletes, checkpoints, a reopen.
#[test] fn glacier_reads_each_past_state_as_the_memory_store_does() { let dir = temp("glacier-native-as-of"); let glacier = Arc::new(GlacierStorage::open(&dir).unwrap()); let memory = Arc::new(MemoryStorage::with_history()); let rows = |from: u64, to: u64| (from..to).map(|k| format!("{{k: {k}, g: {}, s: \"v{}\"}}", k % 7, k % 3)).collect::<Vec<_>>().join(", "); let writes = [format!("on items | insert [{}]", rows(0, 20_000)), "on items | where k % 5 == 0 | set s = \"changed\"".to_owned(), "on items | where k < 300 | set g = g + 10".to_owned(), "on items | where k % 11 == 0 | delete".to_owned(), format!("on items | insert [{}]", rows(20_000, 38_000)), "on items | where k >= 19990 and k < 20010 | set s = \"edge\"".to_owned(), "on items | where g == 3 | set g = 30".to_owned(), "on items | where k % 13 == 1 | delete".to_owned()]; let (on_glacier, on_memory) = (engine(glacier.clone()), engine(memory.clone())); run(&on_glacier, &writes[0]); run(&on_memory, &writes[0]); glacier.checkpoint().unwrap(); glacier.record_history().unwrap(); let mut generations = vec![(glacier.generation().unwrap(), memory.generation().unwrap())]; for (step, write) in writes.iter().enumerate().skip(1) { run(&on_glacier, write); run(&on_memory, write); if step % 3 == 0 { glacier.checkpoint().unwrap(); } generations.push((glacier.generation().unwrap(), memory.generation().unwrap())); } let reads = ["| count", "| group g, s | sort g, s", "| where s == \"edge\" or k < 40 | sort k | select k, g, s", "| sort k desc | limit 5 | select k, g, s", "| where k == 19995 | select k, g, s, _version"]; let check = |on_glacier: &Engine, generations: &[(u64, u64)]| for (glacier_at, memory_at) in generations { for read in reads { let (left, right) = (run(on_glacier, &format!("on items as of {glacier_at} {read}")), run(&on_memory, &format!("on items as of {memory_at} {read}"))); let strip = |rows: Vec<Document>| rows.into_iter().map(|mut row| { row.remove("_id"); format!("{row:?}") }).collect::<Vec<_>>(); assert_eq!(strip(left), strip(right), "as of {glacier_at} {read}"); } }; check(&on_glacier, &generations); /* Read again, past states kept: a write to the collection must not serve them for its new states. */ let late = "on items | where k % 17 == 2 | set s = \"late\""; run(&on_glacier, late); run(&on_memory, late); generations.push((glacier.generation().unwrap(), memory.generation().unwrap())); check(&on_glacier, &generations); drop(on_glacier); drop(glacier); let reopened = Arc::new(GlacierStorage::open(&dir).unwrap()); check(&engine(reopened), &generations); let _ = std::fs::remove_dir_all(&dir); }

/// The rows a write returns move to disk past the query's memory with its pending writes: every one comes back, in
/// order, where they used to fail the write.
#[test] fn a_write_returns_rows_past_the_query_memory() { let dir = temp("glacier-returned"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let rows = (0..20_000).map(|index| format!("{{k: {index}, p: \"{}\"}}", "x".repeat(100))).collect::<Vec<_>>().join(", "); run(&engine(storage.clone()), &format!("on items | insert [{rows}]")); let limited = engine(storage.clone()).with_memory_governor(og_core::MemoryGovernor::with_limit(1 << 20)); let returned = run(&limited, "on items | where k % 2 == 1 | set p = \"y\""); assert_eq!(returned.len(), 10_000); assert!(returned.iter().enumerate().all(|(index, row)| row.get("k").and_then(int) == Some(2 * index as u64 + 1) && row.get("p").and_then(Value::as_str) == Some("y"))); assert_eq!(run(&limited, "on items | where p == \"y\" | count")[0].get("count").and_then(int), Some(10_000)); let _ = std::fs::remove_dir_all(&dir); }

/// A Place that keeps the last versions of each document: older ones go, a delete stays after the versions it follows,
/// and the purge tells from which generation every state of the Place is whole; `as of` an earlier state is refused.
#[test] fn a_purge_keeps_the_last_versions_of_each_document_and_tells_from_when_the_past_is_whole() { let dir = temp("glacier-versions"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = engine(storage.clone()); storage.record_history().unwrap(); run(&engine, r#"on users | insert [{name: "Alice", age: 31, _place: "p1"}, {name: "Bob", age: 17, _place: "p1"}, {name: "Dan", age: 60, _place: "p1"}, {name: "Carol", age: 1, _place: "p2"}]"#); for age in [32, 33, 34] { run(&engine, &format!(r#"on users | where name == "Alice" | set age = {age}"#)); } let whole = storage.generation().unwrap() - 1; run(&engine, r#"on users | where name == "Dan" | set age = 61"#); run(&engine, r#"on users | where name == "Dan" | delete"#); for age in [2, 3] { run(&engine, &format!(r#"on users | where name == "Carol" | set age = {age}"#)); } /* A large commit is kept as a segment of rows: its Place is read from the row. */ let rows = (0..20_000).map(|index| format!("{{k: {index}, _place: \"p1\"}}")).collect::<Vec<_>>().join(", "); run(&engine, &format!("on items | insert [{rows}]")); run(&engine, "on items | where k < 5 | set k = k - 10"); run(&engine, "on items | where k < 0 | set k = k - 10"); let last = storage.generation().unwrap(); let versions = |name: &str| run(&engine, &format!(r#"on users history | where name == "{name}" | sort _generation"#)).iter().map(|row| row.get("_op").and_then(Value::as_str).unwrap().to_owned() + ":" + &row.get("age").and_then(int).map_or_else(|| "-".to_owned(), |age| age.to_string())).collect::<Vec<_>>(); let state = people(&run(&engine, &format!("on users as of {last}"))); let purged = storage.purge_history(&|place| (place == Some("p1")).then_some(Retention::Versions(2)), &|_| Vec::new()).unwrap(); /* Alice 31 and 32, and the 5 rows of the large commit twice replaced. */ assert_eq!(purged.versions, 7, "{purged:?}"); assert_eq!((versions("Alice"), versions("Bob"), versions("Dan"), versions("Carol")), (vec!["replace:33".to_owned(), "replace:34".into()], vec!["insert:17".into()], vec!["insert:60".into(), "replace:61".into(), "delete:61".into()], vec!["insert:1".into(), "replace:2".into(), "replace:3".into()])); assert_eq!(run(&engine, "on items history | count")[0].get("count").and_then(int), Some(20_005)); assert_eq!(people(&run(&engine, &format!("on users as of {last}"))), state); /* Every state from Alice at 33 on is whole; the rows of the large commit were replaced later. */ let from = purged.floors["p1"]; assert!(from > whole && from <= last, "{purged:?}"); assert_eq!(purged.floors.len(), 1); assert_eq!(people(&run(&engine, &format!("on users as of {whole}"))), ["Alice:33", "Bob:17", "Carol:1", "Dan:60"]); with_history_floor(Some(HistoryBound::From(from)), || { assert!(error(&engine, &format!("on users as of {}", from - 1)).contains("earlier than the history this Place keeps")); assert_eq!(run(&engine, &format!("on items as of {from} | count"))[0].get("count").and_then(int), Some(20_000)); assert_eq!(versions("Alice").len(), 2, "history shows what is kept"); }); let again = storage.purge_history(&|place| (place == Some("p1")).then_some(Retention::Versions(2)), &|_| Vec::new()).unwrap(); assert_eq!((again.versions, again.floors.len()), (0, 0), "nothing left to purge"); /* One version: the current one, and a delete with the version it removed. */ let purged = storage.purge_history(&|place| (place == Some("p1")).then_some(Retention::Versions(1)), &|_| Vec::new()).unwrap(); assert_eq!((versions("Alice"), versions("Dan")), (vec!["replace:34".to_owned()], vec!["replace:61".to_owned(), "delete:61".into()]), "{purged:?}"); drop(engine); drop(storage); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = self::engine(storage); assert_eq!(people(&run(&engine, &format!("on users as of {last}"))), state); assert_eq!(run(&engine, r#"on users history | where name == "Alice" | count"#)[0].get("count").and_then(int), Some(1)); let _ = std::fs::remove_dir_all(dir); }

/// A snapshot keeps the state of its Place at its generation whatever the rule of the Place: the versions current
/// then stay through every purge, and `as of "name"` reads them under any floor; deleted, they go at the next purge.
#[test] fn a_snapshot_keeps_its_state_through_the_purges_and_reads_under_any_floor() { let dir = temp("glacier-snapshots"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = engine(storage.clone()); storage.record_history().unwrap(); run(&engine, r#"on users | insert [{name: "Alice", age: 31, _place: "p1"}, {name: "Bob", age: 17, _place: "p1"}, {name: "Carol", age: 1, _place: "p2"}]"#); run(&engine, r#"on users | where name == "Alice" | set age = 32"#); let year_end = storage.generation().unwrap(); for age in [33, 34] { run(&engine, &format!(r#"on users | where name == "Alice" | set age = {age}"#)); } run(&engine, r#"on users | where name == "Bob" | delete"#); for age in [2, 3] { run(&engine, &format!(r#"on users | where name == "Carol" | set age = {age}"#)); } let snapshots = Arc::new([("year-end".to_owned(), year_end)].into_iter().collect::<std::collections::HashMap<_, _>>()); let kept = vec!["Alice:32".to_owned(), "Bob:17".into()]; let read = |floor: Option<HistoryBound>| with_snapshots(Some(snapshots.clone()), || with_history_floor(floor, || people(&run(&engine, r#"on users as of "year-end" | where _place == "p1""#)))); assert_eq!(read(None), kept); /* One version kept, the snapshot of p1 pins Alice at 32 and Bob before his delete; p2 has none. */ let pinned = |place: &str| if place == "p1" { vec![year_end] } else { Vec::new() }; let purged = storage.purge_history(&|_| Some(Retention::Versions(1)), &pinned).unwrap(); assert_eq!(purged.versions, 4, "Alice 31 and 33, Carol 1 and 2: {purged:?}"); let ages = |name: &str| run(&engine, &format!(r#"on users history | where name == "{name}" | sort _generation"#)).iter().map(|row| row.get("age").and_then(int).unwrap()).collect::<Vec<_>>(); assert_eq!((ages("Alice"), ages("Bob"), ages("Carol")), (vec![32, 34], vec![17, 17], vec![3])); let from = purged.floors["p1"]; assert!(from > year_end); assert_eq!(read(Some(HistoryBound::From(from))), kept, "read under the floor of the Place"); assert_eq!(read(Some(HistoryBound::Since(i64::MAX - 1))), kept, "and under a floor of days"); assert!(with_history_floor(Some(HistoryBound::From(from)), || error(&engine, &format!("on users as of {year_end}"))).contains("earlier than the history"), "the same generation without its name is bound"); /* A rule of days pins the same way, and nothing more goes while the snapshot stays. */ assert_eq!(storage.purge_history(&|_| Some(Retention::Since(i64::MAX - 1)), &pinned).unwrap().versions, 0); assert_eq!(read(None), kept); /* Deleted, the snapshot frees its versions; its name is then unknown. */ let purged = storage.purge_history(&|_| Some(Retention::Versions(1)), &|_| Vec::new()).unwrap(); assert_eq!((purged.versions, ages("Alice"), ages("Bob")), (1, vec![34], vec![17, 17]), "Alice 32; Bob keeps his last version and its delete: {purged:?}"); assert!(with_snapshots(None, || error(&engine, r#"on users as of "year-end""#)).contains("neither a date (ISO-8601) nor a snapshot of this Place")); assert!(error(&engine, r#"on users as of "2026-13-45""#).contains("neither a date (ISO-8601) nor a snapshot")); let _ = std::fs::remove_dir_all(dir); }

/// The history keeps none of the past of `_activity` (what the node served; `history` does not read system collections): a purge drops it.
#[test] fn a_purge_keeps_nothing_of_the_past_of_the_activity() { let dir = temp("glacier-activity"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = engine(storage.clone()); storage.record_history().unwrap(); run(&engine, r#"on _activity | insert [{at: 1, op: "ping"}, {at: 2, op: "ping"}]"#); run(&engine, r#"on users | insert {name: "Alice", age: 31}"#); run(&engine, "on _activity | where at == 1 | delete"); run(&engine, r#"on users | where name == "Alice" | set age = 32"#); /* The insert and delete of the row deleted go; the row kept and the past of users stay. */ assert_eq!(storage.purge_history(&|_| None, &|_| Vec::new()).unwrap().versions, 2); assert_eq!(storage.purge_history(&|_| None, &|_| Vec::new()).unwrap().versions, 0); let count = |text: &str| run(&engine, &format!("{text} | count"))[0].get("count").and_then(int).unwrap(); assert_eq!((count("on users history"), count("on _activity")), (2, 1)); let _ = std::fs::remove_dir_all(&dir); }

/// The audit of the administration: `history` reads the past of its system collections (who changed what), never
/// `as of`, and not that of the others (secrets); the purge keeps that past by the rule asked for the collection
/// (`floor_of("_pools")`, the days of `OGD_ACTIVITY_KEEP` in ogd), apart from the rules of the Places.
#[test] fn the_past_of_the_administration_is_read_with_history_and_purged_by_its_own_rule() { let dir = temp("glacier-audit"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = engine(storage.clone()); storage.record_history().unwrap(); run(&engine, r#"on _pools | insert {poolId: "a", label: "A"}"#); run(&engine, r#"on _credentials | insert {identityId: "i", secret: "s"}"#); run(&engine, r#"on users | insert {name: "Alice", age: 31, _place: "p1"}"#); for label in ["B", "C"] { run(&engine, &format!(r#"on _pools | set label = "{label}""#)); } run(&engine, r#"on users | set age = 32"#); let labels = || run(&engine, "on _pools history | sort _generation").iter().map(|row| row.get("label").and_then(Value::as_str).unwrap().to_owned()).collect::<Vec<_>>(); assert_eq!(labels(), ["A", "B", "C"]); assert!(error(&engine, "on _pools as of 1").contains("not available on system collections")); assert!(error(&engine, "on _credentials history").contains("not available on system collections")); /* The rule of the system collections keeps the last version; that of p1 everything. */ let asked = std::cell::RefCell::new(Vec::new()); let purged = storage.purge_history(&|key| { asked.borrow_mut().push(key.map(str::to_owned)); key.filter(|key| key.starts_with('_')).map(|_| Retention::Since(i64::MAX - 1)) }, &|_| Vec::new()).unwrap(); assert_eq!(purged.versions, 2, "pools A and B: {purged:?}"); assert!(purged.floors.is_empty()); assert_eq!(labels(), ["C"]); assert_eq!(run(&engine, "on users history | count")[0].get("count").and_then(int), Some(2)); let mut asked = asked.into_inner(); asked.sort(); assert_eq!(asked, [Some("_credentials".to_owned()), Some("_pools".into()), Some("p1".into())]); let _ = std::fs::remove_dir_all(dir); }

/// The chain of the history (`hist/CHAIN`): every commit, small (log) or large (segment), and every purge links in;
/// read again, the history is whole. A history file removed or a commit's author edited behind the store's back shows.
#[test] fn the_chain_of_the_history_tells_a_past_rewritten_behind_the_store_from_a_purge() { let dir = temp("glacier-chain"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); let engine = engine(storage.clone()); storage.record_history().unwrap(); with_commit_author(Some(CommitAuthor { identity: Arc::from("identity-ada"), device: None }), || { run(&engine, r#"on users | insert [{name: "Alice", age: 31, _place: "p1"}, {name: "Bob", age: 17, _place: "p1"}]"#); for age in [32, 33] { run(&engine, &format!(r#"on users | where name == "Alice" | set age = {age}"#)); } run(&engine, r#"on users | where name == "Bob" | delete"#); }); let rows = (0..20_000).map(|index| format!("{{k: {index}, _place: \"p1\"}}")).collect::<Vec<_>>().join(", "); run(&engine, &format!("on items | insert [{rows}]")); run(&engine, "on items | where k < 5 | set k = k - 10"); let check = storage.verify_history().unwrap(); assert!(check.broken.is_none() && check.altered.is_empty() && check.unchained.is_empty() && check.commits >= 6 && check.verified == check.commits, "{check:?}"); assert_eq!(storage.history_head().unwrap().map(|head| head.head), Some(check.head.clone())); /* A purge removes versions of logs and of the large commit: what it removed is chained, the history stays whole. */ assert!(storage.purge_history(&|_| Some(Retention::Versions(1)), &|_| Vec::new()).unwrap().versions >= 7); let purged = storage.verify_history().unwrap(); assert!(purged.broken.is_none() && purged.altered.is_empty() && purged.verified == check.commits, "{purged:?}"); assert_ne!(purged.head, check.head, "the purge links in"); /* A history file removed by hand: its commits no longer add up. */ let hist = dir.join("hist"); let log = std::fs::read_dir(&hist).unwrap().flatten().map(|entry| entry.path()).find(|path| path.file_name().and_then(|name| name.to_str()).is_some_and(|name| name.starts_with("w-"))).expect("an archived log"); let kept = std::fs::read(&log).unwrap(); std::fs::remove_file(&log).unwrap(); assert!(!storage.verify_history().unwrap().altered.is_empty()); std::fs::write(&log, &kept).unwrap(); assert!(storage.verify_history().unwrap().altered.is_empty(), "put back, whole again"); let segment = std::fs::read_dir(&hist).unwrap().flatten().map(|entry| entry.path()).find(|path| path.file_name().and_then(|name| name.to_str()).is_some_and(|name| name.starts_with("s-") && name.ends_with(".g6"))).expect("the segment of the large commit"); let large = segment.file_name().and_then(|name| name.to_str()).and_then(|name| name[2..22].parse::<u64>().ok()).unwrap(); let kept = std::fs::read(&segment).unwrap(); std::fs::remove_file(&segment).unwrap(); assert_eq!(storage.verify_history().unwrap().altered, [large]); std::fs::write(&segment, &kept).unwrap(); /* The author of a commit edited in the timeline: its link breaks. */ let timeline = hist.join("TIMELINE"); let mut bytes = std::fs::read(&timeline).unwrap(); let at = bytes.windows(12).position(|window| window == b"identity-ada").unwrap(); bytes[at + 9] = b'b'; std::fs::write(&timeline, &bytes).unwrap(); assert!(storage.verify_history().unwrap().broken.is_some()); drop(engine); drop(storage); let _ = std::fs::remove_dir_all(dir); }

/// `_commits` tells the changes of the data, not of the caches of materialized views nor of `_activity`.
#[test] fn commits_leave_out_caches_and_activity() { let dir = temp("glacier-commits-caches"); let storage = Arc::new(GlacierStorage::open(&dir).unwrap()); storage.record_history().unwrap(); let engine = engine(storage.clone()); let mut transaction = storage.begin().unwrap(); for (name, n) in [("users", 1), ("_cache.v1", 2), ("_cache", 4), ("_activity", 3)] { transaction.insert(&og_core::storage::CollectionId::parse(name).unwrap(), og_core::storage::UuidV7Generator::new().next_id(), Arc::new(Document::from_fields([("n", Value::from(n)), ("_place", Value::from("p1"))]))).unwrap(); } transaction.commit().unwrap(); let rows = run(&engine, "on _commits"); assert_eq!(rows.iter().map(|row| row.get("collection").and_then(Value::as_str).unwrap().to_owned()).collect::<Vec<_>>(), ["users"]); commits_agree(&engine, storage.as_ref()); let _ = std::fs::remove_dir_all(&dir); }
