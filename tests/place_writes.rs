//! Writes in a Place that are not a plain `insert`: the constant rows of `values […]` copied into one of its
//! collections (`into`), and an `insert` closed by `count` (wip/OGCORE_INSERT_VALUES.md).
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::sync::Arc;

use og_core::{
    engine::Engine,
    query::{parse, DocumentScope, PlannerPipeline},
    storage::{GlacierStorage, MemoryStorage, StorageEngine},
    Document, Value,
};

fn pipeline(text: &str) -> PlannerPipeline { PlannerPipeline::from_ast(text, &parse(text).unwrap_or_else(|error| panic!("{text}: {error}"))).unwrap_or_else(|error| panic!("{text}: {error}")) }

/// `text` run in `scope`, its `values […]` stored first as the daemon does ([`og_core::view::literals`]).
fn scoped(engine: &Engine, text: &str, scope: &DocumentScope) -> Result<Vec<Document>, String> {
    let text = og_core::view::literals(engine, text)?;
    let planned = engine.plan(&pipeline(&text)).map_err(|error| error.to_string())?;
    engine.execute_physical_scoped(planned.physical(), scope).map(|output| output.rows().iter().map(|row| row.document().clone()).collect()).map_err(|error| error.to_string())
}

fn run(engine: &Engine, text: &str) -> Vec<Document> { engine.execute(&pipeline(text)).unwrap_or_else(|error| panic!("{text}: {error}")).output().rows().iter().map(|row| row.document().clone()).collect() }

fn number(row: &Document, field: &str) -> Option<i64> { match row.get(field)?.as_number()? { og_core::Number::Signed(value) => Some(*value), og_core::Number::Unsigned(value) => i64::try_from(*value).ok(), og_core::Number::Float(value) => Some(*value as i64), _ => None } }

fn text<'d>(row: &'d Document, field: &str) -> Option<&'d str> { row.get(field).and_then(Value::as_str) }

/// Every backend: memory, and glacier with its history.
fn engines(label: &str, check: impl Fn(&Engine)) {
    check(&Engine::new(Arc::new(MemoryStorage::new())));
    let dir = std::env::temp_dir().join(format!("og-place-writes-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let storage = Arc::new(GlacierStorage::open(&dir).unwrap());
    storage.record_history().unwrap();
    check(&Engine::new(storage as Arc<dyn StorageEngine>));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test] fn a_place_copies_values_into_its_collection() { engines("values", |engine| { let p1 = DocumentScope::for_place("p1"); assert!(scoped(engine, r#"on values [{a: 1, d: "2026-01-02"}, {a: 2, d: "2026-03-04"}] | derive b = a * 10, d = parse_date(d) | into t"#, &p1).is_ok()); let rows = scoped(engine, "on t | sort a", &p1).unwrap(); assert_eq!(rows.iter().map(|row| (number(row, "a"), number(row, "b"), text(row, "_place"))).collect::<Vec<_>>(), [(Some(1), Some(10), Some("p1")), (Some(2), Some(20), Some("p1"))]); assert_eq!(number(&rows[0], "d"), Some(1_767_312_000_000), "computed from the literal: {rows:?}"); assert!(scoped(engine, "on t", &DocumentScope::for_place("p2")).unwrap().is_empty()); }); }

#[test] fn values_copied_from_an_app_instance_carry_it() { engines("values-app", |engine| { let scope = DocumentScope::new("p1", "app-1"); scoped(engine, "on values [{a: 1}] | into t", &scope).unwrap(); let rows = run(engine, "on t"); assert_eq!(rows.iter().map(|row| (text(row, "_place"), text(row, "_app_instance"))).collect::<Vec<_>>(), [(Some("p1"), Some("app-1"))]); }); }

#[test] fn values_copied_into_a_place_keep_to_its_profile() { engines("values-profile", |engine| { let scope = DocumentScope::for_place("p1").with_filters([("entity".to_owned(), vec![Value::from("BU1")])]); scoped(engine, r#"on values [{entity: "BU1", a: 1}] | into t"#, &scope).unwrap(); assert!(scoped(engine, r#"on values [{entity: "BU2", a: 2}] | into t"#, &scope).is_err()); assert_eq!(run(engine, "on t").len(), 1); }); }

#[test] fn values_go_to_no_system_collection_and_stay_constant_in_a_place() { engines("values-refused", |engine| { let p1 = DocumentScope::for_place("p1"); let refused = scoped(engine, "on values [{a: 1}] | into _places", &p1); assert!(refused.as_ref().is_err_and(|error| error.contains("system collection")), "{refused:?}"); assert!(scoped(engine, "on values [{a: 1}] | delete", &p1).is_err()); assert!(run(engine, "on _places").is_empty()); }); }

/// The one row of an `insert … | count`.
fn counted(rows: Result<Vec<Document>, String>) -> Option<i64> { let rows = rows.unwrap(); assert_eq!(rows.len(), 1, "{rows:?}"); number(&rows[0], "n") }

fn unscoped(engine: &Engine, text: &str) -> Result<Vec<Document>, String> { engine.execute(&pipeline(text)).map(|result| result.output().rows().iter().map(|row| row.document().clone()).collect()).map_err(|error| error.to_string()) }

#[test] fn an_insert_closed_by_count_gives_the_rows_it_wrote() { engines("insert-count", |engine| { assert_eq!(counted(unscoped(engine, "on t | insert {a: 1} | count as n")), Some(1)); assert_eq!(counted(unscoped(engine, "on t | insert [{a: 2}, {a: 3}, {a: 4}] | count as n")), Some(3)); assert_eq!(run(engine, "on t | count as n").first().and_then(|row| number(row, "n")), Some(4)); }); }

#[test] fn an_insert_counted_in_a_place_writes_its_rows_there_and_all_or_none() { engines("insert-count-place", |engine| { let scope = DocumentScope::for_place("p1").with_filters([("entity".to_owned(), vec![Value::from("BU1")])]); assert_eq!(counted(scoped(engine, r#"on t | insert [{entity: "BU1", a: 1}, {entity: "BU1", a: 2}] | count as n"#, &scope)), Some(2)); assert_eq!(counted(scoped(engine, r#"on t | insert {entity: "BU1", a: 3} | count as n"#, &scope)), Some(1)); assert!(scoped(engine, r#"on t | insert [{entity: "BU1", a: 4}, {entity: "BU2", a: 5}] | count as n"#, &scope).is_err(), "a row outside the profile: nothing written"); let rows = run(engine, "on t"); assert_eq!(rows.len(), 3); assert!(rows.iter().all(|row| text(row, "_place") == Some("p1"))); }); }

#[test] fn an_insert_takes_no_other_stage_after_it() { engines("insert-refused", |engine| { for text in ["on t | insert {a: 1} | count as n | limit 1", "on t | insert {a: 1} | where a == 1", "on t | insert [{a: 1}] | count as n | select n", "on t | insert {a: 1} | limit 1"] { assert!(unscoped(engine, text).is_err(), "{text}"); } assert!(run(engine, "on t").is_empty()); }); }
