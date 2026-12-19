//! A Top-N over glacier reads first the parts whose row groups hold its best first keys, to bound its scan
//! (`Engine::top_n_seed`): the rows it returns, ties included, are those of the memory store.
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::sync::Arc;

use og_core::{engine::Engine, query::{parse, PlannerPipeline}, storage::{GlacierStorage, MemoryStorage}, Document, Value};

fn pipeline(text: &str) -> PlannerPipeline { PlannerPipeline::from_ast(text, &parse(text).unwrap_or_else(|error| panic!("{text}: {error}"))).unwrap_or_else(|error| panic!("{text}: {error}")) }

/// The `k` of each row a read streams the way `ogd` does, in order.
fn keys(engine: &Engine, text: &str) -> Vec<i64> {
    let planned = engine.plan(&pipeline(text)).unwrap_or_else(|error| panic!("{text}: {error}"));
    let mut rows = Vec::<Document>::new();
    engine.stream_governed_blocking_pipeline(planned.physical(), &mut |row| { rows.push(row.document().clone()); Ok(()) }).unwrap_or_else(|error| panic!("{text}: {error}")).unwrap_or_else(|| panic!("{text}: not streamed"));
    rows.iter().map(|row| match row.get("k").and_then(Value::as_number) { Some(og_core::Number::Signed(k)) => *k, Some(og_core::Number::Unsigned(k)) => i64::try_from(*k).unwrap(), _ => panic!("{text}: {row:?}") }).collect()
}

#[test] fn a_seeded_top_n_returns_the_rows_and_ties_of_the_memory_store() {
    // Rows written best keys last: the scan meets them in its last row groups. 150,000 rows: three row groups,
    // two parts. `p` repeats over 997 rows (ties), `v` orders them, `n` is a number. `q` is 0 on the last 200
    // rows written, 1 elsewhere: seeded from the last part, `sort q | limit 300` must still take its 100 rows of
    // `q` 1 from the first rows of the scan, which tie with the seed.
    const ROWS: i64 = 150_000;
    let directory = std::env::temp_dir().join(format!("og-top-n-seed-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let glacier = Arc::new(GlacierStorage::open(&directory).unwrap());
    let (on_glacier, on_memory) = (Engine::new(glacier.clone()), Engine::new(Arc::new(MemoryStorage::new())));
    for chunk in (0..ROWS).collect::<Vec<_>>().chunks(5_000) {
        let rows = chunk.iter().map(|row| { let k = ROWS - 1 - row; format!("{{k: {k}, p: \"p{:05}\", n: {}, v: {}, q: {}}}", k / 997, k / 997, (k * 7_919) % 1_000, i64::from(k >= 200)) }).collect::<Vec<_>>().join(", ");
        for engine in [&on_glacier, &on_memory] { engine.execute(&pipeline(&format!("on t | insert [{rows}]"))).unwrap(); }
    }
    glacier.checkpoint().unwrap();
    for text in [
        "on t | sort p, v desc | skip 500 | limit 10",
        "on t | sort p | limit 25",
        "on t | sort p desc, v | limit 10",
        "on t | sort n | skip 100 | limit 10",
        "on t | sort n desc, k | limit 5",
        "on t | where v > 500 | sort p, v desc | limit 10",
        "on t | sort p, v desc | skip 1200 | limit 10",
        "on t | sort q | limit 300",
        "on t | sort q, n desc | limit 300",
    ] {
        assert_eq!(keys(&on_glacier, text), keys(&on_memory, text), "{text}");
    }
    drop(on_glacier);
    drop(glacier);
    let _ = std::fs::remove_dir_all(&directory);
}
