//! Query engine orchestration.
#![cfg_attr(rustfmt, rustfmt_skip)]
use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap, VecDeque},
    error::Error as StdError,
    fmt, io,
    sync::Arc,
    time::Instant,
};

const DEFAULT_PLANNER_CACHE_BYTES: usize = 8 * 1024 * 1024;

mod execute;
mod changes;
mod load;
pub use load::EngineLoad;
mod grouped;
pub mod results;
use crate::query::codec::{encode_bytes, encode_varint, Decoder};
mod sinks;

use crate::storage::StorageReadCapability;
use crate::{
    helpers::usize_to_u64_saturating,
    indexing::{IndexingEngine, ObservedAccess, QueryObservation},
    memory::{MemoryGovernor, ProcessMemoryPressure, QueryMemory, StageMemory},
    query::{
        decode_execution_row, encode_execution_row_into, execution_row_encoded_len,
        execution_row_working_bytes,
        stable_sort, BoundedProjectedTopN, BoundedTopN,
        ExecutionError,
        ExecutionOutput, ExecutionRow, ExecutionStatistics, QueryRuntime, ExecutionStrategies,
        ExecutionStrategy, Order, PhysicalOperator,
        PhysicalPlan, PhysicalPlanError, PhysicalSubPipeline, Planner,
        PlannerCache, PlannerError, PlannerPipeline, ProjectedRowLocator,
        ProjectedValueLayout, ProjectedValuePipeline, SortKey, vcollections,
    },
    spill::{RunMerge, SpillEngine, SpillRun, SpillRunReader},
    storage::{
        CollectionId, DocumentId, DocumentVersion, MemoryStorage, ProjectedValueRef, ScanOptions,
        StorageEngine, StorageError, StorageRead, StorageTransaction, StoredDocument,
    },
    Document, Value,
};

/// Whether a stage keeps a subset of rows chosen by their order (`limit`,
/// `skip`, `first`, `single`): a set-scoped reducer.
fn keeps_rows_by_order(operator: &PhysicalOperator) -> bool {
    let properties = operator.execution_properties();
    matches!(properties.cardinality, crate::query::CardinalityEffect::Reduce)
        && matches!(properties.scope, crate::query::Scope::Set)
}

/// Whether a stage can be replayed on one hydrated row: read-only, streaming,
/// row-local and turning a row into at most one row.
fn replays_one_row(operator: &PhysicalOperator) -> bool {
    let properties = operator.execution_properties();
    matches!(properties.flow, crate::query::Flow::Streaming)
        && matches!(properties.scope, crate::query::Scope::Row)
        && matches!(
            properties.cardinality,
            crate::query::CardinalityEffect::Preserve | crate::query::CardinalityEffect::Reduce
        )
        && !properties.writes()
}

/// Prefix for a blocking core that retains only a few rows (Top-N, sample).
///
/// When the consumer needs whole rows and every prefix stage replays one row
/// at a time, the core can retain rows read as partial documents holding only
/// what the prefix and `core_reads` need (`true`: retained rows must then be
/// hydrated). Otherwise the prefix is used as it is.
fn retaining_prefix(prefix: &PhysicalPlan, core_reads: Vec<crate::query::ExpressionFieldPath>) -> (PhysicalPlan, bool) {
    if prefix.field_demand().is_none() && prefix.operators().iter().all(replays_one_row) {
        (prefix.clone().with_order_free_consumer(Some(core_reads)), true)
    } else {
        (prefix.clone(), false)
    }
}

/// Equality correlation of a lookup: the sub-pipeline starts with a `where`
/// whose leading conjuncts, after optional `exists(…)` guards, are
/// `joined == outer` equalities, or one `starts_with(outer, joined)`
/// (`prefix`). Rows of the joined collection whose key differs (is no prefix
/// of the outer value) cannot pass that `where`, so an index on the joined
/// fields finds every row that can. Several equalities make a composite key:
/// the array of their values.
struct LookupEquality {
    keys: Vec<LookupKey>,
    prefix: bool,
}

/// One equality of a lookup key; a side read optionally (`a?`) reads a missing field as `null`.
struct LookupKey {
    joined: crate::query::ExpressionFieldPath,
    outer: crate::query::ExpressionFieldPath,
    joined_optional: bool,
    outer_optional: bool,
}

impl LookupEquality {
    fn detect(pipeline: &PhysicalSubPipeline, outer_alias: Option<&str>) -> Option<Self> {
        // A leading scope filter never fails: rows it keeps or drops cannot
        // hide an error, and probes replay it on every candidate.
        let operators = pipeline.operators();
        let first = operators.iter().position(|operator| !matches!(operator, PhysicalOperator::Filter { predicate } if crate::query::is_scope_restriction(predicate)))?;
        let PhysicalOperator::Filter { predicate } = &operators[first] else {
            return None;
        };
        let outer_alias = outer_alias?;
        let is_outer = |field: &crate::query::ExpressionFieldPath| field.first() == outer_alias;
        let mut conjuncts = Vec::new();
        crate::helpers::collect_conjuncts(predicate, &mut conjuncts);
        let mut keys = Vec::new();
        for conjunct in conjuncts {
            match conjunct.view() {
                // `exists` never fails: skipping rows cannot hide an error.
                crate::query::ExpressionView::Call { function: "exists", .. } => {}
                crate::query::ExpressionView::Binary { left, operator: crate::query::BinaryOperator::Equal, right } => {
                    let (Some(left), Some(right)) = (left.ungrouped().as_read_field(), right.ungrouped().as_read_field()) else { break };
                    let ((joined, joined_optional), (outer, outer_optional)) = match (is_outer(left.0), is_outer(right.0)) {
                        (false, true) => (left, right),
                        (true, false) => (right, left),
                        _ => break,
                    };
                    keys.push(LookupKey { joined: joined.clone(), outer: outer.clone(), joined_optional, outer_optional });
                }
                crate::query::ExpressionView::Call { function: "starts_with", arguments: [text, prefix] } if keys.is_empty() => {
                    let (outer, joined) = (text.ungrouped().as_field()?, prefix.ungrouped().as_field()?);
                    return (outer.first() == outer_alias && joined.first() != outer_alias).then(|| Self { keys: vec![LookupKey { joined: joined.clone(), outer: outer.clone(), joined_optional: false, outer_optional: false }], prefix: true });
                }
                _ => break,
            }
        }
        (!keys.is_empty()).then_some(Self { keys, prefix: false })
    }

    fn outer(&self) -> &crate::query::ExpressionFieldPath {
        &self.keys[0].outer
    }

    fn composite(&self) -> bool {
        self.keys.len() > 1
    }

    /// The key of the joined row (`outer`: of the outer row) `fields` read: its value, or the array of the values of a
    /// composite key; `None` when one is missing.
    fn key_of(&self, fields: &crate::query::LookupFields<'_>, outer: bool) -> Option<Value> {
        let mut values = self.keys.iter().map(|key| {
            let (field, optional) = if outer { (&key.outer, key.outer_optional) } else { (&key.joined, key.joined_optional) };
            match crate::query::ExpressionFieldResolver::resolve_field(fields, field) {
                crate::query::SemanticValue::Present(value) => Some(value),
                crate::query::SemanticValue::Missing => optional.then_some(Value::Null),
            }
        }).collect::<Option<Vec<_>>>()?;
        if values.len() == 1 { values.pop() } else { Some(Value::Array(values.into())) }
    }
}

/// Rows a probe of a lookup on one equality reads at most per key that every row of the key passes: the
/// sub-pipeline is the equality alone, then at most `skip`, then `limit` (`None` otherwise). A key of texts
/// holds exactly the rows equal to it, so its index then keeps only its first rows ([`FirstRows`]).
fn first_rows_bound(pipeline: &PhysicalSubPipeline, equality: &LookupEquality) -> Option<usize> {
    let [PhysicalOperator::Filter { predicate }, rest @ ..] = pipeline.operators() else { return None };
    let mut conjuncts = Vec::new();
    crate::helpers::collect_conjuncts(predicate, &mut conjuncts);
    if equality.prefix || equality.composite() || conjuncts.len() != equality.keys.len() || crate::query::is_scope_restriction(predicate) {
        return None;
    }
    match rest {
        [PhysicalOperator::Limit { count }] => Some(*count),
        [PhysicalOperator::Skip { count: skip }, PhysicalOperator::Limit { count }] => Some(skip.saturating_add(*count)),
        _ => None,
    }
    .map(|bound| bound.max(1))
}

/// The rows of a lookup index keyed by a text, the first [`first_rows_bound`] of each key by `_id`: a probe
/// reads no more of them, in collection order.
struct FirstRows {
    bound: usize,
    keys: HashMap<Vec<u8>, usize, std::hash::BuildHasherDefault<crate::query::keys::KeyHasher>>,
    rows: Vec<Vec<(DocumentId, DocumentVersion)>>,
}

impl FirstRows {
    fn new(bound: usize) -> Self {
        Self { bound, keys: HashMap::default(), rows: Vec::new() }
    }

    /// The rows of the text key `key` ([`equality_key`]'s bytes).
    fn of(&mut self, key: &[u8]) -> usize {
        if let Some(at) = self.keys.get(key) {
            return *at;
        }
        self.keys.insert(key.to_vec(), self.rows.len());
        self.rows.push(Vec::new());
        self.rows.len() - 1
    }

    /// Keeps the row `id` of key `at` if it is among its first; whether the key holds one more row.
    fn offer(&mut self, at: usize, id: DocumentId, version: DocumentVersion) -> bool {
        let rows = &mut self.rows[at];
        if rows.len() == self.bound && rows.last().is_some_and(|last| last.0 <= id) {
            return false;
        }
        let grows = rows.len() < self.bound;
        rows.insert(rows.partition_point(|kept| kept.0 < id), (id, version));
        rows.truncate(self.bound);
        grows
    }

    /// Adds the first rows of `other` (another part of the scan).
    fn absorb(&mut self, other: Self) {
        let mut keys = other.keys.into_iter().collect::<Vec<_>>();
        keys.sort_unstable_by_key(|(_, at)| *at);
        for ((key, _), rows) in keys.into_iter().zip(other.rows) {
            let at = self.of(&key);
            rows.into_iter().for_each(|(id, version)| { self.offer(at, id, version); });
        }
    }

    /// Every kept row with its key.
    fn into_keyed(self) -> impl Iterator<Item = (DocumentId, DocumentVersion, Option<(KeyKind, Vec<u8>)>)> {
        let mut keys = self.keys.into_iter().collect::<Vec<_>>();
        keys.sort_unstable_by_key(|(_, at)| *at);
        keys.into_iter().zip(self.rows).flat_map(|((key, _), rows)| rows.into_iter().map(move |(id, version)| (id, version, Some((KeyKind::String, key.clone())))))
    }
}

/// Kind of an equality key, for the kinds whose comparison raises an error.
#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyKind {
    Number,
    String,
    Other,
}

/// Hash key grouping values that `==` may find equal. Numbers of any kind
/// share their numeric value; a bucket may hold a few extra rows, which the
/// `where` then rejects.
fn equality_key(value: &Value) -> (KeyKind, Vec<u8>) {
    match value {
        Value::Number(number) => {
            let mut key = vec![b'n'];
            key.extend_from_slice(&number_key_bits(*number).to_be_bytes());
            (KeyKind::Number, key)
        }
        Value::String(text) => {
            let mut key = vec![b's'];
            key.extend_from_slice(text.as_bytes());
            (KeyKind::String, key)
        }
        Value::Null => (KeyKind::Other, vec![b'z']),
        Value::Bool(flag) => (KeyKind::Other, vec![b'b', u8::from(*flag)]),
        // An array (a composite key): the keys of its items, each after its length.
        Value::Array(items) => {
            let mut key = vec![b'a'];
            for item in items.iter() {
                let item = equality_key(item).1;
                key.extend_from_slice(&u32::try_from(item.len()).unwrap_or(u32::MAX).to_be_bytes());
                key.extend_from_slice(&item);
            }
            (KeyKind::Other, key)
        }
        other => {
            let mut key = vec![b'j'];
            key.extend_from_slice(crate::helpers::value_to_json(other).to_string().as_bytes());
            (KeyKind::Other, key)
        }
    }
}

/// One indexed row: loaded, or known by locator until a probe needs it.
enum IndexedRow {
    Loaded(ExecutionRow),
    Pending(ProjectedRowLocator),
}

/// Joined rows indexed on their equality key, in collection order.
struct LookupIndex {
    /// Rows of the joined collection read to build the index.
    scanned: u64,
    rows: Vec<IndexedRow>,
    buckets: HashMap<Vec<u8>, Vec<u32>, std::hash::BuildHasherDefault<crate::query::keys::KeyHasher>>,
    /// Rows whose key is a number or a string: comparing those two kinds
    /// raises an error, so they stay candidates for keys of the other kind.
    numbers: Vec<u32>,
    strings: Vec<u32>,
    /// Rows without the key: the `where` decides (a guard, or an error).
    missing: Vec<u32>,
    /// Rows whose key is neither a number nor a string.
    others: Vec<u32>,
    /// Byte lengths of the string keys, for a prefix correlation.
    lengths: std::collections::BTreeSet<usize>,
    /// Rows keyed by an array (a composite key), by the kinds of its items:
    /// an item that is a number (string) where the outer key's is a string
    /// (number) raises, so those rows stay candidates.
    shapes: HashMap<Vec<u8>, Vec<u32>>,
}

/// The kinds of the items of an array key ([`equality_key`]): `n`, `s` or `o`.
fn item_kinds(key: &[u8]) -> Option<Vec<u8>> {
    let mut rest = key.strip_prefix(b"a")?;
    let mut kinds = Vec::new();
    while let Some((length, tail)) = rest.split_first_chunk::<4>() {
        let (item, tail) = tail.split_at(u32::from_be_bytes(*length) as usize);
        kinds.push(match item.first() { Some(b'n') => b'n', Some(b's') => b's', _ => b'o' });
        rest = tail;
    }
    Some(kinds)
}

impl LookupIndex {
    fn push(&mut self, row: IndexedRow, key: Option<(KeyKind, Vec<u8>)>) {
        let position = self.rows.len() as u32;
        self.rows.push(row);
        match key {
            None => self.missing.push(position),
            Some((kind, key)) => {
                match kind {
                    KeyKind::Number => self.numbers.push(position),
                    KeyKind::String => {
                        self.strings.push(position);
                        self.lengths.insert(key.len() - 1);
                    }
                    KeyKind::Other => self.others.push(position),
                }
                if let Some(kinds) = item_kinds(&key) {
                    self.shapes.entry(kinds).or_default().push(position);
                }
                self.buckets.entry(key).or_default().push(position);
            }
        }
    }

    /// Positions of every row that can pass the correlation for `outer_key`,
    /// in collection order. A prefix correlation probes the outer text's
    /// prefixes of every key length; rows keyed by a number or another
    /// kind stay candidates (the `where` decides, or raises its error).
    fn candidates(&self, outer_key: Option<&Value>, prefix: bool) -> Vec<u32> {
        let Some(outer_key) = outer_key else {
            return (0..self.rows.len() as u32).collect();
        };
        if prefix {
            let Value::String(text) = outer_key else {
                return (0..self.rows.len() as u32).collect();
            };
            let mut candidates = [&self.missing, &self.numbers, &self.others].into_iter().flatten().copied().collect::<Vec<_>>();
            let mut key = vec![b's'];
            for length in self.lengths.iter().copied().filter(|length| text.is_char_boundary(*length)) {
                key.truncate(1);
                key.extend_from_slice(&text.as_bytes()[..length]);
                candidates.extend(self.buckets.get(&key).into_iter().flatten());
            }
            candidates.sort_unstable();
            return candidates;
        }
        let (kind, key) = equality_key(outer_key);
        let mut candidates = self.missing.clone();
        candidates.extend(self.buckets.get(&key).into_iter().flatten());
        if let Some(outer) = item_kinds(&key) {
            let raises = |kinds: &Vec<u8>| kinds.len() == outer.len() && kinds.iter().zip(&outer).any(|pair| matches!(pair, (b'n', b's') | (b's', b'n')));
            candidates.extend(self.shapes.iter().filter(|(kinds, _)| raises(kinds)).flat_map(|(_, rows)| rows));
        }
        match kind {
            KeyKind::Number => candidates.extend(&self.strings),
            KeyKind::String => candidates.extend(&self.numbers),
            KeyKind::Other => {}
        }
        candidates.sort_unstable();
        candidates
    }
}

/// Outer rows retained by a lookup whose outer side is bounded
/// ([`prefix_row_bound`]): up to this many, their keys are collected first so
/// the index only holds joined rows that can match one of them.
const SEMI_JOIN_MAX_OUTER_ROWS: usize = 4096;

/// Keys of every outer row of a bounded lookup. A joined row is indexed when
/// it could be a candidate for one of them (see [`LookupIndex::candidates`]):
/// its key is missing, equal to an outer key, or a number (string) while an
/// outer key is a string (number), a pairing whose comparison raises.
#[derive(Default)]
struct LookupKeyFilter {
    numbers: KeySet<u64>,
    strings: KeySet<Arc<str>>,
    others: KeySet<Vec<u8>>,
}

type KeySet<K> = std::collections::HashSet<K, std::hash::BuildHasherDefault<crate::query::keys::KeyHasher>>;

impl LookupKeyFilter {
    fn insert(&mut self, value: &Value) {
        match value {
            Value::Number(number) => { self.numbers.insert(number_key_bits(*number)); }
            Value::String(text) => { self.strings.insert(Arc::clone(text)); }
            other => { self.others.insert(equality_key(other).1); }
        }
    }

    fn admits(&self, key: Option<&Value>) -> bool {
        match key {
            None => true,
            Some(Value::Number(number)) => self.admits_number(*number),
            Some(Value::String(text)) => self.admits_string(text),
            Some(other) => self.others.contains(&equality_key(other).1),
        }
    }

    /// [`Self::admits`] on a borrowed storage value.
    fn admits_ref(&self, key: Option<&crate::storage::ProjectedValueRef<'_>>) -> bool {
        use crate::storage::ProjectedValueRef;
        match key {
            None => true,
            Some(ProjectedValueRef::String(text)) => self.admits_string(text),
            Some(ProjectedValueRef::Float(value)) => self.admits_number(crate::Number::Float(*value)),
            Some(ProjectedValueRef::Signed(value)) => self.admits_number(crate::Number::Signed(*value)),
            Some(ProjectedValueRef::Unsigned(value)) => self.admits_number(crate::Number::Unsigned(*value)),
            Some(other) => self.admits(Some(&other.to_value())),
        }
    }

    fn admits_number(&self, number: crate::Number) -> bool {
        !self.strings.is_empty() || self.numbers.contains(&number_key_bits(number))
    }

    fn admits_string(&self, text: &str) -> bool {
        // A few keys compare faster than they hash.
        !self.numbers.is_empty()
            || if self.strings.len() <= 8 { self.strings.iter().any(|key| key.as_ref() == text) } else { self.strings.contains(text) }
    }
}

/// Numeric value of a key as [`equality_key`] hashes it.
fn number_key_bits(number: crate::Number) -> u64 {
    crate::helpers::normalize_zero(number.to_f64()).to_bits()
}

/// How many rows `prefix` emits at most: the smallest row bound of its
/// stages, when no later stage can emit more rows than it receives.
fn prefix_row_bound(prefix: &PhysicalPlan) -> Option<usize> {
    let mut bound = None;
    for operator in prefix.operators() {
        let properties = operator.execution_properties();
        if matches!(properties.cardinality, crate::query::CardinalityEffect::Expand | crate::query::CardinalityEffect::Unknown) {
            bound = None;
        }
        if let Some(count) = properties.stream_row_bound() {
            bound = Some(bound.map_or(count, |bound: usize| bound.min(count)));
        }
    }
    bound
}

thread_local! {
    /// Set when a scan on this thread built partial documents; blocking cores
    /// read it to report [`ExecutionStrategy::PartialDocuments`].
    static PARTIAL_DOCUMENTS_USED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Set by a consumer that gave up the scan feeding it (its working set
    /// exceeded its memory): [`scan_batched`] stops at the next block rather
    /// than reading the rest for nothing.
    static SCAN_ABANDONED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The part of a parallel scan the batch or rows handed on this thread come from ([`ScanParts`]): a batch
    /// never mixes two parts, and the parts in order are the rows in the order one scan reads them.
    static SCAN_PART: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// Rows a blocking core counted without handing them on, for a terminal `count` that reads none of them
    /// ([`Engine::stream_governed_blocking_pipeline`] adds them to its count).
    static ROWS_COUNTED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The rows of the block its gate admits that a consumer may take (`None`: all of them), set by the consumer's
    /// admission ([`BatchGroups::frontier_rows`]): the others are not loaded, nor counted as filtered.
    static CONSUMER_ROWS: std::cell::RefCell<Option<Vec<u32>>> = const { std::cell::RefCell::new(None) };
}

/// Stops the batched scan running on this thread, see [`SCAN_ABANDONED`].
fn abandon_scan() {
    SCAN_ABANDONED.with(|abandoned| abandoned.set(true));
}

/// Returns and clears whether partial documents were built on this thread.
fn take_partial_documents_used() -> bool {
    PARTIAL_DOCUMENTS_USED.with(|used| used.replace(false))
}

/// Stored fields to decode for a field demand, or `None` when the storage
/// cannot read chosen fields natively. A nested path is read on its own,
/// unless its top-level field is demanded too; `_id` comes from the row
/// identifier.
fn partial_source_fields(read: &dyn crate::storage::StorageRead, demand: &[crate::query::ExpressionFieldPath]) -> Option<Vec<crate::query::ExpressionFieldPath>> {
    if read.support(StorageReadCapability::ProjectedValuesGatedUnordered) != crate::storage::StorageSupport::Native {
        return None;
    }
    let mut fields = Vec::new();
    for field in demand.iter().filter(|field| field.first() != "_id") {
        let top_demanded = demand.iter().any(|other| other.len() == 1 && other.first() == field.first());
        let field = if top_demanded { crate::query::ExpressionFieldPath::new([field.first()]).ok()? } else { field.clone() };
        if !fields.contains(&field) {
            fields.push(field);
        }
    }
    Some(fields)
}

/// In-memory `group` fed from batches or rows: a row's key is found in a
/// [`crate::query::keys::KeyTable`] from its typed cells, and the encoded
/// key of a group is built once, when the group is created. Output order,
/// the `group | limit` frontier and the working-set estimate use that
/// encoded key, as the row-at-a-time consumer does. Measures fold column by
/// column ([`crate::query::DenseGroups::push_batch`]).
struct BatchGroups<'a> {
    keys: &'a [crate::query::ExpressionFieldPath],
    /// Position of each grouping key among the group input fields.
    key_indexes: &'a [usize],
    memory: &'a StageMemory<'a>,
    limit: Option<usize>,
    table: crate::query::keys::KeyTable,
    /// Group of each key of `table` ([`crate::query::DenseGroups::SKIP`]:
    /// left out of a bounded group, for good: its frontier only shrinks;
    /// [`UNSEEN_KEY`]: not looked up yet).
    key_groups: Vec<u32>,
    /// Bounded group: encoded key of each group, `None` once evicted (an unbounded group keeps none).
    groups: Vec<Option<Arc<[u8]>>>,
    /// Key of each group in `table` (`u32::MAX`: not seen since a reset).
    group_keys: Vec<u32>,
    dense: crate::query::DenseGroups,
    /// Bounded group: kept groups by encoded key.
    ordered: BTreeMap<Arc<[u8]>, u32>,
    estimated_bytes: usize,
    /// Bytes an unbounded group holds, its key values apart (they stay in `table`, which counts them): its
    /// measures ([`crate::query::DenseGroups::group_bytes`]) and its slots in `group_keys` and `key_groups`.
    group_bytes: usize,
    /// An unbounded group past its memory: its groups go to a run once the
    /// block or batch being folded is in ([`Self::spill`]).
    full: bool,
    /// Runs of spilled groups, each in encoded-key order.
    runs: Vec<SpillRun>,
    /// Runs one range of keys after the other, each range's runs these of `runs` ([`Self::adopt`]); empty when
    /// every run spans all keys.
    ranges: Vec<std::ops::Range<usize>>,
    /// A worker of a parallel scan: the keys that cut its groups into ranges when it spills, the same for every
    /// worker (set by the first to spill, from its keys), and the runs of each range it spilled.
    bounds: Option<Arc<std::sync::OnceLock<Vec<Box<[u8]>>>>>,
    ranged: Vec<Vec<SpillRun>>,
    /// Under a bounded sort on the groups' fields ([`top_cells`]), groups
    /// spill unsorted to partitions by key hash instead ([`Self::finish_partitions`]).
    partitions: Option<Vec<Option<GroupRunWriter>>>,
    /// Per partition, the runs other workers' groups spilled to ([`Self::adopt`]).
    adopted: Vec<Vec<SpillRun>>,
    /// Whether a group spilled held a sum no longer exact ([`crate::query::DenseGroups::exact`]).
    inexact: bool,
    spill: Option<SpillEngine>,
    key_buffer: Vec<u8>,
    batch_keys: Vec<u32>,
    batch_groups: Vec<u32>,
    /// Bounded group, once full: per value of the first key field,
    /// [`ABOVE_FRONTIER`] when it sorts above the frontier's (then so does
    /// every key holding it, for good), else the frontier version it was
    /// found not to (0: never checked). One word, read once per row.
    first_frontier: Vec<u32>,
    frontier_version: u32,
    component: Vec<u8>,
    /// Batch positions not left out by their first key field.
    kept: Vec<u32>,
    /// Rows of a batch not left out by their first number ([`Self::narrow`]).
    narrowed: Vec<u32>,
    /// Rows folded while [`Self::decide`] has not decided yet (`None`: decided).
    undecided: Option<usize>,
    /// Rows handed on unfolded, by partition, once decided ([`Shuffled`]).
    shuffled: Option<Shuffled>,
    /// A worker of a parallel scan: whether the workers hand their rows on, decided by the first to decide
    /// ([`Self::decide`]), for all: some workers folding their rows and others not would merge both ways.
    handing: Option<Arc<std::sync::OnceLock<bool>>>,
}

/// Rows a worker of a parallel scan hands on unfolded, by the partition of their key's hash (the partitions of
/// [`BatchGroups::finish_partitioned`], [`SHUFFLE_PARTITIONS`]): when nearly every row brings a new key, folding
/// them in the worker, then its groups again in their partition, hashes each key twice, in tables larger than the
/// caches; each partition folds its rows alone instead. Each partition's rows are batches of the group input fields.
struct Shuffled {
    parts: Vec<Vec<Vec<crate::query::Column>>>,
    rows: usize,
    bytes: usize,
}

impl Shuffled {
    /// The batch the next row of the partition of `hash` goes to, `width` group input fields.
    #[inline]
    fn batch(&mut self, hash: u64, width: usize) -> &mut [crate::query::Column] {
        let shift = 64 - self.parts.len().trailing_zeros();
        let part = &mut self.parts[(hash >> shift) as usize];
        if part.last().is_none_or(|batch: &Vec<crate::query::Column>| batch[0].len() >= crate::query::BATCH_ROWS) {
            part.push(vec![crate::query::Column::default(); width]);
        }
        self.rows += 1;
        part.last_mut().expect("a batch")
    }
}

/// Partitions of the groups of a parallel scan merged in memory whose workers handed rows on
/// ([`BatchGroups::finish_partitioned`]): many, so that the partitions merged at once hold little, in tables that
/// stay near the caches.
const SHUFFLE_PARTITIONS: usize = 256;

/// Rows and groups a partition of [`BatchGroups::finish_partitioned`] merges, about, when rows were handed on.
const SHUFFLE_PARTITION_ROWS: usize = 1 << 16;

/// Groups a worker holds when it decides whether it hands its next rows on unfolded ([`BatchGroups::decide`])
/// (few in debug builds, so tests hand rows on too).
const SHUFFLE_GROUPS: usize = if cfg!(debug_assertions) { 64 } else { 1 << 18 };

/// A worker hands its next rows on when one row in this many, or more, made a group, and no key field holds a
/// text: a row handed on would copy its text (as many bytes as all its fields, often), which its partition hashes
/// again, where the worker finds it by its dictionary code.
const SHUFFLE_SHARE: usize = 16;

/// Every row of a full batch.
const ALL_ROWS: [u32; crate::query::BATCH_ROWS] = {
    let (mut rows, mut row) = ([0; crate::query::BATCH_ROWS], 0);
    while row < rows.len() {
        rows[row] = row as u32;
        row += 1;
    }
    rows
};

/// Decides a block from its columns at the given positions
/// ([`Engine::stream_slot_batches_gated`]).
type BlockAdmit<'g> = &'g mut dyn FnMut(&crate::storage::ProjectedBlock<'_, '_>, &[usize]) -> EngineResult<bool>;

/// Fields and admission of a consumer's block gate
/// ([`Engine::stream_slot_batches_gated`]), whether it only refuses blocks
/// (their rows otherwise go on as usual), whether the blocks it takes
/// need no prefix (it computes the prefix's fields itself), and its refusal
/// of whole row groups.
type BlockGateOn<'g> = (&'g [crate::query::ExpressionFieldPath], BlockAdmit<'g>, bool, bool, Option<GroupRefusal<'g>>);

/// Refuses a whole row group from the facts of a consumer's gate fields
/// (`None`: none known), before it is read ([`crate::storage::BlockGate::groups`]).
type GroupRefusal<'g> = &'g dyn Fn(&[Option<&crate::storage::GroupFacts<'_>>]) -> bool;

/// A `derive` that is the whole prefix of a block-folded `group`, every
/// field of which is a group measure or its key, of arithmetic over source
/// fields and numbers ([`crate::query::BlockKernel`]; a constant key, as in
/// `by 0 as all`, groups every row): the fold computes them on each block
/// instead of the batch runner. `sources` are the fields the block gate
/// reads; `inputs` gives each group input field from them.
struct FusedDerive { sources: Vec<crate::query::ExpressionFieldPath>, inputs: Vec<FusedInput> }

enum FusedInput { Source(usize), Kernel(crate::query::BlockKernel) }

fn fused_derive(prefix: &PhysicalPlan, fields: &[crate::query::ExpressionFieldPath]) -> Option<FusedDerive> {
    let [PhysicalOperator::Custom { stage: Some(crate::query::Stage::Derive), arguments, .. }] = prefix.operators() else { return None };
    let assignments = crate::query::split_derive_assignments(arguments).ok()?;
    let targets = assignments.iter().map(|(target, _)| crate::query::ExpressionFieldPath::new([target.trim()]).ok()).collect::<Option<Vec<_>>>()?;
    // Every computed field feeds the group (a measure or the key), once: none is left to fail unseen.
    if (1..targets.len()).any(|at| targets[..at].contains(&targets[at])) || !targets.iter().all(|target| fields.contains(target)) {
        return None;
    }
    let mut sources = Vec::new();
    let mut source = |field: &crate::query::ExpressionFieldPath| -> Option<usize> {
        if field.len() != 1 || targets.contains(field) {
            return None;
        }
        Some(sources.iter().position(|known| known == field).unwrap_or_else(|| { sources.push(field.clone()); sources.len() - 1 }))
    };
    let mut inputs = Vec::with_capacity(fields.len());
    for field in fields {
        inputs.push(match targets.iter().position(|target| target == field) {
            Some(at) => FusedInput::Kernel(crate::query::BlockKernel::compile(&crate::query::parse_expression(assignments[at].1.trim()).ok()?, &mut source)?),
            None => FusedInput::Source(source(field)?),
        });
    }
    Some(FusedDerive { sources, inputs })
}

/// Whether `expression` calls a function whose result changes between calls.
fn volatile(expression: &crate::query::Expression) -> bool {
    let mut found = matches!(expression.kind(), crate::query::ExpressionKind::Call { function, .. } if crate::query::is_volatile(*function));
    expression.for_each_child(&mut |child| found |= volatile(child));
    found
}

/// [`Engine::resolve_compact_group`] for the group at `at`, with the
/// top-level source fields whose values are all numbers; `None` when an
/// item stays undecided.
fn resolve_group_items(physical: &PhysicalPlan, at: usize, numbers: &std::collections::BTreeSet<String>) -> Option<PhysicalPlan> {
    let source = |path: &crate::query::ExpressionFieldPath| (path.len() == 1).then(|| numbers.contains(path.first()));
    let mut derived = Vec::<(crate::query::ExpressionFieldPath, Option<bool>)>::new();
    let kind = |derived: &[(crate::query::ExpressionFieldPath, Option<bool>)], path: &crate::query::ExpressionFieldPath| derived.iter().rev().find(|(field, _)| field == path).map_or_else(|| source(path), |(_, kind)| *kind);
    for operator in &physical.operators()[..at] {
        match operator {
            PhysicalOperator::Filter { .. } | PhysicalOperator::Limit { .. } | PhysicalOperator::Skip { .. } | PhysicalOperator::Sort { .. } => {}
            PhysicalOperator::Custom { stage: Some(crate::query::Stage::Derive), arguments, .. } => {
                for (target, text) in crate::query::split_derive_assignments(arguments).ok()? {
                    let expression = crate::query::parse_expression(text.trim()).ok()?;
                    let summable = crate::query::summable(&expression, &|path| kind(&derived, path));
                    derived.push((crate::query::ExpressionFieldPath::new(target.trim().split('.')).ok()?, summable));
                }
            }
            _ => return None,
        }
    }
    let PhysicalOperator::Group { keys, .. } = &physical.operators()[at] else { return None };
    let mut fields = vec![keys.first()?.clone()];
    for field in &keys[1..] {
        let (path, alias, _) = crate::query::compact_group_item(field)?;
        let text = path.to_string();
        fields.push(match kind(&derived, &path)? {
            true if alias.contains('.') => return None,
            true => crate::query::group_measure_marker("sum", &text, &alias).ok()?,
            false if alias == text => path,
            false => crate::query::group_key_marker(&text, &alias).ok()?,
        });
    }
    physical.with_operator(at, PhysicalOperator::group(fields).ok()?).ok()
}

/// A sort right after a `group`, and its bound ([`BatchGroups::finish`]).
type GroupTop<'k> = Option<(&'k [crate::query::SortKey], Option<usize>)>;

/// A first key value above the frontier ([`BatchGroups::first_frontier`]).
const ABOVE_FRONTIER: u32 = u32::MAX;

/// A key of `BatchGroups::key_groups` not looked up yet.
const UNSEEN_KEY: u32 = u32::MAX - 1;

/// Bytes past which a bounded group's key table starts over (small in debug
/// builds, so tests start over too).
const BOUNDED_KEY_TABLE_BYTES: usize = if cfg!(debug_assertions) { 256 << 10 } else { 64 << 20 };

impl<'a> BatchGroups<'a> {
    fn new(dense: crate::query::DenseGroups, keys: &'a [crate::query::ExpressionFieldPath], key_indexes: &'a [usize], memory: &'a StageMemory<'a>, limit: Option<usize>, top: GroupTop<'_>) -> Self {
        Self {
            keys,
            key_indexes,
            memory,
            limit,
            // A bounded group reads its keys field by field ([`Self::push_batch`]).
            table: if limit.is_some() { crate::query::keys::KeyTable::by_fields(key_indexes.len()) } else { crate::query::keys::KeyTable::new(key_indexes.len()) },
            key_groups: Vec::new(),
            groups: Vec::new(),
            group_keys: Vec::new(),
            group_bytes: dense.group_bytes() + 2 * 2 * std::mem::size_of::<u32>(),
            dense,
            ordered: BTreeMap::new(),
            estimated_bytes: 0,
            full: false,
            runs: Vec::new(),
            ranges: Vec::new(),
            bounds: None,
            ranged: Vec::new(),
            partitions: top_cells(top).filter(|_| limit.is_none()).map(|_| (0..GROUP_PARTITIONS).map(|_| None).collect()),
            adopted: Vec::new(),
            inexact: false,
            spill: None,
            key_buffer: Vec::with_capacity(64),
            batch_keys: Vec::with_capacity(crate::query::BATCH_ROWS),
            batch_groups: Vec::with_capacity(crate::query::BATCH_ROWS),
            first_frontier: Vec::new(),
            frontier_version: 1,
            component: Vec::with_capacity(32),
            kept: Vec::with_capacity(crate::query::BATCH_ROWS),
            narrowed: Vec::with_capacity(crate::query::BATCH_ROWS),
            undecided: Some(0),
            shuffled: None,
            handing: None,
        }
    }

    /// The workers of a parallel scan under a bounded sort on their groups' fields ([`top_cells`]) that keep
    /// meeting new keys hand their next rows on unfolded ([`Shuffled`]): decided once, by the first worker to hold
    /// [`SHUFFLE_GROUPS`] groups, from its keys and the share of its rows that made one ([`SHUFFLE_SHARE`]); each
    /// other worker follows once it holds as many.
    fn decide(&mut self, rows: usize) {
        let Some(seen) = self.undecided.map(|seen| seen + rows) else { return };
        self.undecided = Some(seen);
        if self.group_keys.len() < SHUFFLE_GROUPS {
            return;
        }
        if self.partitions.is_some() && !self.spilled() && self.handing.as_ref().is_some_and(|decided| *decided.get_or_init(|| !self.table.holds_texts() && self.group_keys.len() * SHUFFLE_SHARE >= seen)) {
            self.shuffled = Some(Shuffled { parts: (0..SHUFFLE_PARTITIONS).map(|_| Vec::new()).collect(), rows: 0, bytes: 0 });
        }
        self.undecided = None;
    }

    /// Rows handed on unfolded while the memory holds them, these groups' first; past it, they are folded here.
    fn shuffle_if_full(&mut self, bytes: usize) -> Result<(), StorageError> {
        let shuffled = self.shuffled.as_mut().expect("rows handed on");
        shuffled.bytes += bytes;
        if self.memory.spills(self.estimated_bytes.saturating_add(self.table.bytes()).saturating_add(shuffled.bytes)) { self.unshuffle() } else { Ok(()) }
    }

    /// Folds the rows handed on unfolded ([`Shuffled`]) into these groups, which fold every row from now on.
    fn unshuffle(&mut self) -> Result<(), StorageError> {
        let Some(shuffled) = self.shuffled.take() else { return Ok(()) };
        for batch in shuffled.parts.into_iter().flatten() {
            self.fold_columns(&batch, &ALL_ROWS[..batch[0].len()])?;
            self.spill_if_full()?;
        }
        Ok(())
    }

    /// Folds rows `selection` of `batch`, every group input field, into an unbounded group, without spilling.
    fn fold_columns(&mut self, batch: &[crate::query::Column], selection: &[u32]) -> Result<(), StorageError> {
        let columns = batch.iter().map(Some).collect::<Vec<_>>();
        let key_columns = self.key_indexes.iter().map(|index| columns[*index]).collect::<Vec<_>>();
        let mut keys = std::mem::take(&mut self.batch_keys);
        self.table.batch(&key_columns, selection, &mut keys);
        let folded = self.create_new(&keys).and_then(|()| self.dense.push_batch(&keys, selection, &columns).map_err(execution_storage_error));
        self.batch_keys = keys;
        folded
    }

    /// Folds a whole block of an unbounded one-key group: `columns` holds the
    /// block column of each group input field. Every block folds here, so
    /// rows fold in scan order.
    fn push_block(&mut self, block: &crate::storage::ProjectedBlock<'_, '_>, columns: &[usize]) -> Result<(), StorageError> {
        let key = columns[self.key_indexes[0]];
        self.push_block_inputs(&block.columns[key], block.codes[key], &columns.iter().map(|column| &block.columns[*column]).collect::<Vec<_>>(), &[])
    }

    /// [`Self::push_block`] with the key in the block's column `key` and
    /// the group input fields in `inputs`, some computed from the block.
    fn push_block_inputs(&mut self, key: &crate::storage::BlockColumn<'_, '_>, codes: Option<crate::storage::BlockCodes<'_>>, inputs: &[&crate::storage::BlockColumn<'_, '_>], offsets: &[i64]) -> Result<(), StorageError> {
        if let Some(shuffled) = &mut self.shuffled {
            let mut bytes = 0;
            for row in 0..key.len() {
                let batch = shuffled.batch(crate::query::keys::KeyTable::block_hash(key, row), inputs.len());
                for (field, (column, input)) in batch.iter_mut().zip(inputs).enumerate() {
                    bytes += column.push_block(input, row, offsets.get(field).copied().unwrap_or(0));
                }
            }
            return self.shuffle_if_full(bytes);
        }
        let mut keys = std::mem::take(&mut self.batch_keys);
        self.table.block_keys(key, codes, &mut keys);
        self.create_new(&keys)?;
        let folded = self.dense.fold_block(&keys, inputs, offsets).map_err(execution_storage_error);
        self.batch_keys = keys;
        folded?;
        self.spill_if_full()?;
        self.decide(key.len());
        Ok(())
    }

    /// Creates the groups of the new keys among `keys`, under an unbounded
    /// group, whose keys are its groups ([`Self::group_of`]).
    fn create_new(&mut self, keys: &[u32]) -> Result<(), StorageError> {
        for &key in keys {
            if key as usize >= self.group_keys.len() {
                self.group_of(key)?;
            }
        }
        Ok(())
    }

    /// Folds the selected rows of a batch; `columns` holds the group input
    /// fields.
    fn push_batch(&mut self, columns: &[Option<&crate::query::Column>], selection: &[u32]) -> Result<(), StorageError> {
        let rows = selection.len();
        let key_columns = self.key_indexes.iter().map(|index| columns[*index]).collect::<Vec<_>>();
        if let Some(shuffled) = &mut self.shuffled {
            let mut bytes = 0;
            for &row in selection {
                let batch = shuffled.batch(crate::query::keys::KeyTable::column_hash(&key_columns, row as usize), columns.len());
                for (column, source) in batch.iter_mut().zip(columns) {
                    bytes += column.push_cell(*source, row as usize);
                }
            }
            return self.shuffle_if_full(bytes);
        }
        let mut narrowed = std::mem::take(&mut self.narrowed);
        let selection = if self.narrow(key_columns[0], selection, &mut narrowed) { narrowed.as_slice() } else { selection };
        let mut batch_groups = std::mem::take(&mut self.batch_groups);
        batch_groups.clear();
        let mut batch_keys = std::mem::take(&mut self.batch_keys);
        if self.limit.is_some() {
            // A row whose first key field sorts above the frontier's is left
            // out without building its key.
            self.table.batch_field(0, key_columns[0], selection, None);
            let mut kept = std::mem::take(&mut self.kept);
            kept.clear();
            for position in 0..selection.len() {
                if !self.first_above_frontier(self.table.batch_value(0, position)) {
                    kept.push(position as u32);
                }
            }
            for (field, column) in key_columns.iter().enumerate().skip(1) {
                self.table.batch_field(field, *column, selection, Some(&kept));
            }
            self.kept = kept;
            for position in 0..selection.len() {
                // Checked again: a group created by an earlier row of the
                // batch may have moved the frontier.
                if self.first_above_frontier(self.table.batch_value(0, position)) {
                    batch_groups.push(crate::query::DenseGroups::SKIP);
                    continue;
                }
                let key = self.table.key_at(position);
                match self.group_of(key) {
                    Ok(group) => batch_groups.push(group),
                    Err(error) => {
                        self.batch_groups = batch_groups;
                        self.batch_keys = batch_keys;
                        return Err(error);
                    }
                }
            }
        } else {
            self.table.batch(&key_columns, selection, &mut batch_keys);
            self.create_new(&batch_keys)?;
        }
        // An unbounded group's keys are its groups ([`Self::group_of`]).
        let groups = if self.limit.is_some() { &batch_groups } else { &batch_keys };
        let folded = self.dense.push_batch(groups, selection, columns).map_err(execution_storage_error);
        self.batch_keys = batch_keys;
        self.batch_groups = batch_groups;
        self.narrowed = narrowed;
        folded?;
        self.trim();
        self.spill_if_full()?;
        self.decide(rows);
        Ok(())
    }

    /// Keeps in `narrowed` the rows of `selection` a full bounded group may
    /// still keep by its first key field: a number or a text whose key
    /// component sorts above the frontier's first one is left out before any
    /// id is looked up. `false` (nothing decided) while the group is not full.
    fn narrow(&self, column: Option<&crate::query::Column>, selection: &[u32], narrowed: &mut Vec<u32>) -> bool {
        use crate::query::Tag;
        let (Some(limit), Some(column)) = (self.limit, column) else { return false };
        let Some((largest, _)) = self.ordered.last_key_value().filter(|_| self.ordered.len() >= limit) else { return false };
        // A component is its presence byte, its tag (3 signed, 4 unsigned,
        // 5 float), then a number's big-endian word: as these bytes, it
        // compares as (presence, tag, word), with no word but a number's.
        let at = crate::query::keys::KeyTable::KEY_HEADER;
        let frontier = match largest.get(at..) {
            Some([1, tag @ 3..=5, word @ ..]) if word.len() >= 8 => (1u8, *tag, u64::from_be_bytes(word[..8].try_into().expect("eight bytes"))),
            Some([1, tag @ 0..=2, ..]) => (1, *tag, 0),
            Some([1, 6, ..]) => return narrow_text(column, &largest[at..], selection, narrowed),
            Some([1, ..]) => return false,
            _ => (0, 0, 0),
        };
        narrowed.clear();
        narrowed.extend_from_slice(selection);
        crate::query::keep(narrowed, |row| {
            let tag = match column.tag(row) { Tag::Signed => 3, Tag::Unsigned => 4, Tag::Float => 5, _ => return true };
            (1, tag, column.bits(row)) <= frontier
        });
        true
    }

    /// The rows of a block a full bounded group may still keep by its first key field, read from the block's
    /// typed column as [`Self::narrow`] reads a batch's, into `rows`; `false` (nothing decided) while the group is
    /// not full, or for a column or a frontier it cannot compare so.
    fn frontier_rows(&self, column: &crate::storage::BlockColumn<'_, '_>, rows: &mut Vec<u32>) -> bool {
        use crate::storage::BlockColumn;
        let Some(limit) = self.limit else { return false };
        let Some((largest, _)) = self.ordered.last_key_value().filter(|_| self.ordered.len() >= limit) else { return false };
        let frontier = match largest.get(crate::query::keys::KeyTable::KEY_HEADER..) {
            Some([1, tag @ 3..=5, word @ ..]) if word.len() >= 8 => (1u8, *tag, u64::from_be_bytes(word[..8].try_into().expect("eight bytes"))),
            Some([1, tag @ 0..=2, ..]) => (1, *tag, 0),
            Some([1, ..]) => return false,
            _ => (0, 0, 0),
        };
        rows.clear();
        let mut keep = |tag: u8, words: &mut dyn Iterator<Item = u64>| rows.extend(words.enumerate().filter(|(_, bits)| (1, tag, *bits) <= frontier).map(|(row, _)| row as u32));
        match column {
            BlockColumn::Signed(values) => keep(3, &mut values.iter().map(|value| *value as u64)),
            BlockColumn::Unsigned(values) => keep(4, &mut values.iter().copied()),
            BlockColumn::Floats(values) => keep(5, &mut values.iter().map(|value| value.to_bits())),
            _ => return false,
        }
        true
    }

    /// Folds one row, its group input fields in `values`.
    fn push(&mut self, values: &[Option<ProjectedValueRef<'_>>]) -> Result<(), StorageError> {
        let key_values = self.key_indexes.iter().map(|index| values[*index].clone()).collect::<Vec<_>>();
        if let Some(shuffled) = &mut self.shuffled {
            let batch = shuffled.batch(crate::query::keys::KeyTable::ref_hash(&key_values), values.len());
            let bytes = batch.iter_mut().zip(values).map(|(column, value)| column.push_ref(value.as_ref())).sum();
            return self.shuffle_if_full(bytes);
        }
        let key = self.table.row(&key_values);
        let group = self.group_of(key)?;
        if group == crate::query::DenseGroups::SKIP {
            return Ok(());
        }
        self.dense.push(group, values).map_err(execution_storage_error)?;
        self.trim();
        self.spill_if_full()?;
        self.decide(1);
        Ok(())
    }

    /// Whether value `id` of the first key field sorts above the first
    /// field of the largest kept key of a full bounded group: a key holding
    /// it is above that key and would be left out.
    #[inline]
    fn first_above_frontier(&mut self, id: u32) -> bool {
        let Some(limit) = self.limit else { return false };
        let index = id as usize;
        match self.first_frontier.get(index) {
            Some(&ABOVE_FRONTIER) => return true,
            Some(&version) if version == self.frontier_version => return false,
            _ if self.ordered.len() < limit => return false,
            Some(_) => {}
            None => self.first_frontier.resize(index + 1, 0),
        }
        self.component.clear();
        self.table.write_component(0, id, &mut self.component);
        let (largest, _) = self.ordered.last_key_value().expect("a full bounded group has a frontier");
        let start = crate::query::keys::KeyTable::KEY_HEADER;
        // Components are prefix-free: two different ones differ within the
        // shorter, so this byte range decides when it differs.
        let above = largest.get(start..start + self.component.len()).is_some_and(|frontier| self.component.as_slice() > frontier);
        self.first_frontier[index] = if above { ABOVE_FRONTIER } else { self.frontier_version };
        above
    }

    /// Group of `key`, created when the key is new.
    #[inline]
    fn group_of(&mut self, key: u32) -> Result<u32, StorageError> {
        // Unbounded, every key gets its group when first seen, in key order:
        // a key is its group.
        if self.limit.is_none() {
            return if (key as usize) < self.group_keys.len() { Ok(key) } else { self.create(key) };
        }
        if let Some(&group) = self.key_groups.get(key as usize) {
            if group != UNSEEN_KEY {
                return Ok(group);
            }
        }
        self.table.write_key(key, &mut self.key_buffer);
        let group = match self.ordered.get(self.key_buffer.as_slice()) {
            // A kept group whose key was forgotten by a reset.
            Some(group) => *group,
            None => self.create(key)?,
        };
        if group != crate::query::DenseGroups::SKIP {
            self.group_keys[group as usize] = key;
        }
        // Keys skip numbers when rows left out by the first key field
        // still numbered their value (single-field keys).
        if key as usize >= self.key_groups.len() {
            self.key_groups.resize(key as usize + 1, UNSEEN_KEY);
        }
        self.key_groups[key as usize] = group;
        Ok(group)
    }

    /// Creates the group whose encoded key is in `key_buffer`;
    /// [`crate::query::DenseGroups::SKIP`] when it is left out (bounded
    /// group). An unbounded group past its memory still creates it, and
    /// spills once the rows being folded are in.
    fn create(&mut self, key: u32) -> Result<u32, StorageError> {
        debug_assert!(self.limit.is_some() || key as usize == self.group_keys.len(), "unbounded keys are their groups");
        // A bounded group also keeps its key values and its encoded key.
        let state_estimate = if self.limit.is_some() { group_state_estimate(self.key_buffer.len(), self.keys.len()) } else { self.group_bytes };
        if let Some(limit) = self.limit {
            if self.ordered.len() >= limit {
                let (largest, evicted) = self.ordered.last_key_value().expect("bounded group frontier exists");
                if self.key_buffer.as_slice() >= largest.as_ref() {
                    return Ok(crate::query::DenseGroups::SKIP);
                }
                let (largest_len, evicted) = (largest.len(), *evicted);
                self.ordered.pop_last();
                self.forget(evicted);
                self.estimated_bytes = self.estimated_bytes.saturating_sub(group_state_estimate(largest_len, self.keys.len()));
            }
            if !self.memory.holds(self.estimated_bytes.saturating_add(state_estimate)) {
                return Err(StorageError::backend("bounded group limit exceeds the governed working set"));
            }
        } else if !self.full && self.memory.spills(self.estimated_bytes.saturating_add(state_estimate).saturating_add(self.table.bytes())) {
            self.full = true;
        }
        self.estimated_bytes = self.estimated_bytes.saturating_add(state_estimate);
        let group = self.dense.add_keys(if self.limit.is_some() { (0..self.key_indexes.len()).map(|field| self.table.value(key, field).map(std::borrow::Cow::into_owned)).collect() } else { Vec::new() });
        // An unbounded group orders its keys at the end, by rank
        // ([`crate::query::keys::KeyTable::sort_by_key`]).
        if self.limit.is_some() {
            let encoded: Arc<[u8]> = Arc::from(self.key_buffer.as_slice());
            self.ordered.insert(Arc::clone(&encoded), group);
            self.frontier_version = self.frontier_version % (ABOVE_FRONTIER - 1) + 1;
            self.groups.push(Some(encoded));
        }
        self.group_keys.push(key);
        Ok(group)
    }

    fn spill_if_full(&mut self) -> Result<(), StorageError> {
        if self.full { self.spill().map_err(backend_storage_error) } else { Ok(()) }
    }

    /// Writes every group of an unbounded group to a run in encoded-key
    /// order, as partials an external group merges, then starts over with
    /// no key: the memory they held serves the next groups.
    fn spill(&mut self) -> EngineResult<()> {
        self.inexact |= !self.dense.exact();
        let spill = self.spill.get_or_insert_with(SpillEngine::default);
        let (mut key, mut payload) = (Vec::new(), Vec::new());
        if let Some(partitions) = &mut self.partitions {
            for group in 0..self.group_keys.len() as u32 {
                self.table.write_key(group, &mut key);
                self.dense.compact(group, &mut payload);
                let partition = group_partition(&key);
                let writer = match &mut partitions[partition] {
                    Some(writer) => writer,
                    slot => slot.insert(GroupRunWriter::new(spill)?),
                };
                writer.push(&key, 1, &payload)?;
            }
        } else {
            let mut groups = (0..self.group_keys.len() as u32).collect::<Vec<_>>();
            self.table.sort_by_key(&mut groups, |group| *group);
            if let Some(bounds) = &self.bounds {
                // Every `count`-th of the first spilled groups' keys starts a range.
                let count = scan_threads() * 4;
                let bounds = bounds.get_or_init(|| (1..count).map(|at| { let mut bound = Vec::new(); self.table.write_key(groups[at * groups.len() / count], &mut bound); bound.into_boxed_slice() }).collect());
                self.ranged.resize_with(bounds.len() + 1, Vec::new);
                let (mut range, mut writer) = (0, None::<GroupRunWriter>);
                for group in groups {
                    self.table.write_key(group, &mut key);
                    while range < bounds.len() && *key >= *bounds[range] {
                        if let Some(writer) = writer.take() {
                            self.ranged[range].push(writer.finish()?);
                        }
                        range += 1;
                    }
                    self.dense.compact(group, &mut payload);
                    match &mut writer {
                        Some(writer) => writer,
                        slot => slot.insert(GroupRunWriter::new(spill)?),
                    }.push(&key, 1, &payload)?;
                }
                if let Some(writer) = writer {
                    self.ranged[range].push(writer.finish()?);
                }
            } else {
                let mut writer = GroupRunWriter::new(spill)?;
                for group in groups {
                    self.table.write_key(group, &mut key);
                    self.dense.compact(group, &mut payload);
                    writer.push(&key, 1, &payload)?;
                }
                self.runs.push(writer.finish()?);
            }
        }
        self.table = if self.limit.is_some() { crate::query::keys::KeyTable::by_fields(self.key_indexes.len()) } else { crate::query::keys::KeyTable::new(self.key_indexes.len()) };
        self.dense.clear();
        self.groups.clear();
        self.group_keys.clear();
        (self.estimated_bytes, self.full) = (0, false);
        Ok(())
    }

    /// Takes in the groups the workers of a parallel scan folded, each from its parts, this group holding none
    /// yet: merged into this group's own key by key while they are few and none spilled; otherwise every worker
    /// spills its groups (all at once, on their threads), and [`Self::finish`] merges their runs: without a sort
    /// after, by the ranges of keys the workers spilled to ([`Self::bounds`]), one range after the other, each
    /// merged on its own (a part of a parallel read of the groups).
    fn adopt(&mut self, mut workers: Vec<BatchGroups<'_>>) -> EngineResult<()> {
        if self.limit.is_some() {
            // Bounded, each worker's kept groups, the smallest keys it saw.
            for worker in workers {
                for group in worker.ordered.values() {
                    self.absorb(&worker, *group)?;
                }
            }
            return Ok(());
        }
        if workers.iter().map(|groups| groups.group_keys.len()).sum::<usize>() <= ADOPTED_GROUPS && !workers.iter().any(BatchGroups::spilled) {
            for worker in workers {
                for group in 0..worker.group_keys.len() as u32 {
                    self.absorb(&worker, group)?;
                    self.spill_if_full().map_err(storage_engine_error)?;
                }
                worker.memory.release();
            }
            return Ok(());
        }
        std::thread::scope(|scope| {
            let spills = workers.iter_mut().map(|worker| scope.spawn(move || if worker.group_keys.is_empty() { Ok(()) } else { worker.spill() })).collect::<Vec<_>>();
            spills.into_iter().try_for_each(|spill| spill.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
        })?;
        self.adopted.resize_with(GROUP_PARTITIONS, Vec::new);
        // Runs by ranges, one range after the other, each with every worker's.
        let mut ranged = workers.iter_mut().map(|worker| std::mem::take(&mut worker.ranged).into_iter()).collect::<Vec<_>>();
        for _ in 0..ranged.iter().map(ExactSizeIterator::len).max().unwrap_or(0) {
            let start = self.runs.len();
            self.runs.extend(ranged.iter_mut().filter_map(Iterator::next).flatten());
            self.ranges.push(start..self.runs.len());
        }
        for worker in workers {
            worker.memory.release();
            self.inexact |= worker.inexact;
            self.runs.extend(worker.runs);
            for (partition, writer) in worker.partitions.into_iter().flatten().enumerate() {
                if let Some(writer) = writer {
                    self.adopted[partition].push(writer.finish()?);
                }
            }
        }
        if self.adopted.iter().all(Vec::is_empty) {
            self.adopted.clear();
        }
        Ok(())
    }

    /// Whether some of these groups went to runs.
    fn spilled(&self) -> bool {
        !self.runs.is_empty() || self.ranged.iter().any(|runs| !runs.is_empty()) || self.partitions.as_ref().is_some_and(|partitions| partitions.iter().any(Option::is_some))
    }

    /// Merges group `group` of `other` (a group of the same stage) into this one's group of the same key,
    /// created when new; left out when this group is bounded and the key above its kept ones.
    fn absorb(&mut self, other: &BatchGroups<'_>, group: u32) -> EngineResult<()> {
        // A bounded group holds its groups' key values, its key table may have started over ([`Self::trim`]).
        let key = if other.limit.is_some() {
            let values = (0..self.key_indexes.len()).map(|field| other.dense.key(group, field).map(ProjectedValueRef::borrowed)).collect::<Vec<_>>();
            self.table.row(&values)
        } else {
            self.table.absorb(&other.table, other.group_keys[group as usize])
        };
        match self.group_of(key).map_err(storage_engine_error)? {
            crate::query::DenseGroups::SKIP => Ok(()),
            into => self.dense.merge_group(into, &other.dense, group).map_err(EngineError::execution),
        }
    }

    /// Merges the groups of each worker in `shares` of `partition` ([`Self::absorb`]); `false` once full.
    fn absorb_shares(&mut self, workers: &[BatchGroups<'_>], shares: &[Vec<Vec<u32>>], partition: usize) -> EngineResult<bool> {
        for (worker, shares) in workers.iter().zip(shares) {
            for group in &shares[partition] {
                self.absorb(worker, *group)?;
                if self.full {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// [`Self::finish`] under a bounded sort on the groups' own fields ([`top_cells`]) of the many groups the
    /// workers of a parallel scan folded, none spilled: each worker shares its groups by key hash into
    /// partitions, its rows handed on unfolded already are ([`Shuffled`]); each partition is merged on one thread
    /// into groups of its own, which keeps its best `limit` and only its encoded keys, end to end; the best of
    /// those are the group's, ranked by key among the groups of every partition, as [`Self::finish_top`] ranks
    /// them. `None` when a partition's groups exceed the query's memory, or a sum is no longer exact.
    #[allow(clippy::too_many_arguments)]
    fn finish_partitioned(workers: &[BatchGroups<'_>], memory: &StageMemory<'_>, keys: &[crate::query::ExpressionFieldPath], key_indexes: &[usize], sort: &[crate::query::SortKey], limit: usize, names: &[&str]) -> EngineResult<Option<GroupRows>> {
        // Rows handed on come in [`SHUFFLE_PARTITIONS`], fine ones: a partition merges `fine` of them, in all
        // [`SHUFFLE_PARTITION_ROWS`] or so, so that each keeps few of its groups.
        let threads = (scan_threads() * 4).next_power_of_two();
        let partitions = match workers.iter().map(|worker| worker.shuffled.as_ref().map_or(0, |shuffled| shuffled.rows) + worker.group_keys.len()).sum::<usize>() {
            folded if workers.iter().any(|worker| worker.shuffled.is_some()) => (folded / SHUFFLE_PARTITION_ROWS).next_power_of_two().max(threads).min(SHUFFLE_PARTITIONS),
            _ => threads,
        };
        let fine = SHUFFLE_PARTITIONS / partitions.min(SHUFFLE_PARTITIONS);
        // Per worker, the groups of each partition, by the hash of their key's cells.
        let shared = on_threads(workers.len(), &|worker| {
            let worker = &workers[worker];
            let mut shares = vec![Vec::new(); partitions];
            for (group, table_key) in worker.group_keys.iter().enumerate() {
                shares[(worker.table.key_hash(*table_key) >> (64 - partitions.trailing_zeros())) as usize].push(group as u32);
            }
            Ok(shares)
        })?;
        let stages = (0..partitions).map(|_| memory.query.stage()).collect::<Vec<_>>();
        // A kept group: its sort values, encoded key and compact partial.
        type Kept = (Vec<Option<Value>>, Vec<u8>, Vec<u8>);
        let compare = |left: &[Option<Value>], left_key: &[u8], right: &[Option<Value>], right_key: &[u8]| -> Result<Ordering, ExecutionError> { Ok(crate::query::compare_owned_projected_rows(sort, left, right)?.then_with(|| left_key.cmp(right_key))) };
        let merged = on_threads(partitions, &|partition| -> EngineResult<Option<(Vec<u8>, Vec<Kept>)>> {
            let mut groups = BatchGroups::new(workers[0].dense.empty_like(), keys, key_indexes, &stages[partition], None, None);
            if !groups.absorb_shares(workers, &shared, partition)? {
                return Ok(None);
            }
            for batch in workers.iter().filter_map(|worker| worker.shuffled.as_ref()).flat_map(|shuffled| shuffled.parts[partition * fine..(partition + 1) * fine].iter().flatten()) {
                groups.fold_columns(batch, &ALL_ROWS[..batch[0].len()]).map_err(storage_engine_error)?;
                if groups.full {
                    return Ok(None);
                }
            }
            if !groups.dense.exact() {
                return Ok(None);
            }
            // Its best `limit` groups, ties by encoded key.
            let (table, dense) = (&groups.table, &groups.dense);
            let (sources, mut values, mut key, mut payload, mut all) = (names.iter().map(|name| dense.field(name)).collect::<Vec<_>>(), Vec::with_capacity(names.len()), Vec::new(), Vec::new(), Vec::new());
            let mut selection = crate::query::TopSelection::new(limit);
            for (group, table_key) in groups.group_keys.iter().enumerate() {
                group_cells(dense, &sources, names, group as u32, &|field| table.value(*table_key, field).map(std::borrow::Cow::into_owned), &mut values).map_err(EngineError::execution)?;
                table.write_key(*table_key, &mut key);
                crate::query::codec::encode_varint(&mut all, key.len() as u64);
                all.extend_from_slice(&key);
                let offered = (values.as_slice(), key.as_slice(), group as u32);
                selection.offer(offered, |(values, key, _), worst: &Kept| Ok(compare(values, key, &worst.0, &worst.1)?.is_lt()), |(values, key, group)| { dense.compact(group, &mut payload); Ok((values.to_vec(), key.to_vec(), payload.clone())) }, |left: &Kept, right: &Kept| compare(&left.0, &left.1, &right.0, &right.1)).map_err(EngineError::execution)?;
            }
            let kept = selection.into_arrival_order();
            // Its encoded keys alone stay, for the ranks.
            drop(groups);
            stages[partition].release();
            stages[partition].fits(all.len());
            Ok(Some((all, kept)))
        })?;
        let Some(merged) = merged.into_iter().collect::<Option<Vec<_>>>() else { return Ok(None) };
        // The best of every partition's best, ranked by key among the groups of every partition.
        let best = best_of(merged.iter().flat_map(|(_, kept)| kept).collect(), limit, |left, right| compare(&left.0, &left.1, &right.0, &right.1))?;
        let keys = best.iter().map(|(_, key, _)| key.as_slice()).collect::<Vec<_>>();
        let ranks = ranks_in(&keys, merged.len(), &|partition, count| {
            let mut all = crate::query::codec::Decoder::new(&merged[partition].0);
            while !all.is_empty() {
                let length = all.size()?;
                count(all.take(length)?);
            }
            Ok(())
        })?;
        let dense = workers[0].dense.empty_like();
        let rows = best.iter().zip(ranks).map(|((_, key, partial), rank)| {
            let mut row = dense.accumulator();
            row.seed_group_key(key)?;
            row.merge_compact_partial(partial)?;
            row.finish(rank as u64 + 1).map(ExecutionRow::synthetic)
        }).collect::<Result<Vec<_>, _>>().map_err(EngineError::execution)?;
        drop_on_threads(merged);
        Ok(Some(GroupRows::built(dense, rows)))
    }

    /// [`Self::finish`] without a bound or a sort after, of the many groups the workers of a parallel scan
    /// folded, none spilled: their keys are cut into ranges, one per partition, at keys sampled from every
    /// worker; each partition is merged on one thread into groups of its own, which it sorts by key; the
    /// partitions follow one another in key order. `None` when a partition's groups exceed the query's memory.
    /// `unordered`, the stages after read the groups in any order ([`Engine::reads_groups_unordered`]): each
    /// partition keeps them as they merged, sorted later only for a scan on one thread ([`grouped::Part::key_order`]).
    fn finish_ranged(workers: &[BatchGroups<'_>], dense: &(dyn Fn() -> EngineResult<Option<crate::query::DenseGroups>> + Sync), memory: &StageMemory<'_>, keys: &[crate::query::ExpressionFieldPath], key_indexes: &[usize], unordered: bool) -> EngineResult<Option<GroupRows>> {
        let shared = key_ranges(&workers.iter().map(|worker| (&worker.table, worker.group_keys.as_slice())).collect::<Vec<_>>(), &|table, key, output| table.write_key(key, output))?;
        let partitions = shared.first().map_or(0, Vec::len);
        let stages = (0..partitions).map(|_| memory.query.stage()).collect::<Vec<_>>();
        let merged = on_threads(partitions, &|partition| -> EngineResult<Option<grouped::Part>> {
            let Some(template) = dense()? else { return Ok(None) };
            let mut groups = BatchGroups::new(template, keys, key_indexes, &stages[partition], None, None);
            if !groups.absorb_shares(workers, &shared, partition)? {
                return Ok(None);
            }
            let mut order = (0..groups.group_keys.len() as u32).collect::<Vec<_>>();
            let group_keys = &groups.group_keys;
            if !unordered {
                groups.table.sort_by_key(&mut order, |group| group_keys[*group as usize]);
            }
            Ok(Some(grouped::Part { dense: groups.dense, table: groups.table, keys: groups.group_keys, order, key_order: unordered.then(std::sync::OnceLock::new) }))
        })?;
        let Some(mut parts) = merged.into_iter().collect::<Option<Vec<_>>>() else { return Ok(None) };
        // The groups move to this group's stage, the workers' gone.
        let held = stages.iter().map(StageMemory::held_bytes).sum();
        drop(stages);
        workers.iter().for_each(|worker| worker.memory.release());
        memory.fits(held);
        let mut start = 0;
        let mut rest = parts.drain(..).map(|part| { let groups = part.order.iter().enumerate().map(|(index, group)| (start + index, *group)).collect::<Vec<_>>(); start += groups.len(); (part, groups.into_iter()) }).collect::<Vec<_>>();
        rest.reverse();
        let (first, groups) = rest.pop().expect("a partition at least");
        Ok(Some(GroupRows { groups, rest, unordered, ..GroupRows::of(first.dense, Some((first.table, first.keys)), Vec::new(), false) }))
    }

    /// Drops an evicted group: its key is left out from now on.
    fn forget(&mut self, group: u32) {
        self.groups[group as usize] = None;
        self.dense.evict(group);
        let key = self.group_keys[group as usize];
        if let Some(slot) = self.key_groups.get_mut(key as usize) {
            *slot = crate::query::DenseGroups::SKIP;
        }
    }

    /// A bounded group keeps few groups but may see many keys: past a size,
    /// the key table starts over, and keys seen again find their kept group
    /// by encoded key.
    fn trim(&mut self) {
        if self.limit.is_none() || self.table.bytes() <= BOUNDED_KEY_TABLE_BYTES {
            return;
        }
        self.table = crate::query::keys::KeyTable::by_fields(self.key_indexes.len());
        self.key_groups.clear();
        self.group_keys.fill(u32::MAX);
        self.first_frontier.clear();
    }

    /// Groups in encoded-key order, as rows, merged from their runs when
    /// some were spilled. Under `top` (a sort right after, and its bound), the
    /// groups come sorted ([`GroupRows::sorted`]) when the sort reads only
    /// their fields: each group's sort values are read once, only the first
    /// `limit` kept (ties in key order).
    fn finish(mut self, top: GroupTop<'_>) -> EngineResult<GroupRows> {
        if let Some((sort, limit, names)) = top_cells(top).filter(|_| self.limit.is_none()) {
            return if self.partitions.as_ref().is_some_and(|partitions| partitions.iter().any(Option::is_some)) || !self.adopted.is_empty() { self.finish_partitions(sort, limit, &names) } else { self.finish_top(sort, limit, &names) };
        }
        if !self.runs.is_empty() {
            if !self.group_keys.is_empty() {
                debug_assert!(self.ranges.is_empty(), "groups spilled by ranges hold none after");
                self.spill()?;
            }
            let ranges = if self.ranges.is_empty() { std::iter::once(0..self.runs.len()).collect() } else { self.ranges };
            let merge = GroupRunMerge::new(&self.runs[ranges[0].clone()])?;
            return Ok(GroupRows { spilled: Some(Spilled { merge, runs: self.runs, ranges, range: 0 }), ..GroupRows::of(self.dense, None, Vec::new(), false) });
        }
        let dense = self.dense;
        let groups = if self.limit.is_some() {
            let mut groups = self.groups.into_iter().enumerate().filter_map(|(group, key)| Some((key?, group as u32))).collect::<Vec<_>>();
            groups.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
            groups.into_iter().map(|(_, group)| group).collect::<Vec<_>>()
        } else {
            let mut groups = (0..self.group_keys.len() as u32).collect::<Vec<_>>();
            let group_keys = &self.group_keys;
            self.table.sort_by_key(&mut groups, |group| group_keys[*group as usize]);
            groups
        };
        let names = top.map(|(keys, _)| keys.iter().map(|key| key.field.first()).collect::<Vec<_>>()).filter(|names| !names.contains(&"_id"));
        let (Some((keys, limit)), Some(names), None) = (top, names, self.limit) else {
            let keys = self.limit.is_none().then_some((self.table, self.group_keys));
            return Ok(GroupRows::of(dense, keys, groups.into_iter().enumerate().collect(), false));
        };
        type Keyed = (usize, Vec<Option<Value>>);
        let compare = |left: &Keyed, right: &Keyed| crate::query::compare_owned_projected_rows(keys, &left.1, &right.1);
        let mut selection = limit.map(crate::query::TopSelection::new);
        let mut keyed = Vec::new();
        // Sort values of top-level fields are read from the groups, without their rows; the keys stay in the key
        // table, read as each row is built.
        let top_level = keys.iter().all(|key| key.field.len() == 1);
        let (table, group_keys) = (&self.table, &self.group_keys);
        let sources = names.iter().map(|name| dense.field(name)).collect::<Vec<_>>();
        for (index, group) in groups.iter().enumerate() {
            let key = |field: usize| table.value(group_keys[*group as usize], field).map(std::borrow::Cow::into_owned);
            let entry = if top_level {
                let mut values = Vec::with_capacity(names.len());
                group_cells(&dense, &sources, &names, *group, &key, &mut values).map_err(EngineError::execution)?;
                (index, values)
            } else {
                let fields = dense.row(*group, &key).map_err(EngineError::execution)?;
                (index, keys.iter().map(|key| crate::query::path_value(&fields, &key.field).cloned()).collect())
            };
            match &mut selection {
                Some(selection) => drop(selection.offer(entry, |entry, worst| Ok(compare(entry, worst)?.is_lt()), Ok, compare).map_err(EngineError::execution)?),
                None => keyed.push(entry),
            }
        }
        let keyed = sorted(selection.map_or(keyed, crate::query::TopSelection::into_arrival_order), compare)?;
        Ok(GroupRows::of(dense, Some((self.table, self.group_keys)), keyed.into_iter().map(|(index, _)| (index, groups[index])).collect(), true))
    }

    /// [`Self::finish`] of unspilled groups under a bounded sort on their
    /// own top-level fields: each group is offered by its sort values alone,
    /// with no key order built; ties go by encoded key. The kept groups are
    /// numbered by their rank in key order, as the whole group numbers them.
    fn finish_top(self, sort: &[crate::query::SortKey], limit: usize, names: &[&str]) -> EngineResult<GroupRows> {
        let (table, mut dense, groups) = (&self.table, self.dense, self.group_keys.len() as u32);
        let scratch = std::cell::RefCell::new((Vec::new(), Vec::new()));
        let order = |group: u32, values: &[Option<Value>], other: &(u32, Vec<Option<Value>>)| -> Result<Ordering, ExecutionError> {
            Ok(crate::query::compare_owned_projected_rows(sort, values, &other.1)?.then_with(|| {
                let (left_key, right_key) = &mut *scratch.borrow_mut();
                table.write_key(group, left_key);
                table.write_key(other.0, right_key);
                left_key.as_slice().cmp(right_key.as_slice())
            }))
        };
        let compare = |left: &(u32, Vec<Option<Value>>), right: &(u32, Vec<Option<Value>>)| order(left.0, &left.1, right);
        let mut selection = crate::query::TopSelection::new(limit);
        // A group's sort values are read into one buffer, copied only for a group kept.
        let (sources, mut values) = (names.iter().map(|name| dense.field(name)).collect::<Vec<_>>(), Vec::with_capacity(names.len()));
        for group in 0..groups {
            group_cells(&dense, &sources, names, group, &|field| table.value(group, field).map(std::borrow::Cow::into_owned), &mut values).map_err(EngineError::execution)?;
            selection.offer((group, values.as_slice()), |(group, values), worst| Ok(order(*group, values, worst)?.is_lt()), |(group, values)| Ok((group, values.to_vec())), compare).map_err(EngineError::execution)?;
        }
        let kept = sorted(selection.into_arrival_order(), compare)?;
        let keys = kept.iter().map(|(group, _)| { let mut key = Vec::new(); table.write_key(*group, &mut key); key }).collect::<Vec<_>>();
        let ranks = key_ranks(&keys, |count| {
            let mut key = Vec::new();
            for group in 0..groups {
                table.write_key(group, &mut key);
                count(&key);
            }
            Ok(())
        })?;
        for (group, _) in &kept {
            dense.set_keys(*group, (0..table.width()).map(|field| table.value(*group, field).map(std::borrow::Cow::into_owned)).collect());
        }
        Ok(GroupRows::of(dense, None, ranks.into_iter().zip(kept.into_iter().map(|(group, _)| group)).collect(), true))
    }

    /// [`Self::finish_top`] of groups spilled to partitions: each partition's
    /// partials are merged in memory, then its groups offered; the kept ones
    /// are ranked by a second read of the partitions' keys.
    fn finish_partitions(mut self, sort: &[crate::query::SortKey], limit: usize, names: &[&str]) -> EngineResult<GroupRows> {
        if !self.group_keys.is_empty() {
            self.spill()?;
        }
        // Per partition, its runs: this group's own, then those adopted.
        let mut adopted = std::mem::take(&mut self.adopted);
        adopted.resize_with(GROUP_PARTITIONS, Vec::new);
        let runs = self.partitions.take().unwrap_or_default().into_iter().zip(adopted).map(|(writer, mut runs)| {
            if let Some(writer) = writer {
                runs.insert(0, writer.finish()?);
            }
            Ok(runs)
        }).filter(|runs| runs.as_ref().map_or(true, |runs| !runs.is_empty())).collect::<EngineResult<Vec<_>>>()?;
        type Kept = (Vec<Option<Value>>, Arc<[u8]>, Vec<u8>);
        let compare = |left: &Kept, right: &Kept| -> Result<Ordering, ExecutionError> { Ok(crate::query::compare_owned_projected_rows(sort, &left.0, &right.0)?.then_with(|| left.1.cmp(&right.1))) };
        let dense = self.dense;
        // Each partition on a thread: its partials merged in memory, its best `limit` groups kept, and which of
        // its records, in the order of its runs, first came with their key (one bit each).
        let partitions = on_threads(runs.len(), &|partition| -> EngineResult<(Vec<Kept>, Vec<u64>)> {
            let (mut groups, mut payload, mut firsts, mut records) = (dense.empty_like(), Vec::new(), Vec::new(), 0usize);
            let (sources, mut values) = (names.iter().map(|name| groups.field(name)).collect::<Vec<_>>(), Vec::with_capacity(names.len()));
            // A group's number is its key's.
            let mut index = crate::query::keys::ByteKeys::default();
            for run in &runs[partition] {
                each_group_record(run, &mut |key, tag, partial| {
                    if tag != 1 {
                        return Err(ExecutionError::evaluation("a spilled group partial is compact"));
                    }
                    let (group, new) = index.insert(key);
                    if records % 64 == 0 {
                        firsts.push(0);
                    }
                    if new {
                        let created = groups.add_keys(Vec::new());
                        debug_assert_eq!(created, group, "groups follow their keys");
                        *firsts.last_mut().expect("a word per 64 records") |= 1 << (records % 64);
                    }
                    records += 1;
                    groups.merge_compact(group, partial)
                }).map_err(EngineError::execution)?;
            }
            let mut selection = crate::query::TopSelection::new(limit);
            for group in 0..index.len() as u32 {
                let key = index.key(group);
                // The key decoded once, when a sort value reads it.
                let decoded = std::cell::OnceCell::new();
                let key_value = |field: usize| decoded.get_or_init(|| crate::query::DenseGroups::key_values(key).ok().flatten().unwrap_or_default()).get(field).cloned().flatten();
                group_cells(&groups, &sources, names, group, &key_value, &mut values).map_err(EngineError::execution)?;
                let offered = (values.as_slice(), key, group);
                selection.offer(offered, |(values, key, _), worst: &Kept| Ok(crate::query::compare_owned_projected_rows(sort, values, &worst.0)?.then_with(|| (*key).cmp(&*worst.1)).is_lt()), |(values, key, group)| { groups.compact(group, &mut payload); Ok((values.to_vec(), Arc::from(key), payload.clone())) }, compare).map_err(EngineError::execution)?;
            }
            Ok((selection.into_arrival_order(), firsts))
        })?;
        let (kept, firsts): (Vec<_>, Vec<_>) = partitions.into_iter().unzip();
        let kept = best_of(kept.into_iter().flatten().collect(), limit, compare)?;
        let keys = kept.iter().map(|(_, key, _)| &key[..]).collect::<Vec<_>>();
        let ranks = ranks_in(&keys, runs.len(), &|partition, count| {
            // A key counts once: its partials after the first are skipped.
            let (firsts, mut record) = (&firsts[partition], 0usize);
            for run in &runs[partition] {
                each_group_record(run, &mut |key, _, _| {
                    if firsts[record / 64] >> (record % 64) & 1 == 1 {
                        count(key);
                    }
                    record += 1;
                    Ok(())
                })?;
            }
            Ok(())
        })?;
        let rows = kept.iter().zip(ranks).map(|((_, key, partial), rank)| {
            let mut group = dense.accumulator();
            group.seed_group_key(key)?;
            group.merge_compact_partial(partial)?;
            group.finish(rank as u64 + 1).map(ExecutionRow::synthetic)
        }).collect::<Result<Vec<_>, _>>().map_err(EngineError::execution)?;
        drop_on_threads(runs);
        Ok(GroupRows::built(dense, rows))
    }
}

/// The values of the top-level fields `names` in the row of `group` ([`crate::query::DenseGroups::row`]), its
/// key field `n` being `key(n)`, into `out`: read in place where every group takes a field from the same place
/// (`sources`, [`crate::query::DenseGroups::field`]), through [`crate::query::DenseGroups::cell`] otherwise.
fn group_cells(dense: &crate::query::DenseGroups, sources: &[Option<crate::query::GroupField>], names: &[&str], group: u32, key: &dyn Fn(usize) -> Option<Value>, out: &mut Vec<Option<Value>>) -> Result<(), ExecutionError> {
    use crate::query::GroupField;
    out.clear();
    for (name, source) in names.iter().zip(sources) {
        let read = match source {
            Some(GroupField::Key(field)) => Some(Some(key(*field).unwrap_or_else(Value::null))),
            Some(GroupField::Measure(measure)) => dense.measure_value(group, *measure).ok(),
            Some(GroupField::Count) => Some(Some(Value::unsigned(dense.count(group)))),
            Some(GroupField::Missing) => Some(None),
            None => None,
        };
        out.push(match read {
            Some(value) => value,
            None => dense.cell(group, key, name)?,
        });
    }
    Ok(())
}

/// Groups the workers of a parallel scan hand over at most, in all, to be merged key by key
/// ([`BatchGroups::adopt`]); more are merged by partitions, or from runs (small in debug builds, so tests
/// merge so too).
const ADOPTED_GROUPS: usize = if cfg!(debug_assertions) { 64 } else { 1 << 20 };

/// Groups of the workers of a parallel scan past which they are merged by ranges of keys
/// ([`BatchGroups::finish_ranged`]), not by one thread.
const RANGED_GROUPS: usize = if cfg!(debug_assertions) { 64 } else { 1 << 15 };

/// Drops `items` on the scan's threads: a spill run deletes its file when dropped, which takes as long as its pages.
fn drop_on_threads<T: Send>(mut items: Vec<T>) {
    let per = items.len().div_ceil(scan_threads().max(1)).max(1);
    std::thread::scope(|scope| {
        while items.len() > per {
            let chunk = items.split_off(items.len() - per);
            scope.spawn(move || drop(chunk));
        }
        drop(std::mem::take(&mut items));
    });
}

/// Partitions of a group that spills by key hash ([`BatchGroups::partitions`]).
const GROUP_PARTITIONS: usize = 64;

/// The bounded sort right after an unbounded group whose groups can be
/// chosen one by one ([`BatchGroups::finish_top`]): its keys, bound and
/// field names, when it reads only top-level fields of the groups.
fn top_cells<'k>(top: GroupTop<'k>) -> Option<(&'k [crate::query::SortKey], usize, Vec<&'k str>)> {
    let (keys, limit) = top?;
    let limit = limit?;
    keys.iter().all(|key| key.field.len() == 1 && key.field.first() != "_id").then(|| (keys, limit, keys.iter().map(|key| key.field.first()).collect()))
}

/// `entries` in the order of `compare` (a total order), or its first error.
fn sorted<T>(mut entries: Vec<T>, compare: impl Fn(&T, &T) -> Result<Ordering, ExecutionError>) -> EngineResult<Vec<T>> {
    let mut failed = None;
    entries.sort_by(|left, right| compare(left, right).unwrap_or_else(|error| { failed.get_or_insert(error); Ordering::Equal }));
    failed.map_or(Ok(entries), |error| Err(EngineError::execution(error)))
}

/// Rank in key order of each of the encoded `keys`: how many distinct keys
/// sort before it, among those `each` hands to its counter once each.
fn key_ranks(keys: &[Vec<u8>], each: impl FnOnce(&mut dyn FnMut(&[u8])) -> Result<(), ExecutionError>) -> EngineResult<Vec<usize>> {
    // A key sorts before the kept keys after the last one it does not sort
    // before: counted at that position, ranks are the running sums.
    let mut order = (0..keys.len()).collect::<Vec<_>>();
    order.sort_by(|left, right| keys[*left].cmp(&keys[*right]));
    let mut before = vec![0usize; keys.len() + 1];
    each(&mut |key| before[order.partition_point(|kept| keys[*kept].as_slice() <= key)] += 1).map_err(EngineError::execution)?;
    let mut ranks = vec![0usize; keys.len()];
    let mut running = 0;
    for (position, kept) in order.into_iter().enumerate() {
        running += before[position];
        ranks[kept] = running;
    }
    Ok(ranks)
}

/// Keeps in `kept` the row that comes first in the scan's direction, `locator` or the one kept.
fn keep_earlier(kept: &mut (DocumentId, DocumentVersion), locator: (DocumentId, DocumentVersion), reverse: bool) {
    if (locator.0 < kept.0) != reverse && locator.0 != kept.0 {
        *kept = locator;
    }
}

/// The first `limit` of `entries` in the order of `compare`.
fn best_of<T>(entries: Vec<T>, limit: usize, compare: impl Fn(&T, &T) -> Result<Ordering, ExecutionError>) -> EngineResult<Vec<T>> {
    let mut entries = sorted(entries, compare)?;
    entries.truncate(limit);
    Ok(entries)
}

/// [`key_ranks`] of `keys` among the keys of `sources` disjoint sources, each counted on a thread
/// ([`on_threads`]): `each(source, count)` hands its keys to `count` once each.
fn ranks_in(keys: &[&[u8]], sources: usize, each: &(dyn Fn(usize, &mut dyn FnMut(&[u8])) -> Result<(), ExecutionError> + Sync)) -> EngineResult<Vec<usize>> {
    let mut order = (0..keys.len()).collect::<Vec<_>>();
    order.sort_by(|left, right| keys[*left].cmp(keys[*right]));
    let Some(largest) = order.last().map(|last| keys[*last]) else { return Ok(Vec::new()) };
    // A key sorts before the kept keys after the last one it does not sort before: counted at that position,
    // ranks are the running sums.
    let before = on_threads(sources, &|source| {
        let mut before = vec![0usize; keys.len() + 1];
        each(source, &mut |key| if key < largest { before[order.partition_point(|kept| keys[*kept] <= key)] += 1 }).map_err(EngineError::execution)?;
        Ok(before)
    })?;
    let mut ranks = vec![0usize; keys.len()];
    let mut running = 0;
    for (position, kept) in order.into_iter().enumerate() {
        running += before.iter().map(|before| before[position]).sum::<usize>();
        ranks[kept] = running;
    }
    Ok(ranks)
}

/// Every record of a run of group partials, in order: its encoded key,
/// its tag (1: compact) and its partial, read in place.
fn each_group_record(run: &SpillRun, visit: &mut dyn FnMut(&[u8], u8, &[u8]) -> Result<(), ExecutionError>) -> Result<(), ExecutionError> {
    let mut reader = run.reader().map_err(spill_engine_error)?;
    let mut key = Vec::new();
    while let Some(block) = reader.next_record().map_err(spill_engine_error)? {
        group_block_records(&block, &mut key, visit)?;
    }
    Ok(())
}

/// The records of one block of a group run ([`GroupRunWriter`]), `key`
/// holding each one's key in turn.
fn group_block_records(block: &[u8], key: &mut Vec<u8>, visit: &mut dyn FnMut(&[u8], u8, &[u8]) -> Result<(), ExecutionError>) -> Result<(), ExecutionError> {
    if block.first().copied() != Some(GROUP_SPILL_BLOCK_TAG) {
        return Err(ExecutionError::evaluation("invalid group spill block"));
    }
    let mut input = Decoder::new(&block[1..]);
    key.clear();
    while !input.is_empty() {
        let (common, suffix_len, tag, payload_len) = (input.size()?, input.size()?, input.byte()?, input.size()?);
        if common > key.len() {
            return Err(ExecutionError::evaluation("invalid group spill key prefix"));
        }
        key.truncate(common);
        key.extend_from_slice(input.take(suffix_len)?);
        visit(key, tag, input.take(payload_len)?)?;
    }
    Ok(())
}

/// Partition of an encoded group key ([`BatchGroups::partitions`]): a hash
/// salted apart from [`crate::query::keys::ByteKeys`]' own, whose index then uses all its slots.
fn group_partition(key: &[u8]) -> usize {
    (group_hash(key) >> (64 - GROUP_PARTITIONS.trailing_zeros())) as usize
}

/// Hash of an encoded group key that shares groups into partitions, salted apart from the index of a partition's keys.
fn group_hash(key: &[u8]) -> u64 {
    let mut hasher = crate::query::keys::KeyHasher::default();
    std::hash::Hasher::write_u64(&mut hasher, 0x9e37_79b9_7f4a_7c15);
    std::hash::Hasher::write(&mut hasher, key);
    std::hash::Hasher::finish(&hasher)
}

/// The keys of several key tables, the given `keys` of each, cut into ranges of their encoded keys (`write`), one
/// per partition (four per thread), at keys sampled from every table: per table, per partition, the positions in
/// its `keys` of those there. The ranges follow one another in the order of the encoded keys.
fn key_ranges(tables: &[(&crate::query::keys::KeyTable, &[u32])], write: &(dyn Fn(&crate::query::keys::KeyTable, u32, &mut Vec<u8>) + Sync)) -> EngineResult<Vec<Vec<Vec<u32>>>> {
    let partitions = scan_threads() * 4;
    let step = (tables.iter().map(|(_, keys)| keys.len()).sum::<usize>() / (partitions * 64)).max(1);
    let mut sample = tables.iter().flat_map(|(table, keys)| keys.iter().step_by(step).map(|key| { let mut encoded = Vec::new(); write(table, *key, &mut encoded); encoded })).collect::<Vec<_>>();
    sample.sort_unstable();
    let bounds = (1..partitions).map(|at| &sample[at * sample.len() / partitions]).collect::<Vec<_>>();
    // A partition holds the keys from its bound to the next. The keys are placed in chunks of every table, which
    // the threads share whatever each table holds, then each table's chunks are joined in order.
    const CHUNK: usize = if cfg!(test) { 64 } else { 1 << 16 };
    let chunks = tables.iter().enumerate().flat_map(|(table, (_, keys))| (0..keys.len()).step_by(CHUNK).map(move |start| (table, start))).collect::<Vec<_>>();
    let placed = on_threads(chunks.len(), &|chunk| {
        let ((table, start), mut encoded) = (chunks[chunk], Vec::new());
        let (table, keys) = tables[table];
        let mut shares = vec![Vec::new(); partitions];
        for (position, key) in keys.iter().enumerate().skip(start).take(CHUNK) {
            write(table, *key, &mut encoded);
            shares[bounds.partition_point(|bound| bound.as_slice() <= encoded.as_slice())].push(position as u32);
        }
        Ok(shares)
    })?;
    let mut shares = vec![vec![Vec::new(); partitions]; tables.len()];
    for ((table, _), placed) in chunks.iter().zip(placed) {
        for (share, placed) in shares[*table].iter_mut().zip(placed) {
            share.extend(placed);
        }
    }
    Ok(shares)
}

/// `work` of each of `count` tasks, in task order ([`crate::helpers::on_threads`]).
fn on_threads<T: Send>(count: usize, work: &(dyn Fn(usize) -> EngineResult<T> + Sync)) -> EngineResult<Vec<T>> {
    crate::helpers::on_threads(count, &|task| { crate::cancel::check().map_err(storage_engine_error)?; work(task) })
}

/// Finished groups, each built into its row when it is taken: the rows of
/// all groups never coexist.
struct GroupRows {
    dense: crate::query::DenseGroups,
    /// An unbounded group's keys and the key of each group, whose values
    /// the rows take as they are built.
    keys: Option<(crate::query::keys::KeyTable, Vec<u32>)>,
    groups: std::vec::IntoIter<(usize, u32)>,
    /// Already in the order of the sort after the group.
    sorted: bool,
    /// Groups spilled to runs, merged as they are taken.
    spilled: Option<Spilled>,
    /// Rows already built: the kept groups of partitions ([`BatchGroups::finish_partitions`]).
    done: Option<std::vec::IntoIter<ExecutionRow>>,
    /// The groups of the next partitions, after these in key order, the last first ([`BatchGroups::finish_ranged`]).
    rest: Vec<(grouped::Part, std::vec::IntoIter<(usize, u32)>)>,
    /// Groups of several partitions in the order of a sort ([`GroupRows::sort_parts`]): the partitions, then each
    /// group's rank in key order, partition and group.
    mixed: Option<(Vec<grouped::Part>, std::vec::IntoIter<(usize, usize, u32)>)>,
    /// Groups of partitions kept as they merged, not in key order ([`BatchGroups::finish_ranged`]).
    unordered: bool,
}

/// Groups spilled to `runs`, merged by `merge` one range of keys after the other, the runs of each `ranges`,
/// `range` the one being merged.
struct Spilled {
    merge: GroupRunMerge,
    runs: Vec<SpillRun>,
    ranges: Vec<std::ops::Range<usize>>,
    range: usize,
}

impl GroupRows {
    /// Groups `groups` (index, group) of `dense`, in memory.
    fn of(dense: crate::query::DenseGroups, keys: Option<(crate::query::keys::KeyTable, Vec<u32>)>, groups: Vec<(usize, u32)>, sorted: bool) -> Self {
        Self { dense, keys, groups: groups.into_iter(), sorted, spilled: None, done: None, rest: Vec::new(), mixed: None, unordered: false }
    }

    /// Rows already built, in the order of the sort after.
    fn built(dense: crate::query::DenseGroups, rows: Vec<ExecutionRow>) -> Self {
        Self { done: Some(rows.into_iter()), ..Self::of(dense, None, Vec::new(), true) }
    }

    /// The groups of [`BatchGroups::finish_ranged`] (partitions of keys, each in key order) in the order of a
    /// sort on their top-level fields `keys`, ties in key order: each partition reads its groups' sort values
    /// and sorts them on its thread, then the partitions merge.
    fn sort_parts(self, keys: &[crate::query::SortKey]) -> EngineResult<Self> {
        let Self { dense, keys: Some((table, group_keys)), groups, rest, .. } = self else { unreachable!("groups merged by ranges") };
        let first = (grouped::Part { dense, table, keys: group_keys, order: Vec::new(), key_order: None }, groups);
        let (parts, groups): (Vec<_>, Vec<_>) = std::iter::once(first).chain(rest.into_iter().rev()).map(|(part, groups)| (part, groups.collect::<Vec<_>>())).unzip();
        let names = keys.iter().map(|key| key.field.first()).collect::<Vec<_>>();
        type Entry = (usize, u32, Vec<Option<Value>>);
        let compare = |left: &Entry, right: &Entry| Ok::<_, ExecutionError>(crate::query::compare_owned_projected_rows(keys, &left.2, &right.2)?.then(left.0.cmp(&right.0)));
        let sorted = on_threads(parts.len(), &|at| -> EngineResult<Vec<Entry>> {
            let part = &parts[at];
            let sources = names.iter().map(|name| part.dense.field(name)).collect::<Vec<_>>();
            let mut entries = Vec::with_capacity(groups[at].len());
            for (index, group) in &groups[at] {
                let mut values = Vec::with_capacity(names.len());
                group_cells(&part.dense, &sources, &names, *group, &|field| part.table.value(part.keys[*group as usize], field).map(std::borrow::Cow::into_owned), &mut values).map_err(EngineError::execution)?;
                entries.push((*index, *group, values));
            }
            sorted(entries, compare)
        })?;
        // The partitions' heads in a heap, the smallest taken each time.
        struct Head<'k> { entry: Entry, part: usize, keys: &'k [crate::query::SortKey], failed: &'k std::cell::RefCell<Option<ExecutionError>> }
        impl Ord for Head<'_> {
            fn cmp(&self, other: &Self) -> Ordering {
                // Reversed: the heap gives its largest.
                let order = crate::query::compare_owned_projected_rows(self.keys, &self.entry.2, &other.entry.2).map(|order| order.then(self.entry.0.cmp(&other.entry.0)));
                order.unwrap_or_else(|error| { self.failed.borrow_mut().get_or_insert(error); Ordering::Equal }).reverse()
            }
        }
        impl PartialOrd for Head<'_> { fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) } }
        impl PartialEq for Head<'_> { fn eq(&self, other: &Self) -> bool { self.cmp(other) == Ordering::Equal } }
        impl Eq for Head<'_> {}
        let failed = std::cell::RefCell::new(None);
        let mut heads = sorted.into_iter().map(Vec::into_iter).collect::<Vec<_>>();
        let mut heap = heads.iter_mut().enumerate().filter_map(|(part, entries)| entries.next().map(|entry| Head { entry, part, keys, failed: &failed })).collect::<std::collections::BinaryHeap<_>>();
        let mut order = Vec::with_capacity(groups.iter().map(Vec::len).sum());
        while let Some(Head { entry: (index, group, _), part, .. }) = heap.pop() {
            order.push((index, part, group));
            if let Some(entry) = heads[part].next() {
                heap.push(Head { entry, part, keys, failed: &failed });
            }
        }
        drop(heap);
        if let Some(error) = failed.into_inner() {
            return Err(EngineError::execution(error));
        }
        drop_on_threads(heads);
        let dense = crate::query::DenseGroups::empty_like(&parts[0].dense);
        Ok(Self { mixed: Some((parts, order.into_iter())), ..Self::of(dense, None, Vec::new(), true) })
    }

    /// How the groups were made: in memory, or merged from spilled runs.
    fn strategy(&self) -> ExecutionStrategy {
        if self.spilled.is_some() || self.done.is_some() { ExecutionStrategy::ExternalGroup } else { ExecutionStrategy::InMemoryGroup }
    }

    /// The groups of an unbounded `group`, to read as a collection, in
    /// memory or merged again from their runs at each read; back as they
    /// are for a bounded one, whose groups already hold their keys.
    fn into_groups(self) -> Result<grouped::Groups, Self> {
        match self {
            Self { dense, spilled: Some(Spilled { runs, ranges, .. }), done: None, .. } => Ok(grouped::Groups::merged(dense, runs, ranges)),
            Self { dense, keys: Some((table, keys)), groups, sorted: false, spilled: None, done: None, rest, mixed: None, unordered } => {
                let first = grouped::Part { dense, table, keys, order: groups.map(|(_, group)| group).collect(), key_order: unordered.then(std::sync::OnceLock::new) };
                Ok(grouped::Groups::new(std::iter::once(first).chain(rest.into_iter().rev().map(|(part, _)| part)).collect()))
            }
            rows => Err(rows),
        }
    }
}

impl Iterator for GroupRows {
    type Item = EngineResult<ExecutionRow>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(rows) = &mut self.done {
            return rows.next().map(Ok);
        }
        if let Some((parts, order)) = &mut self.mixed {
            let (index, part, group) = order.next()?;
            let part = &mut parts[part];
            part.dense.set_keys(group, (0..part.table.width()).map(|field| part.table.value(part.keys[group as usize], field).map(std::borrow::Cow::into_owned)).collect());
            return Some(part.dense.finish(group, usize_to_u64_saturating(index).saturating_add(1)).map(ExecutionRow::synthetic).map_err(EngineError::execution));
        }
        if let Some(spilled) = &mut self.spilled {
            let dense = &self.dense;
            loop {
                match spilled.merge.next(&|| Ok(dense.accumulator())) {
                    Ok(None) if spilled.range + 1 < spilled.ranges.len() => {
                        // The next range's groups, numbered after these.
                        spilled.range += 1;
                        let returned = spilled.merge.returned;
                        match GroupRunMerge::new(&spilled.runs[spilled.ranges[spilled.range].clone()]) {
                            Ok(merge) => spilled.merge = GroupRunMerge { returned, ..merge },
                            Err(error) => return Some(Err(error)),
                        }
                    }
                    next => return next.map(|group| group.map(ExecutionRow::synthetic)).transpose(),
                }
            }
        }
        let (index, group) = loop {
            if let Some(next) = self.groups.next() {
                break next;
            }
            let (part, groups) = self.rest.pop()?;
            (self.dense, self.keys, self.groups) = (part.dense, Some((part.table, part.keys)), groups);
        };
        let ordinal = usize_to_u64_saturating(index).saturating_add(1);
        if let Some((table, keys)) = &self.keys {
            self.dense.set_keys(group, (0..table.width()).map(|field| table.value(keys[group as usize], field).map(std::borrow::Cow::into_owned)).collect());
        }
        Some(self.dense.finish(group, ordinal).map(ExecutionRow::synthetic).map_err(EngineError::execution))
    }
}

/// Reads `source_fields` of `collection` in batches and runs `program` on
/// each ([`crate::query::BatchRunner`]). A batch that ran is handed to
/// `on_batch`; a batch that aborted is replayed row by row through
/// `on_row` (the row-at-a-time path), with its source values. Both run
/// inside the storage visitor, as the row-at-a-time path does, so an error
/// surfaces exactly as it would there. Returns the rows read. Under
/// [`ScanOptions::without_locators`], rows carry [`NO_LOCATOR`].
///
/// Leading filters that read only some fields see each block's columns of
/// those first ([`crate::query::BatchProgram::head`]): a block none of whose
/// rows passes them is not decoded further, its rows dropped by the filters, and of an admitted block only the
/// rows they keep are loaded; they stop deciding first once they refuse fewer than one block in eight and keep
/// more than one row in two.
/// `consumer` may refuse blocks too, from its own columns, its rows then
/// only read.
#[allow(clippy::too_many_arguments)]
fn scan_batched(
    read: &dyn crate::storage::StorageRead,
    collection: &CollectionId,
    options: ScanOptions,
    storage_fields: &[crate::FieldPath],
    program: &Arc<crate::query::BatchProgram>,
    pruning: Option<&crate::query::GroupPruning>,
    mut consumer: Option<crate::storage::BlockGate<'_>>,
    on_batch: &mut dyn FnMut(&crate::query::BatchRunner) -> Result<bool, StorageError>,
    on_row: &mut dyn FnMut(DocumentId, DocumentVersion, &[Option<Value>]) -> Result<bool, StorageError>,
    parts: Option<&ScanParts<'_>>,
    eager: bool,
) -> Result<u64, StorageError> {
    // Its visitor only loads blocks into batches, which point into the shared texts of strings.
    let options = options.with_number_codes(program.number_codes()).with_shared_strings();
    SCAN_ABANDONED.with(|abandoned| abandoned.set(false));
    let abandoned = || SCAN_ABANDONED.with(std::cell::Cell::get);
    let mut runner = crate::query::BatchRunner::new(Arc::clone(program));
    let mut values = Vec::new();
    let scanned = std::cell::Cell::new(0u64);
    let mut flush = |runner: &mut crate::query::BatchRunner| -> Result<bool, StorageError> {
        scanned.set(scanned.get().saturating_add(runner.len() as u64));
        let more = if runner.run().is_ok() {
            on_batch(runner)?
        } else {
            let mut more = true;
            for row in 0..runner.len() {
                let (id, version) = if options.locators() { runner.id(row) } else { NO_LOCATOR };
                runner.source_values(row, &mut values);
                if !on_row(id, version, &values)? {
                    more = false;
                    break;
                }
            }
            more
        };
        runner.clear();
        Ok(more)
    };
    let stopped = std::cell::Cell::new(false);
    // Rows of refused blocks: all of them, and those the filters dropped
    // not yet counted by a batch.
    let (refused, dropped) = (std::cell::Cell::new(0usize), std::cell::Cell::new(0usize));
    // Rows of the admitted block the leading filters kept and its consumer leaves out ([`CONSUMER_ROWS`]).
    let passed_over = std::cell::Cell::new(0usize);
    if read.supports_projected_blocks() {
        // Leading tests of integer fields against constants decide on the typed columns alone, at no cost
        // worth weighing ([`crate::query::BatchProgram::typed_select`]).
        let typed = program.typed_head().is_some();
        let head = program.head(options.locators() || typed);
        let partial_head = head.as_ref().is_some_and(|(_, reads)| reads.contains(&false));
        let mut head_runner = crate::query::BatchRunner::new(Arc::clone(program));
        let (tried, refusals) = (std::cell::Cell::new(0usize), std::cell::Cell::new(0usize));
        let fields = (0..storage_fields.len()).map(|field| head.as_ref().is_some_and(|(_, reads)| reads[field]) || consumer.as_ref().is_some_and(|gate| gate.fields[field])).collect::<Vec<_>>();
        // A program that only tests one field against "" decides every block it loads, when every value of
        // that field is a string (never an aborted test): that field is not loaded after, nor tested again.
        let decided = program.decided_field().filter(|field| {
            let always_strings = || read.field_facts(collection).ok().flatten().is_some_and(|facts| facts.kinds_when_always_present(storage_fields[*field].first().as_str()) == Some(&[crate::model::PhysicalKind::String][..]));
            options.limit().is_none() && storage_fields[*field].len() == 1 && consumer.as_ref().is_none_or(|gate| !gate.fields[*field]) && always_strings()
        });
        let only = decided.map_or_else(Vec::new, |decided| (0..storage_fields.len()).map(|field| field == decided).collect());
        // The strings the leading tests compare with texts are tested by their codes, each code's text once: the
        // gate needs not resolve them (the visitor resolves those of a block it admits). Not for a field the
        // consumer's gate reads, which takes the gate's columns.
        let coded = if typed { let texts = program.text_head_fields(); (0..storage_fields.len()).map(|field| texts.contains(&field) && storage_fields[field].len() == 1 && consumer.as_ref().is_none_or(|gate| !gate.fields[field])).collect() } else { Vec::new() };
        if let Some((stages, _)) = head.as_ref().filter(|_| decided.is_some()) {
            runner.decided(*stages);
        }
        let gated = head.is_some() || consumer.is_some();
        // The rows of the admitted block the leading filters keep (`None`: not decided, every row is loaded).
        let kept = std::cell::RefCell::new(None::<Vec<u32>>);
        let (rows_tried, rows_kept) = (std::cell::Cell::new(0usize), std::cell::Cell::new(0usize));
        // Row groups the consumer refuses are left out, as the leading filters' are (never under a scan limit).
        let refuse_groups = consumer.as_ref().and_then(|gate| gate.groups).filter(|_| options.limit().is_none());
        let mut text_memo = crate::query::TextMemo::default();
        let mut admit = |block: &crate::storage::ProjectedBlock<'_, '_>| -> Result<bool, StorageError> {
            let mut selected = None;
            let mut typed_rows = Vec::new();
            if typed && program.typed_select(block.columns, block.codes, &mut typed_rows, &mut text_memo) {
                rows_tried.set(rows_tried.get() + block.rows);
                rows_kept.set(rows_kept.get() + typed_rows.len());
                if typed_rows.is_empty() {
                    refused.set(refused.get() + block.rows);
                    dropped.set(dropped.get() + block.rows);
                    return Ok(false);
                }
                selected = Some(typed_rows);
            // Filters reading every field only save the identifiers of the blocks they refuse: they go on while
            // they refuse one block in eight; reading fewer fields, also while they keep at most one row in two.
            } else if let Some((stages, _)) = head.as_ref().filter(|_| decided.is_some() || tried.get() < 32 || refusals.get() * 8 >= tried.get() || (partial_head && rows_kept.get() * 2 <= rows_tried.get())) {
                tried.set(tried.get() + 1);
                let mut rows = Some(Vec::new());
                for from in (0..block.rows).step_by(crate::query::BATCH_ROWS) {
                    head_runner.push_rows(&[], block.columns, block.codes, block.shared, from, crate::query::BATCH_ROWS.min(block.rows - from));
                    // An aborted batch is decided row by row, with its errors.
                    match (head_runner.run_stages(*stages), rows.as_mut()) {
                        (Ok(()), Some(rows)) => rows.extend(head_runner.selection.iter().map(|row| from as u32 + row)),
                        _ => rows = None,
                    }
                    head_runner.clear();
                }
                rows_tried.set(rows_tried.get() + block.rows);
                rows_kept.set(rows_kept.get() + rows.as_ref().map_or(block.rows, Vec::len));
                if rows.as_ref().is_some_and(Vec::is_empty) {
                    refusals.set(refusals.get() + 1);
                    refused.set(refused.get() + block.rows);
                    dropped.set(dropped.get() + block.rows);
                    return Ok(false);
                }
                if rows.is_none() && decided.is_some() {
                    return Err(StorageError::backend("a filter of strings against \"\" aborted on strings"));
                }
                selected = rows;
            }
            CONSUMER_ROWS.with(|rows| rows.borrow_mut().take());
            let admitted = match consumer.as_mut() { Some(gate) => (gate.admit)(block)?, None => true };
            if !admitted {
                refused.set(refused.get() + block.rows);
            }
            // Rows the consumer would leave out are not loaded: they count as refused, not as dropped by the filters.
            if let Some(taken) = CONSUMER_ROWS.with(|rows| rows.borrow_mut().take()).filter(|_| admitted) {
                let before = selected.as_ref().map_or(block.rows, Vec::len);
                let rows = match selected.take() {
                    Some(mut rows) => { let mut at = 0; rows.retain(|row| { while at < taken.len() && taken[at] < *row { at += 1; } at < taken.len() && taken[at] == *row }); rows }
                    None => taken,
                };
                if rows.is_empty() {
                    refused.set(refused.get() + block.rows);
                    dropped.set(dropped.get() + block.rows - before);
                    return Ok(false);
                }
                passed_over.set(before - rows.len());
                selected = Some(rows);
            }
            *kept.borrow_mut() = selected.filter(|_| admitted);
            Ok(admitted)
        };
        // Row groups `pruning` proves the leading filters drop are left out
        // ([`crate::query::GroupPruning`]), never under a scan limit, which
        // counts rows before those filters.
        let pruning = pruning.filter(|_| options.limit().is_none());
        let skip = |facts: &[Option<crate::storage::GroupFacts<'_>>]| pruning.is_some_and(|pruning| pruning.skip(facts)) || refuse_groups.is_some_and(|refuse| refuse(facts));
        // The part a worker of a parallel scan reads, and the part of the rows of the batch.
        let (part_read, batch_part) = (std::cell::Cell::new(0u32), std::cell::Cell::new(0u32));
        let visit: &mut dyn for<'a> FnMut(&crate::storage::ProjectedBlock<'_, 'a>) -> Result<bool, StorageError> = &mut |block| {
            if abandoned() {
                stopped.set(true);
                return Ok(false);
            }
            if part_read.get() != batch_part.get() {
                if !runner.is_empty() && !flush(&mut runner)? {
                    stopped.set(true);
                    return Ok(false);
                }
                batch_part.set(part_read.get());
                SCAN_PART.with(|part| part.set(part_read.get()));
            }
            let (ids, columns) = (block.ids, block.columns);
            // Only the rows the leading filters kept are loaded, by runs; the others count as refused blocks do.
            let kept = kept.borrow_mut().take();
            if let Some(kept) = &kept {
                refused.set(refused.get() + block.rows - kept.len());
                dropped.set(dropped.get() + block.rows - kept.len() - passed_over.take());
            }
            runner.skip(dropped.take());
            let mut next = 0;
            while next < kept.as_ref().map_or(1, Vec::len) {
                let (mut from, end) = match &kept {
                    Some(kept) => {
                        let from = kept[next] as usize;
                        let run = kept[next..].iter().enumerate().take_while(|(offset, row)| **row as usize == from + offset).count();
                        next += run;
                        (from, from + run)
                    }
                    None => { next = 1; (0, block.rows) }
                };
                while from < end {
                    let count = (crate::query::BATCH_ROWS - runner.len()).min(end - from);
                    runner.push_rows(ids, columns, block.codes, block.shared, from, count);
                    from += count;
                    if runner.is_full() && !flush(&mut runner)? {
                        stopped.set(true);
                        return Ok(false);
                    }
                }
            }
            // An eager consumer (a `limit`) sees each block's rows before the next block is read.
            if eager && !runner.is_empty() && !flush(&mut runner)? {
                stopped.set(true);
                return Ok(false);
            }
            Ok(true)
        };
        // A worker of a parallel scan reads the parts it claims, one after the other.
        let mut part = parts.map(|parts| parts.claim());
        if let Some(Some(first)) = part {
            batch_part.set(first);
            SCAN_PART.with(|part| part.set(first));
        }
        while part != Some(None) && !stopped.get() {
            part_read.set(part.flatten().unwrap_or(0));
            let gate = gated.then(|| crate::storage::BlockGate { fields: fields.clone(), admit: &mut admit, only: only.clone(), coded: coded.clone(), groups: None });
            read.scan_projected_blocks_each(collection, part.flatten().map_or(options, |part| options.with_part(part)), storage_fields, &skip, gate, visit)?;
            part = match parts { Some(parts) => Some(parts.claim()), None => Some(None) };
        }
    } else {
        read.scan_projected_row_refs_unordered_each(collection, options, storage_fields, &mut |id, version, row| {
            if abandoned() {
                stopped.set(true);
                return Ok(false);
            }
            runner.push(id, version, row);
            if runner.is_full() && !flush(&mut runner)? {
                stopped.set(true);
                return Ok(false);
            }
            Ok(true)
        })?;
    }
    // The rows of pruned row groups count as refused, scanned and dropped,
    // as a store that prunes nothing counts them.
    if pruning.is_some() && !stopped.get() && options.limit().is_none() && read.supports_projected_blocks() && parts.is_none() {
        let pruned = usize::try_from(read.count(collection)?).unwrap_or(usize::MAX).saturating_sub(scanned.get() as usize + runner.len() + refused.get());
        refused.set(refused.get() + pruned);
        dropped.set(dropped.get() + pruned);
    }
    let pending = dropped.take();
    runner.skip(pending);
    if !stopped.get() && (!runner.is_empty() || pending > 0) {
        flush(&mut runner)?;
    }
    Ok(scanned.get().saturating_add(refused.get() as u64))
}

/// The parts of a collection the workers of one scan share ([`crate::storage::StorageRead::scan_parts`]): each
/// claims the next part not taken yet and reads it whole, from one snapshot.
#[derive(Clone, Copy)]
struct ScanParts<'p> {
    read: &'p (dyn crate::storage::StorageRead + Send + Sync),
    next: &'p std::sync::atomic::AtomicUsize,
    count: usize,
}

impl ScanParts<'_> {
    /// The next part to read (`None`: all are taken).
    fn claim(&self) -> Option<u32> {
        let part = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        (part < self.count).then(|| u32::try_from(part).unwrap_or(u32::MAX))
    }

    /// Leaves the parts not taken yet to no one: the other workers stop after the part they read.
    fn stop(&self) {
        self.next.store(self.count, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Runs `work` on `workers` threads (numbered from 0) that read the parts of `collection` in `shared` they claim
/// ([`ScanParts`]). What every worker made; `None` when one could not read its parts (the others then stop at
/// their next part).
fn on_parts<T: Send>(shared: &(dyn crate::storage::StorageRead + Send + Sync), collection: &CollectionId, workers: usize, work: &(dyn Fn(usize, &ScanParts<'_>) -> EngineResult<Option<T>> + Sync)) -> EngineResult<Option<Vec<T>>> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let (parts, cancel) = (ScanParts { read: shared, next: &next, count: shared.scan_parts(collection) }, crate::cancel::current());
    let made = std::thread::scope(|scope| {
        let workers = (0..workers).map(|worker| { let cancel = cancel.clone(); scope.spawn(move || {
            let made = crate::cancel::with(cancel, || work(worker, &parts));
            if !matches!(made, Ok(Some(_))) {
                parts.stop();
            }
            made
        }) }).collect::<Vec<_>>();
        workers.into_iter().map(|worker| worker.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic))).collect::<EngineResult<Vec<_>>>()
    })?;
    Ok(made.into_iter().collect())
}

/// [`on_parts`] with what `work` made of each part, in part order (the order of one scan): each worker reads
/// the parts it claims one at a time. `None` when `work` made nothing of one.
fn on_parts_in_order<T: Send>(shared: &(dyn crate::storage::StorageRead + Send + Sync), collection: &CollectionId, workers: usize, work: &(dyn Fn(&ScanParts<'_>) -> EngineResult<Option<T>> + Sync)) -> EngineResult<Option<Vec<T>>> {
    let made = on_parts(shared, collection, workers, &|_, parts| {
        let mut made = Vec::new();
        while let Some(part) = parts.claim() {
            let next = std::sync::atomic::AtomicUsize::new(part as usize);
            let Some(output) = work(&ScanParts { read: parts.read, next: &next, count: part as usize + 1 })? else { return Ok(None) };
            made.push((part, output));
        }
        Ok(Some(made))
    })?;
    Ok(made.map(|workers| {
        let mut parts = workers.into_iter().flatten().collect::<Vec<_>>();
        parts.sort_unstable_by_key(|(part, _)| *part);
        parts.into_iter().map(|(_, output)| output).collect()
    }))
}

/// Workers of a parallel scan ([`crate::helpers::threads_now`]).
fn scan_threads() -> usize {
    crate::helpers::threads_now()
}

/// Locator handed to a visitor whose scan declined locators
/// ([`ScanOptions::without_locators`]).
const NO_LOCATOR: (DocumentId, DocumentVersion) = (DocumentId::from_bytes([0; 16]), DocumentVersion::new(0));

/// Kinds of each top-level field of `collection` held by every document,
/// from the storage's exact facts and bounds (`None`: no facts).
fn source_kinds(read: &dyn crate::storage::StorageRead, collection: &CollectionId) -> EngineResult<Option<impl Fn(&str) -> Option<crate::query::Kinds>>> {
    let Some(facts) = read.field_facts(collection).map_err(storage_engine_error)? else { return Ok(None) };
    let bounds = read.field_bounds(collection).map_err(storage_engine_error)?.unwrap_or_default();
    Ok(Some(move |name: &str| {
        facts.kinds_when_always_present(name).map(|kinds| {
            let kinds = crate::query::Kinds::from_kinds(kinds);
            bounds.get(name).map_or(kinds, |bounds| kinds.with_bounds(bounds))
        })
    }))
}

/// Whether every stage of `prefix` is a filter proven total from the
/// storage's exact field facts: it may drop rows, never fail.
fn only_total_filters(read: &dyn crate::storage::StorageRead, prefix: &PhysicalPlan) -> EngineResult<bool> {
    let operators = prefix.operators();
    if !operators.iter().all(|operator| matches!(operator, PhysicalOperator::Filter { .. })) {
        return Ok(false);
    }
    let Some(kinds) = source_kinds(read, &prefix.source.collection)? else { return Ok(false) };
    let field = |path: &crate::query::ExpressionFieldPath| if path.len() == 1 { kinds(path.first()) } else { None };
    Ok(operators.iter().all(|operator| matches!(operator, PhysicalOperator::Filter { predicate } if crate::query::total_kinds(predicate, &field) == Some(crate::query::Kinds::of(crate::model::PhysicalKind::Bool)))))
}

/// First stage of `prefix` from which every later stage is proven total
/// ([`crate::query::CompiledStage::total_effects`]) from the storage's exact
/// field facts: those stages may run after a reservoir instead of before it.
/// Fields written by an earlier stage have unknown kinds.
fn sample_commuting_start(read: &dyn crate::storage::StorageRead, prefix: &PhysicalPlan) -> EngineResult<usize> {
    let operators = prefix.operators();
    let movable = |operator: &PhysicalOperator| matches!(operator, PhysicalOperator::Custom { writes: false, compiled: Some(_), .. }) && !operator.reads_document_id();
    let first = operators.iter().rposition(|operator| !movable(operator)).map_or(0, |position| position + 1);
    if first == operators.len() {
        return Ok(first);
    }
    let Some(source_kinds) = source_kinds(read, &prefix.source.collection)? else {
        return Ok(operators.len());
    };
    'start: for start in first..operators.len() {
        let mut written = Vec::<(crate::query::ExpressionFieldPath, Option<crate::query::Kinds>)>::new();
        for operator in &operators[..start] {
            match operator.execution_properties().fields {
                crate::query::Fields::Preserved => {}
                crate::query::Fields::Rewritten(fields) => written.extend(fields.iter().map(|field| (field.clone(), None))),
                _ => continue 'start,
            }
        }
        for operator in &operators[start..] {
            let PhysicalOperator::Custom { compiled: Some(stage), .. } = operator else { continue 'start };
            let kinds = |path: &crate::query::ExpressionFieldPath| match written.iter().rev().find(|(field, _)| field.first() == path.first()) {
                Some((_, kinds)) => kinds.filter(|_| path.len() == 1),
                None if path.len() == 1 => source_kinds(path.first()),
                None => None,
            };
            let Some(effects) = stage.total_effects(&kinds) else { continue 'start };
            written.extend(effects);
        }
        return Ok(start);
    }
    Ok(operators.len())
}

/// Leading filters of `prefix` as a projected gate, and its other stages as
/// a slot program over the source fields they and `downstream` read; `None`
/// when a stage cannot run on slots or `downstream` is not top-level.
/// `expanding` admits stages that turn one row into several (`unwind`): the
/// caller then runs the program with [`crate::query::SlotProgram::run_each`].
fn slot_prefix(read: &dyn crate::storage::StorageRead, prefix: &PhysicalPlan, downstream: &[crate::query::ExpressionFieldPath], expanding: bool) -> EngineResult<Option<(ProjectedValuePipeline, crate::query::SlotProgram)>> {
    let operators = prefix.operators();
    let leading = operators.iter().take_while(|operator| matches!(operator, PhysicalOperator::Filter { .. })).count();
    let Some(fields) = crate::query::source_field_demand(operators, Some(downstream))
        .and_then(|demand| partial_source_fields(read, &demand))
    else {
        return Ok(None);
    };
    let Some(gate) = ProjectedValuePipeline::compile(&operators[..leading], fields).map_err(EngineError::execution)? else {
        return Ok(None);
    };
    let program = if expanding {
        crate::query::SlotProgram::compile_expanding(&operators[leading..], &gate.layout.expression_fields)
    } else {
        crate::query::SlotProgram::compile(&operators[leading..], &gate.layout.expression_fields)
    };
    let Some(program) = program else {
        return Ok(None);
    };
    Ok(program.slots(downstream).is_some().then_some((gate, program)))
}

/// Sort keys of the worst row a full Top-N keeps, for checking batch cells
/// against them without building values: only comparisons that cannot
/// fail and that the row path makes the same way (a number against a
/// number of its kind, text against text).
#[derive(Clone, Default)]
struct TopBound(Vec<KeyBound>, bool, Option<Arc<[Option<Value>]>>);

#[derive(Clone)]
enum KeyBound {
    Other,
    Signed(i64),
    Unsigned(u64),
    Float(f64),
    Text(Box<str>),
    Date(i64),
    Timestamp(i64),
}

impl TopBound {
    fn of(top: &BoundedProjectedTopN) -> Self {
        let Some(values) = top.boundary() else { return Self::default() };
        Self(values.iter().map(|value| match value {
            Some(Value::Number(crate::model::Number::Signed(value))) => KeyBound::Signed(*value),
            Some(Value::Number(crate::model::Number::Unsigned(value))) => KeyBound::Unsigned(*value),
            Some(Value::Number(crate::model::Number::Float(value))) => KeyBound::Float(*value),
            Some(Value::String(text)) => KeyBound::Text(Box::from(text.as_ref())),
            Some(Value::Date(days)) => KeyBound::Date(*days),
            Some(Value::Timestamp(millis)) => KeyBound::Timestamp(*millis),
            _ => KeyBound::Other,
        }).collect(), false, None)
    }

    /// The bound of a row known to be in the collection, read before the scan ([`Engine::top_n_seed`]): it refuses
    /// only the rows that sort strictly after it, an equal one may still enter (it may come first in scan order).
    fn seeded(top: &BoundedProjectedTopN) -> Self {
        let mut bound = Self::of(top);
        bound.1 = true;
        bound.2 = top.boundary().map(Arc::from);
        bound
    }

    /// Whether the row at `row` of the key `columns` cannot enter: its keys
    /// sort after the bound's, or equal them (a later equal row never
    /// displaces a kept one). `false` when it cannot tell.
    #[inline]
    fn rejects(&self, keys: &[crate::query::SortKey], columns: &[Option<&crate::query::Column>], row: usize) -> bool {
        use crate::query::Tag;
        self.rejects_cells(keys, |key| {
            let column = columns[key]?;
            Some(match column.tag(row) {
                Tag::Signed => ProjectedValueRef::Signed(column.bits(row) as i64),
                Tag::Unsigned => ProjectedValueRef::Unsigned(column.bits(row)),
                Tag::Float => ProjectedValueRef::Float(f64::from_bits(column.bits(row))),
                Tag::Str => ProjectedValueRef::String(column.str(row)),
                _ => return None,
            })
        })
    }

    /// Whether some row of a block can enter, told from the typed column of
    /// its first key alone (`None`: cannot tell so): a row whose first key
    /// sorts after the bound's cannot, nor one equal to it under one key.
    fn admits_block(&self, keys: &[crate::query::SortKey], column: &crate::storage::BlockColumn<'_, '_>) -> Option<bool> {
        use crate::storage::BlockColumn;
        let (descending, strict) = (matches!(keys.first()?.direction, crate::query::SortDirection::Descending), keys.len() == 1 && !self.1);
        // Incomparable values (NaN) are left to the row path.
        let enters = |ordering: Option<std::cmp::Ordering>| ordering.is_none_or(|ordering| {
            let ordering = if descending { ordering.reverse() } else { ordering };
            if strict { ordering.is_lt() } else { ordering.is_le() }
        });
        Some(match (self.0.first()?, column) {
            (KeyBound::Float(bound), BlockColumn::Floats(values)) => values.iter().any(|value| enters(value.partial_cmp(bound))),
            (KeyBound::Signed(bound), BlockColumn::Signed(values)) => values.iter().any(|value| enters(Some(value.cmp(bound)))),
            (KeyBound::Unsigned(bound), BlockColumn::Unsigned(values)) => values.iter().any(|value| enters(Some(value.cmp(bound)))),
            (KeyBound::Text(bound), BlockColumn::Strings(values)) => values.iter().any(|value| enters(Some((*value).cmp(bound)))),
            (KeyBound::Date(bound), BlockColumn::Dates(values)) | (KeyBound::Timestamp(bound), BlockColumn::Timestamps(values)) => values.iter().any(|value| enters(Some(value.cmp(bound)))),
            _ => return None,
        })
    }

    /// [`Self::admits_block`] for a row group, from the facts of its first
    /// key: its bounds when every row holds a value of the bound's kind (no
    /// missing value nor `null`, which sort first; no float, whose bounds
    /// leave NaN out). Bounds may be wider than the rows, never narrower.
    fn admits_group(&self, keys: &[crate::query::SortKey], facts: &crate::storage::GroupFacts<'_>) -> Option<bool> {
        use crate::model::PhysicalKind;
        let (descending, strict) = (matches!(keys.first()?.direction, crate::query::SortDirection::Descending), keys.len() == 1 && !self.1);
        let enters = |low: std::cmp::Ordering, high: std::cmp::Ordering| {
            let ordering = if descending { high.reverse() } else { low };
            if strict { ordering.is_lt() } else { ordering.is_le() }
        };
        if facts.missing {
            return None;
        }
        let bounds = facts.bounds;
        match (self.0.first()?, facts.kinds.as_slice()) {
            (KeyBound::Signed(bound), [PhysicalKind::Number]) if bounds.unsigned.is_none() && bounds.float.is_none() => bounds.signed.map(|(low, high)| enters(low.cmp(bound), high.cmp(bound))),
            (KeyBound::Unsigned(bound), [PhysicalKind::Number]) if bounds.signed.is_none() && bounds.float.is_none() => bounds.unsigned.map(|(low, high)| enters(low.cmp(bound), high.cmp(bound))),
            (KeyBound::Text(bound), [PhysicalKind::String]) => bounds.string.as_ref().map(|(low, high)| enters(low.as_ref().cmp(bound), high.as_ref().cmp(bound))),
            (KeyBound::Date(bound), [PhysicalKind::Date]) => bounds.date.map(|(low, high)| enters(low.cmp(bound), high.cmp(bound))),
            (KeyBound::Timestamp(bound), [PhysicalKind::Timestamp]) => bounds.timestamp.map(|(low, high)| enters(low.cmp(bound), high.cmp(bound))),
            _ => None,
        }
    }

    /// [`Self::rejects`] for the key cells `cell` gives (`None`: cannot tell).
    #[inline]
    fn rejects_cells<'v>(&self, keys: &[crate::query::SortKey], cell: impl Fn(usize) -> Option<ProjectedValueRef<'v>>) -> bool {
        use std::cmp::Ordering;
        if self.0.is_empty() {
            return false;
        }
        for (index, (bound, key)) in self.0.iter().zip(keys).enumerate() {
            let ordering = match (bound, cell(index)) {
                (KeyBound::Signed(bound), Some(ProjectedValueRef::Signed(value))) => value.cmp(bound),
                (KeyBound::Unsigned(bound), Some(ProjectedValueRef::Unsigned(value))) => value.cmp(bound),
                (KeyBound::Float(bound), Some(ProjectedValueRef::Float(value))) => match value.partial_cmp(bound) {
                    Some(ordering) => ordering,
                    None => return false,
                },
                (KeyBound::Text(bound), Some(ProjectedValueRef::String(value))) => value.cmp(bound),
                (KeyBound::Date(bound), Some(ProjectedValueRef::Owned(Value::Date(value)))) | (KeyBound::Timestamp(bound), Some(ProjectedValueRef::Owned(Value::Timestamp(value)))) => value.cmp(bound),
                _ => return false,
            };
            let ordering = if matches!(key.direction, crate::query::SortDirection::Descending) { ordering.reverse() } else { ordering };
            match ordering {
                Ordering::Greater => return true,
                Ordering::Less => return false,
                Ordering::Equal => {}
            }
        }
        !self.1
    }
}

/// One row of a streamed prefix held as slot values, with its identity.
#[derive(Clone, Copy)]
struct SlotRowRef<'a> {
    id: DocumentId,
    version: DocumentVersion,
    fields: &'a [crate::query::ExpressionFieldPath],
    values: &'a [Option<Value>],
}

/// Document holding the decoded top-level `fields` present in `values`.
/// The document of `fields`, read at `slots` of `values`.
fn selected_document(fields: &[crate::query::ExpressionFieldPath], slots: &[usize], values: &[Option<Value>]) -> Document {
    let picked = slots.iter().map(|slot| values.get(*slot).cloned().flatten()).collect::<Vec<_>>();
    crate::query::document_of_fields(fields, &picked)
}

/// The smallest and largest visible values a row group's statistics give
/// for one field (`Some(None)`: it holds none), when they are exact: no row
/// deleted, values of one kind (numbers of one type, strings, dates or
/// timestamps), `null`s aside, which `min` and `max` skip. `None` otherwise.
fn exact_bounds(facts: &crate::storage::GroupFacts<'_>) -> Option<Option<(Value, Value)>> {
    use crate::model::PhysicalKind;
    if !facts.exact || facts.kinds.iter().any(|kind| !matches!(kind, PhysicalKind::Null | PhysicalKind::Number | PhysicalKind::String | PhysicalKind::Date | PhysicalKind::Timestamp)) {
        return None;
    }
    let bounds = facts.bounds;
    let times = (facts.kinds.contains(&PhysicalKind::Date), facts.kinds.contains(&PhysicalKind::Timestamp));
    if times != (false, false) {
        let others = facts.kinds.iter().any(|kind| matches!(kind, PhysicalKind::Number | PhysicalKind::String));
        return match (others, times, bounds.date, bounds.timestamp) {
            (false, (true, false), Some((low, high)), _) => Some(Some((Value::Date(low), Value::Date(high)))),
            (false, (false, true), _, Some((low, high))) => Some(Some((Value::Timestamp(low), Value::Timestamp(high)))),
            _ => None,
        };
    }
    match (facts.kinds.contains(&PhysicalKind::Number), facts.kinds.contains(&PhysicalKind::String)) {
        (false, false) => Some(None),
        (true, false) => match (bounds.signed, bounds.unsigned, bounds.float) {
            (Some((low, high)), None, None) => Some(Some((Value::signed(low), Value::signed(high)))),
            (None, Some((low, high)), None) => Some(Some((Value::unsigned(low), Value::unsigned(high)))),
            (None, None, Some((low, high))) => Some(Some((Value::float(low).ok()?, Value::float(high).ok()?))),
            _ => None,
        },
        (false, true) => bounds.string.as_ref().map(|(low, high)| Some((Value::String(Arc::clone(low)), Value::String(Arc::clone(high))))),
        (true, true) => None,
    }
}

/// The smallest and largest values of a block column (`Some(None)`: no
/// value but `null`s), when they are of one kind: numbers compared as the
/// row path compares them, strings, dates or timestamps. `None` otherwise.
fn block_extremes<'v>(column: &crate::storage::BlockColumn<'_, 'v>, rows: usize) -> Option<Option<(ProjectedValueRef<'v>, ProjectedValueRef<'v>)>> {
    let number = |value: &ProjectedValueRef<'_>| match value { ProjectedValueRef::Signed(value) => Some(*value as f64), ProjectedValueRef::Unsigned(value) => Some(*value as f64), ProjectedValueRef::Float(value) => Some(*value), _ => None };
    let mut extremes: Option<(ProjectedValueRef<'v>, ProjectedValueRef<'v>)> = None;
    for row in 0..rows {
        let Some(value) = column.get(row).filter(|value| !matches!(value, ProjectedValueRef::Null)) else { continue };
        let Some((low, high)) = extremes.as_mut() else { extremes = Some((value.clone(), value)); continue };
        let (below, above) = match (&value, &*low, &*high) {
            (ProjectedValueRef::String(text), ProjectedValueRef::String(least), ProjectedValueRef::String(most)) => (text < least, text > most),
            (ProjectedValueRef::Owned(value @ (Value::Date(_) | Value::Timestamp(_))), ProjectedValueRef::Owned(least), ProjectedValueRef::Owned(most)) if std::mem::discriminant(value) == std::mem::discriminant(least) && std::mem::discriminant(value) == std::mem::discriminant(most) => (value.instant() < least.instant(), value.instant() > most.instant()),
            _ => match (number(&value), number(low), number(high)) {
                (Some(value), Some(least), Some(most)) => (value < least, value > most),
                _ => return None,
            },
        };
        if below { *low = value; } else if above { *high = value; }
    }
    Some(extremes)
}

/// The rows a `skip` and a `limit` skip and keep (the `skip` first, at most
/// one each, a `limit` given), when they come after every filter of
/// `operators`, which are filters, selects and these.
fn projected_window(operators: &[PhysicalOperator]) -> Option<(u64, u64)> {
    let (mut skip, mut limit) = (None, None);
    for operator in operators {
        match operator {
            PhysicalOperator::Filter { .. } if skip.is_some() || limit.is_some() => return None,
            PhysicalOperator::Filter { .. } | PhysicalOperator::Select { .. } => {}
            PhysicalOperator::Skip { count } if skip.is_none() && limit.is_none() => skip = Some(*count as u64),
            PhysicalOperator::Limit { count } if limit.is_none() => limit = Some(*count as u64),
            _ => return None,
        }
    }
    Some((skip.unwrap_or(0), limit?))
}

/// Rows reloaded at a time by [`Engine::hydrate_replayed_each`].
const HYDRATE_CHUNK: usize = 16_384;

fn partial_document(fields: &[crate::query::ExpressionFieldPath], values: &[Option<Value>]) -> Document {
    crate::query::document_of_fields(fields, values)
}

#[inline]
const fn reusable_projected_scan_options( options: ScanOptions, plan: &PhysicalPlan, projected: &ProjectedValuePipeline, ) -> ScanOptions {
    if matches!(
        (plan.source_projection_reuse, projected.projection_reuse),
        (
            crate::query::ProjectionReuse::Reusable,
            crate::query::ProjectionReuse::Reusable,
        )
    ) {
        options.with_reusable_projection()
    } else {
        options
    }
}

const fn storage_engine_error(error: StorageError) -> EngineError { EngineError::execution(ExecutionError::storage(error)) }
#[inline]
fn backend_storage_error(error: impl fmt::Display) -> StorageError { StorageError::backend(error.to_string()) }
/// A row evaluation failure raised inside a scan, worded as the document
/// path words it.
fn execution_storage_error(error: ExecutionError) -> StorageError { backend_storage_error(EngineError::execution(error)) }
#[inline]
fn engine_spill_error(error: io::Error) -> EngineError { EngineError::execution(spill_engine_error(error)) }

#[inline]
/// The accumulator of a new group of `keys`: a fresh one from `template`,
/// sharing how the group is described, or one the runtime builds.
fn new_group(runtime: &QueryRuntime, keys: &[crate::query::ExpressionFieldPath], template: &dyn crate::query::IncrementalGroupAccumulator) -> EngineResult<Box<dyn crate::query::IncrementalGroupAccumulator>> {
    template.fresh().map_or_else(|| runtime.incremental_group_accumulator(keys).map_err(EngineError::execution), Ok)
}

const fn group_state_estimate(key_len: usize, field_count: usize) -> usize {
    key_len
        .saturating_mul(2)
        .saturating_add(field_count.saturating_mul(64))
        .saturating_add(384)
}

/// Whether a stage runs row by row: on a `lookup`/`union` sub-pipeline,
/// or on the output of a blocking stage.
const fn is_row_operator(operator: &PhysicalOperator) -> bool {
    match operator {
        PhysicalOperator::Filter { .. } | PhysicalOperator::Select { .. } | PhysicalOperator::Skip { .. } | PhysicalOperator::Limit { .. } => true,
        PhysicalOperator::Custom { writes: false, stage, .. } => !matches!(stage, Some(crate::query::Stage::Sample | crate::query::Stage::Window | crate::query::Stage::Fill)),
        _ => false,
    }
}

/// Parts of a collection a Top-N reads at most before its scan to bound it ([`Engine::top_n_seed`]); a collection
/// of fewer than two parts of row groups is not seeded.
const TOP_N_SEED_PARTS: usize = 4;
/// Largest `limit` after a `distinct` served by its first distinct rows ([`Engine::first_distinct_rows`]).
const DISTINCT_FIRST_LIMIT: usize = 10_000;
/// Rows a first-rows `distinct` reads for each row it wants before giving up (at least 16 times as many in all).
const DISTINCT_FIRST_SCAN: usize = 64;

/// How many rows a blocking core must produce for the streaming tail that
/// follows it, when the tail bounds its output: a leading `skip k | limit n`
/// needs `k + n` rows. Stages that turn each row into exactly one row
/// (`select`, `derive`, `rename`, `drop`, …) may sit in between.
fn tail_row_limit(tail: &[PhysicalOperator]) -> Option<usize> {
    let mut offset = 0usize;
    for operator in tail {
        let properties = operator.execution_properties();
        if let PhysicalOperator::Skip { count } = operator {
            offset = offset.saturating_add(*count);
        } else if let Some(bound) = properties.stream_row_bound() {
            // An exact-count stage must still see one row too many to fail.
            let extra = usize::from(properties.exact_rows().is_some());
            return Some(offset.saturating_add(bound).saturating_add(extra));
        } else if !preserves_each_row(&properties) {
            return None;
        }
    }
    None
}

/// Whether a stage turns every input row into exactly one output row.
fn preserves_each_row(properties: &crate::query::ExecutionProperties<'_>) -> bool {
    matches!(properties.flow, crate::query::Flow::Streaming)
        && matches!(properties.cardinality, crate::query::CardinalityEffect::Preserve)
        && matches!(properties.scope, crate::query::Scope::Row)
        && !properties.writes()
}

/// Decomposition of a governed read plan: a streaming prefix, a first
/// blocking core with a bounded executor, its row-local streaming tail, then
/// the later segments, each a blocking sink and its row-local tail
/// ([`sinks`]).
struct GovernedShape<'a> {
    blocking_index: usize,
    core_end: usize,
    tail: &'a [PhysicalOperator],
    /// The later segments, without the terminal `count`.
    rest: &'a [PhysicalOperator],
    count_alias: Option<&'a str>,
    output_limit: Option<usize>,
}

fn governed_shape(operators: &[PhysicalOperator]) -> Option<GovernedShape<'_>> {
    let blocking_index = operators.iter().position(|operator| {
        matches!(
            operator.execution_properties().flow,
            crate::query::Flow::GovernedBlocking
        )
    })?;
    if !operators[..blocking_index].iter().all(|operator| {
        matches!(
            operator.execution_properties().flow,
            crate::query::Flow::Streaming
        )
    }) {
        return None;
    }
    // A pair the core runs at once, when it applies; its stages run one after
    // the other otherwise.
    let pair = matches!(
        &operators[blocking_index..],
        [PhysicalOperator::Group { .. }, PhysicalOperator::Sort { .. }, ..] | [PhysicalOperator::Sort { .. }, PhysicalOperator::Distinct { .. }, ..]
    );
    if pair {
        if let Some(shape) = governed_shape_with_core(operators, blocking_index, 2) {
            return Some(shape);
        }
    }
    governed_shape_with_core(operators, blocking_index, 1)
}

fn governed_shape_with_core(operators: &[PhysicalOperator], blocking_index: usize, core_len: usize) -> Option<GovernedShape<'_>> {
    let core_end = blocking_index + core_len;
    let mut after = &operators[core_end..];
    let count_alias = after.last().and_then(PhysicalOperator::count_alias);
    if count_alias.is_some() {
        after = &after[..after.len() - 1];
    }
    let (tail, rest) = after.split_at(after.iter().position(|operator| !is_row_operator(operator)).unwrap_or(after.len()));
    sinks::later_segments(rest)?;
    let output_limit = tail_row_limit(tail);
    let core = &operators[blocking_index..core_end];
    let supported = match core {
        [operator] => {
            matches!(operator.execution_properties().order, Order::Ordered(_))
                || operator.execution_properties().retained_rows().is_some()
                || matches!(
                    operator,
                    PhysicalOperator::Distinct { .. } | PhysicalOperator::Group { .. } | PhysicalOperator::Pivot { .. }
                )
                || matches!(operator, PhysicalOperator::Union { .. })
                || matches!(
                    operator,
                    PhysicalOperator::Lookup { pipeline, .. } if sinks::runs_lookup_pipeline(pipeline)
                )
        }
        [PhysicalOperator::Group { .. }, PhysicalOperator::Sort { .. }] => true,
        [PhysicalOperator::Sort { .. }, PhysicalOperator::Distinct { .. }] => output_limit.is_some(),
        _ => false,
    };
    supported.then_some(GovernedShape {
        blocking_index,
        core_end,
        tail,
        rest,
        count_alias,
        output_limit,
    })
}

/// Per-scan state of a chain of streaming row-local stages: the skip and
/// declared row-bound budgets they have consumed so far.
struct StreamingRowChain<'a> {
    operators: &'a [PhysicalOperator],
    /// Per operator: whether it reads the virtual `_id` field.
    needs_id: Vec<bool>,
    skip_remaining: Vec<Option<usize>>,
    limit_remaining: Vec<Option<usize>>,
    filtered: u64,
}

impl<'a> StreamingRowChain<'a> {
    fn new(operators: &'a [PhysicalOperator]) -> Self {
        Self {
            operators,
            needs_id: operators.iter().map(PhysicalOperator::reads_document_id).collect(),
            skip_remaining: operators
                .iter()
                .map(|operator| match operator {
                    PhysicalOperator::Skip { count } => Some(*count),
                    _ => None,
                })
                .collect(),
            limit_remaining: operators
                .iter()
                .map(|operator| operator.execution_properties().stream_row_bound())
                .collect(),
            filtered: 0,
        }
    }

    /// Whether a stage lets no row through, so the source need not be read.
    fn has_empty_bound(&self) -> bool {
        self.limit_remaining.contains(&Some(0))
    }
}

/// Hands one streamed row to the visitor, or only counts it under a terminal `count`.
fn emit_streamed_row( visitor: &mut dyn FnMut(StoredDocument) -> EngineResult<()>, count_only: bool, returned: &mut u64, row: ExecutionRow, ) -> Result<(), StorageError> {
    if !count_only {
        let output = StoredDocument::new(*row.id(), row.version(), row.shared_document())?;
        visitor(output).map_err(backend_storage_error)?;
    }
    *returned = returned.saturating_add(1);
    Ok(())
}

/// Error raised when a stage declaring an exact row count (`single`) sees
/// another number of rows.
fn exact_rows_error(operator: &PhysicalOperator, expected: usize, found: impl std::fmt::Display) -> ExecutionError {
    ExecutionError::evaluation(format!("{} expected exactly {expected} row(s), found {found}", operator.name()))
}

/// Fails when a stage declaring an exact row count saw fewer rows than required.
fn ensure_exact_rows(operators: &[PhysicalOperator], remaining: &[Option<usize>]) -> EngineResult<()> {
    for (operator, remaining) in operators.iter().zip(remaining) {
        if let (Some(expected), Some(remaining)) = (operator.execution_properties().exact_rows(), remaining) {
            if *remaining > 0 {
                return Err(EngineError::execution(exact_rows_error(operator, expected, expected - remaining)));
            }
        }
    }
    Ok(())
}

/// Result returned by engine operations.
pub type EngineResult<T> = std::result::Result<T, EngineError>;

/// High-level OG database engine.
#[derive(Clone)]
pub struct Engine {
    storage: Arc<dyn StorageEngine>,
    runtime: Arc<QueryRuntime>,
    planner: Planner,
    planner_cache: Arc<PlannerCache>,
    indexing: Arc<IndexingEngine>,
    memory_governor: MemoryGovernor,
    changes: Arc<changes::Changes>,
    pub(crate) results: Arc<results::Results>,
    /// Set on the engine a temporal or system-collection query runs on (its
    /// storage is already that view).
    bound: bool,
    /// Whether `_commits` holds the changes of every commit the history keeps ([`Self::commits_storage`]).
    commits_whole: Arc<std::sync::atomic::AtomicBool>,
    /// The field profiles of `collections.describe` ([`crate::describe`]).
    pub(crate) profiles: Arc<crate::describe::Profiles>,
}

impl Engine {
    /// Creates an engine with default logical and physical planner options.
    #[must_use]
    #[inline]
    pub fn new(storage: Arc<dyn StorageEngine>) -> Self {
        let memory_governor = MemoryGovernor::unlimited();
        storage.govern(&memory_governor);
        Self {
            storage,
            runtime: Arc::new(QueryRuntime::new()),
            planner: Planner::new(),
            planner_cache: Arc::new(PlannerCache::new_governed(
                128,
                DEFAULT_PLANNER_CACHE_BYTES,
                memory_governor.clone(),
            )),
            indexing: Arc::new(IndexingEngine::new()),
            results: Arc::new(results::Results::new(memory_governor.profile().result_cache_bytes, memory_governor.clone())),
            memory_governor,
            changes: Arc::new(changes::Changes::new()),
            bound: false,
            commits_whole: Arc::default(),
            profiles: Arc::default(),
        }
    }

    /// What changes when `collection` changes for `place` (`None`: for any
    /// Place), to tell whether rows computed from it still hold; `None` when
    /// the storage cannot tell.
    #[must_use]
    pub fn change_token(&self, collection: &str, place: Option<&str>) -> Option<serde_json::Value> {
        self.changes.token(self.storage.as_ref(), collection, place)
    }

    #[must_use]
    pub fn storage(&self) -> &dyn StorageEngine {
        self.storage.as_ref()
    }

    /// The engine a temporal plan (`on c as of …`, `on c history`) runs on:
    /// the same components over the temporal view of the storage. `None`
    /// for an ordinary plan. Only temporal queries pay for it.
    fn temporal_view(&self, physical: &PhysicalPlan) -> EngineResult<Option<Self>> { self.temporal_view_in(physical, None) }

    /// [`Self::temporal_view`] of a plan run in `run_scope`, whose fields the rows must keep to be told.
    pub(crate) fn temporal_view_in(&self, physical: &PhysicalPlan, run_scope: Option<&crate::query::DocumentScope>) -> EngineResult<Option<Self>> {
        if self.bound {
            return Ok(None);
        }
        let collection = physical.source.collection.as_str();
        // A source without its own reads at the point a Place is shown at (`context.asOf`), a system one now.
        let point = crate::storage::history::default_as_of().filter(|_| !collection.starts_with('_')).map(crate::storage::Temporal::AsOf);
        let Some(temporal) = physical.source.temporal().or(point.as_ref()) else { return Ok(None) };
        // The administration's collections tell their `history` (the audit); no system collection reads `as of`.
        if collection.starts_with('_') && !(matches!(temporal, crate::storage::Temporal::History { .. }) && crate::helpers::AUDITED_COLLECTIONS.contains(&collection)) {
            return Err(EngineError::execution(ExecutionError::unsupported_operator(
                "temporal-system-collection",
                "`as of` and `history` are not available on system collections (`history` is, on those of the administration)",
            )));
        }
        if !temporal_plan_writes_allowed(physical) {
            return Err(EngineError::execution(ExecutionError::unsupported_operator(
                "temporal-write",
                "an `as of` or `history` source is read-only (only a terminal `into` may write)",
            )));
        }
        // A Place read of `history`: its leading scope filter (it stays) told to the storage, which then leaves out
        // the versions of other Places before decoding them; and the fields of the documents the plan reads, the
        // others left undecoded (the history's own fields come from its events).
        let temporal = match temporal {
            crate::storage::Temporal::History { collection, .. } => {
                let scope = physical.operators().iter().map_while(|operator| match operator {
                    PhysicalOperator::Filter { predicate } => crate::query::scope_restriction(predicate),
                    _ => None,
                }).flatten().collect();
                // The scope fields are always kept: a scope may be applied to the rows outside the plan's operators.
                let fields = crate::query::source_field_demand(physical.operators(), physical.field_demand()).map(|demand| {
                    let mut names = vec![crate::helpers::PLACE_SCOPE_FIELD.to_owned(), crate::helpers::APP_INSTANCE_SCOPE_FIELD.to_owned()];
                    // A filter of the scope is keyed `<field>` or `<collection>:<field>`.
                    names.extend(run_scope.iter().flat_map(|scope| scope.filters.iter()).map(|(key, _)| key.rsplit(':').next().unwrap_or(key).to_owned()));
                    for name in demand.iter().map(|path| path.first()).filter(|name| *name != "_id") {
                        if !names.iter().any(|known| known == name) { names.push(name.to_owned()); }
                    }
                    names
                });
                crate::storage::Temporal::History { collection: collection.clone(), scope, fields }
            }
            other => other.clone(),
        };
        Ok(Some(self.view(Arc::new(crate::storage::history::TemporalStorage::new(Arc::clone(&self.storage), temporal)))))
    }

    /// Notes that `physical` ran, for the index advice, unless it read the groups of a `group` ([`grouped`]).
    fn observe(&self, physical: &PhysicalPlan, statistics: ExecutionStatistics, started: Instant) {
        if physical.source.collection.as_str() != grouped::GROUPS {
            self.indexing.observe(QueryObservation::from_execution(physical, statistics, started.elapsed()));
        }
    }

    /// The same components over `storage`.
    fn view(&self, storage: Arc<dyn StorageEngine>) -> Self {
        Self {
            storage,
            runtime: Arc::clone(&self.runtime),
            planner: self.planner.clone(),
            planner_cache: Arc::clone(&self.planner_cache),
            indexing: Arc::clone(&self.indexing),
            memory_governor: self.memory_governor.clone(),
            changes: Arc::clone(&self.changes),
            results: Arc::clone(&self.results),
            bound: true,
            commits_whole: Arc::clone(&self.commits_whole),
            profiles: Arc::clone(&self.profiles),
        }
    }

    /// Plans a normalized pipeline.
    pub fn plan(&self, pipeline: &PlannerPipeline) -> EngineResult<PlannedQuery> {
        let planned = self.planner.plan(pipeline).map(PlannedQuery::new).map_err(EngineError::planning)?;
        self.resolve_with_facts(planned)
    }

    /// Plans and executes a normalized query pipeline.
    pub fn execute(&self, pipeline: &PlannerPipeline) -> EngineResult<QueryOutput> {
        let planned = self.plan(pipeline)?;
        let output = self.execute_physical(planned.physical())?;
        Ok(QueryOutput { planned, output })
    }

    /// The plan made from the storage's facts: [`Self::resolve_compact_group`],
    /// then [`Self::resolve_dependent_keys`] and [`Self::resolve_distinct_group`].
    fn resolve_with_facts(&self, planned: PlannedQuery) -> EngineResult<PlannedQuery> {
        let planned = self.resolve_compact_group(planned)?;
        let planned = self.resolve_dependent_keys(planned)?;
        self.resolve_distinct_group(planned)
    }

    /// `distinct a, b | group …` runs as `group | by a, b | end | group …`, whose groups the next `group`
    /// reads as a collection, column by column, spilled or not ([`grouped`]): when only filters come before,
    /// `a, b` are top-level fields present in every document by the storage's facts, and the next `group`
    /// reads nothing else. It then sees the same rows (a group's added `count` apart, which it does not read),
    /// in the same order; a missing field would read `null` after the `group`, which `distinct` leaves missing.
    fn resolve_distinct_group(&self, planned: PlannedQuery) -> EngineResult<PlannedQuery> {
        let physical = planned.physical();
        let operators = physical.operators();
        let Some(at) = operators.iter().position(|operator| matches!(operator, PhysicalOperator::Distinct { .. })) else { return Ok(planned) };
        let (PhysicalOperator::Distinct { fields }, Some(PhysicalOperator::Group { keys: next, auto: false })) = (&operators[at], operators.get(at + 1)) else { return Ok(planned) };
        let collection = &physical.source.collection;
        if fields.is_empty() || fields.iter().any(|field| field.len() != 1 || field.first() == "_id") || !operators[..at].iter().all(|operator| matches!(operator, PhysicalOperator::Filter { .. })) || self.is_virtual(collection) || collection.as_str().starts_with('_') {
            return Ok(planned);
        }
        let (_, required) = crate::query::group_field_layout(next).map_err(EngineError::execution)?;
        if required.iter().any(|field| !fields.contains(field)) {
            return Ok(planned);
        }
        let read = self.storage.read().map_err(storage_engine_error)?;
        let Some(facts) = read.field_facts(collection).map_err(storage_engine_error)? else { return Ok(planned) };
        if fields.iter().any(|field| facts.kinds_when_always_present(field.first()).is_none()) {
            return Ok(planned);
        }
        drop(read);
        let mut rewritten = operators[..at].to_vec();
        rewritten.push(PhysicalOperator::group(fields.to_vec()).map_err(|error| EngineError::execution(ExecutionError::evaluation(error.to_string())))?);
        rewritten.extend_from_slice(&operators[at + 1..]);
        Ok(physical.with_operators(rewritten).map_or(planned, PlannedQuery::new))
    }

    /// `group | by x, f(x) as y …` (the planner derives `f(x)` into a hidden
    /// key field first): grouped by the other keys, then `derive y = f(x)`
    /// right after, when `f` reads only plain keys before `y` (or none: a
    /// constant, while another key is left), each present
    /// in every document by the storage's facts, and changes between calls
    /// in nothing (`now()`). A function of the keys before it adds no group
    /// and moves none in key order; on fields always present it reads per
    /// group the value it reads per row (a missing key would read `null`).
    fn resolve_dependent_keys(&self, planned: PlannedQuery) -> EngineResult<PlannedQuery> {
        let physical = planned.physical();
        let operators = physical.operators();
        let Some(at) = (1..operators.len()).find(|at| matches!(operators[*at], PhysicalOperator::Group { auto: false, .. }) && matches!(operators[at - 1], PhysicalOperator::Custom { stage: Some(crate::query::Stage::Derive), .. })) else { return Ok(planned) };
        let (PhysicalOperator::Custom { arguments, .. }, PhysicalOperator::Group { keys, .. }) = (&operators[at - 1], &operators[at]) else { return Ok(planned) };
        let collection = &physical.source.collection;
        let Ok(assignments) = crate::query::split_derive_assignments(arguments) else { return Ok(planned) };
        let assignments = assignments.into_iter().map(|(target, text)| Some((target.trim().to_owned(), text.trim().to_owned(), crate::query::parse_expression(text.trim()).ok()?))).collect::<Option<Vec<_>>>();
        let Some(assignments) = assignments.filter(|_| !self.is_virtual(collection) && !collection.as_str().starts_with('_')) else { return Ok(planned) };
        let target = |name: &str| assignments.iter().position(|(target, _, _)| target == name);
        let read = self.storage.read().map_err(storage_engine_error)?;
        let Some(facts) = read.field_facts(collection).map_err(storage_engine_error)? else { return Ok(planned) };
        drop(read);
        let (mut plain, mut kept, mut moved, mut post, mut kept_keys) = (Vec::<String>::new(), Vec::new(), Vec::new(), Vec::new(), 0);
        for field in keys.iter() {
            let Some((source, output)) = crate::query::group_key_item(field) else { kept.push(field.clone()); continue };
            let (source, output) = (source.to_string(), output.to_string());
            if source == output && !source.contains('.') && target(&source).is_none() {
                plain.push(source);
            } else if let Some(at) = target(&source).filter(|_| !output.contains('.')) {
                let (_, text, expression) = &assignments[at];
                let mut reads = Vec::new();
                expression.for_each_field(&mut |field| reads.push(field.to_string()));
                // A constant (`by 1 as one, URL`) is a function of no key: one value for every group.
                if reads.iter().all(|read| plain.contains(read) && facts.kinds_when_always_present(read).is_some()) && !volatile(expression) {
                    post.push(format!("{output} = {text}"));
                    moved.push(at);
                    continue;
                }
            }
            kept.push(field.clone());
            kept_keys += 1;
        }
        // Some key is left to group by: without one, the group of no rows would make a row.
        if kept_keys == 0 {
            return Ok(planned);
        }
        // A moved field read by nothing else: no other assignment, no measure.
        let reads_moved = |expression: &crate::query::Expression| { let mut found = false; expression.for_each_field(&mut |field| found |= moved.iter().any(|at| assignments[*at].0 == field.to_string())); found };
        let (_, required) = crate::query::group_field_layout(&kept).map_err(EngineError::execution)?;
        if post.is_empty() || assignments.iter().enumerate().any(|(at, (_, _, expression))| !moved.contains(&at) && reads_moved(expression)) || required.iter().any(|field| moved.iter().any(|at| assignments[*at].0 == field.to_string())) {
            return Ok(planned);
        }
        let derive = |text: String| PhysicalOperator::custom(crate::query::StageName::parse("derive").expect("a stage name"), text);
        let left = assignments.iter().enumerate().filter(|(at, _)| !moved.contains(at)).map(|(_, (target, text, _))| format!("{target} = {text}")).collect::<Vec<_>>();
        let mut rewritten = operators[..at - 1].to_vec();
        if !left.is_empty() {
            rewritten.push(derive(left.join(", ")).map_err(|error| EngineError::execution(ExecutionError::evaluation(error.to_string())))?);
        }
        rewritten.push(PhysicalOperator::group(kept).map_err(|error| EngineError::execution(ExecutionError::evaluation(error.to_string())))?);
        // The keys moved are computed after the `sort`, `skip` and `limit` right after the group when the sort
        // reads none of them: the group then keeps only its best rows ([`Self::try_batch_group`]'s bounded sort),
        // and each row kept gets the values it got before.
        let rest = &operators[at + 1..];
        let window = rest.iter().take_while(|operator| match operator {
            PhysicalOperator::Sort { keys } => keys.iter().all(|key| post.iter().all(|assignment| assignment.split(" = ").next() != Some(key.field.first()))),
            PhysicalOperator::Skip { .. } | PhysicalOperator::Limit { .. } => true,
            _ => false,
        }).count();
        let window = if rest[..window].iter().any(|operator| matches!(operator, PhysicalOperator::Limit { .. })) { window } else { 0 };
        rewritten.extend_from_slice(&rest[..window]);
        rewritten.push(derive(post.join(", ")).map_err(|error| EngineError::execution(ExecutionError::evaluation(error.to_string())))?);
        rewritten.extend_from_slice(&rest[window..]);
        Ok(physical.with_operators(rewritten).map_or(planned, PlannedQuery::new))
    }

    /// Decides the items of a compact `group` after the first: summed when
    /// every value they take is a number, a key otherwise
    /// ([`PhysicalOperator::Group`]'s `auto`), from the kinds of the source
    /// fields (the storage's facts, or a scan when it keeps none) through
    /// the stages before it. Left as written (the last item summed) when a
    /// kind cannot be known: a stage other than `where`, `limit`, `skip`,
    /// `sort` or `derive` before it, a nested field, a function of unknown
    /// result.
    fn resolve_compact_group(&self, planned: PlannedQuery) -> EngineResult<PlannedQuery> {
        let physical = planned.physical();
        let Some(at) = physical.operators().iter().position(|operator| matches!(operator, PhysicalOperator::Group { auto: true, .. })) else { return Ok(planned) };
        let collection = &physical.source.collection;
        if self.is_virtual(collection) || collection.as_str().starts_with('_') {
            return Ok(planned);
        }
        let read = self.storage.read().map_err(storage_engine_error)?;
        let numbers = match read.field_facts(collection).map_err(storage_engine_error)? {
            Some(facts) => facts.number_fields(),
            None => {
                let mut kinds = HashMap::<String, (bool, bool)>::new();
                read.scan_each(collection, ScanOptions::default(), &mut |stored| {
                    for (name, value) in stored.document().iter() {
                        let (number, other) = kinds.entry(name.to_string()).or_default();
                        *number |= value.as_number().is_some();
                        *other |= !value.is_null() && value.as_number().is_none();
                    }
                    Ok(true)
                }).map_err(storage_engine_error)?;
                kinds.into_iter().filter(|(_, (number, other))| *number && !other).map(|(name, _)| name).collect()
            }
        };
        drop(read);
        Ok(resolve_group_items(physical, at, &numbers).map_or(planned, PlannedQuery::new))
    }

    /// The rows of a collection scan that the leading filters `gate` keep,
    /// run on batches over a block scan that leaves out the row groups
    /// they drop, as (identifier, version) in scan direction order, with the
    /// rows read. `None` when that cannot give exactly the rows and errors
    /// of the filters run row by row in that order: the storage reads no
    /// blocks, the filters do not run on batches, a filter fails on some row
    /// (the ordered scan raises it, or stops before it), or more rows pass
    /// than are kept in memory.
    fn gate_on_batches( &self, read: &dyn StorageRead, physical: &PhysicalPlan, options: ScanOptions, gate: &ProjectedValuePipeline, filters: &[PhysicalOperator], ) -> EngineResult<Option<(u64, Vec<(DocumentId, DocumentVersion)>)>> {
        const MAX_KEPT: usize = 1 << 20;
        if !read.supports_projected_blocks() {
            return Ok(None);
        }
        let Some(mut program) = crate::query::BatchProgram::compile(filters, &gate.layout.expression_fields, &[]) else {
            return Ok(None);
        };
        // Batches give only their selected rows' locators.
        program.read_outputs(&[]);
        let program = Arc::new(program);
        // The rows kept of the scan's `parts` (all without); `None` when abandoned.
        let gated = |read: &dyn StorageRead, parts: Option<&ScanParts<'_>>| -> EngineResult<Option<(u64, Vec<(DocumentId, DocumentVersion)>)>> {
            let (kept, abandoned) = (std::cell::RefCell::new(Vec::new()), std::cell::Cell::new(false));
            let scanned = scan_batched(
                read,
                &physical.source.collection,
                reusable_projected_scan_options(options, physical, gate),
                &gate.layout.storage_fields,
                &program,
                crate::query::GroupPruning::new(filters, &gate.layout.storage_fields).as_ref(),
                None,
                &mut |runner| {
                    let mut kept = kept.borrow_mut();
                    kept.extend(runner.selection.iter().map(|row| runner.id(*row as usize)));
                    if kept.len() > MAX_KEPT {
                        abandoned.set(true);
                        return Ok(false);
                    }
                    Ok(true)
                },
                &mut |id, version, values| {
                    match gate.accepts_with(values, |expression, resolver| self.runtime.evaluate_resolved_predicate(expression, resolver)) {
                        Ok(true) => kept.borrow_mut().push((id, version)),
                        Ok(false) => {}
                        Err(_) => {
                            abandoned.set(true);
                            return Ok(false);
                        }
                    }
                    Ok(kept.borrow().len() <= MAX_KEPT || { abandoned.set(true); false })
                }, parts, false
            )
            .map_err(storage_engine_error)?;
            Ok((!abandoned.get()).then(|| (scanned, kept.into_inner())))
        };
        // The kept rows are put in identifier order below: the workers of a parallel scan each keep those of
        // the parts they read; the rows of the row groups they prune count as read, as one scan counts them.
        let collection = &physical.source.collection;
        let shared = (scan_threads() > 1).then(|| read.shared()).flatten();
        let made = match shared.as_ref().map(|shared| (shared, scan_threads().min(shared.scan_parts(collection)))).filter(|(_, workers)| *workers > 1) {
            Some((shared, workers)) => match on_parts(shared.as_ref(), collection, workers, &|_, parts| gated(parts.read, Some(parts)))? {
                Some(workers) => {
                    let scanned = workers.iter().map(|(scanned, _)| *scanned).sum::<u64>().max(shared.count(collection).map_err(storage_engine_error)?);
                    let kept = workers.into_iter().flat_map(|(_, kept)| kept).collect::<Vec<_>>();
                    (kept.len() <= MAX_KEPT).then_some((scanned, kept))
                }
                None => None,
            },
            None => gated(read, None)?,
        };
        let Some((scanned, mut kept)) = made else { return Ok(None) };
        kept.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        if options.direction() == crate::storage::ScanDirection::Reverse {
            kept.reverse();
        }
        Ok(Some((scanned, kept)))
    }

    /// Plans a read restricted to a Place (and an App instance): every
    /// source it reads keeps only the rows of that scope
    /// ([`crate::query::scoped_read_plan`]). `None` for a plan that writes.
    /// Never cached: the plan cache is keyed by request text alone.
    pub fn plan_scoped(&self, pipeline: &PlannerPipeline, scope: &crate::query::DocumentScope) -> EngineResult<Option<PlannedQuery>> {
        let planned = self.plan(pipeline)?;
        Ok(scope.read_plan(planned.physical(), false).map(PlannedQuery::new))
    }

    /// Plans with a bounded cache keyed by normalized request text.
    /// The cache keeps plans before [`Self::resolve_compact_group`]: the
    /// kinds it reads change with the data.
    pub fn plan_cached(&self, key: &str, pipeline: &PlannerPipeline) -> EngineResult<PlannedQuery> {
        let planned = match self.planner_cache.get(key) {
            Some(planned) => planned,
            None => {
                let planned = self.planner.plan(pipeline).map(PlannedQuery::new).map_err(EngineError::planning)?;
                self.planner_cache.insert(key.to_owned(), planned.clone());
                planned
            }
        };
        self.resolve_with_facts(planned)
    }

    /// Plans a pipeline without running it and describes the plan: source
    /// access, the executor the memory contract selects, and each operator.
    pub fn explain(&self, pipeline: &PlannerPipeline) -> EngineResult<Document> {
        let planned = self.plan(pipeline)?;
        let physical = planned.physical();
        let executor = if physical.is_write() {
            "transactional"
        } else if physical.is_memory_streaming() {
            "streaming"
        } else if self.supports_governed_blocking_streaming(physical) {
            "governed_blocking"
        } else {
            "rejected"
        };
        let access = match physical.source.access {
            crate::query::PhysicalAccess::PrimaryKeyLookup { .. } => "primary_key_lookup",
            _ => "collection_scan",
        };
        let operators = physical.operators().iter().map(|operator| {
            Value::object(Document::from_fields([
                ("stage", Value::string(operator.name())),
                ("detail", Value::string(describe_operator(operator))),
            ]))
        });
        let mut document = Document::new();
        document.insert("collection", Value::string(physical.source.collection.as_str()));
        document.insert("access", Value::string(access));
        document.insert("read_only", Value::bool(!physical.is_write()));
        document.insert("mode", Value::string(physical.memory_mode.as_str()));
        document.insert("executor", Value::string(executor));
        document.insert("operators", Value::array(operators));
        Ok(document)
    }

    /// Returns the shared memory governor.
    #[must_use]
    pub const fn memory_governor(&self) -> &MemoryGovernor {
        &self.memory_governor
    }

    /// Replaces the governor used by this engine and its planner cache.
    ///
    /// Existing cached plans are intentionally discarded so every live cache
    /// reservation belongs to the newly configured governor.
    #[must_use]
    pub fn with_memory_governor(mut self, governor: MemoryGovernor) -> Self {
        let planner_cache_bytes = governor.profile().planner_cache_bytes;
        self.planner_cache = Arc::new(PlannerCache::new_governed(128, planner_cache_bytes, governor.clone()));
        self.results = Arc::new(results::Results::new(governor.profile().result_cache_bytes, governor.clone()));
        self.storage.govern(&governor);
        self.memory_governor = governor;
        self
    }

    /// Keeps no rows of repeated reads (`OGD_RESULT_CACHE=off`, for A/B).
    #[must_use]
    pub fn without_result_cache(mut self) -> Self {
        self.results = Arc::new(results::Results::new(0, self.memory_governor.clone()));
        self
    }

    /// Streams a read-only pipeline without materializing all rows.
    ///
    /// Returns `Ok(None)` when the physical plan contains an operator that
    /// requires set-level materialization or performs writes.
    pub fn stream_read_pipeline( &self, physical: &PhysicalPlan, visitor: &mut dyn FnMut(StoredDocument) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        if let Some(view) = self.temporal_view(physical)? {
            return view.stream_read_pipeline(physical, visitor);
        }
        if self.is_virtual(&physical.source.collection) || !physical.is_memory_streaming() {
            return Ok(None);
        }

        let started = Instant::now();
        let read = self.storage.read().map_err(storage_engine_error)?;
        let count_alias = physical
            .operators()
            .last()
            .and_then(PhysicalOperator::count_alias);
        let data_operator_len = physical
            .operators()
            .len()
            .saturating_sub(usize::from(count_alias.is_some()));

        if let Some(alias) = count_alias.filter(|_| data_operator_len == 0) {
            let count = read
                .count(&physical.source.collection)
                .map_err(storage_engine_error)?;
            emit_streaming_count(visitor, alias, count)?;
            let statistics =
                ExecutionStatistics::streamed_pipeline(0, 0, 1, ExecutionStrategy::DirectCount);
            self.observe(physical, statistics, started);
            return Ok(Some(statistics));
        }

        // Standard ProjectedValues terminal count. Any compatible prefix
        // (currently Filter/Select) stays on physical values and only
        // cardinality reaches the terminal consumer.
        if let (Some(alias), crate::query::PhysicalAccess::CollectionScan { options }) =
            (count_alias, &physical.source.access)
        {
            if data_operator_len > 0 {
                let value_pipeline = ProjectedValuePipeline::compile(&physical.operators()[..data_operator_len], std::iter::empty::<crate::query::ExpressionFieldPath>())
                    .map_err(EngineError::execution)?;
                // A count reads no output: a field only tested against "" is not loaded ([`crate::query::BatchProgram::decided_field`]).
                let batch = value_pipeline.as_ref().and_then(|value_pipeline| crate::query::BatchProgram::compile(&physical.operators()[..data_operator_len], &value_pipeline.layout.expression_fields, &[]).map(|mut program| { program.read_outputs(&[]); (value_pipeline, Arc::new(program)) }));
                if let Some((value_pipeline, program)) = batch {
                    // The rows kept and read of the scan's parts (all without).
                    let count = |read: &dyn StorageRead, parts: Option<&ScanParts<'_>>| -> EngineResult<(u64, u64)> {
                        let counted = std::cell::Cell::new(0u64);
                        let projected_scanned = scan_batched(
                            read,
                            &physical.source.collection,
                            reusable_projected_scan_options(*options, physical, value_pipeline).without_locators(),
                            &value_pipeline.layout.storage_fields,
                            &program,
                            crate::query::GroupPruning::new(&physical.operators()[..data_operator_len], &value_pipeline.layout.storage_fields).as_ref(),
                            None,
                            &mut |runner| {
                                counted.set(counted.get() + runner.selection.len() as u64);
                                Ok(true)
                            },
                            &mut |_, _, values| {
                                let accepted = value_pipeline
                                    .accepts_with(values, |expression, resolver| self.runtime.evaluate_resolved_predicate(expression, resolver))
                                    .map_err(backend_storage_error)?;
                                counted.set(counted.get() + u64::from(accepted));
                                Ok(true)
                            }, parts, false
                        )
                        .map_err(storage_engine_error)?;
                        Ok((counted.get(), projected_scanned))
                    };
                    // Counts add up over the workers of a parallel scan; the rows of the row groups they prune
                    // count as read, as one scan counts them.
                    let collection = &physical.source.collection;
                    let shared = (scan_threads() > 1 && options.limit().is_none()).then(|| read.shared()).flatten();
                    let parallel = match shared.as_ref().map(|shared| (shared, scan_threads().min(shared.scan_parts(collection)))).filter(|(_, workers)| *workers > 1) {
                        Some((shared, workers)) => on_parts(shared.as_ref(), collection, workers, &|_, parts| count(parts.read, Some(parts)).map(Some))?
                            .map(|workers| workers.into_iter().fold((0, 0), |(counted, scanned), worker| (counted + worker.0, scanned + worker.1)))
                            .map(|(counted, scanned)| shared.count(collection).map(|rows| (counted, scanned.max(rows)))).transpose().map_err(storage_engine_error)?,
                        None => None,
                    };
                    let (projected_count, projected_scanned) = match parallel { Some(counted) => counted, None => count(read.as_ref(), None)? };
                    let projected_filtered = projected_scanned.saturating_sub(projected_count);
                    emit_streaming_count(visitor, alias, projected_count)?;
                    let statistics = ExecutionStatistics::streamed_with_strategies(
                        projected_scanned,
                        projected_filtered,
                        1,
                        ExecutionStrategies::default()
                            .with(ExecutionStrategy::CollectionScan)
                            .with(ExecutionStrategy::StreamingCount),
                    );
                    self.observe(physical, statistics, started);
                    return Ok(Some(statistics));
                }
            }
        }

        let mut scanned = 0_u64;
        let mut filtered = 0_u64;
        // Rows handed to the visitor, or only counted under a terminal `count`.
        let mut returned = 0_u64;
        let count_only = count_alias.is_some();
        let mut partial_used = false;
        let mut chain = StreamingRowChain::new(&physical.operators()[..data_operator_len]);

        if chain.has_empty_bound() {
            let strategy = match physical.source.access {
                crate::query::PhysicalAccess::CollectionScan { .. } => {
                    ExecutionStrategy::CollectionScan
                }
                crate::query::PhysicalAccess::PrimaryKeyLookup { .. } => {
                    ExecutionStrategy::PrimaryKeyLookup
                }
            };
            let statistics = if let Some(alias) = count_alias {
                emit_streaming_count(visitor, alias, 0)?;
                ExecutionStatistics::streamed_with_strategies(
                    0,
                    0,
                    1,
                    ExecutionStrategies::default()
                        .with(strategy)
                        .with(ExecutionStrategy::StreamingCount),
                )
            } else {
                ExecutionStatistics::streamed_pipeline(0, 0, 0, strategy)
            };
            self.observe(physical, statistics, started);
            return Ok(Some(statistics));
        }

        let strategy = match physical.source.access {
            crate::query::PhysicalAccess::CollectionScan { options } => {
                // Push a simple terminal LIMIT into the storage scan. This is
                // semantically safe because there is no filter/skip/cardinality
                // changing operator before it, and it lets storage use its
                // sequential short-scan path instead of materializing/sorting a
                // multi-million-entry lazy primary index just to return N rows.
                let requested_window = match physical.operators().get(..data_operator_len) {
                    Some([PhysicalOperator::Limit { count }]) => Some(*count),
                    Some(
                        [PhysicalOperator::Skip { count: skip }, PhysicalOperator::Limit { count: limit }],
                    ) => {
                        let skip = *skip;
                        let limit = *limit;
                        Some(skip.saturating_add(limit))
                    }
                    _ => None,
                };
                let storage_options =
                    requested_window.map_or(options, |requested| match options.limit() {
                        Some(existing) => options.with_limit(existing.min(requested)),
                        None => options.with_limit(requested),
                    });

                // Standard projected-value streaming path for pipelines made only
                // of Filter/Select stages and ending in Select. Native storage can read
                // the required top-level values directly from physical records,
                // evaluate filters without materializing full documents, and build
                // the selected output from those slots. Unsupported shapes keep
                // the established full-document streaming fallback below.
                let data_operators = &physical.operators()[..data_operator_len];
                // A `skip`/`limit` after the last filter counts the rows the
                // filters keep, which selects do not change: the projected
                // scan below drops the first `skip` of them and stops after
                // `limit`, when the storage gives its blocks in identifier
                // order, the order of the scan it stands for. Under a terminal `count` the rows are counted, not
                // built: `first | count` probes a Place's rows by the groups the scan prunes (7 s to 3 ms).
                let window = projected_window(data_operators).filter(|_| read.projected_blocks_in_order(&physical.source.collection));
                let mut windowed = window.map(|_| data_operators.iter().filter(|operator| !matches!(operator, PhysicalOperator::Skip { .. } | PhysicalOperator::Limit { .. })).cloned().collect::<Vec<_>>());
                // Whole rows are the selection of every top-level field the storage knows; a count selects none.
                if let Some(operators) = windowed.as_mut().filter(|operators| !operators.iter().any(|operator| matches!(operator, PhysicalOperator::Select { .. }))) {
                    let fields = if count_only { Vec::new() } else { read.top_level_fields(&physical.source.collection).map_err(storage_engine_error)?.unwrap_or_default() };
                    match fields.iter().filter(|name| name.as_str() != "_id").map(|name| crate::query::ExpressionFieldPath::new([name.as_str()])).collect::<Result<Vec<_>, _>>() {
                        Ok(fields) if !fields.is_empty() || count_only => operators.push(PhysicalOperator::Select { fields: fields.into() }),
                        _ => windowed = None,
                    }
                }
                let projected_operators = windowed.as_deref().unwrap_or(data_operators);
                let (window_skip, window_limit) = window.unwrap_or((0, u64::MAX));
                let terminal_select =
                    projected_operators
                        .iter()
                        .rev()
                        .find_map(|operator| match operator {
                            PhysicalOperator::Select { fields } => Some(fields),
                            _ => None,
                        });
                let projected_streaming_compatible = terminal_select.is_some()
                    && projected_operators.iter().all(|operator| {
                        matches!(
                            operator,
                            PhysicalOperator::Filter { .. } | PhysicalOperator::Select { .. }
                        )
                    });

                if projected_streaming_compatible
                    && read.support(StorageReadCapability::ProjectedValuesGatedUnordered)
                        == crate::storage::StorageSupport::Native
                {
                    let selected_fields = terminal_select.expect("checked projected select");
                    if let Some(value_pipeline) = ProjectedValuePipeline::compile(
                        projected_operators,
                        selected_fields.iter().cloned(),
                    )
                    .map_err(EngineError::execution)?
                    {
                        let selected_slots = value_pipeline
                            .layout
                            .slots(selected_fields)
                            .map_err(EngineError::execution)?;
                        let select = |values: &[Option<Value>]| selected_document(selected_fields, &selected_slots, values);
                        // Filters and selects on batches, read by blocks in the
                        // same storage order; a batch that fails is replayed
                        // row by row, so a failure surfaces on the same row.
                        // The selects only pick fields from the source values.
                        if let Some(batch) = crate::query::BatchProgram::compile(projected_operators, &value_pipeline.layout.expression_fields, &[]) {
                            let batch = Arc::new(batch);
                            let mut values = Vec::new();
                            let (returned_cell, filtered_cell) = (std::cell::Cell::new(0u64), std::cell::Cell::new(0u64));
                            let visitor_cell = std::cell::RefCell::new(&mut *visitor);
                            let kept_cell = std::cell::Cell::new(0u64);
                            let mut emit = |id: DocumentId, version: DocumentVersion, document: Document| -> Result<bool, StorageError> {
                                let kept = kept_cell.get();
                                if kept >= window_skip.saturating_add(window_limit) {
                                    return Ok(false);
                                }
                                kept_cell.set(kept + 1);
                                if kept >= window_skip {
                                    if !count_only {
                                        (visitor_cell.borrow_mut())(StoredDocument::new(id, version, Arc::new(document))?).map_err(backend_storage_error)?;
                                    }
                                    returned_cell.set(returned_cell.get() + 1);
                                }
                                Ok(kept + 1 < window_skip.saturating_add(window_limit))
                            };
                            let emit = std::cell::RefCell::new(&mut emit);
                            // The statistics of the scan, the count of its rows given under a terminal `count`.
                            let finish = |scanned: u64, filtered: u64, returned: u64| -> EngineResult<ExecutionStatistics> {
                                let Some(alias) = count_alias else { return Ok(ExecutionStatistics::streamed_pipeline(scanned, filtered, returned, ExecutionStrategy::CollectionScan)) };
                                emit_streaming_count(&mut **visitor_cell.borrow_mut(), alias, returned)?;
                                Ok(ExecutionStatistics::streamed_with_strategies(scanned, filtered, 1, ExecutionStrategies::default().with(ExecutionStrategy::CollectionScan).with(ExecutionStrategy::StreamingCount)))
                            };
                            // Unwindowed, on the workers of a parallel scan: each part's rows kept, then handed on
                            // in part order, the order of one scan; `None` (one scan then) past MAX_BUFFERED rows or
                            // on a row a filter fails, which one scan raises in its order.
                            const MAX_BUFFERED: usize = 1 << 18;
                            let collection = &physical.source.collection;
                            let shared = (window.is_none() && scan_threads() > 1).then(|| read.shared()).flatten();
                            let buffered = std::sync::atomic::AtomicUsize::new(0);
                            let part_rows = |parts: &ScanParts<'_>| -> EngineResult<Option<(u64, u64, Vec<(DocumentId, DocumentVersion, Document)>)>> {
                                let (rows, filtered, abandoned) = (std::cell::RefCell::new(Vec::new()), std::cell::Cell::new(0u64), std::cell::Cell::new(false));
                                let keep = |id: DocumentId, version: DocumentVersion, document: Document| {
                                    rows.borrow_mut().push((id, version, document));
                                    let full = buffered.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= MAX_BUFFERED;
                                    abandoned.set(full);
                                    !full
                                };
                                let mut values = Vec::new();
                                let scanned = scan_batched(
                                    parts.read,
                                    collection,
                                    reusable_projected_scan_options(storage_options, physical, &value_pipeline),
                                    &value_pipeline.layout.storage_fields,
                                    &batch,
                                    crate::query::GroupPruning::new(projected_operators, &value_pipeline.layout.storage_fields).as_ref(),
                                    None,
                                    &mut |runner| {
                                        filtered.set(filtered.get() + runner.dropped() as u64);
                                        for &row in &runner.selection {
                                            let (id, version) = runner.id(row as usize);
                                            runner.source_values(row as usize, &mut values);
                                            if !keep(id, version, select(&values)) {
                                                return Ok(false);
                                            }
                                        }
                                        Ok(true)
                                    },
                                    &mut |id, version, values| match value_pipeline.accepts_with(values, |expression, resolver| self.runtime.evaluate_resolved_predicate(expression, resolver)) {
                                        Ok(true) => Ok(keep(id, version, select(values))),
                                        Ok(false) => { filtered.set(filtered.get() + 1); Ok(true) }
                                        Err(_) => { abandoned.set(true); Ok(false) }
                                    }, Some(parts), false
                                )
                                .map_err(storage_engine_error)?;
                                Ok((!abandoned.get()).then(|| (scanned, filtered.get(), rows.into_inner())))
                            };
                            let ordered = match shared.as_ref().map(|shared| (shared, scan_threads().min(shared.scan_parts(collection)))).filter(|(_, workers)| *workers > 1) {
                                Some((shared, workers)) => on_parts_in_order(shared.as_ref(), collection, workers, &part_rows)?.map(|parts| (shared.count(collection), parts)),
                                None => None,
                            };
                            if let Some((count, parts)) = ordered {
                                let mut read_rows = 0;
                                for (part_scanned, part_filtered, rows) in parts {
                                    (read_rows, filtered) = (read_rows + part_scanned, filtered + part_filtered);
                                    for (id, version, document) in rows {
                                        (emit.borrow_mut())(id, version, document).map_err(storage_engine_error)?;
                                    }
                                }
                                scanned = read_rows.max(count.map_err(storage_engine_error)?);
                                let statistics = finish(scanned, filtered, returned_cell.get())?;
                                self.observe(physical, statistics, started);
                                return Ok(Some(statistics));
                            }
                            scanned = scan_batched(
                                read.as_ref(),
                                &physical.source.collection,
                                reusable_projected_scan_options(storage_options, physical, &value_pipeline),
                                &value_pipeline.layout.storage_fields,
                                &batch,
                                crate::query::GroupPruning::new(projected_operators, &value_pipeline.layout.storage_fields).as_ref(),
                                None,
                                &mut |runner| {
                                    filtered_cell.set(filtered_cell.get() + runner.dropped() as u64);
                                    for &row in &runner.selection {
                                        let (id, version) = runner.id(row as usize);
                                        runner.source_values(row as usize, &mut values);
                                        if !(emit.borrow_mut())(id, version, select(&values))? {
                                            return Ok(false);
                                        }
                                    }
                                    Ok(true)
                                },
                                &mut |id, version, values| {
                                    let accepted = value_pipeline
                                        .accepts_with(values, |expression, resolver| self.runtime.evaluate_resolved_predicate(expression, resolver))
                                        .map_err(backend_storage_error)?;
                                    if !accepted {
                                        filtered_cell.set(filtered_cell.get() + 1);
                                        return Ok(true);
                                    }
                                    (emit.borrow_mut())(id, version, select(values))
                                }, None, window_limit != u64::MAX
                            )
                            .map_err(storage_engine_error)?;
                            (filtered, returned) = (filtered_cell.get(), returned_cell.get());
                            let statistics = finish(scanned, filtered, returned)?;
                            self.observe(physical, statistics, started);
                            return Ok(Some(statistics));
                        }
                    }
                }

                let leading_filter_len = data_operators
                    .iter()
                    .take_while(|operator| matches!(operator, PhysicalOperator::Filter { .. }))
                    .count();
                // Partial documents: when the consumer's field demand is known
                // (a terminal `count`, or an order-free blocking consumer), decode
                // only the fields the stages read, and evaluate the leading
                // filters on those values before building any document.
                // The partial cursor is unordered: a stage keeping a subset of
                // the rows that depends on their order (`limit`, `skip`,
                // `first`) keeps the ordered complete-document scan.
                let field_demand = ((physical.order_free || count_only) && !data_operators.iter().any(keeps_rows_by_order))
                    .then(|| crate::query::source_field_demand(physical.operators(), physical.field_demand()))
                    .flatten();
                let partial_pipeline = match field_demand
                    .as_deref()
                    .and_then(|demand| partial_source_fields(read.as_ref(), demand))
                {
                    Some(fields) => ProjectedValuePipeline::compile(&data_operators[..leading_filter_len], fields)
                        .map_err(EngineError::execution)?,
                    None => None,
                };

                if let Some(value_pipeline) = partial_pipeline {
                    PARTIAL_DOCUMENTS_USED.with(|used| used.set(true));
                    partial_used = true;
                    let slot_fields = &value_pipeline.layout.expression_fields;
                    // Stages after the leading filters that run on slots keep
                    // the row as values; a document is built only for a
                    // consumer that receives rows.
                    let slot_program = crate::query::SlotProgram::compile_expanding(&data_operators[leading_filter_len..], slot_fields);
                    let mut slot_values = Vec::new();
                    let slot_filtered = std::cell::Cell::new(0u64);
                    let (scanned_cell, filtered_cell, returned_cell) = (std::cell::Cell::new(scanned), std::cell::Cell::new(filtered), std::cell::Cell::new(returned));
                    let visitor_cell = std::cell::RefCell::new(&mut *visitor);
                    let emit = |row: ExecutionRow, count_only: bool| -> Result<(), StorageError> {
                        let mut returned = returned_cell.get();
                        let emitted = emit_streamed_row(&mut **visitor_cell.borrow_mut(), count_only, &mut returned, row);
                        returned_cell.set(returned);
                        emitted
                    };
                    let gate = |values: &[Option<Value>]| -> Result<bool, StorageError> {
                        scanned_cell.set(scanned_cell.get().saturating_add(1));
                        let accepted = value_pipeline
                            .accepts_with(values, |expression, resolver| {
                                self.runtime.evaluate_resolved_predicate(expression, resolver)
                            })
                            .map_err(backend_storage_error)?;
                        if !accepted {
                            filtered_cell.set(filtered_cell.get().saturating_add(1));
                        }
                        Ok(accepted)
                    };
                    let mut row_visit = |id: DocumentId, version: DocumentVersion, values: &[Option<Value>]| -> Result<bool, StorageError> {
                        if let Some(program) = &slot_program {
                            slot_values.clear();
                            slot_values.extend_from_slice(values);
                            slot_values.resize(program.width(), None);
                            // A storage error raised while emitting is kept as is.
                            let mut emit_failure = None;
                            let emitted = program.run_each(
                                &mut slot_values,
                                |expression, resolver| self.runtime.evaluate_resolved_predicate(expression, resolver),
                                &mut |row_values| {
                                    if count_only {
                                        returned_cell.set(returned_cell.get().saturating_add(1));
                                        return Ok(());
                                    }
                                    let emitted = StoredDocument::new(id, version, Arc::new(program.document(row_values)))
                                        .and_then(|stored| emit(ExecutionRow::from_stored(stored), false));
                                    emitted.map_err(|failure| {
                                        emit_failure = Some(failure);
                                        ExecutionError::evaluation("slot row emission failed")
                                    })
                                },
                            );
                            if let Some(failure) = emit_failure {
                                return Err(failure);
                            }
                            if emitted.map_err(backend_storage_error)? == 0 {
                                slot_filtered.set(slot_filtered.get().saturating_add(1));
                            }
                            return Ok(true);
                        }
                        let stored = StoredDocument::new(id, version, Arc::new(partial_document(slot_fields, values)))?;
                        self.drive_streaming_row(
                            &mut chain,
                            leading_filter_len,
                            ExecutionRow::from_stored(stored),
                            None,
                            &mut |row| emit(row, count_only),
                        )
                    };
                    // Every stage runs on batches when it can; rows are then
                    // counted, or built only for the rows that pass. A batch
                    // that aborts is replayed through `gate` and `row_visit`.
                    let batch = slot_program
                        .as_ref()
                        .and_then(|program| crate::query::BatchProgram::compile(data_operators, slot_fields, &program.fields).map(|batch| (Arc::new(batch), program)));
                    if let Some((batch, program)) = batch {
                        let mut output = Vec::new();
                        let batch_options = reusable_projected_scan_options(storage_options, physical, &value_pipeline);
                        let batch_scanned = scan_batched(
                            read.as_ref(),
                            &physical.source.collection,
                            if count_only { batch_options.without_locators() } else { batch_options },
                            &value_pipeline.layout.storage_fields,
                            &batch,
                            crate::query::GroupPruning::new(data_operators, &value_pipeline.layout.storage_fields).as_ref(),
                            None,
                            &mut |runner| {
                                let passed = runner.selection.len() as u64;
                                filtered_cell.set(filtered_cell.get().saturating_add(runner.dropped() as u64));
                                if count_only {
                                    returned_cell.set(returned_cell.get().saturating_add(passed));
                                    return Ok(true);
                                }
                                for &row in &runner.selection {
                                    let (id, version) = runner.id(row as usize);
                                    runner.output_values(row as usize, &mut output);
                                    let stored = StoredDocument::new(id, version, Arc::new(program.document(&output)))?;
                                    emit(ExecutionRow::from_stored(stored), false)?;
                                }
                                Ok(true)
                            },
                            &mut |id, version, values| {
                                let accepted = gate(values)?;
                                // Counted once with the batch below.
                                scanned_cell.set(scanned_cell.get() - 1);
                                if accepted { row_visit(id, version, values) } else { Ok(true) }
                            }, None, false
                        )
                        .map_err(storage_engine_error)?;
                        scanned_cell.set(scanned_cell.get().saturating_add(batch_scanned));
                    } else {
                        read.scan_projected_row_values_gated_unordered_each(
                            &physical.source.collection,
                            reusable_projected_scan_options(storage_options, physical, &value_pipeline),
                            &value_pipeline.layout.storage_fields,
                            value_pipeline.gate_field_count,
                            &mut |values| gate(values),
                            &mut row_visit,
                        )
                        .map_err(storage_engine_error)?;
                    }
                    let slot_filtered = slot_filtered.get();
                    (scanned, filtered, returned) = (scanned_cell.get(), filtered_cell.get(), returned_cell.get());
                    filtered = filtered.saturating_add(slot_filtered);
                } else {
                    let leading_filter_pipeline = if leading_filter_len > 0
                        && read.support(StorageReadCapability::ProjectedValuesGatedUnordered)
                            == crate::storage::StorageSupport::Native
                    {
                        ProjectedValuePipeline::compile(
                            &data_operators[..leading_filter_len],
                            std::iter::empty::<crate::query::ExpressionFieldPath>(),
                        )
                        .map_err(EngineError::execution)?
                    } else {
                        None
                    };
                    let source_gated = leading_filter_pipeline.is_some();

                    let first_operator = if source_gated { leading_filter_len } else { 0 };
                    let mut process_stored = |stored: StoredDocument| {
                        if !source_gated {
                            scanned = scanned.saturating_add(1);
                        }
                        self.drive_streaming_row(
                            &mut chain,
                            first_operator,
                            ExecutionRow::from_stored(stored),
                            None,
                            &mut |row| emit_streamed_row(visitor, count_only, &mut returned, row),
                        )
                    };

                    // Leading filters on batches: the rows they keep, then
                    // those rows whole, by identifier.
                    let gated = match &leading_filter_pipeline {
                        Some(value_pipeline) if storage_options.limit().is_none() && !data_operators.iter().any(keeps_rows_by_order) => {
                            self.gate_on_batches(read.as_ref(), physical, storage_options, value_pipeline, &data_operators[..leading_filter_len])?
                        }
                        _ => None,
                    };
                    if let Some((gated_scanned, kept)) = gated {
                        let gated_filtered = gated_scanned.saturating_sub(kept.len() as u64);
                        // The same snapshot: every kept row is there, unchanged.
                        let ids = kept.iter().map(|(id, _)| *id).collect::<Vec<_>>();
                        read.get_each(&physical.source.collection, &ids, &mut |index, stored| match stored {
                            Some(stored) if stored.version() == kept[index].1 => process_stored(stored),
                            _ => Ok(true),
                        })
                        .map_err(storage_engine_error)?;
                        scanned = scanned.saturating_add(gated_scanned);
                        filtered = filtered.saturating_add(gated_filtered);
                    } else if let Some(value_pipeline) = leading_filter_pipeline {
                        let mut gated_scanned = 0u64;
                        let mut gated_filtered = 0u64;
                        read.scan_projected_gated_each(
                            &physical.source.collection,
                            storage_options,
                            &value_pipeline.layout.storage_fields,
                            &mut |values| {
                                gated_scanned = gated_scanned.saturating_add(1);
                                let accepted = value_pipeline
                                    .accepts_with(values, |expression, resolver| {
                                        self.runtime
                                            .evaluate_resolved_predicate(expression, resolver)
                                    })
                                    .map_err(backend_storage_error)?;
                                if !accepted {
                                    gated_filtered = gated_filtered.saturating_add(1);
                                }
                                Ok(accepted)
                            },
                            &mut process_stored,
                        )
                        .map_err(storage_engine_error)?;
                        scanned = scanned.saturating_add(gated_scanned);
                        filtered = filtered.saturating_add(gated_filtered);
                    } else {
                        read.scan_each(
                            &physical.source.collection,
                            storage_options,
                            &mut process_stored,
                        )
                        .map_err(storage_engine_error)?;
                    }
                }
                ExecutionStrategy::CollectionScan
            }
            crate::query::PhysicalAccess::PrimaryKeyLookup { id } => {
                if let Some(stored) = read
                    .get(&physical.source.collection, &id)
                    .map_err(storage_engine_error)?
                {
                    scanned = 1;
                    self.drive_streaming_row(
                        &mut chain,
                        0,
                        ExecutionRow::from_stored(stored),
                        None,
                        &mut |row| emit_streamed_row(visitor, count_only, &mut returned, row),
                    )
                    .map_err(storage_engine_error)?;
                }
                ExecutionStrategy::PrimaryKeyLookup
            }
        };
        ensure_exact_rows(chain.operators, &chain.limit_remaining)?;
        let filtered = filtered.saturating_add(chain.filtered);
        let mut strategies = ExecutionStrategies::default().with(strategy);
        if partial_used {
            strategies = strategies.with(ExecutionStrategy::PartialDocuments);
        }
        let statistics = if let Some(alias) = count_alias {
            emit_streaming_count(visitor, alias, returned)?;
            ExecutionStatistics::streamed_with_strategies(
                scanned,
                filtered,
                1,
                strategies.with(ExecutionStrategy::StreamingCount),
            )
        } else {
            ExecutionStatistics::streamed_with_strategies(scanned, filtered, returned, strategies)
        };
        self.observe(physical, statistics, started);
        Ok(Some(statistics))
    }

    /// Streams one bounded read-only secondary branch used by UNION and LOOKUP.
    ///
    /// The branch keeps row-local stages streaming and shares one implementation
    /// for both compound operators.  LOOKUP may provide an outer document so
    /// nested predicates keep their alias-aware semantics without materializing
    /// the secondary collection.
    /// Reads the joined collection once and indexes its rows on the joined
    /// side of `equality`, in collection order. `None` when the rows do not
    /// fit `budget`: the lookup then keeps its per-row scan. Under `filter`, a probe reading at most `first`
    /// rows per key ([`first_rows_bound`]), rows keyed by a text may be only the first of their key.
    #[allow(clippy::too_many_arguments)]
    fn build_lookup_index( &self, collection: &CollectionId, equality: &LookupEquality, inner_alias: Option<&str>, outer_alias: Option<&str>, memory: &StageMemory<'_>, filter: Option<&LookupKeyFilter>, first: Option<usize>, ) -> EngineResult<Option<LookupIndex>> {
        let read = self.storage.read().map_err(storage_engine_error)?;
        let no_outer = Document::new();
        let mut index = LookupIndex { scanned: 0, rows: Vec::new(), buckets: HashMap::default(), numbers: Vec::new(), strings: Vec::new(), missing: Vec::new(), others: Vec::new(), lengths: std::collections::BTreeSet::new(), shapes: HashMap::default() };
        let mut bytes = 0usize;
        let mut exceeded = false;
        // The key is read the way the `where` reads it; the copy carrying the
        // virtual `_id` is only built when a key is `_id`.
        let key_paths = equality.keys.iter().map(|key| match key.joined.segment(0) {
            Some(first) if Some(first) == inner_alias => key.joined.iter().skip(1).collect::<Vec<_>>(),
            _ => key.joined.iter().collect::<Vec<_>>(),
        }).collect::<Vec<_>>();
        let key_path = &key_paths[0];
        let key_is_id = key_paths.iter().any(|path| path.first() == Some(&"_id"));
        let key_value_of = |row: &ExecutionRow| {
            let input = row.stage_input(key_is_id);
            equality.key_of(&crate::query::LookupFields { inner: &input, inner_alias, outer: &no_outer, outer_alias }, false)
        };
        let admits = |key: Option<&Value>| filter.is_none_or(|filter| filter.admits(key));
        // Late materialization: index rows read as partial documents holding
        // only the key fields; probes load the complete candidate rows by `_id`.
        let mut tops = Vec::<&str>::new();
        let slots = key_paths.iter().map(|path| path.first().map(|top| tops.iter().position(|known| known == top).unwrap_or_else(|| { tops.push(top); tops.len() - 1 }))).collect::<Option<Vec<_>>>();
        let key_field = key_path.first().filter(|_| !key_is_id).and_then(|field| crate::query::ExpressionFieldPath::new([*field]).ok());
        let partial_fields = if key_is_id { Some(Vec::new()) } else { slots.as_ref().and_then(|_| tops.iter().map(|top| crate::query::ExpressionFieldPath::new([*top]).ok()).collect::<Option<Vec<_>>>()) };
        // Rows read as partial documents: kept with their key while they fit `memory`, then pushed in collection
        // (`_id`) order, the cursors being unordered.
        let mut keyed = Vec::new();
        let mut keep = |id, version, key: Option<(KeyKind, Vec<u8>)>| {
            bytes = bytes.saturating_add(key.as_ref().map_or(0, |(_, key)| key.len()) + 96);
            exceeded |= !memory.fits(bytes);
            if !exceeded {
                keyed.push((id, version, key));
            }
            !exceeded
        };
        let finish = |mut index: LookupIndex, mut keyed: Vec<(DocumentId, DocumentVersion, Option<(KeyKind, Vec<u8>)>)>, exceeded: bool| {
            keyed.sort_unstable_by(|left, right| left.0.cmp(&right.0));
            for (id, version, key) in keyed {
                index.push(IndexedRow::Pending(ProjectedRowLocator::new(id, version)), key);
            }
            Ok((!exceeded).then_some(index))
        };
        // A top-level key is read borrowed: rows a filter rejects cost no
        // allocation.
        if let (false, 1, false) = (key_is_id, key_path.len(), equality.composite()) {
            if let Some(field) = &key_field {
                if let Some(keyed) = self.lookup_keys_on_batches(collection, field, memory, filter, filter.and(first))? {
                    let Some((scanned, keyed)) = keyed else {
                        return Ok(None);
                    };
                    index.scanned = scanned;
                    return finish(index, keyed, false);
                }
            }
            if let Some(fields) = partial_fields.as_ref().and_then(|fields| partial_source_fields(read.as_ref(), fields)) {
                let layout = crate::query::ProjectedValueLayout::new(fields).map_err(EngineError::execution)?;
                read.scan_projected_row_refs_unordered_each(collection, ScanOptions::default(), &layout.storage_fields, &mut |id, version, values| {
                    index.scanned += 1;
                    let key = values.first().and_then(Option::as_ref);
                    if !filter.is_none_or(|filter| filter.admits_ref(key)) {
                        return Ok(true);
                    }
                    Ok(keep(id, version, key.map(|key| equality_key(&key.to_value()))))
                })
                .map_err(storage_engine_error)?;
                return finish(index, keyed, exceeded);
            }
        }
        if let Some(fields) = partial_fields.and_then(|fields| partial_source_fields(read.as_ref(), &fields)) {
            let layout = crate::query::ProjectedValueLayout::new(fields).map_err(EngineError::execution)?;
            read.scan_projected_row_values_gated_unordered_each(collection, ScanOptions::default(), &layout.storage_fields, 0, &mut |_| Ok(true), &mut |id, version, values| {
                // The key is read from its slot, walking nested segments, as
                // the `where` would read it from the row.
                index.scanned += 1;
                let key = if key_is_id {
                    let stored = StoredDocument::new(id, version, Arc::new(partial_document(&layout.expression_fields, values)))?;
                    let value = key_value_of(&ExecutionRow::from_stored(stored));
                    if !admits(value.as_ref()) {
                        return Ok(true);
                    }
                    value.as_ref().map(equality_key)
                } else if let (true, Some(slots)) = (equality.composite(), &slots) {
                    let walk = |slot: usize, path: &[&str]| path[1..].iter().fold(values.get(slot).and_then(Option::as_ref), |value, segment| value.and_then(Value::as_object).and_then(|object| object.get(segment)));
                    let parts = equality.keys.iter().zip(&key_paths).zip(slots).map(|((key, path), slot)| walk(*slot, path).cloned().or_else(|| key.joined_optional.then_some(Value::Null))).collect::<Option<Vec<_>>>();
                    parts.map(|parts| equality_key(&Value::Array(parts.into())))
                } else {
                    let mut value = values.first().and_then(Option::as_ref);
                    for segment in &key_path[1..] {
                        value = value.and_then(Value::as_object).and_then(|object| object.get(segment));
                    }
                    if !admits(value) {
                        return Ok(true);
                    }
                    value.map(equality_key)
                };
                Ok(keep(id, version, key))
            })
            .map_err(storage_engine_error)?;
            return finish(index, keyed, exceeded);
        }
        read.scan_each(collection, ScanOptions::default(), &mut |stored| {
            let row = ExecutionRow::from_stored(stored);
            index.scanned += 1;
            let key = key_value_of(&row);
            if !admits(key.as_ref()) {
                return Ok(true);
            }
            let key = key.as_ref().map(equality_key);
            bytes = bytes
                .saturating_add(execution_row_working_bytes(&row).map_err(backend_storage_error)?)
                .saturating_add(key.as_ref().map_or(0, |(_, key)| key.len()) + 48);
            if !memory.fits(bytes) {
                exceeded = true;
                return Ok(false);
            }
            index.push(IndexedRow::Loaded(row), key);
            Ok(true)
        })
        .map_err(storage_engine_error)?;
        Ok((!exceeded).then_some(index))
    }

    /// Rows of a lookup index on a top-level key, read on batches: the
    /// locator and key of every row `filter` admits, in collection order,
    /// the filter decided once per dictionary code of a batch's key column.
    /// `None` when the collection cannot be read so; `Some(None)` when the
    /// rows exceed `memory`. Rows keyed by a text are only the first `first` of their key ([`FirstRows`]).
    #[allow(clippy::type_complexity)]
    fn lookup_keys_on_batches( &self, collection: &CollectionId, field: &crate::query::ExpressionFieldPath, memory: &StageMemory<'_>, filter: Option<&LookupKeyFilter>, first: Option<usize>, ) -> EngineResult<Option<Option<(u64, Vec<(DocumentId, DocumentVersion, Option<(KeyKind, Vec<u8>)>)>)>>> {
        let Ok(prefix) = PhysicalPlan::new(crate::query::PhysicalSource::collection_scan(collection.clone()), []) else {
            return Ok(None);
        };
        let fields = std::slice::from_ref(field);
        // The kept rows of the scan's `parts` (all without), and whether they exceeded `memory`.
        type Keyed = Vec<(DocumentId, DocumentVersion, Option<(KeyKind, Vec<u8>)>)>;
        let keys_of = |memory: &StageMemory<'_>, parts: Option<&ScanParts<'_>>| -> EngineResult<Option<((Keyed, Option<FirstRows>, bool), ExecutionStatistics)>> {
            // Kept rows, the first rows of text keys, their bytes, and whether they exceeded `memory`.
            let kept = std::cell::RefCell::new((Vec::new(), first.map(FirstRows::new), 0usize, false));
            // Keeps a row, of key `at` among the first rows when its key is a text.
            let keep_at = |id: DocumentId, version: DocumentVersion, key: Option<&crate::storage::ProjectedValueRef<'_>>, at: Option<usize>| {
                let (keyed, firsts, bytes, exceeded) = &mut *kept.borrow_mut();
                let grown = match (firsts, at) {
                    (Some(firsts), Some(at)) => if firsts.offer(at, id, version) { 96 } else { 0 },
                    (firsts, _) => {
                        let key = key.map(|key| equality_key(&key.to_value()));
                        let grown = key.as_ref().map_or(0, |(_, key)| key.len()) + 96;
                        match (firsts, &key) {
                            (Some(firsts), Some((KeyKind::String, bytes))) => { let at = firsts.of(bytes); if firsts.offer(at, id, version) { grown } else { 0 } }
                            _ => { keyed.push((id, version, key)); grown }
                        }
                    }
                };
                *bytes = bytes.saturating_add(grown);
                *exceeded |= !memory.fits(*bytes);
                if *exceeded {
                    abandon_scan();
                }
            };
            let keep = |id, version, key: Option<&crate::storage::ProjectedValueRef<'_>>| keep_at(id, version, key, None);
            let exceeded = || kept.borrow().3;
            // Admission of each code of the current dictionary: 0 unknown, 1 in, 2 out; and its first rows' key.
            let mut dictionary = None;
            let mut admitted = Vec::<u8>::new();
            let mut first_of = Vec::<u32>::new();
            let Some(statistics) = self.stream_slot_batches_gated(
                &prefix,
                fields,
                fields,
                true,
                None,
                &mut |runner, _| {
                    if exceeded() {
                        return Ok(());
                    }
                    let column = runner.output(0);
                    for &row in &runner.selection {
                        let row = row as usize;
                        // The cell is read only to decide a new code or keep a row.
                        let key = || column.and_then(|column| column.value_ref(row));
                        let admits = match (filter, column.and_then(|column| column.code(row))) {
                            (None, _) => true,
                            (Some(filter), Some((words, code))) => {
                                if dictionary != Some(words) {
                                    dictionary = Some(words);
                                    admitted.clear();
                                    first_of.clear();
                                }
                                let code = code as usize;
                                if admitted.len() <= code {
                                    admitted.resize(code + 1, 0);
                                }
                                if admitted[code] == 0 {
                                    admitted[code] = if filter.admits_ref(key().as_ref()) { 1 } else { 2 };
                                }
                                admitted[code] == 1
                            }
                            (Some(filter), None) => filter.admits_ref(key().as_ref()),
                        };
                        if admits {
                            let (id, version) = runner.id(row);
                            // A text code finds its first rows once per dictionary.
                            let at = match column.and_then(|column| column.code(row)) {
                                Some((_, code)) if first.is_some() => {
                                    let code = code as usize;
                                    if first_of.len() <= code {
                                        first_of.resize(code + 1, u32::MAX);
                                    }
                                    if first_of[code] == u32::MAX {
                                        if let Some(crate::storage::ProjectedValueRef::String(text)) = key() {
                                            let mut bytes = vec![b's'];
                                            bytes.extend_from_slice(text.as_bytes());
                                            first_of[code] = kept.borrow_mut().1.as_mut().map_or(u32::MAX - 1, |firsts| firsts.of(&bytes) as u32);
                                        } else {
                                            first_of[code] = u32::MAX - 1;
                                        }
                                    }
                                    (first_of[code] < u32::MAX - 1).then_some(first_of[code] as usize)
                                }
                                _ => None,
                            };
                            keep_at(id, version, key().as_ref(), at);
                        }
                    }
                    Ok(())
                },
                &mut |row| {
                    let key = row.values.first().and_then(Option::as_ref).map(crate::storage::ProjectedValueRef::borrowed);
                    if !exceeded() && filter.is_none_or(|filter| filter.admits_ref(key.as_ref())) {
                        keep(row.id, row.version, key.as_ref());
                    }
                    Ok(())
                }, parts,
            )?
            else {
                return Ok(None);
            };
            let (keyed, firsts, _, exceeded) = kept.into_inner();
            Ok(Some(((keyed, firsts, exceeded), statistics)))
        };
        // Each worker of a parallel scan keeps the rows of its parts, in its own memory.
        let stages = self.scan_stages(&prefix, memory)?;
        let (workers, statistics) = match self.on_scan_workers(&prefix, &stages, &|stage, parts| keys_of(stage, Some(parts)))? {
            Some(workers) => workers,
            None => match keys_of(memory, None)? {
                Some((keyed, statistics)) => (vec![keyed], statistics),
                None => return Ok(None),
            },
        };
        if workers.iter().any(|(_, _, exceeded)| *exceeded) {
            return Ok(Some(None));
        }
        let mut firsts = None::<FirstRows>;
        let mut keyed = Vec::new();
        for (rows, worker_firsts, _) in workers {
            keyed.extend(rows);
            match (&mut firsts, worker_firsts) {
                (Some(firsts), Some(other)) => firsts.absorb(other),
                (none, other) => *none = none.take().or(other),
            }
        }
        keyed.extend(firsts.into_iter().flat_map(FirstRows::into_keyed));
        // The batches are unordered: restore collection (`_id`) order.
        keyed.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        Ok(Some(Some((statistics.scanned(), keyed))))
    }

    /// Runs the lookup sub-pipeline for one outer row over the indexed rows
    /// that can match it, in collection order, exactly as a full scan would.
    fn probe_lookup_index( &self, collection: &CollectionId, index: &LookupIndex, equality: &LookupEquality, pipeline: &PhysicalSubPipeline, lookup_context: Option<(&Document, Option<&str>, Option<&str>)>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<ExecutionStatistics> {
        let (outer, inner_alias, outer_alias) = lookup_context.expect("a lookup probe has an outer row");
        let no_inner = Document::new();
        let fields = crate::query::LookupFields { inner: &no_inner, inner_alias, outer, outer_alias };
        let outer_key = equality.key_of(&fields, true);
        let read = self.storage.read().map_err(storage_engine_error)?;
        let mut chain = StreamingRowChain::new(pipeline.operators());
        let mut returned = 0u64;
        // Pending candidates are read a chunk at a time, in collection order.
        const CHUNK: usize = 64;
        let candidates = index.candidates(outer_key.as_ref(), equality.prefix);
        let mut ids = Vec::with_capacity(CHUNK);
        let mut loaded = Vec::<Option<ExecutionRow>>::with_capacity(CHUNK);
        'chunks: for chunk in candidates.chunks(CHUNK) {
            ids.clear();
            ids.extend(chunk.iter().filter_map(|position| match &index.rows[*position as usize] {
                IndexedRow::Pending(locator) => Some(locator.id()),
                IndexedRow::Loaded(_) => None,
            }));
            loaded.clear();
            read.get_each(collection, &ids, &mut |_, stored| {
                loaded.push(stored.map(ExecutionRow::from_stored));
                Ok(true)
            })
            .map_err(storage_engine_error)?;
            let mut pending = loaded.drain(..);
            for position in chunk {
                let row = match &index.rows[*position as usize] {
                    IndexedRow::Loaded(row) => row.clone(),
                    // A row changed or deleted since the index was built is skipped.
                    IndexedRow::Pending(locator) => match pending.next().flatten() {
                        Some(row) if row.version() == locator.version() => row,
                        _ => continue,
                    },
                };
                let more = self
                    .drive_streaming_row(&mut chain, 0, row, lookup_context, &mut |row| {
                        visitor(row).map_err(backend_storage_error)?;
                        returned = returned.saturating_add(1);
                        Ok(())
                    })
                    .map_err(storage_engine_error)?;
                if !more {
                    break 'chunks;
                }
            }
        }
        ensure_exact_rows(pipeline.operators(), &chain.limit_remaining)?;
        Ok(ExecutionStatistics::streamed_pipeline(0, chain.filtered, returned, ExecutionStrategy::CollectionScan))
    }

    /// An order-free union branch read as a main pipeline, on batches when
    /// its stages allow, its rows marked as union rows. `None` when it cannot
    /// run so (nothing was emitted).
    fn stream_union_batches( &self, collection: &CollectionId, pipeline: &PhysicalSubPipeline, consumer_demand: Option<&[crate::query::ExpressionFieldPath]>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        let Ok(plan) = PhysicalPlan::new(crate::query::PhysicalSource::collection_scan(collection.clone()), pipeline.operators().iter().cloned()) else {
            return Ok(None);
        };
        let plan = plan.with_order_free_consumer(consumer_demand.map(<[_]>::to_vec));
        self.stream_read_pipeline(&plan, &mut |stored| visitor(ExecutionRow::from_union(stored)))
    }

    /// Streams a lookup or union sub-pipeline. `union_demand` is `Some` for a
    /// union branch (rows marked as union rows) and, when it lists fields,
    /// lets the branch decode only those fields from an unordered cursor.
    fn stream_bounded_secondary_pipeline( &self, collection: &CollectionId, pipeline: &PhysicalSubPipeline, lookup_context: Option<(&Document, Option<&str>, Option<&str>)>, union_demand: Option<&[crate::query::ExpressionFieldPath]>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<ExecutionStatistics> {
        let union_origin = lookup_context.is_none();
        let read = self.storage.read().map_err(storage_engine_error)?;
        let operators = pipeline.operators();
        if !operators.iter().all(is_row_operator) {
            // A union branch with blocking stages runs as a query of its own, governed like any other.
            if union_origin {
                let branch = PhysicalPlan::new(crate::query::PhysicalSource::collection_scan(collection.clone()), operators.iter().cloned()).map_err(|error| EngineError::execution(ExecutionError::evaluation(error.to_string())))?;
                return self.stream_rows(&branch, None, |row| visitor(row.into_union()));
            }
            return Err(EngineError::execution(ExecutionError::evaluation(
                "secondary pipeline contains an operator without a bounded streaming executor",
            )));
        }

        let mut chain = StreamingRowChain::new(operators);
        let mut scanned = 0u64;
        let mut returned = 0u64;

        if chain.has_empty_bound() {
            return Ok(ExecutionStatistics::streamed_pipeline(
                0,
                0,
                0,
                ExecutionStrategy::CollectionScan,
            ));
        }

        // Preserve stage order while pushing only the two trivially safe bounded
        // windows into Storage. This matters for UNION's common skip+limit branch
        // and for LOOKUP prefixes such as `limit N | where ...`.
        let requested_window = match operators {
            [PhysicalOperator::Limit { count }] => Some(*count),
            [PhysicalOperator::Skip { count: skip }, PhysicalOperator::Limit { count: limit }] => {
                Some((*skip).saturating_add(*limit))
            }
            [PhysicalOperator::Limit { count }, ..] => Some(*count),
            _ => None,
        };
        let options = requested_window.map_or_else(crate::storage::ScanOptions::default, |count| {
            crate::storage::ScanOptions::default().with_limit(count)
        });

        let mut process = |stored: StoredDocument| {
            scanned = scanned.saturating_add(1);
            let row = if union_origin {
                ExecutionRow::from_union(stored)
            } else {
                ExecutionRow::from_stored(stored)
            };
            self.drive_streaming_row(&mut chain, 0, row, lookup_context, &mut |row| {
                visitor(row).map_err(backend_storage_error)?;
                returned = returned.saturating_add(1);
                Ok(())
            })
        };
        match union_demand.and_then(|demand| partial_source_fields(read.as_ref(), demand)) {
            Some(fields) => {
                PARTIAL_DOCUMENTS_USED.with(|used| used.set(true));
                let layout = crate::query::ProjectedValueLayout::new(fields).map_err(EngineError::execution)?;
                read.scan_projected_row_values_gated_unordered_each(
                    collection,
                    options,
                    &layout.storage_fields,
                    0,
                    &mut |_| Ok(true),
                    &mut |id, version, values| {
                        process(StoredDocument::new(id, version, Arc::new(partial_document(&layout.expression_fields, values)))?)
                    },
                )
            }
            None => read.scan_each(collection, options, &mut process),
        }
        .map_err(storage_engine_error)?;
        ensure_exact_rows(operators, &chain.limit_remaining)?;

        Ok(ExecutionStatistics::streamed_pipeline(
            scanned,
            chain.filtered,
            returned,
            ExecutionStrategy::CollectionScan,
        ))
    }

    /// Drives one source row through `chain.operators[start..]`, handing
    /// every row that survives the chain to `emit`.
    ///
    /// Rows are processed one at a time from a depth-first work stack: when a
    /// stage emits several rows (`unwind`), they continue through the
    /// following stages in input order, so an expanding stage streams
    /// mid-chain like any row-local stage. Returns whether the scan should
    /// continue, `false` once a declared row bound is exhausted.
    fn drive_streaming_row( &self, chain: &mut StreamingRowChain<'_>, start: usize, row: ExecutionRow, lookup_context: Option<(&Document, Option<&str>, Option<&str>)>, emit: &mut dyn FnMut(ExecutionRow) -> Result<(), StorageError>, ) -> Result<bool, StorageError> {
        let mut stop_after_row = false;
        let mut pending = vec![(start, row)];

        'rows: while let Some((start, mut row)) = pending.pop() {
            for (index, operator) in chain.operators.iter().enumerate().skip(start) {
                // Declared row bounds (`limit`, `first`, …) are enforced
                // when a row reaches the stage, before it is evaluated.
                if let Some(remaining) = chain.limit_remaining[index].as_mut() {
                    let exact = operator.execution_properties().exact_rows();
                    if *remaining == 0 {
                        return match exact {
                            Some(expected) => Err(backend_storage_error(exact_rows_error(operator, expected, "more"))),
                            None => Ok(false),
                        };
                    }
                    *remaining -= 1;
                    stop_after_row |= *remaining == 0 && exact.is_none();
                }
                // Lookup aliases can name `_id` indirectly: keep it there.
                let needs_id = chain.needs_id[index] || lookup_context.is_some();
                match operator {
                    PhysicalOperator::Filter { predicate } => {
                        let evaluation = row.stage_input(needs_id);
                        let accepted = match lookup_context {
                            Some((outer, inner_alias, outer_alias)) => self.runtime.evaluate_lookup_predicate(
                                predicate,
                                &crate::query::LookupFields { inner: &evaluation, inner_alias, outer, outer_alias },
                            ),
                            None => self.runtime.evaluate_predicate(predicate, &evaluation),
                        }
                        .map_err(backend_storage_error)?;
                        if !accepted {
                            chain.filtered = chain.filtered.saturating_add(1);
                            continue 'rows;
                        }
                    }
                    PhysicalOperator::Select { fields } => {
                        let selected = self
                            .runtime
                            .apply_select(fields, &row.stage_input(needs_id))
                            .map_err(backend_storage_error)?;
                        row.replace_document(selected, false);
                    }
                    // A `derive` changes the row's own document: copied only when shared.
                    PhysicalOperator::Custom { writes: false, compiled: Some(compiled), .. } if !needs_id && compiled.derives() => {
                        let document = row.document_mut();
                        compiled.derive(document).expect("a derive").map_err(backend_storage_error)?;
                        document.remove("_id");
                    }
                    PhysicalOperator::Custom { writes: false, stage, .. } if !matches!(stage, Some(crate::query::Stage::Sample | crate::query::Stage::Window | crate::query::Stage::Fill)) => {
                        match operator
                            .apply_custom(self.runtime.as_ref(), &row.stage_input(needs_id), lookup_context)
                            .map_err(backend_storage_error)?
                        {
                            crate::query::CustomOperatorResult::Keep => {}
                            crate::query::CustomOperatorResult::Replace(document) => {
                                row.replace_document(document, false);
                            }
                            crate::query::CustomOperatorResult::Discard => {
                                chain.filtered = chain.filtered.saturating_add(1);
                                continue 'rows;
                            }
                            crate::query::CustomOperatorResult::Expand(documents) => {
                                if documents.is_empty() {
                                    chain.filtered = chain.filtered.saturating_add(1);
                                }
                                // Reversed onto the stack so the first item is
                                // processed first; each keeps the source row identity.
                                pending.extend(documents.into_iter().rev().map(|document| {
                                    let mut expanded = row.clone();
                                    expanded.replace_document(document, false);
                                    (index + 1, expanded)
                                }));
                                continue 'rows;
                            }
                        }
                    }
                    PhysicalOperator::Skip { .. } => {
                        let remaining = chain.skip_remaining[index].as_mut().expect("skip state");
                        if *remaining > 0 {
                            *remaining -= 1;
                            chain.filtered = chain.filtered.saturating_add(1);
                            continue 'rows;
                        }
                    }
                    PhysicalOperator::Limit { .. } | PhysicalOperator::Delete => {}
                    // Writing stages, run by a write (see `execute`).
                    PhysicalOperator::Set { assignments } => {
                        let document = self.runtime.apply_set(assignments, &row.evaluation_document()).map_err(execution_storage_error)?;
                        row.replace_document(document, true);
                    }
                    PhysicalOperator::Load { target } => {
                        let document = self.runtime.apply_load(target, &row.evaluation_document()).map_err(execution_storage_error)?;
                        row.replace_document(document, true);
                    }
                    _ => unreachable!("validated streaming row operator"),
                }
            }
            emit(row)?;
        }
        Ok(!stop_after_row)
    }

    /// Returns whether the governed blocking streaming executor supports this plan shape.
    #[must_use]
    pub fn supports_governed_blocking_streaming(&self, physical: &PhysicalPlan) -> bool {
        if self.is_virtual(&physical.source.collection) || physical.is_write() || physical.is_memory_streaming() {
            return false;
        }
        let Some(shape) = governed_shape(physical.operators()) else {
            return false;
        };
        // A pivot is bounded only when the runtime can aggregate it incrementally.
        physical.operators()[shape.blocking_index..shape.core_end].iter().chain(shape.rest).all(|operator| match operator {
            PhysicalOperator::Pivot { specification } => self.runtime.incremental_pivot_accumulator(specification).is_ok(),
            _ => true,
        })
    }

    /// Streams the rows of a collection-scan `prefix` as values of top-level
    /// fields to a consumer reading `downstream`: leading filters gate the
    /// projected scan, the other stages run on slots, and no document is
    /// built. `None` when a stage or field does not allow it.
    fn stream_slot_rows( &self, prefix: &PhysicalPlan, downstream: &[crate::query::ExpressionFieldPath], visitor: &mut dyn FnMut(SlotRowRef<'_>) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        let crate::query::PhysicalAccess::CollectionScan { options } = prefix.source.access else {
            return self.stream_document_rows(prefix, downstream, visitor);
        };
        if self.is_virtual(&prefix.source.collection) {
            return Ok(None);
        }
        let read = self.storage.read().map_err(storage_engine_error)?;
        let Some((gate, program)) = slot_prefix(read.as_ref(), prefix, downstream, true)? else {
            drop(read);
            return self.stream_document_rows(prefix, downstream, visitor);
        };
        PARTIAL_DOCUMENTS_USED.with(|used| used.set(true));
        let (mut scanned, mut filtered, mut slot_filtered, mut returned) = (0u64, 0u64, 0u64, 0u64);
        let mut row = Vec::new();
        read.scan_projected_row_values_gated_unordered_each(
            &prefix.source.collection,
            reusable_projected_scan_options(options, prefix, &gate),
            &gate.layout.storage_fields,
            gate.gate_field_count,
            &mut |values| {
                scanned = scanned.saturating_add(1);
                let accepted = gate
                    .accepts_with(values, |expression, resolver| self.runtime.evaluate_resolved_predicate(expression, resolver))
                    .map_err(backend_storage_error)?;
                if !accepted {
                    filtered = filtered.saturating_add(1);
                }
                Ok(accepted)
            },
            &mut |id, version, values| {
                row.clear();
                row.extend_from_slice(values);
                row.resize(program.width(), None);
                let mut visit_failure = None;
                let emitted = program.run_each(
                    &mut row,
                    |expression, resolver| self.runtime.evaluate_resolved_predicate(expression, resolver),
                    &mut |values| {
                        visitor(SlotRowRef { id, version, fields: &program.fields, values }).map_err(|failure| {
                            visit_failure = Some(failure);
                            ExecutionError::evaluation("slot row visit failed")
                        })
                    },
                );
                if let Some(failure) = visit_failure {
                    return Err(backend_storage_error(failure));
                }
                match emitted.map_err(backend_storage_error)? {
                    0 => slot_filtered = slot_filtered.saturating_add(1),
                    rows => returned = returned.saturating_add(rows),
                }
                Ok(true)
            },
        )
        .map_err(storage_engine_error)?;
        Ok(Some(ExecutionStatistics::streamed_with_strategies(
            scanned,
            filtered.saturating_add(slot_filtered),
            returned,
            ExecutionStrategies::default().with(ExecutionStrategy::CollectionScan).with(ExecutionStrategy::PartialDocuments),
        )))
    }

    /// The output documents of any streaming `prefix`, handed as slot rows
    /// holding `downstream`: the path for prefixes that do not run on slots.
    fn stream_document_rows( &self, prefix: &PhysicalPlan, downstream: &[crate::query::ExpressionFieldPath], visitor: &mut dyn FnMut(SlotRowRef<'_>) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        let mut values = Vec::with_capacity(downstream.len());
        self.stream_read_pipeline(prefix, &mut |stored| {
            values.clear();
            values.extend(downstream.iter().map(|field| field.iter().skip(1).try_fold(stored.document().get(field.first())?, |value, segment| value.as_object()?.get(segment)).cloned()));
            visitor(SlotRowRef { id: *stored.id(), version: stored.version(), fields: downstream, values: &values })
        })
    }

    /// [`Self::stream_slot_rows`] for a consumer that reads batches: when
    /// every stage of `prefix` runs on batches, `on_batch` receives each
    /// batch that ran (its selection holds the rows that passed, its outputs
    /// follow the returned field order); rows of a batch that aborted, and
    /// every row when the stages cannot run on batches, go to `on_row`.
    /// The field order is that of [`SlotRowRef::fields`]. Without
    /// `locators`, rows may carry [`NO_LOCATOR`].
    fn stream_slot_batches( &self, prefix: &PhysicalPlan, downstream: &[crate::query::ExpressionFieldPath], keyed: &[crate::query::ExpressionFieldPath], locators: bool, on_batch: &mut dyn FnMut(&crate::query::BatchRunner, &[crate::query::ExpressionFieldPath]) -> EngineResult<()>, on_row: &mut dyn FnMut(SlotRowRef<'_>) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        self.stream_slot_batches_gated(prefix, downstream, keyed, locators, None, on_batch, on_row, None)
    }

    /// [`Self::stream_slot_batches`], where `gate` may refuse blocks from the
    /// source columns of its fields (their positions among the block's
    /// columns), when each is a source ([`scan_batched`]) and no stage runs
    /// before (whose errors and dropped rows a refused block would skip), or,
    /// for a gate that only refuses, only filters that cannot fail.
    fn stream_slot_batches_gated( &self, prefix: &PhysicalPlan, downstream: &[crate::query::ExpressionFieldPath], keyed: &[crate::query::ExpressionFieldPath], locators: bool, gate_on: Option<BlockGateOn<'_>>, on_batch: &mut dyn FnMut(&crate::query::BatchRunner, &[crate::query::ExpressionFieldPath]) -> EngineResult<()>, on_row: &mut dyn FnMut(SlotRowRef<'_>) -> EngineResult<()>, parts: Option<&ScanParts<'_>>, ) -> EngineResult<Option<ExecutionStatistics>> {
        // A worker of a parallel scan reads its parts in batches, or not at all.
        let crate::query::PhysicalAccess::CollectionScan { options } = prefix.source.access else {
            return if parts.is_some() { Ok(None) } else { self.stream_document_rows(prefix, downstream, on_row) };
        };
        if self.is_virtual(&prefix.source.collection) {
            return Ok(None);
        }
        let owned = match parts { Some(_) => None, None => Some(self.storage.read().map_err(storage_engine_error)?) };
        let read: &dyn StorageRead = match (parts, &owned) { (Some(parts), _) => parts.read, (None, Some(owned)) => owned.as_ref(), (None, None) => unreachable!("a read of its own without parts") };
        let Some((gate, program)) = slot_prefix(read, prefix, downstream, false)? else {
            drop(owned);
            return if parts.is_some() { Ok(None) } else { self.stream_slot_rows(prefix, downstream, on_row) };
        };
        let Some(mut batch) = crate::query::BatchProgram::compile(prefix.operators(), &gate.layout.expression_fields, &program.fields) else {
            return if parts.is_some() { Ok(None) } else { self.stream_slot_rows(prefix, downstream, on_row) };
        };
        batch.code_outputs(&keyed.iter().filter_map(|field| program.fields.iter().position(|output| output == field)).collect::<Vec<_>>());
        batch.read_outputs(&downstream.iter().chain(keyed).filter_map(|field| program.fields.iter().position(|output| output == field)).collect::<Vec<_>>());
        let batch = Arc::new(batch);
        PARTIAL_DOCUMENTS_USED.with(|used| used.set(true));
        let (filtered, returned) = (std::cell::Cell::new(0u64), std::cell::Cell::new(0u64));
        let on_row = std::cell::RefCell::new(on_row);
        let mut row = Vec::new();
        let sources = &gate.layout.expression_fields;
        // A gate that only refuses blocks may sit behind filters that cannot
        // fail: they would only drop rows.
        let behind = |refuses: bool| -> EngineResult<bool> { Ok(prefix.operators().is_empty() || (refuses && only_total_filters(read, prefix)?)) };
        let gate_on = match gate_on {
            Some(gate) if gate.3 || behind(gate.2)? => Some(gate),
            _ => None,
        };
        let mut consumer = gate_on.and_then(|(fields, admit, _, _, groups)| {
            let columns = fields.iter().map(|field| sources.iter().position(|source| source == field)).collect::<Option<Vec<_>>>()?;
            let mask = (0..sources.len()).map(|source| columns.contains(&source)).collect::<Vec<_>>();
            let refuse = groups.map(|groups| { let columns = columns.clone(); move |facts: &[Option<crate::storage::GroupFacts<'_>>]| groups(&columns.iter().map(|column| facts.get(*column).and_then(Option::as_ref)).collect::<Vec<_>>()) });
            Some((mask, move |block: &crate::storage::ProjectedBlock<'_, '_>| admit(block, &columns).map_err(backend_storage_error), refuse))
        });
        let scanned = scan_batched(
            read,
            &prefix.source.collection,
            {
                let options = reusable_projected_scan_options(options, prefix, &gate);
                if locators { options } else { options.without_locators() }
            },
            &gate.layout.storage_fields,
            &batch,
            crate::query::GroupPruning::new(prefix.operators(), &gate.layout.storage_fields).as_ref(),
            consumer.as_mut().map(|(fields, admit, refuse)| crate::storage::BlockGate { fields: fields.clone(), admit, only: Vec::new(), coded: Vec::new(), groups: refuse.as_ref().map(|refuse| refuse as &dyn Fn(&[Option<crate::storage::GroupFacts<'_>>]) -> bool) }),
            &mut |runner| {
                let passed = runner.selection.len() as u64;
                filtered.set(filtered.get() + runner.dropped() as u64);
                returned.set(returned.get() + passed);
                on_batch(runner, &program.fields).map_err(backend_storage_error)
                    .map(|()| true)
            },
            &mut |id, version, values| {
                let accepted = gate
                    .accepts_with(values, |expression, resolver| self.runtime.evaluate_resolved_predicate(expression, resolver))
                    .map_err(backend_storage_error)?;
                if !accepted {
                    filtered.set(filtered.get() + 1);
                    return Ok(true);
                }
                row.clear();
                row.extend_from_slice(values);
                row.resize(program.width(), None);
                let kept = program
                    .run(&mut row, |expression, resolver| self.runtime.evaluate_resolved_predicate(expression, resolver))
                    .map_err(backend_storage_error)?;
                if !kept {
                    filtered.set(filtered.get() + 1);
                    return Ok(true);
                }
                (on_row.borrow_mut())(SlotRowRef { id, version, fields: &program.fields, values: &row }).map_err(backend_storage_error)?;
                returned.set(returned.get() + 1);
                Ok(true)
            }, parts, false
        )
        .map_err(storage_engine_error)?;
        Ok(Some(ExecutionStatistics::streamed_with_strategies(
            scanned,
            filtered.get(),
            returned.get(),
            ExecutionStrategies::default().with(ExecutionStrategy::CollectionScan).with(ExecutionStrategy::PartialDocuments),
        )))
    }

    /// Hydrates one retained locator from the same storage snapshot and
    /// reapplies any pre-blocking Select stage that was deferred by the
    /// projected access vector.
    /// Replaces rows read as partial documents with their complete stored
    /// documents run through `prefix` again, so computed fields match the
    /// complete-document pipeline. Rows changed or deleted since are dropped.
    fn hydrate_replayed_rows( &self, prefix: &PhysicalPlan, rows: Vec<ExecutionRow>, ) -> EngineResult<Vec<ExecutionRow>> {
        self.hydrate_replayed(prefix, rows.iter().map(|row| (*row.id(), row.version())))
    }

    /// Loads each retained row by identity and replays the prefix on it, so a
    /// consumer that ranked or sampled partial rows returns complete ones.
    /// A row changed since it was read is dropped, as a scan would not see it.
    fn hydrate_replayed( &self, prefix: &PhysicalPlan, locators: impl IntoIterator<Item = (DocumentId, DocumentVersion)>, ) -> EngineResult<Vec<ExecutionRow>> {
        let mut hydrated = Vec::new();
        self.hydrate_replayed_each(prefix, locators, &mut |row| { hydrated.push(row); Ok(()) })?;
        Ok(hydrated)
    }

    /// [`Self::hydrate_replayed`], each row handed to `visitor` in the order
    /// given: rows are read [`HYDRATE_CHUNK`] at a time (in identifier order
    /// within a chunk), so memory holds one chunk whatever their count.
    fn hydrate_replayed_each( &self, prefix: &PhysicalPlan, locators: impl IntoIterator<Item = (DocumentId, DocumentVersion)>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<()> {
        let read = self.storage.read().map_err(storage_engine_error)?;
        let mut chain = StreamingRowChain::new(prefix.operators());
        let mut locators = locators.into_iter();
        loop {
            let chunk = locators.by_ref().take(HYDRATE_CHUNK).collect::<Vec<_>>();
            if chunk.is_empty() {
                return Ok(());
            }
            let mut order = (0..chunk.len()).collect::<Vec<_>>();
            order.sort_unstable_by_key(|position| chunk[*position].0);
            let ids = order.iter().map(|position| chunk[*position].0).collect::<Vec<_>>();
            let mut loaded = std::iter::repeat_with(|| None).take(chunk.len()).collect::<Vec<Option<StoredDocument>>>();
            read.get_each(&prefix.source.collection, &ids, &mut |index, stored| {
                let position = order[index];
                loaded[position] = stored.filter(|stored| stored.version() == chunk[position].1);
                Ok(true)
            })
            .map_err(storage_engine_error)?;
            for stored in loaded.into_iter().flatten() {
                let mut failure = None;
                self.drive_streaming_row(&mut chain, 0, ExecutionRow::from_stored(stored), None, &mut |row| {
                    visitor(row).map_err(|error| { let storage = backend_storage_error(&error); failure = Some(error); storage })
                })
                .map_err(|error| failure.take().unwrap_or_else(|| storage_engine_error(error)))?;
            }
        }
    }

    /// Executes a complete blocking sort from projected values when the compact
    /// locator+key working set fits the governed budget. If it does not fit, the
    /// caller falls back to the established external Document sort.
    /// Top-N over a prefix of row-local stages read as slots (`derive`,
    /// `select … as`, `rename`, `drop`, `where`), such as the hidden `derive`
    /// of `sort <expression>`: only the key values of the current winners are
    /// kept; the winners are then loaded and the prefix replayed on them.
    /// Unbounded `sort` on batches (or slot rows): the sort keys of every
    /// row, ordered by key then identifier in scan direction, then the rows
    /// reloaded in that order. A consumer that declares the fields it reads
    /// gets them from the slots instead, as partial documents. `None` once
    /// the kept values exceed the stage's memory.
    fn try_slot_sort( &self, prefix: &PhysicalPlan, keys: &[crate::query::SortKey], memory: &StageMemory<'_>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        let crate::query::PhysicalAccess::CollectionScan { options } = prefix.source.access else {
            return Ok(None);
        };
        // Reloaded rows are complete, whatever the consumer reads of them.
        if keys.is_empty() || !prefix.operators().iter().all(replays_one_row) {
            return Ok(None);
        }
        let reverse = matches!(options.direction(), crate::storage::ScanDirection::Reverse);
        // The keys come first in the slots, then the other fields the
        // consumer reads.
        let mut key_fields = keys.iter().map(|key| key.field.clone()).collect::<Vec<_>>();
        let consumer = prefix.field_demand();
        for field in consumer.unwrap_or_default() {
            if !key_fields.contains(field) {
                key_fields.push(field.clone());
            }
        }
        let slots = (0..key_fields.len()).collect::<Vec<_>>();
        let rows = std::cell::RefCell::new(Vec::<(Vec<Option<Value>>, DocumentId, DocumentVersion)>::new());
        let bytes = std::cell::Cell::new(0usize);
        let keep = |values: &[Option<ProjectedValueRef<'_>>], id: DocumentId, version: DocumentVersion| -> EngineResult<()> {
            bytes.set(bytes.get().saturating_add(crate::query::projected_row_working_bytes_refs(values, &slots)));
            if memory.fits(bytes.get()) {
                rows.borrow_mut().push((values.iter().map(|value| value.as_ref().map(ProjectedValueRef::to_value)).collect(), id, version));
            }
            Ok(())
        };
        let positions_of = |fields: &[crate::query::ExpressionFieldPath]| -> Vec<usize> {
            key_fields.iter().map(|field| fields.iter().position(|slot| slot == field).expect("slot prefix holds every key")).collect()
        };
        let Some(prefix_stats) = self.stream_slot_batches(
            prefix,
            &key_fields,
            &[],
            true,
            &mut |runner, fields| {
                if !memory.fits(bytes.get()) {
                    return Ok(());
                }
                let columns = positions_of(fields).into_iter().map(|position| runner.output(position)).collect::<Vec<_>>();
                let mut values = Vec::with_capacity(columns.len());
                for &row in &runner.selection {
                    values.clear();
                    values.extend(columns.iter().map(|column| column.and_then(|column| column.value_ref(row as usize))));
                    let (id, version) = runner.id(row as usize);
                    keep(&values, id, version)?;
                }
                Ok(())
            },
            &mut |row| {
                let values = positions_of(row.fields).into_iter().map(|position| row.values[position].as_ref().map(ProjectedValueRef::borrowed)).collect::<Vec<_>>();
                keep(&values, row.id, row.version)
            },
        )?
        else {
            return Ok(None);
        };
        if !memory.fits(bytes.get()) {
            return Ok(None);
        }
        let rows = sorted(rows.into_inner(), |left, right| Ok(crate::query::compare_owned_projected_rows(keys, &left.0, &right.0)?.then(if reverse { right.1.cmp(&left.1) } else { left.1.cmp(&right.1) })))?;
        let mut returned = 0u64;
        if consumer.is_some() {
            PARTIAL_DOCUMENTS_USED.with(|used| used.set(true));
            for (values, id, version) in rows {
                let document = Arc::new(partial_document(&key_fields, &values));
                visitor(ExecutionRow::from_stored(StoredDocument::new(id, version, document).map_err(storage_engine_error)?))?;
                returned += 1;
            }
        } else {
            self.hydrate_replayed_each(prefix, rows.into_iter().map(|(_, id, version)| (id, version)), &mut |row| { returned += 1; visitor(row) })?;
        }
        Ok(Some(ExecutionStatistics::streamed_with_strategies(
            prefix_stats.scanned(),
            prefix_stats.filtered(),
            returned,
            ExecutionStrategies::default().with(ExecutionStrategy::CollectionScan).with(ExecutionStrategy::InMemorySort),
        )))
    }

    fn try_slot_top_n( &self, prefix: &PhysicalPlan, keys: &[crate::query::SortKey], limit: usize, memory: &StageMemory<'_>, ) -> EngineResult<Option<(Vec<ExecutionRow>, ExecutionStatistics)>> {
        // Reloaded rows are complete, whatever the consumer reads of them.
        if limit == 0 || keys.len() > 4 || !prefix.operators().iter().all(replays_one_row) {
            return Ok(None);
        }
        // Each worker of a parallel scan keeps the first rows of its parts: a row among the first of all is among
        // the first of its worker's, ties in scan order ([`BoundedProjectedTopN::merged`]).
        let seed = self.top_n_seed(prefix, keys, limit)?;
        let stages = self.scan_stages(prefix, memory)?;
        let (top, prefix_stats) = match self.on_scan_workers(prefix, &stages, &|_, parts| self.slot_top_n(prefix, keys, limit, Some(parts), seed.as_ref()))? {
            Some((workers, statistics)) => (BoundedProjectedTopN::merged(keys, limit, workers).map_err(EngineError::execution)?, statistics),
            None => match self.slot_top_n(prefix, keys, limit, None, seed.as_ref())? {
                Some(top) => top,
                None => return Ok(None),
            },
        };
        let winners = top.into_sorted_winners(keys).map_err(EngineError::execution)?;
        let rows = self.hydrate_replayed(prefix, winners.iter().map(|winner| (*winner.id(), winner.version())))?;
        let returned = rows.len() as u64;
        Ok(Some((
            rows,
            ExecutionStatistics::streamed_with_strategies(
                prefix_stats.scanned(),
                // Each read row is dropped or returned (blocks the gate
                // refused included).
                prefix_stats.scanned().saturating_sub(returned),
                returned,
                {
                    let strategies = ExecutionStrategies::default().with(ExecutionStrategy::CollectionScan).with(ExecutionStrategy::TopN);
                    if prefix_stats.strategies().contains(ExecutionStrategy::PartialDocuments) { strategies.with(ExecutionStrategy::PartialDocuments) } else { strategies }
                },
            ),
        )))
    }

    /// A bound for the Top-N of `prefix` before its scan: the parts of the collection whose row groups hold the
    /// best values of the first key (told from their facts, no row read) are read first, until `limit` rows are
    /// kept; the worst of them is a row of the collection, so a row sorting strictly after it cannot be among the
    /// first. The scan then reads in its own order, ties as ever, but refuses those rows from its first block on,
    /// instead of only once its own selection is full of good rows. `None` when the facts tell nothing, or for a
    /// collection of one part.
    fn top_n_seed(&self, prefix: &PhysicalPlan, keys: &[crate::query::SortKey], limit: usize) -> EngineResult<Option<TopBound>> {
        let (Some(first), crate::query::PhysicalAccess::CollectionScan { .. }) = (keys.first(), &prefix.source.access) else { return Ok(None) };
        if first.field.len() != 1 || self.is_virtual(&prefix.source.collection) {
            return Ok(None);
        }
        let read = self.storage.read().map_err(storage_engine_error)?;
        let Some(shared) = read.shared().filter(|_| read.supports_projected_blocks()) else { return Ok(None) };
        let collection = &prefix.source.collection;
        // The last part holds the rows outside segments, which have no facts.
        let parts = shared.scan_parts(collection).saturating_sub(1);
        if parts < 2 {
            return Ok(None);
        }
        let field = [crate::FieldPath::parse(first.field.first()).map_err(|error| EngineError::execution(ExecutionError::evaluation(error.to_string())))?];
        let descending = matches!(first.direction, crate::query::SortDirection::Descending);
        let better = |left: &Value, right: &Value| crate::model::compare::compare_for_sort(left, right).ok().map(|ordering| if descending { ordering.reverse() } else { ordering });
        // Each part's best value of the first key over its row groups whose bounds are exact, and each row
        // group's (`None`: not told).
        let (mut ranked, groups) = (Vec::new(), std::cell::RefCell::new(Vec::<Option<Value>>::new()));
        for part in 0..parts {
            let best = std::cell::RefCell::new(None::<Value>);
            let record = |facts: &[Option<crate::storage::GroupFacts<'_>>]| {
                let told = facts.first().and_then(Option::as_ref).and_then(exact_bounds).flatten().map(|(low, high)| if descending { high } else { low });
                groups.borrow_mut().push(told.clone());
                if let Some(value) = told {
                    let mut best = best.borrow_mut();
                    if best.as_ref().is_none_or(|best| better(&value, best) == Some(std::cmp::Ordering::Less)) {
                        *best = Some(value);
                    }
                }
                true
            };
            shared.scan_projected_blocks_each(collection, crate::storage::ScanOptions::new().with_part(u32::try_from(part).unwrap_or(u32::MAX)), &field, &record, None, &mut |_| Ok(true)).map_err(storage_engine_error)?;
            match best.into_inner() {
                // Group bounds leave NaN out: a float key is not pruned by them, a seed would cost and spare nothing.
                Some(Value::Number(crate::model::Number::Float(_))) => return Ok(None),
                Some(value) => ranked.push((value, part)),
                None => {}
            }
        }
        let first_scanned = ranked.iter().find(|(_, part)| *part == 0).map(|(value, _)| value.clone());
        let mut failed = false;
        ranked.sort_by(|(left, _), (right, _)| better(left, right).unwrap_or_else(|| { failed = true; std::cmp::Ordering::Equal }));
        // When the scan meets the best value in its first part, its own bound tightens as soon.
        if failed || ranked.is_empty() || first_scanned.is_some_and(|first| better(&ranked[0].0, &first) != Some(std::cmp::Ordering::Less)) {
            return Ok(None);
        }
        // A seed pays when it spares the scan row groups: at least half of them must hold only first keys worse
        // than its own, which is at best the best of all.
        let groups = groups.into_inner();
        let spares = |first: &Value| groups.iter().flatten().filter(|value| better(value, first) == Some(std::cmp::Ordering::Greater)).count() * 2 >= groups.len();
        if !spares(&ranked[0].0) {
            return Ok(None);
        }
        let mut top = BoundedProjectedTopN::new(limit);
        for (_, part) in ranked.iter().take(TOP_N_SEED_PARTS) {
            let next = std::sync::atomic::AtomicUsize::new(*part);
            let one = ScanParts { read: shared.as_ref(), next: &next, count: part + 1 };
            let Some((kept, _)) = self.slot_top_n(prefix, keys, limit, Some(&one), None)? else { return Ok(None) };
            top = BoundedProjectedTopN::merged(keys, limit, vec![top, kept]).map_err(EngineError::execution)?;
            if let Some(worst) = top.boundary() {
                return Ok(worst.first().cloned().flatten().filter(|first| spares(first)).map(|_| TopBound::seeded(&top)));
            }
        }
        Ok(None)
    }

    /// The first `limit` rows by `keys` of the rows `prefix` gives of its scan (of the parts it claims, for a
    /// worker of a parallel scan): `None` when they cannot be read as slots.
    fn slot_top_n(&self, prefix: &PhysicalPlan, keys: &[crate::query::SortKey], limit: usize, parts: Option<&ScanParts<'_>>, seed: Option<&TopBound>) -> EngineResult<Option<(BoundedProjectedTopN, ExecutionStatistics)>> {
        const MAX_KEYS: usize = 4;
        const KEY_SLOTS: [usize; MAX_KEYS] = [0, 1, 2, 3];
        let part = || if parts.is_some() { SCAN_PART.with(std::cell::Cell::get) } else { 0 };
        let key_fields = keys.iter().map(|key| key.field.clone()).collect::<Vec<_>>();
        let top = std::cell::RefCell::new(BoundedProjectedTopN::new(limit));
        let positions_of = |fields: &[crate::query::ExpressionFieldPath]| -> Vec<usize> {
            key_fields.iter().map(|field| fields.iter().position(|slot| slot == field).expect("slot prefix holds every key")).collect()
        };
        let mut positions: Option<Vec<usize>> = None;
        let mut batch_positions: Option<Vec<usize>> = None;
        // A row group whose first key's bounds show no row passes the bound
        // is not read; a block none of whose rows passes it is not decoded further.
        // A seed refuses what sorts strictly after a row known to be in the collection, from the first block on.
        // While the selection's worst row sorts after the seed's, the seed's bound refuses all the selection's own
        // would; once it does not, the selection's own refuses all the seed's would, and the seed retires.
        let seed_live = std::cell::Cell::new(seed.is_some());
        let live = |top: &BoundedProjectedTopN| seed.filter(|seed| {
            if seed_live.get() && top.boundary().is_some_and(|row| !seed.2.as_ref().is_some_and(|seed| crate::query::compare_owned_projected_rows(keys, row, seed).is_ok_and(std::cmp::Ordering::is_gt))) {
                seed_live.set(false);
            }
            seed_live.get()
        });
        let bound_of = |top: &BoundedProjectedTopN| live(top).map_or_else(|| TopBound::of(top), TopBound::clone);
        let refuse_group = |facts: &[Option<&crate::storage::GroupFacts<'_>>]| facts.first().copied().flatten().is_some_and(|facts| bound_of(&top.borrow()).admits_group(keys, facts) == Some(false));
        let mut admit = |block: &crate::storage::ProjectedBlock<'_, '_>, columns: &[usize]| -> EngineResult<bool> {
            let bound = bound_of(&top.borrow());
            Ok(bound.admits_block(keys, &block.columns[columns[0]]).unwrap_or_else(|| (0..block.rows).any(|row| !bound.rejects_cells(keys, |key| block.columns[columns[key]].get(row)))))
        };
        let Some(prefix_stats) = self.stream_slot_batches_gated(
            prefix,
            &key_fields,
            &[],
            true,
            Some((&key_fields[..], &mut admit, true, false, Some(&refuse_group))),
            &mut |runner, fields| {
                let positions = batch_positions.get_or_insert_with(|| positions_of(fields));
                let columns = positions.iter().map(|position| runner.output(*position)).collect::<Vec<_>>();
                let mut top = top.borrow_mut();
                let mut bound = bound_of(&top);
                for &row in &runner.selection {
                    let row = row as usize;
                    if bound.rejects(keys, &columns, row) {
                        continue;
                    }
                    let mut values: [Option<ProjectedValueRef<'_>>; MAX_KEYS] = [None, None, None, None];
                    for (value, column) in values.iter_mut().zip(&columns) {
                        *value = column.and_then(|column| column.value_ref(row));
                    }
                    let (id, version) = runner.id(row);
                    top.push_refs(keys, &KEY_SLOTS[..keys.len()], (id, version, part()), &values[..keys.len()]).map_err(EngineError::execution)?;
                    bound = bound_of(&top);
                }
                Ok(())
            },
            &mut |row| {
                let positions = positions.get_or_insert_with(|| positions_of(row.fields));
                let mut values: [Option<ProjectedValueRef<'_>>; MAX_KEYS] = [None, None, None, None];
                for (value, position) in values.iter_mut().zip(positions.iter()) {
                    *value = row.values[*position].as_ref().map(ProjectedValueRef::borrowed);
                }
                top.borrow_mut().push_refs(keys, &KEY_SLOTS[..keys.len()], (row.id, row.version, part()), &values[..keys.len()])
                    .map_err(EngineError::execution)
            }, parts,
        )?
        else {
            return Ok(None);
        };
        Ok(Some((top.into_inner(), prefix_stats)))
    }

    /// `distinct … | limit n` with no order asked (the order of rows without `sort` is not a contract): the first `n`
    /// distinct rows read, the scan stopped there. Rows mostly distinct are done after a few blocks; when they are
    /// mostly repeated, past [`DISTINCT_FIRST_SCAN`] rows read for each one wanted, `None`, and the bounded distinct
    /// runs instead (nothing was given to `visitor` yet).
    fn first_distinct_rows( &self, prefix: &PhysicalPlan, fields: &[crate::query::ExpressionFieldPath], limit: usize, source_strategy: ExecutionStrategy, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        let (mut seen, mut rows, mut scanned, mut outcome) = (std::collections::HashSet::<Arc<[u8]>>::new(), Vec::with_capacity(limit), 0usize, None::<bool>);
        let budget = limit.saturating_mul(DISTINCT_FIRST_SCAN).max(DISTINCT_FIRST_SCAN * 16);
        let streamed = self.stream_read_pipeline(prefix, &mut |stored| {
            scanned += 1;
            let row = ExecutionRow::from_stored(stored);
            let key = self.runtime.distinct_key(fields, row.document()).map_err(EngineError::execution)?;
            if seen.insert(key) {
                rows.push(row);
            }
            if rows.len() == limit || scanned >= budget {
                outcome = Some(rows.len() == limit);
                return Err(EngineError::execution(ExecutionError::evaluation("distinct: first rows found")));
            }
            Ok(())
        });
        match (streamed, outcome) {
            (_, Some(false)) | (Ok(None), _) => return Ok(None),
            (Err(_), Some(true)) | (Ok(Some(_)), _) => {}
            (Err(error), None) => return Err(error),
        }
        let returned = visit_all(visitor, rows)?;
        let strategies = ExecutionStrategies::default().with(source_strategy).with(ExecutionStrategy::InMemoryDistinct);
        Ok(Some(ExecutionStatistics::streamed_with_strategies(usize_to_u64_saturating(scanned), 0, returned, strategies)))
    }

    /// `distinct | limit n` on batches, whatever the key cardinality: the
    /// `n` smallest keys, each with its earliest row, then those rows
    /// reloaded in key order. A key is encoded field by field and a row is
    /// dropped once its key sorts after the largest key kept.
    fn try_batch_distinct_limited( &self, prefix: &PhysicalPlan, fields: &[crate::query::ExpressionFieldPath], limit: usize, memory: &StageMemory<'_>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        let crate::query::PhysicalAccess::CollectionScan { options } = prefix.source.access else {
            return Ok(None);
        };
        // Rows are reloaded by identity: each must come from one document.
        if !prefix.operators().iter().all(replays_one_row) {
            return Ok(None);
        }
        let reverse = matches!(options.direction(), crate::storage::ScanDirection::Reverse);
        // Full-document distinct reads every top-level field the collection
        // holds, under filters that keep documents whole.
        let whole_document = fields.is_empty();
        let catalog;
        let fields = if whole_document {
            if !prefix.operators().iter().all(|operator| matches!(operator, PhysicalOperator::Filter { .. })) {
                return Ok(None);
            }
            let read = self.storage.read().map_err(storage_engine_error)?;
            let Some(names) = read.top_level_fields(&prefix.source.collection).map_err(storage_engine_error)? else {
                return Ok(None);
            };
            let Ok(names) = names.iter().map(|name| crate::query::ExpressionFieldPath::new([name.as_str()])).collect::<Result<Vec<_>, _>>() else {
                return Ok(None);
            };
            catalog = names;
            &catalog[..]
        } else {
            fields
        };
        if fields.iter().any(|field| field.first() == "_id") {
            return Ok(None);
        }
        #[allow(clippy::too_many_arguments)]
        fn rejects<'v>(runtime: &crate::query::QueryRuntime, fields: &[crate::query::ExpressionFieldPath], limit: usize, kept: &BTreeMap<Box<[u8]>, (DocumentId, DocumentVersion)>, key: &mut Vec<u8>, rejected: &mut (Option<u64>, Vec<u8>), (dictionary, code): (u64, u32), present: Option<usize>, value: impl FnOnce() -> Option<ProjectedValueRef<'v>>) -> bool {
            let Some(count) = present.map_or(Some(0), |present| u8::try_from(present).ok().filter(|count| *count < u8::MAX)) else { return false };
            if rejected.0 != Some(dictionary) {
                rejected.0 = Some(dictionary);
                rejected.1.clear();
            }
            let code = code as usize;
            if code >= rejected.1.len() {
                rejected.1.resize(code + 1, u8::MAX);
            }
            if rejected.1[code] == count {
                return true;
            }
            // Later fields written missing: a key passing the frontier so
            // passes it with any values there. The cell is read only here,
            // once per code.
            if kept.len() < limit {
                return false;
            }
            let value = value();
            let passes = !runtime.write_bounded_distinct_key(fields, present, |index| if index == 0 { value.clone() } else { None }, kept.last_key_value().map(|(largest, _)| largest.as_ref()), key);
            if passes {
                rejected.1[code] = count;
            }
            passes
        }
        #[allow(clippy::too_many_arguments)]
        fn consider<'v>(runtime: &crate::query::QueryRuntime, fields: &[crate::query::ExpressionFieldPath], limit: usize, reverse: bool, kept: &mut BTreeMap<Box<[u8]>, (DocumentId, DocumentVersion)>, key: &mut Vec<u8>, present: Option<usize>, value: impl Fn(usize) -> Option<ProjectedValueRef<'v>>, locator: (DocumentId, DocumentVersion)) {
            let frontier = if kept.len() >= limit { kept.last_key_value().map(|(largest, _)| largest.as_ref()) } else { None };
            if !runtime.write_bounded_distinct_key(fields, present, value, frontier, key) {
                return;
            }
            match kept.get_mut(key.as_slice()) {
                Some(retained) => keep_earlier(retained, locator, reverse),
                None => {
                    kept.insert(Box::from(key.as_slice()), locator);
                    if kept.len() > limit {
                        kept.pop_last();
                    }
                }
            }
        }
        let positions_of = |available: &[crate::query::ExpressionFieldPath]| -> Option<Vec<usize>> { fields.iter().map(|field| available.iter().position(|other| other == field)).collect() };
        // The smallest keys of the rows of the scan's `parts` (all without), with the first row of each.
        let distinct = |parts: Option<&ScanParts<'_>>| -> EngineResult<Option<(BTreeMap<Box<[u8]>, (DocumentId, DocumentVersion)>, ExecutionStatistics)>> {
            let kept = std::cell::RefCell::new(BTreeMap::<Box<[u8]>, (DocumentId, DocumentVersion)>::new());
            let key = std::cell::RefCell::new(Vec::<u8>::with_capacity(128));
            // A first key field read as dictionary codes: a code whose component
            // passes the frontier rejects every row holding it (with as many
            // fields present) while its dictionary lasts, the frontier only
            // falling. Per code, the field count it was rejected with.
            let rejected = std::cell::RefCell::new((None::<u64>, Vec::<u8>::new()));
            // A block whose rows all hold rejected codes is not decoded further: a
            // whole document's field count must be known first.
            let mut admit = |block: &crate::storage::ProjectedBlock<'_, '_>, columns: &[usize]| -> EngineResult<bool> {
                let (Some(codes), true) = (block.codes[columns[0]], block.complete || !whole_document) else { return Ok(true) };
                let (kept, mut key, mut rejected) = (kept.borrow(), key.borrow_mut(), rejected.borrow_mut());
                let present = whole_document.then_some(fields.len());
                Ok(!codes.codes.iter().enumerate().all(|(row, code)| *code != crate::storage::BlockCodes::NONE && rejects(&self.runtime, fields, limit, &kept, &mut key, &mut rejected, (codes.dictionary, *code), present, || block.columns[columns[0]].get(row))))
            };
            let Some(statistics) = self.stream_slot_batches_gated(
                prefix,
                fields,
                fields,
                true,
                Some((fields, &mut admit, false, false, None)),
                &mut |runner, available| {
                    let Some(positions) = positions_of(available) else {
                        return Err(EngineError::execution(ExecutionError::evaluation("distinct fields are absent from the batch outputs")));
                    };
                    let columns = positions.iter().map(|position| runner.output(*position)).collect::<Vec<_>>();
                    let (mut kept, mut key, mut rejected) = (kept.borrow_mut(), key.borrow_mut(), rejected.borrow_mut());
                    for &row in &runner.selection {
                        let row = row as usize;
                        let present = whole_document.then(|| columns.iter().filter(|column| column.is_some_and(|column| column.tag(row) != crate::query::Tag::Missing)).count());
                        let value = |index: usize| columns[index].and_then(|column| column.value_ref(row));
                        if columns[0].and_then(|column| column.code(row)).is_some_and(|code| rejects(&self.runtime, fields, limit, &kept, &mut key, &mut rejected, code, present, || value(0))) {
                            continue;
                        }
                        consider(&self.runtime, fields, limit, reverse, &mut kept, &mut key, present, value, runner.id(row));
                    }
                    Ok(())
                },
                &mut |row| {
                    let Some(positions) = positions_of(row.fields) else {
                        return Err(EngineError::execution(ExecutionError::evaluation("distinct fields are absent from the slot row")));
                    };
                    let values = positions.iter().map(|position| row.values[*position].as_ref()).collect::<Vec<_>>();
                    let present = whole_document.then(|| values.iter().filter(|value| value.is_some()).count());
                    consider(&self.runtime, fields, limit, reverse, &mut kept.borrow_mut(), &mut key.borrow_mut(), present, |index| values[index].map(ProjectedValueRef::borrowed), (row.id, row.version));
                    Ok(())
                }, parts,
            )?
            else {
                return Ok(None);
            };
            Ok(Some((kept.into_inner(), statistics)))
        };
        // Each worker of a parallel scan its parts: a key among the smallest of all is among the smallest of each.
        let stages = self.scan_stages(prefix, memory)?;
        let (kept, statistics) = match self.on_scan_workers(prefix, &stages, &|_, parts| distinct(Some(parts)))? {
            Some((workers, statistics)) => {
                let mut kept = BTreeMap::new();
                for (key, locator) in workers.into_iter().flatten() {
                    match kept.entry(key) {
                        std::collections::btree_map::Entry::Vacant(entry) => drop(entry.insert(locator)),
                        std::collections::btree_map::Entry::Occupied(mut entry) => keep_earlier(entry.get_mut(), locator, reverse),
                    }
                }
                (kept.into_iter().take(limit).map(|(_, locator)| locator).collect::<Vec<_>>(), statistics)
            }
            None => match distinct(None)? {
                Some((kept, statistics)) => (kept.into_values().collect(), statistics),
                None => return Ok(None),
            },
        };
        let mut returned = 0u64;
        self.hydrate_replayed_each(prefix, kept.into_iter(), &mut |row| { returned += 1; visitor(row) })?;
        Ok(Some(distinct_statistics(&statistics, returned)))
    }

    /// In-memory `distinct` over batches: rows find their key in a
    /// [`crate::query::keys::KeyTable`] from typed cells, and the encoded key
    /// that orders the output is built once per key. Explicit top-level
    /// fields, or the fields a `select` leaves (whole-document distinct).
    /// The first row of each key (lowest identifier in scan direction) is
    /// loaded and replayed once at the end, unless only a `count` follows
    /// (`rows_unused`). Unbounded output only: a bounded one keeps its
    /// frontier of the smallest keys. `None` when the plan does not fit or
    /// the keys exceed `budget`.
    fn try_batch_distinct( &self, prefix: &PhysicalPlan, fields: &[crate::query::ExpressionFieldPath], memory: &StageMemory<'_>, output_limit: Option<usize>, rows_unused: bool, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        let crate::query::PhysicalAccess::CollectionScan { options } = prefix.source.access else {
            return Ok(None);
        };
        // Rows are reloaded by identity: each must come from one document.
        if !rows_unused && !prefix.operators().iter().all(replays_one_row) {
            return Ok(None);
        }
        let reverse = matches!(options.direction(), crate::storage::ScanDirection::Reverse);
        // Whole-document distinct after a final `select` of top-level fields:
        // the selected values are the key, read under the stages before it.
        let scan_prefix;
        let (scan, key_fields, names) = if fields.is_empty() {
            let operators = prefix.operators();
            let Some(PhysicalOperator::Select { fields: selected }) = operators.last() else { return Ok(None) };
            let mut names = selected.iter().map(|field| field.first()).collect::<Vec<_>>();
            names.sort_unstable();
            names.dedup();
            if names.len() != selected.len() || selected.iter().any(|field| field.len() != 1 || field.first() == "_id") {
                return Ok(None);
            }
            let kept = operators.len() - 1;
            scan_prefix = PhysicalPlan::new(prefix.source.clone(), operators[..kept].iter().cloned())
                .map_err(EngineError::physical_planning)?
                .with_source_access_negotiation(prefix.source_access_vector, prefix.projected_prefix_len.min(kept), prefix.source_projection_reuse);
            let Ok(paths) = names.iter().map(|name| crate::query::ExpressionFieldPath::new([*name])).collect::<Result<Vec<_>, _>>() else { return Ok(None) };
            (&scan_prefix, paths, Some(names))
        } else {
            if fields.iter().any(|field| field.first() == "_id") {
                return Ok(None);
            }
            (prefix, fields.to_vec(), None)
        };
        // A consumer that reads only key fields gets the keys as partial
        // documents: no row is reloaded, no locator kept.
        let partial = names.is_none() && !rows_unused && prefix.field_demand().is_some_and(|demand| demand.iter().all(|field| key_fields.contains(field)));
        // Rows only counted: the keys are counted, neither ordered nor handed on.
        let counted = rows_unused;
        let rows_unused = rows_unused || partial;
        type Locator = (DocumentId, DocumentVersion);
        let first = |locators: &mut Vec<Locator>, key: u32, locator: Locator| {
            match locators.get_mut(key as usize) {
                Some(kept) => keep_earlier(kept, locator, reverse),
                None => locators.push(locator),
            }
        };
        let positions_of = |fields: &[crate::query::ExpressionFieldPath]| -> Option<Vec<usize>> { key_fields.iter().map(|key| fields.iter().position(|field| field == key)).collect() };
        // The keys of the rows of the scan's `parts` (all without), and the first row of each; `None` past `memory`.
        let distinct = |memory: &StageMemory<'_>, parts: Option<&ScanParts<'_>>| -> EngineResult<Option<((crate::query::keys::KeyTable, Vec<Locator>), ExecutionStatistics)>> {
            let table = std::cell::RefCell::new(crate::query::keys::KeyTable::new(key_fields.len()));
            let locators = std::cell::RefCell::new(Vec::<Locator>::new());
            let exceeded = std::cell::Cell::new(false);
            let over = |table: &crate::query::keys::KeyTable| !memory.fits(table.bytes().saturating_add(table.len().saturating_mul(32)));
            let mut batch_positions: Option<Option<Vec<usize>>> = None;
            let mut row_positions: Option<Option<Vec<usize>>> = None;
            let mut keys = Vec::new();
            let Some(statistics) = self.stream_slot_batches_gated(
                scan,
                &key_fields,
                &key_fields,
                !rows_unused,
                None,
                &mut |runner, fields| {
                    if exceeded.get() {
                        return Ok(());
                    }
                    let Some(positions) = batch_positions.get_or_insert_with(|| positions_of(fields)) else {
                        exceeded.set(true);
                        return Ok(());
                    };
                    let columns = positions.iter().map(|position| runner.output(*position)).collect::<Vec<_>>();
                    let mut table = table.borrow_mut();
                    table.batch(&columns, &runner.selection, &mut keys);
                    if !rows_unused {
                        let mut locators = locators.borrow_mut();
                        for (key, row) in keys.iter().zip(&runner.selection) {
                            first(&mut locators, *key, runner.id(*row as usize));
                        }
                    }
                    exceeded.set(over(&table));
                    if exceeded.get() {
                        abandon_scan();
                    }
                    Ok(())
                },
                &mut |row| {
                    if exceeded.get() {
                        return Ok(());
                    }
                    let Some(positions) = row_positions.get_or_insert_with(|| positions_of(row.fields)) else {
                        exceeded.set(true);
                        return Ok(());
                    };
                    let values = positions.iter().map(|position| row.values[*position].as_ref().map(ProjectedValueRef::borrowed)).collect::<Vec<_>>();
                    let mut table = table.borrow_mut();
                    let key = table.row(&values);
                    if !rows_unused {
                        first(&mut locators.borrow_mut(), key, (row.id, row.version));
                    }
                    exceeded.set(over(&table));
                    if exceeded.get() {
                        abandon_scan();
                    }
                    Ok(())
                },
                parts,
            )?
            else {
                return Ok(None);
            };
            Ok((!exceeded.get()).then(|| ((table.into_inner(), locators.into_inner()), statistics)))
        };
        // Keys in output order: of selected fields, documents ordered by their present fields, by name.
        let write = |table: &crate::query::keys::KeyTable, key: u32, output: &mut Vec<u8>| match &names {
            Some(names) => table.write_document_key(key, names, output),
            None => table.write_key(key, output),
        };
        let sorted = |table: &crate::query::keys::KeyTable| -> Vec<u32> {
            let mut order = (0..table.len() as u32).collect::<Vec<_>>();
            match &names {
                _ if counted => order,
                Some(_) => {
                    let mut buffer = Vec::with_capacity(64);
                    let mut encoded = order.iter().map(|key| { write(table, *key, &mut buffer); (Box::<[u8]>::from(buffer.as_slice()), *key) }).collect::<Vec<_>>();
                    encoded.sort_unstable_by(|left, right| left.0.cmp(&right.0));
                    encoded.into_iter().map(|(_, key)| key).collect()
                }
                None => { table.sort_by_key(&mut order, |key| *key); order }
            }
        };
        // Each worker of a parallel scan its parts; their keys merged by ranges, on several threads.
        let stages = self.scan_stages(scan, memory)?;
        let workers = self.on_scan_workers(scan, &stages, &|stage, parts| distinct(stage, Some(parts)))?;
        // Merged while the merged keys can sit beside the workers'; else by the path that spills.
        let room = memory.query.held_bytes().saturating_mul(2) <= memory.query.limit;
        stages.iter().for_each(StageMemory::release);
        let (parts, statistics) = match workers {
            Some(_) if !room => return Ok(None),
            Some((workers, statistics)) => {
                let tables = workers.iter().map(|(table, _)| (table, (0..table.len() as u32).collect::<Vec<_>>())).collect::<Vec<_>>();
                let shares = key_ranges(&tables.iter().map(|(table, keys)| (*table, keys.as_slice())).collect::<Vec<_>>(), &write)?;
                let merged = on_threads(shares.first().map_or(0, Vec::len), &|partition| {
                    let (mut table, mut locators) = (crate::query::keys::KeyTable::new(key_fields.len()), Vec::new());
                    for ((worker, worker_locators), shares) in workers.iter().zip(&shares) {
                        for key in &shares[partition] {
                            let merged = table.absorb(worker, *key);
                            if !rows_unused {
                                first(&mut locators, merged, worker_locators[*key as usize]);
                            }
                        }
                    }
                    let order = sorted(&table);
                    Ok((table, order, locators))
                })?;
                drop_on_threads(workers);
                // The merged keys move to this stage, the workers' gone.
                memory.fits(merged.iter().map(|(table, _, _)| table.bytes().saturating_add(table.len().saturating_mul(32))).sum());
                (merged, statistics)
            }
            None => {
                let Some(((table, locators), statistics)) = distinct(memory, None)? else { return Ok(None) };
                let order = sorted(&table);
                (vec![(table, order, locators)], statistics)
            }
        };
        drop(stages);
        let keys = parts.iter().flat_map(|(table, order, locators)| order.iter().map(move |key| (table, locators, *key))).take(output_limit.unwrap_or(usize::MAX));
        let mut returned = 0u64;
        if counted {
            returned = usize_to_u64_saturating(keys.count());
            ROWS_COUNTED.with(|rows| rows.set(rows.get().saturating_add(returned)));
        } else if rows_unused {
            if partial {
                PARTIAL_DOCUMENTS_USED.with(|used| used.set(true));
            }
            for (ordinal, (table, _, key)) in keys.enumerate() {
                let id = DocumentId::synthetic(0x6469_7374, usize_to_u64_saturating(ordinal));
                let document = if partial { partial_document(&key_fields, &(0..key_fields.len()).map(|field| table.value(key, field).map(std::borrow::Cow::into_owned)).collect::<Vec<_>>()) } else { Document::new() };
                visitor(ExecutionRow::synthetic(crate::query::SyntheticDocument::new(id, Arc::new(document))))?;
                returned += 1;
            }
        } else {
            self.hydrate_replayed_each(prefix, keys.map(|(_, locators, key)| locators[key as usize]), &mut |row| { returned += 1; visitor(row) })?;
        }
        drop_on_threads(parts);
        Ok(Some(distinct_statistics(&statistics, returned)))
    }

    /// In-memory `group` over batches ([`BatchGroups`]): `None` when the
    /// prefix cannot run on batches, `Some(None)` when the groups exceed the
    /// working set.
    /// `group` on batches, slot rows or the prefix's output documents,
    /// whichever the prefix runs on; `Some(None)` when the groups exceed
    /// `budget`, `None` when the measures cannot fold densely.
    /// `unordered`: the stages after read the groups in any order ([`Self::reads_groups_unordered`]).
    #[allow(clippy::too_many_arguments)]
    fn try_batch_group( &self, prefix: &PhysicalPlan, keys: &[crate::query::ExpressionFieldPath], grouping_keys: &[crate::query::ExpressionFieldPath], required: &[crate::query::ExpressionFieldPath], memory: &StageMemory<'_>, group_limit: Option<usize>, top: GroupTop<'_>, unordered: bool, ) -> EngineResult<Option<(GroupRows, ExecutionStatistics)>> {
        let group_layout = ProjectedValueLayout::new(required.iter().cloned()).map_err(EngineError::execution)?;
        let key_indexes = group_layout.slots(grouping_keys).map_err(EngineError::execution)?;
        let dense = || -> EngineResult<Option<crate::query::DenseGroups>> { Ok(self.runtime.incremental_group_accumulator(keys).map_err(EngineError::execution)?.into_dense()) };
        let Some(template) = dense()? else {
            return Ok(None);
        };
        // A group whose measures take rows in any order is folded by the scan's workers, each its parts. Bounded,
        // each keeps the smallest keys it saw: a key among the smallest of all is among the smallest of each.
        let stages = if template.folds_blocks() { self.scan_stages(prefix, memory)? } else { Vec::new() };
        let (layout, indexes) = (&group_layout, &key_indexes[..]);
        // Workers that spill cut their groups into the same ranges of keys.
        let (bounds, handing) = (Arc::new(std::sync::OnceLock::new()), Arc::new(std::sync::OnceLock::new()));
        let folded = self.on_scan_workers(prefix, &stages, &|stage, parts| match dense()? {
            Some(template) => self.fold_batch_groups(prefix, grouping_keys, layout, indexes, BatchGroups { bounds: Some(Arc::clone(&bounds)), handing: Some(Arc::clone(&handing)), ..BatchGroups::new(template, keys, indexes, stage, group_limit, top) }, Some(parts)),
            None => Ok(None),
        })?;
        // Sums no longer exact would come out of another order than one scan's: the scan runs again on one thread.
        let exact = |groups: &BatchGroups<'_>| !groups.inexact && groups.dense.exact();
        // Merged in memory while the merged groups can sit beside the workers'; from runs otherwise.
        let room = || group_limit.is_none() && memory.query.held_bytes().saturating_mul(2) <= memory.query.limit;
        let mut folded = folded.filter(|(workers, _)| workers.iter().all(exact));
        if let Some((workers, statistics)) = &mut folded {
            // Many groups under a bounded sort on their fields are merged by partitions, on several threads.
            let folded = workers.iter().map(|groups| groups.group_keys.len() + groups.shuffled.as_ref().map_or(0, |shuffled| shuffled.rows)).sum::<usize>();
            // Workers that handed rows on hold them till their partitions merge them: none sits beside theirs.
            let handed = workers.iter().any(|worker| worker.shuffled.is_some());
            if let Some((sort, limit, names)) = top_cells(top).filter(|_| (handed || room()) && folded > RANGED_GROUPS && !workers.iter().any(BatchGroups::spilled)) {
                if let Some(rows) = BatchGroups::finish_partitioned(workers, memory, keys, indexes, sort, limit, &names)? {
                    drop_on_threads(std::mem::take(workers));
                    return Ok(Some((rows, *statistics)));
                }
            }
            // Otherwise the rows a worker handed on unfolded are folded by it, on its thread.
            std::thread::scope(|scope| {
                let folds = workers.iter_mut().filter(|worker| worker.shuffled.is_some()).map(|worker| scope.spawn(move || worker.unshuffle())).collect::<Vec<_>>();
                folds.into_iter().try_for_each(|fold| fold.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
            }).map_err(storage_engine_error)?;
        }
        if let Some((workers, statistics)) = folded.filter(|(workers, _)| workers.iter().all(exact)) {
            let folded = workers.iter().map(|groups| groups.group_keys.len()).sum::<usize>();
            // Without a sort after, or with an unbounded one on their own top-level fields, past a few groups, they
            // are merged by ranges of keys, on several threads, then sorted there.
            let sorted = top.filter(|(sort, limit)| limit.is_none() && sort.iter().all(|key| key.field.len() == 1 && key.field.first() != "_id")).map(|(sort, _)| sort);
            // The workers no longer grow: their reservations come down to what they hold.
            workers.iter().for_each(|worker| worker.memory.trim(worker.estimated_bytes.saturating_add(worker.table.bytes())));
            if (top.is_none() || sorted.is_some()) && room() && folded > RANGED_GROUPS && !workers.iter().any(BatchGroups::spilled) {
                if let Some(rows) = BatchGroups::finish_ranged(&workers, &dense, memory, keys, indexes, unordered && top.is_none())? {
                    drop_on_threads(workers);
                    let rows = match sorted { Some(sort) => rows.sort_parts(sort)?, None => rows };
                    return Ok(Some((rows, statistics)));
                }
            }
            let mut groups = BatchGroups::new(template, keys, indexes, memory, group_limit, top);
            groups.adopt(workers)?;
            if exact(&groups) {
                return Ok(Some((groups.finish(top)?, statistics)));
            }
        }
        let template = dense()?.expect("the group's measures fold densely");
        let Some((groups, statistics)) = self.fold_batch_groups(prefix, grouping_keys, &group_layout, &key_indexes, BatchGroups::new(template, keys, &key_indexes, memory, group_limit, top), None)? else {
            return Ok(None);
        };
        Ok(Some((groups.finish(top)?, statistics)))
    }

    /// The memory stages of the workers of a parallel scan of `prefix`'s collection, one per worker, from the
    /// query of `memory`; none when that scan reads on one thread ([`Self::on_scan_workers`]).
    fn scan_stages<'q>(&self, prefix: &PhysicalPlan, memory: &StageMemory<'q>) -> EngineResult<Vec<StageMemory<'q>>> {
        let parts = match prefix.source.access {
            crate::query::PhysicalAccess::CollectionScan { options } if options.limit().is_none() && scan_threads() > 1 && !self.is_virtual(&prefix.source.collection) => {
                let read = self.storage.read().map_err(storage_engine_error)?;
                read.shared().map_or(0, |shared| shared.scan_parts(&prefix.source.collection))
            }
            _ => 0,
        };
        Ok(if parts > 1 { (0..scan_threads().min(parts)).map(|_| memory.query.stage()).collect() } else { Vec::new() })
    }

    /// Runs `work` on the workers of a parallel scan of `prefix`'s collection, one per stage of `stages`
    /// ([`Self::scan_stages`]): each reads the parts it claims ([`ScanParts`]) of one snapshot until none is
    /// left. What every worker made, with the statistics of the whole scan; `None` without stages, or when a
    /// worker could not read its parts (the others then stop at their next part). Any consumer of a scan whose
    /// state merges, whatever the order of the rows, runs this way.
    fn on_scan_workers<'s, T: Send>(&self, prefix: &PhysicalPlan, stages: &'s [StageMemory<'_>], work: &(dyn Fn(&'s StageMemory<'_>, &ScanParts<'_>) -> EngineResult<Option<(T, ExecutionStatistics)>> + Sync)) -> EngineResult<Option<(Vec<T>, ExecutionStatistics)>> {
        if stages.is_empty() {
            return Ok(None);
        }
        let read = self.storage.read().map_err(storage_engine_error)?;
        let Some(shared) = read.shared() else { return Ok(None) };
        let collection = &prefix.source.collection;
        let made = on_parts(shared.as_ref(), collection, stages.len(), &|worker, parts| Ok(work(&stages[worker], parts)?.map(|made| (made, take_partial_documents_used()))))?;
        let Some(made) = made else { return Ok(None) };
        let (mut scanned, mut filtered, mut returned, mut strategies) = (0u64, 0u64, 0u64, ExecutionStrategies::default());
        let mut outputs = Vec::with_capacity(made.len());
        for ((output, statistics), partial) in made {
            (scanned, filtered, returned, strategies) = (scanned + statistics.scanned(), filtered + statistics.filtered(), returned + statistics.returned(), statistics.strategies());
            if partial {
                PARTIAL_DOCUMENTS_USED.with(|used| used.set(true));
            }
            outputs.push(output);
        }
        // Rows of the row groups pruned count as scanned and filtered out, as one scan counts them.
        let pruned = shared.count(collection).map_err(storage_engine_error)?.saturating_sub(scanned);
        Ok(Some((outputs, ExecutionStatistics::streamed_with_strategies(scanned + pruned, filtered + pruned, returned, strategies))))
    }

    /// Folds into `groups` the rows `prefix` gives of its scan (of the parts it claims, for a worker of a
    /// parallel scan): `None` when they cannot be read in batches.
    fn fold_batch_groups<'g>(&self, prefix: &PhysicalPlan, grouping_keys: &[crate::query::ExpressionFieldPath], group_layout: &ProjectedValueLayout, key_indexes: &[usize], groups: BatchGroups<'g>, parts: Option<&ScanParts<'_>>) -> EngineResult<Option<(BatchGroups<'g>, ExecutionStatistics)>> {
        let groups = std::cell::RefCell::new(groups);
        let positions_of = |fields: &[crate::query::ExpressionFieldPath]| -> EngineResult<Vec<usize>> {
            group_layout.expression_fields.iter().map(|field| fields.iter().position(|slot| slot == field))
                .collect::<Option<_>>()
                .ok_or_else(|| EngineError::execution(ExecutionError::evaluation("group input is absent from the rows")))
        };
        // A one-key group folds whole blocks; measures a lone `derive`
        // computes are computed on the block's typed columns.
        let fused = fused_derive(prefix, &group_layout.expression_fields);
        let mut fold_block = |block: &crate::storage::ProjectedBlock<'_, '_>, columns: &[usize]| -> EngineResult<bool> {
            let Some(fused) = &fused else {
                return groups.borrow_mut().push_block(block, columns).map_err(storage_engine_error).map(|()| false);
            };
            let sources = columns.iter().map(|column| &block.columns[*column]).collect::<Vec<_>>();
            // A measure `x + n` of an integer column is read as `x` shifted by
            // `n` when no row overflows (the block's bounds tell): no column
            // is computed. Never the key, whose values the groups take.
            let mut bounds = vec![None; sources.len()];
            let mut offsets = vec![0i64; fused.inputs.len()];
            let mut shifted = vec![None; fused.inputs.len()];
            let mut computed = Vec::with_capacity(fused.inputs.len());
            for (at, input) in fused.inputs.iter().enumerate() {
                let FusedInput::Kernel(kernel) = input else { continue };
                if let Some((source, offset)) = kernel.affine().filter(|_| at != key_indexes[0]) {
                    if let crate::storage::BlockColumn::Signed(values) = sources[source] {
                        let (low, high) = *bounds[source].get_or_insert_with(|| (values.iter().min().copied().unwrap_or(0), values.iter().max().copied().unwrap_or(0)));
                        if low.checked_add(offset).is_some() && high.checked_add(offset).is_some() {
                            (offsets[at], shifted[at]) = (offset, Some(source));
                            continue;
                        }
                    }
                }
                // A block the kernel cannot compute goes through the `derive`.
                let Some(column) = kernel.run(block.rows, &sources) else { return Ok(true) };
                computed.push(column);
            }
            let computed = computed.iter().map(crate::query::KernelColumn::block).collect::<Vec<_>>();
            let mut next = computed.iter();
            let inputs = fused.inputs.iter().zip(&shifted).map(|(input, shifted)| match (input, shifted) {
                (FusedInput::Source(source), _) | (FusedInput::Kernel(_), Some(source)) => sources[*source],
                (FusedInput::Kernel(_), None) => next.next().expect("one column per kernel"),
            }).collect::<Vec<_>>();
            // A source key keeps its dictionary codes; a computed one (`by 0 as all`) has none.
            let codes = match fused.inputs[key_indexes[0]] { FusedInput::Source(key) => block.codes[columns[key]], FusedInput::Kernel(_) => None };
            groups.borrow_mut().push_block_inputs(inputs[key_indexes[0]], codes, &inputs, &offsets).map_err(storage_engine_error).map(|()| false)
        };
        let gate_fields = fused.as_ref().map_or(&group_layout.expression_fields[..], |fused| &fused.sources[..]);
        // A bounded group leaves out, before they are loaded, the rows its frontier leaves out
        // ([`BatchGroups::frontier_rows`]): its first key field read from the block, a source field.
        let mut frontier = |block: &crate::storage::ProjectedBlock<'_, '_>, columns: &[usize]| -> EngineResult<bool> {
            let mut rows = Vec::new();
            if groups.borrow().frontier_rows(&block.columns[columns[0]], &mut rows) {
                CONSUMER_ROWS.with(|taken| *taken.borrow_mut() = Some(rows));
            }
            Ok(true)
        };
        let bounded = groups.borrow().limit.is_some() && fused.is_none();
        let gate = if bounded {
            Some((std::slice::from_ref(&group_layout.expression_fields[key_indexes[0]]), &mut frontier as BlockAdmit<'_>, true, false, None))
        } else {
            (key_indexes.len() == 1 && groups.borrow().limit.is_none() && groups.borrow().dense.folds_blocks()).then_some((gate_fields, &mut fold_block as BlockAdmit<'_>, false, fused.is_some(), None))
        };
        let Some(statistics) = self.stream_slot_batches_gated(
            prefix,
            &group_layout.expression_fields,
            grouping_keys,
            false,
            gate,
            &mut |runner, fields| {
                let columns = positions_of(fields)?.into_iter().map(|position| runner.output(position)).collect::<Vec<_>>();
                groups.borrow_mut().push_batch(&columns, &runner.selection).map_err(storage_engine_error)
            },
            &mut |row| {
                let values = positions_of(row.fields)?.into_iter().map(|position| row.values[position].as_ref().map(ProjectedValueRef::borrowed)).collect::<Vec<_>>();
                groups.borrow_mut().push(&values).map_err(storage_engine_error)
            }, parts,
        )?
        else {
            return Ok(None);
        };
        Ok(Some((groups.into_inner(), statistics)))
    }

    /// `group | by <constant> as k | min f | max g … | end`, one group whose
    /// every measure is a `min` or `max` of a top-level field: a row group
    /// whose statistics give each field's exact bounds (one kind of value, no
    /// deleted row) is folded from them, unread. The other row groups, and the
    /// rows outside segments, are read; each block is folded as its smallest
    /// and largest values. `None` when the shape does not apply.
    fn try_extremes_from_statistics(&self, prefix: &PhysicalPlan, keys: &[crate::query::ExpressionFieldPath], source_strategy: ExecutionStrategy, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>) -> EngineResult<Option<ExecutionStatistics>> {
        let crate::query::PhysicalAccess::CollectionScan { options } = prefix.source.access else { return Ok(None) };
        let Some(extremes) = crate::query::group_extremes(keys) else { return Ok(None) };
        let (grouping_keys, required) = crate::query::group_field_layout(keys).map_err(EngineError::execution)?;
        let (Some(fused), [key]) = (fused_derive(prefix, &required), &grouping_keys[..]) else { return Ok(None) };
        let key_value = match required.iter().position(|field| field == key).map(|at| &fused.inputs[at]) {
            Some(FusedInput::Kernel(crate::query::BlockKernel::Signed(value))) => Value::signed(*value),
            Some(FusedInput::Kernel(crate::query::BlockKernel::Float(value))) => Value::float(*value).map_err(|error| EngineError::execution(ExecutionError::evaluation(error.to_string())))?,
            _ => return Ok(None),
        };
        let read = self.storage.read().map_err(storage_engine_error)?;
        if !read.supports_projected_blocks() {
            return Ok(None);
        }
        let fields = extremes.iter().map(|(field, _)| crate::FieldPath::parse(field.first()).map_err(|error| EngineError::execution(ExecutionError::evaluation(error.to_string())))).collect::<EngineResult<Vec<_>>>()?;
        let accumulator = std::cell::RefCell::new(self.runtime.incremental_group_accumulator(keys).map_err(EngineError::execution)?);
        let (folded, failure, scanned) = (std::cell::Cell::new(false), std::cell::RefCell::new(None), std::cell::Cell::new(0u64));
        // Folds one row holding each field's value (`None`: the row lacks it).
        let push = |values: &[Option<Value>]| {
            if values.iter().all(Option::is_none) || failure.borrow().is_some() {
                return;
            }
            let mut document = Document::new();
            document.insert(key.first(), key_value.clone());
            for ((field, _), value) in extremes.iter().zip(values) {
                if let Some(value) = value { document.insert(field.first(), value.clone()); }
            }
            folded.set(true);
            if let Err(error) = accumulator.borrow_mut().push(&document) { *failure.borrow_mut() = Some(error); }
        };
        let skip = |facts: &[Option<crate::storage::GroupFacts<'_>>]| -> bool {
            let Some(bounds) = facts.iter().map(|facts| facts.as_ref().and_then(exact_bounds)).collect::<Option<Vec<_>>>() else { return false };
            push(&bounds.iter().map(|bounds| bounds.as_ref().map(|(low, _)| low.clone())).collect::<Vec<_>>());
            push(&bounds.iter().map(|bounds| bounds.as_ref().map(|(_, high)| high.clone())).collect::<Vec<_>>());
            true
        };
        read.scan_projected_blocks_each(&prefix.source.collection, options.without_locators(), &fields, &skip, None, &mut |block| {
            scanned.set(scanned.get() + block.rows as u64);
            match block.columns.iter().map(|column| block_extremes(column, block.rows)).collect::<Option<Vec<_>>>() {
                Some(bounds) => {
                    push(&bounds.iter().map(|bounds| bounds.as_ref().map(|(low, _)| low.to_value())).collect::<Vec<_>>());
                    push(&bounds.iter().map(|bounds| bounds.as_ref().map(|(_, high)| high.to_value())).collect::<Vec<_>>());
                }
                None => (0..block.rows).for_each(|row| push(&block.columns.iter().map(|column| column.get(row).map(|value| value.to_value())).collect::<Vec<_>>())),
            }
            Ok(failure.borrow().is_none())
        }).map_err(storage_engine_error)?;
        if let Some(error) = failure.into_inner() {
            return Err(EngineError::execution(error));
        }
        let mut returned = 0;
        if folded.get() {
            visitor(ExecutionRow::synthetic(accumulator.into_inner().finish(1).map_err(EngineError::execution)?))?;
            returned = 1;
        }
        let strategies = ExecutionStrategies::default().with(source_strategy).with(ExecutionStrategy::InMemoryGroup);
        Ok(Some(ExecutionStatistics::streamed_with_strategies(scanned.get(), scanned.get().saturating_sub(returned), returned, strategies)))
    }

    /// Whether the stages after a `group`, `rest`, read its groups in any order: a `group` reading no `_id`
    /// whose measures take rows in any order ([`crate::query::DenseGroups::folds_blocks`]).
    fn reads_groups_unordered(&self, rest: &[PhysicalOperator]) -> bool {
        let Some(PhysicalOperator::Group { keys, .. }) = rest.first() else { return false };
        crate::query::group_field_layout(keys).is_ok_and(|(_, required)| required.iter().all(|field| field.first() != "_id"))
            && self.runtime.incremental_group_accumulator(keys).ok().and_then(|accumulator| accumulator.into_dense()).is_some_and(|dense| dense.folds_blocks())
    }

    fn try_in_memory_incremental_group( &self, prefix: &PhysicalPlan, keys: &[crate::query::ExpressionFieldPath], memory: &StageMemory<'_>, group_limit: Option<usize>, top: GroupTop<'_>, unordered: bool, ) -> EngineResult<Option<(GroupRows, ExecutionStatistics)>> {
        // Rejects keys the group accumulator cannot hold before any scan.
        self.runtime.incremental_group_accumulator(keys).map_err(EngineError::execution)?;

        let (grouping_keys, required_input_fields) =
            crate::query::group_field_layout(keys).map_err(EngineError::execution)?;
        self.try_batch_group(prefix, keys, &grouping_keys, &required_input_fields, memory, group_limit, top, unordered)
    }

    /// Streams a governed blocking read plan without materializing its full input or output.
    ///
    /// Executes supported governed blocking shapes after a fully streaming prefix.
    ///
    /// A downstream linear bound is consumed generically; concrete sort, distinct and group
    /// algorithms remain local to the executor. External runs keep blocking work inside the
    /// governed memory budget.
    pub fn stream_governed_blocking_pipeline( &self, physical: &PhysicalPlan, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        if let Some(view) = self.temporal_view(physical)? {
            return view.stream_governed_blocking_pipeline(physical, visitor);
        }
        if !self.supports_governed_blocking_streaming(physical) {
            return Ok(None);
        }
        let shape = governed_shape(physical.operators()).expect("governed support check guarantees a shape");
        take_partial_documents_used();

        // The streaming tail (`select`, `skip`, `first`, `unwind`, a terminal
        // `count`, …) runs row by row on the core's output. A leading `skip`/
        // bound of the tail was already pushed into the core as a row limit.
        // Later blocking stages take the tail's rows, each in turn.
        let memory = QueryMemory::new(&self.memory_governor);
        let mut stages = self.later_stages(shape.rest, &memory)?;
        let mut chain = StreamingRowChain::new(shape.tail);
        let mut counted = 0u64;
        let mut delivered = 0u64;
        ROWS_COUNTED.with(|rows| rows.set(0));
        let mut open = !chain.has_empty_bound();
        let shared = if shape.tail.is_empty() && shape.rest.is_empty() && shape.count_alias.is_some() { self.try_shared_union_count(physical, &shape)? } else { None };
        let visitor = std::cell::RefCell::new(visitor);
        // The stages after a `group` run on its groups read as a collection ([`grouped`]).
        let grouped = std::cell::Cell::new(false);
        let groups_source = crate::query::PhysicalSource::collection_scan(CollectionId::parse(grouped::GROUPS).map_err(storage_engine_error)?);
        let rest = Some(&physical.operators()[shape.core_end..]).filter(|after| !after.is_empty())
            .and_then(|after| PhysicalPlan::new(groups_source, after.iter().cloned()).ok())
            .filter(|rest| rest.is_memory_streaming() || self.supports_governed_blocking_streaming(rest));
        let mut after_groups = |groups: grouped::Groups| -> EngineResult<ExecutionStatistics> {
            grouped.set(true);
            let rest = rest.as_ref().expect("stages after the group");
            // The stages after the `group` run as a query of their own: what the `group` used stays noted.
            let partial = take_partial_documents_used();
            let statistics = self.view(Arc::new(grouped::GroupedStorage { store: Arc::clone(&self.storage), groups })).stream_rows(rest, None, |row| (visitor.borrow_mut())(row));
            PARTIAL_DOCUMENTS_USED.with(|used| used.set(used.get() || partial));
            statistics
        };
        let after = rest.is_some().then_some(&mut after_groups as &mut dyn FnMut(grouped::Groups) -> EngineResult<ExecutionStatistics>);
        let mut last = |row: ExecutionRow| -> EngineResult<()> {
            if shape.count_alias.is_some() {
                counted = counted.saturating_add(1);
                return Ok(());
            }
            (visitor.borrow_mut())(row)?;
            delivered = delivered.saturating_add(1);
            Ok(())
        };
        let shared_count = shared.as_ref().map(|(count, _)| *count);
        let statistics = if let Some((_, statistics)) = shared {
            Some(statistics)
        } else {
            let mut tail_visitor = |row: ExecutionRow| -> EngineResult<()> {
                if !open {
                    return Ok(());
                }
                let mut failure = None;
                let driven = self.drive_streaming_row(&mut chain, 0, row, None, &mut |row| {
                    // An engine error comes back as it is, not reworded.
                    self.feed_later(&mut stages, row, None, &mut last).map_err(|error| {
                        let storage = backend_storage_error(&error);
                        failure = Some(error);
                        storage
                    })
                });
                open = match (driven, failure) {
                    (Ok(open), _) => open,
                    (Err(_), Some(error)) => return Err(error),
                    (Err(error), None) => return Err(storage_engine_error(error)),
                };
                Ok(())
            };
            let statistics = self.stream_governed_core(physical, &shape, &memory, after, &mut tail_visitor)?;
            if grouped.get() {
                return Ok(statistics.map(|statistics| if take_partial_documents_used() { ExecutionStatistics::streamed_with_strategies(statistics.scanned(), statistics.filtered(), statistics.returned(), statistics.strategies().with(ExecutionStrategy::PartialDocuments)) } else { statistics }));
            }
            if statistics.is_some() {
                self.finish_later(&mut stages, None, &mut last)?;
            }
            statistics
        };
        drop(last);
        counted = shared_count.unwrap_or(counted).saturating_add(ROWS_COUNTED.with(|rows| rows.replace(0)));
        let Some(mut statistics) = statistics else {
            return Ok(None);
        };
        if take_partial_documents_used() {
            statistics = ExecutionStatistics::streamed_with_strategies(
                statistics.scanned(),
                statistics.filtered(),
                statistics.returned(),
                statistics.strategies().with(ExecutionStrategy::PartialDocuments),
            );
        }
        ensure_exact_rows(shape.tail, &chain.limit_remaining)?;
        sinks::ensure_later_exact_rows(&stages)?;
        if let Some(alias) = shape.count_alias {
            let document = Arc::new(Document::from_fields([(alias, Value::from(counted))]));
            let stored = StoredDocument::new(DocumentId::synthetic(0x0063_6f75_6e74, 1), DocumentVersion::INITIAL, document)
                .map_err(storage_engine_error)?;
            (visitor.borrow_mut())(ExecutionRow::from_stored(stored))?;
            delivered = 1;
        }
        if shape.tail.is_empty() && shape.rest.is_empty() && shape.count_alias.is_none() {
            return Ok(Some(statistics));
        }
        let (later_scanned, later_filtered, later_strategies) = sinks::later_statistics(&stages);
        Ok(Some(ExecutionStatistics::streamed_with_strategies(
            statistics.scanned().saturating_add(later_scanned),
            statistics.filtered().saturating_add(chain.filtered).saturating_add(later_filtered),
            delivered,
            later_strategies.iter().fold(statistics.strategies(), ExecutionStrategies::with),
        )))
    }

    /// `group` state spilled to sorted runs whenever it exceeds `budget`:
    /// from projected values when the prefix allows, from documents
    /// otherwise. External group is aggregate-first: bounded mergeable
    /// states stay in memory and compact partials are spilled.
    fn external_group_runs( &self, prefix: &PhysicalPlan, keys: &[crate::query::ExpressionFieldPath], memory: &StageMemory<'_>, spill: &SpillEngine, ) -> EngineResult<(Vec<SpillRun>, ExecutionStatistics)> {
        let mut partial_groups: HashMap<
            Arc<[u8]>,
            Box<dyn crate::query::IncrementalGroupAccumulator>,
        > = HashMap::new();
        let mut partial_bytes = 0usize;
        let mut runs = Vec::<SpillRun>::new();
        let (grouping_keys, _) =
            crate::query::group_field_layout(keys).map_err(EngineError::execution)?;
        let template = self.runtime.incremental_group_accumulator(keys).map_err(EngineError::execution)?;
        let prefix_stats = self
            .stream_read_pipeline(prefix, &mut |stored| {
                let row = ExecutionRow::from_stored(stored);
                let key = self
                    .runtime
                    .distinct_key(&grouping_keys, row.document())
                    .map_err(EngineError::execution)?;
                if !partial_groups.contains_key(key.as_ref()) {
                    let accumulator = new_group(self.runtime.as_ref(), keys, template.as_ref())?;
                    let estimate = group_state_estimate(key.len(), keys.len());
                    if !partial_groups.is_empty()
                        && memory.spills(partial_bytes.saturating_add(estimate))
                    {
                        flush_partial_group_run(
                            self.runtime.as_ref(),
                            keys,
                            spill,
                            &mut partial_groups,
                            &mut runs,
                        )?;
                        partial_bytes = 0;
                    }
                    partial_bytes = partial_bytes.saturating_add(estimate);
                    partial_groups.insert(key.clone(), accumulator);
                }
                partial_groups
                    .get_mut(key.as_ref())
                    .expect("partial group accumulator exists")
                    .push(row.document())
                    .map_err(EngineError::execution)
            })?
            .expect("validated streaming prefix");
        if !partial_groups.is_empty() {
            flush_partial_group_run(
                self.runtime.as_ref(),
                keys,
                spill,
                &mut partial_groups,
                &mut runs,
            )?;
        }
        Ok((runs, prefix_stats))
    }

    /// `… | union | on <same collection> | … | end | count` with row-local
    /// stages on both sides: one scan feeds both sides' batch programs.
    /// `None` when the shape does not apply or a batch aborts: the plan then
    /// runs as usual, scanning each side (nothing was emitted yet).
    fn try_shared_union_count( &self, physical: &PhysicalPlan, shape: &GovernedShape<'_>, ) -> EngineResult<Option<(u64, ExecutionStatistics)>> {
        let [PhysicalOperator::Union { collection, alias: None, pipeline }] = &physical.operators()[shape.blocking_index..shape.core_end] else {
            return Ok(None);
        };
        if !pipeline.operators().iter().all(is_row_operator) {
            return Ok(None);
        }
        let crate::query::PhysicalAccess::CollectionScan { options } = physical.source.access else {
            return Ok(None);
        };
        if *collection != physical.source.collection || options.limit().is_some() || self.is_virtual(&physical.source.collection) {
            return Ok(None);
        }
        let read = self.storage.read().map_err(storage_engine_error)?;
        let sides = [&physical.operators()[..shape.blocking_index], pipeline.operators()];
        let mut fields = Vec::new();
        for operators in sides {
            let Some(demand) = crate::query::source_field_demand(operators, Some(&[])).and_then(|demand| partial_source_fields(read.as_ref(), &demand)) else {
                return Ok(None);
            };
            for field in demand {
                if !fields.contains(&field) {
                    fields.push(field);
                }
            }
        }
        let programs = sides.map(|operators| crate::query::BatchProgram::compile(operators, &fields, &[]).map(Arc::new));
        let [Some(main), Some(branch)] = programs else {
            return Ok(None);
        };
        let layout = ProjectedValueLayout::new(fields).map_err(EngineError::execution)?;
        let mut runners = [crate::query::BatchRunner::new(main), crate::query::BatchRunner::new(branch)];
        let (rows, passed, aborted) = (std::cell::Cell::new(0u64), [std::cell::Cell::new(0u64), std::cell::Cell::new(0u64)], std::cell::Cell::new(false));
        let flush = |runners: &mut [crate::query::BatchRunner; 2]| {
            rows.set(rows.get() + runners[0].len() as u64);
            for (runner, passed) in runners.iter_mut().zip(&passed) {
                if runner.run().is_err() {
                    aborted.set(true);
                }
                passed.set(passed.get() + runner.selection.len() as u64);
                runner.clear();
            }
            !aborted.get()
        };
        read.scan_projected_row_refs_unordered_each(collection, options, &layout.storage_fields, &mut |id, version, values| {
            for runner in &mut runners {
                runner.push(id, version, values);
            }
            Ok(!runners[0].is_full() || flush(&mut runners))
        })
        .map_err(storage_engine_error)?;
        if !aborted.get() && !runners[0].is_empty() {
            flush(&mut runners);
        }
        if aborted.get() {
            return Ok(None);
        }
        let (rows, passed) = (rows.get(), [passed[0].get(), passed[1].get()]);
        PARTIAL_DOCUMENTS_USED.with(|used| used.set(true));
        let statistics = ExecutionStatistics::streamed_with_strategies(
            rows * 2,
            (rows - passed[0]) + (rows - passed[1]),
            passed[0] + passed[1],
            ExecutionStrategies::default().with(ExecutionStrategy::CollectionScan),
        );
        Ok(Some((passed[0] + passed[1], statistics)))
    }

    /// Runs the streaming prefix and the blocking core of a governed plan,
    /// emitting up to `shape.output_limit` rows to `visitor`.
    /// Under `after`, a lone unbounded `group` whose groups fit in memory hands
    /// them to it, which runs every stage after the `group` and returns their
    /// statistics; `visitor` then sees no row.
    fn stream_governed_core( &self, physical: &PhysicalPlan, shape: &GovernedShape<'_>, memory: &QueryMemory, after: Option<&mut dyn FnMut(grouped::Groups) -> EngineResult<ExecutionStatistics>>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<Option<ExecutionStatistics>> {
        let blocking_index = shape.blocking_index;
        let core = &physical.operators()[blocking_index..shape.core_end];
        let output_limit = shape.output_limit;

        let prefix = PhysicalPlan::new(
            physical.source.clone(),
            physical.operators()[..blocking_index].iter().cloned(),
        )
        .map_err(EngineError::physical_planning)?
        .with_source_access_negotiation(
            physical.source_access_vector,
            physical.projected_prefix_len.min(blocking_index),
            physical.source_projection_reuse,
        );
        // A core that does not keep its input order (sort, group, distinct,
        // pivot, sample, union), or a terminal count, lets the prefix read only
        // the fields the core and tail need, from an unordered cursor.
        let order_free = (shape.count_alias.is_some() && shape.rest.is_empty())
            || !matches!(core[0].execution_properties().order, crate::query::Order::Preserved);
        let consumer_demand = order_free
            .then(|| crate::query::source_field_demand(&physical.operators()[blocking_index..], None))
            .flatten();
        let prefix = if order_free { prefix.with_order_free_consumer(consumer_demand.clone()) } else { prefix };
        let source_strategy = match physical.source.access {
            crate::query::PhysicalAccess::CollectionScan { .. } => {
                ExecutionStrategy::CollectionScan
            }
            crate::query::PhysicalAccess::PrimaryKeyLookup { .. } => {
                ExecutionStrategy::PrimaryKeyLookup
            }
        };

        // A stage that retains at most N rows (`sample N`) keeps a reservoir of
        // N rows while the prefix streams; memory is bounded by N.
        if let Some(capacity) = core[0].execution_properties().retained_rows() {
            let core_reads = core[0].field_reads().unwrap_or_default();
            let (sampling_prefix, late) = retaining_prefix(&prefix, core_reads.clone());
            // Rows read as slots: the reservoir keeps identities only, and the
            // retained rows are loaded and replayed through the prefix. The
            // reservoir keeps rows whatever their values, so the stages that
            // end the prefix and are proven total run on retained rows only.
            // A prefix whose rows already carry a field demand (a consumer
            // after the sample) replays as well: hydrated rows are complete.
            if late || prefix.operators().iter().all(replays_one_row) {
                let read = self.storage.read().map_err(storage_engine_error)?;
                let start = sample_commuting_start(read.as_ref(), &prefix)?;
                let plain_scan = matches!(prefix.source.access, crate::query::PhysicalAccess::CollectionScan { options } if options.limit().is_none())
                    && !self.is_virtual(&prefix.source.collection);
                if start == 0 && plain_scan {
                    // Nothing runs before the reservoir: draw by position when
                    // the storage can, from the primary index otherwise,
                    // reading only the retained rows.
                    let drawn = read.sample_row_ids(&prefix.source.collection, capacity, crate::query::sample_seed()).map_err(storage_engine_error)?;
                    let (seen, mut locators) = match drawn {
                        Some(drawn) => drawn,
                        None => {
                            let mut reservoir = crate::query::Reservoir::new(capacity);
                            read.visit_row_ids(&prefix.source.collection, &mut |id, version| {
                                reservoir.push((id, version));
                                Ok(true)
                            })
                            .map_err(storage_engine_error)?;
                            (reservoir.seen, reservoir.into_items())
                        }
                    };
                    drop(read);
                    let dropped = seen.saturating_sub(capacity as u64);
                    if let Some(limit) = output_limit {
                        locators.truncate(limit);
                    }
                    let rows = self.hydrate_replayed(&prefix, locators)?;
                    let returned = visit_all(visitor, rows)?;
                    return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                        seen,
                        dropped,
                        returned,
                        ExecutionStrategies::default().with(source_strategy),
                    )));
                }
                drop(read);
                let sampled_prefix = if start < prefix.operators().len() {
                    PhysicalPlan::new(prefix.source.clone(), prefix.operators()[..start].iter().cloned())
                        .map_err(|error| EngineError::execution(ExecutionError::evaluation(error.to_string())))?
                } else {
                    prefix.clone()
                };
                let reservoir = std::cell::RefCell::new(crate::query::Reservoir::new(capacity));
                if let Some(prefix_stats) = self.stream_slot_batches(
                    &sampled_prefix,
                    &core_reads,
                    &[],
                    true,
                    &mut |runner, _| {
                        let mut reservoir = reservoir.borrow_mut();
                        for &row in &runner.selection {
                            reservoir.push(runner.id(row as usize));
                        }
                        Ok(())
                    },
                    &mut |row| {
                        reservoir.borrow_mut().push((row.id, row.version));
                        Ok(())
                    },
                )? {
                    let reservoir = reservoir.into_inner();
                    let dropped = reservoir.seen.saturating_sub(capacity as u64);
                    let mut locators = reservoir.into_items();
                    if let Some(limit) = output_limit {
                        locators.truncate(limit);
                    }
                    let rows = self.hydrate_replayed(&prefix, locators)?;
                    let returned = visit_all(visitor, rows)?;
                    return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                        prefix_stats.scanned(),
                        prefix_stats.filtered().saturating_add(dropped),
                        returned,
                        ExecutionStrategies::default().with(source_strategy),
                    )));
                }
            }
            let mut reservoir = crate::query::Reservoir::new(capacity);
            let prefix_stats = self
                .stream_read_pipeline(&sampling_prefix, &mut |stored| {
                    reservoir.push(ExecutionRow::from_stored(stored));
                    Ok(())
                })?
                .expect("validated streaming prefix");
            let dropped = reservoir.seen.saturating_sub(capacity as u64);
            let mut rows = reservoir.into_items();
            if let Some(limit) = output_limit {
                rows.truncate(limit);
            }
            if late && prefix_stats.strategies().contains(ExecutionStrategy::PartialDocuments) {
                rows = self.hydrate_replayed_rows(&prefix, rows)?;
            }
            let returned = visit_all(visitor, rows)?;
            return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                prefix_stats.scanned(),
                prefix_stats.filtered().saturating_add(dropped),
                returned,
                ExecutionStrategies::default().with(source_strategy),
            )));
        }

        // UNION and LOOKUP are bounded at the compound-stage boundary. UNION
        // streams both branches directly; LOOKUP only retains the matches for
        // the current outer row, which is the smallest semantic unit that must
        // exist in memory because the runtime attaches it as one result value.
        // PIVOT keeps one aggregate cell per (row key, column) while the
        // prefix streams; only that state, never the rows, is retained.
        if let [PhysicalOperator::Pivot { specification }] = core {
            let mut accumulator = self
                .runtime
                .incremental_pivot_accumulator(specification)
                .map_err(EngineError::execution)?;
            let (stage, runs) = (memory.stage(), std::cell::RefCell::new(Vec::new()));
            let over_budget = |accumulator: &mut dyn crate::query::IncrementalPivotAccumulator| spill_pivot(&stage, accumulator, &mut runs.borrow_mut());
            // Rows reach the accumulator as batches or slots when it folds
            // them; documents otherwise.
            let pivot_fields = specification
                .rows()
                .iter()
                .chain(specification.columns())
                .chain(specification.values().iter().map(|value| &value.field))
                .cloned()
                .collect::<Vec<_>>();
            let slot_stats = if accumulator.folds_refs() {
                // Batches: each pivot path is read from its output column.
                let accumulator = std::cell::RefCell::new(&mut accumulator);
                let groups = [specification.rows(), specification.columns()];
                let position = |fields: &[crate::query::ExpressionFieldPath], path: &crate::query::ExpressionFieldPath| fields.iter().position(|field| field == path);
                let keyed = specification.rows().iter().chain(specification.columns()).cloned().collect::<Vec<_>>();
                self.stream_slot_batches(
                    &prefix,
                    &pivot_fields,
                    &keyed,
                    false,
                    &mut |runner, fields| {
                        let columns = |paths: &[crate::query::ExpressionFieldPath]| paths.iter().map(|path| position(fields, path).and_then(|index| runner.output(index))).collect::<Vec<_>>();
                        let (rows, cols) = (columns(groups[0]), columns(groups[1]));
                        let values = specification.values().iter().map(|value| position(fields, &value.field).and_then(|index| runner.output(index))).collect::<Vec<_>>();
                        fn read<'c>(columns: &[Option<&'c crate::query::Column>], row: usize, out: &mut Vec<Option<ProjectedValueRef<'c>>>) {
                            out.clear();
                            out.extend(columns.iter().map(|column| column.and_then(|column| column.value_ref(row))));
                        }
                        let (mut row_refs, mut column_refs, mut value_refs) = (Vec::new(), Vec::new(), Vec::new());
                        let mut accumulator = accumulator.borrow_mut();
                        if accumulator.push_batch(&rows, &cols, &values, &runner.selection).map_err(EngineError::execution)? {
                            return over_budget(accumulator.as_mut());
                        }
                        for &row in &runner.selection {
                            let row = row as usize;
                            read(&rows, row, &mut row_refs);
                            read(&cols, row, &mut column_refs);
                            read(&values, row, &mut value_refs);
                            accumulator.push_refs(&row_refs, &column_refs, &value_refs).map_err(EngineError::execution)?;
                        }
                        over_budget(accumulator.as_mut())
                    },
                    &mut |row| {
                        let mut accumulator = accumulator.borrow_mut();
                        accumulator.push_slots(row.fields, row.values).map_err(EngineError::execution)?;
                        over_budget(accumulator.as_mut())
                    },
                )?
            } else if accumulator.folds_slots() {
                self.stream_slot_rows(&prefix, &pivot_fields, &mut |row| {
                    accumulator.push_slots(row.fields, row.values).map_err(EngineError::execution)?;
                    over_budget(accumulator.as_mut())
                })?
            } else {
                None
            };
            let prefix_stats = slot_stats.map_or_else(
                || {
                    self.stream_read_pipeline(&prefix, &mut |stored| {
                        accumulator.push(stored.document()).map_err(EngineError::execution)?;
                        over_budget(accumulator.as_mut())
                    })
                    .map(|statistics| statistics.expect("validated streaming prefix"))
                },
                Ok,
            )?;
            let runs = runs.into_inner();
            let returned = finish_pivot(accumulator, &runs, visitor)?;
            drop(stage);
            return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                prefix_stats.scanned(),
                prefix_stats.filtered(),
                returned,
                ExecutionStrategies::default()
                    .with(source_strategy)
                    .with(ExecutionStrategy::InMemoryPivot),
            )));
        }

        if let [core_operator] = core {
            match core_operator {
                PhysicalOperator::Union { collection, alias, pipeline } => {
                    let mut returned = 0u64;
                    let prefix_stats = self
                        .stream_read_pipeline(&prefix, &mut |stored| {
                            visitor(ExecutionRow::from_stored(stored))?;
                            returned = returned.saturating_add(1);
                            Ok(())
                        })?
                        .expect("validated streaming prefix");
                    // The branch rows meet the same consumer as the main rows. An
                    // aliased branch may name fields through the alias: read whole rows.
                    let branch_demand = (order_free && alias.is_none() && pipeline.operators().iter().all(is_row_operator))
                        .then(|| crate::query::source_field_demand(pipeline.operators(), consumer_demand.as_deref()))
                        .flatten();
                    let mut emit_branch = |row: ExecutionRow| {
                        visitor(row)?;
                        returned = returned.saturating_add(1);
                        Ok(())
                    };
                    let batched = match branch_demand {
                        Some(_) => self.stream_union_batches(collection, pipeline, consumer_demand.as_deref(), &mut emit_branch)?,
                        None => None,
                    };
                    let branch_stats = match batched {
                        Some(statistics) => statistics,
                        None => self.stream_bounded_secondary_pipeline(collection, pipeline, None, branch_demand.as_deref(), &mut emit_branch)?,
                    };
                    let strategies = ExecutionStrategies::default().with(source_strategy);
                    return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                        prefix_stats
                            .scanned()
                            .saturating_add(branch_stats.scanned()),
                        prefix_stats
                            .filtered()
                            .saturating_add(branch_stats.filtered()),
                        returned,
                        strategies,
                    )));
                }
                PhysicalOperator::Lookup { pipeline, .. } if sinks::runs_lookup_pipeline(pipeline) => {
                    let mut join = sinks::LookupJoin::new(core_operator, memory).expect("a lookup operator");
                    let mut returned = 0u64;
                    let mut join_row = |join: &mut sinks::LookupJoin<'_, '_>, stored: StoredDocument, filter: Option<&LookupKeyFilter>| -> EngineResult<()> {
                        visitor(join.join(self, ExecutionRow::from_stored(stored), filter)?)?;
                        returned = returned.saturating_add(1);
                        Ok(())
                    };
                    // Semi-join: a bounded outer side is read first, and the
                    // index keeps only joined rows that can match its keys.
                    let semi_join = join.equality().is_some_and(|equality| !equality.prefix && !equality.composite()) && prefix_row_bound(&prefix).is_some_and(|bound| bound <= SEMI_JOIN_MAX_OUTER_ROWS);
                    let prefix_stats = if semi_join {
                        let mut outer_rows = Vec::new();
                        let prefix_stats = self
                            .stream_read_pipeline(&prefix, &mut |stored| {
                                outer_rows.push(stored);
                                Ok(())
                            })?;
                        let equality = join.equality().expect("semi-join has an equality");
                        let mut filter = Some(LookupKeyFilter::default());
                        let no_inner = Document::new();
                        for stored in &outer_rows {
                            let fields = crate::query::LookupFields { inner: &no_inner, inner_alias: join.alias, outer: stored.document(), outer_alias: join.outer_alias };
                            match crate::query::ExpressionFieldResolver::resolve_field(&fields, equality.outer()) {
                                crate::query::SemanticValue::Present(value) => {
                                    if let Some(filter) = &mut filter {
                                        filter.insert(&value);
                                    }
                                }
                                // Every joined row is a candidate for a missing key.
                                crate::query::SemanticValue::Missing => filter = None,
                            }
                        }
                        for stored in outer_rows {
                            join_row(&mut join, stored, filter.as_ref())?;
                        }
                        prefix_stats
                    } else {
                        self.stream_read_pipeline(&prefix, &mut |stored| join_row(&mut join, stored, None))?
                    }
                        .expect("validated streaming prefix");
                    return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                        prefix_stats.scanned().saturating_add(join.scanned),
                        prefix_stats.filtered().saturating_add(join.filtered),
                        returned,
                        join.strategies(ExecutionStrategies::default().with(source_strategy)),
                    )));
                }
                _ => {}
            }
        }

        if let [PhysicalOperator::Sort { keys: sort_keys }, PhysicalOperator::Distinct {
            fields: distinct_fields,
        }] = core
        {
            let Some(limit) = output_limit else {
                return Ok(None);
            };
            let stage = memory.stage();
            let spill = SpillEngine::default();
            let mut chunk = Vec::<ExecutionRow>::new();
            let mut chunk_bytes = 0usize;
            let mut runs = Vec::<SpillRun>::new();
            let prefix_stats = self
                .stream_read_pipeline(&prefix, &mut |stored| {
                    let row = ExecutionRow::from_stored(stored);
                    push_bounded_sort_row(
                        self.runtime.as_ref(),
                        sort_keys,
                        &spill,
                        row,
                        &stage,
                        &mut chunk,
                        &mut chunk_bytes,
                        &mut runs,
                        "one sort-distinct row exceeds the governed query working set",
                    )
                })?
                .expect("validated streaming prefix");

            // Emitted rows pass to the stages after the core, which count them.
            let returned = if runs.is_empty() {
                stable_sort(self.runtime.as_ref(), sort_keys, &mut chunk)
                    .map_err(EngineError::execution)?;
                stage.release();
                emit_distinct_limited_rows(self.runtime.as_ref(), distinct_fields, limit, chunk.into_iter().map(Ok), visitor)?
            } else {
                if !chunk.is_empty() {
                    flush_sorted_run(
                        self.runtime.as_ref(),
                        sort_keys,
                        &spill,
                        &mut chunk,
                        &mut runs,
                    )
                    .map_err(EngineError::execution)?;
                }
                stage.release();
                let runtime = self.runtime.as_ref();
                let mut merge = merge_runs(&runs, SpillRun::reader, read_spilled_row)?;
                let merged = std::iter::from_fn(|| merge.pop_min(|left, right| row_before(runtime, sort_keys, left, right)).map_err(EngineError::execution).transpose());
                emit_distinct_limited_rows(runtime, distinct_fields, limit, merged, visitor)?
            };
            drop(stage);
            let strategies = ExecutionStrategies::default()
                .with(source_strategy)
                .with(if runs.is_empty() {
                    ExecutionStrategy::InMemorySort
                } else {
                    ExecutionStrategy::ExternalSort
                })
                .with(ExecutionStrategy::ExternalDistinct);
            return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                prefix_stats.scanned(),
                prefix_stats
                    .filtered()
                    .saturating_add(prefix_stats.returned().saturating_sub(returned)),
                returned,
                strategies,
            )));
        }

        if let [PhysicalOperator::Group { keys: group_keys, .. }, PhysicalOperator::Sort { keys: sort_keys }] = core {
            // Reuse the same governed in-memory group primitive used by GROUP
            // alone before choosing the external path. Chaining SORT/LIMIT must
            // not force spill when the grouped state already fits the contract.
            let group_memory = memory.stage();
            if let Some((mut grouped_rows, prefix_stats)) = self.try_in_memory_incremental_group(&prefix, group_keys, &group_memory, None, Some((&sort_keys[..], output_limit)), false)? {
                // Groups come sorted, and bounded, when the sort reads only
                // their own fields; else their rows are sorted here.
                let rows = if grouped_rows.sorted {
                    None
                } else if let Some(limit) = output_limit {
                    let mut top = BoundedTopN::new(limit);
                    for row in grouped_rows.by_ref() {
                        top.push_lazy(self.runtime.as_ref(), sort_keys, row?, execution_row_working_bytes).map_err(EngineError::execution)?;
                    }
                    Some(top.into_sorted_rows(self.runtime.as_ref(), sort_keys).map_err(EngineError::execution)?)
                } else {
                    let mut rows = grouped_rows.by_ref().collect::<EngineResult<Vec<_>>>()?;
                    stable_sort(self.runtime.as_ref(), sort_keys, &mut rows).map_err(EngineError::execution)?;
                    Some(rows)
                };
                group_memory.release();
                let group_strategy = grouped_rows.strategy();
                let returned = match rows {
                    Some(rows) => visit_all(visitor, rows)?,
                    None => visit_each(visitor, grouped_rows)?,
                };
                let strategies = ExecutionStrategies::default().with(source_strategy).with(group_strategy).with(if output_limit.is_some() { ExecutionStrategy::TopN } else { ExecutionStrategy::InMemorySort });
                return Ok(Some(streamed_after(&prefix_stats, returned, strategies)));
            }

            let spill = SpillEngine::default();
            let (group_runs, prefix_stats) = self.external_group_runs(&prefix, group_keys, &group_memory, &spill)?;
            // The partial groups are spilled: the sort takes their memory.
            drop(group_memory);
            let sort_memory = memory.stage();
            let (returned, sort_strategy) = if let Some(limit) = output_limit {
                let mut top = BoundedTopN::new(limit);
                merge_group_runs(
                    self.runtime.as_ref(),
                    group_keys,
                    &group_runs,
                    None,
                    &mut |row| {
                        top.push_lazy(self.runtime.as_ref(), sort_keys, row, |candidate| {
                            execution_row_working_bytes(candidate)
                        })
                        .map_err(EngineError::execution)?;
                        if !sort_memory.holds(top.live_bytes) {
                            return Err(EngineError::execution(ExecutionError::evaluation(
                                "group-sort Top-N candidates exceed the governed working set",
                            )));
                        }
                        Ok(())
                    },
                )?;
                let top = top
                    .into_sorted_rows(self.runtime.as_ref(), sort_keys)
                    .map_err(EngineError::execution)?;
                sort_memory.release();
                let returned = visit_all(visitor, top)?;
                (returned, ExecutionStrategy::TopN)
            } else {
                let mut sort_chunk = Vec::<ExecutionRow>::new();
                let mut sort_chunk_bytes = 0usize;
                let mut sort_runs = Vec::<SpillRun>::new();
                merge_group_runs(
                    self.runtime.as_ref(),
                    group_keys,
                    &group_runs,
                    None,
                    &mut |row| {
                        push_bounded_sort_row(
                            self.runtime.as_ref(),
                            sort_keys,
                            &spill,
                            row,
                            &sort_memory,
                            &mut sort_chunk,
                            &mut sort_chunk_bytes,
                            &mut sort_runs,
                            "one grouped row exceeds the governed sort working set",
                        )
                    },
                )?;
                sort_memory.release();
                if sort_runs.is_empty() {
                    stable_sort(self.runtime.as_ref(), sort_keys, &mut sort_chunk)
                        .map_err(EngineError::execution)?;
                    let returned = visit_all(visitor, sort_chunk)?;
                    (returned, ExecutionStrategy::InMemorySort)
                } else {
                    if !sort_chunk.is_empty() {
                        flush_sorted_run(
                            self.runtime.as_ref(),
                            sort_keys,
                            &spill,
                            &mut sort_chunk,
                            &mut sort_runs,
                        )
                        .map_err(EngineError::execution)?;
                    }
                    let returned = merge_sorted_runs(
                        self.runtime.as_ref(),
                        sort_keys,
                        &sort_runs,
                        None,
                        visitor,
                    )?;
                    (returned, ExecutionStrategy::ExternalSort)
                }
            };
            drop(sort_memory);
            let strategies = ExecutionStrategies::default()
                .with(source_strategy)
                .with(ExecutionStrategy::ExternalGroup)
                .with(sort_strategy);
            return Ok(Some(streamed_after(&prefix_stats, returned, strategies)));
        }

        match &core[0] {
            PhysicalOperator::Sort { keys } if output_limit.is_some() => {
                let limit = output_limit.expect("checked Top-N limit");
                if let Some((rows, statistics)) = self.try_slot_top_n(&prefix, keys, limit, &memory.stage())? {
                    for row in rows {
                        visitor(row)?;
                    }
                    return Ok(Some(statistics));
                }
                let stage = memory.stage();
                // Late materialization: when the prefix can be replayed on one
                // row, rank rows read as partial documents holding only what the
                // prefix and the sort keys read, then hydrate the winners.
                let (ranking_prefix, late) =
                    retaining_prefix(&prefix, keys.iter().map(|key| key.field.clone()).collect());
                let mut top = BoundedTopN::new(limit);
                let prefix_stats = self
                    .stream_read_pipeline(&ranking_prefix, &mut |stored| {
                        let row = ExecutionRow::from_stored(stored);
                        top.push_lazy(self.runtime.as_ref(), keys, row, |candidate| {
                            execution_row_working_bytes(candidate)
                        })
                        .map_err(EngineError::execution)?;
                        if !stage.holds(top.live_bytes) {
                            return Err(EngineError::execution(ExecutionError::evaluation(
                                "top-n candidates exceed the governed query working set",
                            )));
                        }
                        Ok(())
                    })?
                    .expect("validated streaming prefix");
                drop(stage);

                let mut top = top
                    .into_sorted_rows(self.runtime.as_ref(), keys)
                    .map_err(EngineError::execution)?;
                if late && prefix_stats.strategies().contains(ExecutionStrategy::PartialDocuments) {
                    top = self.hydrate_replayed_rows(&prefix, top)?;
                }
                let returned = visit_all(visitor, top)?;
                let strategies = prefix_stats.strategies().with(source_strategy).with(ExecutionStrategy::TopN);
                return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                    prefix_stats.scanned(),
                    prefix_stats
                        .filtered()
                        .saturating_add(prefix_stats.returned().saturating_sub(returned)),
                    returned,
                    strategies,
                )));
            }
            PhysicalOperator::Sort { keys } => {
                let stage = memory.stage();
                // A consumer that declares the fields it reads gets rows
                // holding them, as the prefix reads them: never reloaded
                // whole.
                let consumer_reads = prefix.field_demand().is_some();
                if let Some(statistics) = self.try_slot_sort(&prefix, keys, &stage, visitor)? {
                    return Ok(Some(statistics));
                }

                let spill = SpillEngine::default();
                let late_materialize = !consumer_reads
                    && self.storage.gets_cheaply()
                    && prefix
                        .operators()
                        .iter()
                        .all(|operator| matches!(operator, PhysicalOperator::Filter { .. }));
                let sort_fields = keys
                    .iter()
                    .map(|key| key.field.clone())
                    .collect::<Vec<_>>();
                let mut chunk = Vec::<ExecutionRow>::new();
                let mut chunk_bytes = 0usize;
                let mut runs = Vec::<SpillRun>::new();
                let prefix_stats = self
                    .stream_read_pipeline(&prefix, &mut |stored| {
                        let mut row = ExecutionRow::from_stored(stored);
                        if late_materialize {
                            let projected = self
                                .runtime
                                .apply_select(&sort_fields, row.document())
                                .map_err(EngineError::execution)?;
                            row.replace_document(projected, false);
                        }
                        push_bounded_sort_row(
                            self.runtime.as_ref(),
                            keys,
                            &spill,
                            row,
                            &stage,
                            &mut chunk,
                            &mut chunk_bytes,
                            &mut runs,
                            "one sort row exceeds the governed query working set",
                        )
                    })?
                    .expect("validated streaming prefix");

                let read = late_materialize
                    .then(|| self.storage.read())
                    .transpose()
                    .map_err(storage_engine_error)?;
                let collection = prefix.source.collection;
                let mut emit = |row: ExecutionRow| -> EngineResult<()> {
                    if let Some(read) = read.as_ref() {
                        let Some(stored) = read
                            .get(&collection, row.id())
                            .map_err(storage_engine_error)?
                        else {
                            return Ok(());
                        };
                        if stored.version() != row.version() {
                            return Ok(());
                        }
                        visitor(ExecutionRow::from_stored(stored))
                    } else {
                        visitor(row)
                    }
                };

                let mut returned = 0u64;
                if runs.is_empty() {
                    stable_sort(self.runtime.as_ref(), keys, &mut chunk)
                        .map_err(EngineError::execution)?;
                    // Emitted rows pass to the stages after the core, which
                    // count them.
                    stage.release();
                    for row in chunk {
                        emit(row)?;
                        returned = returned.saturating_add(1);
                    }
                } else {
                    if !chunk.is_empty() {
                        flush_sorted_run(
                            self.runtime.as_ref(),
                            keys,
                            &spill,
                            &mut chunk,
                            &mut runs,
                        )
                        .map_err(EngineError::execution)?;
                    }
                    stage.release();
                    returned =
                        merge_sorted_runs(self.runtime.as_ref(), keys, &runs, None, &mut emit)?;
                }
                drop(stage);
                let strategies =
                    ExecutionStrategies::default()
                        .with(source_strategy)
                        .with(if runs.is_empty() {
                            ExecutionStrategy::InMemorySort
                        } else {
                            ExecutionStrategy::ExternalSort
                        });
                return Ok(Some(streamed_after(&prefix_stats, returned, strategies)));
            }
            PhysicalOperator::Distinct { fields } => {
                let stage = memory.stage();
                let rows_unused = shape.tail.is_empty() && shape.rest.is_empty() && shape.count_alias.is_some();
                if let Some(statistics) = output_limit.filter(|limit| (1..=DISTINCT_FIRST_LIMIT).contains(limit)).map(|limit| self.first_distinct_rows(&prefix, fields, limit, source_strategy, visitor)).transpose()?.flatten() {
                    return Ok(Some(statistics));
                }
                // A bound keeps only its frontier of smallest keys: first for
                // a key of several fields, whose distinct tuples would
                // otherwise all be built; a one-field key finds its values
                // per dictionary code, faster.
                let limited = |visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>| output_limit.filter(|limit| *limit > 0).map(|limit| self.try_batch_distinct_limited(&prefix, fields, limit, &stage, visitor)).transpose().map(Option::flatten);
                if fields.len() > 1 {
                    if let Some(statistics) = limited(visitor)? {
                        return Ok(Some(statistics));
                    }
                }
                if let Some(statistics) = self.try_batch_distinct(&prefix, fields, &stage, output_limit, rows_unused, visitor)? {
                    return Ok(Some(statistics));
                }
                if let Some(statistics) = limited(visitor)? {
                    return Ok(Some(statistics));
                }
                let spill = SpillEngine::default();
                let mut chunk = Vec::<KeyedRow>::new();
                let mut chunk_bytes = 0usize;
                let mut runs = Vec::<SpillRun>::new();
                let prefix_stats = self
                    .stream_read_pipeline(&prefix, &mut |stored| {
                        let row = ExecutionRow::from_stored(stored);
                        let key = self
                            .runtime
                            .distinct_key(fields, row.document())
                            .map_err(EngineError::execution)?;
                        let estimated = key
                            .len()
                            .saturating_add(execution_row_working_bytes(&row).map_err(EngineError::execution)?);
                        if !stage.holds(estimated) {
                            return Err(EngineError::execution(ExecutionError::evaluation(
                                "one distinct row exceeds the governed query working set",
                            )));
                        }
                        if !chunk.is_empty()
                            && stage.spills(chunk_bytes.saturating_add(estimated))
                        {
                            flush_keyed_run(&spill, &mut chunk, &mut runs)?;
                            chunk_bytes = 0;
                        }
                        chunk_bytes = chunk_bytes.saturating_add(estimated);
                        chunk.push(KeyedRow { key, row });
                        Ok(())
                    })?
                    .expect("validated streaming prefix");
                // Rows that fit the working set are deduplicated in memory,
                // exactly as one spilled run would be.
                let (returned, strategy) = if runs.is_empty() {
                    chunk.sort_by(|left, right| left.key.cmp(&right.key));
                    chunk.dedup_by(|later, earlier| later.key == earlier.key);
                    let rows = chunk.into_iter().take(output_limit.unwrap_or(usize::MAX)).map(|keyed| keyed.row).collect();
                    stage.release();
                    (visit_all(visitor, rows)?, ExecutionStrategy::InMemoryDistinct)
                } else {
                    if !chunk.is_empty() {
                        flush_keyed_run(&spill, &mut chunk, &mut runs)?;
                    }
                    stage.release();
                    (merge_distinct_runs(&runs, output_limit, visitor)?, ExecutionStrategy::ExternalDistinct)
                };
                drop(stage);
                let strategies = ExecutionStrategies::default()
                    .with(source_strategy)
                    .with(strategy);
                return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                    prefix_stats.scanned(),
                    prefix_stats
                        .filtered()
                        .saturating_add(prefix_stats.returned().saturating_sub(returned)),
                    returned,
                    strategies,
                )));
            }
            PhysicalOperator::Group { keys, .. } => {
                if output_limit == Some(0) {
                    let strategies = ExecutionStrategies::default()
                        .with(source_strategy)
                        .with(ExecutionStrategy::InMemoryGroup);
                    return Ok(Some(ExecutionStatistics::streamed_with_strategies(
                        0, 0, 0, strategies,
                    )));
                }
                if after.is_none() {
                    if let Some(statistics) = self.try_extremes_from_statistics(&prefix, keys, source_strategy, visitor)? {
                        return Ok(Some(statistics));
                    }
                }
                let stage = memory.stage();
                // Groups handed whole to stages that read them in any order are left out of key order.
                let unordered = after.is_some() && output_limit.is_none() && shape.core_end - shape.blocking_index == 1 && self.reads_groups_unordered(&physical.operators()[shape.core_end..]);
                if let Some((grouped, prefix_stats)) = self.try_in_memory_incremental_group(&prefix, keys, &stage, output_limit, None, unordered)? {
                    // Emitted groups pass to the stages after the core, which
                    // count them.
                    stage.release();
                    let group_strategy = grouped.strategy();
                    let strategies = ExecutionStrategies::default().with(source_strategy).with(group_strategy);
                    let grouped = match (after, output_limit, shape.core_end - shape.blocking_index) {
                        (Some(after), None, 1) => match grouped.into_groups() {
                            Ok(groups) => {
                                let rest = after(groups)?;
                                let strategies = rest.strategies().iter().filter(|strategy| !matches!(strategy, ExecutionStrategy::CollectionScan | ExecutionStrategy::DirectCount)).fold(strategies, ExecutionStrategies::with);
                                return Ok(Some(ExecutionStatistics::streamed_with_strategies(prefix_stats.scanned(), prefix_stats.filtered().saturating_add(rest.filtered()), rest.returned(), strategies)));
                            }
                            Err(grouped) => grouped,
                        },
                        _ => grouped,
                    };
                    let returned = visit_each(visitor, grouped.take(output_limit.unwrap_or(usize::MAX)))?;
                    return Ok(Some(streamed_after(&prefix_stats, returned, strategies)));
                }

                let spill = SpillEngine::default();
                let (runs, prefix_stats) = self.external_group_runs(&prefix, keys, &stage, &spill)?;
                drop(stage);
                let returned = merge_group_runs(
                    self.runtime.as_ref(),
                    keys,
                    &runs,
                    output_limit,
                    visitor,
                )?;
                let strategies = ExecutionStrategies::default()
                    .with(source_strategy)
                    .with(ExecutionStrategy::ExternalGroup);
                return Ok(Some(streamed_after(&prefix_stats, returned, strategies)));
            }
            _ => {}
        }

        Ok(None)
    }

    /// Whether `collection` is a system collection built on demand (`_memory`, …).
    fn is_virtual(&self, collection: &CollectionId) -> bool {
        !self.bound && matches!(collection.as_str(), vcollections::INDEX_OBSERVATIONS | vcollections::MEMORY | vcollections::MEMORY_EVENTS | vcollections::QUERY_MEMORY | vcollections::COMMITS)
    }

    /// The storage holding the system collection `physical` reads, built now.
    fn system_collection_storage( &self, physical: &PhysicalPlan, ) -> EngineResult<Option<MemoryStorage>> {
        let collection = &physical.source.collection;
        if !self.is_virtual(collection) {
            return Ok(None);
        }
        let storage = match collection.as_str() {
            vcollections::INDEX_OBSERVATIONS => self.index_observations_storage()?,
            vcollections::MEMORY => self.memory_storage()?,
            vcollections::MEMORY_EVENTS => self.memory_events_storage()?,
            vcollections::QUERY_MEMORY => self.query_memory_storage()?,
            vcollections::COMMITS => self.commits_storage()?,
            _ => return Ok(None),
        };

        if physical.is_write() {
            return Err(EngineError::execution(
                ExecutionError::unsupported_operator(
                    "system-collection-write",
                    format!("{} is read-only", collection.as_str()),
                ),
            ));
        }

        Ok(Some(storage))
    }

    fn memory_storage(&self) -> EngineResult<MemoryStorage> {
        let storage = MemoryStorage::new();
        let collection = CollectionId::parse(vcollections::MEMORY).map_err(storage_engine_error)?;
        let snapshot = self.memory_governor.snapshot();
        let event_snapshot = self.memory_governor.event_snapshot();
        let spill = crate::spill::stats_snapshot();
        let process = snapshot.process;
        let profile = self.memory_governor.profile();
        let (pressure_state, soft_limit_bytes, hard_limit_bytes) = match self.memory_governor.process_pressure() {
            ProcessMemoryPressure::Unlimited => ("unlimited", None, None),
            ProcessMemoryPressure::Unavailable { limit_bytes } => ("unavailable", None, Some(limit_bytes)),
            ProcessMemoryPressure::Normal { soft_limit_bytes, hard_limit_bytes, .. } => ("normal", Some(soft_limit_bytes), Some(hard_limit_bytes)),
            ProcessMemoryPressure::Soft { soft_limit_bytes, hard_limit_bytes, .. } => ("soft", Some(soft_limit_bytes), Some(hard_limit_bytes)),
            ProcessMemoryPressure::Hard { soft_limit_bytes, hard_limit_bytes, .. } => ("hard", Some(soft_limit_bytes), Some(hard_limit_bytes)),
        };
        let pressure_bytes = process.map(|p| p.pressure_bytes(snapshot.current_bytes));
        let over_limit = |bytes: Option<usize>, limit: Option<usize>, headroom: bool| match (bytes, limit) {
            (Some(bytes), Some(limit)) => Some(if headroom { limit.saturating_sub(bytes) } else { bytes.saturating_sub(limit) }),
            _ => None,
        };
        let mut transaction = storage.begin().map_err(storage_engine_error)?;

        let global = Document::from_fields([
            ("scope", Value::from("global")),
            ("class", Value::from("all")),
            ("profile", Value::from(profile.effective_profile_label())),
            ("base_profile", Value::from(profile.profile.as_str())),
            ("profile_scaled", Value::from(profile.is_scaled())),
            ("process_limit_bytes", optional_usize_value(profile.process_limit_bytes)),
            ("runtime_reserve_bytes", usize_value(profile.runtime_reserve_bytes)),
            ("managed_budget_bytes", optional_usize_value(profile.managed_budget_bytes)),
            ("limit_bytes", optional_usize_value(snapshot.limit_bytes)),
            ("current_bytes", usize_value(snapshot.current_bytes)),
            ("peak_bytes", usize_value(snapshot.peak_bytes)),
            ("available_bytes", optional_usize_value(snapshot.available_bytes)),
            ("active_reservations", usize_value(snapshot.active_reservations)),
            ("failed_reservations", Value::from(snapshot.failed_reservations)),
            ("event_capacity", usize_value(event_snapshot.capacity)),
            ("dropped_events", Value::from(event_snapshot.dropped_events)),
            ("pressure_state", Value::from(pressure_state)),
            ("soft_limit_bytes", optional_usize_value(soft_limit_bytes)),
            ("hard_limit_bytes", optional_usize_value(hard_limit_bytes)),
            ("rss_bytes", optional_usize_value(process.map(|p| p.rss_bytes))),
            ("anonymous_bytes", optional_usize_value(process.map(|p| p.anonymous_bytes))),
            ("non_anonymous_rss_bytes", optional_usize_value(process.map(super::memory::ProcessMemorySnapshot::non_anonymous_rss_bytes))),
            ("process_pressure_bytes", optional_usize_value(pressure_bytes)),
            ("unmanaged_bytes", optional_usize_value(process.map(|p| p.unmanaged_bytes))),
            ("memory_enforcement", Value::from("managed")),
            ("rss_enforced", Value::from(false)),
            ("process_headroom_bytes", optional_usize_value(over_limit(pressure_bytes, hard_limit_bytes, true))),
            ("process_pressure_over_limit_bytes", optional_usize_value(over_limit(pressure_bytes, hard_limit_bytes, false))),
            ("rss_over_limit_bytes", optional_usize_value(over_limit(process.map(|p| p.rss_bytes), hard_limit_bytes, false))),
            ("spill_runs_created", Value::from(spill.runs_created)),
            ("spill_runs_active", Value::from(spill.runs_active)),
            ("spill_runs_peak_active", Value::from(spill.runs_peak_active)),
            ("spill_runs_deleted", Value::from(spill.runs_deleted)),
            ("spill_records_written", Value::from(spill.records_written)),
            ("spill_payload_bytes_written", Value::from(spill.payload_bytes_written)),
            ("spill_framing_bytes_written", Value::from(spill.framing_bytes_written)),
            ("spill_bytes_written", Value::from(spill.payload_bytes_written.saturating_add(spill.framing_bytes_written))),
            ("spill_records_read", Value::from(spill.records_read)),
            ("spill_payload_bytes_read", Value::from(spill.payload_bytes_read)),
            ("spill_live_bytes", Value::from(spill.live_bytes)),
            ("spill_peak_live_bytes", Value::from(spill.peak_live_bytes)),
            ("spill_create_us", Value::from(spill.create_us)),
            ("spill_flush_us", Value::from(spill.flush_us)),
            ("spill_sync_us", Value::from(spill.sync_us)),
        ]);
        // Class rows share the global schema; fields without a per-class meaning stay null.
        let class_template = Document::from_fields(global.keys().map(|name| (name.clone(), Value::Null)));
        insert_virtual_document(transaction.as_mut(), &collection, DocumentId::synthetic(0x6d65_6d6f_7279, 0), global)?;

        for (ordinal, class) in snapshot.classes.into_iter().enumerate() {
            let mut document = class_template.clone();
            document.extend([
                ("scope", Value::from("class")),
                ("class", Value::from(class.class.as_str())),
                ("current_bytes", usize_value(class.current_bytes)),
                ("peak_bytes", usize_value(class.peak_bytes)),
                ("active_reservations", usize_value(class.active_reservations)),
                ("failed_reservations", Value::from(class.failed_reservations)),
            ]);
            insert_virtual_document(transaction.as_mut(), &collection, DocumentId::synthetic(0x6d65_6d63_6c61, usize_to_u64_saturating(ordinal)), document)?;
        }

        transaction.commit().map_err(storage_engine_error)?;
        Ok(storage)
    }

    fn query_memory_storage(&self) -> EngineResult<MemoryStorage> {
        let storage = MemoryStorage::new();
        let collection = CollectionId::parse(vcollections::QUERY_MEMORY).map_err(storage_engine_error)?;
        let snapshot = self.memory_governor.query_memory_snapshot();
        let mut transaction = storage.begin().map_err(storage_engine_error)?;
        let profile = if snapshot.profile_scaled {
            format!("custom (base: {})", snapshot.base_profile.as_str())
        } else {
            snapshot.base_profile.as_str().to_owned()
        };
        let global = Document::from_fields([
            ("scope", Value::from("global")),
            ("operation_id", Value::Null),
            ("class", Value::from("all")),
            ("profile", Value::from(profile)),
            ("base_profile", Value::from(snapshot.base_profile.as_str())),
            ("profile_scaled", Value::from(snapshot.profile_scaled)),
            ("process_limit_bytes", optional_usize_value(snapshot.process_limit_bytes)),
            ("runtime_reserve_bytes", usize_value(snapshot.runtime_reserve_bytes)),
            ("managed_budget_bytes", optional_usize_value(snapshot.managed_budget_bytes)),
            ("operation_budget_bytes", usize_value(snapshot.operation_budget_bytes)),
            ("active_heavy_operations", usize_value(snapshot.active_heavy_operations)),
            ("rejected_operations", Value::from(snapshot.rejected_operations)),
            ("running_operations", usize_value(snapshot.running_operations)),
            ("waiting_operations", usize_value(snapshot.waiting_operations)),
            ("query_slots", optional_usize_value((snapshot.query_slots != usize::MAX).then_some(snapshot.query_slots))),
        ]);
        // Operation rows share the global schema; fields without a per-operation meaning stay null.
        let operation_template = Document::from_fields(global.keys().map(|name| (name.clone(), Value::Null)));
        insert_virtual_document(transaction.as_mut(), &collection, DocumentId::synthetic(0x7175_6572_796d, 0), global)?;
        for record in snapshot.records {
            let mut document = operation_template.clone();
            document.extend([
                ("scope", Value::from("operation")),
                ("operation_id", Value::from(record.id)),
                ("class", Value::from(record.class.as_str())),
            ]);
            insert_virtual_document(transaction.as_mut(), &collection, DocumentId::synthetic(0x7175_6572_796f, record.id), document)?;
        }
        transaction.commit().map_err(storage_engine_error)?;
        Ok(storage)
    }

    /// `_commits` as the storage writes it, a row by commit, collection and owner, read for the Place's reads: the
    /// commits it keeps only ([`crate::storage::history::kept_by_floor`]), without the row telling what it covers.
    /// The first read of a store whose history has commits made before it wrote `_commits` reads their changes from
    /// the history once and writes them there.
    fn commits_storage(&self) -> EngineResult<MemoryStorage> {
        use crate::storage::history::{kept_by_floor, HISTORY_AT_FIELD, HISTORY_GENERATION_FIELD};
        let collection = CollectionId::parse(vcollections::COMMITS).map_err(storage_engine_error)?;
        let read = || self.storage.read().and_then(|read| read.scan(&collection, ScanOptions::default())).map_err(storage_engine_error);
        let mut rows = read()?;
        if !self.commits_whole.load(std::sync::atomic::Ordering::Acquire) && self.complete_commits(&collection, &rows)? {
            rows = read()?;
        }
        let storage = MemoryStorage::new();
        let mut transaction = storage.begin().map_err(storage_engine_error)?;
        for row in rows {
            let document = row.document();
            let Some(generation) = unsigned(document.get(HISTORY_GENERATION_FIELD)) else { continue };
            let millis = document.get(HISTORY_AT_FIELD).and_then(Value::as_str).and_then(|at| crate::query::dates::parse_iso(at).ok());
            let told = document.get("collection").and_then(Value::as_str).is_some_and(crate::storage::history::summarized);
            if told && kept_by_floor(generation, millis) {
                insert_virtual_document(transaction.as_mut(), &collection, *row.id(), document.clone())?;
            }
        }
        transaction.commit().map_err(storage_engine_error)?;
        Ok(storage)
    }

    /// Writes to `_commits` the changes of the commits the history keeps made before the storage wrote it, read once
    /// from the history (see [`Self::complete_commits`]): at start, so the first read of `_commits` does not wait for
    /// it. Nothing for a store without history.
    ///
    /// # Errors
    ///
    /// Fails when the history cannot be read or `_commits` written.
    pub fn complete_commits_now(&self) -> EngineResult<()> {
        if self.storage.history().is_err() { return Ok(()); }
        let collection = CollectionId::parse(vcollections::COMMITS).map_err(storage_engine_error)?;
        let rows = self.storage.read().and_then(|read| read.scan(&collection, ScanOptions::default())).map_err(storage_engine_error)?;
        self.complete_commits(&collection, &rows).map(drop)
    }

    /// Writes to `_commits` (whose rows are `rows`) the changes of the commits the history keeps that it does not
    /// cover, read from their events, and the row telling it then covers them all; whether it wrote any. One at a
    /// time: the one waiting finds them written.
    fn complete_commits(&self, collection: &CollectionId, rows: &[StoredDocument]) -> EngineResult<bool> {
        use crate::storage::history::{commit_documents, read_commit_changes, CommitRecord, COVERED_FIELD, HISTORY_GENERATION_FIELD};
        static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let covered = |rows: &[StoredDocument]| rows.iter().filter_map(|row| unsigned(row.document().get(COVERED_FIELD))).min();
        let (_, source) = self.storage.history().map_err(storage_engine_error)?;
        let floor = source.floor();
        if covered(rows).is_some_and(|covered| covered <= floor) {
            self.commits_whole.store(true, std::sync::atomic::Ordering::Release);
            return Ok(false);
        }
        let _one = ONE.lock().map_err(|_| EngineError::execution(ExecutionError::unsupported_operator("commits", "lock poisoned")))?;
        let (_, source) = self.storage.history().map_err(storage_engine_error)?;
        let rows = self.storage.read().and_then(|read| read.scan(collection, ScanOptions::default())).map_err(storage_engine_error)?;
        if covered(&rows).is_some_and(|covered| covered <= floor) {
            self.commits_whole.store(true, std::sync::atomic::Ordering::Release);
            return Ok(true);
        }
        let known = rows.iter().filter_map(|row| unsigned(row.document().get(HISTORY_GENERATION_FIELD))).collect::<std::collections::HashSet<_>>();
        let end = covered(&rows).unwrap_or_else(|| source.generation()).min(source.generation());
        let timeline = source.timeline().map_err(storage_engine_error)?;
        let mut by_commit = BTreeMap::<u64, Vec<_>>::new();
        for change in read_commit_changes(&*source, floor, end).map_err(storage_engine_error)?.into_iter().filter(|change| !known.contains(&change.generation)) {
            by_commit.entry(change.generation).or_default().push(change);
        }
        let mut documents = by_commit.into_iter().flat_map(|(generation, changes)| {
            let record = timeline.record(generation).cloned().unwrap_or(CommitRecord { generation, millis: 0, author: None });
            commit_documents(&record, changes, None)
        }).collect::<Vec<_>>();
        documents.extend(commit_documents(&CommitRecord { generation: floor, millis: 0, author: None }, Vec::new(), Some(floor)));
        let mut transaction = self.storage.begin().map_err(storage_engine_error)?;
        for (id, document) in documents {
            transaction.insert(collection, id, Arc::new(document)).map_err(storage_engine_error)?;
        }
        transaction.commit().map_err(storage_engine_error)?;
        self.commits_whole.store(true, std::sync::atomic::Ordering::Release);
        Ok(true)
    }

    fn memory_events_storage(&self) -> EngineResult<MemoryStorage> {
        let storage = MemoryStorage::new();
        let collection = CollectionId::parse(vcollections::MEMORY_EVENTS).map_err(storage_engine_error)?;
        let snapshot = self.memory_governor.event_snapshot();
        let mut transaction = storage.begin().map_err(storage_engine_error)?;

        for event in snapshot.events {
            let document = Document::from_fields([
                ("sequence", Value::from(event.sequence)),
                ("kind", Value::from(event.kind.as_str())),
                ("class", Value::from(event.class.as_str())),
                ("bytes", usize_value(event.bytes)),
                ("current_bytes", usize_value(event.current_bytes)),
                ("limit_bytes", optional_usize_value(event.limit_bytes)),
                ("event_capacity", usize_value(snapshot.capacity)),
                ("dropped_events", Value::from(snapshot.dropped_events)),
            ]);
            insert_virtual_document(transaction.as_mut(), &collection, DocumentId::synthetic(0x6d65_6d65_766e, event.sequence), document)?;
        }

        transaction.commit().map_err(storage_engine_error)?;
        Ok(storage)
    }

    fn index_observations_storage(&self) -> EngineResult<MemoryStorage> {
        let storage = MemoryStorage::new();
        let collection = CollectionId::parse(vcollections::INDEX_OBSERVATIONS).map_err(storage_engine_error)?;
        let snapshot = self.indexing.snapshot();
        let dropped_full = snapshot.dropped_full;
        let dropped_disconnected = snapshot.dropped_disconnected;
        let mut transaction = storage.begin().map_err(storage_engine_error)?;

        let mut observations = snapshot.queries.into_iter().collect::<Vec<_>>();
        observations.sort_by_key(|(fingerprint, _)| fingerprint.as_u64());

        for (ordinal, (fingerprint, aggregate)) in observations.into_iter().enumerate() {
            let access = match aggregate.access {
                ObservedAccess::CollectionScan => "collection_scan",
                ObservedAccess::PrimaryKeyLookup => "primary_key_lookup",
            };
            let average_elapsed_us = aggregate.elapsed_micros.checked_div(aggregate.executions).unwrap_or(0);
            let document = Document::from_fields([
                ("fingerprint", Value::from(format!("{:016x}", fingerprint.as_u64()))),
                ("collection", Value::from(aggregate.collection.as_str())),
                ("access", Value::from(access)),
                ("executions", Value::from(aggregate.executions)),
                ("scanned", Value::from(aggregate.scanned)),
                ("returned", Value::from(aggregate.returned)),
                ("elapsed_us", Value::from(aggregate.elapsed_micros)),
                ("average_elapsed_us", Value::from(average_elapsed_us)),
                ("dropped_full", Value::from(dropped_full)),
                ("dropped_disconnected", Value::from(dropped_disconnected)),
            ]);
            insert_virtual_document(transaction.as_mut(), &collection, DocumentId::synthetic(fingerprint.as_u64(), usize_to_u64_saturating(ordinal)), document)?;
        }
        transaction.commit().map_err(storage_engine_error)?;
        Ok(storage)
    }
}

/// A temporal plan may only write through a terminal `into` (a restore into
/// another collection); every other stage must read.
fn temporal_plan_writes_allowed(physical: &PhysicalPlan) -> bool {
    if !physical.is_write() {
        return true;
    }
    let operators = physical.operators();
    let Some((PhysicalOperator::Custom { stage: Some(crate::query::Stage::Into), .. }, prefix)) = operators.split_last() else {
        return false;
    };
    PhysicalPlan::new(physical.source.clone(), prefix.iter().cloned()).is_ok_and(|plan| !plan.is_write())
}

fn usize_value(value: usize) -> Value {
    Value::from(usize_to_u64_saturating(value))
}

fn optional_usize_value(value: Option<usize>) -> Value {
    value.map_or(Value::Null, usize_value)
}

/// A whole non-negative number.
fn unsigned(value: Option<&Value>) -> Option<u64> {
    match value?.as_number()? { crate::Number::Unsigned(value) => Some(*value), crate::Number::Signed(value) => u64::try_from(*value).ok(), _ => None }
}

fn insert_virtual_document( transaction: &mut dyn StorageTransaction, collection: &CollectionId, id: DocumentId, document: Document, ) -> EngineResult<()> {
    transaction.insert(collection, id, Arc::new(document)).map(drop).map_err(storage_engine_error)
}

impl fmt::Debug for Engine {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Engine")
            .field("planner", &self.planner)
            .finish_non_exhaustive()
    }
}

/// One-line, human-readable summary of an operator's arguments for `explain`.
fn describe_operator(operator: &PhysicalOperator) -> String {
    let joined = |fields: &[crate::query::ExpressionFieldPath]| {
        fields.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
    };
    match operator {
        PhysicalOperator::Filter { predicate } => predicate.to_string(),
        PhysicalOperator::Set { assignments } => assignments
            .iter()
            .map(|assignment| assignment.value().map_or_else(|| format!("unset {}", assignment.field), |value| format!("{} = {value}", assignment.field)))
            .collect::<Vec<_>>()
            .join(", "),
        PhysicalOperator::Lookup { collection, alias, into, pipeline, .. } => format!(
            "{}{} into {into} ({} nested stage(s))",
            collection.as_str(),
            alias.as_ref().map(|alias| format!(" as {alias}")).unwrap_or_default(),
            pipeline.operators().len(),
        ),
        PhysicalOperator::Union { collection, pipeline, .. } => {
            format!("{} ({} nested stage(s))", collection.as_str(), pipeline.operators().len())
        }
        PhysicalOperator::Load { target } => target.to_string(),
        PhysicalOperator::StreamingLoad { mode, chunks, .. } => format!("{mode}, {} chunk(s)", chunks.len()),
        PhysicalOperator::Limit { count } | PhysicalOperator::Skip { count } => count.to_string(),
        PhysicalOperator::Sort { keys } => keys
            .iter()
            .map(|key| format!("{} {}", key.field, key.direction.as_str()))
            .collect::<Vec<_>>()
            .join(", "),
        PhysicalOperator::Select { fields } | PhysicalOperator::Distinct { fields } => joined(fields),
        PhysicalOperator::Group { keys, .. } => crate::query::describe_group_fields(keys),
        PhysicalOperator::Count { alias } => alias.to_string(),
        PhysicalOperator::Custom { arguments, .. } => arguments.to_string(),
        PhysicalOperator::Delete | PhysicalOperator::Insert { .. } | PhysicalOperator::Pivot { .. } => String::new(),
    }
}

/// One planned query.
#[derive(Clone, Debug)]
pub struct PlannedQuery {
    physical: PhysicalPlan,
}

impl PlannedQuery {
    #[must_use]
    #[inline]
    pub const fn new(physical: PhysicalPlan) -> Self {
        Self { physical }
    }

    /// Returns the executable plan.
    #[must_use]
    pub const fn physical(&self) -> &PhysicalPlan {
        &self.physical
    }
}

/// Full result of planning and executing a query.
#[derive(Clone, Debug)]
pub struct QueryOutput {
    planned: PlannedQuery,
    output: ExecutionOutput,
}

impl QueryOutput {
    /// Returns both query plans.
    #[must_use]
    pub const fn planned(&self) -> &PlannedQuery { &self.planned }

    /// Returns execution output.
    #[must_use]
    pub const fn output(&self) -> &ExecutionOutput { &self.output }

    /// Consumes the result and returns its parts.
    #[must_use]
    pub fn into_parts(self) -> (PlannedQuery, ExecutionOutput) { (self.planned, self.output) }
}

/// Hands every row to `visitor`; returns how many it received.
fn visit_all(visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, rows: Vec<ExecutionRow>) -> EngineResult<u64> {
    visit_each(visitor, rows.into_iter().map(Ok))
}

/// [`visit_all`] for rows built as they are taken.
fn visit_each(visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, rows: impl Iterator<Item = EngineResult<ExecutionRow>>) -> EngineResult<u64> {
    rows.map(|row| visitor(row?)).try_fold(0u64, |returned, visited| visited.map(|()| returned + 1))
}

/// Statistics of a stage that returned `returned` rows from what its
/// prefix scanned and filtered.
fn streamed_after(prefix: &ExecutionStatistics, returned: u64, strategies: ExecutionStrategies) -> ExecutionStatistics {
    ExecutionStatistics::streamed_with_strategies(prefix.scanned(), prefix.filtered(), returned, strategies)
}

fn emit_streaming_count( visitor: &mut dyn FnMut(StoredDocument) -> EngineResult<()>, alias: &str, count: u64, ) -> EngineResult<()> {
    let document = Arc::new(Document::from_fields([(alias, Value::from(count))]));
    let stored = StoredDocument::new(
        DocumentId::synthetic(0x0063_6f75_6e74, 1),
        DocumentVersion::INITIAL,
        document,
    )
    .map_err(storage_engine_error)?;
    visitor(stored)
}

#[derive(Debug)]
struct KeyedRow {
    key: Arc<[u8]>,
    row: ExecutionRow,
}

enum GroupSpillPartial {
    Compact(Vec<u8>),
    Document(ExecutionRow),
}

struct GroupSpillRecord {
    key: Arc<[u8]>,
    partial: GroupSpillPartial,
}

#[inline]
fn push_bounded_sort_row( runtime: &QueryRuntime, keys: &[SortKey], spill: &SpillEngine, row: ExecutionRow, memory: &StageMemory<'_>, chunk: &mut Vec<ExecutionRow>, chunk_bytes: &mut usize, runs: &mut Vec<SpillRun>, oversized_message: &'static str, ) -> EngineResult<()> {
    // As much again is kept for the scratch buffer of the stable sort: every
    // run is sorted within the stage's memory.
    let estimated = execution_row_working_bytes(&row).map_err(EngineError::execution)?;
    if !chunk.is_empty() && memory.spills(chunk_bytes.saturating_add(estimated).saturating_mul(2)) {
        flush_sorted_run(runtime, keys, spill, chunk, runs).map_err(EngineError::execution)?;
        *chunk_bytes = 0;
    }
    if memory.spills(estimated.saturating_mul(2)) {
        return Err(EngineError::execution(ExecutionError::evaluation(
            oversized_message,
        )));
    }
    *chunk_bytes = chunk_bytes.saturating_add(estimated);
    chunk.push(row);
    Ok(())
}

fn flush_sorted_run(
    runtime: &QueryRuntime,
    keys: &[crate::query::SortKey],
    spill: &SpillEngine,
    chunk: &mut Vec<ExecutionRow>,
    runs: &mut Vec<SpillRun>,
) -> Result<(), ExecutionError> {
    stable_sort(runtime, keys, chunk)?;
    let mut writer = spill.create_run().map_err(spill_engine_error)?;
    let mut encoded = Vec::new();
    for row in chunk.iter() {
        encode_execution_row_into(row, &mut encoded)?;
        writer.append(&encoded).map_err(spill_engine_error)?;
    }
    runs.push(writer.finish().map_err(spill_engine_error)?);
    chunk.clear();
    Ok(())
}

/// The statistics of a distinct scan that `returned` rows of the `statistics` scan's: rows it leaves out count as
/// filtered, as on the row path.
fn distinct_statistics(statistics: &ExecutionStatistics, returned: u64) -> ExecutionStatistics {
    let filtered = statistics.filtered().saturating_add(statistics.returned().saturating_sub(returned));
    ExecutionStatistics::streamed_with_strategies(statistics.scanned(), filtered, returned, ExecutionStrategies::default().with(ExecutionStrategy::CollectionScan).with(ExecutionStrategy::InMemoryDistinct))
}

/// The first `limit` rows of `rows` with distinct `fields`, handed to `visitor` in their order.
fn emit_distinct_limited_rows( runtime: &QueryRuntime, fields: &[crate::query::ExpressionFieldPath], limit: usize, rows: impl IntoIterator<Item = EngineResult<ExecutionRow>>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<u64> {
    if limit == 0 {
        return Ok(0);
    }
    let mut seen = Vec::<Arc<[u8]>>::with_capacity(limit);
    let mut returned = 0u64;
    for row in rows {
        let row = row?;
        let key = runtime
            .distinct_key(fields, row.document())
            .map_err(EngineError::execution)?;
        if seen
            .iter()
            .any(|existing| existing.as_ref() == key.as_ref())
        {
            continue;
        }
        seen.push(key);
        visitor(row)?;
        returned = returned.saturating_add(1);
        if returned as usize >= limit {
            break;
        }
    }
    Ok(returned)
}

fn merge_sorted_runs( runtime: &QueryRuntime, keys: &[crate::query::SortKey], runs: &[SpillRun], limit: Option<usize>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<u64> {
    let mut merge = merge_runs(runs, SpillRun::reader, read_spilled_row)?;
    let mut returned = 0u64;
    while limit.is_none_or(|limit| (returned as usize) < limit) {
        let Some(row) = merge
            .pop_min(|left, right| row_before(runtime, keys, left, right))
            .map_err(EngineError::execution)?
        else {
            break;
        };
        visitor(row)?;
        returned = returned.saturating_add(1);
    }
    Ok(returned)
}

/// A merge of spill runs whose records are read with a plain function.
type SpillMerge<R, T> = RunMerge<R, T, fn(&mut R) -> Result<Option<T>, ExecutionError>>;

fn merge_runs<R, T>( runs: &[SpillRun], open: fn(&SpillRun) -> io::Result<R>, next: fn(&mut R) -> Result<Option<T>, ExecutionError>, ) -> EngineResult<SpillMerge<R, T>> {
    let readers = runs
        .iter()
        .map(open)
        .collect::<io::Result<Vec<_>>>()
        .map_err(engine_spill_error)?;
    RunMerge::new(readers, next).map_err(EngineError::execution)
}

/// Whether `left` sorts strictly before `right` on `keys`.
fn row_before( runtime: &QueryRuntime, keys: &[crate::query::SortKey], left: &ExecutionRow, right: &ExecutionRow, ) -> Result<bool, ExecutionError> {
    Ok(runtime.compare_documents(keys, left.document(), right.document())? == Ordering::Less)
}

fn read_spilled_row(reader: &mut SpillRunReader) -> Result<Option<ExecutionRow>, ExecutionError> {
    reader
        .next_record()
        .map_err(spill_engine_error)?
        .map(|bytes| decode_execution_row(&bytes))
        .transpose()
}

fn flush_partial_group_run( _runtime: &QueryRuntime, _keys: &[crate::query::ExpressionFieldPath], spill: &SpillEngine, groups: &mut HashMap<Arc<[u8]>, Box<dyn crate::query::IncrementalGroupAccumulator>>, runs: &mut Vec<SpillRun>, ) -> EngineResult<()> {
    let mut chunk = groups.drain().collect::<Vec<_>>();
    chunk.sort_by(|left, right| left.0.cmp(&right.0));
    let mut writer = GroupRunWriter::new(spill)?;
    let mut payload = Vec::new();
    for (ordinal, (key, accumulator)) in chunk.into_iter().enumerate() {
        if let Some(compact) = accumulator.compact_partial().map_err(EngineError::execution)? {
            writer.push(&key, 1, &compact)?;
            continue;
        }
        let partial = accumulator
            .finish_partial(usize_to_u64_saturating(ordinal).saturating_add(1))
            .map_err(EngineError::execution)?
            .ok_or_else(|| EngineError::execution(ExecutionError::evaluation("external group runtime cannot serialize mergeable partial state")))?;
        encode_execution_row_into(&ExecutionRow::synthetic(partial), &mut payload).map_err(EngineError::execution)?;
        writer.push(&key, 0, &payload)?;
    }
    runs.push(writer.finish()?);
    Ok(())
}

/// Writes a run of group partials in key order. Group runs are block-framed
/// and prefix-compressed: this amortizes the generic spill engine's 8-byte
/// framing across many groups and avoids rewriting common key prefixes for
/// high-cardinality sorted runs.
struct GroupRunWriter { writer: crate::spill::SpillRunWriter, block: Vec<u8>, previous_key: Vec<u8> }

impl GroupRunWriter {
    fn new(spill: &SpillEngine) -> EngineResult<Self> {
        Ok(Self { writer: spill.create_run().map_err(engine_spill_error)?, block: Vec::with_capacity(GROUP_SPILL_BLOCK_BYTES), previous_key: Vec::new() })
    }

    /// Appends the partial of the group of encoded key `key`, after every
    /// smaller key: compact (`tag` 1) or a partial row (0).
    fn push(&mut self, key: &[u8], tag: u8, payload: &[u8]) -> EngineResult<()> {
        if self.block.is_empty() {
            self.block.push(GROUP_SPILL_BLOCK_TAG);
        }
        let common = crate::helpers::common_prefix_len(&self.previous_key, key);
        encode_varint(&mut self.block, common as u64);
        encode_varint(&mut self.block, (key.len() - common) as u64);
        self.block.push(tag);
        encode_varint(&mut self.block, payload.len() as u64);
        self.block.extend_from_slice(&key[common..]);
        self.block.extend_from_slice(payload);
        self.previous_key.clear();
        self.previous_key.extend_from_slice(key);
        if self.block.len() >= GROUP_SPILL_BLOCK_BYTES {
            self.writer.append(&self.block).map_err(engine_spill_error)?;
            self.block.clear();
            self.previous_key.clear();
        }
        Ok(())
    }

    fn finish(mut self) -> EngineResult<SpillRun> {
        if !self.block.is_empty() {
            self.writer.append(&self.block).map_err(engine_spill_error)?;
        }
        self.writer.finish().map_err(engine_spill_error)
    }
}

const GROUP_SPILL_BLOCK_TAG: u8 = 0xB2;
const GROUP_SPILL_BLOCK_BYTES: usize = 64 * 1024;

fn decode_group_spill_partial( tag: u8, payload: &[u8], ) -> Result<GroupSpillPartial, ExecutionError> {
    match tag {
        0 => Ok(GroupSpillPartial::Document(decode_execution_row(payload)?)),
        1 => Ok(GroupSpillPartial::Compact(payload.to_vec())),
        tag => Err(ExecutionError::evaluation(format!(
            "invalid group spill tag {tag}"
        ))),
    }
}

struct GroupSpillRunReader {
    reader: SpillRunReader,
    pending: VecDeque<GroupSpillRecord>,
}

impl GroupSpillRunReader {
    fn new(run: &SpillRun) -> io::Result<Self> {
        Ok(Self {
            reader: run.reader()?,
            pending: VecDeque::new(),
        })
    }

    fn next_record(&mut self) -> Result<Option<GroupSpillRecord>, ExecutionError> {
        if let Some(record) = self.pending.pop_front() {
            return Ok(Some(record));
        }
        let Some(bytes) = self.reader.next_record().map_err(spill_engine_error)? else {
            return Ok(None);
        };
        let pending = &mut self.pending;
        group_block_records(&bytes, &mut Vec::new(), &mut |key, tag, payload| {
            pending.push_back(GroupSpillRecord { key: Arc::from(key), partial: decode_group_spill_partial(tag, payload)? });
            Ok(())
        })?;
        self.pending
            .pop_front()
            .map_or(Ok(None), |record| Ok(Some(record)))
    }
}

fn read_group_spill_record( reader: &mut GroupSpillRunReader, ) -> Result<Option<GroupSpillRecord>, ExecutionError> {
    reader.next_record()
}

fn flush_keyed_run( spill: &SpillEngine, chunk: &mut Vec<KeyedRow>, runs: &mut Vec<SpillRun>, ) -> EngineResult<u64> {
    chunk.sort_by(|left, right| left.key.cmp(&right.key));
    let mut writer = spill.create_run().map_err(engine_spill_error)?;
    let mut encoded = Vec::new();
    let mut row_encoded = Vec::new();
    for keyed in chunk.iter() {
        encode_keyed_row_into(keyed, &mut encoded, &mut row_encoded)
            .map_err(EngineError::execution)?;
        writer.append(&encoded).map_err(engine_spill_error)?;
    }
    let run = writer.finish().map_err(engine_spill_error)?;
    let bytes = run.bytes();
    runs.push(run);
    chunk.clear();
    Ok(bytes)
}

fn encode_keyed_row_into( keyed: &KeyedRow, output: &mut Vec<u8>, row_output: &mut Vec<u8>, ) -> Result<(), ExecutionError> {
    encode_execution_row_into(&keyed.row, row_output)?;
    output.clear();
    encode_bytes(output, &keyed.key);
    output.extend_from_slice(row_output);
    Ok(())
}

fn decode_keyed_row(bytes: &[u8]) -> Result<KeyedRow, ExecutionError> {
    let mut input = Decoder::new(bytes);
    let len = input.len()?;
    let key = Arc::from(input.take(len)?);
    Ok(KeyedRow { key, row: decode_execution_row(input.rest())? })
}

fn read_keyed_row(reader: &mut SpillRunReader) -> Result<Option<KeyedRow>, ExecutionError> {
    reader
        .next_record()
        .map_err(spill_engine_error)?
        .map(|bytes| decode_keyed_row(&bytes))
        .transpose()
}

fn merge_distinct_runs( runs: &[SpillRun], limit: Option<usize>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<u64> {
    let mut merge = merge_runs(runs, SpillRun::reader, read_keyed_row)?;
    let mut previous: Option<Arc<[u8]>> = None;
    let mut returned = 0u64;
    while limit.is_none_or(|limit| (returned as usize) < limit) {
        let Some(keyed) = merge
            .pop_min(|left, right| Ok(left.key < right.key))
            .map_err(EngineError::execution)?
        else {
            break;
        };
        if previous.as_deref() != Some(keyed.key.as_ref()) {
            previous = Some(keyed.key.clone());
            visitor(keyed.row)?;
            returned = returned.saturating_add(1);
        }
    }
    Ok(returned)
}

fn merge_group_runs( runtime: &QueryRuntime, keys: &[crate::query::ExpressionFieldPath], runs: &[SpillRun], limit: Option<usize>, visitor: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>, ) -> EngineResult<u64> {
    // One group retains only its keys, counters and aggregate states; source
    // rows are never materialized regardless of group cardinality.
    let template = runtime.incremental_group_accumulator(keys).map_err(EngineError::execution)?;
    let fresh = || new_group(runtime, keys, template.as_ref());
    let mut merge = GroupRunMerge::new(runs)?;
    let mut returned = 0u64;
    while limit.is_none_or(|limit| (returned as usize) < limit) {
        let Some(group) = merge.next(&fresh)? else { break };
        visitor(ExecutionRow::synthetic(group))?;
        returned = returned.saturating_add(1);
    }
    Ok(returned)
}

/// The groups of sorted runs of group partials, in key order: the partials
/// of one key merged into one accumulator, finished when the next key comes.
struct GroupRunMerge {
    merge: SpillMerge<GroupSpillRunReader, GroupSpillRecord>,
    current: Option<(Arc<[u8]>, Box<dyn crate::query::IncrementalGroupAccumulator>)>,
    returned: u64,
}

impl GroupRunMerge {
    fn new(runs: &[SpillRun]) -> EngineResult<Self> {
        Ok(Self { merge: merge_runs(runs, GroupSpillRunReader::new, read_group_spill_record)?, current: None, returned: 0 })
    }

    /// The next group, its accumulator a `fresh()` one.
    fn next(&mut self, fresh: &dyn Fn() -> EngineResult<Box<dyn crate::query::IncrementalGroupAccumulator>>) -> EngineResult<Option<crate::query::SyntheticDocument>> {
        loop {
            let Some(index) = self.merge.min_index(|left, right| Ok(left.key < right.key)).map_err(EngineError::execution)? else {
                return self.current.take().map(|(_, group)| self.finish(group)).transpose();
            };
            let record = self.merge.take(index).map_err(EngineError::execution)?;
            let done = match &self.current {
                Some((key, _)) if *key == record.key => None,
                _ => {
                    let mut group = fresh()?;
                    // Standard compact partials omit key values; seed them once
                    // from the canonical merge key. Legacy/custom runtimes may
                    // decline and continue using their payload-contained keys.
                    group.seed_group_key(&record.key).map_err(EngineError::execution)?;
                    self.current.replace((Arc::clone(&record.key), group))
                }
            };
            let (_, group) = self.current.as_mut().expect("a group being merged");
            let merged = match &record.partial {
                GroupSpillPartial::Compact(payload) => group.merge_compact_partial(payload).map_err(EngineError::execution)?,
                GroupSpillPartial::Document(row) => group.merge_partial(row.document()).map_err(EngineError::execution)?,
            };
            match (merged, &record.partial) {
                (true, _) => {}
                (false, GroupSpillPartial::Document(row)) => group.push(row.document()).map_err(EngineError::execution)?,
                (false, GroupSpillPartial::Compact(_)) => return Err(EngineError::execution(ExecutionError::evaluation("external group runtime cannot merge compact spilled state"))),
            }
            if let Some((_, done)) = done {
                return self.finish(done).map(Some);
            }
        }
    }

    fn finish(&mut self, group: Box<dyn crate::query::IncrementalGroupAccumulator>) -> EngineResult<crate::query::SyntheticDocument> {
        self.returned = self.returned.saturating_add(1);
        group.finish(self.returned).map_err(EngineError::execution)
    }
}

/// [`BatchGroups::narrow`] under a frontier whose first key is a text: its
/// component is its tag 6 then its length-prefixed bytes, compared as such
/// with each row's text; a row of another kind is kept, except a number,
/// which sorts before any text.
#[inline(never)]
fn narrow_text(column: &crate::query::Column, frontier: &[u8], selection: &[u32], narrowed: &mut Vec<u32>) -> bool {
    use crate::query::Tag;
    let mut text = Vec::new();
    narrowed.clear();
    narrowed.extend_from_slice(selection);
    crate::query::keep(narrowed, |row| match column.tag(row) {
        Tag::Str => {
            text.clear();
            text.extend_from_slice(&[1, 6]);
            crate::query::codec::encode_bytes(&mut text, column.str(row).as_bytes());
            text.as_slice() <= frontier
        }
        _ => true,
    });
    true
}

/// Moves the cells of a pivot to a run on disk once they outgrow `stage`.
fn spill_pivot(stage: &StageMemory<'_>, accumulator: &mut dyn crate::query::IncrementalPivotAccumulator, runs: &mut Vec<SpillRun>) -> EngineResult<()> {
    if !stage.spills(accumulator.retained_bytes()) {
        return Ok(());
    }
    let mut writer = SpillEngine::default().create_run().map_err(engine_spill_error)?;
    for record in accumulator.spill().map_err(EngineError::execution)? {
        writer.append(&record).map_err(engine_spill_error)?;
    }
    runs.push(writer.finish().map_err(engine_spill_error)?);
    stage.release();
    Ok(())
}

/// Emits the rows of a pivot, its spilled `runs` merged back: the number
/// of rows.
fn finish_pivot(accumulator: Box<dyn crate::query::IncrementalPivotAccumulator>, runs: &[SpillRun], emit: &mut dyn FnMut(ExecutionRow) -> EngineResult<()>) -> EngineResult<u64> {
    let readers = runs.iter().map(|run| {
        let mut reader = run.reader()?;
        Ok(Box::new(std::iter::from_fn(move || reader.next_record().map_err(spill_engine_error).transpose())) as crate::query::PivotRun<'_>)
    }).collect::<io::Result<Vec<_>>>().map_err(engine_spill_error)?;
    let (mut failure, mut returned) = (None, 0u64);
    let finished = accumulator.finish(readers, &mut |row| {
        returned += 1;
        emit(ExecutionRow::synthetic(row)).map_err(|error| ExecutionError::evaluation(failure.insert(error).to_string()))
    });
    match failure {
        Some(error) => Err(error),
        None => finished.map(|()| returned).map_err(EngineError::execution),
    }
}

fn spill_engine_error(error: io::Error) -> ExecutionError {
    ExecutionError::evaluation(format!("spill I/O failed: {error}"))
}

/// High-level engine error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineError {
    kind: EngineErrorKind,
}

impl EngineError {
    #[must_use]
    #[inline]
    pub const fn new(kind: EngineErrorKind) -> Self {
        Self { kind }
    }

    #[must_use]
    pub const fn planning(error: PlannerError) -> Self {
        Self::new(EngineErrorKind::Planning(error))
    }

    #[must_use]
    pub const fn physical_planning(error: PhysicalPlanError) -> Self {
        Self::new(EngineErrorKind::PhysicalPlanning(error))
    }

    /// Whether the storage refused the write because another commit changed what it read or wrote first: run
    /// again, it reads the new state.
    #[must_use]
    pub fn is_storage_conflict(&self) -> bool {
        use crate::{query::ExecutionError, storage::StorageErrorKind};
        matches!(&self.kind, EngineErrorKind::Execution(ExecutionError::Storage(storage)) if matches!(storage.kind(), StorageErrorKind::TransactionConflict { .. } | StorageErrorKind::VersionConflict { .. }))
    }

    #[must_use]
    pub const fn execution(error: ExecutionError) -> Self {
        Self::new(EngineErrorKind::Execution(error))
    }

    #[must_use]
    #[inline]
    pub const fn kind(&self) -> &EngineErrorKind {
        &self.kind
    }
}

impl From<ExecutionError> for EngineError {
    fn from(error: ExecutionError) -> Self {
        Self::execution(error)
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.kind.fmt(formatter)
    }
}

impl StdError for EngineError {
    #[inline]
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match &self.kind {
            EngineErrorKind::Planning(error) => Some(error),
            EngineErrorKind::PhysicalPlanning(error) => Some(error),
            EngineErrorKind::Execution(error) => Some(error),
        }
    }
}

crate::helpers::described! {
/// Detailed engine error category.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum EngineErrorKind {
    /// Semantic planning failed.
    Planning(error: PlannerError) => "query planning failed: {error}",
    /// Logical-to-physical lowering failed.
    PhysicalPlanning(error: PhysicalPlanError) => "physical planning failed: {error}",
    /// Physical execution failed.
    Execution(error: ExecutionError) => "query execution failed: {error}",
}
}

#[cfg(test)]
mod tests {
    impl super::Engine { pub(crate) fn planner_cache_stats(&self) -> PlannerCacheStats { self.planner_cache.stats() } }
    use crate::query::PlannerCacheStats;
    use super::*;
    use crate::{
        query::PhysicalSource,
        storage::{memory::MemoryStorage, CollectionId},
    };

    #[test] fn engine_executes_an_existing_empty_physical_plan() { let storage: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::new()); let engine = Engine::new(storage); let physical = PhysicalPlan::new( PhysicalSource::collection_scan(CollectionId::parse("users").unwrap()), [], ) .unwrap(); let output = engine.execute_physical(&physical).unwrap(); assert!(output.is_empty()); assert!(!output.committed()); }
    #[test] fn governed_streaming_accepts_group_followed_by_sort_and_limit() { let storage: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::new()); let engine = Engine::new(storage); let group_field = crate::query::ExpressionFieldPath::new(["Article_Code"]).expect("valid group field"); let sort_field = crate::query::ExpressionFieldPath::new(["CA"]).expect("valid sort field"); let plan = PhysicalPlan::new( PhysicalSource::collection_scan(CollectionId::parse("data").unwrap()), [ PhysicalOperator::group([group_field]).unwrap(), PhysicalOperator::sort([crate::query::SortKey::descending(sort_field)]).unwrap(), PhysicalOperator::limit(10), ], ) .unwrap(); assert!(engine.supports_governed_blocking_streaming(&plan)); }
    #[test] fn the_scan_workers_of_a_query_see_its_token() { let directory = std::env::temp_dir().join(format!("og-parts-cancel-{}", std::process::id())); let _ = std::fs::remove_dir_all(&directory); std::fs::create_dir_all(&directory).unwrap(); let storage = crate::storage::GlacierStorage::open(directory.join("store.glacier")).unwrap(); let read = storage.read().unwrap(); let shared = read.shared().unwrap(); let cancel = crate::cancel::Cancel::default(); cancel.raise(); let seen = crate::cancel::with(Some(cancel), || on_parts(&*shared, &CollectionId::parse("t").unwrap(), 4, &|_, _| Ok(Some(crate::cancel::raised())))).unwrap(); assert_eq!(seen, Some(vec![true; 4])); drop(shared); drop(read); drop(storage); let _ = std::fs::remove_dir_all(&directory); }

    #[test] fn engine_debug_does_not_require_trait_objects_to_be_debug() { let storage: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::new()); let debug = format!("{:?}", Engine::new(storage)); assert!(debug.starts_with("Engine")); }
    #[test] fn plan_cached_records_a_miss_then_a_hit() { let storage: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::new()); let engine = Engine::new(storage); let source = "from users"; let ast = crate::query::parse(source).expect("query parses"); let pipeline = PlannerPipeline::from_ast(source, &ast).expect("pipeline lowers"); engine.plan_cached(source, &pipeline).expect("first plan"); assert_eq!( engine.planner_cache_stats(), PlannerCacheStats { hits: 0, misses: 1, evictions: 0, } ); engine.plan_cached(source, &pipeline).expect("cached plan"); assert_eq!( engine.planner_cache_stats(), PlannerCacheStats { hits: 1, misses: 1, evictions: 0, } ); }
    #[test] fn engine_public_types_are_send_and_sync() { fn assert_send_and_sync<T: Send + Sync>() {} assert_send_and_sync::<Engine>(); assert_send_and_sync::<PlannedQuery>(); assert_send_and_sync::<QueryOutput>(); assert_send_and_sync::<EngineError>(); }
    #[test] fn memory_system_collection_exposes_global_and_class_rows() { let storage: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::new()); let governor = MemoryGovernor::with_limit(1_024); let _held = governor .reserve(crate::memory::MemoryClass::Query, 128) .unwrap(); let engine = Engine::new(storage).with_memory_governor(governor); let physical = PhysicalPlan::new( PhysicalSource::collection_scan(CollectionId::parse(vcollections::MEMORY).unwrap()), [], ) .unwrap(); let output = engine.execute_physical(&physical).unwrap(); assert_eq!(output.len(), 8); assert!(output.rows().iter().any(|row| { row.document().get("scope") == Some(&Value::from("global")) && row.document().get("current_bytes") == Some(&Value::from(128_u64)) })); assert!(output.rows().iter().any(|row| { row.document().get("class") == Some(&Value::from("query")) && row.document().get("current_bytes") == Some(&Value::from(128_u64)) })); }
    #[test] fn memory_events_system_collection_exposes_bounded_journal() { let storage: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::new()); let governor = MemoryGovernor::with_limit_and_event_capacity(8 * 1024 * 1024, 8); let reservation = governor .reserve( crate::memory::MemoryClass::Import, crate::memory::MEMORY_EVENT_MIN_BYTES, ) .unwrap(); drop(reservation); let engine = Engine::new(storage).with_memory_governor(governor); let physical = PhysicalPlan::new( PhysicalSource::collection_scan(CollectionId::parse(vcollections::MEMORY_EVENTS).unwrap()), [], ) .unwrap(); let output = engine.execute_physical(&physical).unwrap(); assert_eq!(output.len(), 2); let kinds = output .rows() .iter() .filter_map(|row| row.document().get("kind")) .cloned() .collect::<Vec<_>>(); assert!(kinds.contains(&Value::from("reserved"))); assert!(kinds.contains(&Value::from("released"))); }
    #[test] fn sort_distinct_limit_has_a_bounded_streaming_executor() { let storage: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::new()); let engine = Engine::new(storage); let operators = vec![ PhysicalOperator::sort([crate::query::SortKey::ascending( crate::query::ExpressionFieldPath::new(["value"]).unwrap(), )]) .unwrap(), PhysicalOperator::distinct([]).unwrap(), PhysicalOperator::limit(10), ]; let plan = PhysicalPlan::new( PhysicalSource::collection_scan(CollectionId::parse("data").unwrap()), operators, ) .unwrap(); assert!(engine.supports_governed_blocking_streaming(&plan)); }
}
