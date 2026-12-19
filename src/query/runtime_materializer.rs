#![cfg_attr(rustfmt, rustfmt_skip)]
//! Default document operator materialization.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use crate::{
    helpers::json_to_value,
    model::Document,
    model::Number,
    model::Value,
    storage::{
        CollectionId, DocumentId, ProjectedValueRef, StorageRead, UuidV7Generator,
        VersionPrecondition,
    },
};

use super::Stage;
use super::total::Total;
use super::codec::{encode_bytes, encode_document, encode_len, encode_projected_ref, encode_value, encode_varint, Decoder};
use super::{
    apply_assignments, evaluate_predicate, executor::{compare_sort_values, PreparedInsertDocument}, plan_values::InsertDocument,
    parse_expression, projected_values::SlotRow, CustomOperatorResult, DocumentFields, ExecutionError, ExecutionResult,
    Expression, ExpressionFieldPath, ExpressionFieldResolver, IncrementalGroupAccumulator, IncrementalPivotAccumulator,
    InsertDocumentMaterializer, LookupFields, LookupScope, PhysicalLoadMode, PivotAggregate,
    PivotSpecification, PivotValue, SetAssignment, SortKey, StageName, StreamingLoadMutation,
    SyntheticDocument,
};

/// Parsed native `near` stage shared by the document fallback and projected Top-N path.
#[derive(Clone, Debug)]
pub struct NearSpec {
    field: ExpressionFieldPath,
    query: Arc<[f64]>,
    query_norm: f64,
}

impl NearSpec {
    pub(crate) fn parse(arguments: &str) -> ExecutionResult<Self> {
        let (field, vector) = arguments
            .split_once(',')
            .ok_or_else(|| ExecutionError::evaluation("near expects <field>, <vector>"))?;
        let field = ExpressionFieldPath::new(field.trim().split('.'))
            .map_err(|error| ExecutionError::evaluation(error.to_string()))?;
        let query = serde_json::from_str::<Vec<f64>>(vector.trim())
            .map_err(|error| ExecutionError::evaluation(format!("invalid near vector: {error}")))?;
        if query.is_empty() {
            return Err(ExecutionError::evaluation("near vector must not be empty"));
        }
        let query_norm = query.iter().map(|value| *value * *value).sum::<f64>();
        if !query_norm.is_finite() {
            return Err(ExecutionError::evaluation(
                "near vector norm must be finite",
            ));
        }
        Ok(Self {
            field,
            query: Arc::from(query),
            query_norm,
        })
    }

    pub(crate) fn distance_value(&self, value: &Value) -> ExecutionResult<f64> {
        let values = value.as_array().ok_or_else(|| {
            ExecutionError::evaluation(format!(
                "near field {} must be an array of numbers",
                self.field
            ))
        })?;
        self.distance_values(values)
    }

    fn distance_values(&self, values: &[Value]) -> ExecutionResult<f64> {
        if values.len() != self.query.len() {
            return Err(ExecutionError::evaluation(format!(
                "near dimension mismatch for {}: document has {}, query has {}",
                self.field,
                values.len(),
                self.query.len()
            )));
        }

        let mut dot = 0.0_f64;
        let mut document_norm = 0.0_f64;
        for (value, query_value) in values.iter().zip(self.query.iter()) {
            let value = value.as_number().ok_or_else(|| ExecutionError::evaluation(format!("near field {} must contain only numbers", self.field)))?.to_f64();
            dot = value.mul_add(*query_value, dot);
            document_norm = value.mul_add(value, document_norm);
        }
        if document_norm == 0.0 || self.query_norm == 0.0 {
            return Err(ExecutionError::evaluation(
                "near cosine distance requires non-zero vectors",
            ));
        }
        if !dot.is_finite() || !document_norm.is_finite() {
            return Err(ExecutionError::evaluation(
                "near cosine distance overflowed",
            ));
        }

        let similarity = (dot / (document_norm.sqrt() * self.query_norm.sqrt())).clamp(-1.0, 1.0);
        let distance = 1.0 - similarity;
        if !distance.is_finite() {
            return Err(ExecutionError::evaluation(
                "near cosine distance is not finite",
            ));
        }
        Ok(distance)
    }
}

/// Materializes lookup arrays and pivot result documents for the default daemon.
#[derive(Clone, Copy, Debug, Default)]
pub struct RuntimeMaterializer;

/// The standard runtime: `where` and `set` evaluate expressions over the
/// row's fields, and every other stage materializes documents.
#[derive(Clone, Debug, Default)]
pub struct QueryRuntime {
    materializer: RuntimeMaterializer,
    insert: InsertDocumentMaterializer,
    streaming_load: StreamingLoadMaterializer,
}

impl QueryRuntime {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl QueryRuntime {
    pub fn evaluate_predicate( &self, expression: &Expression, document: &Document, ) -> ExecutionResult<bool> {
        evaluate_predicate(expression, &DocumentFields(document))
    }

    pub fn evaluate_resolved_predicate( &self, expression: &Expression, resolver: &dyn ExpressionFieldResolver<Value>, ) -> ExecutionResult<bool> {
        evaluate_predicate(expression, resolver)
    }

    // The lookup scope is an ordinary field resolver: correlated predicates
    // need no dedicated evaluation.
    pub fn evaluate_lookup_predicate( &self, expression: &Expression, scope: &LookupFields<'_>, ) -> ExecutionResult<bool> {
        evaluate_predicate(expression, scope)
    }

    pub fn apply_set( &self, assignments: &[SetAssignment], document: &Document, ) -> ExecutionResult<Arc<Document>> {
        apply_assignments(assignments, document)
    }

    pub fn prepare_streaming_load( &self, collection: &CollectionId, storage: &dyn StorageRead, mode: PhysicalLoadMode, chunks: &[Arc<str>], dates: &[Arc<str>], ) -> ExecutionResult<Vec<StreamingLoadMutation>> {
        self.streaming_load.materialize(collection, storage, mode, chunks, dates)
    }

    pub fn apply_load(&self, _target: &str, document: &Document) -> ExecutionResult<Arc<Document>> {
        Ok(Arc::new(document.clone()))
    }

    pub fn compare_documents( &self, keys: &[SortKey], left: &Document, right: &Document, ) -> ExecutionResult<Ordering> {
        self.materializer.materialize_sort_comparison(keys, left, right)
    }

    pub fn apply_select( &self, fields: &[ExpressionFieldPath], document: &Document, ) -> ExecutionResult<Arc<Document>> {
        self.materializer.materialize_select(fields, document)
    }

    pub fn distinct_key( &self, fields: &[ExpressionFieldPath], document: &Document, ) -> ExecutionResult<Arc<[u8]>> {
        self.materializer.materialize_distinct_key(fields, document)
    }

    /// [`RuntimeMaterializer::write_bounded_distinct_key`].
    pub(crate) fn write_bounded_distinct_key<'v>( &self, fields: &[ExpressionFieldPath], present: Option<usize>, value: impl Fn(usize) -> Option<ProjectedValueRef<'v>>, frontier: Option<&[u8]>, key: &mut Vec<u8>, ) -> bool {
        self.materializer.write_bounded_distinct_key(fields, present, value, frontier, key)
    }

    pub fn incremental_group_accumulator( &self, keys: &[ExpressionFieldPath], ) -> ExecutionResult<Box<dyn IncrementalGroupAccumulator>> {
        self.materializer.incremental_group(keys)
    }

    pub fn prepare_insert( &self, document: &InsertDocument, ) -> ExecutionResult<PreparedInsertDocument> {
        self.insert.materialize(document)
    }

    pub fn incremental_pivot_accumulator( &self, specification: &PivotSpecification, ) -> ExecutionResult<Box<dyn IncrementalPivotAccumulator>> {
        Ok(Box::new(self.materializer.incremental_pivot(specification)))
    }

    pub fn apply_custom( &self, stage: &StageName, arguments: &str, _writes: bool, document: &Document, ) -> ExecutionResult<CustomOperatorResult> {
        self.materializer.materialize_custom(stage.as_str(), arguments, document)
    }
}

#[derive(Clone, Debug, Default)]
struct StreamingLoadMaterializer {
    id_generator: UuidV7Generator,
}

impl StreamingLoadMaterializer {
    fn materialize( &self, collection: &CollectionId, storage: &dyn StorageRead, mode: PhysicalLoadMode, chunks: &[Arc<str>], dates: &[Arc<str>], ) -> ExecutionResult<Vec<StreamingLoadMutation>> {
        let mut mutations = Vec::new();
        let mut seen = BTreeSet::new();

        for chunk in chunks {
            let values: serde_json::Value = serde_json::from_str(chunk).map_err(|error| {
                ExecutionError::mutation(format!("invalid streaming-load chunk JSON: {error}"))
            })?;
            let rows = values.as_array().ok_or_else(|| {
                ExecutionError::mutation("streaming-load chunk must be a JSON array")
            })?;

            mutations.reserve(rows.len());
            let generated_count = rows
                .iter()
                .filter(|row| {
                    row.as_object()
                        .is_some_and(|object| !object.contains_key("_id"))
                })
                .count();
            let mut generated_ids = if generated_count == 0 {
                None
            } else {
                Some(self.id_generator.reserve(generated_count))
            };
            for row in rows {
                let object = row.as_object().ok_or_else(|| {
                    ExecutionError::mutation("streaming-load rows must be JSON objects")
                })?;
                let generated_id = if object.contains_key("_id") {
                    None
                } else {
                    generated_ids.as_mut().and_then(Iterator::next)
                };
                let generated = generated_id.is_some();
                let (id, incoming) = self.materialize_row(object, generated_id, dates)?;

                // IDs reserved by this materializer are fresh by construction. Avoid the
                // duplicate-set insertion and storage existence lookup on the hot path for
                // ordinary imports that do not provide `_id` values.
                if generated {
                    if mode == PhysicalLoadMode::Update {
                        return Err(ExecutionError::mutation(format!(
                            "streaming-load update target {:?} does not exist",
                            id.to_string()
                        )));
                    }
                    mutations.push(StreamingLoadMutation::insert(id, Arc::new(incoming)));
                    continue;
                }

                if !seen.insert(id) {
                    return Err(ExecutionError::mutation(format!(
                        "duplicate streaming-load identifier {:?} in one request",
                        id.to_string()
                    )));
                }

                let existing = storage
                    .get(collection, &id)
                    .map_err(ExecutionError::storage)?;

                let mutation = match (mode, existing) {
                    (PhysicalLoadMode::Replace, Some(stored)) => StreamingLoadMutation::replace(
                        id,
                        Arc::new(incoming),
                        VersionPrecondition::Exact(stored.version()),
                    ),
                    (PhysicalLoadMode::Replace, None) => {
                        StreamingLoadMutation::insert(id, Arc::new(incoming))
                    }
                    (PhysicalLoadMode::Update | PhysicalLoadMode::Merge, Some(stored)) => {
                        let mut merged = stored.document().clone();
                        for (name, value) in &incoming {
                            merged.insert(name.clone(), value.clone());
                        }
                        StreamingLoadMutation::replace(
                            id,
                            Arc::new(merged),
                            VersionPrecondition::Exact(stored.version()),
                        )
                    }
                    (PhysicalLoadMode::Merge, None) => {
                        StreamingLoadMutation::insert(id, Arc::new(incoming))
                    }
                    (PhysicalLoadMode::Update, None) => {
                        return Err(ExecutionError::mutation(format!(
                            "streaming-load update target {:?} does not exist",
                            id.to_string()
                        )));
                    }
                };
                mutations.push(mutation);
            }
        }

        Ok(mutations)
    }

    fn materialize_row( &self, object: &serde_json::Map<String, serde_json::Value>, generated_id: Option<DocumentId>, dates: &[Arc<str>], ) -> ExecutionResult<(DocumentId, Document)> {
        let id = match object.get("_id") {
            Some(serde_json::Value::String(value)) => {
                DocumentId::parse(value).map_err(|error| {
                    ExecutionError::mutation(format!("invalid streaming-load _id: {error}"))
                })?
            }
            Some(_) => {
                return Err(ExecutionError::mutation(
                    "streaming-load field \"_id\" must be a string",
                ));
            }
            None => generated_id
                .ok_or_else(|| ExecutionError::mutation("missing reserved document id"))?,
        };

        let mut document = Document::new();
        for (name, value) in object {
            // A declared date (or month) is a `YYYY-MM-DD` text, or epoch milliseconds as the imports of a month wrote them.
            let date = match value {
                serde_json::Value::String(text) if dates.iter().any(|date| **date == **name) => crate::query::dates::typed(text).filter(|value| matches!(value, Value::Date(_))),
                serde_json::Value::Number(number) if dates.iter().any(|date| **date == **name) => number.as_i64().filter(|millis| *millis >= crate::query::dates::EPOCH_MILLIS_FLOOR).map(|millis| Value::date(crate::query::dates::day_of(millis))),
                _ => None,
            };
            if name != "_id" {
                document.insert(name.as_str(), date.map_or_else(|| json_to_value(value).map_err(ExecutionError::mutation), Ok)?);
            }
        }
        Ok((id, document))
    }
}

impl RuntimeMaterializer {
    /// Applies the standard read-only document transformation stages.
    ///
    /// The stage is compiled from its text for this one call; plans hold a
    /// [`CompiledStage`] instead, so rows never re-parse their stage.
    pub fn materialize_custom( &self, name: &str, arguments: &str, document: &Document, ) -> ExecutionResult<CustomOperatorResult> {
        match Stage::parse(name).map(|stage| CompiledStage::compile(stage, arguments)).transpose()?.flatten() {
            Some(stage) => stage.apply(document, None),
            None => Ok(CustomOperatorResult::Keep),
        }
    }

    /// Compares two documents according to the ordered sort keys.
    ///
    /// Missing values sort before present values in ascending order and after
    /// present values in descending order. Present values use OG's numeric
    /// coercion policy, while incompatible physical kinds produce an explicit
    /// execution error.
    pub fn materialize_sort_comparison( &self, keys: &[SortKey], left: &Document, right: &Document, ) -> ExecutionResult<Ordering> {
        for key in keys {
            let ordering = compare_sort_values(path_value(left, &key.field), path_value(right, &key.field), key)?;
            if ordering != Ordering::Equal {
                return Ok(ordering);
            }
        }
        Ok(Ordering::Equal)
    }

    /// Projects a document to the requested field paths.
    pub fn materialize_select( &self, fields: &[ExpressionFieldPath], document: &Document, ) -> ExecutionResult<Arc<Document>> {
        let mut result = Document::new();
        for field in fields {
            if let Some(value) = cloned_path_value(document, field) {
                let path = field.iter().collect::<Vec<_>>();
                insert_path(&mut result, &path, value);
            }
        }
        Ok(Arc::new(result))
    }

    /// Builds a deterministic, collision-safe equality key for `distinct`.
    ///
    /// An empty field list means full-document distinctness. For an explicit
    /// field list, missing values remain distinct from physical `null` values.
    pub fn materialize_distinct_key( &self, fields: &[ExpressionFieldPath], document: &Document, ) -> ExecutionResult<Arc<[u8]>> {
        let mut key = Vec::new();
        self.write_distinct_key(fields, document, &mut key)?;
        Ok(Arc::from(key))
    }

    /// Encodes the canonical distinct key into a reusable caller-owned buffer.
    /// This is byte-for-byte identical to `materialize_distinct_key`.
    pub fn write_distinct_key( &self, fields: &[ExpressionFieldPath], document: &Document, key: &mut Vec<u8>, ) -> ExecutionResult<()> {
        key.clear();
        if fields.is_empty() {
            key.push(0);
            encode_document(key, document);
        } else {
            key.push(1);
            encode_len(key, fields.len());
            for field in fields {
                match path_value(document, field) {
                    Some(value) => {
                        key.push(1);
                        encode_value(key, value);
                    }
                    None => key.push(0),
                }
            }
        }
        Ok(())
    }

    /// Encodes an equality key from storage-borrowed scalar values without
    /// materializing owned runtime strings for every source row.
    /// Encodes the `distinct` key of a row whose value of field `i` of
    /// `fields` is `value(i)`: the full-document key when `present` counts
    /// its present fields (`fields` are then every top-level field in name
    /// order), the field key otherwise, byte for byte as the other key
    /// writers. Stops and returns `false` as soon as the key sorts after
    /// `frontier`: the fields after it are never read.
    pub(crate) fn write_bounded_distinct_key<'v>( &self, fields: &[ExpressionFieldPath], present: Option<usize>, value: impl Fn(usize) -> Option<crate::storage::ProjectedValueRef<'v>>, frontier: Option<&[u8]>, key: &mut Vec<u8>, ) -> bool {
        let past = |key: &[u8]| frontier.is_some_and(|frontier| key.iter().zip(frontier).find(|(a, b)| a != b).map_or(key.len() > frontier.len(), |(a, b)| a > b));
        key.clear();
        if let Some(present) = present {
            key.push(0);
            encode_len(key, present);
            if past(key) {
                return false;
            }
            for (index, field) in fields.iter().enumerate() {
                if let Some(value) = value(index) {
                    encode_bytes(key, field.first().as_bytes());
                    encode_projected_ref(key, &value);
                    if past(key) {
                        return false;
                    }
                }
            }
        } else {
            key.push(1);
            encode_len(key, fields.len());
            for index in 0..fields.len() {
                match value(index) {
                    Some(value) => {
                        key.push(1);
                        encode_projected_ref(key, &value);
                    }
                    None => key.push(0),
                }
                if past(key) {
                    return false;
                }
            }
        }
        !past(key)
    }

    /// Creates the bounded aggregate state used by the external group
    /// executor. Measures are folded immediately; no source document is retained.
    pub fn incremental_group( &self, fields: &[ExpressionFieldPath], ) -> ExecutionResult<Box<dyn IncrementalGroupAccumulator>> {
        Ok(Box::new(DefaultIncrementalGroupAccumulator::new(fields)?))
    }

    /// Starts an incremental pivot that retains only its aggregate cells.
    #[must_use]
    pub fn incremental_pivot(&self, specification: &PivotSpecification) -> DefaultIncrementalPivotAccumulator {
        DefaultIncrementalPivotAccumulator {
            specification: specification.clone(),
            groups: Vec::new(),
            by_key: std::collections::HashMap::new(),
            by_values: std::collections::HashMap::new(),
            values_key: Vec::new(),
            column: String::new(),
            column_key: Vec::new(),
            by_column: std::collections::HashMap::new(),
            by_label: std::collections::HashMap::new(),
            labels: Vec::new(),
            last_group: None,
            last_column: None,
            bytes: 0,
            keys: PivotKeys::default(),
        }
    }
}

/// Pivot state: one aggregate cell per (row key, column) pair.
///
/// Rows are ordered by their stable key, computed once per new row values;
/// every row finds its group by the binary encoding of those values, and its
/// column by the encoding of its column values. A column's label (and so
/// its cell names) is written once, when the column is first seen; columns
/// sharing a label share their cells. Cells are indexed by column and
/// measure and named only when the result is built.
#[derive(Debug)]
pub struct DefaultIncrementalPivotAccumulator {
    specification: PivotSpecification,
    groups: Vec<(String, PivotGroup)>,
    by_key: std::collections::HashMap<String, usize>,
    by_values: std::collections::HashMap<Box<[u8]>, usize>,
    values_key: Vec<u8>,
    column: String,
    column_key: Vec<u8>,
    by_column: std::collections::HashMap<Box<[u8]>, usize>,
    by_label: std::collections::HashMap<String, usize>,
    labels: Vec<String>,
    /// Encoded values and index of the previous row's group and column.
    last_group: Option<(Vec<u8>, usize)>,
    last_column: Option<(Vec<u8>, usize)>,
    bytes: usize,
    /// Groups and columns of batch rows, found by typed key.
    keys: PivotKeys,
}

/// Batch lookup state of a pivot ([`IncrementalPivotAccumulator::push_batch`]):
/// row values and column values get keys from typed cells, and each key
/// is resolved to its group or column index once.
#[derive(Default)]
struct PivotKeys {
    rows: Option<super::keys::KeyTable>,
    columns: Option<super::keys::KeyTable>,
    /// Group of each row key, column of each column key (`u32::MAX`: not
    /// resolved yet).
    row_groups: Vec<u32>,
    column_indexes: Vec<u32>,
    keys: Vec<u32>,
    groups: Vec<u32>,
    indexes: Vec<u32>,
}

impl std::fmt::Debug for PivotKeys {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PivotKeys").field("row_groups", &self.row_groups.len()).field("column_indexes", &self.column_indexes.len()).finish_non_exhaustive()
    }
}

impl PivotKeys {
    fn bytes(&self) -> usize {
        self.rows.as_ref().map_or(0, super::keys::KeyTable::bytes) + self.columns.as_ref().map_or(0, super::keys::KeyTable::bytes) + (self.row_groups.len() + self.column_indexes.len()) * 4
    }
}

/// Resolves the keys of a batch's rows (`table`, over `columns`) to indexes
/// through `resolved`, calling `resolve` with the values of a key seen for
/// the first time.
fn resolve_batch_keys(table: &mut super::keys::KeyTable, columns: &[Option<&super::Column>], selection: &[u32], keys: &mut Vec<u32>, resolved: &mut Vec<u32>, out: &mut Vec<u32>, mut resolve: impl FnMut(&[Option<ProjectedValueRef<'_>>]) -> usize) {
    table.batch(columns, selection, keys);
    out.clear();
    let mut values = Vec::with_capacity(columns.len());
    for &key in keys.iter() {
        let index = match resolved.get(key as usize) {
            Some(&index) if index != u32::MAX => index,
            _ => {
                values.clear();
                values.extend((0..columns.len()).map(|field| table.value(key, field).map(ProjectedValueRef::from_cow)));
                let index = resolve(&values) as u32;
                if key as usize >= resolved.len() {
                    resolved.resize(key as usize + 1, u32::MAX);
                }
                resolved[key as usize] = index;
                index
            }
        };
        out.push(index);
    }
}

impl IncrementalPivotAccumulator for DefaultIncrementalPivotAccumulator {
    fn push(&mut self, document: &Document) -> ExecutionResult<()> {
        self.push_with(|path| path_value(document, path))
    }

    fn folds_slots(&self) -> bool {
        true
    }

    fn push_slots(&mut self, fields: &[ExpressionFieldPath], values: &[Option<Value>]) -> ExecutionResult<()> {
        self.push_with(|path| super::projected_values::slot_value(fields, values, path))
    }

    fn folds_refs(&self) -> bool {
        true
    }

    fn push_refs( &mut self, rows: &[Option<ProjectedValueRef<'_>>], columns: &[Option<ProjectedValueRef<'_>>], values: &[Option<ProjectedValueRef<'_>>], ) -> ExecutionResult<()> {
        let group = self.group_of(rows);
        let column = self.column_of(columns);
        let measures = self.specification.values().len();
        let label = self.labels[column].len();
        let cells = &mut self.groups[group].1.cells;
        if cells.len() < (column + 1) * measures {
            cells.resize_with((column + 1) * measures, || None);
        }
        for (index, (measure, value)) in self.specification.values().iter().zip(values).enumerate() {
            let cell = match &mut cells[column * measures + index] {
                Some(cell) => cell,
                slot => {
                    let name = if measures == 1 { label } else { label + 1 + measure.output_name().len() };
                    self.bytes = self.bytes.saturating_add(PIVOT_ENTRY_BYTES + name * 2);
                    slot.insert(MeasureState::new(measure.aggregate))
                }
            };
            let before = cell.retained_bytes();
            // Pivot cells skip missing values, except `count`, which counts rows.
            if measure.aggregate == PivotAggregate::Count {
                cell.push(Some(&Value::Bool(true)))?;
            } else if value.is_some() {
                cell.push_ref(value.as_ref())?;
            }
            self.bytes = self.bytes.saturating_add(cell.retained_bytes()).saturating_sub(before);
        }
        Ok(())
    }

    fn push_batch(&mut self, rows: &[Option<&super::Column>], columns: &[Option<&super::Column>], values: &[Option<&super::Column>], selection: &[u32]) -> ExecutionResult<bool> {
        if rows.is_empty() || columns.is_empty() {
            return Ok(false);
        }
        let mut keys = std::mem::take(&mut self.keys);
        let mut table = keys.rows.take().unwrap_or_else(|| super::keys::KeyTable::new(rows.len()));
        resolve_batch_keys(&mut table, rows, selection, &mut keys.keys, &mut keys.row_groups, &mut keys.groups, |values| self.group_of(values));
        keys.rows = Some(table);
        let mut table = keys.columns.take().unwrap_or_else(|| super::keys::KeyTable::new(columns.len()));
        resolve_batch_keys(&mut table, columns, selection, &mut keys.keys, &mut keys.column_indexes, &mut keys.indexes, |values| self.column_of(values));
        keys.columns = Some(table);
        let folded = self.fold_batch(&keys.groups, &keys.indexes, values, selection);
        self.keys = keys;
        folded.map(|()| true)
    }

    fn retained_bytes(&self) -> usize {
        self.bytes.saturating_add(self.keys.bytes())
    }

    fn spill(&mut self) -> ExecutionResult<Vec<Vec<u8>>> {
        let mut groups = std::mem::take(&mut self.groups);
        groups.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        (self.last_group, self.keys.rows) = (None, None);
        self.by_key.clear();
        self.by_values.clear();
        self.keys.row_groups.clear();
        // Columns and their labels stay: cell positions keep their meaning.
        self.bytes = self.labels.iter().map(|label| PIVOT_ENTRY_BYTES + label.len() * 2).sum();
        Ok(groups.iter().map(|(key, group)| {
            let mut record = Vec::new();
            encode_bytes(&mut record, key.as_bytes());
            encode_varint(&mut record, group.row_values.len() as u64);
            for value in &group.row_values {
                match value {
                    Some(value) => { record.push(1); encode_value(&mut record, value); }
                    None => record.push(0),
                }
            }
            for (position, cell) in group.cells.iter().enumerate() {
                if let Some(cell) = cell {
                    encode_varint(&mut record, position as u64);
                    cell.encode(&mut record);
                }
            }
            record
        }).collect())
    }

    fn finish(mut self: Box<Self>, mut runs: Vec<super::executor::PivotRun<'_>>, emit: &mut dyn FnMut(SyntheticDocument) -> ExecutionResult<()>) -> ExecutionResult<()> {
        if runs.is_empty() {
            let mut groups = std::mem::take(&mut self.groups);
            groups.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
            return groups.into_iter().enumerate().try_for_each(|(index, (_, group))| emit(self.document(index, group)?));
        }
        let memory = self.spill()?;
        runs.push(Box::new(memory.into_iter().map(Ok)));
        let aggregates = self.specification.values().iter().map(PivotValue::aggregate).collect::<Vec<_>>();
        let next = |run: &mut super::executor::PivotRun<'_>| run.next().map(|record| decode_pivot_group(&record?, &aggregates)).transpose();
        let mut heads = runs.iter_mut().map(next).collect::<ExecutionResult<Vec<_>>>()?;
        // A k-way merge on the row key: equal keys of several runs merge
        // their cells, earlier runs first, as their rows came.
        for index in 0.. {
            let Some(key) = heads.iter().flatten().map(|(key, _)| key).min().cloned() else { return Ok(()) };
            let mut merged: Option<PivotGroup> = None;
            for (head, run) in heads.iter_mut().zip(runs.iter_mut()) {
                if head.as_ref().is_none_or(|(head, _)| *head != key) {
                    continue;
                }
                let (_, group) = std::mem::replace(head, next(run)?).expect("a head of the key");
                let Some(merged) = merged.as_mut() else { merged = Some(group); continue };
                for (position, cell) in group.cells.into_iter().enumerate() {
                    let Some(cell) = cell else { continue };
                    if merged.cells.len() <= position {
                        merged.cells.resize_with(position + 1, || None);
                    }
                    match &mut merged.cells[position] {
                        Some(existing) => existing.merge(cell)?,
                        slot => *slot = Some(cell),
                    }
                }
            }
            emit(self.document(index, merged.expect("a group of the key"))?)?;
        }
        Ok(())
    }
}

/// A [`PivotGroup`] and its row key from a spilled record.
fn decode_pivot_group(record: &[u8], aggregates: &[PivotAggregate]) -> ExecutionResult<(String, PivotGroup)> {
    let mut input = Decoder::new(record);
    let key = input.str()?.to_owned();
    let mut group = PivotGroup { row_values: Vec::new(), cells: Vec::new() };
    for _ in 0..input.size()? {
        group.row_values.push(if input.byte()? == 0 { None } else { Some(input.value()?) });
    }
    while !input.is_empty() {
        let position = input.size()?;
        let cell = MeasureState::decode(aggregates[position % aggregates.len()], &mut input)?;
        if group.cells.len() <= position {
            group.cells.resize_with(position + 1, || None);
        }
        group.cells[position] = Some(cell);
    }
    Ok((key, group))
}

impl DefaultIncrementalPivotAccumulator {
    /// The result row of `group`, its cells named after their column.
    fn document(&self, index: usize, group: PivotGroup) -> ExecutionResult<SyntheticDocument> {
        let measures = self.specification.values().len();
        let mut cells = BTreeMap::new();
        for (position, cell) in group.cells.into_iter().enumerate() {
            let Some(cell) = cell else { continue };
            let (column, measure) = (position / measures, position % measures);
            let mut name = self.labels[column].clone();
            if measures != 1 {
                name.push('.');
                name.push_str(self.specification.values()[measure].output_name());
            }
            cells.insert(name, cell);
        }
        build_pivot_document(index, &self.specification, group.row_values, cells)
    }

    /// Folds the rows of a batch into their cells, measure by measure: row
    /// `selection[i]` belongs to group `groups[i]` and column `indexes[i]`.
    /// The cells reach the states [`IncrementalPivotAccumulator::push_refs`]
    /// reaches row by row.
    fn fold_batch(&mut self, groups: &[u32], indexes: &[u32], values: &[Option<&super::Column>], selection: &[u32]) -> ExecutionResult<()> {
        use super::Tag;
        let measures = self.specification.values().len();
        let aggregates = self.specification.values().iter().map(|measure| (measure.aggregate, measure.output_name().len())).collect::<Vec<_>>();
        for (index, (aggregate, name_length)) in aggregates.into_iter().enumerate() {
            let column = values.get(index).copied().flatten();
            for (position, &row) in selection.iter().enumerate() {
                let (group, column_index) = (groups[position] as usize, indexes[position] as usize);
                let label = self.labels[column_index].len();
                let cells = &mut self.groups[group].1.cells;
                if cells.len() < (column_index + 1) * measures {
                    cells.resize_with((column_index + 1) * measures, || None);
                }
                let cell = match &mut cells[column_index * measures + index] {
                    Some(cell) => cell,
                    slot => {
                        let name = if measures == 1 { label } else { label + 1 + name_length };
                        self.bytes = self.bytes.saturating_add(PIVOT_ENTRY_BYTES + name * 2);
                        slot.insert(MeasureState::new(aggregate))
                    }
                };
                // Pivot cells skip missing values, except `count`, which counts rows.
                if aggregate == PivotAggregate::Count {
                    cell.push(Some(&Value::Bool(true)))?;
                    continue;
                }
                let Some(column) = column else { continue };
                let row = row as usize;
                match (&*cell, column.tag(row)) {
                    (_, Tag::Missing) => {}
                    (MeasureState::Sum { .. } | MeasureState::Avg { .. }, _) => {
                        let Some(number) = column.number(row) else { continue };
                        cell.push_number(number)?;
                    }
                    _ => {
                        let before = cell.retained_bytes();
                        cell.push_ref(column.value_ref(row).as_ref())?;
                        self.bytes = self.bytes.saturating_add(cell.retained_bytes()).saturating_sub(before);
                    }
                }
            }
        }
        Ok(())
    }

    /// Folds one row whose fields `get` resolves.
    fn push_with<'a>(&mut self, get: impl Fn(&ExpressionFieldPath) -> Option<&'a Value>) -> ExecutionResult<()> {
        let refs = |paths: &[ExpressionFieldPath]| paths.iter().map(|path| get(path).map(ProjectedValueRef::borrowed)).collect::<Vec<_>>();
        let (rows, columns) = (refs(self.specification.rows()), refs(self.specification.columns()));
        let values = self.specification.values().iter().map(|value| get(&value.field).map(ProjectedValueRef::borrowed)).collect::<Vec<_>>();
        self.push_refs(&rows, &columns, &values)
    }

    /// Index of the group holding row values `rows`, created when new.
    fn group_of(&mut self, rows: &[Option<ProjectedValueRef<'_>>]) -> usize {
        encode_optional_refs(&mut self.values_key, rows);
        if let Some((key, index)) = &self.last_group {
            if *key == self.values_key {
                return *index;
            }
        }
        let index = match self.by_values.get(self.values_key.as_slice()) {
            Some(index) => *index,
            None => {
                let row_values = rows.iter().map(|value| value.as_ref().map(ProjectedValueRef::to_value)).collect::<Vec<_>>();
                let row_key = stable_values_key(&row_values);
                let index = match self.by_key.get(&row_key) {
                    Some(index) => *index,
                    None => {
                        self.bytes = self.bytes.saturating_add(
                            PIVOT_ENTRY_BYTES + row_key.len() * 2 + row_values.iter().map(optional_value_bytes).sum::<usize>(),
                        );
                        self.by_key.insert(row_key.clone(), self.groups.len());
                        self.groups.push((row_key, PivotGroup { row_values, cells: Vec::new() }));
                        self.groups.len() - 1
                    }
                };
                self.bytes = self.bytes.saturating_add(PIVOT_ENTRY_BYTES + self.values_key.len());
                self.by_values.insert(Box::from(self.values_key.as_slice()), index);
                index
            }
        };
        let last = self.last_group.get_or_insert_with(|| (Vec::new(), index));
        last.0.clear();
        last.0.extend_from_slice(&self.values_key);
        last.1 = index;
        index
    }

    /// Index of the column of values `columns`: columns sharing a label
    /// share an index.
    fn column_of(&mut self, columns: &[Option<ProjectedValueRef<'_>>]) -> usize {
        encode_optional_refs(&mut self.column_key, columns);
        if let Some((key, index)) = &self.last_column {
            if *key == self.column_key {
                return *index;
            }
        }
        let index = match self.by_column.get(self.column_key.as_slice()) {
            Some(index) => *index,
            None => {
                let values = columns.iter().map(|value| value.as_ref().map(ProjectedValueRef::to_value)).collect::<Vec<_>>();
                self.column.clear();
                write_column_label(&mut self.column, values.iter().map(Option::as_ref));
                let index = match self.by_label.get(&self.column) {
                    Some(index) => *index,
                    None => {
                        self.labels.push(self.column.clone());
                        self.by_label.insert(self.column.clone(), self.labels.len() - 1);
                        self.labels.len() - 1
                    }
                };
                self.by_column.insert(Box::from(self.column_key.as_slice()), index);
                index
            }
        };
        let last = self.last_column.get_or_insert_with(|| (Vec::new(), index));
        last.0.clear();
        last.0.extend_from_slice(&self.column_key);
        last.1 = index;
        index
    }
}

/// Encoding of optional values, as the pivot and group keys use it.
fn encode_optional_refs(output: &mut Vec<u8>, values: &[Option<ProjectedValueRef<'_>>]) {
    output.clear();
    for value in values {
        match value {
            Some(value) => {
                output.push(1);
                encode_projected_ref(output, value);
            }
            None => output.push(0),
        }
    }
}

/// Fixed overhead charged per retained map entry and aggregate state.
const PIVOT_ENTRY_BYTES: usize = 96;

fn optional_value_bytes(value: &Option<Value>) -> usize {
    value.as_ref().map_or(0, |value| match value {
        Value::String(text) => text.len(),
        Value::Number(_) | Value::Bool(_) | Value::Null => 0,
        other => format!("{other:?}").len(),
    })
}

#[derive(Debug)]
struct PivotGroup {
    row_values: Vec<Option<Value>>,
    /// Cell of each (column, measure), `None` until a row reaches it.
    cells: Vec<Option<MeasureState>>,
}

fn update_extreme( current: &mut Option<Value>, candidate: Option<Value>, minimum: bool, ) -> ExecutionResult<()> {
    let Some(candidate) = candidate else {
        return Ok(());
    };
    let replace = match current.as_ref() {
        None => true,
        Some(existing) => {
            let ordering = compare_extreme_values(&candidate, existing)?;
            if minimum { ordering.is_lt() } else { ordering.is_gt() }
        }
    };
    if replace {
        *current = Some(candidate);
    }
    Ok(())
}

/// [`compare_extreme_values`] of a borrowed candidate: numbers and strings
/// without building a value.
fn compare_ref(candidate: &ProjectedValueRef<'_>, existing: &Value) -> ExecutionResult<std::cmp::Ordering> {
    match (candidate, candidate.as_f64(), existing) {
        (ProjectedValueRef::String(text), _, Value::String(existing)) => Ok((*text).cmp(existing.as_ref())),
        (_, Some(float), Value::Number(existing)) => float.partial_cmp(&existing.to_f64()).ok_or_else(|| ExecutionError::evaluation("min/max cannot compare non-finite numbers")),
        _ => compare_extreme_values(&candidate.to_value(), existing),
    }
}

fn compare_extreme_values(left: &Value, right: &Value) -> ExecutionResult<std::cmp::Ordering> {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => left.to_f64()
            .partial_cmp(&right.to_f64())
            .ok_or_else(|| ExecutionError::evaluation("min/max cannot compare non-finite numbers")),
        (Value::String(left), Value::String(right)) => Ok(left.cmp(right)),
        (Value::Bool(left), Value::Bool(right)) => Ok(left.cmp(right)),
        (Value::Date(_) | Value::Timestamp(_), Value::Date(_) | Value::Timestamp(_)) => Ok(left.instant().cmp(&right.instant())),
        _ => Err(ExecutionError::evaluation(format!(
            "min/max requires comparable values of the same scalar type, found {left:?} and {right:?}"
        ))),
    }
}

fn build_pivot_document( index: usize, specification: &PivotSpecification, row_values: Vec<Option<Value>>, cells: BTreeMap<String, MeasureState>, ) -> ExecutionResult<SyntheticDocument> {
    let mut document = Document::new();

    for (path, value) in specification.rows().iter().zip(row_values) {
        let field = path.last();
        document.insert(field, value.unwrap_or_else(Value::null));
    }

    for (name, state) in cells {
        // A sum cell that never saw a number is 0 in a pivot table.
        document.insert(name, state.finish()?.unwrap_or_else(|| Value::signed(0)));
    }

    let id = DocumentId::synthetic(0x0070_6976_6f74, index as u64 + 1);

    Ok(SyntheticDocument::new(id, Arc::new(document)))
}

#[derive(Clone, Debug)]
struct IncrementalGroupKey {
    source: ExpressionFieldPath,
    output: ExpressionFieldPath,
}

/// Every aggregate, in marker-decoding order.
const AGGREGATES: [PivotAggregate; 10] = [
    PivotAggregate::Sum, PivotAggregate::Average, PivotAggregate::Minimum, PivotAggregate::Maximum,
    PivotAggregate::First, PivotAggregate::Last, PivotAggregate::Count, PivotAggregate::FirstBy, PivotAggregate::LastBy, PivotAggregate::List,
];

#[derive(Clone, Debug)]
struct GroupMeasure {
    aggregate: PivotAggregate,
    /// Measured field; `None` for `count` without a field, which counts rows.
    source: Option<ExpressionFieldPath>,
    /// Order field of `first … by` and `last … by`.
    order: Option<ExpressionFieldPath>,
    /// Shared by every row the group gives.
    alias: Arc<str>,
}

// At most: 28 on i686, whose u64 align to 4 bytes.
const _: () = assert!(std::mem::size_of::<MeasureState>() <= 32);

/// Running state of one `group` measure or `pivot` cell.
#[derive(Clone, Debug)]
pub(super) enum MeasureState {
    /// `total` stays exact while it can ([`Total`]), whatever the order of the rows; null before a number.
    Sum { total: Total },
    /// The average divides its exact `total`, as a sum's.
    Avg { count: u64, total: Total },
    /// Smallest or largest non-null value. Each kind of measure is its own variant, without a flag beside
    /// its value: a state holds 32 bytes.
    Min { value: Option<Value> },
    Max { value: Option<Value> },
    /// Value of the first row, or of the latest row.
    First { value: Option<Value> },
    Last { value: Option<Value> },
    /// The pair `[order, value]` of smallest order, or of largest for `LastBy` ([`Self::push_ordered`]); a
    /// pushed value is such a pair.
    FirstBy { value: Option<Value> },
    LastBy { value: Option<Value> },
    Count(u64),
    /// Every value neither missing nor null, in input order.
    List(Vec<Value>),
}

impl MeasureState {
    pub(super) const fn new(aggregate: PivotAggregate) -> Self {
        match aggregate {
            PivotAggregate::Sum => Self::Sum { total: Total::ZERO },
            PivotAggregate::Average => Self::Avg { count: 0, total: Total::ZERO },
            PivotAggregate::Minimum => Self::Min { value: None },
            PivotAggregate::Maximum => Self::Max { value: None },
            PivotAggregate::First => Self::First { value: None },
            PivotAggregate::Last => Self::Last { value: None },
            PivotAggregate::Count => Self::Count(0),
            PivotAggregate::FirstBy => Self::FirstBy { value: None },
            PivotAggregate::LastBy => Self::LastBy { value: None },
            PivotAggregate::List => Self::List(Vec::new()),
        }
    }

    /// Bytes retained beyond the fixed overhead of the state.
    fn retained_bytes(&self) -> usize {
        match self {
            Self::Min { value } | Self::Max { value } | Self::First { value } | Self::Last { value } | Self::FirstBy { value } | Self::LastBy { value } => optional_value_bytes(value),
            Self::Sum { .. } | Self::Avg { .. } | Self::Count(_) => 0,
            Self::List(values) => values.iter().map(|value| 16 + optional_value_bytes(&Some(value.clone()))).sum(),
        }
    }

    /// Folds one row's value; `None` means the field is missing on that row.
    /// Sums and averages ignore non-numeric values.
    pub(super) fn push(&mut self, value: Option<&Value>) -> ExecutionResult<()> {
        let number = value.and_then(Value::as_number).copied();
        match self {
            Self::Sum { .. } | Self::Avg { .. } => {
                if let Some(number) = number {
                    self.push_number(number)?;
                }
            }
            Self::Min { value: current } => update_extreme(current, value.filter(|value| !value.is_null()).cloned(), true)?,
            Self::Max { value: current } => update_extreme(current, value.filter(|value| !value.is_null()).cloned(), false)?,
            Self::First { value: current @ None } | Self::Last { value: current } => *current = Some(value.cloned().unwrap_or_else(Value::null)),
            Self::First { .. } => {}
            Self::FirstBy { .. } | Self::LastBy { .. } => {
                if let Some(Value::Array(pair)) = value {
                    self.push_ordered(pair.first().map(ProjectedValueRef::borrowed).as_ref(), pair.get(1).map(ProjectedValueRef::borrowed).as_ref())?;
                }
            }
            Self::Count(count) => {
                if value.is_some_and(|value| !value.is_null()) {
                    *count = count.checked_add(1).ok_or_else(|| ExecutionError::evaluation("group count exceeds the supported u64 range"))?;
                }
            }
            Self::List(values) => values.extend(value.filter(|value| !value.is_null()).cloned()),
        }
        Ok(())
    }

    /// Borrowed twin of [`Self::push`]: sums, averages and counts read the
    /// storage value in place, so the per-row hot path never builds a [`Value`].
    fn push_ref(&mut self, value: Option<&ProjectedValueRef<'_>>) -> ExecutionResult<()> {
        let number = match value {
            Some(ProjectedValueRef::Owned(value)) => return self.push(Some(value)),
            Some(ProjectedValueRef::Signed(value)) => Some(Number::Signed(*value)),
            Some(ProjectedValueRef::Unsigned(value)) => Some(Number::Unsigned(*value)),
            Some(ProjectedValueRef::Float(value)) => Some(Number::Float(*value)),
            _ => None,
        };
        let minimum = matches!(self, Self::Min { .. });
        match self {
            Self::Sum { .. } | Self::Avg { .. } => {
                if let Some(number) = number {
                    self.push_number(number)?;
                }
            }
            Self::Count(count) => {
                if value.is_some_and(|value| !matches!(value, ProjectedValueRef::Null)) {
                    *count = count.checked_add(1).ok_or_else(|| ExecutionError::evaluation("group count exceeds the supported u64 range"))?;
                }
            }
            // The first value is kept: later rows change nothing.
            Self::First { value: Some(_) } => {}
            // Compared borrowed: a value is built only when it replaces the current one.
            Self::Min { value: current } | Self::Max { value: current } => {
                let Some(candidate) = value.filter(|value| !matches!(value, ProjectedValueRef::Null)) else {
                    return Ok(());
                };
                let replace = match current.as_ref() {
                    None => true,
                    Some(existing) => {
                        let ordering = compare_ref(candidate, existing)?;
                        if minimum { ordering.is_lt() } else { ordering.is_gt() }
                    }
                };
                if replace {
                    *current = Some(candidate.to_value());
                }
            }
            Self::First { .. } | Self::Last { .. } | Self::FirstBy { .. } | Self::LastBy { .. } | Self::List(_) => {
                self.push(value.map(ProjectedValueRef::to_value).as_ref())?;
            }
        }
        Ok(())
    }

    /// [`Self::push_ref`] of the number `cell` (`float` as a float) into
    /// a minimum or maximum holding a number: compared in place, as floats.
    #[inline(always)]
    fn push_extreme(&mut self, float: f64, cell: ProjectedValueRef<'_>) -> ExecutionResult<()> {
        let minimum = matches!(self, Self::Min { .. });
        if let Self::Min { value: Some(Value::Number(existing)) } | Self::Max { value: Some(Value::Number(existing)) } = self {
            let wanted = if minimum { std::cmp::Ordering::Less } else { std::cmp::Ordering::Greater };
            match float.partial_cmp(&existing.to_f64()) {
                Some(ordering) if ordering == wanted => *existing = *cell.to_value().as_number().expect("a number cell"),
                Some(_) => {}
                None => return self.push_ref(Some(&cell)),
            }
            return Ok(());
        }
        self.push_ref(Some(&cell))
    }

    /// Folds one row of an ordered measure: its `order` (rows of `null` or
    /// missing order are skipped) and `value`. The pair `[order, value]` of
    /// smallest order is kept, or of largest when `last`; equal orders keep
    /// the first row, or the latest when `last`.
    fn push_ordered(&mut self, order: Option<&ProjectedValueRef<'_>>, value: Option<&ProjectedValueRef<'_>>) -> ExecutionResult<()> {
        let last = matches!(self, Self::LastBy { .. });
        let (Self::FirstBy { value: current } | Self::LastBy { value: current }, Some(order)) = (self, order.filter(|order| !matches!(order, ProjectedValueRef::Null))) else {
            return Ok(());
        };
        let replace = match current {
            Some(Value::Array(pair)) => {
                let ordering = compare_ref(order, &pair[0])?;
                if last { ordering.is_ge() } else { ordering.is_lt() }
            }
            _ => true,
        };
        if replace {
            *current = Some(Value::array([order.to_value(), value.map_or_else(Value::null, ProjectedValueRef::to_value)]));
        }
        Ok(())
    }

    /// Adds one numeric term to a sum or average.
    #[inline(always)]
    fn push_number(&mut self, number: Number) -> ExecutionResult<()> {
        match self {
            Self::Sum { total } => total.add(number),
            Self::Avg { count, total } => {
                total.add(number);
                *count = count.checked_add(1).ok_or_else(|| {
                    ExecutionError::evaluation("group count exceeds the supported u64 range")
                })?;
            }
            _ => return Err(ExecutionError::evaluation("group measure is not numeric")),
        }
        Ok(())
    }

    /// Folds a partial state computed over later rows of the same group.
    fn merge(&mut self, other: Self) -> ExecutionResult<()> {
        let overflow = || ExecutionError::evaluation("group count exceeds the supported u64 range");
        match (self, other) {
            (Self::Sum { total }, Self::Sum { total: other }) => total.merge(other),
            (Self::Avg { count, total }, Self::Avg { count: other_count, total: other_total }) => {
                total.merge(other_total);
                *count = count.checked_add(other_count).ok_or_else(overflow)?;
            }
            (Self::Min { value }, Self::Min { value: other }) => update_extreme(value, other, true)?,
            (Self::Max { value }, Self::Max { value: other }) => update_extreme(value, other, false)?,
            (Self::First { value }, Self::First { value: other }) => {
                if value.is_none() {
                    *value = other;
                }
            }
            (Self::Last { value }, Self::Last { value: other }) => {
                if value.is_none() || other.is_some() {
                    *value = other;
                }
            }
            (state @ (Self::FirstBy { .. } | Self::LastBy { .. }), Self::FirstBy { value: other } | Self::LastBy { value: other }) => state.push(other.as_ref())?,
            (Self::Count(count), Self::Count(other)) => *count = count.checked_add(other).ok_or_else(overflow)?,
            (Self::List(values), Self::List(other)) => values.extend(other),
            _ => return Err(ExecutionError::evaluation("group partial state does not match its measure")),
        }
        Ok(())
    }

    /// [`Self::merge`] of a state [`Self::encode`] wrote, of the same `aggregate`: sums, averages and counts add
    /// what they read in place, without a state of their own.
    fn merge_encoded(&mut self, aggregate: PivotAggregate, input: &mut Decoder<'_>) -> ExecutionResult<()> {
        let overflow = || ExecutionError::evaluation("group count exceeds the supported u64 range");
        match self {
            Self::Sum { total } => match input.byte()? {
                0 => {}
                1 => total.merge(decode_total(input)?),
                _ => return Err(ExecutionError::evaluation("invalid compact group sum")),
            },
            Self::Avg { count, total } => {
                *count = count.checked_add(input.varint()?).ok_or_else(overflow)?;
                total.merge(decode_total(input)?);
            }
            Self::Count(count) => *count = count.checked_add(input.varint()?).ok_or_else(overflow)?,
            state => state.merge(Self::decode(aggregate, input)?)?,
        }
        Ok(())
    }

    /// [`Self::merge`] of a state left as it is: sums, averages and counts add it, others merge a copy.
    fn merge_from(&mut self, other: &Self) -> ExecutionResult<()> {
        match (&mut *self, other) {
            (Self::Sum { total }, Self::Sum { total: other }) => total.merge(*other),
            (Self::Avg { count, total }, Self::Avg { count: other_count, total: other_total }) => {
                *count = count.checked_add(*other_count).ok_or_else(|| ExecutionError::evaluation("group count exceeds the supported u64 range"))?;
                total.merge(*other_total);
            }
            (Self::Count(count), Self::Count(other)) => *count = count.checked_add(*other).ok_or_else(|| ExecutionError::evaluation("group count exceeds the supported u64 range"))?,
            _ => self.merge(other.clone())?,
        }
        Ok(())
    }

    fn encode(&self, output: &mut Vec<u8>) {
        match self {
            Self::Sum { total } if !total.seen => output.push(0),
            Self::Sum { total } => {
                output.push(1);
                encode_total(output, total);
            }
            Self::Avg { count, total } => {
                encode_varint(output, *count);
                encode_total(output, total);
            }
            Self::Min { value } | Self::Max { value } | Self::First { value } | Self::Last { value } | Self::FirstBy { value } | Self::LastBy { value } => match value {
                Some(value) => {
                    output.push(1);
                    encode_value(output, value);
                }
                None => output.push(0),
            },
            Self::Count(count) => encode_varint(output, *count),
            Self::List(values) => {
                encode_varint(output, values.len() as u64);
                values.iter().for_each(|value| encode_value(output, value));
            }
        }
    }

    fn decode(aggregate: PivotAggregate, input: &mut Decoder<'_>) -> ExecutionResult<Self> {
        let mut state = Self::new(aggregate);
        match &mut state {
            Self::Sum { total } => match input.byte()? {
                0 => {}
                1 => *total = decode_total(input)?,
                _ => return Err(ExecutionError::evaluation("invalid compact group sum")),
            },
            Self::Avg { count, total } => (*count, *total) = (input.varint()?, decode_total(input)?),
            Self::Min { value } | Self::Max { value } | Self::First { value } | Self::Last { value } | Self::FirstBy { value } | Self::LastBy { value } => {
                *value = match input.byte()? {
                    0 => None,
                    1 => Some(input.value()?),
                    _ => return Err(ExecutionError::evaluation("invalid compact group measure")),
                };
            }
            Self::Count(count) => *count = input.varint()?,
            Self::List(values) => {
                for _ in 0..input.varint()? {
                    values.push(input.value()?);
                }
            }
        }
        Ok(state)
    }

    /// Final value, or `None` for a sum that never saw a number.
    pub(super) fn finish(self) -> ExecutionResult<Option<Value>> {
        Ok(match self {
            Self::Sum { total } if !total.seen => None,
            Self::Sum { total } => Some(match total.number() { Number::Float(total) => float_value(total)?, number => Value::Number(number) }),
            Self::Avg { count: 0, .. } => Some(Value::null()),
            Self::Avg { count, total } => Some(float_value(total.to_f64() / count as f64)?),
            Self::Min { value } | Self::Max { value } | Self::First { value } | Self::Last { value } => Some(value.unwrap_or_else(Value::null)),
            Self::FirstBy { value } | Self::LastBy { value } => Some(match value {
                Some(Value::Array(pair)) => pair.get(1).cloned().unwrap_or_else(Value::null),
                _ => Value::null(),
            }),
            Self::Count(count) => Some(Value::unsigned(count)),
            Self::List(values) => Some(Value::array(values)),
        })
    }
}

/// Folds one row into `state` from its source `slot` (`None`: count the
/// row) and, for an ordered measure, its `order` slot.
#[inline(always)]
fn push_slots<'v>(state: &mut MeasureState, slot: Option<usize>, order: Option<usize>, resolve: impl Fn(usize) -> Option<&'v ProjectedValueRef<'v>>) -> ExecutionResult<()> {
    match (slot, order) {
        (slot, Some(order)) => state.push_ordered(resolve(order), slot.and_then(&resolve)),
        (Some(slot), None) => state.push_ref(resolve(slot)),
        (None, None) => state.push(Some(&Value::Bool(true))),
    }
}

#[derive(Clone, Debug)]
struct DefaultIncrementalGroupAccumulator {
    keys: Arc<[IncrementalGroupKey]>,
    measures: Arc<[GroupMeasure]>,
    key_values: Option<Vec<Option<Value>>>,
    count: u64,
    states: Vec<MeasureState>,
    /// Position of each key and measure source in the required input fields.
    projected_measure_indexes: Arc<[Option<usize>]>,
    /// Position of each ordered measure's order field.
    projected_order_indexes: Arc<[Option<usize>]>,
}

impl DefaultIncrementalGroupAccumulator {
    fn new(fields: &[ExpressionFieldPath]) -> ExecutionResult<Self> {
        let mut keys = Vec::new();
        let mut measures = Vec::new();
        for field in fields {
            if let Some(measure) = decode_group_measure_marker(field)? {
                measures.push(measure);
            } else if let Some((source, output)) = decode_group_key_marker(field)? {
                keys.push(IncrementalGroupKey { source, output });
            } else {
                keys.push(IncrementalGroupKey { source: field.clone(), output: field.clone() });
            }
        }
        let (_, required) = group_field_layout(fields)?;
        let position = |source: &ExpressionFieldPath| {
            required.iter().position(|field| field == source).expect("group input field is required")
        };
        let projected_measure_indexes = measures.iter().map(|measure| measure.source.as_ref().map(position)).collect();
        let projected_order_indexes = measures.iter().map(|measure| measure.order.as_ref().map(position)).collect();
        Ok(Self {
            states: measures.iter().map(|measure| MeasureState::new(measure.aggregate)).collect(),
            keys: Arc::from(keys),
            measures: Arc::from(measures),
            key_values: None,
            count: 0,
            projected_measure_indexes,
            projected_order_indexes,
        })
    }

    /// Captures the grouping-key values from the group's first row.
    fn init_keys(&mut self, values: impl FnOnce(&Self) -> Vec<Option<Value>>) {
        if self.key_values.is_none() {
            self.key_values = Some(values(self));
        }
    }

    fn count_row(&mut self) -> ExecutionResult<()> {
        self.count = self.count.checked_add(1).ok_or_else(|| {
            ExecutionError::evaluation("group count exceeds the supported u64 range")
        })?;
        Ok(())
    }

    /// Counts one row and folds it; `value(index, order)` returns measure
    /// `index`'s source value, or its order value.
    fn push_row<'v>(&mut self, mut value: impl FnMut(usize, bool) -> Option<&'v Value>) -> ExecutionResult<()> {
        self.count_row()?;
        let row = Value::bool(true);
        for (index, state) in self.states.iter_mut().enumerate() {
            let measure = &self.measures[index];
            if measure.order.is_some() {
                let (order, value) = (value(index, true).map(ProjectedValueRef::borrowed), value(index, false).map(ProjectedValueRef::borrowed));
                state.push_ordered(order.as_ref(), value.as_ref())?;
            } else {
                state.push(if measure.source.is_some() { value(index, false) } else { Some(&row) })?;
            }
        }
        Ok(())
    }
}

impl IncrementalGroupAccumulator for DefaultIncrementalGroupAccumulator {
    fn fresh(&self) -> Option<Box<dyn IncrementalGroupAccumulator>> {
        Some(Box::new(Self {
            states: self.measures.iter().map(|measure| MeasureState::new(measure.aggregate)).collect(),
            key_values: None,
            count: 0,
            ..self.clone()
        }))
    }

    fn push(&mut self, document: &Document) -> ExecutionResult<()> {
        self.init_keys(|this| this.keys.iter().map(|key| path_value(document, &key.source).cloned()).collect());
        let measures = Arc::clone(&self.measures);
        self.push_row(|index, order| if order { &measures[index].order } else { &measures[index].source }.as_ref().and_then(|source| path_value(document, source)))
    }

    fn into_dense(self: Box<Self>) -> Option<DenseGroups> {
        let rows: Arc<[bool]> = self.measures.iter().map(|measure| measure.aggregate == PivotAggregate::Count && measure.source.is_none() && measure.order.is_none()).collect();
        let blank: Arc<[MeasureState]> = self.states.iter().zip(rows.iter()).filter(|(_, rows)| !**rows).map(|(state, _)| state.clone()).collect();
        let lanes = rows.iter().scan(0, |lane, rows| Some(if *rows { usize::MAX } else { *lane += 1; *lane - 1 })).collect();
        Some(DenseGroups { template: *self, keys: Vec::new(), counts: Vec::new(), states: Vec::new(), last_rows: Vec::new(), touched: Vec::new(), blocks: 0, in_runs: false, units: Vec::new(), rows, stride: blank.len(), blank, lanes })
    }

    fn compact_partial(&self) -> ExecutionResult<Option<Vec<u8>>> {
        // Grouping-key values are omitted: the engine already writes the
        // canonical key once per spill record and seeds it again during merge.
        let mut out = Vec::with_capacity(9 + self.states.len() * 9);
        out.push(3);
        encode_varint(&mut out, self.count);
        for state in &self.states {
            state.encode(&mut out);
        }
        Ok(Some(out))
    }

    fn seed_group_key(&mut self, encoded_key: &[u8]) -> ExecutionResult<bool> {
        if self.key_values.is_some() {
            return Ok(true);
        }
        let Some(values) = decode_explicit_distinct_key_values(encoded_key)? else {
            return Ok(false);
        };
        if values.len() != self.keys.len() {
            return Ok(false);
        }
        self.key_values = Some(values);
        Ok(true)
    }

    fn merge_compact_partial(&mut self, payload: &[u8]) -> ExecutionResult<bool> {
        // Spill runs live only for one query, so only the current format (3) exists.
        let mut input = Decoder::new(payload);
        if input.byte()? != 3 {
            return Ok(false);
        }
        self.count = self.count.checked_add(input.varint()?).ok_or_else(|| {
            ExecutionError::evaluation("group count exceeds the supported u64 range")
        })?;
        for index in 0..self.measures.len() {
            self.states[index].merge_encoded(self.measures[index].aggregate, &mut input)?;
        }
        input.finish()?;
        Ok(true)
    }

    fn finish(self: Box<Self>, ordinal: u64) -> ExecutionResult<SyntheticDocument> {
        let document = group_document(&self.keys, &self.measures, self.key_values, self.count, self.states.into_iter(), |_| true)?;
        Ok(SyntheticDocument::new(DocumentId::synthetic(GROUP_NAMESPACE, ordinal), Arc::new(document)))
    }
}

/// The result row of a group, from its key values, row count and measure
/// states: its top-level fields that `wanted` keeps.
fn group_document(keys: &[IncrementalGroupKey], measures: &[GroupMeasure], key_values: Option<Vec<Option<Value>>>, count: u64, states: impl Iterator<Item = MeasureState>, wanted: impl Fn(&str) -> bool) -> ExecutionResult<Document> {
    let mut document = Document::new();
    for (key, value) in keys.iter().zip(key_values.unwrap_or_default()) {
        let value = value.unwrap_or_else(Value::null);
        match key.output.len() {
            _ if !wanted(key.output.first()) => {}
            1 => drop(document.insert(Arc::clone(key.output.first_shared()), value)),
            _ => insert_path(&mut document, &key.output.iter().collect::<Vec<_>>(), value),
        }
    }
    let mut emitted = false;
    for (measure, state) in measures.iter().zip(states) {
        if let Some(value) = state.finish()? {
            if wanted(&measure.alias) {
                document.insert(Arc::clone(&measure.alias), value);
            }
            emitted = true;
        }
    }
    if !emitted && wanted("count") {
        static COUNT: std::sync::LazyLock<Arc<str>> = std::sync::LazyLock::new(|| Arc::from("count"));
        document.insert(Arc::clone(&COUNT), Value::unsigned(count));
    }
    Ok(document)
}
/// Every group of one `group` stage, with the measure states of all groups
/// in one contiguous vector: the per-row fold touches one small slice
/// instead of a boxed accumulator per group. A group finishes through the
/// same accumulator as [`IncrementalGroupAccumulator::finish`].
#[derive(Debug)]
pub struct DenseGroups {
    template: DefaultIncrementalGroupAccumulator,
    keys: Vec<Option<Vec<Option<Value>>>>,
    counts: Vec<u64>,
    states: Vec<MeasureState>,
    /// Scratch of [`Self::push_batch`]: per group, its last row in the batch.
    last_rows: Vec<u32>,
    touched: Vec<u32>,
    /// Blocks folded, and whether rows run in groups ([`Self::fold_block`]).
    blocks: u32,
    in_runs: bool,
    /// Per measure, the unit its float columns are read in ([`Total::float_unit`]).
    units: Vec<i32>,
    /// Per measure, whether it counts rows (`count` of no field): its value is the group's count, read from
    /// `counts`, its state left as it is ([`Self::states`]).
    rows: Arc<[bool]>,
    /// States per group in `states`: one per measure but those counting rows.
    stride: usize,
    /// The states of a new group, and per measure its place among them (`usize::MAX`: it counts rows).
    blank: Arc<[MeasureState]>,
    lanes: Arc<[usize]>,
}

impl DenseGroups {
    /// Bytes one group holds here, its key values apart: its slots in each vector, counted twice for the room
    /// vectors keep as they grow, and an allowance for the value a measure may own (a text, a list).
    #[must_use]
    pub fn group_bytes(&self) -> usize {
        let owned = |state: &MeasureState| if matches!(state, MeasureState::Sum { .. } | MeasureState::Avg { .. } | MeasureState::Count(_)) { 0 } else { 64 };
        let measures = self.blank.iter().map(|state| std::mem::size_of::<MeasureState>() + owned(state)).sum::<usize>();
        2 * (std::mem::size_of::<u64>() + std::mem::size_of::<u32>() + measures)
    }

    /// Group of a row folded into no group ([`Self::push_batch`]).
    pub const SKIP: u32 = u32::MAX;

    /// Groups created so far (evicted ones included).
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.counts.len()
    }

    /// Sets the key values of `group`: only groups given some hold a slot in `keys` (a `group` whose keys
    /// stay in its key table holds none).
    fn put_keys(&mut self, group: usize, keys: Vec<Option<Value>>) {
        if self.keys.len() <= group {
            self.keys.resize_with(group + 1, || None);
        }
        self.keys[group] = Some(keys);
    }

    /// The states of a new group.
    fn add_states(&mut self) {
        self.states.extend_from_slice(&self.blank);
    }

    /// Folds one row of `group`, as `push` folds a document.
    #[inline]
    pub fn push(&mut self, group: u32, values: &[Option<ProjectedValueRef<'_>>]) -> ExecutionResult<()> {
        let group = group as usize;
        let count = &mut self.counts[group];
        *count = count.checked_add(1).ok_or_else(|| ExecutionError::evaluation("group count exceeds the supported u64 range"))?;
        let states = &mut self.states[group * self.stride..(group + 1) * self.stride];
        let slots = self.template.projected_measure_indexes.iter().zip(self.template.projected_order_indexes.iter()).zip(self.rows.iter()).filter(|(_, rows)| !**rows);
        for (state, ((slot, order), _)) in states.iter_mut().zip(slots) {
            push_slots(state, *slot, *order, |slot| values.get(slot).and_then(Option::as_ref))?;
        }
        Ok(())
    }

    /// Creates a group whose key values are `keys`, in key order.
    pub fn add_keys(&mut self, keys: Vec<Option<Value>>) -> u32 {
        let group = self.counts.len();
        if !keys.is_empty() {
            self.put_keys(group, keys);
        }
        let group = group as u32;
        self.counts.push(0);
        self.add_states();
        group
    }

    /// Folds the rows `rows` of a batch, row `rows[i]` into group
    /// `groups[i]` ([`Self::SKIP`]: no group), measure by measure: the same
    /// states [`Self::push`] reaches row by row. `columns` holds the group
    /// input fields (`None`: no row holds the field).
    pub fn push_batch(&mut self, groups: &[u32], rows: &[u32], columns: &[Option<&super::Column>]) -> ExecutionResult<()> {
        use super::Tag;
        for &group in groups {
            if group != Self::SKIP {
                let count = &mut self.counts[group as usize];
                *count = count.checked_add(1).ok_or_else(|| ExecutionError::evaluation("group count exceeds the supported u64 range"))?;
            }
        }
        let measures = self.stride;
        let pairs = || groups.iter().zip(rows).filter(|(group, _)| **group != Self::SKIP).map(|(group, row)| (*group as usize, *row as usize));
        for (measure, slot) in self.template.projected_measure_indexes.iter().enumerate() {
            // A count of rows is the group's count.
            if self.rows[measure] {
                continue;
            }
            let lane = self.lanes[measure];
            if let Some(order) = self.template.projected_order_indexes[measure] {
                let (order, column) = (columns.get(order).copied().flatten(), slot.and_then(|slot| columns.get(slot).copied().flatten()));
                for (group, row) in pairs() {
                    let (order, value) = (order.and_then(|column| column.value_ref(row)), column.and_then(|column| column.value_ref(row)));
                    self.states[group * measures + lane].push_ordered(order.as_ref(), value.as_ref())?;
                }
                continue;
            }
            let Some(slot) = slot else {
                let row = Value::Bool(true);
                for (group, _) in pairs() {
                    self.states[group * measures + lane].push(Some(&row))?;
                }
                continue;
            };
            let Some(column) = columns.get(*slot).copied().flatten() else {
                for (group, _) in pairs() {
                    self.states[group * measures + lane].push_ref(None)?;
                }
                continue;
            };
            match self.template.states[measure] {
                MeasureState::Sum { .. } | MeasureState::Avg { .. } => {
                    for (group, row) in pairs() {
                        let Some(number) = column.number(row) else { continue };
                        self.states[group * measures + lane].push_number(number)?;
                    }
                }
                MeasureState::Count(_) => {
                    for (group, row) in pairs() {
                        if !matches!(column.tag(row), Tag::Missing | Tag::Null) {
                            let MeasureState::Count(count) = &mut self.states[group * measures + lane] else { unreachable!("count state") };
                            *count = count.checked_add(1).ok_or_else(|| ExecutionError::evaluation("group count exceeds the supported u64 range"))?;
                        }
                    }
                }
                MeasureState::Min { .. } | MeasureState::Max { .. } => {
                    for (group, row) in pairs() {
                        let state = &mut self.states[group * measures + lane];
                        let bits = column.bits(row);
                        match column.tag(row) {
                            Tag::Signed => state.push_extreme(bits as i64 as f64, ProjectedValueRef::Signed(bits as i64))?,
                            Tag::Unsigned => state.push_extreme(bits as f64, ProjectedValueRef::Unsigned(bits))?,
                            Tag::Float => state.push_extreme(f64::from_bits(bits), ProjectedValueRef::Float(f64::from_bits(bits)))?,
                            _ => state.push_ref(column.value_ref(row).as_ref())?,
                        }
                    }
                }
                // Only the batch's last row of each group decides.
                MeasureState::Last { .. } => {
                    let mut last = std::mem::take(&mut self.last_rows);
                    for (group, row) in pairs() {
                        if group >= last.len() {
                            last.resize(group + 1, u32::MAX);
                        }
                        if last[group] == u32::MAX {
                            self.touched.push(group as u32);
                        }
                        last[group] = row as u32;
                    }
                    let mut touched = std::mem::take(&mut self.touched);
                    for group in touched.drain(..) {
                        let row = std::mem::replace(&mut last[group as usize], u32::MAX) as usize;
                        self.states[group as usize * measures + lane].push_ref(column.value_ref(row).as_ref())?;
                    }
                    self.touched = touched;
                    self.last_rows = last;
                }
                _ => {
                    for (group, row) in pairs() {
                        self.states[group * measures + lane].push_ref(column.value_ref(row).as_ref())?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether every sum and average of every group is still exact ([`Total`]): then folding the rows in
    /// another order, or merging partials, gives the same.
    #[must_use]
    pub fn exact(&self) -> bool {
        self.states.iter().all(|state| match state { MeasureState::Sum { total } | MeasureState::Avg { total, .. } => total.exact(), _ => true })
    }

    /// Whether every measure folds blocks ([`Self::fold_block`]): any but a
    /// first or last value, which a block scan out of key order would change.
    #[must_use]
    pub fn folds_blocks(&self) -> bool {
        !self.template.states.iter().any(|state| matches!(state, MeasureState::First { .. } | MeasureState::Last { .. } | MeasureState::FirstBy { .. } | MeasureState::LastBy { .. } | MeasureState::List(_)))
    }

    /// [`Self::push_batch`] for every row of a block, in order: row `i` in
    /// group `groups[i]`; a sum or an average takes the numbers, a count the
    /// values neither null nor missing, a minimum or maximum every value.
    ///
    /// Rows mostly in runs of one group (sixteen rows or more on average,
    /// sampled every 64 blocks) fold run by run when every measure is a
    /// count, sum or average of a typed number column or a count of rows:
    /// a sum then waits on no store of the previous row.
    ///
    /// `offsets` (empty: none) shifts the values of integer columns: input
    /// `slot` stands for `columns[slot] + offsets[slot]`, which the caller
    /// knows fits 64 bits (`x + n` read as `x`: a sum is `Σx + n·rows`).
    pub fn fold_block(&mut self, groups: &[u32], columns: &[&crate::storage::BlockColumn<'_, '_>], offsets: &[i64]) -> ExecutionResult<()> {
        if self.blocks % 64 == 0 {
            let pairs = (1..groups.len()).step_by(16);
            self.in_runs = pairs.clone().filter(|at| groups[*at] != groups[at - 1]).count() * 16 < pairs.len();
        }
        self.blocks = self.blocks.wrapping_add(1);
        if self.in_runs && self.fold_runs(groups, columns, offsets)? {
            return Ok(());
        }
        self.fold_rows(groups, columns, offsets)
    }

    /// [`Self::fold_block`] run by run; `false` (nothing folded) when a
    /// measure needs its cells.
    #[inline(never)]
    fn fold_runs(&mut self, groups: &[u32], columns: &[&crate::storage::BlockColumn<'_, '_>], offsets: &[i64]) -> ExecutionResult<bool> {
        use crate::storage::BlockColumn;
        let measures = self.stride;
        let runs = self.template.projected_measure_indexes.iter().zip(&self.template.states).all(|(slot, state)| match slot.map(|slot| columns[slot]) {
            Some(BlockColumn::Floats(_) | BlockColumn::Signed(_) | BlockColumn::Unsigned(_)) => !matches!(state, MeasureState::First { .. } | MeasureState::Last { .. } | MeasureState::FirstBy { .. } | MeasureState::LastBy { .. } | MeasureState::List(_)),
            None => matches!(state, MeasureState::Count(_)),
            _ => false,
        });
        if !runs {
            return Ok(false);
        }
        // The runs, found once for every measure: their group and rows.
        let mut from = 0;
        let runs = groups.chunk_by(|left, right| left == right).map(|run| { let rows = from..from + run.len(); from = rows.end; (run[0], rows) }).collect::<Vec<_>>();
        runs.iter().for_each(|(group, rows)| self.counts[*group as usize] += rows.len() as u64);
        // Each integer column's run sums, once for the measures reading it
        // (several inputs may be one column, read shifted).
        let mut sums: Vec<(*const i64, Vec<i128>)> = Vec::new();
        for (measure, slot) in self.template.projected_measure_indexes.iter().enumerate() {
            // A count of rows is the group's count.
            if self.rows[measure] {
                continue;
            }
            let states = &mut self.states[self.lanes[measure]..];
            match slot.map(|slot| columns[slot]) {
                // A run of floats read as integers of one unit adds them at once.
                Some(BlockColumn::Floats(values)) if matches!(self.template.states[measure], MeasureState::Sum { .. } | MeasureState::Avg { .. }) && {
                    self.units.resize(self.units.len().max(measure + 1), i32::MAX);
                    Total::float_unit(values, &mut self.units[measure]).is_some()
                } => fold_float_runs(states, measures, &runs, values, self.units[measure]),
                Some(BlockColumn::Floats(values)) => fold_runs(states, measures, &runs, values, Total::add_float, |value| value, ProjectedValueRef::Float)?,
                Some(BlockColumn::Signed(values)) => {
                    let slot = slot.expect("a column has a slot");
                    let at = match sums.iter().position(|(column, _)| *column == values.as_ptr()) {
                        Some(at) => at,
                        None => {
                            sums.push((values.as_ptr(), runs.iter().map(|(_, rows)| values[rows.clone()].iter().map(|value| i128::from(*value)).sum()).collect()));
                            sums.len() - 1
                        }
                    };
                    fold_signed_runs(states, measures, &runs, values, &sums[at].1, offsets.get(slot).copied().unwrap_or(0))?;
                }
                Some(BlockColumn::Unsigned(values)) => fold_runs(states, measures, &runs, values, |total, value| total.add_integer(value.into()), |value| value as f64, ProjectedValueRef::Unsigned)?,
                _ => fold_runs(states, measures, &runs, groups, |_, _| {}, |_| 0.0, |_| ProjectedValueRef::Null)?,
            }
        }
        Ok(true)
    }

    /// [`Self::fold_block`] row by row.
    fn fold_rows(&mut self, groups: &[u32], columns: &[&crate::storage::BlockColumn<'_, '_>], offsets: &[i64]) -> ExecutionResult<()> {
        use crate::storage::BlockColumn;
        // A count cannot overflow: it counts scanned rows.
        groups.iter().for_each(|group| self.counts[*group as usize] += 1);
        let measures = self.stride;
        for (measure, slot) in self.template.projected_measure_indexes.iter().enumerate() {
            // A count of rows is the group's count.
            if self.rows[measure] {
                continue;
            }
            let states = &mut self.states[self.lanes[measure]..];
            // One loop per state and column type: a count, sum or average of
            // a typed number column, or a count of rows, without its cells.
            macro_rules! fold { ($values:expr, $add:expr) => {
                match self.template.states[measure] {
                    MeasureState::Count(_) => groups.iter().for_each(|group| if let MeasureState::Count(count) = &mut states[*group as usize * measures] { *count += 1 }),
                    MeasureState::Avg { .. } => groups.iter().zip($values).for_each(|(group, value)| if let MeasureState::Avg { count, total } = &mut states[*group as usize * measures] {
                        $add(total, value);
                        *count += 1;
                    }),
                    _ => groups.iter().zip($values).for_each(|(group, value)| if let MeasureState::Sum { total } = &mut states[*group as usize * measures] {
                        $add(total, value);
                    }),
                }
            } }
            let fast = matches!(self.template.states[measure], MeasureState::Count(_) | MeasureState::Sum { .. } | MeasureState::Avg { .. });
            let extreme = matches!(self.template.states[measure], MeasureState::Min { .. } | MeasureState::Max { .. });
            let offset = slot.and_then(|slot| offsets.get(slot)).copied().unwrap_or(0);
            match slot.map(|slot| columns[slot]) {
                Some(BlockColumn::Floats(values)) if fast => {
                    // Floats added as integers of one unit, read apart from the states.
                    self.units.resize(self.units.len().max(measure + 1), i32::MAX);
                    match Total::float_unit(values, &mut self.units[measure]) {
                        Some(scale) => fold!(values.iter().copied(), |total: &mut Total, value: f64| total.add_term(Total::term(value, scale), scale, value)),
                        None => fold!(values.iter().copied(), Total::add_float),
                    }
                }
                Some(BlockColumn::Signed(values)) if fast => fold!(values.iter().map(|value| value + offset), |total: &mut Total, value: i64| total.add_integer(value.into())),
                Some(BlockColumn::Unsigned(values)) if fast => fold!(values.iter().copied(), |total: &mut Total, value: u64| total.add_integer(value.into())),
                Some(column @ (BlockColumn::Floats(_) | BlockColumn::Signed(_) | BlockColumn::Unsigned(_))) if extreme => fold_extremes(states, measures, groups, column, offset)?,
                None if matches!(self.template.states[measure], MeasureState::Count(_)) => fold!(std::iter::repeat(0u64), |_: &mut Total, _: u64| {}),
                column => {
                    let present = Value::Bool(true);
                    for (row, group) in groups.iter().enumerate() {
                        let state = &mut states[*group as usize * measures];
                        match column {
                            Some(column) => state.push_ref(column.get(row).as_ref())?,
                            None => state.push(Some(&present))?,
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// The measure states of `group`, a count of rows as its group's count.
    fn states(&self, group: u32) -> impl Iterator<Item = MeasureState> + '_ {
        let (group, count) = (group as usize, self.counts[group as usize]);
        self.rows.iter().enumerate().map(move |(index, rows)| if *rows { MeasureState::Count(count) } else { self.states[group * self.stride + self.lanes[index]].clone() })
    }

    /// Writes into `out` the partial state of `group` as
    /// [`IncrementalGroupAccumulator::compact_partial`] does: a spilled group
    /// merges as an accumulator's.
    pub fn compact(&self, group: u32, out: &mut Vec<u8>) {
        out.clear();
        out.push(3);
        encode_varint(out, self.counts[group as usize]);
        self.states(group).for_each(|state| state.encode(out));
    }

    /// Folds into `group` a partial of [`Self::compact`] (from a spilled run),
    /// as [`IncrementalGroupAccumulator::merge_compact_partial`] does.
    pub fn merge_compact(&mut self, group: u32, payload: &[u8]) -> ExecutionResult<()> {
        let (group, measures) = (group as usize, self.stride);
        let mut input = Decoder::new(payload);
        if input.byte()? != 3 {
            return Err(ExecutionError::evaluation("invalid spilled group partial"));
        }
        let count = &mut self.counts[group];
        *count = count.checked_add(input.varint()?).ok_or_else(|| ExecutionError::evaluation("group count exceeds the supported u64 range"))?;
        // Every state is read; a count of rows is the group's count.
        for (index, measure) in self.template.measures.iter().enumerate() {
            if self.rows[index] {
                MeasureState::decode(measure.aggregate, &mut input)?;
            } else {
                self.states[group * measures + self.lanes[index]].merge_encoded(measure.aggregate, &mut input)?;
            }
        }
        input.finish()
    }

    /// Groups of the same `group` stage, none yet: another thread's.
    #[must_use]
    pub fn empty_like(&self) -> Self {
        Self { template: self.template.clone(), keys: Vec::new(), counts: Vec::new(), states: Vec::new(), last_rows: Vec::new(), touched: Vec::new(), blocks: 0, in_runs: false, units: Vec::new(), rows: Arc::clone(&self.rows), stride: self.stride, blank: Arc::clone(&self.blank), lanes: Arc::clone(&self.lanes) }
    }

    /// Folds into `group` the state of group `from` of `other`, groups of the same `group` stage: as
    /// [`Self::merge_compact`] of its [`Self::compact`], without encoding it.
    pub fn merge_group(&mut self, group: u32, other: &Self, from: u32) -> ExecutionResult<()> {
        let (group, from, measures) = (group as usize, from as usize, self.stride);
        let count = &mut self.counts[group];
        *count = count.checked_add(other.counts[from]).ok_or_else(|| ExecutionError::evaluation("group count exceeds the supported u64 range"))?;
        for (state, other) in self.states[group * measures..(group + 1) * measures].iter_mut().zip(&other.states[from * measures..(from + 1) * measures]) {
            state.merge_from(other)?;
        }
        Ok(())
    }

    /// The key values written in an encoded group key (`None`: not an
    /// explicit-field key).
    pub fn key_values(encoded: &[u8]) -> ExecutionResult<Option<Vec<Option<Value>>>> {
        decode_explicit_distinct_key_values(encoded)
    }

    /// A new accumulator of this group's groups, which merges the partials of
    /// [`Self::compact`].
    #[must_use]
    pub fn accumulator(&self) -> Box<dyn IncrementalGroupAccumulator> {
        self.template.fresh().expect("the default accumulator renews")
    }

    /// Drops every group (spilled): the next group created is group 0.
    pub fn clear(&mut self) {
        self.keys.clear();
        self.counts.clear();
        self.states.clear();
        self.last_rows.clear();
    }

    /// Sets the key values of a group created without them.
    pub fn set_keys(&mut self, group: u32, keys: Vec<Option<Value>>) {
        self.put_keys(group as usize, keys);
    }

    /// Drops a group: it is never finished.
    pub fn evict(&mut self, group: u32) {
        if let Some(keys) = self.keys.get_mut(group as usize) {
            *keys = None;
        }
    }

    /// Result row of `group`, numbered `ordinal`.
    pub fn finish(&mut self, group: u32, ordinal: u64) -> ExecutionResult<SyntheticDocument> {
        let (group, measures) = (group as usize, self.stride);
        let (count, rows) = (self.counts[group], Arc::clone(&self.rows));
        let taken = (0..rows.len()).map(|index| if rows[index] { MeasureState::Count(count) } else { std::mem::replace(&mut self.states[group * measures + self.lanes[index]], MeasureState::Count(0)) }).collect::<Vec<_>>();
        let states = taken.into_iter();
        let document = group_document(&self.template.keys, &self.template.measures, self.keys.get_mut(group).and_then(Option::take), self.counts[group], states, |_| true)?;
        Ok(SyntheticDocument::new(DocumentId::synthetic(GROUP_NAMESPACE, ordinal), Arc::new(document)))
    }

    /// [`Self::finish`]'s row of `group` from its key values `key(field)`, the group left to read again.
    pub fn row(&self, group: u32, key: &dyn Fn(usize) -> Option<Value>) -> ExecutionResult<Document> {
        group_document(&self.template.keys, &self.template.measures, Some((0..self.template.keys.len()).map(key).collect()), self.counts[group as usize], self.states(group), |_| true)
    }

    /// The value of the top-level field `name` in [`Self::row`]'s row, without building the row; `None` when
    /// the row lacks it.
    pub fn cell(&self, group: u32, key: &dyn Fn(usize) -> Option<Value>, name: &str) -> ExecutionResult<Option<Value>> {
        if self.template.keys.iter().any(|field| field.output.first() == name && field.output.len() > 1) {
            return Ok(self.row(group, key)?.remove(name));
        }
        let count = self.counts[group as usize];
        let mut cell = self.template.keys.iter().position(|field| field.output.first() == name).map(|field| key(field).unwrap_or_else(Value::null));
        let mut emitted = false;
        for (measure, state) in self.template.measures.iter().zip(self.states(group)) {
            let wanted = *measure.alias == *name;
            if wanted || (!emitted && name == "count") {
                if let Some(value) = state.finish()? {
                    emitted = true;
                    cell = if wanted { Some(value) } else { cell };
                }
            }
        }
        Ok(if !emitted && name == "count" { Some(Value::unsigned(count)) } else { cell })
    }
}

/// Where the top-level field of a group's row ([`DenseGroups::row`]) comes
/// from, the same for every group of a stage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupField {
    /// The `n`-th key, of one level.
    Key(usize),
    /// The `n`-th measure, a count, sum, average, extreme or pick.
    Measure(usize),
    /// The count of a group without measures.
    Count,
    /// No group's row holds it.
    Missing,
}

impl DenseGroups {
    /// Where every group's field `name` comes from; `None` when it depends
    /// on the group (`count` beside measures, a name two items share, a
    /// key of several levels), to read with [`Self::cell`].
    #[must_use]
    pub fn field(&self, name: &str) -> Option<GroupField> {
        let keys = self.template.keys.iter().filter(|key| key.output.first() == name).collect::<Vec<_>>();
        let measures = self.template.measures.iter().enumerate().filter(|(_, measure)| *measure.alias == *name).map(|(index, _)| index).collect::<Vec<_>>();
        match (keys.as_slice(), measures.as_slice()) {
            // Without measures, the count of rows takes the place of a key named `count` in the row.
            ([_], []) if name == "count" && self.template.measures.is_empty() => Some(GroupField::Count),
            ([key], []) if key.output.len() == 1 => self.template.keys.iter().position(|other| std::ptr::eq(other, *key)).map(GroupField::Key),
            ([], [measure]) => matches!(self.template.states[*measure], MeasureState::Count(_) | MeasureState::Sum { .. } | MeasureState::Avg { .. } | MeasureState::Min { .. } | MeasureState::Max { .. } | MeasureState::First { .. } | MeasureState::Last { .. }).then_some(GroupField::Measure(*measure)),
            ([], []) if name == "count" => self.template.measures.is_empty().then_some(GroupField::Count),
            ([], []) => Some(GroupField::Missing),
            _ => None,
        }
    }

    /// The value of measure `measure` ([`GroupField::Measure`]) of `group`, as [`Self::cell`] reads it, without
    /// copying its state: `Ok(None)` when the row lacks it; `Err(())` for a total that is no number (read it
    /// with [`Self::cell`], which tells why).
    #[allow(clippy::result_unit_err)]
    pub fn measure(&self, group: u32, measure: usize) -> Result<Option<ProjectedValueRef<'_>>, ()> {
        let finite = |total: f64| if total.is_finite() { Ok(ProjectedValueRef::Float(crate::helpers::normalize_zero(total))) } else { Err(()) };
        if self.rows[measure] {
            return Ok(Some(ProjectedValueRef::Unsigned(self.counts[group as usize])));
        }
        Ok(Some(match &self.states[group as usize * self.stride + self.lanes[measure]] {
            MeasureState::Sum { total } if !total.seen => return Ok(None),
            MeasureState::Sum { total } => match total.number() { Number::Signed(total) => ProjectedValueRef::Signed(total), number => finite(number.to_f64())? },
            MeasureState::Avg { count: 0, .. } => ProjectedValueRef::Null,
            MeasureState::Avg { count, total } => finite(total.to_f64() / *count as f64)?,
            MeasureState::Min { value } | MeasureState::Max { value } | MeasureState::First { value } | MeasureState::Last { value } => value.as_ref().map_or(ProjectedValueRef::Null, ProjectedValueRef::borrowed),
            MeasureState::Count(count) => ProjectedValueRef::Unsigned(*count),
            _ => return Err(()),
        }))
    }

    /// The value of key field `field` of `group`, created with its keys ([`Self::add_keys`]).
    #[must_use]
    pub fn key(&self, group: u32, field: usize) -> Option<&Value> {
        self.keys.get(group as usize)?.as_ref()?.get(field)?.as_ref()
    }

    /// [`Self::measure`] as an owned value, a value the state holds shared, not copied.
    #[allow(clippy::result_unit_err)]
    pub fn measure_value(&self, group: u32, measure: usize) -> Result<Option<Value>, ()> {
        if let Some(MeasureState::Min { value } | MeasureState::Max { value } | MeasureState::First { value } | MeasureState::Last { value }) = (!self.rows[measure]).then(|| &self.states[group as usize * self.stride + self.lanes[measure]]) {
            return Ok(Some(value.clone().unwrap_or_else(Value::null)));
        }
        Ok(self.measure(group, measure)?.as_ref().map(ProjectedValueRef::to_value))
    }

    /// The row count of `group`.
    #[must_use]
    pub fn count(&self, group: u32) -> u64 { self.counts[group as usize] }
}

/// Identifier of the `ordinal`-th row a `group` gives (from 1).
#[must_use]
pub fn group_row_id(ordinal: u64) -> DocumentId {
    DocumentId::synthetic(GROUP_NAMESPACE, ordinal)
}

/// Folds a typed number column into minimum or maximum states, row `i`
/// into the state of group `groups[i]` ([`MeasureState::push_extreme`]).
/// Out of [`DenseGroups::fold_rows`]: its loops keep their code.
#[inline(never)]
fn fold_extremes(states: &mut [MeasureState], measures: usize, groups: &[u32], column: &crate::storage::BlockColumn<'_, '_>, offset: i64) -> ExecutionResult<()> {
    use crate::storage::BlockColumn;
    fn fold<T: Copy>(states: &mut [MeasureState], measures: usize, groups: &[u32], values: &[T], float: impl Fn(T) -> f64, cell: impl Fn(T) -> ProjectedValueRef<'static>) -> ExecutionResult<()> {
        groups.iter().zip(values).try_for_each(|(group, value)| states[*group as usize * measures].push_extreme(float(*value), cell(*value)))
    }
    match column {
        BlockColumn::Floats(values) => fold(states, measures, groups, values, |value| value, ProjectedValueRef::Float),
        BlockColumn::Signed(values) => fold(states, measures, groups, values, |value| (value + offset) as f64, |value| ProjectedValueRef::Signed(value + offset)),
        BlockColumn::Unsigned(values) => fold(states, measures, groups, values, |value| value as f64, ProjectedValueRef::Unsigned),
        _ => unreachable!("a typed number column"),
    }
}

/// [`fold_runs`] for an integer column standing for `values + offset`
/// ([`DenseGroups::fold_block`]), each run's sum in `sums` (exact, in 128
/// bits): a run adds `sum + offset·len` to its group's total at once. An
/// extreme takes the run's smallest or largest value.
fn fold_signed_runs(states: &mut [MeasureState], measures: usize, runs: &[(u32, std::ops::Range<usize>)], values: &[i64], sums: &[i128], offset: i64) -> ExecutionResult<()> {
    for ((group, rows), sum) in runs.iter().zip(sums) {
        let values = &values[rows.clone()];
        let run_total = sum + i128::from(offset) * values.len() as i128;
        match &mut states[*group as usize * measures] {
            MeasureState::Count(count) => *count += values.len() as u64,
            MeasureState::Avg { count, total } => {
                *count += values.len() as u64;
                total.add_integer(run_total);
            }
            MeasureState::Sum { total } => total.add_integer(run_total),
            state @ (MeasureState::Min { .. } | MeasureState::Max { .. }) => {
                let minimum = matches!(state, MeasureState::Min { .. });
                let extreme = if minimum { values.iter().min() } else { values.iter().max() }.copied().unwrap_or_default() + offset;
                state.push_extreme(extreme as f64, ProjectedValueRef::Signed(extreme))?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// [`fold_runs`] of floats into sums or averages: each run's floats, integers of the unit `2^scale`
/// ([`Total::float_unit`]), added up in 128 bits, then to its group's total at once (one by one past 128 bits).
fn fold_float_runs(states: &mut [MeasureState], measures: usize, runs: &[(u32, std::ops::Range<usize>)], values: &[f64], scale: i32) {
    for (group, rows) in runs {
        let values = &values[rows.clone()];
        let add = |total: &mut Total| match values.iter().try_fold(0i128, |sum, value| sum.checked_add(Total::term(*value, scale))) {
            Some(sum) => total.add_floats_sum(sum, scale),
            None => values.iter().for_each(|value| total.add_float(*value)),
        };
        match &mut states[*group as usize * measures] {
            MeasureState::Avg { count, total } => {
                *count += values.len() as u64;
                add(total);
            }
            MeasureState::Sum { total } => add(total),
            _ => unreachable!("a sum or an average"),
        }
    }
}

/// Folds typed `values` into the count, sum, average, minimum or maximum
/// states of their groups, laid `measures` per group, run by run (`runs`:
/// the group and rows of consecutive rows of one group), each into a state
/// held in registers, in row order: `add` adds a value to a total, `float`
/// is the value compared, `cell` the value. An extreme takes the run's
/// first extreme value by float order (all of them when some cannot
/// compare).
#[inline(always)]
fn fold_runs<T: Copy>(states: &mut [MeasureState], measures: usize, runs: &[(u32, std::ops::Range<usize>)], values: &[T], add: impl Fn(&mut Total, T), float: impl Fn(T) -> f64, cell: impl Fn(T) -> ProjectedValueRef<'static>) -> ExecutionResult<()> {
    for (group, rows) in runs {
        let values = &values[rows.clone()];
        match &mut states[*group as usize * measures] {
            MeasureState::Count(count) => *count += values.len() as u64,
            MeasureState::Avg { count, total } => {
                *count += values.len() as u64;
                values.iter().for_each(|value| add(total, *value));
            }
            MeasureState::Sum { total } => values.iter().for_each(|value| add(total, *value)),
            state @ (MeasureState::Min { .. } | MeasureState::Max { .. }) => {
                let minimum = matches!(state, MeasureState::Min { .. });
                let wanted = if minimum { std::cmp::Ordering::Less } else { std::cmp::Ordering::Greater };
                // Compared as floats, as the row path compares numbers.
                let extreme = values[1..].iter().try_fold(values[0], |best, value| Some(if float(*value).partial_cmp(&float(best))? == wanted { *value } else { best }));
                match extreme {
                    Some(extreme) => state.push_ref(Some(&cell(extreme)))?,
                    None => values.iter().try_for_each(|value| state.push_ref(Some(&cell(*value))))?,
                }
            }
            _ => {}
        }
    }
    Ok(())
}

const GROUP_NAMESPACE: u64 = 0x0067_726f_7570;
const GROUP_MARKER_PREFIX: &str = "__og_group_";
const GROUP_KEY_MARKER_PREFIX: &str = "__og_group_key_";

/// Resolves the physical group layout.
///
/// Returns `(grouping_keys, required_input_fields)`: grouping keys exclude the
/// planner's internal measure markers, while required input fields replace each
/// marker with its source path. This is the shape storage projection must use.
pub fn group_field_layout( fields: &[ExpressionFieldPath], ) -> ExecutionResult<(Vec<ExpressionFieldPath>, Vec<ExpressionFieldPath>)> {
    let mut grouping_keys = Vec::new();
    let mut required = Vec::new();

    for field in fields {
        if let Some(measure) = decode_group_measure_marker(field)? {
            for source in measure.source.into_iter().chain(measure.order) {
                if !required.contains(&source) {
                    required.push(source);
                }
            }
        } else if let Some((source, _output)) = decode_group_key_marker(field)? {
            grouping_keys.push(source.clone());
            if !required.contains(&source) {
                required.push(source);
            }
        } else {
            grouping_keys.push(field.clone());
            if !required.contains(field) {
                required.push(field.clone());
            }
        }
    }

    Ok((grouping_keys, required))
}

/// Renders group fields as written by the user (`region as zone, avg(qty) as mean`).
pub(crate) fn describe_group_fields(fields: &[ExpressionFieldPath]) -> String {
    fields
        .iter()
        .map(|field| {
            if let Ok(Some(measure)) = decode_group_measure_marker(field) {
                let source = measure.source.map(|source| source.to_string()).unwrap_or_default() + &measure.order.map(|order| format!(" by {order}")).unwrap_or_default();
                format!("{}({source}) as {}", measure.aggregate.as_str(), measure.alias)
            } else if let Ok(Some((source, output))) = decode_group_key_marker(field) {
                format!("{source} as {output}")
            } else {
                field.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// A grouping key of a `group`: its source field and output name; `None`
/// for a measure.
pub(crate) fn group_key_item(field: &ExpressionFieldPath) -> Option<(ExpressionFieldPath, ExpressionFieldPath)> {
    match decode_group_key_marker(field) {
        Ok(Some(key)) => Some(key),
        Ok(None) if !field.first().starts_with(GROUP_MARKER_PREFIX) => Some((field.clone(), field.clone())),
        _ => None,
    }
}

/// One item of a compact `group` as written: its source field, its output
/// name, and whether it is summed; `None` for any other group field.
pub(crate) fn compact_group_item(field: &ExpressionFieldPath) -> Option<(ExpressionFieldPath, String, bool)> {
    if let Ok(Some(measure)) = decode_group_measure_marker(field) {
        return (measure.aggregate == PivotAggregate::Sum && measure.order.is_none()).then_some((measure.source?, measure.alias.to_string(), true));
    }
    match decode_group_key_marker(field) {
        Ok(Some((source, output))) => Some((source, output.to_string(), false)),
        Ok(None) if !field.first().starts_with(GROUP_MARKER_PREFIX) => Some((field.clone(), field.to_string(), false)),
        _ => None,
    }
}

pub fn decode_group_key_marker( field: &ExpressionFieldPath, ) -> ExecutionResult<Option<(ExpressionFieldPath, ExpressionFieldPath)>> {
    let Some((source, _, output)) = decode_group_path_marker(field, GROUP_KEY_MARKER_PREFIX, "key")?
    else {
        return Ok(None);
    };
    let Some(source) = source else {
        return Err(ExecutionError::evaluation("group key marker has no source field"));
    };
    let output = ExpressionFieldPath::new(output.split('.')).map_err(|error| {
        ExecutionError::evaluation(format!("invalid encoded group output path: {error}"))
    })?;
    Ok(Some((source, output)))
}

/// Decodes `__og_group_<prefix-rest>` into `(source, order, output)`. An
/// empty source (a row `count` measure) decodes as `None`; an ordered measure
/// encodes `<source> <order>`.
fn decode_group_path_marker( field: &ExpressionFieldPath, prefix: &str, marker_kind: &str, ) -> ExecutionResult<Option<(Option<ExpressionFieldPath>, Option<ExpressionFieldPath>, String)>> {
    let segments = field.iter().collect::<Vec<_>>();
    if segments.len() != 1 {
        return Ok(None);
    }

    let Some(encoded) = segments[0].strip_prefix(prefix) else {
        return Ok(None);
    };
    let Some((source_hex, output_hex)) = encoded.split_once('_') else {
        return Err(ExecutionError::evaluation(format!(
            "invalid encoded group {marker_kind} marker"
        )));
    };

    let output = decode_group_marker_text(output_hex)?;
    if source_hex.is_empty() {
        return Ok(Some((None, None, output)));
    }
    let source = decode_group_marker_text(source_hex)?;
    let path = |text: &str| ExpressionFieldPath::new(text.split('.')).map_err(|error| {
        ExecutionError::evaluation(format!("invalid encoded group source path: {error}"))
    });
    let (source, order) = source.split_once(' ').map_or((source.as_str(), None), |(source, order)| (source, Some(order)));
    Ok(Some((Some(path(source)?), order.map(path).transpose()?, output)))
}

/// Decodes a measure marker `__og_group_<aggregate>_<source hex>_<alias hex>`.
/// The measures of a `group` whose every measure is a `min` or `max` of a
/// top-level field: their fields, and whether each is a `max`. `None` for
/// any other measure (a count, a sum…) or a group without one.
pub(crate) fn group_extremes(fields: &[ExpressionFieldPath]) -> Option<Vec<(ExpressionFieldPath, bool)>> {
    let mut extremes = Vec::new();
    for field in fields {
        if let Some(measure) = decode_group_measure_marker(field).ok()? {
            let maximum = match measure.aggregate { PivotAggregate::Minimum => false, PivotAggregate::Maximum => true, _ => return None };
            extremes.push((measure.source.filter(|source| source.len() == 1)?, maximum));
        }
    }
    (!extremes.is_empty()).then_some(extremes)
}

fn decode_group_measure_marker( field: &ExpressionFieldPath, ) -> ExecutionResult<Option<GroupMeasure>> {
    let Some(rest) = field.first().strip_prefix(GROUP_MARKER_PREFIX) else {
        return Ok(None);
    };
    for aggregate in AGGREGATES {
        let name = aggregate.as_str();
        if !rest.strip_prefix(name).is_some_and(|rest| rest.starts_with('_')) {
            continue;
        }
        let prefix = format!("{GROUP_MARKER_PREFIX}{name}_");
        let Some((source, order, alias)) = decode_group_path_marker(field, &prefix, name)? else {
            return Ok(None);
        };
        if source.is_none() && aggregate != PivotAggregate::Count {
            return Err(ExecutionError::evaluation(format!("group {name} measure requires a field")));
        }
        if order.is_some() != matches!(aggregate, PivotAggregate::FirstBy | PivotAggregate::LastBy) {
            return Err(ExecutionError::evaluation(format!("group {name} measure has a misplaced order field")));
        }
        return Ok(Some(GroupMeasure { aggregate, source, order, alias: alias.into() }));
    }
    Ok(None)
}

fn decode_group_marker_text(text: &str) -> ExecutionResult<String> {
    if !text.len().is_multiple_of(2) {
        return Err(ExecutionError::evaluation(
            "invalid hexadecimal group marker",
        ));
    }

    let mut bytes = Vec::with_capacity(text.len() / 2);
    for index in (0..text.len()).step_by(2) {
        let byte = u8::from_str_radix(&text[index..index + 2], 16)
            .map_err(|_| ExecutionError::evaluation("invalid hexadecimal group marker"))?;
        bytes.push(byte);
    }

    String::from_utf8(bytes)
        .map_err(|_| ExecutionError::evaluation("group marker is not valid UTF-8"))
}

/// How a compiled stage relates its output fields to its input fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StageOutput {
    /// Every input field passes through, except the written ones.
    Rewritten,
    /// Only the written fields are output.
    Projected,
    /// The row is replaced by a value of unknown shape (`root`).
    Replaced,
}

/// What an expanding stage makes of one slot row.
#[derive(Debug)]
pub enum SlotExpansion {
    /// The row passes through unchanged.
    Keep,
    /// The row is removed.
    Drop,
    /// The row passes through with these slots written.
    Set(Vec<(ExpressionFieldPath, Option<Value>)>),
    /// One row per item: `field` holds the item and `index` its position.
    Each { field: ExpressionFieldPath, index: Option<ExpressionFieldPath>, items: Arc<[Value]> },
}

/// A native row-local stage (`derive`, `select … as`, `rename`, `drop`,
/// `root`, `near`, `unwind`, `first`/`single`) compiled once per plan:
/// expressions are parsed and paths resolved before the first row.
///
/// It also declares the input fields it reads and the fields it writes, so
/// planning can reason about field usage without knowing the stage.
#[derive(Debug)]
pub struct CompiledStage {
    operation: CompiledOperation,
    pub(crate) reads: Arc<[ExpressionFieldPath]>,
    pub(crate) writes: Arc<[ExpressionFieldPath]>,
    output: StageOutput,
}

#[derive(Debug)]
enum CompiledOperation {
    Derive(Vec<(ExpressionFieldPath, Expression)>),
    Select(Vec<(ExpressionFieldPath, SelectSource)>),
    Rename { source: ExpressionFieldPath, target: ExpressionFieldPath },
    Drop(Vec<ExpressionFieldPath>),
    Near(NearSpec),
    Root(ExpressionFieldPath),
    Project(Option<ExpressionFieldPath>),
    Unwind { field: ExpressionFieldPath, index: Option<ExpressionFieldPath>, keep_empty: bool },
    /// A stage executed elsewhere (`sample`): compiled only for its properties.
    Passthrough,
}

#[derive(Debug)]
enum SelectSource {
    Field(ExpressionFieldPath),
    Expression(Expression),
}

/// What a stage that runs on slots does, for executors that compile it
/// their own way (see [`CompiledStage::slot_operation`]).
pub(crate) enum SlotOperation<'a> {
    /// Assignments in order; later ones read earlier results.
    Derive(&'a [(ExpressionFieldPath, Expression)]),
    /// `select`: each target reads a field (`Ok`) or an expression (`Err`).
    Select(Vec<(&'a ExpressionFieldPath, Result<&'a ExpressionFieldPath, &'a Expression>)>),
    Rename { source: &'a ExpressionFieldPath, target: &'a ExpressionFieldPath },
    Drop(&'a [ExpressionFieldPath]),
}

impl CompiledStage {
    /// Compiles a native stage from its planned arguments; `None` for a stage
    /// this runtime does not implement.
    pub fn compile(stage: Stage, arguments: &str) -> ExecutionResult<Option<Self>> {
        let mut reads = Vec::new();
        let mut writes = Vec::new();
        let mut output = StageOutput::Rewritten;
        let operation = match stage {
            Stage::Derive => {
                let mut assignments = Vec::new();
                for (field, source) in split_derive_assignments(arguments)? {
                    let expression = parse_expression(source).map_err(|error| {
                        ExecutionError::evaluation(format!("invalid derive expression {source:?}: {error}"))
                    })?;
                    read_expression_fields(&expression, &writes, &mut reads);
                    let target = runtime_path(field, "derive field")?;
                    // `f = f` leaves `f` as it is (a conditional folded by its parameter).
                    if !matches!(expression.kind(), super::ExpressionKind::Field(path) if *path == target) {
                        writes.push(target.clone());
                    }
                    assignments.push((target, expression));
                }
                CompiledOperation::Derive(assignments)
            }
            Stage::Select => {
                output = StageOutput::Projected;
                let mut items = Vec::new();
                for (item_index, item) in split_projection_items(arguments)?.into_iter().enumerate() {
                    let item = item.trim();
                    if item.is_empty() {
                        return Err(ExecutionError::evaluation(format!(
                            "invalid select projection at index {item_index}: projection is empty"
                        )));
                    }
                    let source = match item.rsplit_once(" as ") {
                        Some((source, _)) => {
                            let source = source.trim();
                            let expression = parse_expression(source).map_err(|error| {
                                ExecutionError::evaluation(format!("invalid select expression {source:?}: {error}"))
                            })?;
                            read_expression_fields(&expression, &writes, &mut reads);
                            SelectSource::Expression(expression)
                        }
                        None => {
                            let field = runtime_path(item, "select source")?;
                            push_unique(&mut reads, &field);
                            SelectSource::Field(field)
                        }
                    };
                    let target = runtime_path(item.rsplit_once(" as ").map_or(item, |(_, target)| target), "select target")?;
                    writes.push(target.clone());
                    items.push((target, source));
                }
                CompiledOperation::Select(items)
            }
            Stage::Rename => {
                let (source, target) = arguments.split_once(" as ").ok_or_else(|| {
                    ExecutionError::evaluation("invalid rename runtime payload: expected `<source> as <target>`")
                })?;
                let source = runtime_path(source, "rename source")?;
                let target = runtime_path(target, "rename target")?;
                reads.push(source.clone());
                writes.extend([source.clone(), target.clone()]);
                CompiledOperation::Rename { source, target }
            }
            Stage::Drop => {
                writes = arguments.split(',').map(|field| runtime_path(field, "drop field")).collect::<ExecutionResult<_>>()?;
                CompiledOperation::Drop(writes.clone())
            }
            Stage::Near => {
                let spec = NearSpec::parse(arguments)?;
                reads.push(spec.field.clone());
                writes.push(runtime_path("_distance", "near output")?);
                CompiledOperation::Near(spec)
            }
            Stage::Root => {
                output = StageOutput::Replaced;
                let path = runtime_path(arguments, "root field")?;
                reads.push(path.clone());
                CompiledOperation::Root(path)
            }
            Stage::First | Stage::Single => {
                let field = arguments.trim();
                if field.is_empty() {
                    CompiledOperation::Project(None)
                } else {
                    output = StageOutput::Projected;
                    let path = runtime_path(field, "projection field")?;
                    reads.push(path.clone());
                    writes.push(path.clone());
                    CompiledOperation::Project(Some(path))
                }
            }
            Stage::Unwind => {
                let spec = super::syntax::UnwindSpec::parse(arguments).map_err(ExecutionError::evaluation)?;
                let field = runtime_path(spec.field, "unwind field")?;
                let index = spec.index.map(|index| runtime_path(index, "unwind index")).transpose()?;
                reads.push(field.clone());
                writes.push(field.clone());
                writes.extend(index.clone());
                CompiledOperation::Unwind { field, index, keep_empty: spec.keep_empty }
            }
            // The reservoir runs in the executors; rows keep every field.
            Stage::Sample => CompiledOperation::Passthrough,
            _ => return Ok(None),
        };
        Ok(Some(Self { operation, reads: Arc::from(reads), writes: Arc::from(writes), output }))
    }

    /// Output fields relative to input fields, as an execution property.
    #[must_use]
    pub fn output_fields(&self) -> super::Fields<'_> {
        match self.output {
            StageOutput::Rewritten if self.writes.is_empty() => super::Fields::Preserved,
            StageOutput::Rewritten => super::Fields::Rewritten(&self.writes),
            StageOutput::Projected => super::Fields::Projected(&self.writes),
            StageOutput::Replaced => super::Fields::Computed,
        }
    }

    /// Whether the stage can run on a [`SlotRow`]: it turns one row into one
    /// row and every field it writes is top-level, so each write lands in a
    /// slot of its own. Reads may be nested; they walk the top-level slot.
    #[must_use]
    pub fn runs_on_slots(&self) -> bool {
        matches!(
            self.operation,
            CompiledOperation::Derive(_) | CompiledOperation::Select(_) | CompiledOperation::Rename { .. } | CompiledOperation::Drop(_) | CompiledOperation::Near(_)
        ) && self.writes.iter().all(|field| field.len() == 1)
    }

    /// The operation of a stage that runs on slots
    /// ([`Self::runs_on_slots`]); `None` otherwise.
    pub(crate) fn slot_operation(&self) -> Option<SlotOperation<'_>> {
        if !self.runs_on_slots() {
            return None;
        }
        Some(match &self.operation {
            CompiledOperation::Derive(assignments) => SlotOperation::Derive(assignments),
            CompiledOperation::Select(items) => SlotOperation::Select(items.iter().map(|(target, source)| (target, match source {
                SelectSource::Field(field) => Ok(field),
                SelectSource::Expression(expression) => Err(expression),
            })).collect()),
            CompiledOperation::Rename { source, target } => SlotOperation::Rename { source, target },
            CompiledOperation::Drop(paths) => SlotOperation::Drop(paths),
            _ => return None,
        })
    }

    /// Field, index field and `keep empty` of an `unwind` that runs on
    /// slots ([`Self::expands_on_slots`]); `None` otherwise.
    pub(crate) fn unwind_operation(&self) -> Option<(&ExpressionFieldPath, Option<&ExpressionFieldPath>, bool)> {
        match &self.operation {
            CompiledOperation::Unwind { field, index, keep_empty } if self.expands_on_slots() => Some((field, index.as_ref(), *keep_empty)),
            _ => None,
        }
    }

    /// Whether the stage can run on a [`SlotRow`] by turning it into any
    /// number of rows (`unwind`), each landing its writes in top-level slots.
    #[must_use]
    pub fn expands_on_slots(&self) -> bool {
        matches!(self.operation, CompiledOperation::Unwind { .. }) && self.writes.iter().all(|field| field.len() == 1)
    }

    /// What an expanding stage does to one slot row, with the same semantics
    /// as [`Self::apply`] on the document holding the row's present slots.
    /// Only valid when [`Self::expands_on_slots`] holds.
    pub fn expand_slots(&self, row: &SlotRow<'_>) -> ExecutionResult<SlotExpansion> {
        let CompiledOperation::Unwind { field, index, keep_empty } = &self.operation else {
            return Err(ExecutionError::unsupported_operator("stage", "does not expand slot rows"));
        };
        let null_index = || index.iter().map(|index| (index.clone(), Some(Value::null()))).collect::<Vec<_>>();
        Ok(match row.get(field) {
            Some(Value::Array(items)) if !items.is_empty() => SlotExpansion::Each {
                field: field.clone(),
                index: index.clone(),
                items: Arc::clone(items),
            },
            // An empty (or null) array drops the row unless `keep empty`
            // asks to keep it with the field set to null.
            Some(Value::Array(_) | Value::Null) if *keep_empty => {
                let mut writes = vec![(field.clone(), Some(Value::null()))];
                writes.extend(null_index());
                SlotExpansion::Set(writes)
            }
            Some(Value::Array(_)) => SlotExpansion::Drop,
            // A missing field or a scalar passes through unchanged (with a null index).
            Some(_) | None if index.is_some() => SlotExpansion::Set(null_index()),
            _ => SlotExpansion::Keep,
        })
    }

    /// When the stage cannot fail on any row whose fields have the kinds
    /// `field` gives (see [`super::total_kinds`]), the kinds it leaves in the
    /// fields it writes: `None` for a field it removes. `None` when the stage
    /// may fail, or is not a row-local rewrite of top-level fields.
    #[must_use]
    pub fn total_effects(&self, field: &dyn Fn(&ExpressionFieldPath) -> Option<super::Kinds>) -> Option<Vec<(ExpressionFieldPath, Option<super::Kinds>)>> {
        if !self.writes.iter().all(|path| path.len() == 1) {
            return None;
        }
        let mut effects: Vec<(ExpressionFieldPath, Option<super::Kinds>)> = Vec::new();
        let lookup = |effects: &[(ExpressionFieldPath, Option<super::Kinds>)], path: &ExpressionFieldPath| {
            match effects.iter().rev().find(|(written, _)| written.first() == path.first()) {
                Some((_, kinds)) if path.len() == 1 => *kinds,
                Some(_) => None,
                None => field(path),
            }
        };
        match &self.operation {
            CompiledOperation::Derive(assignments) => {
                for (target, expression) in assignments {
                    let kinds = super::total_kinds(expression, &|path| lookup(&effects, path))?;
                    effects.push((target.clone(), Some(kinds)));
                }
            }
            CompiledOperation::Rename { source, target } => {
                // A missing source leaves the row unchanged: the target keeps
                // what it held, so only a source every row holds is followed.
                let kinds = lookup(&effects, source)?;
                effects.push((source.clone(), None));
                effects.push((target.clone(), Some(kinds)));
            }
            CompiledOperation::Drop(paths) => effects.extend(paths.iter().map(|path| (path.clone(), None))),
            _ => return None,
        }
        Some(effects)
    }

    /// Applies the stage to one slot row, with the same semantics as
    /// [`Self::apply`] on the document holding the row's present slots.
    /// Only valid when [`Self::runs_on_slots`] holds.
    pub fn apply_slots(&self, row: &mut SlotRow<'_>) -> ExecutionResult<bool> {
        match &self.operation {
            // A row without the vector field is dropped.
            CompiledOperation::Near(spec) => {
                let Some(value) = row.get(&spec.field) else {
                    return Ok(false);
                };
                let distance = Value::float(spec.distance_value(value)?).map_err(|error| ExecutionError::evaluation(format!("invalid near distance: {error}")))?;
                row.set(&runtime_path("_distance", "near output")?, Some(distance));
            }
            CompiledOperation::Derive(assignments) => {
                for (target, expression) in assignments {
                    let value = super::eval::evaluate(expression, &*row)?;
                    row.set(target, Some(value));
                }
            }
            CompiledOperation::Select(items) => {
                // Later items see the aliases written by earlier ones, as the
                // document path's scope does; only the targets are output.
                let mut produced = Vec::with_capacity(items.len());
                for (target, source) in items {
                    let value = match source {
                        SelectSource::Field(field) => row.get(field).cloned(),
                        SelectSource::Expression(expression) => Some(super::eval::evaluate(expression, &*row)?),
                    };
                    if let Some(value) = value {
                        if items.len() > 1 {
                            row.set(target, Some(value.clone()));
                        }
                        produced.push((target, value));
                    }
                }
                row.clear();
                for (target, value) in produced {
                    row.set(target, Some(value));
                }
            }
            CompiledOperation::Rename { source, target } => {
                if let Some(value) = row.take(source) {
                    row.set(target, Some(value));
                }
            }
            CompiledOperation::Drop(paths) => {
                for path in paths {
                    row.set(path, None);
                }
            }
            _ => return Err(ExecutionError::unsupported_operator("stage", "not runnable on slot rows")),
        }
        Ok(true)
    }

    /// Runs the stage on `document`; inside a `lookup`, `scope` (the outer
    /// row and both aliases) resolves fields as the sub-pipeline's `where`
    /// does.
    /// Whether this stage is a `derive`.
    #[must_use]
    pub const fn derives(&self) -> bool {
        matches!(self.operation, CompiledOperation::Derive(_))
    }

    /// A `derive` run on `document` itself; `None` for any other stage.
    pub fn derive(&self, document: &mut Document) -> Option<ExecutionResult<()>> {
        let CompiledOperation::Derive(assignments) = &self.operation else {
            return None;
        };
        Some(assignments.iter().try_for_each(|(target, expression)| {
            let value = super::eval::evaluate_document(expression, document)?;
            insert_path(document, &target.segments, value);
            Ok(())
        }))
    }

    pub fn apply(&self, document: &Document, scope: Option<LookupScope<'_>>) -> ExecutionResult<CustomOperatorResult> {
        let replace = |document: Document| Ok(CustomOperatorResult::Replace(Arc::new(document)));
        let evaluate = |expression: &Expression, inner: &Document| match scope {
            Some((outer, inner_alias, outer_alias)) => super::eval::evaluate(expression, &LookupFields { inner, inner_alias, outer, outer_alias }),
            None => super::eval::evaluate_document(expression, inner),
        };
        match &self.operation {
            CompiledOperation::Derive(assignments) => {
                let mut result = document.clone();
                for (target, expression) in assignments {
                    // Assignments apply in order, so later ones can use earlier results.
                    let value = evaluate(expression, &result)?;
                    insert_path(&mut result, &target.segments, value);
                }
                replace(result)
            }
            CompiledOperation::Select(items) => {
                let mut result = Document::new();
                // Later items may use aliases introduced earlier; copy the row only then.
                let mut seen: Option<Document> = None;
                for (target, source) in items {
                    let inner = seen.as_ref().unwrap_or(document);
                    let value = match (source, scope) {
                        (SelectSource::Field(field), None) => path_value(inner, field).cloned(),
                        (SelectSource::Field(field), Some((outer, inner_alias, outer_alias))) => match (LookupFields { inner, inner_alias, outer, outer_alias }).resolve_field(field) {
                            super::eval::SemanticValue::Present(value) => Some(value),
                            super::eval::SemanticValue::Missing => None,
                        },
                        (SelectSource::Expression(expression), _) => Some(evaluate(expression, inner)?),
                    };
                    // Inside a `lookup`, `select o.region` writes `region`, as the
                    // source alias does at the top level.
                    let target = match (&target.segments[..], scope) {
                        ([alias, rest @ ..], Some((_, inner, outer))) if !rest.is_empty() && [inner, outer].contains(&Some(&**alias)) => rest,
                        (segments, _) => segments,
                    };
                    if let Some(value) = value {
                        if items.len() > 1 {
                            insert_path(seen.get_or_insert_with(|| document.clone()), target, value.clone());
                        }
                        insert_path(&mut result, target, value);
                    }
                }
                replace(result)
            }
            CompiledOperation::Rename { source, target } => {
                let mut result = document.clone();
                let Some(value) = remove_path(&mut result, &source.segments) else {
                    return Ok(CustomOperatorResult::Keep);
                };
                insert_path(&mut result, &target.segments, value);
                replace(result)
            }
            CompiledOperation::Drop(paths) => {
                let mut result = document.clone();
                let mut changed = false;
                for path in paths {
                    changed |= remove_path(&mut result, &path.segments).is_some();
                }
                if changed { replace(result) } else { Ok(CustomOperatorResult::Keep) }
            }
            CompiledOperation::Near(spec) => {
                let Some(value) = path_value(document, &spec.field) else {
                    return Ok(CustomOperatorResult::Discard);
                };
                let distance = spec.distance_value(value)?;
                let mut result = document.clone();
                result.insert("_distance", Value::float(distance).map_err(|error| {
                    ExecutionError::evaluation(format!("invalid near distance: {error}"))
                })?);
                replace(result)
            }
            CompiledOperation::Root(path) => {
                let value = path_value(document, path)
                    .ok_or_else(|| ExecutionError::evaluation(format!("root field {:?} is missing", path.to_string())))?;
                let Value::Object(root) = value else {
                    return Err(ExecutionError::evaluation(format!("root field {:?} must be an object", path.to_string())));
                };
                Ok(CustomOperatorResult::Replace(Arc::clone(root)))
            }
            CompiledOperation::Project(None) | CompiledOperation::Passthrough => Ok(CustomOperatorResult::Keep),
            CompiledOperation::Project(Some(path)) => {
                let mut result = Document::new();
                if let Some(value) = path_value(document, path) {
                    insert_path(&mut result, &path.segments, value.clone());
                }
                replace(result)
            }
            CompiledOperation::Unwind { field, index, keep_empty } => {
                let with_item = |value: Value, position: Option<usize>| {
                    let mut result = document.clone();
                    insert_path(&mut result, &field.segments, value);
                    if let Some(index) = index {
                        let position = position.map_or_else(Value::null, |position| Value::unsigned(position as u64));
                        insert_path(&mut result, &index.segments, position);
                    }
                    Arc::new(result)
                };
                match path_value(document, field) {
                    Some(Value::Array(values)) if !values.is_empty() => Ok(CustomOperatorResult::Expand(
                        values.iter().cloned().enumerate().map(|(position, value)| with_item(value, Some(position))).collect(),
                    )),
                    // An empty (or null) array drops the row unless `keep empty`
                    // asks to keep it with the field set to null.
                    Some(Value::Array(_) | Value::Null) if *keep_empty => Ok(CustomOperatorResult::Replace(with_item(Value::null(), None))),
                    Some(Value::Array(_)) => Ok(CustomOperatorResult::Expand(Vec::new())),
                    // A missing field or a scalar passes through unchanged (with a null index).
                    Some(value) if index.is_some() => Ok(CustomOperatorResult::Replace(with_item(value.clone(), None))),
                    None => match index {
                        Some(index) => {
                            let mut result = document.clone();
                            insert_path(&mut result, &index.segments, Value::null());
                            replace(result)
                        }
                        None => Ok(CustomOperatorResult::Keep),
                    },
                    Some(_) => Ok(CustomOperatorResult::Keep),
                }
            }
        }
    }
}

/// Parses a stage field path (`a.b.c`), rejecting empty segments.
fn runtime_path(text: &str, context: &str) -> ExecutionResult<ExpressionFieldPath> {
    let segments = parse_runtime_path(text, context)?;
    ExpressionFieldPath::new(segments).map_err(|error| ExecutionError::evaluation(error.to_string()))
}

/// Adds the fields an expression reads, except those the stage wrote earlier.
fn read_expression_fields(expression: &Expression, written: &[ExpressionFieldPath], reads: &mut Vec<ExpressionFieldPath>) {
    expression.for_each_field(&mut |field| {
        if !written.contains(field) {
            push_unique(reads, field);
        }
    });
}

fn push_unique(fields: &mut Vec<ExpressionFieldPath>, field: &ExpressionFieldPath) {
    if !fields.contains(field) {
        fields.push(field.clone());
    }
}

fn parse_runtime_path<'a>(text: &'a str, context: &str) -> ExecutionResult<Vec<&'a str>> {
    let text = text.trim();

    if text.is_empty() {
        return Err(ExecutionError::evaluation(format!(
            "{context} must not be empty"
        )));
    }

    let segments = text.split('.').map(str::trim).collect::<Vec<_>>();

    if segments.iter().any(|segment| segment.is_empty()) {
        return Err(ExecutionError::evaluation(format!(
            "{context} contains an empty path segment"
        )));
    }

    Ok(segments)
}

fn remove_path<S: AsRef<str>>(document: &mut Document, path: &[S]) -> Option<Value> {
    let (first, rest) = path.split_first()?;
    let first = first.as_ref();

    if rest.is_empty() {
        return document.remove(first);
    }

    let original = document.remove(first)?;
    let Some(parent) = original.as_object() else {
        document.insert(first, original);
        return None;
    };

    let mut nested = parent.clone();
    let removed = remove_path(&mut nested, rest);

    if let Some(value) = removed {
        if !nested.is_empty() {
            document.insert(first, Value::object(nested));
        }
        Some(value)
    } else {
        document.insert(first, original);
        None
    }
}

pub(super) fn insert_path<S: AsRef<str>>(document: &mut Document, path: &[S], value: Value) {
    let Some((first, rest)) = path.split_first() else {
        return;
    };
    let first = first.as_ref();

    if rest.is_empty() {
        document.insert(first, value);
        return;
    }

    let mut nested = document
        .remove(first)
        .and_then(Value::into_object)
        .map(|document| document.as_ref().clone())
        .unwrap_or_default();

    insert_path(&mut nested, rest, value);
    document.insert(first, Value::object(nested));
}

pub(crate) fn path_value<'a>(document: &'a Document, path: &ExpressionFieldPath) -> Option<&'a Value> {
    let mut segments = path.iter();
    let first = segments.next()?;
    let mut value = document.get(first)?;

    for segment in segments {
        value = value.as_object()?.get(segment)?;
    }

    Some(value)
}

fn cloned_path_value(document: &Document, path: &ExpressionFieldPath) -> Option<Value> {
    path_value(document, path).cloned()
}

fn decode_explicit_distinct_key_values( bytes: &[u8], ) -> ExecutionResult<Option<Vec<Option<Value>>>> {
    let mut input = Decoder::new(bytes);
    if input.byte()? != 1 {
        return Ok(None);
    }
    let count = input.len()?;
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        values.push(match input.byte()? {
            0 => None,
            1 => Some(input.value()?),
            _ => return Ok(None),
        });
    }
    input.finish()?;
    Ok(Some(values))
}

fn stable_values_key(values: &[Option<Value>]) -> String {
    values
        .iter()
        .map(|value| format!("{value:?}"))
        .collect::<Vec<_>>()
        .join("\u{1f}")
}

/// Writes the label of a pivot column: its values joined by `.`, or
/// `value` when the pivot has no column field.
fn write_column_label<'a>(output: &mut String, values: impl ExactSizeIterator<Item = Option<&'a Value>>) {
    use std::fmt::Write as _;
    if values.len() == 0 {
        output.push_str("value");
        return;
    }
    for (index, value) in values.enumerate() {
        if index > 0 {
            output.push('.');
        }
        let _ = match value {
            Some(Value::String(value)) => { output.push_str(value); Ok(()) }
            Some(Value::Bool(value)) => write!(output, "{value}"),
            Some(Value::Number(value)) => { output.push_str(&format_number(*value)); Ok(()) }
            Some(Value::Null) | None => { output.push_str("null"); Ok(()) }
            Some(time @ (Value::Date(_) | Value::Timestamp(_))) => { output.push_str(&time.time_text().unwrap_or_default()); Ok(()) }
            Some(other) => write!(output, "{other:?}"),
        };
    }
}

/// Kind byte of a total written short: an integer total within `i64`, as a zigzag varint.
const SHORT_TOTAL: u8 = 3;

fn encode_total(output: &mut Vec<u8>, total: &Total) {
    let (kind, scale, bits) = total.parts();
    let wide = (u128::from(bits[1]) << 64 | u128::from(bits[0])) as i128;
    if let (0, Ok(short)) = (kind, i64::try_from(wide)) {
        output.push(SHORT_TOTAL);
        return encode_varint(output, (short << 1 ^ short >> 63) as u64);
    }
    output.push(kind);
    output.extend_from_slice(&scale.to_be_bytes());
    bits.iter().for_each(|bits| output.extend_from_slice(&bits.to_be_bytes()));
}

fn decode_total(input: &mut Decoder<'_>) -> ExecutionResult<Total> {
    let kind = input.byte()?;
    let parts = if kind == SHORT_TOTAL {
        let zigzag = input.varint()?;
        let wide = i128::from((zigzag >> 1) as i64 ^ -((zigzag & 1) as i64));
        Some((0, 0, [wide as u64, (wide >> 64) as u64]))
    } else {
        Some((kind, i16::from_be_bytes([input.byte()?, input.byte()?]), [input.u64()?, input.u64()?]))
    };
    parts.and_then(|(kind, scale, bits)| Total::from_parts(kind, scale, bits)).ok_or_else(|| ExecutionError::evaluation("invalid compact group total"))
}

fn float_value(value: f64) -> ExecutionResult<Value> {
    Value::float(value)
        .map_err(|error| ExecutionError::evaluation(format!("invalid pivot number: {error}")))
}

fn format_number(value: Number) -> String {
    match value {
        Number::Signed(value) => value.to_string(),
        Number::Unsigned(value) => value.to_string(),
        Number::Float(value) => value.to_string(),
    }
}

fn split_projection_items(source: &str) -> ExecutionResult<Vec<&str>> {
    super::syntax::split_top_level(source, ',')
        .map_err(|message| ExecutionError::evaluation(format!("invalid select projection list: {message}")))
}

pub(crate) fn split_derive_assignments(source: &str) -> ExecutionResult<Vec<(&str, &str)>> {
    let parts = super::syntax::split_top_level(source, ',')
        .map_err(|message| ExecutionError::evaluation(format!("invalid derive assignment list: {message}")))?;
    parts
        .into_iter()
        .enumerate()
        .map(|(index, part)| {
            let Some((field, expression)) = part.split_once('=') else {
                return Err(ExecutionError::evaluation(format!(
                    "invalid derive assignment at index {index}: expected `field=expression`"
                )));
            };
            let field = field.trim();
            let expression = expression.trim();
            if field.is_empty() || expression.is_empty() {
                return Err(ExecutionError::evaluation(format!(
                    "invalid derive assignment at index {index}: field and expression are required"
                )));
            }
            if field.split('.').any(str::is_empty) {
                return Err(ExecutionError::evaluation(format!(
                    "invalid derive field path {field:?}"
                )));
            }
            Ok((field, expression))
        })
        .collect()
}

/// `derive` and `select … as` evaluate through the common expression evaluator.
#[cfg(test)]
mod tests {
    impl super::RuntimeMaterializer { pub(crate) const fn new() -> Self { Self } }
    impl super::RuntimeMaterializer { pub(crate) fn write_projected_ref_distinct_key_indexes( &self, values: &[Option<crate::storage::ProjectedValueRef<'_>>], indexes: &[usize], key: &mut Vec<u8>, ) { key.clear(); key.push(1); encode_len(key, indexes.len()); for index in indexes { match values.get(*index).and_then(Option::as_ref) { Some(value) => { key.push(1); encode_projected_ref(key, value); } None => key.push(0), } } } pub(crate) fn materialize_pivot( &self, specification: &PivotSpecification, documents: &[Arc<Document>], ) -> ExecutionResult<Vec<SyntheticDocument>> { let mut accumulator = self.incremental_pivot(specification); for document in documents { accumulator.push(document)?; } let mut rows = Vec::new(); Box::new(accumulator).finish(Vec::new(), &mut |row| { rows.push(row); Ok(()) })?; Ok(rows) } pub(crate) fn materialize_group( &self, fields: &[ExpressionFieldPath], documents: &[Arc<Document>], ) -> ExecutionResult<Vec<SyntheticDocument>> { let template = DefaultIncrementalGroupAccumulator::new(fields)?; let mut groups: BTreeMap<Vec<u8>, DefaultIncrementalGroupAccumulator> = BTreeMap::new(); for document in documents { let mut encoded = Vec::new(); encode_len(&mut encoded, template.keys.len()); for key in template.keys.iter() { match path_value(document, &key.source) { Some(value) => { encoded.push(1); encode_value(&mut encoded, value); } None => encoded.push(0), } } groups .entry(encoded) .or_insert_with(|| template.clone()) .push(document)?; } groups .into_values() .enumerate() .map(|(index, group)| Box::new(group).finish(index as u64 + 1)) .collect() } pub(crate) fn write_projected_ref_distinct_key( &self, fields: &[ExpressionFieldPath], values: &[Option<crate::storage::ProjectedValueRef<'_>>], indexes: &[usize], key: &mut Vec<u8>, ) -> ExecutionResult<()> { if fields.is_empty() || fields.len() != indexes.len() { return Err(ExecutionError::evaluation( "projected distinct requires an explicit field layout", )); }
        if indexes.iter().any(|index| *index >= values.len()) { return Err(ExecutionError::evaluation( "projected distinct slots do not match the source layout", )); } self.write_projected_ref_distinct_key_indexes(values, indexes, key); Ok(()) } pub(crate) fn materialize_projected_sort_comparison( &self, keys: &[SortKey], left: &[Option<Value>], right: &[Option<Value>], ) -> ExecutionResult<Ordering> { if left.len() != keys.len() || right.len() != keys.len() { return Err(ExecutionError::evaluation( "projected sort values do not match the sort-key layout", )); } crate::query::executor::compare_owned_projected_rows(keys, left, right) } }
    use std::cell::Cell;

    use super::*;
    use crate::storage::{ScanOptions, StorageEngine, StorageResult, StoredDocument};

    struct CountingRead<'a> {
        inner: Box<dyn StorageRead + 'a>,
        gets: Cell<usize>,
    }

    impl StorageRead for CountingRead<'_> {
        fn get(
            &self,
            collection: &CollectionId,
            id: &DocumentId,
        ) -> StorageResult<Option<StoredDocument>> {
            self.gets.set(self.gets.get() + 1);
            self.inner.get(collection, id)
        }

        fn scan(
            &self,
            collection: &CollectionId,
            options: ScanOptions,
        ) -> StorageResult<Vec<StoredDocument>> {
            self.inner.scan(collection, options)
        }

        fn collection_exists(&self, collection: &CollectionId) -> StorageResult<bool> {
            self.inner.collection_exists(collection)
        }

        fn collections(&self) -> StorageResult<Vec<CollectionId>> {
            self.inner.collections()
        }
    }

    #[test] fn derive_subtracts_fields_and_preserves_the_source_document() { let mut document = Document::new(); document.insert("CAFacture", Value::unsigned(120)); document.insert("COGS", Value::unsigned(45)); let result = RuntimeMaterializer::new() .materialize_custom("derive", "Marge=CAFacture-COGS", &document) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("derive should replace the result document"); }; assert_eq!(result.get("Marge"), Some(&Value::signed(75))); assert_eq!(document.get("Marge"), None); assert_eq!(document.get("CAFacture"), Some(&Value::unsigned(120))); }
    #[test] fn pivot_columns_of_dates_are_labelled_by_their_iso_text() { let mut label = String::new(); write_column_label(&mut label, [Some(&Value::date(20_423)), Some(&Value::timestamp(0))].into_iter()); assert_eq!(label, "2025-12-01.1970-01-01T00:00:00.000Z"); }
    #[test] fn pivot_columns_sharing_a_label_share_their_cells() { use crate::query::plan_values::{PivotAggregate, PivotSpecification, PivotValue}; let field = |name: &str| ExpressionFieldPath::new([name]).unwrap(); let specification = PivotSpecification::new([field("region")], [field("month")], [PivotValue::new(field("revenue"), PivotAggregate::Sum, None::<&str>).unwrap(), PivotValue::new(field("revenue"), PivotAggregate::Count, Some("n")).unwrap()]).unwrap(); let row = |region: &str, month: Value, revenue: Value| Arc::new(Document::from_fields([("region", Value::string(region)), ("month", month), ("revenue", revenue)])); let documents = [row("north", Value::signed(1), Value::signed(2)), row("north", Value::string("1"), Value::float(0.5).unwrap()), row("south", Value::Null, Value::signed(7)), row("north", Value::signed(2), Value::string("x"))]; let result = RuntimeMaterializer::new().materialize_pivot(&specification, &documents).unwrap(); assert_eq!(result.len(), 2); let north = result[0].document(); assert_eq!(north.get("region"), Some(&Value::string("north"))); assert_eq!(north.get("1.revenue"), Some(&Value::float(2.5).unwrap())); assert_eq!(north.get("1.n"), Some(&Value::unsigned(2))); assert_eq!(north.get("2.revenue"), Some(&Value::signed(0))); assert_eq!(north.get("2.n"), Some(&Value::unsigned(1))); let south = result[1].document(); assert_eq!(south.get("null.revenue"), Some(&Value::signed(7))); assert_eq!(south.len(), 3); }
    #[test] fn derive_supports_unary_positive_without_colliding_with_pivot_numeric_conversion() { let mut document = Document::new(); document.insert("amount", Value::signed(-12)); let result = RuntimeMaterializer::new() .materialize_custom("derive", "copy=+amount", &document) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("derive should replace the result document"); }; assert_eq!(result.get("copy"), Some(&Value::signed(-12))); }
    #[test] fn derive_applies_multiple_assignments_to_nested_targets() { let mut document = Document::new(); document.insert("revenue", Value::unsigned(200)); document.insert("cost", Value::unsigned(50)); let result = RuntimeMaterializer::new() .materialize_custom("derive",  "metrics.margin=revenue-cost, metrics.ratio=(revenue-cost)/revenue", &document, ) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("derive should replace the result document"); }; let metrics = result .get("metrics") .and_then(Value::as_object) .expect("derive should create the nested object"); assert_eq!(metrics.get("margin"), Some(&Value::signed(150))); assert_eq!(metrics.get("ratio"), Some(&Value::float(0.75).unwrap())); }
    #[test] fn derive_rejects_division_by_zero() { let mut document = Document::new(); document.insert("revenue", Value::unsigned(200)); document.insert("zero", Value::unsigned(0)); let error = RuntimeMaterializer::new() .materialize_custom("derive", "ratio=revenue/zero", &document) .unwrap_err(); assert!(error.to_string().contains("division by zero")); }
    #[test] fn root_replaces_with_nested_object() { let mut nested = Document::new(); nested.insert("answer", Value::unsigned(42)); let mut wrapper = Document::new(); wrapper.insert("nested", Value::object(nested)); let mut document = Document::new(); document.insert("payload", Value::object(wrapper)); let result = RuntimeMaterializer::new() .materialize_custom("root", "payload.nested", &document) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("root should replace the result document"); }; assert_eq!(result.get("answer"), Some(&Value::unsigned(42))); }
    #[test] fn root_rejects_missing_or_non_object_fields() { let materializer = RuntimeMaterializer::new(); let missing = materializer .materialize_custom("root", "payload", &Document::new()) .unwrap_err(); assert!(missing.to_string().contains("is missing")); let mut document = Document::new(); document.insert("payload", "not an object"); let scalar = materializer .materialize_custom("root", "payload", &document) .unwrap_err(); assert!(scalar.to_string().contains("must be an object")); }
    #[test] fn near_adds_cosine_distance_without_mutating_the_source_document() { let mut document = Document::new(); document.insert( "embedding", Value::array([Value::float(1.0).unwrap(), Value::float(0.0).unwrap()]), ); let result = RuntimeMaterializer::new() .materialize_custom("near", "embedding, [1.0, 0.0]", &document) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("near should replace the result document"); }; assert_eq!(result.get("_distance"), Some(&Value::float(0.0).unwrap())); assert_eq!(document.get("_distance"), None); }
    #[test] fn near_discards_documents_without_the_vector_field() { let result = RuntimeMaterializer::new() .materialize_custom("near", "embedding, [1.0, 0.0]", &Document::new()) .unwrap(); assert!(matches!(result, CustomOperatorResult::Discard)); }
    #[test] fn near_rejects_dimension_mismatches() { let mut document = Document::new(); document.insert( "embedding", Value::array([Value::float(1.0).unwrap(), Value::float(0.0).unwrap()]), ); let error = RuntimeMaterializer::new() .materialize_custom("near", "embedding, [1.0]", &document) .unwrap_err(); assert!(error.to_string().contains("near dimension mismatch")); }
    #[test] fn select_materializes_the_selected_fields() { let mut document = Document::new(); document.insert("a", Value::unsigned(1)); document.insert("b", Value::unsigned(2)); let field = ExpressionFieldPath::new(["a"]).unwrap(); let selected = RuntimeMaterializer::new() .materialize_select(&[field], &document) .unwrap(); assert_eq!(selected.get("a"), Some(&Value::unsigned(1))); assert_eq!(selected.get("b"), None);}
    #[test] fn select_aliases_may_be_mixed_with_plain_fields() { let mut document = Document::new(); document.insert("CAFacture", Value::unsigned(100)); document.insert("COGS", Value::unsigned(40)); let result = RuntimeMaterializer::new() .materialize_custom("select", "CAFacture as CA, COGS", &document) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("select should replace the result document"); }; assert_eq!(result.get("CA"), Some(&Value::unsigned(100))); assert_eq!(result.get("COGS"), Some(&Value::unsigned(40))); assert_eq!(result.get("CAFacture"), None); }
    #[test] fn select_expression_can_reference_an_alias_defined_earlier() { let mut document = Document::new(); document.insert("CAFacture", Value::unsigned(100)); document.insert("COGS", Value::unsigned(40)); let result = RuntimeMaterializer::new() .materialize_custom( "select", "CAFacture as CA, COGS, CA - COGS as Marge", &document, ) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("select should replace the result document"); }; assert_eq!(result.get("CA"), Some(&Value::unsigned(100))); assert_eq!(result.get("COGS"), Some(&Value::unsigned(40))); assert_eq!(result.get("Marge"), Some(&Value::signed(60))); }
    #[test] fn rename_moves_a_top_level_field() { let mut document = Document::new(); document.insert("name", Value::string("Alice")); document.insert("age", Value::unsigned(42)); let result = RuntimeMaterializer::new() .materialize_custom("rename", "name as display_name", &document) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("rename should replace the document"); }; assert_eq!(result.get("name"), None); assert_eq!(result.get("display_name"), Some(&Value::string("Alice"))); assert_eq!(result.get("age"), Some(&Value::unsigned(42))); }
    #[test] fn rename_moves_a_nested_field_and_prunes_empty_parent() { let mut profile = Document::new(); profile.insert("name", Value::string("Alice")); let mut document = Document::new(); document.insert("profile", Value::object(profile)); let result = RuntimeMaterializer::new() .materialize_custom("rename", "profile.name as display_name", &document) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("rename should replace the document"); }; assert_eq!(result.get("profile"), None); assert_eq!(result.get("display_name"), Some(&Value::string("Alice"))); }
    #[test] fn rename_keeps_document_when_source_is_missing() { let document = Document::new(); let result = RuntimeMaterializer::new() .materialize_custom("rename", "missing as present", &document) .unwrap(); assert!(matches!(result, CustomOperatorResult::Keep)); }
    #[test] fn drop_removes_multiple_fields_and_prunes_empty_parents() { let mut profile = Document::new(); profile.insert("secret", Value::string("hidden")); let mut document = Document::new(); document.insert("age", Value::unsigned(42)); document.insert("name", Value::string("Alice")); document.insert("profile", Value::object(profile)); let result = RuntimeMaterializer::new() .materialize_custom("drop", "age, profile.secret", &document) .unwrap(); let CustomOperatorResult::Replace(result) = result else { panic!("drop should replace the document"); }; assert_eq!(result.get("age"), None); assert_eq!(result.get("profile"), None); assert_eq!(result.get("name"), Some(&Value::string("Alice"))); }
    #[test] fn drop_keeps_document_when_no_field_exists() { let document = Document::new(); let result = RuntimeMaterializer::new() .materialize_custom("drop", "missing, profile.secret", &document) .unwrap(); assert!(matches!(result, CustomOperatorResult::Keep)); }
    #[test] fn distinct_without_fields_uses_the_complete_document() { let mut first = Document::new(); first.insert("a", Value::unsigned(1)); first.insert("b", Value::unsigned(2)); let mut same = Document::new(); same.insert("b", Value::unsigned(2)); same.insert("a", Value::unsigned(1)); let mut different = Document::new(); different.insert("a", Value::unsigned(1)); different.insert("b", Value::unsigned(3)); let materializer = RuntimeMaterializer::new(); let first_key = materializer.materialize_distinct_key(&[], &first).unwrap(); let same_key = materializer.materialize_distinct_key(&[], &same).unwrap(); let different_key = materializer .materialize_distinct_key(&[], &different) .unwrap(); assert_eq!(first_key, same_key); assert_ne!(first_key, different_key); }
    #[test] fn distinct_fields_ignore_unselected_fields() { let mut first = Document::new(); first.insert("a", Value::unsigned(1)); first.insert("b", Value::unsigned(2)); let mut second = Document::new(); second.insert("a", Value::unsigned(1)); second.insert("b", Value::unsigned(99)); let fields = [ExpressionFieldPath::new(["a"]).unwrap()]; let materializer = RuntimeMaterializer::new(); assert_eq!( materializer .materialize_distinct_key(&fields, &first) .unwrap(), materializer .materialize_distinct_key(&fields, &second) .unwrap() ); }
    #[test] fn distinct_keeps_missing_separate_from_null() { let missing = Document::new(); let mut null = Document::new(); null.insert("a", Value::null()); let fields = [ExpressionFieldPath::new(["a"]).unwrap()]; let materializer = RuntimeMaterializer::new(); assert_ne!( materializer .materialize_distinct_key(&fields, &missing) .unwrap(), materializer .materialize_distinct_key(&fields, &null) .unwrap() ); }
    #[test] fn buffered_distinct_matches_allocating_key() { let mut document = Document::new(); document.insert("a", Value::unsigned(1)); document.insert("b", Value::string("two")); let materializer = RuntimeMaterializer::new(); let expected = materializer .materialize_distinct_key(&[], &document) .unwrap(); let mut key = Vec::new(); materializer .write_distinct_key(&[], &document, &mut key) .unwrap(); assert_eq!(expected.as_ref(), key.as_slice()); }
    #[test] fn projected_distinct_matches_document_key_for_explicit_fields() { let field = ExpressionFieldPath::new(["a"]).unwrap(); let fields = [field]; let mut document = Document::new(); document.insert("a", Value::string("hello")); let materializer = RuntimeMaterializer::new(); let expected = materializer .materialize_distinct_key(&fields, &document) .unwrap(); let values = [Some(crate::storage::ProjectedValueRef::String("hello"))]; let mut key = Vec::new(); materializer .write_projected_ref_distinct_key(&fields, &values, &[0], &mut key) .unwrap(); assert_eq!(expected.as_ref(), key.as_slice()); }
    #[test] fn projected_sort_matches_document_sort_semantics() { let field = ExpressionFieldPath::new(["a"]).unwrap(); let keys = [SortKey::ascending(field)]; let mut one = Document::new(); one.insert("a", Value::unsigned(1)); let mut two = Document::new(); two.insert("a", Value::unsigned(2)); let materializer = RuntimeMaterializer::new(); assert_eq!( materializer .materialize_projected_sort_comparison( &keys, &[Some(Value::unsigned(1))], &[Some(Value::unsigned(2))], ) .unwrap(), materializer .materialize_sort_comparison(&keys, &one, &two) .unwrap(), ); }
    #[test] fn sort_compares_ascending_and_descending_values() { let mut one = Document::new(); one.insert("a", Value::unsigned(1)); let mut two = Document::new(); two.insert("a", Value::unsigned(2)); let field = ExpressionFieldPath::new(["a"]).unwrap(); let materializer = RuntimeMaterializer::new(); assert_eq!( materializer .materialize_sort_comparison(&[SortKey::ascending(field.clone())], &one, &two) .unwrap(), Ordering::Less ); assert_eq!( materializer .materialize_sort_comparison(&[SortKey::descending(field)], &one, &two) .unwrap(), Ordering::Greater ); }
    #[test] fn sort_uses_later_keys_when_values_are_equal() { let mut left = Document::new(); left.insert("a", Value::unsigned(1)); left.insert("b", Value::unsigned(2)); let mut right = Document::new(); right.insert("a", Value::unsigned(1)); right.insert("b", Value::unsigned(3)); let keys = [ SortKey::ascending(ExpressionFieldPath::new(["a"]).unwrap()), SortKey::ascending(ExpressionFieldPath::new(["b"]).unwrap()), ]; assert_eq!( RuntimeMaterializer::new() .materialize_sort_comparison(&keys, &left, &right) .unwrap(), Ordering::Less ); }
    #[test] fn sort_orders_null_values_like_missing_values() { let mut null = Document::new(); null.insert("a", Value::Null); let mut present = Document::new(); present.insert("a", Value::unsigned(1)); let field = ExpressionFieldPath::new(["a"]).unwrap(); assert_eq!( RuntimeMaterializer::new() .materialize_sort_comparison( &[SortKey::ascending(field.clone())], &null, &present, ) .unwrap(), Ordering::Less ); assert_eq!( RuntimeMaterializer::new() .materialize_projected_sort_comparison(&[SortKey::descending(field)], &[Some(Value::Null)], &[Some(Value::unsigned(1))],) .unwrap(), Ordering::Greater ); }
    #[test] fn sort_orders_missing_values_deterministically() { let missing = Document::new(); let mut present = Document::new(); present.insert("a", Value::unsigned(1)); let field = ExpressionFieldPath::new(["a"]).unwrap(); assert_eq!( RuntimeMaterializer::new() .materialize_sort_comparison( &[SortKey::ascending(field.clone())], &missing, &present, ) .unwrap(), Ordering::Less ); assert_eq!( RuntimeMaterializer::new() .materialize_sort_comparison(&[SortKey::descending(field)], &missing, &present,) .unwrap(), Ordering::Greater ); }
    #[test] fn borrowed_path_value_reads_nested_fields_without_materializing_a_clone() { let mut nested = Document::new(); nested.insert("value", Value::unsigned(42)); let mut document = Document::new(); document.insert("nested", Value::object(nested)); let path = ExpressionFieldPath::new(["nested", "value"]).unwrap(); let value = path_value(&document, &path).expect("path exists"); assert_eq!(value, &Value::unsigned(42)); }
    #[test] fn group_field_layout_resolves_aliased_keys_to_source_fields() { let fields = [ ExpressionFieldPath::new(["__og_group_key_61727469636c65_436c69656e74"]).unwrap(), ExpressionFieldPath::new(["__og_group_sum_6361_546f74616c"]).unwrap(), ]; let (grouping, required) = group_field_layout(&fields).unwrap(); assert_eq!( grouping, vec![ExpressionFieldPath::new(["article"]).unwrap()] ); assert_eq!( required, vec![ ExpressionFieldPath::new(["article"]).unwrap(), ExpressionFieldPath::new(["ca"]).unwrap(), ] ); }
    #[test] fn group_materializes_aliased_key_without_changing_group_identity() { let mut first = Document::new(); first.insert("article", Value::string("A")); let mut second = Document::new(); second.insert("article", Value::string("A")); let fields = [ExpressionFieldPath::new(["__og_group_key_61727469636c65_436c69656e74"]).unwrap()]; let documents = vec![Arc::new(first), Arc::new(second)]; let groups = RuntimeMaterializer::new() .materialize_group(&fields, &documents) .unwrap(); assert_eq!(groups.len(), 1); assert_eq!( groups[0].document().get("Client"), Some(&Value::string("A")) ); assert!(groups[0].document().get("article").is_none()); assert_eq!(groups[0].document().get("count"), Some(&Value::unsigned(2))); }
    #[test] fn incremental_group_materializes_aliased_key() { let fields = [ExpressionFieldPath::new(["__og_group_key_61727469636c65_436c69656e74"]).unwrap()]; let mut accumulator = RuntimeMaterializer::new() .incremental_group(&fields) .unwrap(); let mut document = Document::new(); document.insert("article", Value::string("A")); accumulator.push(&document).unwrap(); let grouped = accumulator.finish(1).unwrap(); assert_eq!(grouped.document().get("Client"), Some(&Value::string("A"))); assert!(grouped.document().get("article").is_none()); }
    #[test] fn group_field_layout_resolves_sum_markers_to_source_fields() { let fields = [ ExpressionFieldPath::new(["tPeriode"]).unwrap(), ExpressionFieldPath::new(["__og_group_sum_434146616374757265_434146616374757265"]) .unwrap(), ]; let (grouping, required) = group_field_layout(&fields).unwrap(); assert_eq!( grouping, vec![ExpressionFieldPath::new(["tPeriode"]).unwrap()] ); assert_eq!( required, vec![ ExpressionFieldPath::new(["tPeriode"]).unwrap(), ExpressionFieldPath::new(["CAFacture"]).unwrap(), ] ); }
    #[test] fn fresh_group_accumulators_share_the_template_and_start_empty() { let fields = [ExpressionFieldPath::new(["period"]).unwrap(), ExpressionFieldPath::new(["__og_group_sum_6361_6361"]).unwrap()]; let mut template = RuntimeMaterializer::new().incremental_group(&fields).unwrap(); let row = |period: &str, ca: u64| { let mut document = Document::new(); document.insert("period", Value::string(period)); document.insert("ca", Value::unsigned(ca)); document }; template.push(&row("2026-01", 5)).unwrap(); let mut fresh = template.fresh().expect("the default accumulator makes fresh copies"); fresh.push(&row("2026-02", 2)).unwrap(); fresh.push(&row("2026-02", 3)).unwrap(); let grouped = fresh.finish(1).unwrap(); assert_eq!((grouped.document().get("period"), grouped.document().get("ca")), (Some(&Value::string("2026-02")), Some(&Value::signed(5)))); }
    #[test] fn incremental_group_folds_summable_values_without_retaining_rows() { let fields = [ ExpressionFieldPath::new(["period"]).unwrap(), ExpressionFieldPath::new(["__og_group_sum_6361_6361"]).unwrap(), ]; let mut accumulator = RuntimeMaterializer::new() .incremental_group(&fields) .unwrap(); for _ in 0..100_000 { let mut document = Document::new(); document.insert("period", Value::string("2026-01")); document.insert("ca", Value::unsigned(2)); accumulator.push(&document).unwrap(); } let grouped = accumulator.finish(1).unwrap(); assert_eq!( grouped.document().get("period"), Some(&Value::string("2026-01")) ); assert_eq!( grouped.document().get("ca"), Some(&Value::signed(200_000)) ); assert!(grouped.document().get("count").is_none()); }
    #[test] fn group_counts_documents_by_one_key() { let mut first = Document::new(); first.insert("article", Value::string("A")); let mut second = Document::new(); second.insert("article", Value::string("A")); let mut third = Document::new(); third.insert("article", Value::string("B")); let documents = vec![Arc::new(first), Arc::new(second), Arc::new(third)]; let keys = [ExpressionFieldPath::new(["article"]).unwrap()]; let groups = RuntimeMaterializer::new() .materialize_group(&keys, &documents) .unwrap(); assert_eq!(groups.len(), 2); assert_eq!( groups[0].document().get("article"), Some(&Value::string("A")) ); assert_eq!(groups[0].document().get("count"), Some(&Value::unsigned(2))); assert_eq!( groups[1].document().get("article"), Some(&Value::string("B")) ); assert_eq!(groups[1].document().get("count"), Some(&Value::unsigned(1))); }
    #[test] fn group_preserves_nested_key_paths() { let mut address = Document::new(); address.insert("country", Value::string("FR")); let mut document = Document::new(); document.insert("address", Value::object(address)); let documents = vec![Arc::new(document)]; let keys = [ExpressionFieldPath::new(["address", "country"]).unwrap()]; let groups = RuntimeMaterializer::new() .materialize_group(&keys, &documents) .unwrap(); let address = groups[0] .document() .get("address") .and_then(Value::as_object) .expect("nested group key should be materialized as an object"); assert_eq!(address.get("country"), Some(&Value::string("FR"))); assert_eq!(groups[0].document().get("count"), Some(&Value::unsigned(1))); }
    #[test] fn group_keeps_missing_distinct_from_physical_null() { let missing = Document::new(); let mut null = Document::new(); null.insert("article", Value::null()); let documents = vec![Arc::new(missing), Arc::new(null)]; let keys = [ExpressionFieldPath::new(["article"]).unwrap()]; let groups = RuntimeMaterializer::new() .materialize_group(&keys, &documents) .unwrap(); assert_eq!(groups.len(), 2); assert!(groups.iter().all(|group| { group.document().get("article") == Some(&Value::null()) && group.document().get("count") == Some(&Value::unsigned(1)) })); }
    #[test] fn group_sums_runtime_summable_values() { let mut first = Document::new(); first.insert("article", Value::string("A")); first.insert("ca", Value::unsigned(10)); let mut second = Document::new(); second.insert("article", Value::string("A")); second.insert("ca", Value::signed(5)); let marker = ExpressionFieldPath::new(["__og_group_sum_6361_546f74616c5f4341"]).unwrap(); let fields = [ExpressionFieldPath::new(["article"]).unwrap(), marker]; let documents = vec![Arc::new(first), Arc::new(second)]; let groups = RuntimeMaterializer::new() .materialize_group(&fields, &documents) .unwrap(); assert_eq!(groups.len(), 1); assert_eq!( groups[0].document().get("article"), Some(&Value::string("A")) ); assert_eq!( groups[0].document().get("Total_CA"), Some(&Value::signed(15)) ); assert!(groups[0].document().get("count").is_none()); }
    fn measure_marker(aggregate: &str, source: &str, alias: &str) -> ExpressionFieldPath { let hex = |text: &str| text.bytes().map(|byte| format!("{byte:02x}")).collect::<String>(); ExpressionFieldPath::new([format!("__og_group_{aggregate}_{}_{}", hex(source), hex(alias))]).unwrap() }
    fn measured_rows() -> Vec<Arc<Document>> { [(Value::signed(4), "b"), (Value::float(1.5).unwrap(), "a"), (Value::null(), "c")].into_iter().map(|(qty, label)| { let mut document = Document::new(); document.insert("k", Value::string("K")); document.insert("qty", qty); document.insert("label", Value::string(label)); Arc::new(document) }).collect() }
    fn measure_fields() -> Vec<ExpressionFieldPath> { vec![ ExpressionFieldPath::new(["k"]).unwrap(), measure_marker("sum", "qty", "total"), measure_marker("avg", "qty", "mean"), measure_marker("min", "label", "low"), measure_marker("max", "qty", "high"), measure_marker("first", "label", "head"), measure_marker("last", "qty", "tail"), measure_marker("count", "qty", "known"), measure_marker("count", "", "rows") ] }
    #[test] fn group_computes_every_measure_kind() { let groups = RuntimeMaterializer::new().materialize_group(&measure_fields(), &measured_rows()).unwrap(); let row = groups[0].document(); assert_eq!(row.get("total"), Some(&Value::float(5.5).unwrap())); assert_eq!(row.get("mean"), Some(&Value::float(2.75).unwrap())); assert_eq!(row.get("low"), Some(&Value::string("a"))); assert_eq!(row.get("high"), Some(&Value::signed(4))); assert_eq!(row.get("head"), Some(&Value::string("b"))); assert_eq!(row.get("tail"), Some(&Value::null())); assert_eq!(row.get("known"), Some(&Value::unsigned(2))); assert_eq!(row.get("rows"), Some(&Value::unsigned(3))); assert!(row.get("count").is_none()); let (_, required) = group_field_layout(&measure_fields()).unwrap(); assert_eq!(required.len(), 3); }
    #[test] fn totals_round_trip_short_and_long() { for terms in [vec![Number::Signed(0)], vec![Number::Signed(-5)], vec![Number::Signed(i64::MAX), Number::Signed(i64::MAX)], vec![Number::Signed(i64::MIN)], vec![Number::Float(0.5)], vec![Number::Float(1e300), Number::Float(1e-300)]] { let mut total = Total::ZERO; terms.into_iter().for_each(|term| total.add(term)); let mut bytes = Vec::new(); encode_total(&mut bytes, &total); let read = decode_total(&mut Decoder::new(&bytes)).unwrap(); assert_eq!((read.parts(), read.to_f64().to_bits()), (total.parts(), total.to_f64().to_bits())); } }
    #[test] fn compact_partials_merge_every_measure_kind() { let rows = measured_rows(); let fields = measure_fields(); let materializer = RuntimeMaterializer::new(); let mut early = materializer.incremental_group(&fields).unwrap(); early.push(&rows[0]).unwrap(); let mut late = materializer.incremental_group(&fields).unwrap(); late.push(&rows[1]).unwrap(); late.push(&rows[2]).unwrap(); let mut merged = materializer.incremental_group(&fields).unwrap(); for partial in [early.compact_partial().unwrap().unwrap(), late.compact_partial().unwrap().unwrap()] { assert!(merged.merge_compact_partial(&partial).unwrap()); } merged.push(&rows[0]).unwrap(); let expected = materializer.materialize_group(&fields, &[Arc::clone(&rows[0]), Arc::clone(&rows[1]), Arc::clone(&rows[2]), Arc::clone(&rows[0])]).unwrap(); let mut actual = merged.finish(1).unwrap().document().clone(); actual.remove("k"); let mut wanted = expected[0].document().clone(); wanted.remove("k"); assert_eq!(actual, wanted); assert_eq!(wanted.get("tail"), Some(&Value::signed(4))); }
    #[test] fn folding_runs_matches_folding_rows() { use crate::storage::BlockColumn; let fields = [ExpressionFieldPath::new(["k"]).unwrap(), measure_marker("sum", "v", "s"), measure_marker("avg", "v", "a"), measure_marker("min", "v", "lo"), measure_marker("max", "v", "hi"), measure_marker("count", "v", "c")]; let groups = (0..64u32).map(|row| row / 16).collect::<Vec<_>>(); /* Ties above 2^53 compare as floats on both paths. */ let values = (0..64i64).map(|v| v * 7919 % 101 - 50 + (v % 3) * (1 << 54)).collect::<Vec<_>>(); /* Floats of several units, added a run at once. */ let floats = (0..64).map(|v| f64::from(v * 37 % 23) * 0.1 - 1.15 + if v % 5 == 0 { 1e6 } else { 0.0 }).collect::<Vec<_>>(); for column in [BlockColumn::Signed(&values), BlockColumn::Floats(&floats)] { let keys = BlockColumn::Signed(&[]); let fold = |runs: bool| { let mut dense = Box::new(DefaultIncrementalGroupAccumulator::new(&fields).unwrap()).into_dense().unwrap(); (0..4).for_each(|key| { dense.add_keys(vec![Some(Value::signed(key))]); }); if runs { assert!(dense.fold_runs(&groups, &[&keys, &column], &[]).unwrap()); } else { dense.fold_rows(&groups, &[&keys, &column], &[]).unwrap(); } (0..4).map(|group| dense.finish(group, 1).unwrap().document().clone()).collect::<Vec<_>>() }; assert_eq!(fold(true), fold(false)); } }
    #[test] fn folding_rows_matches_pushing_documents() { use crate::storage::BlockColumn; let fields = [ExpressionFieldPath::new(["k"]).unwrap(), measure_marker("sum", "v", "s"), measure_marker("min", "v", "lo"), measure_marker("max", "v", "hi"), measure_marker("count", "v", "c")]; let groups = (0..64u32).map(|row| row * 7 % 4).collect::<Vec<_>>(); let signed = (0..64i64).map(|v| v * 7919 % 101 - 50 + (v % 3) * (1 << 54)).collect::<Vec<_>>(); let floats = (0..64).map(|v| f64::from(v * 37 % 23) - 11.5).collect::<Vec<_>>(); for column in [BlockColumn::Signed(&signed), BlockColumn::Floats(&floats)] { let mut dense = Box::new(DefaultIncrementalGroupAccumulator::new(&fields).unwrap()).into_dense().unwrap(); (0..4).for_each(|key| { dense.add_keys(vec![Some(Value::signed(key))]); }); dense.fold_rows(&groups, &[&BlockColumn::Signed(&[]), &column], &[]).unwrap(); let documents = groups.iter().enumerate().map(|(row, group)| { let mut document = Document::new(); document.insert("k", Value::signed(i64::from(*group))); document.insert("v", column.get(row).unwrap().to_value()); Arc::new(document) }).collect::<Vec<_>>(); let expected = RuntimeMaterializer::new().materialize_group(&fields, &documents).unwrap().into_iter().map(|group| group.document().clone()).collect::<Vec<_>>(); assert_eq!((0..4).map(|group| dense.finish(group, 1).unwrap().document().clone()).collect::<Vec<_>>(), expected); } }
    #[test] fn integer_sums_fall_back_to_float_on_overflow() { let rows = [i64::MAX, 1].map(|value| { let mut document = Document::new(); document.insert("v", Value::signed(value)); Arc::new(document) }); let groups = RuntimeMaterializer::new().materialize_group(&[measure_marker("sum", "v", "v")], &rows).unwrap(); assert!(matches!(groups[0].document().get("v"), Some(Value::Number(Number::Float(_))))); }
    #[test] fn group_falls_back_to_count_when_measure_is_not_summable() { let mut first = Document::new(); first.insert("article", Value::string("A")); first.insert("label", Value::string("x")); let mut second = Document::new(); second.insert("article", Value::string("A")); second.insert("label", Value::string("y")); let marker = ExpressionFieldPath::new(["__og_group_sum_6c6162656c_4c6162656c"]).unwrap(); let fields = [ExpressionFieldPath::new(["article"]).unwrap(), marker]; let documents = vec![Arc::new(first), Arc::new(second)]; let groups = RuntimeMaterializer::new() .materialize_group(&fields, &documents) .unwrap(); assert_eq!(groups.len(), 1); assert_eq!(groups[0].document().get("count"), Some(&Value::unsigned(2))); assert!(groups[0].document().get("Label").is_none()); }
    #[test] fn group_can_sum_fields_created_by_previous_stages() { let mut first = Document::new(); first.insert("article", Value::string("A")); first.insert("calculated", Value::float(2.5).unwrap()); let mut second = Document::new(); second.insert("article", Value::string("A")); second.insert("calculated", Value::float(1.5).unwrap()); let marker = ExpressionFieldPath::new(["__og_group_sum_63616c63756c61746564_546f74616c"]).unwrap(); let fields = [ExpressionFieldPath::new(["article"]).unwrap(), marker]; let documents = vec![Arc::new(first), Arc::new(second)]; let groups = RuntimeMaterializer::new() .materialize_group(&fields, &documents) .unwrap(); assert_eq!( groups[0].document().get("Total"), Some(&Value::float(4.0).unwrap()) ); }
    #[test] fn group_without_keys_counts_the_complete_input() { let documents = vec![Arc::new(Document::new()), Arc::new(Document::new())]; let groups = RuntimeMaterializer::new() .materialize_group(&[], &documents) .unwrap(); assert_eq!(groups.len(), 1); assert_eq!(groups[0].document().get("count"), Some(&Value::unsigned(2))); }
    #[test] fn unwind_expands_array_values() { let mut document = Document::new(); document.insert("items", Value::array([Value::signed(1), Value::signed(2)])); let result = RuntimeMaterializer::new() .materialize_custom("unwind", "items", &document) .unwrap(); assert!(matches!(result, CustomOperatorResult::Expand(values) if values.len() == 2)); }
    #[test] fn first_projection_selects_requested_field() { let mut document = Document::new(); document.insert("Article_Code", Value::string("A")); document.insert("other", Value::signed(1)); let result = RuntimeMaterializer::new() .materialize_custom("first", "Article_Code", &document) .unwrap(); assert!( matches!(result, CustomOperatorResult::Replace(value) if value.get("Article_Code").is_some() && value.get("other").is_none()) ); }
    #[test] fn streaming_load_generated_ids_skip_existing_document_lookups() { let storage = crate::storage::MemoryStorage::new(); let read = CountingRead { inner: storage.read().unwrap(), gets: Cell::new(0), }; let collection = CollectionId::parse("data").unwrap(); let materializer = StreamingLoadMaterializer::default(); let chunks = [Arc::<str>::from(r#"[{"name":"Ada"},{"name":"Grace"}]"#)]; let mutations = materializer .materialize(&collection, &read, PhysicalLoadMode::Merge, &chunks, &[]) .unwrap(); assert_eq!(mutations.len(), 2); assert_eq!(read.gets.get(), 0); }
    #[test] fn streaming_load_mixed_explicit_and_generated_ids_preserves_reserved_ids() { let storage = crate::storage::MemoryStorage::new(); let read = storage.read().unwrap(); let collection = CollectionId::parse("data").unwrap(); let materializer = StreamingLoadMaterializer::default(); let chunks = [Arc::<str>::from( r#"[{"_id":"019fb7ae-9588-7057-830a-01bdb143b7ce","name":"Ada"},{"name":"Grace"}]"#, )]; let mutations = materializer .materialize(&collection, read.as_ref(), PhysicalLoadMode::Merge, &chunks, &[]) .unwrap(); assert_eq!(mutations.len(), 2); assert!(matches!(mutations[0], StreamingLoadMutation::Insert { .. })); assert!(matches!(mutations[1], StreamingLoadMutation::Insert { .. })); }
    #[test] fn streaming_load_merge_inserts_new_documents() { let storage = crate::storage::MemoryStorage::new(); let read = storage.read().unwrap(); let collection = CollectionId::parse("data").unwrap(); let materializer = StreamingLoadMaterializer::default(); let chunks = [Arc::<str>::from(r#"[{"name":"Ada","age":36}]"#)]; let mutations = materializer .materialize(&collection, read.as_ref(), PhysicalLoadMode::Merge, &chunks, &[]) .unwrap(); assert_eq!(mutations.len(), 1); assert!( matches!(&mutations[0], StreamingLoadMutation::Insert { document, .. } if document.get("name").and_then(Value::as_str) == Some("Ada")) ); }
    #[test] fn streaming_load_rejects_non_array_chunks() { let storage = crate::storage::MemoryStorage::new(); let read = storage.read().unwrap(); let collection = CollectionId::parse("data").unwrap(); let materializer = StreamingLoadMaterializer::default(); let chunks = [Arc::<str>::from(r#"{"name":"Ada"}"#)]; let error = materializer .materialize(&collection, read.as_ref(), PhysicalLoadMode::Merge, &chunks, &[]) .unwrap_err(); assert!(error.to_string().contains("must be a JSON array")); }
}
