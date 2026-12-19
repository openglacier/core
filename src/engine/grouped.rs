//! The groups of a finished in-memory `group`, read as a collection: the
//! stages after the `group` run on them as on stored rows (typed batches, a
//! direct `count`, …) instead of on one document built per group. Every other
//! collection reads through to the store.
#![cfg_attr(rustfmt, rustfmt_skip)]
use std::borrow::Cow;
use super::*;
use crate::storage::{BlockColumn, BlockGate, GroupFacts, ProjectedBlock, ScanDirection, StorageResult, StorageSupport};

/// The collection the groups are read as.
pub(super) const GROUPS: &str = "_groups";

/// Groups read per block.
const BLOCK_GROUPS: usize = 4096;

/// Groups held in memory read per part of a parallel scan ([`ScanOptions::with_part`]) (few in debug builds, so
/// tests read groups in parts).
const PART_GROUPS: usize = if cfg!(debug_assertions) { 48 } else { 16 * BLOCK_GROUPS };

/// Finished groups, in the order the `group` gives them: the `n`-th has the
/// identifier [`crate::query::group_row_id`]`(n + 1)`.
pub(super) enum Groups {
    /// Held in memory, in parts one after the other (one, or a partition each, [`BatchGroups::finish_ranged`]).
    Memory { parts: Vec<Part> },
    /// Spilled to runs in key order, which each scan merges again, [`BLOCK_GROUPS`] groups at a time into groups
    /// like `dense`'s: one range of keys after the other, the runs of each `ranges`, a part of a parallel scan
    /// each; `counts`, the groups of each range, known once a scan read it whole.
    Merged { dense: Box<crate::query::DenseGroups>, runs: Vec<SpillRun>, ranges: Vec<std::ops::Range<usize>>, counts: Vec<std::sync::OnceLock<usize>> },
}

/// Groups held in memory, their keys in `table`.
pub(super) struct Part {
    pub(super) dense: crate::query::DenseGroups,
    pub(super) table: crate::query::keys::KeyTable,
    /// The key of each group.
    pub(super) keys: Vec<u32>,
    /// The groups in output order: in key order, or as they were merged when `key_order` is set, which then
    /// holds them in key order once a scan on one thread asks for it.
    pub(super) order: Vec<u32>,
    pub(super) key_order: Option<std::sync::OnceLock<Vec<u32>>>,
}

impl Part {
    /// The groups as a scan reads them: in key order on one thread (`whole`), a scan whose result may hang on the
    /// order (a sum no longer exact); as they are in parts of a parallel scan.
    fn order(&self, whole: bool) -> &[u32] {
        match &self.key_order {
            Some(sorted) if whole => sorted.get_or_init(|| { let mut order = self.order.clone(); self.table.sort_by_key(&mut order, |group| self.keys[*group as usize]); order }),
            _ => &self.order,
        }
    }
    fn view<'p>(&'p self, key: &'p dyn Fn(u32, usize) -> Option<Cow<'p, Value>>) -> View<'p> { View { dense: &self.dense, key } }
    fn key(&self, group: u32, field: usize) -> Option<Cow<'_, Value>> { self.table.value(self.keys[group as usize], field) }
}

/// The groups of one block: their measures, and the value of key field `field` of `group`.
struct View<'g> {
    dense: &'g crate::query::DenseGroups,
    key: &'g dyn Fn(u32, usize) -> Option<Cow<'g, Value>>,
}

impl View<'_> {
    fn row(&self, group: u32) -> StorageResult<Document> {
        self.dense.row(group, &|field| (self.key)(group, field).map(Cow::into_owned)).map_err(|error| StorageError::backend(error.to_string()))
    }

    /// The value at `path` of the row of `group`.
    fn cell(&self, group: u32, path: &crate::FieldPath) -> StorageResult<Option<Value>> {
        let name = path.first().as_str();
        let cell = self.dense.cell(group, &|field| (self.key)(group, field).map(Cow::into_owned), name).map_err(|error| StorageError::backend(error.to_string()))?;
        Ok(match cell {
            Some(value) if path.len() > 1 => path.resolve_value(&Document::from_fields([(name, value)])).cloned(),
            cell => cell,
        })
    }

    /// The values of `source` for `groups`, typed when they are of one kind; `None` when one of them must be
    /// read by [`Self::cell`].
    fn column(&self, groups: &[u32], source: crate::query::GroupField) -> Option<Built<'_>> {
        use crate::query::GroupField;
        let mut refs = Vec::with_capacity(groups.len());
        for group in groups {
            refs.push(match source {
                GroupField::Key(field) => Some((self.key)(*group, field).map_or(ProjectedValueRef::Null, ProjectedValueRef::from_cow)),
                GroupField::Measure(measure) => self.dense.measure(*group, measure).ok()?,
                GroupField::Count => Some(ProjectedValueRef::Unsigned(self.dense.count(*group))),
                GroupField::Missing => None,
            });
        }
        Some(Built::typed(refs))
    }
}

/// One run of group partials read in place, at its smallest record left.
struct Cursor {
    reader: crate::spill::SpillRunReader,
    block: Vec<u8>,
    at: usize,
    key: Vec<u8>,
    payload: std::ops::Range<usize>,
    live: bool,
}

impl Cursor {
    fn open(run: &SpillRun) -> StorageResult<Self> {
        let mut cursor = Self { reader: run.reader().map_err(|error| StorageError::backend(error.to_string()))?, block: Vec::new(), at: 0, key: Vec::new(), payload: 0..0, live: true };
        cursor.advance()?;
        Ok(cursor)
    }

    /// Steps to the next record ([`group_block_records`]'s layout).
    fn advance(&mut self) -> StorageResult<()> {
        let corrupt = |what: &str| StorageError::backend(format!("invalid group spill {what}"));
        if self.at >= self.block.len() {
            match self.reader.next_record().map_err(|error| StorageError::backend(error.to_string()))? {
                Some(block) if block.first().copied() == Some(GROUP_SPILL_BLOCK_TAG) => (self.block, self.at) = (block, 1),
                Some(_) => return Err(corrupt("block")),
                None => { self.live = false; return Ok(()) }
            }
            self.key.clear();
        }
        let mut input = crate::query::codec::Decoder::new(&self.block[self.at..]);
        let field = |result: Result<usize, ExecutionError>| result.map_err(|_| corrupt("record"));
        let (common, suffix) = (field(input.size())?, field(input.size())?);
        let tag = input.byte().map_err(|_| corrupt("record"))?;
        let length = field(input.size())?;
        if tag != 1 || common > self.key.len() {
            return Err(corrupt("record"));
        }
        self.key.truncate(common);
        self.key.extend_from_slice(input.take(suffix).map_err(|_| corrupt("record"))?);
        let start = self.at + input.position;
        input.take(length).map_err(|_| corrupt("record"))?;
        (self.payload, self.at) = (start..start + length, self.at + input.position);
        Ok(())
    }
}

impl Drop for Groups {
    /// Groups held in memory free their keys on several threads (a text key is an allocation of its own).
    fn drop(&mut self) {
        if let Self::Memory { parts } = self {
            drop_on_threads(std::mem::take(parts));
        }
    }
}

impl Groups {
    /// Groups held in `parts`, at least one, in output order one after the other.
    pub(super) fn new(parts: Vec<Part>) -> Self {
        Self::Memory { parts }
    }

    /// Groups spilled to `runs` (compact partials in key order, one range of keys after the other, the runs of
    /// each `ranges`) by a `group` whose measures `dense` holds.
    pub(super) fn merged(dense: crate::query::DenseGroups, runs: Vec<SpillRun>, ranges: Vec<std::ops::Range<usize>>) -> Self {
        let counts = ranges.iter().map(|_| std::sync::OnceLock::new()).collect();
        Self::Merged { dense: Box::new(dense), runs, ranges, counts }
    }

    pub(super) fn len(&self) -> StorageResult<usize> {
        match self {
            Self::Memory { parts, .. } => Ok(parts.iter().map(|part| part.order.len()).sum()),
            Self::Merged { .. } => Ok(self.counts()?.iter().sum()),
        }
    }

    /// Parts a parallel scan of the groups divides into: [`PART_GROUPS`] groups each in memory, one when merged.
    fn scan_parts(&self) -> usize {
        match self {
            Self::Memory { .. } => self.len().unwrap_or(0).div_ceil(PART_GROUPS).max(1),
            Self::Merged { ranges, .. } => ranges.len().max(1),
        }
    }

    /// Hands the groups a scan under `options` reads to `visit`, by blocks of at most [`BLOCK_GROUPS`]: the
    /// groups, and the position of each in the `group`'s order (from the part's first under one, unless
    /// `positions`). A merged scan reads forward only.
    fn each_block(&self, options: ScanOptions, positions: bool, visit: &mut dyn FnMut(&View<'_>, &[u32], &[usize]) -> StorageResult<bool>) -> StorageResult<()> {
        let limit = options.limit().unwrap_or(usize::MAX);
        match self {
            Self::Memory { parts, .. } => {
                // The positions of the part read ([`Self::scan_parts`]), all without one.
                let read = options.part().map_or(0..usize::MAX, |part| part as usize * PART_GROUPS..(part as usize + 1) * PART_GROUPS);
                // Each part's positions, a block never across two.
                let starts = parts.iter().scan(0, |start, part| { *start += part.order.len(); Some(*start - part.order.len()) }).collect::<Vec<_>>();
                let reverse = options.direction() == ScanDirection::Reverse;
                let (mut left, mut chunk, mut groups) = (limit, Vec::with_capacity(BLOCK_GROUPS), Vec::with_capacity(BLOCK_GROUPS));
                let order: Box<dyn Iterator<Item = (&Part, &usize)>> = if reverse { Box::new(parts.iter().zip(&starts).rev()) } else { Box::new(parts.iter().zip(&starts)) };
                for (part, start) in order {
                    let groups_order = part.order(options.part().is_none());
                    let key = |group: u32, field: usize| part.key(group, field);
                    let view = part.view(&key);
                    let rows = (*start).max(read.start)..(start + part.order.len()).min(read.end);
                    let mut positions: Box<dyn Iterator<Item = usize>> = if reverse { Box::new(rows.rev()) } else { Box::new(rows) };
                    while left > 0 {
                        chunk.clear();
                        chunk.extend(positions.by_ref().take(BLOCK_GROUPS.min(left)));
                        if chunk.is_empty() {
                            break;
                        }
                        left -= chunk.len();
                        groups.clear();
                        groups.extend(chunk.iter().map(|position| groups_order[position - start]));
                        if !visit(&view, &groups, &chunk)? {
                            return Ok(());
                        }
                    }
                }
                Ok(())
            }
            Self::Merged { dense, runs, ranges, counts } => {
                if options.direction() == ScanDirection::Reverse {
                    return Err(StorageError::backend("spilled groups read forward only"));
                }
                let read = options.part().map_or(0..ranges.len(), |part| part as usize..(part as usize + 1).min(ranges.len()));
                let mut emitted = match options.part() {
                    Some(part) if positions && part > 0 => self.counts()?[..part as usize].iter().sum(),
                    _ => 0,
                };
                let (mut dense, mut left) = (dense.empty_like(), limit);
                for index in read {
                    let first = emitted;
                    if !merge_blocks(&mut dense, &runs[ranges[index].clone()], &mut emitted, &mut left, visit)? {
                        break;
                    }
                    // Read whole: its groups are counted.
                    let _ = counts[index].set(emitted - first);
                }
                Ok(())
            }
        }
    }

    /// The groups of each range of merged groups, those no scan read whole counted now, on several threads.
    fn counts(&self) -> StorageResult<Vec<usize>> {
        let Self::Merged { dense, runs, ranges, counts } = self else { return Ok(Vec::new()) };
        on_threads(ranges.len(), &|index| {
            if let Some(count) = counts[index].get() {
                return Ok(*count);
            }
            let (mut dense, mut emitted, mut left) = (dense.empty_like(), 0, usize::MAX);
            merge_blocks(&mut dense, &runs[ranges[index].clone()], &mut emitted, &mut left, &mut |_, _, _| Ok(true)).map_err(storage_engine_error)?;
            Ok(*counts[index].get_or_init(|| emitted))
        }).map_err(|error| StorageError::backend(error.to_string()))
    }

    /// The row at `position`, as the `group` gives it.
    fn stored(row: Document, position: usize) -> StorageResult<StoredDocument> {
        StoredDocument::new(crate::query::group_row_id(usize_to_u64_saturating(position) + 1), DocumentVersion::INITIAL, Arc::new(row))
    }

    /// The row whose identifier is `id`.
    fn get(&self, id: &DocumentId) -> StorageResult<Option<StoredDocument>> {
        if let Self::Memory { parts } = self {
            // The identifier keeps the low 16 bits of its ordinal: the ordinals that share them are tried.
            let groups = usize_to_u64_saturating(self.len().unwrap_or(0));
            let first = match id.synthetic_low_bits() { 0 => 1 << 16, low => low };
            let Some(ordinal) = (first..=groups).step_by(1 << 16).find(|ordinal| crate::query::group_row_id(*ordinal) == *id) else { return Ok(None) };
            let position = (ordinal - 1) as usize;
            let (mut part, mut at) = (0, position);
            while at >= parts[part].order.len() {
                at -= parts[part].order.len();
                part += 1;
            }
            let part = &parts[part];
            let key = |group: u32, field: usize| part.key(group, field);
            return Self::stored(part.view(&key).row(part.order(true)[at])?, position).map(Some);
        }
        let mut found = None;
        self.each_block(ScanOptions::default(), true, &mut |view, groups, at| {
            if let Some(index) = at.iter().position(|at| crate::query::group_row_id(usize_to_u64_saturating(*at) + 1) == *id) { found = Some(Self::stored(view.row(groups[index])?, at[index])?); }
            Ok(found.is_none())
        })?;
        Ok(found)
    }

    /// The rows of a scan under `options`, in its order.
    fn scan_each(&self, options: ScanOptions, visitor: &mut dyn FnMut(StoredDocument) -> StorageResult<bool>) -> StorageResult<()> {
        self.each_block(options, true, &mut |view, groups, at| {
            for (group, position) in groups.iter().zip(at) {
                if !visitor(Self::stored(view.row(*group)?, *position)?)? {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    /// The rows of a scan under `options`, `fields` of them, by blocks of [`BLOCK_GROUPS`], with their
    /// identifiers under `locators`. A field every row takes from the same place ([`crate::query::DenseGroups::field`])
    /// is read column by column, typed when its values are of one kind; the others cell by cell.
    fn blocks(&self, options: ScanOptions, locators: bool, fields: &[crate::FieldPath], visitor: &mut dyn for<'a> FnMut(&ProjectedBlock<'_, 'a>) -> StorageResult<bool>) -> StorageResult<()> {
        let dense_field = |name: &str| match self { Self::Memory { parts, .. } => parts[0].dense.field(name), Self::Merged { dense, .. } => dense.field(name) };
        let sources = fields.iter().map(|path| (path.len() == 1).then(|| dense_field(path.first().as_str())).flatten()).collect::<Vec<_>>();
        let mut owned = vec![Vec::<Option<Value>>::new(); fields.len()];
        let codes = vec![None; fields.len()];
        self.each_block(options, locators, &mut |view, groups, at| {
            let mut built = Vec::with_capacity(fields.len());
            for ((path, source), owned) in fields.iter().zip(&sources).zip(owned.iter_mut()) {
                owned.clear();
                built.push(match source.and_then(|source| view.column(groups, source)) {
                    Some(column) => Some(column),
                    None => {
                        for group in groups {
                            owned.push(view.cell(*group, path)?);
                        }
                        None
                    }
                });
            }
            let built = built.into_iter().zip(&owned).map(|(built, owned)| built.unwrap_or_else(|| Built::Refs(owned.iter().map(|cell| cell.as_ref().map(ProjectedValueRef::borrowed)).collect()))).collect::<Vec<_>>();
            let ids = if locators { at.iter().map(|position| (crate::query::group_row_id(usize_to_u64_saturating(*position) + 1), DocumentVersion::INITIAL)).collect() } else { Vec::new() };
            let columns = built.iter().map(Built::column).collect::<Vec<_>>();
            visitor(&ProjectedBlock::new(groups.len(), &ids, &columns, &codes))
        })
    }
}

/// Merges `runs` (compact partials in key order) into `dense`, [`BLOCK_GROUPS`] groups at a time handed to
/// `visit`, numbered from `emitted` on, at most `left` of them: `false` once `visit` or `left` stops the scan.
fn merge_blocks(dense: &mut crate::query::DenseGroups, runs: &[SpillRun], emitted: &mut usize, left: &mut usize, visit: &mut dyn FnMut(&View<'_>, &[u32], &[usize]) -> StorageResult<bool>) -> StorageResult<bool> {
    let mut cursors = runs.iter().map(Cursor::open).collect::<StorageResult<Vec<_>>>()?;
    let (mut current, mut positions) = (Vec::<u8>::new(), Vec::with_capacity(BLOCK_GROUPS));
    dense.clear();
    loop {
        let next = cursors.iter().enumerate().filter(|(_, cursor)| cursor.live).min_by(|(_, left), (_, right)| left.key.cmp(&right.key)).map(|(index, _)| index);
        let starts = next.is_none_or(|index| positions.is_empty() || cursors[index].key != current);
        // A block goes once its last group has every partial in.
        if starts && !positions.is_empty() && (next.is_none() || positions.len() == BLOCK_GROUPS || *left == 0) {
            let groups = (0..dense.len() as u32).collect::<Vec<_>>();
            let more = { let key = |group: u32, field: usize| dense.key(group, field).map(Cow::Borrowed); visit(&View { dense, key: &key }, &groups, &positions)? };
            dense.clear();
            positions.clear();
            if !more {
                return Ok(false);
            }
        }
        let Some(index) = next else { return Ok(true) };
        if starts && *left == 0 {
            return Ok(false);
        }
        let cursor = &mut cursors[index];
        if starts {
            let values = crate::query::DenseGroups::key_values(&cursor.key).map_err(|error| StorageError::backend(error.to_string()))?.unwrap_or_default();
            dense.add_keys(values);
            current.clone_from(&cursor.key);
            positions.push(*emitted);
            (*emitted, *left) = (*emitted + 1, *left - 1);
        }
        let group = dense.len() as u32 - 1;
        dense.merge_compact(group, &cursor.block[cursor.payload.clone()]).map_err(|error| StorageError::backend(error.to_string()))?;
        cursor.advance()?;
    }
}

/// One column of a block of groups.
enum Built<'g> {
    Refs(Vec<Option<ProjectedValueRef<'g>>>),
    Signed(Vec<i64>),
    Unsigned(Vec<u64>),
    Floats(Vec<f64>),
    Strings(Vec<&'g str>),
}

impl<'g> Built<'g> {
    /// `refs` as one typed column when every row holds a value of the same kind.
    fn typed(refs: Vec<Option<ProjectedValueRef<'g>>>) -> Self {
        macro_rules! all { ($variant:ident, $built:ident) => { if refs.iter().all(|cell| matches!(cell, Some(ProjectedValueRef::$variant(_)))) { return Self::$built(refs.iter().map(|cell| match cell { Some(ProjectedValueRef::$variant(value)) => *value, _ => unreachable!("checked") }).collect()); } }; }
        match refs.first() {
            Some(Some(ProjectedValueRef::Signed(_))) => all!(Signed, Signed),
            Some(Some(ProjectedValueRef::Unsigned(_))) => all!(Unsigned, Unsigned),
            Some(Some(ProjectedValueRef::Float(_))) => all!(Float, Floats),
            Some(Some(ProjectedValueRef::String(_))) => all!(String, Strings),
            _ => {}
        }
        Self::Refs(refs)
    }

    fn column(&self) -> BlockColumn<'_, 'g> {
        match self {
            Self::Refs(refs) => BlockColumn::Values(refs),
            Self::Signed(values) => BlockColumn::Signed(values),
            Self::Unsigned(values) => BlockColumn::Unsigned(values),
            Self::Floats(values) => BlockColumn::Floats(values),
            Self::Strings(values) => BlockColumn::Strings(values),
        }
    }
}

/// The store with the groups as one more collection, [`GROUPS`].
pub(super) struct GroupedStorage {
    pub(super) store: Arc<dyn StorageEngine>,
    pub(super) groups: Groups,
}

impl StorageEngine for GroupedStorage {
    fn read(&self) -> StorageResult<Box<dyn StorageRead + '_>> {
        Ok(Box::new(GroupedRead { current: self.store.read()?, groups: GroupRead(&self.groups), collection: CollectionId::parse(GROUPS)? }))
    }
    fn read_temporal(&self, temporal: &crate::storage::Temporal, cache: &Arc<crate::storage::history::TemporalCache>) -> StorageResult<Box<dyn StorageRead + '_>> { self.store.read_temporal(temporal, cache) }
    fn begin(&self) -> StorageResult<Box<dyn StorageTransaction + '_>> { self.store.begin() }
    fn column_load(&self, collection: &CollectionId) -> StorageResult<Option<Box<dyn crate::storage::StorageLoad>>> { self.store.column_load(collection) }
}

/// The groups alone, as a store holding the one collection [`GROUPS`].
#[derive(Clone, Copy)]
struct GroupRead<'g>(&'g Groups);

impl fmt::Debug for GroupRead<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { formatter.debug_struct("GroupRead").finish_non_exhaustive() }
}

impl StorageRead for GroupRead<'_> {
    fn get(&self, _collection: &CollectionId, id: &DocumentId) -> StorageResult<Option<StoredDocument>> { self.0.get(id) }
    fn scan_each(&self, _collection: &CollectionId, options: ScanOptions, visitor: &mut dyn FnMut(StoredDocument) -> StorageResult<bool>) -> StorageResult<()> { self.0.scan_each(options, visitor) }
    fn scan_projected_row_refs_unordered_each(&self, _collection: &CollectionId, options: ScanOptions, fields: &[crate::FieldPath], visitor: &mut dyn for<'a> FnMut(DocumentId, DocumentVersion, &[Option<ProjectedValueRef<'a>>]) -> StorageResult<bool>) -> StorageResult<()> {
        self.0.blocks(options, true, fields, &mut |block| {
            let mut row = Vec::with_capacity(fields.len());
            for index in 0..block.rows {
                row.clear();
                row.extend(block.columns.iter().map(|column| column.get(index)));
                let (id, version) = block.ids[index];
                if !visitor(id, version, &row)? {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }
    fn supports_projected_blocks(&self) -> bool { true }
    fn scan_projected_blocks_each(&self, _collection: &CollectionId, options: ScanOptions, fields: &[crate::FieldPath], _skip: &dyn Fn(&[Option<GroupFacts<'_>>]) -> bool, mut gate: Option<BlockGate<'_>>, visitor: &mut dyn for<'a> FnMut(&ProjectedBlock<'_, 'a>) -> StorageResult<bool>) -> StorageResult<()> {
        self.0.blocks(options, options.locators(), fields, &mut |block| crate::storage::visit_gated(&mut gate, block, visitor))
    }
    fn count(&self, _collection: &CollectionId) -> StorageResult<u64> { self.0.len().map(usize_to_u64_saturating) }
    fn collection_exists(&self, _collection: &CollectionId) -> StorageResult<bool> { Ok(true) }
    fn collections(&self) -> StorageResult<Vec<CollectionId>> { Ok(vec![CollectionId::parse(GROUPS)?]) }
    fn scan_parts(&self, _collection: &CollectionId) -> usize { self.0.scan_parts() }
}

/// The store's read `current` with the groups as [`GROUPS`]; shared by the workers of a parallel scan when the
/// store's read is.
struct GroupedRead<'a, R: StorageRead + ?Sized = dyn StorageRead + 'a> {
    current: Box<R>,
    groups: GroupRead<'a>,
    collection: CollectionId,
}

impl<R: StorageRead + ?Sized> fmt::Debug for GroupedRead<'_, R> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { formatter.debug_struct("GroupedRead").field("groups", &self.groups).finish_non_exhaustive() }
}

/// A store's read, whether shared by threads or not, as a plain one.
trait AsRead { fn as_read(&self) -> &dyn StorageRead; }
impl AsRead for dyn StorageRead + '_ { fn as_read(&self) -> &dyn StorageRead { self } }
impl AsRead for dyn StorageRead + Send + Sync + '_ { fn as_read(&self) -> &dyn StorageRead { self } }

impl<R: StorageRead + AsRead + ?Sized> GroupedRead<'_, R> {
    /// The read that holds `collection`: the groups, or the store.
    fn at(&self, collection: &CollectionId) -> &dyn StorageRead { if *collection == self.collection { &self.groups } else { self.current.as_read() } }
}

impl<R: StorageRead + AsRead + ?Sized> StorageRead for GroupedRead<'_, R> {
    fn route(&self, collection: &CollectionId) -> StorageResult<Option<crate::storage::Routed<'_>>> { Ok(Some(crate::storage::Routed::Borrowed(self.at(collection)))) }
    fn shared(&self) -> Option<Box<dyn StorageRead + Send + Sync + '_>> { Some(Box::new(GroupedRead { current: self.current.shared()?, groups: self.groups, collection: self.collection.clone() })) }
    fn support(&self, capability: StorageReadCapability) -> StorageSupport { self.current.support(capability) }
    fn supports_projected_blocks(&self) -> bool { true }
    fn get(&self, collection: &CollectionId, id: &DocumentId) -> StorageResult<Option<StoredDocument>> { self.at(collection).get(collection, id) }
    fn scan(&self, collection: &CollectionId, options: ScanOptions) -> StorageResult<Vec<StoredDocument>> { self.at(collection).scan(collection, options) }
    fn collection_exists(&self, collection: &CollectionId) -> StorageResult<bool> { self.at(collection).collection_exists(collection) }
    fn collections(&self) -> StorageResult<Vec<CollectionId>> { self.current.collections() }
}
