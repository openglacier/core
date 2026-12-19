#![cfg_attr(rustfmt, rustfmt_skip)]
//! Immutable column segment files.
//!
//! ```text
//! "OG6SEG01" | chunk ... chunk | footer | footer_len u32 | footer checksum u64 | "OG6SEGFT"
//! ```
//! Rows are sorted by identifier and split into row groups of up to
//! [`GROUP_ROWS`] rows. Each group stores one identifier chunk, one version
//! chunk and one chunk per field (absent when no row of the group holds it).
//! The footer lists field names once, per-group chunk locations with their
//! checksums, and exact per-field kind counts.
//!
//! Scalar leaves of object fields (`client.code`) also get a chunk of their
//! own, holding each row's value at that path, so a read of the path skips
//! the encoded objects. A leaf is listed from the first group holding it on;
//! a group without its chunk holds no value at that path.

use std::{
    fs::File,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::{atomic::{AtomicBool, Ordering}, Arc},
};

use super::{
    codec::{checksum, corrupt, put_bytes, put_u128, put_u32, put_u64, put_var, Reader},
    column::{cell_fact, write_column, write_ids, ChunkStats, ColumnReader, IdsReader, Scratch, FACTS},
    encoding::{write_ints, Ints},
};
use crate::{model::{Document, FieldName, Value}, storage::{DocumentId, DocumentVersion, LoadCell, LoadCells, StorageError, StorageResult}};

const MAGIC: [u8; 8] = *b"OG6SEG01";
const TRAILER_MAGIC: [u8; 8] = *b"OG6SEGFT";
const TRAILER_BYTES: usize = 4 + 8 + 8;
/// Version 2 adds per-chunk statistics, version 3 leaf chunks, version 4
/// the facts of dates and timestamps, version 5 each group's decompressed
/// bytes; older segments read without them. Version 6 marks integer streams
/// compressed whole or packed in frames. A new encoding takes a new version:
/// a segment of an older one is rewritten by [`super::GlacierBackend::upgrade`].
const FOOTER_VERSION: u8 = 6;
pub(super) const GROUP_ROWS: usize = 65_536;
/// Leaves listed per segment, and their depth below the top-level field.
const MAX_LEAVES: usize = 256;
const MAX_LEAF_DEPTH: usize = 8;

pub(super) fn io_error<'a>(operation: &'static str, path: &'a Path) -> impl FnOnce(std::io::Error) -> StorageError + 'a {
    move |error| StorageError::backend(format!("Glacier {operation} {}: {error}", path.display()))
}

#[derive(Clone, Copy, Debug)]
struct ChunkRef {
    offset: u64,
    len: u32,
    checksum: u64,
}

#[derive(Debug)]
struct GroupMeta {
    rows: u32,
    first_row: u64,
    min_id: u128,
    max_id: u128,
    ids: ChunkRef,
    versions: ChunkRef,
    /// Field chunks, then (once read) leaf chunks.
    columns: Vec<Option<ChunkRef>>,
    /// Statistics of each column chunk (absent from version 1 footers).
    stats: Vec<Option<ChunkStats>>,
    /// Leaf chunks and their statistics, while writing.
    leaf_columns: Vec<Option<ChunkRef>>,
    leaf_stats: Vec<Option<ChunkStats>>,
    /// The bytes its field chunks' compressed texts gain decompressed (from version 5; before, 0).
    expanded: u64,
}

/// A scalar leaf of an object field: the field, then the names below it.
#[derive(Debug)]
struct Leaf {
    field: usize,
    path: Vec<FieldName>,
}

/// Value at `path` below `value`, walking objects only (as
/// [`super::codec::value_at_path`] does).
fn value_below<'v>(value: &'v Value, path: &[FieldName]) -> Option<&'v Value> {
    path.iter().try_fold(value, |value, name| value.as_object()?.get(name.as_str()))
}

/// How a group's cells are gathered, field by field in name order: by a walk that must follow that order, or
/// by any thread.
enum Cells<'c, 'v> {
    InOrder(&'c mut dyn FnMut(&str, &mut Vec<LoadCell<'v>>)),
    Any(&'c (dyn Fn(&str, &mut Vec<LoadCell<'v>>) + Sync)),
}

/// Lists in `leaves` each path below `value` that holds a scalar, up to the
/// limits.
fn discover_leaves(field: usize, value: &Value, prefix: &mut Vec<FieldName>, leaves: &mut Vec<Leaf>) {
    let Some(object) = value.as_object() else { return };
    for (name, value) in object.iter() {
        prefix.push(name.clone());
        match value {
            Value::Object(_) if prefix.len() < MAX_LEAF_DEPTH => discover_leaves(field, value, prefix, leaves),
            Value::Object(_) | Value::Array(_) => {}
            _ if leaves.len() < MAX_LEAVES && !leaves.iter().any(|leaf| leaf.field == field && leaf.path == *prefix) => leaves.push(Leaf { field, path: prefix.clone() }),
            _ => {}
        }
        prefix.pop();
    }
}

/// Writes rows, strictly increasing by identifier, into a new segment file.
#[derive(Debug)]
pub(super) struct SegmentWriter {
    path: PathBuf,
    file: BufWriter<File>,
    offset: u64,
    collection: String,
    fields: Vec<FieldName>,
    /// Indexes of `fields` in name order, the order of every document's fields.
    order: Vec<usize>,
    facts: Vec<[u64; FACTS]>,
    leaves: Vec<Leaf>,
    groups: Vec<GroupMeta>,
    pending: Vec<(u128, u64, Arc<Document>)>,
    rows: u64,
}

impl SegmentWriter {
    pub(super) fn create(path: &Path, collection: &str) -> StorageResult<Self> {
        let file = File::options().write(true).create_new(true).open(path).map_err(io_error("create segment", path))?;
        let mut file = BufWriter::with_capacity(1 << 20, file);
        file.write_all(&MAGIC).map_err(io_error("write segment", path))?;
        Ok(Self { path: path.to_owned(), file, offset: MAGIC.len() as u64, collection: collection.to_owned(), fields: Vec::new(), order: Vec::new(), facts: Vec::new(), leaves: Vec::new(), groups: Vec::new(), pending: Vec::with_capacity(GROUP_ROWS), rows: 0 })
    }

    #[must_use]
    pub(super) const fn rows(&self) -> u64 { self.rows + self.pending.len() as u64 }

    /// Each field written, and the count of its values per fact slot.
    pub(super) fn facts(&self) -> impl Iterator<Item = (&FieldName, &[u64; FACTS])> { self.fields.iter().zip(&self.facts) }

    pub(super) fn push(&mut self, id: DocumentId, version: DocumentVersion, document: Arc<Document>) -> StorageResult<()> {
        let id = u128::from_be_bytes(id.into_bytes());
        let last = self.pending.last().map(|row| row.0).or_else(|| self.groups.last().map(|group| group.max_id));
        if last.is_some_and(|last| last >= id) {
            return Err(StorageError::backend("Glacier segment rows must be strictly increasing by identifier"));
        }
        self.pending.push((id, version.get(), document));
        if self.pending.len() == GROUP_ROWS {
            self.flush_group()?;
        }
        Ok(())
    }

    fn write_chunk(&mut self, bytes: &[u8]) -> StorageResult<ChunkRef> {
        let chunk = ChunkRef { offset: self.offset, len: u32::try_from(bytes.len()).map_err(|_| StorageError::backend("Glacier chunk too large"))?, checksum: checksum(bytes) };
        self.file.write_all(bytes).map_err(io_error("write segment", &self.path))?;
        self.offset += bytes.len() as u64;
        Ok(chunk)
    }

    fn flush_group(&mut self) -> StorageResult<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.pending);
        for (_, _, document) in &rows {
            self.register(document.iter().map(|(name, _)| name));
        }
        // One cursor per row, walked in name order: each cell is taken once.
        let mut cursors: Vec<_> = rows.iter().map(|(_, _, document)| document.iter().peekable()).collect();
        let (ids, versions): (Vec<u128>, Vec<u64>) = rows.iter().map(|row| (row.0, row.1)).unzip();
        self.write_group(&ids, &versions, Cells::InOrder(&mut |name, cells| cells.extend(cursors.iter_mut().map(|cursor| LoadCell::from(cursor.next_if(|(field, _)| field.as_str() == name).map(|(_, value)| value))))))?;
        drop(cursors);
        self.pending = rows;
        self.pending.clear();
        Ok(())
    }

    /// Writes rows given column by column as one group (at most [`GROUP_ROWS`]): `ids` strictly increasing,
    /// after every row written; `pieces` hold the rows in order, each its columns as long as its rows (a field a
    /// piece lacks: its rows lack it), each column its rows of a loaded column.
    pub(super) fn push_columns(&mut self, ids: &[u128], pieces: &[Vec<(&FieldName, &LoadCells, std::ops::Range<usize>)>]) -> StorageResult<()> {
        self.flush_group()?;
        let last = self.groups.last().map(|group| group.max_id);
        let rows = |piece: &Vec<(&FieldName, &LoadCells, std::ops::Range<usize>)>| piece.first().map_or(0, |(_, _, rows)| rows.len());
        if ids.is_empty() || ids.len() > GROUP_ROWS || last.is_some_and(|last| last >= ids[0]) || ids.windows(2).any(|pair| pair[0] >= pair[1]) || pieces.iter().map(rows).sum::<usize>() != ids.len() || pieces.iter().any(|piece| piece.iter().any(|(_, cells, range)| range.len() != rows(piece) || range.end > cells.len())) {
            return Err(StorageError::backend("Glacier column group: rows out of order, too many, or columns of another length"));
        }
        let sorted = pieces.iter().map(|piece| { let mut sorted = piece.clone(); sorted.sort_by(|left, right| left.0.cmp(right.0)); sorted }).collect::<Vec<_>>();
        let mut names = sorted.iter().flatten().map(|(name, _, _)| *name).collect::<Vec<_>>();
        names.sort();
        names.dedup();
        self.register(names.into_iter());
        self.write_group(ids, &vec![1; ids.len()], Cells::Any(&|name, cells| for piece in &sorted {
            match piece.binary_search_by(|(field, _, _)| field.as_str().cmp(name)) {
                Ok(at) => { let (_, column, range) = &piece[at]; column.extend_cells(range.clone(), cells) }
                Err(_) => cells.resize(cells.len() + rows(piece), LoadCell::Missing),
            }
        }))
    }

    /// Adds the names of one row (in name order) to `fields`: merged with
    /// `order`, one comparison per field; new names are rare.
    fn register<'n>(&mut self, names: impl Iterator<Item = &'n FieldName>) {
        let mut at = 0;
        for name in names {
            while at < self.order.len() && self.fields[self.order[at]].as_str() < name.as_str() { at += 1 }
            if self.order.get(at).is_none_or(|&index| self.fields[index] != *name) {
                self.order.insert(at, self.fields.len());
                self.fields.push(name.clone());
                self.facts.push([0; FACTS]);
            }
            at += 1;
        }
    }

    /// Writes one group: `cells` fills a field's cells, asked in name order.
    /// A field's nested leaves are written with it.
    fn write_group<'v>(&mut self, ids: &[u128], versions: &[u64], mut cells_of: Cells<'_, 'v>) -> StorageResult<()> {
        // The identifiers and versions are encoded beside the first fields, and written before them.
        let mut expanded = 0;
        let head = std::thread::scope(|scope| { let head = scope.spawn(|| { let (mut ids_bytes, mut versions_bytes) = (Vec::new(), Vec::new()); write_ids(ids, &mut ids_bytes); write_ints(versions, &mut versions_bytes); (ids_bytes, versions_bytes) }); self.write_fields(ids.len(), &mut cells_of, Some(head), &mut expanded) })?;
        let (ids_chunk, versions_chunk, columns, stats, leaf_columns, leaf_stats) = head;
        let first_row = self.rows;
        self.rows += ids.len() as u64;
        self.groups.push(GroupMeta { rows: ids.len() as u32, first_row, min_id: ids[0], max_id: ids[ids.len() - 1], ids: ids_chunk, versions: versions_chunk, columns, stats, leaf_columns, leaf_stats, expanded });
        Ok(())
    }

    /// The chunks of a group's fields, after its identifiers and versions (`head`, encoded on a thread); adds to
    /// `expanded` what their compressed texts gain decompressed.
    #[allow(clippy::type_complexity)]
    fn write_fields<'v>(&mut self, rows: usize, cells_of: &mut Cells<'_, 'v>, mut head: Option<std::thread::ScopedJoinHandle<'_, (Vec<u8>, Vec<u8>)>>, expanded: &mut u64) -> StorageResult<(ChunkRef, ChunkRef, Vec<Option<ChunkRef>>, Vec<Option<ChunkStats>>, Vec<Option<ChunkRef>>, Vec<Option<ChunkStats>>)> {
        let mut heads = None;
        let mut columns: Vec<Option<ChunkRef>> = vec![None; self.fields.len()];
        let mut stats: Vec<Option<ChunkStats>> = (0..self.fields.len()).map(|_| None).collect();
        let (mut leaf_columns, mut leaf_stats) = (Vec::new(), Vec::new());
        // Fields are taken by waves: their cells gathered (in name order on this thread for a walk), then encoded each on a thread of
        // its own ([`crate::helpers::on_threads`]) with its nested leaves, then written in that order: a
        // segment's bytes do not depend on the threads.
        let order = self.order.clone();
        let wave = 2 * crate::helpers::max_threads();
        for fields in order.chunks(wave) {
            // A field's cells, whether one is present, whether one is an object.
            let gather = |cells: Vec<LoadCell<'v>>| { let present = cells.iter().any(|cell| *cell != LoadCell::Missing); let objects = cells.iter().any(|cell| matches!(cell, LoadCell::Nested(Value::Object(_)))); (cells, present, objects) };
            let gathered = match cells_of {
                Cells::InOrder(cells_of) => fields.iter().map(|&index| { let mut cells = Vec::with_capacity(rows); cells_of(self.fields[index].as_str(), &mut cells); gather(cells) }).collect::<Vec<_>>(),
                Cells::Any(cells_of) => { let names = &self.fields; crate::helpers::on_threads(fields.len(), &|at| -> StorageResult<_> { let mut cells = Vec::with_capacity(rows); cells_of(names[fields[at]].as_str(), &mut cells); Ok(gather(cells)) })? }
            };
            let mut taken = Vec::with_capacity(fields.len());
            for (&index, (cells, present, objects)) in fields.iter().zip(gathered) {
                if !present {
                    continue;
                }
                let mut prefix = Vec::new();
                for value in cells.iter().take(if objects { cells.len() } else { 0 }).filter_map(|cell| match cell { LoadCell::Nested(value @ Value::Object(_)) => Some(*value), _ => None }) {
                    discover_leaves(index, value, &mut prefix, &mut self.leaves);
                }
                taken.push((index, cells));
            }
            let leaves = &self.leaves;
            let encoded = crate::helpers::on_threads(taken.len(), &|at| -> StorageResult<_> {
                let (index, cells) = &taken[at];
                let mut facts = [0u64; FACTS];
                for cell in cells.iter().filter(|cell| **cell != LoadCell::Missing) {
                    facts[cell_fact(*cell)] += 1;
                }
                let mut bytes = Vec::new();
                let stats = write_column(cells, &mut bytes);
                let gained = ColumnReader::open(&bytes).map_or(0, |column| column.expanded_bytes());
                let mut below = Vec::new();
                let mut leaf_cells = Vec::with_capacity(cells.len());
                for (leaf, path) in leaves.iter().enumerate().filter(|(_, leaf)| leaf.field == *index).map(|(leaf, found)| (leaf, &found.path)) {
                    leaf_cells.clear();
                    leaf_cells.extend(cells.iter().map(|cell| match cell { LoadCell::Nested(value) => LoadCell::from(value_below(value, path)), _ => LoadCell::Missing }));
                    if leaf_cells.iter().any(|cell| *cell != LoadCell::Missing) {
                        let mut leaf_bytes = Vec::new();
                        below.push((leaf, write_column(&leaf_cells, &mut leaf_bytes), leaf_bytes));
                    }
                }
                Ok((facts, stats, bytes, below, gained))
            })?;
            leaf_columns.resize(self.leaves.len(), None);
            leaf_stats.resize_with(self.leaves.len(), || None);
            if let Some(head) = head.take() { heads = Some(self.write_head(head)?) }
            for ((index, _), (facts, column_stats, bytes, below, gained)) in taken.iter().zip(encoded) {
                *expanded += gained;
                self.facts[*index].iter_mut().zip(facts).for_each(|(slot, count)| *slot += count);
                stats[*index] = Some(column_stats);
                columns[*index] = Some(self.write_chunk(&bytes)?);
                for (leaf, found, bytes) in below {
                    leaf_stats[leaf] = Some(found);
                    leaf_columns[leaf] = Some(self.write_chunk(&bytes)?);
                }
            }
        }
        leaf_columns.resize(self.leaves.len(), None);
        leaf_stats.resize_with(self.leaves.len(), || None);
        let (ids_chunk, versions_chunk) = match (heads, head) { (Some(heads), _) => heads, (None, Some(head)) => self.write_head(head)?, (None, None) => return Err(StorageError::backend("Glacier group without identifiers")) };
        Ok((ids_chunk, versions_chunk, columns, stats, leaf_columns, leaf_stats))
    }

    fn write_head(&mut self, head: std::thread::ScopedJoinHandle<'_, (Vec<u8>, Vec<u8>)>) -> StorageResult<(ChunkRef, ChunkRef)> {
        let (ids, versions) = head.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        Ok((self.write_chunk(&ids)?, self.write_chunk(&versions)?))
    }

    /// Writes the footer and syncs the file. Returns `None` for an empty segment
    /// (the file is removed).
    pub(super) fn finish(mut self) -> StorageResult<Option<u64>> {
        self.flush_group()?;
        if self.rows == 0 {
            drop(self.file);
            std::fs::remove_file(&self.path).map_err(io_error("remove empty segment", &self.path))?;
            return Ok(None);
        }
        let mut footer = Vec::new();
        footer.push(FOOTER_VERSION);
        put_bytes(&mut footer, self.collection.as_bytes());
        put_var(&mut footer, self.rows);
        put_var(&mut footer, self.fields.len() as u64);
        for (field, facts) in self.fields.iter().zip(&self.facts) {
            put_bytes(&mut footer, field.as_str().as_bytes());
            for count in facts {
                put_var(&mut footer, *count);
            }
        }
        put_var(&mut footer, self.leaves.len() as u64);
        for leaf in &self.leaves {
            put_var(&mut footer, leaf.field as u64);
            put_var(&mut footer, leaf.path.len() as u64);
            for name in &leaf.path {
                put_bytes(&mut footer, name.as_str().as_bytes());
            }
        }
        put_var(&mut footer, self.groups.len() as u64);
        for group in &self.groups {
            put_u32(&mut footer, group.rows);
            put_u128(&mut footer, group.min_id);
            put_u128(&mut footer, group.max_id);
            // Identifiers, versions, then a chunk per field and per leaf, zeros for one the group lacks.
            let padding = (group.columns.len()..self.fields.len()).map(|_| None);
            let leaves = (0..self.leaves.len()).map(|leaf| group.leaf_columns.get(leaf).copied().flatten());
            for chunk in [Some(group.ids), Some(group.versions)].into_iter().chain(group.columns.iter().copied()).chain(padding).chain(leaves) {
                let chunk = chunk.unwrap_or(ChunkRef { offset: 0, len: 0, checksum: 0 });
                put_u64(&mut footer, chunk.offset); put_u32(&mut footer, chunk.len); put_u64(&mut footer, chunk.checksum);
            }
            for stats in (0..self.fields.len()).map(|field| group.stats.get(field)).chain((0..self.leaves.len()).map(|leaf| group.leaf_stats.get(leaf))) {
                match stats.and_then(Option::as_ref) {
                    Some(stats) => { footer.push(1); stats.encode(&mut footer); }
                    None => footer.push(0),
                }
            }
            put_var(&mut footer, group.expanded);
        }
        let mut trailer = Vec::with_capacity(TRAILER_BYTES);
        put_u32(&mut trailer, footer.len() as u32);
        put_u64(&mut trailer, checksum(&footer));
        trailer.extend_from_slice(&TRAILER_MAGIC);
        self.file.write_all(&footer).map_err(io_error("write segment", &self.path))?;
        self.file.write_all(&trailer).map_err(io_error("write segment", &self.path))?;
        let file = self.file.into_inner().map_err(|error| StorageError::backend(format!("Glacier flush segment: {error}")))?;
        file.sync_all().map_err(io_error("sync segment", &self.path))?;
        Ok(Some(self.rows))
    }
}

/// Segment bytes: mapped read-only on 64-bit Unix (segments are immutable once flushed), read otherwise.
#[derive(Debug)]
enum Bytes {
    /// The mapping, and its file, kept to read ahead ([`Segment::prefetch`]).
    #[cfg(all(target_pointer_width = "64", target_family = "unix"))]
    Mapped(*const u8, usize, std::fs::File),
    Owned(Vec<u8>),
}

// SAFETY: the mapping is private, read-only and only unmapped on drop.
#[allow(unsafe_code)]
unsafe impl Send for Bytes {}
#[allow(unsafe_code)]
unsafe impl Sync for Bytes {}

#[allow(unsafe_code)]
impl Bytes {
    fn load(path: &Path) -> std::io::Result<Self> {
        #[cfg(all(target_pointer_width = "64", target_family = "unix"))]
        {
            let file = std::fs::File::open(path)?;
            let len = usize::try_from(file.metadata()?.len()).map_err(std::io::Error::other)?;
            if len > 0 {
                use rustix::mm::{mmap, MapFlags, ProtFlags};
                // SAFETY: fresh mapping of a file the engine wrote and never rewrites in place.
                let ptr = unsafe { mmap(std::ptr::null_mut(), len, ProtFlags::READ, MapFlags::PRIVATE, &file, 0) }?;
                return Ok(Self::Mapped(ptr.cast::<u8>().cast_const(), len, file));
            }
        }
        std::fs::read(path).map(Self::Owned)
    }
}

#[allow(unsafe_code)]
impl Drop for Bytes {
    fn drop(&mut self) {
        #[cfg(all(target_pointer_width = "64", target_family = "unix"))]
        if let Self::Mapped(ptr, len, _) = *self {
            // SAFETY: `ptr..ptr+len` is the mapping made in `load`, unmapped once.
            let _ = unsafe { rustix::mm::munmap(ptr.cast_mut().cast(), len) };
        }
    }
}

#[allow(unsafe_code)]
impl std::ops::Deref for Bytes {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            #[cfg(all(target_pointer_width = "64", target_family = "unix"))]
            // SAFETY: the mapping lives as long as `self`.
            Self::Mapped(ptr, len, _) => unsafe { std::slice::from_raw_parts(*ptr, *len) },
            Self::Owned(data) => data,
        }
    }
}

/// Identifier of the next segment opened ([`Segment::id`]).
static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[derive(Debug)]
pub(super) struct Segment {
    pub(crate) number: u64,
    path: PathBuf,
    pub(crate) collection: String,
    bytes: Bytes,
    rows: u64,
    pub(crate) fields: Vec<FieldName>,
    /// Leaves; leaf `i` is column `fields.len() + i`.
    leaves: Vec<Leaf>,
    groups: Vec<GroupMeta>,
    verified: Vec<AtomicBool>,
    /// Its footer's version: older than [`FOOTER_VERSION`], written by an older ogd.
    version: u8,
    /// Unique among the segments a process opens: its key in `texts`.
    id: u64,
    /// Decompressed texts of the store's scans and reads.
    texts: Arc<super::column::TextCache>,
    /// Per field, its bounds over every group, made once ([`Self::field_bounds`]).
    bounds: std::sync::OnceLock<Vec<FieldSummary>>,
}

/// What every group of a segment says of one field's bounds ([`Segment::field_bounds`]).
#[derive(Clone, Debug)]
pub(super) enum FieldSummary {
    /// No group holds the field.
    Absent,
    /// A group holding it has no statistics.
    Unknown,
    /// The bounds of its groups merged; `strings_unknown`: some group holds strings without their bounds.
    Known { bounds: crate::storage::FieldBounds, strings_unknown: bool },
}

impl Drop for Segment {
    fn drop(&mut self) { self.texts.forget(self.id); }
}

/// Identifier, version and field readers of one row group.
#[derive(Clone, Copy, Debug)]
pub(super) struct Group<'a> {
    pub(super) rows: usize,
    pub(super) first_row: u64,
    pub(super) ids: IdsReader<'a>,
    pub(super) versions: Ints<'a>,
}

impl Segment {
    /// `texts`: the store's decompressed texts, shared by its segments.
    pub(super) fn open(path: &Path, number: u64, texts: &Arc<super::column::TextCache>) -> StorageResult<Arc<Self>> {
        let bytes = Bytes::load(path).map_err(io_error("map segment", path))?;
        if bytes.len() < MAGIC.len() + TRAILER_BYTES || bytes[..8] != MAGIC || bytes[bytes.len() - 8..] != TRAILER_MAGIC {
            return Err(corrupt("segment magic"));
        }
        let mut trailer = Reader::new(&bytes[bytes.len() - TRAILER_BYTES..]);
        let footer_len = trailer.u32()? as usize;
        let footer_checksum = trailer.u64()?;
        let footer_start = (bytes.len() - TRAILER_BYTES).checked_sub(footer_len).filter(|start| *start >= MAGIC.len()).ok_or_else(|| corrupt("footer length"))?;
        let footer = &bytes[footer_start..bytes.len() - TRAILER_BYTES];
        if checksum(footer) != footer_checksum {
            return Err(corrupt("segment footer checksum"));
        }
        let mut reader = Reader::new(footer);
        let version = reader.u8()?;
        if version > FOOTER_VERSION {
            return Err(StorageError::backend(format!("Glacier segment {} of version {version} was written by a newer ogd (this one reads up to {FOOTER_VERSION}): upgrade ogd or restore a backup", path.display())));
        }
        if version == 0 {
            return Err(corrupt("segment footer version"));
        }
        let collection = reader.str()?.to_owned();
        let rows = reader.var()?;
        let field_count = reader.len()?;
        let mut fields = Vec::with_capacity(field_count.min(footer.len()));
        for _ in 0..field_count {
            fields.push(FieldName::from(reader.str()?));
            // Before version 4, no dates: six facts.
            for _ in 0..if version >= 4 { FACTS } else { 6 } {
                reader.var()?;
            }
        }
        let mut leaves = Vec::new();
        if version >= 3 {
            for _ in 0..reader.len()? {
                let field = reader.len()?;
                if field >= field_count {
                    return Err(corrupt("leaf field"));
                }
                let path = (0..reader.len()?).map(|_| reader.str().map(FieldName::from)).collect::<StorageResult<Vec<_>>>()?;
                leaves.push(Leaf { field, path });
            }
        }
        let column_count = field_count + leaves.len();
        let group_count = reader.len()?;
        let mut groups = Vec::with_capacity(group_count.min(footer.len()));
        let mut first_row = 0u64;
        let chunk = |reader: &mut Reader<'_>| -> StorageResult<Option<ChunkRef>> {
            let chunk = ChunkRef { offset: reader.u64()?, len: reader.u32()?, checksum: reader.u64()? };
            if chunk.len == 0 {
                return Ok(None);
            }
            let end = chunk.offset.checked_add(u64::from(chunk.len)).ok_or_else(|| corrupt("chunk range"))?;
            if chunk.offset < MAGIC.len() as u64 || end > footer_start as u64 {
                return Err(corrupt("chunk range"));
            }
            Ok(Some(chunk))
        };
        for _ in 0..group_count {
            let rows = reader.u32()?;
            let min_id = reader.u128()?;
            let max_id = reader.u128()?;
            let ids = chunk(&mut reader)?.ok_or_else(|| corrupt("identifier chunk"))?;
            let versions = chunk(&mut reader)?.ok_or_else(|| corrupt("version chunk"))?;
            let columns = (0..column_count).map(|_| chunk(&mut reader)).collect::<StorageResult<Vec<_>>>()?;
            let stats = if version >= 2 {
                (0..column_count).map(|_| if reader.u8()? == 0 { Ok(None) } else { ChunkStats::decode(&mut reader).map(Some) }).collect::<StorageResult<Vec<_>>>()?
            } else {
                vec![None; column_count]
            };
            let expanded = if version >= 5 { reader.var()? } else { 0 };
            groups.push(GroupMeta { rows, first_row, min_id, max_id, ids, versions, columns, stats, leaf_columns: Vec::new(), leaf_stats: Vec::new(), expanded });
            first_row += u64::from(rows);
        }
        if first_row != rows || groups.windows(2).any(|pair| pair[0].max_id >= pair[1].min_id) {
            return Err(corrupt("segment row groups"));
        }
        let verified = (0..group_count * (column_count + 2)).map(|_| AtomicBool::new(false)).collect();
        Ok(Arc::new(Self { number, path: path.to_owned(), collection, bytes, rows, fields, leaves, groups, verified, version, id: NEXT_ID.fetch_add(1, Ordering::Relaxed), texts: Arc::clone(texts), bounds: std::sync::OnceLock::new() }))
    }

    /// Written by an older ogd: in an older format, without the latest encodings.
    #[must_use] pub(super) const fn outdated(&self) -> bool { self.version < FOOTER_VERSION }
    #[must_use] pub(super) fn path(&self) -> &Path { &self.path }
    #[must_use] pub(super) const fn rows(&self) -> u64 { self.rows }
    #[must_use] pub(super) fn group_count(&self) -> usize { self.groups.len() }
    #[must_use] pub(super) fn min_id(&self) -> u128 { self.groups.first().map_or(0, |group| group.min_id) }
    #[must_use] pub(super) fn max_id(&self) -> u128 { self.groups.last().map_or(0, |group| group.max_id) }
    #[must_use] pub(super) fn field_index(&self, name: &str) -> Option<usize> { self.fields.iter().position(|field| field.as_str() == name) }

    /// Column of the leaf at `rest` below field `name`, when the segment has it.
    #[must_use]
    pub(super) fn leaf_index(&self, name: &str, rest: &[crate::model::FieldPathSegment]) -> Option<usize> {
        let field = self.field_index(name)?;
        let leaf = self.leaves.iter().position(|leaf| leaf.field == field && leaf.path.len() == rest.len() && leaf.path.iter().zip(rest).all(|(name, segment)| name.as_str() == segment.as_str()))?;
        Some(self.fields.len() + leaf)
    }

    fn chunk(&self, group: usize, slot: usize, chunk: ChunkRef) -> StorageResult<&[u8]> {
        let bytes = &self.bytes[chunk.offset as usize..chunk.offset as usize + chunk.len as usize];
        let flag = &self.verified[group * (self.fields.len() + self.leaves.len() + 2) + slot];
        if !flag.load(Ordering::Relaxed) {
            if checksum(bytes) != chunk.checksum {
                return Err(StorageError::backend(format!("Glacier corrupt data: chunk checksum in {}", self.path.display())));
            }
            flag.store(true, Ordering::Relaxed);
        }
        Ok(bytes)
    }

    /// Checks every chunk against its checksum (a read checks a chunk only
    /// when it first needs it); returns the chunks and bytes checked.
    pub(super) fn verify(&self) -> StorageResult<(u64, u64)> {
        let (mut chunks, mut bytes) = (0u64, 0u64);
        for (index, meta) in self.groups.iter().enumerate() {
            let refs = [Some(meta.ids), Some(meta.versions)].into_iter().chain(meta.columns.iter().copied());
            for (slot, chunk) in refs.enumerate() {
                let Some(chunk) = chunk else { continue };
                self.chunk(index, slot, chunk)?;
                chunks += 1;
                bytes += u64::from(chunk.len);
            }
        }
        Ok((chunks, bytes))
    }

    pub(super) fn group(&self, index: usize) -> StorageResult<Group<'_>> {
        let meta = &self.groups[index];
        let ids = IdsReader::open(self.chunk(index, 0, meta.ids)?)?;
        let versions = Ints::read(&mut Reader::new(self.chunk(index, 1, meta.versions)?), meta.rows as usize)?;
        if ids.rows() != meta.rows as usize {
            return Err(corrupt("identifier chunk rows"));
        }
        Ok(Group { rows: meta.rows as usize, first_row: meta.first_row, ids, versions })
    }

    /// Reader of a field's chunk in a group; `None` when no row holds it.
    /// Asks the system to read the chunks of `fields` of `group` (and its identifiers and versions under
    /// `ids`) ahead, all at once: a scan then waits on no page of them one by one, and reads none around
    /// them. A hint: nothing happens where it cannot be given.
    pub(super) fn prefetch(&self, group: usize, fields: &[Option<usize>], ids: bool) {
        #[cfg(all(target_pointer_width = "64", target_family = "unix"))]
        if let (Bytes::Mapped(_, _, file), Some(meta)) = (&self.bytes, self.groups.get(group)) {
            let own = ids.then_some([meta.ids, meta.versions]).into_iter().flatten();
            // One hint reads at most a readahead window (128 KiB here): a long chunk takes several.
            const PIECE: u64 = 128 << 10;
            for chunk in fields.iter().flatten().filter_map(|field| meta.columns.get(*field).copied().flatten()).chain(own) {
                let end = chunk.offset + u64::from(chunk.len);
                for start in (chunk.offset..end).step_by(PIECE as usize) {
                    // macOS has no posix_fadvise.
                    #[cfg(target_vendor = "apple")]
                    let _ = rustix::fs::fcntl_rdadvise(file, start, PIECE.min(end - start));
                    #[cfg(not(target_vendor = "apple"))]
                    let _ = rustix::fs::fadvise(file, start, std::num::NonZeroU64::new(PIECE.min(end - start)), rustix::fs::Advice::WillNeed);
                }
            }
        }
        #[cfg(not(all(target_pointer_width = "64", target_family = "unix")))]
        let _ = (group, fields, ids);
    }

    pub(super) fn column(&self, group: usize, field: usize) -> StorageResult<Option<ColumnReader<'_>>> {
        let meta = &self.groups[group];
        let Some(chunk) = meta.columns.get(field).copied().flatten() else {
            return Ok(None);
        };
        let column = ColumnReader::open(self.chunk(group, field + 2, chunk)?)?.with_texts(&self.texts, (self.id, group, field));
        if column.rows() != meta.rows as usize {
            return Err(corrupt("column chunk rows"));
        }
        Ok(Some(column))
    }

    /// Rows, first row and bytes (identifiers, versions and every chunk) of a group, its compressed texts counted
    /// at their length decompressed (from the footer: in a segment written before version 5, as stored).
    #[must_use]
    pub(super) fn group_bytes(&self, group: usize) -> (usize, u64, u64) {
        let meta = &self.groups[group];
        let chunks: u64 = meta.columns.iter().flatten().map(|chunk| u64::from(chunk.len)).sum();
        (meta.rows as usize, meta.first_row, u64::from(meta.ids.len) + u64::from(meta.versions.len) + chunks + meta.expanded)
    }

    /// Whether a field has a chunk in a group (some row of it holds the field).
    #[must_use]
    pub(super) fn has_column(&self, group: usize, field: usize) -> bool {
        self.groups[group].columns.get(field).is_some_and(Option::is_some)
    }

    /// Per field, its bounds over the segment's groups, in group order (a segment never changes: made once).
    pub(super) fn field_bounds(&self) -> &[FieldSummary] {
        self.bounds.get_or_init(|| (0..self.fields.len()).map(|field| {
            let mut summary = FieldSummary::Absent;
            for group in (0..self.groups.len()).filter(|group| self.has_column(*group, field)) {
                match (self.stats(group, field), &mut summary) {
                    (None, _) => return FieldSummary::Unknown,
                    (Some(stats), FieldSummary::Absent) => summary = FieldSummary::Known { bounds: stats.bounds.clone(), strings_unknown: false },
                    (Some(stats), FieldSummary::Known { bounds, .. }) => bounds.merge(&stats.bounds),
                    (Some(_), FieldSummary::Unknown) => unreachable!("an unknown field returns at once"),
                }
                if let (Some(stats), FieldSummary::Known { strings_unknown, .. }) = (self.stats(group, field), &mut summary) {
                    *strings_unknown |= stats.kinds & (1 << super::column::K_STRING) != 0 && stats.bounds.string.is_none();
                }
            }
            summary
        }).collect())
    }

    /// Statistics of a field's chunk in a group; `None` when the chunk is
    /// absent or the segment predates statistics.
    #[must_use]
    pub(super) fn stats(&self, group: usize, field: usize) -> Option<&ChunkStats> {
        self.groups[group].stats.get(field).and_then(Option::as_ref)
    }

    /// Group and row (segment-wide) holding `id`.
    pub(super) fn find(&self, id: u128, scratch: &mut Scratch) -> StorageResult<Option<u64>> {
        let Some(index) = self.group_holding(id) else {
            return Ok(None);
        };
        let first_row = self.groups[index].first_row;
        // Ascending identifiers mostly fall in the block decoded last: found there, the group is not opened again.
        let row = match scratch.find_in_block(self.chunk(index, 0, self.groups[index].ids)?, id) { Some(found) => found, None => self.group(index)?.ids.find(id, scratch) };
        Ok(row.map(|row| first_row + row as u64))
    }

    /// Version of a segment-wide row.
    pub(super) fn version(&self, row: u64) -> StorageResult<u64> {
        let index = self.group_of(row);
        let meta = &self.groups[index];
        Ok(Ints::read(&mut Reader::new(self.chunk(index, 1, meta.versions)?), meta.rows as usize)?.get((row - meta.first_row) as usize))
    }

    /// Visits the rows whose identifier is in `sorted` (ascending, distinct) with its position there; a group whose
    /// range holds none of them is not read.
    pub(super) fn rows_among(&self, sorted: &[u128], visit: &mut dyn FnMut(u64, usize)) -> StorageResult<()> {
        let (mut ids, mut scratch) = (Vec::new(), Scratch::default());
        for (index, meta) in self.groups.iter().enumerate() {
            let (mut at, end) = (sorted.partition_point(|id| *id < meta.min_id), sorted.partition_point(|id| *id <= meta.max_id));
            let group = if at == end { continue } else { self.group(index)? };
            for block in 0..group.rows.div_ceil(super::column::BLOCK) {
                group.ids.decode_block(block, &mut ids, &mut scratch);
                for (offset, id) in ids.iter().enumerate() {
                    while at < end && sorted[at] < *id { at += 1; }
                    if at == end { break; }
                    if sorted[at] == *id { visit(meta.first_row + (block * super::column::BLOCK + offset) as u64, at); at += 1; }
                }
                if at == end { break; }
            }
        }
        Ok(())
    }

    /// Group whose identifier range holds `id`, if any.
    #[must_use]
    pub(super) fn group_holding(&self, id: u128) -> Option<usize> {
        let index = self.groups.partition_point(|group| group.max_id < id);
        self.groups.get(index).filter(|group| group.min_id <= id).map(|_| index)
    }

    /// First segment-wide row and row count of a group.
    #[must_use]
    pub(super) fn group_rows(&self, index: usize) -> (u64, usize) {
        self.groups.get(index).map_or((0, 0), |group| (group.first_row, group.rows as usize))
    }

    /// Group index of a segment-wide row.
    #[must_use]
    pub(super) fn group_of(&self, row: u64) -> usize {
        self.groups.partition_point(|group| group.first_row + u64::from(group.rows) <= row)
    }

    /// Bytes of the file (for size accounting).
    #[must_use]
    pub(super) fn file_bytes(&self) -> u64 { self.bytes.len() as u64 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::glacier::column::{cell_value, Cell, RankCursor, BLOCK};

    #[test] fn segment_round_trips_rows_and_fields() { let dir = std::env::temp_dir().join(format!("og-g6-seg-{}", std::process::id())); let _ = std::fs::remove_dir_all(&dir); std::fs::create_dir_all(&dir).unwrap(); let path = dir.join("1.g6"); let mut writer = SegmentWriter::create(&path, "ana").unwrap(); let total = GROUP_ROWS + 1500; let mut ids = Vec::new(); for row in 0..total { let id = DocumentId::synthetic(1, row as u64); ids.push(id); } ids.sort(); for (row, id) in ids.iter().enumerate() { let mut document = Document::new(); document.insert("n", Value::signed(row as i64)); if row > GROUP_ROWS { document.insert("late", Value::string("x")); } writer.push(*id, DocumentVersion::new(1 + (row % 3) as u64), Arc::new(document)).unwrap(); } assert_eq!(writer.finish().unwrap(), Some(total as u64)); let segment = Segment::open(&path, 1, &Arc::default()).unwrap(); assert_eq!(segment.rows(), total as u64); assert_eq!(segment.group_count(), 2); let late = segment.field_index("late").unwrap(); assert!(segment.column(0, late).unwrap().is_none()); let mut scratch = Scratch::default(); for (row, id) in ids.iter().enumerate().step_by(997) { let found = segment.find(u128::from_be_bytes(*id.as_bytes()), &mut scratch).unwrap().unwrap(); assert_eq!(found, row as u64); let group = segment.group_of(found); let local = (found - segment.group(group).unwrap().first_row) as usize; let column = segment.column(group, segment.field_index("n").unwrap()).unwrap().unwrap(); assert_eq!(cell_value(column.get_ranked(local, &mut RankCursor::default()).unwrap(), Some(&column), None).unwrap(), Some(Value::signed(row as i64))); assert_eq!(segment.group(group).unwrap().versions.get(local), 1 + (row % 3) as u64); } let column = segment.column(1, late).unwrap().unwrap(); let mut cells = vec![Cell::Missing; BLOCK]; column.decode_block(0, &mut cells, &mut scratch).unwrap(); assert_eq!(cells[0], Cell::Missing); assert!(matches!(cells[1], Cell::Str(span, _) if column.str(span).unwrap() == "x")); std::fs::remove_dir_all(&dir).unwrap(); }

    #[test] fn identifiers_are_found_through_the_block_decoded_last() { let dir = std::env::temp_dir().join(format!("og-g6-seg-find-{}", std::process::id())); let _ = std::fs::remove_dir_all(&dir); std::fs::create_dir_all(&dir).unwrap(); let total = GROUP_ROWS + 3 * BLOCK; let id = |n: usize| (7_u128 << 64) + 3 * n as u128; let write = |number: u64, by: u128| { let path = dir.join(format!("{number}.g6")); let mut writer = SegmentWriter::create(&path, "c").unwrap(); for row in 0..total { writer.push(DocumentId::from_bytes((id(row) + by).to_be_bytes()), DocumentVersion::new(1 + (row % 5) as u64), Arc::new(Document::new())).unwrap(); } writer.finish().unwrap(); Segment::open(&path, number, &Arc::default()).unwrap() }; let (segment, other) = (write(1, 0), write(2, 1)); let mut scratch = Scratch::default(); let rows = (0..total).step_by(37).chain((0..total).rev().step_by(41)).chain((0..500).map(|n| n * 7919 % total)).chain([0, BLOCK - 1, BLOCK, GROUP_ROWS - 1, GROUP_ROWS, total - 1, GROUP_ROWS, GROUP_ROWS + BLOCK]); for row in rows { assert_eq!(segment.find(id(row), &mut scratch).unwrap(), Some(row as u64)); assert_eq!(segment.find(id(row) + 2, &mut scratch).unwrap(), None); assert_eq!(other.find(id(row), &mut scratch).unwrap(), None); assert_eq!(segment.find(id(row) + 1, &mut scratch).unwrap(), None); assert_eq!(other.find(id(row) + 1, &mut scratch).unwrap(), Some(row as u64)); assert_eq!(segment.find(id(row), &mut scratch).unwrap(), Some(row as u64)); assert_eq!(segment.version(row as u64).unwrap(), 1 + (row % 5) as u64); } std::fs::remove_dir_all(&dir).unwrap(); }

    #[test] fn segment_rejects_unordered_rows() { let dir = std::env::temp_dir().join(format!("og-g6-seg-order-{}", std::process::id())); let _ = std::fs::remove_dir_all(&dir); std::fs::create_dir_all(&dir).unwrap(); let mut writer = SegmentWriter::create(&dir.join("1.g6"), "c").unwrap(); let id = DocumentId::synthetic(1, 2); writer.push(id, DocumentVersion::INITIAL, Arc::new(Document::new())).unwrap(); assert!(writer.push(id, DocumentVersion::INITIAL, Arc::new(Document::new())).is_err()); std::fs::remove_dir_all(&dir).unwrap(); }
}
