//! Loads ([`StorageLoad`]): new rows given column by column, written to
//! segments as they come, one group per [`GROUP_ROWS`] rows, then installed
//! together by `finish` as a transaction moved out of memory is
//! ([`GlacierBackend::commit_spilled`]). No row goes through the log or the
//! delta. Dropped unfinished, a load removes its segments; after a crash,
//! opening the store removes the segments no manifest names.
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::{collections::BTreeMap, sync::{mpsc, Arc}, thread};

use super::{key, segment::GROUP_ROWS, segment_path, GlacierBackend, SegmentWriter, Spilled, SpilledCollection};
use crate::{model::FieldName, storage::{history::ChangeCounts, CollectionId, ColumnBatch, CommitResult, LoadCell, LoadCells, StorageError, StorageLoad, StorageResult, UuidV7Generator}};

pub(super) struct GlacierLoad {
    ids: UuidV7Generator,
    /// Rows not written yet: their keys, and the batches holding them, in order.
    keys: Vec<u128>,
    pending: std::collections::VecDeque<Piece>,
    /// The thread writing full groups, taking them one at a time: the rows of the next group are read while it
    /// writes one ([`Writer`]).
    writer: Option<(mpsc::SyncSender<Group>, thread::JoinHandle<StorageResult<Writer>>)>,
}

/// Rows of a batch: its columns, shared by the groups its rows go to, and the rows.
struct Piece {
    columns: Arc<Vec<(FieldName, LoadCells)>>,
    rows: std::ops::Range<usize>,
}

/// The keys and the rows of one group.
type Group = (Vec<u128>, Vec<Piece>);

/// Writes the groups of a load into its segments; dropped unfinished, removes them.
struct Writer {
    store: GlacierBackend,
    collection: CollectionId,
    current: Option<SegmentWriter>,
    spilled: SpilledCollection,
    /// The rows added by owner, when the history records the changes of each commit.
    counts: Option<ChangeCounts>,
}

impl GlacierLoad {
    pub(super) fn new(store: GlacierBackend, collection: CollectionId) -> Self {
        let (groups, taken) = mpsc::sync_channel::<Group>(0);
        let counts = (store.inner.history.get().is_some_and(super::history::History::records_changes) && crate::storage::history::summarized(collection.as_str())).then(ChangeCounts::default);
        let mut writer = Writer { store, collection, current: None, spilled: SpilledCollection::default(), counts };
        let thread = thread::spawn(move || {
            for (keys, pieces) in taken {
                writer.write(&keys, &pieces)?;
                // The values of the batches no later group reads are dropped on as many threads.
                let batches = pieces.into_iter().filter_map(|piece| Arc::into_inner(piece.columns)).flatten().map(|(_, cells)| std::sync::Mutex::new(cells)).collect::<Vec<_>>();
                crate::helpers::on_threads(batches.len(), &|at| { batches[at].lock().map(|mut cells| drop(std::mem::take(&mut *cells))).map_err(drop) }).ok();
            }
            Ok(writer)
        });
        Self { ids: UuidV7Generator::new(), keys: Vec::new(), pending: std::collections::VecDeque::new(), writer: Some((groups, thread)) }
    }

    /// Hands the first `rows` pending rows to the writer as one group.
    fn write(&mut self, rows: usize) -> StorageResult<()> {
        let rest = self.keys.split_off(rows);
        let keys = std::mem::replace(&mut self.keys, rest);
        // Whole batches, and the first rows of the one the group ends in.
        let (mut pieces, mut left) = (Vec::new(), rows);
        while left > 0 {
            let Some(first) = self.pending.front_mut() else { return Err(StorageError::backend("Glacier load lost rows")) };
            if first.rows.len() <= left {
                left -= first.rows.len();
                pieces.extend(self.pending.pop_front());
            } else {
                pieces.push(Piece { columns: Arc::clone(&first.columns), rows: first.rows.start..first.rows.start + left });
                first.rows.start += left;
                left = 0;
            }
        }
        let Some((groups, _)) = &self.writer else { return Err(StorageError::backend("Glacier load already ended")) };
        if groups.send((keys, pieces)).is_ok() {
            return Ok(());
        }
        // The writer stopped: its error.
        self.join().and_then(|_| Err(StorageError::backend("Glacier load writer stopped")))
    }

    /// Waits for the writer to write every group handed to it.
    fn join(&mut self) -> StorageResult<Writer> {
        let (groups, thread) = self.writer.take().ok_or_else(|| StorageError::backend("Glacier load already ended"))?;
        drop(groups);
        thread.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }
}

impl Writer {
    /// Writes one group, in a new segment past `segment_rows`.
    fn write(&mut self, keys: &[u128], pieces: &[Piece]) -> StorageResult<()> {
        if self.current.as_ref().is_some_and(|segment| segment.rows() >= self.store.inner.limits.segment_rows) {
            self.close()?;
        }
        if self.current.is_none() {
            let number = { let mut writer = self.store.writer()?; writer.next_file += 1; writer.next_file - 1 };
            self.spilled.segments.push(number);
            self.current = Some(SegmentWriter::create(&segment_path(&self.store.inner.dir, number), self.collection.as_str())?);
        }
        let pieces = pieces.iter().map(|piece| piece.columns.iter().map(|(name, cells)| (name, cells, piece.rows.clone())).collect()).collect::<Vec<_>>();
        if let Some(segment) = self.current.as_mut() {
            segment.push_columns(keys, &pieces)?;
        }
        if let Some(counts) = self.counts.as_mut() {
            // Each row adds a document of the owner its texts `_place` and `_app_instance` name.
            for piece in &pieces {
                let column = |field: &str| piece.iter().find(|(name, ..)| name.as_str() == field).map(|(_, cells, _)| *cells);
                let (place, app) = (column(crate::helpers::PLACE_SCOPE_FIELD), column(crate::helpers::APP_INSTANCE_SCOPE_FIELD));
                fn text(cells: Option<&LoadCells>, row: usize) -> Option<&str> { match cells.map(|cells| cells.cell(row)) { Some(LoadCell::Str(text)) => Some(text), _ => None } }
                let mut owners = std::collections::HashMap::<(Option<&str>, Option<&str>), u64>::new();
                for row in piece.first().map(|(_, _, rows)| rows.clone()).unwrap_or_default() { *owners.entry((text(place, row), text(app, row))).or_default() += 1; }
                owners.into_iter().for_each(|((place, app), rows)| counts.add_many(self.collection.as_str(), (place.map(Arc::from), app.map(Arc::from)), 0, rows));
            }
        }
        self.spilled.live += keys.len() as i64;
        Ok(())
    }

    /// Ends the current segment and counts its facts.
    fn close(&mut self) -> StorageResult<()> {
        let Some(segment) = self.current.take() else { return Ok(()) };
        for (field, counts) in segment.facts() {
            let slots = self.spilled.facts.entry(field.clone()).or_default();
            slots.iter_mut().zip(counts).for_each(|(slot, count)| *slot += i64::try_from(*count).unwrap_or(i64::MAX));
        }
        segment.finish().map(drop)
    }
}

impl StorageLoad for GlacierLoad {
    fn push(&mut self, batch: ColumnBatch) -> StorageResult<()> {
        batch.check()?;
        self.keys.extend(self.ids.reserve(batch.rows).map(|id| key(&id)));
        if batch.rows > 0 {
            self.pending.push_back(Piece { columns: Arc::new(batch.columns), rows: 0..batch.rows });
        }
        while self.keys.len() >= GROUP_ROWS {
            self.write(GROUP_ROWS)?;
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> StorageResult<CommitResult> {
        if !self.keys.is_empty() {
            self.write(self.keys.len())?;
        }
        let mut writer = self.join()?;
        writer.close()?;
        let spilled = std::mem::take(&mut writer.spilled);
        let rows = u64::try_from(spilled.live).unwrap_or(0);
        if rows == 0 {
            return Ok(CommitResult::default());
        }
        let spilled = Spilled { collections: BTreeMap::from([(writer.collection.clone(), spilled)]), deletes: Vec::new(), counts: writer.counts.take().unwrap_or_default() };
        writer.store.commit_spilled(None, spilled, CommitResult::new(rows, 0, 0))
    }
}

impl Drop for GlacierLoad {
    fn drop(&mut self) {
        // The writer ends with what it was given; dropped, it removes its segments.
        let _ = self.join();
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        drop(self.current.take());
        for number in &self.spilled.segments {
            let _ = std::fs::remove_file(segment_path(&self.store.inner.dir, *number));
        }
    }
}
