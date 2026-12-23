#![cfg_attr(rustfmt, rustfmt_skip)]
//! History of a Glacier store, kept once recording is enabled
//! ([`super::GlacierBackend::record_history`]).
//!
//! ```text
//! <store>/hist/
//!   BASE                         generation at which recording started (its presence turns recording on), then `zstd`
//!                                once logs may be compressed, and where files were moved ([`away`]): an ogd that
//!                                does not read them refuses the store
//!   JOURNAL                      instead of BASE, a backup journal: the generation after which commits are kept
//!   TIMELINE                     time and author of each commit (unsynced appends)
//!   b-<gen>-<n>.g6 [.dead]       baseline: the live segments at BASE (hard links) and their deleted rows
//!   w-<base>.log                 an archived log: the commits after generation <base> it held
//!   s-<gen>-<n>.g6               the rows put by the commit <gen> written straight to segments, or imported (hard links)
//!   d-<gen>.log                  the deletes of such a commit
//!   s-<gen>-<n>.dead             the rows of such a segment a purge removed ([`History::purge`]), as `b-….dead`
//! ```
//!
//! Nothing is copied: the store already writes every version once, to the
//! log (small commits) or to a segment (large commits, imports). Recording
//! keeps those files instead of deleting them: a log is renamed into `hist/`
//! when a flush retires it, a segment written by a large commit is hard
//! linked when written. The cost on the write path is one unsynced timeline
//! append per commit; large commits also keep their puts in their own
//! segments (not merged with the delta in the same flush). Disk use grows
//! with the history kept.
//!
//! The logs are compressed by zstd in the background ([`History::compress`]), then read as before ([`wal`]).
//!
//! A backup journal records the same files without a baseline nor a
//! timeline: enough for the events after its generation, which is all a
//! backup diff reads. A backup releases what it no longer needs, moving the
//! journal's generation forward.

use std::{ collections::HashSet, fs, path::{Path, PathBuf}, sync::Arc };

use super::away::{self, Away, Placed};
use super::chain::{self, Chain, Kind, Sum};
use super::{
    column::Scratch,
    manifest::{sync_dir, DeadRows},
    read::part_rows,
    segment::{io_error, Segment},
    wal::{self, LogEntry, Wal},
    Collection, DeltaRow, SegmentPart, State,
};
use crate::storage::{
    history::{CommitRecord, HistoryEvent, HistoryOp, HistorySource, Retention, Timeline, TimelineFile},
    CollectionId, DocumentId, DocumentVersion, StorageError, StorageRead, StorageResult,
};

pub(super) const HIST: &str = "hist";
const BASE: &str = "BASE";
const JOURNAL: &str = "JOURNAL";
const TIMELINE: &str = "TIMELINE";
/// How logs may be compressed, after the generation in `BASE` or `JOURNAL`.
const PACKS: &str = "zstd";
/// Smaller logs stay as written: they hold one block of disk.
const PACK_FROM: u64 = 4096;

/// Recording state of a store with history on.
#[derive(Debug)]
pub(super) struct History {
    dir: PathBuf,
    base: std::sync::atomic::AtomicU64,
    /// Whether `BASE` (or `JOURNAL`) says that logs may be compressed.
    packs: std::sync::atomic::AtomicBool,
    /// Where files are moved, when not kept in `hist/` ([`away`]).
    away: std::sync::RwLock<Option<Away>>,
    timeline: TimelineFile,
    /// The chain of the commits ([`chain`]); none in a journal.
    chain: Option<Chain>,
    pub(crate) journal: bool,
    past: Arc<PastStates>,
}

impl History {
    /// Whether this is a backup journal rather than history.
    pub(super) fn journal(&self) -> bool { self.journal }
    /// History of the store in `store`, when recording was enabled. `placed`: where the directory its files were moved
    /// to is now, when it was moved in turn.
    pub(super) fn load(store: &Path, placed: Option<&Path>) -> StorageResult<Option<Self>> {
        let dir = store.join(HIST);
        let read = |name: &str| match fs::read_to_string(dir.join(name)) {
            Ok(text) => {
                let (base, rest) = text.trim().split_once(' ').unwrap_or((text.trim(), ""));
                let (packs, moved) = rest.split_once(' ').unwrap_or((rest, ""));
                if !matches!(packs, "" | PACKS) || (!moved.is_empty() && Away::parse(moved).is_none()) { return Err(StorageError::backend(format!("Glacier: hist/{name} names files this ogd does not read ({rest}): written by a newer one"))); }
                base.parse::<u64>().map(|base| Some((base, !packs.is_empty(), Away::parse(moved)))).map_err(|_| StorageError::backend(format!("Glacier corrupt data: hist/{name}")))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_error("read history base", &dir)(error)),
        };
        let ((base, packs, moved), journal) = match read(BASE)? {
            Some(base) => (base, false),
            None => match read(JOURNAL)? { Some(base) => (base, true), None => return Ok(None) },
        };
        let timeline = TimelineFile::open(dir.join(TIMELINE))?;
        // A history started before the chain gets one from its next commit.
        let chain = if journal { None } else { Some(Chain::open(&dir)?) };
        let recorded = Self { dir, base: base.into(), packs: packs.into(), away: std::sync::RwLock::default(), timeline, chain, journal, past: Arc::default() };
        if let Some(moved) = moved {
            match placed.filter(|placed| *placed != moved.dir) {
                Some(placed) => recorded.set_away(Some(moved.followed(placed)?))?,
                None => { moved.check()?; *recorded.away.write().map_err(|_| poisoned())? = Some(moved); }
            }
            recorded.settle()?;
        }
        Ok(Some(recorded))
    }

    /// Starts recording at `state` (no delta rows, empty log): links its
    /// live segments as the baseline, then writes `BASE`.
    pub(super) fn enable(store: &Path, state: &State) -> StorageResult<Self> {
        let dir = store.join(HIST);
        fs::create_dir_all(&dir).map_err(io_error("create history directory", &dir))?;
        for collection in state.collections.values() {
            for part in &collection.segments {
                let number = part.segment.number;
                let link = dir.join(format!("b-{:020}-{number:08}.g6", state.generation));
                if !link.exists() { fs::hard_link(part.segment.path(), &link).map_err(io_error("link baseline segment", &link))?; }
                if let Some(dead) = part.dead.as_ref().filter(|dead| dead.count() > 0) {
                    let path = dir.join(format!("b-{:020}-{number:08}.dead", state.generation));
                    fs::write(&path, dead.to_bytes()).map_err(io_error("write baseline deleted rows", &path))?;
                }
            }
        }
        let timeline = TimelineFile::open(dir.join(TIMELINE))?;
        timeline.append(&CommitRecord::now(state.generation));
        let chain = Chain::open(&dir)?;
        chain.append(Kind::Start, state.generation, &[0; 32], &[]);
        write_base(&dir, BASE, state.generation, None)?;
        sync_dir(store)?;
        Ok(Self { dir, base: state.generation.into(), packs: true.into(), away: std::sync::RwLock::default(), timeline, chain: Some(chain), journal: false, past: Arc::default() })
    }

    /// Starts a backup journal keeping the commits after `generation`.
    pub(super) fn enable_journal(store: &Path, generation: u64) -> StorageResult<Self> {
        let dir = store.join(HIST);
        fs::create_dir_all(&dir).map_err(io_error("create history directory", &dir))?;
        write_base(&dir, JOURNAL, generation, None)?;
        sync_dir(store)?;
        Ok(Self { timeline: TimelineFile::open(dir.join(TIMELINE))?, dir, base: generation.into(), packs: true.into(), away: std::sync::RwLock::default(), chain: None, journal: true, past: Arc::default() })
    }

    /// A journal drops the files holding only commits up to `generation`
    /// (a log ends below the next file's first generation, the last one
    /// below `live_first`, the live log's first commit) and keeps the later
    /// commits. History keeps everything.
    pub(super) fn release(&self, generation: u64, live_first: Option<u64>) -> StorageResult<()> {
        let base = self.base.load(std::sync::atomic::Ordering::Acquire);
        if !self.journal || generation <= base { return Ok(()); }
        let mut files = self.files()?;
        files.sort_by_key(|(file, _)| (file.first(), file.kind.rank(), file.number));
        for index in 0..files.len() {
            let (file, placed) = &files[index];
            let done = match file.kind {
                HistKind::Wal => files.get(index + 1).map(|(next, _)| next.first()).or(live_first).is_some_and(|end| end <= generation + 1),
                _ => file.generation <= generation,
            };
            if done { let _ = placed.remove(); }
        }
        write_base(&self.dir, JOURNAL, generation, self.away()?.as_ref())?;
        self.base.store(generation, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Records the time and author of a commit (`record`), written to history files (segments and deletes) rather
    /// than to the log, and chains its content as they hold it (not in a journal).
    pub(super) fn record(&self, record: CommitRecord) {
        if self.journal { return; }
        let content = self.chain.as_ref().map_or(Ok(Sum::default()), |_| self.files_content(record.generation)).unwrap_or_default();
        self.append(&(record, content.bytes()));
    }

    /// The content of a commit of `entries`, for its link in the chain (`None` in a journal): hashed before the
    /// commit takes the writer lock.
    pub(super) fn content(&self, entries: &[LogEntry]) -> Option<Sum> { self.chain.as_ref().map(|_| chain::content(entries)) }

    /// The time and author of a commit (`record`) with its `content`, to [`Self::append`] once it is durable
    /// (`None` in a journal).
    pub(super) fn commit_record(&self, record: CommitRecord, content: Option<Sum>) -> Option<(CommitRecord, chain::Hash)> {
        (!self.journal).then(|| (record, content.unwrap_or_default().bytes()))
    }

    /// Whether the commits tell their changes in `_commits` ([`crate::storage::history::commit_documents`]): not in
    /// a journal.
    pub(super) fn records_changes(&self) -> bool { !self.journal }

    pub(super) fn append(&self, (record, content): &(CommitRecord, chain::Hash)) {
        self.timeline.append(record);
        if let Some(chain) = &self.chain { chain.append(Kind::Commit, record.generation, content, &record.encode()); }
    }

    /// The last link of the chain, to keep outside the store.
    pub(super) fn chain_head(&self) -> StorageResult<Option<chain::ChainHead>> { self.chain.as_ref().map_or(Ok(None), Chain::head) }

    /// The content of commit `generation` as its history files hold it.
    fn files_content(&self, generation: u64) -> StorageResult<Sum> {
        let mut sum = Sum::default();
        for entry in fs::read_dir(&self.dir).map_err(io_error("list history", &self.dir))?.flatten() {
            let Some(file) = entry.file_name().to_str().and_then(parse_name) else { continue };
            if file.generation != generation { continue; }
            match file.kind {
                HistKind::Segment => {
                    let segment = Segment::open(&entry.path(), file.number, &Arc::default())?;
                    let collection = CollectionId::parse(&segment.collection).map_err(|_| StorageError::backend("Glacier corrupt data: history segment collection"))?;
                    rows_content(&collection, &SegmentPart { segment, dead: None }, &mut sum)?;
                }
                HistKind::Deletes => wal::replay(&entry.path())?.0.iter().flat_map(|(_, entries)| entries).for_each(|logged| sum.add(&chain::event(logged))),
                _ => {}
            }
        }
        Ok(sum)
    }

    /// Reads the history again against its chain: every link, and the content of each chained commit (what is left
    /// of its events plus what the purges removed). See [`chain`].
    pub(super) fn verify(&self, source: &Source) -> StorageResult<ChainCheck> {
        let Some(chain) = &self.chain else { return Err(StorageError::history_unavailable()) };
        // The events kept, by generation.
        let mut present = std::collections::HashMap::<u64, Sum>::new();
        for listed in &source.files {
            match &listed.opened {
                Opened::Log(placed) => for (generation, entries) in placed.read(wal::replay)?.0 {
                    let sum = present.entry(generation).or_default();
                    entries.iter().for_each(|logged| sum.add(&chain::event(logged)));
                },
                Opened::Rows { collection, part } if listed.file.kind == HistKind::Segment => rows_content(collection, part, present.entry(listed.file.generation).or_default())?,
                Opened::Rows { .. } => {}
            }
        }
        for (generation, entries) in &source.live {
            let sum = present.entry(*generation).or_default();
            entries.iter().for_each(|logged| sum.add(&chain::event(logged)));
        }
        let timeline = source.timeline()?;
        let record = |generation: u64| timeline.entries.binary_search_by_key(&generation, |entry| entry.generation).ok().map_or_else(Vec::new, |at| timeline.entries[at].encode());
        let (mut check, mut before) = (ChainCheck::default(), [0; 32]);
        let (mut contents, mut removed) = (std::collections::BTreeMap::<u64, chain::Hash>::new(), std::collections::HashMap::<u64, Sum>::new());
        for link in chain::read(chain.path())? {
            let bytes = if link.kind == Kind::Commit { record(link.generation) } else { Vec::new() };
            if check.broken.is_none() && chain::link(&before, link.kind, link.generation, &link.digest, &bytes) != link.link { check.broken = Some(link.generation); }
            before = link.link;
            check.head = crate::helpers::hex(&link.link);
            match link.kind {
                Kind::Start => { check.from.get_or_insert(link.generation); }
                Kind::Commit if link.generation <= source.generation => { contents.insert(link.generation, link.digest); check.generation = link.generation; }
                Kind::Commit => {}
                Kind::Purge => { let mut digest = Sum::default(); digest.add(&link.digest); let sum = removed.entry(link.generation).or_default(); *sum = sum.plus(digest); }
            }
        }
        let from = check.from.unwrap_or(u64::MAX);
        for (generation, digest) in &contents {
            check.commits += 1;
            let whole = present.get(generation).copied().unwrap_or_default().plus(removed.get(generation).copied().unwrap_or_default());
            if whole.bytes() == *digest { check.verified += 1; } else { check.altered.push(*generation); }
        }
        let mut unchained = present.keys().filter(|generation| **generation > from && !contents.contains_key(generation)).copied().collect::<Vec<_>>();
        unchained.sort_unstable();
        check.unchained = unchained;
        check.before = present.keys().filter(|generation| **generation <= from).count() as u64;
        Ok(check)
    }

    /// Keeps a retired log holding the commits after `base` (removes it when empty).
    pub(super) fn archive_wal(&self, log: &Path, base: u64) {
        let empty = fs::metadata(log).map_or(true, |meta| meta.len() == 0);
        if empty { let _ = fs::remove_file(log); return; }
        // Left where it is, it is archived when the store opens next.
        if let Err(error) = fs::rename(log, self.dir.join(format!("w-{base:020}.log"))) { eprintln!("ogd: a log of the history was not archived: {error}: {}", log.display()); }
    }

    /// Keeps a stale log found at open: its first record names its base.
    pub(super) fn archive_stale_wal(&self, log: &Path) {
        match wal::replay(log) { Ok((records, _)) if !records.is_empty() => self.archive_wal(log, records[0].0 - 1), _ => { let _ = fs::remove_file(log); } }
    }

    /// Compresses the archived logs, and the deletes of the commits up to `committed`, still as they were written;
    /// returns how many, and the bytes given back. Each is replaced at once, by the same records: a read going on
    /// finds either. Not while a purge or a release changes them.
    pub(super) fn compress(&self, committed: u64) -> StorageResult<(u64, u64)> {
        let mut done = (0, 0);
        for (file, placed) in self.files()? {
            let path = placed.path();
            if file.rows() || (file.kind == HistKind::Deletes && file.generation > committed) || fs::metadata(path).is_ok_and(|metadata| metadata.len() < PACK_FROM) { continue; }
            let mut start = [0; 4];
            fs::File::open(path).and_then(|mut file| std::io::Read::read_exact(&mut file, &mut start)).map_err(io_error("read history file", path))?;
            if start == wal::ZSTD_MAGIC { continue; }
            let raw = fs::read(path).map_err(io_error("read history file", path))?;
            let written = self.replace_log(path, &raw)?;
            done = (done.0 + 1, done.1 + (raw.len() as u64).saturating_sub(written));
        }
        if done.0 > 0 { self.sync_all()?; }
        Ok(done)
    }

    /// Where files are moved, if anywhere.
    fn away(&self) -> StorageResult<Option<Away>> { self.away.read().map(|away| away.clone()).map_err(|_| poisoned()) }

    /// Writes in `BASE` where files are moved, before the first one is.
    fn set_away(&self, away: Option<Away>) -> StorageResult<()> {
        write_base(&self.dir, if self.journal { JOURNAL } else { BASE }, self.base.load(std::sync::atomic::Ordering::Acquire), away.as_ref())?;
        self.packs.store(true, std::sync::atomic::Ordering::Release);
        *self.away.write().map_err(|_| poisoned())? = away;
        Ok(())
    }

    /// Keeps the history of the store in `store` in the directory `placed`, or brings it back to `hist/` (`None`).
    /// Before anything reads it.
    pub(super) fn place(&self, store: &Path, placed: Option<&Path>) -> StorageResult<()> {
        match (self.away()?, placed) {
            (None, Some(placed)) => self.set_away(Some(Away::adopt(placed, store)?)),
            (Some(away), Some(placed)) if away.dir != placed => self.set_away(Some(away.followed(placed)?)),
            (Some(away), None) => {
                for (_, placed) in self.files()? { if let Placed { here: None, away: Some(path) } = &placed { away::move_file(path, &self.dir)?; } }
                self.set_away(None)?;
                away.leave();
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Clears what a stopped move left: marks without their segment in `hist/`, and copies of what `hist/` still holds.
    fn settle(&self) -> StorageResult<()> {
        let Some(away) = self.away()? else { return Ok(()) };
        let names = |dir: &Path| -> StorageResult<Vec<String>> { Ok(fs::read_dir(dir).map_err(io_error("list history", dir))?.flatten().filter_map(|entry| entry.file_name().into_string().ok()).collect()) };
        let here = names(&self.dir)?.into_iter().collect::<HashSet<_>>();
        for name in &here {
            if name.strip_suffix(".dead").is_some_and(|stem| !["g6", "seg"].iter().any(|extension| here.contains(&format!("{stem}.{extension}")))) { let _ = fs::remove_file(self.dir.join(name)); }
        }
        for name in names(&away.dir)? {
            if parse_name(&name).is_some() && here.contains(&name) { Placed { here: None, away: Some(away.dir.join(&name)) }.remove()?; } else if name.ends_with(".tmp") { let _ = fs::remove_file(away.dir.join(&name)); }
        }
        Ok(())
    }

    /// Moves to the directory of the history the files that no longer change: every archived log, and the segments and
    /// deletes of the commits before `generation` but those the live state still shares (`live`), which take no room
    /// here. Returns how many, their bytes, and whether some are left: it stops after a few seconds, for a purge or a
    /// backup to pass.
    pub(super) fn offload(&self, live: &HashSet<u64>, generation: u64) -> StorageResult<(u64, u64, bool)> {
        let (mut done, started) = ((0, 0, false), std::time::Instant::now());
        let Some(away) = self.away()? else { return Ok(done) };
        for (file, placed) in self.files()? {
            let Some(path) = &placed.here else { continue };
            if file.kind != HistKind::Wal && (file.generation >= generation || (file.rows() && live.contains(&file.number))) { continue; }
            if started.elapsed().as_secs() >= 5 { done.2 = true; break; }
            done = (done.0 + 1, done.1 + away::move_file(path, &away.dir)?, false);
        }
        if done.0 > 0 { sync_dir(&self.dir)?; }
        Ok(done)
    }

    /// Both places of the history file at `path`.
    fn placed(&self, path: &Path) -> StorageResult<Placed> {
        let name = path.file_name().unwrap_or_default();
        Ok(Placed { here: Some(self.dir.join(name)), away: self.away()?.map(|away| away.dir.join(name)) })
    }

    fn sync_all(&self) -> StorageResult<()> { sync_dir(&self.dir)?; self.away()?.map_or(Ok(()), |away| sync_dir(&away.dir)) }

    /// Puts the records `raw` in place of the log at `path`, compressed unless few; returns the bytes written.
    fn replace_log(&self, path: &Path, raw: &[u8]) -> StorageResult<u64> {
        if (raw.len() as u64) < PACK_FROM { return replace(path, raw); }
        if !self.packs.load(std::sync::atomic::Ordering::Acquire) { self.set_away(self.away()?)?; }
        replace(path, &wal::compress(raw)?)
    }

    /// Links segment `number` of `store`, holding the puts of commit `generation`.
    pub(super) fn link_segment(&self, store: &Path, number: u64, generation: u64) -> StorageResult<()> {
        let link = self.dir.join(format!("s-{generation:020}-{number:08}.g6"));
        fs::hard_link(super::segment_path(store, number), &link).map_err(io_error("link history segment", &link))
    }

    /// Writes (synced) the deletes of commit `generation`.
    pub(super) fn write_deletes(&self, generation: u64, entries: &[LogEntry]) -> StorageResult<()> {
        if entries.is_empty() { return Ok(()); }
        let mut log = Wal::open(&self.dir.join(format!("d-{generation:020}.log")), 0)?;
        log.append(generation, entries)
    }

    /// Bytes of the files of `hist/`, without the segments the live state still holds (`live`, their numbers): hard
    /// links, already counted there. Then those of the files moved ([`Self::offload`]).
    pub(super) fn bytes(&self, live: &HashSet<u64>) -> StorageResult<(u64, u64)> {
        let size = |dir: &Path, shared: bool| -> StorageResult<u64> {
            let entries = fs::read_dir(dir).map_err(io_error("list history", dir))?.flatten();
            Ok(entries.filter(|entry| !shared || !entry.file_name().to_str().and_then(parse_name).is_some_and(|file| file.rows() && live.contains(&file.number))).filter_map(|entry| entry.metadata().ok()).filter(fs::Metadata::is_file).map(|metadata| metadata.len()).sum())
        };
        Ok((size(&self.dir, true)?, self.away()?.map_or(0, |away| size(&away.dir, false).unwrap_or(0))))
    }

    /// The files holding versions, wherever they are; an error when the directory they were moved to is not there.
    pub(super) fn files(&self) -> StorageResult<Vec<(HistFile, Placed)>> {
        let away = self.away()?;
        let list = |dir: &Path| -> StorageResult<Vec<(HistFile, std::ffi::OsString)>> {
            let entries = fs::read_dir(dir).map_err(io_error("list history", dir))?.flatten();
            Ok(entries.filter_map(|entry| { let name = entry.file_name(); Some((parse_name(name.to_str()?)?, name)) }).collect())
        };
        // `hist/` first: what moves meanwhile is then listed twice, never missed.
        let mut files = list(&self.dir)?.into_iter().map(|(file, name)| (file, Placed { here: Some(self.dir.join(&name)), away: away.as_ref().map(|away| away.dir.join(&name)) })).collect::<Vec<_>>();
        if let Some(away) = away {
            away.check()?;
            let here = files.iter().filter_map(|(_, placed)| placed.away.clone()).collect::<HashSet<_>>();
            files.extend(list(&away.dir)?.into_iter().map(|(file, name)| (file, away.dir.join(name))).filter(|(_, path)| !here.contains(path)).map(|(file, path)| (file, Placed { here: None, away: Some(path) })));
        }
        Ok(files)
    }

    pub(super) fn sync(&self) -> StorageResult<()> { sync_dir(&self.dir) }

    /// Removes the segment and delete files of `generation`: left by a commit
    /// that failed before its manifest, they must not join the retried one.
    pub(super) fn forget(&self, generation: u64) { self.remove_commits(|found| found == generation); }

    /// Removes the files of commits that never became durable (after `committed`).
    pub(super) fn recover(&self, committed: u64) { self.remove_commits(|found| found > committed); }

    /// Removes the segment and delete files (and their `.dead` marks) of the generations `removed` names.
    fn remove_commits(&self, removed: impl Fn(u64) -> bool) {
        let Ok(entries) = fs::read_dir(&self.dir) else { return };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if matches!(parse_name(name), Some(HistFile { generation, kind: HistKind::Segment | HistKind::Deletes, .. }) if removed(generation)) {
                let _ = fs::remove_file(entry.path());
                let _ = fs::remove_file(entry.path().with_extension("dead"));
            }
        }
    }

    /// The history files and the live log's commits, for a source at `state`.
    pub(super) fn source(&self, state: Arc<State>, live: Vec<(u64, Vec<LogEntry>)>) -> StorageResult<Source> {
        // The past read keeps its own decompressed texts.
        let texts = Arc::default();
        let mut files = Vec::new();
        for (file, placed) in self.files()? {
            let opened = if file.rows() {
                // Rows deleted at the baseline, and rows a purge left out ([`History::purge`]): read before the segment,
                // which leaves `hist/` before them when both move.
                let open = |path: &Path| {
                    let dead_path = path.with_extension("dead");
                    let dead = match fs::read(&dead_path) {
                        Ok(bytes) => Some(bytes),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                        Err(error) => return Err(io_error("read history deleted rows", &dead_path)(error)),
                    };
                    let segment = Segment::open(path, file.number, &texts)?;
                    let dead = dead.map(|bytes| Arc::new(DeadRows::from_bytes(&bytes, segment.rows())));
                    Ok(Some(SegmentPart { segment, dead }))
                };
                let Some(part) = placed.read(open)? else { continue };
                let collection = CollectionId::parse(&part.segment.collection).map_err(|_| StorageError::backend("Glacier corrupt data: history segment collection"))?;
                Opened::Rows { collection, part }
            } else { Opened::Log(placed) };
            files.push((file, opened));
        }
        files.sort_by_key(|(file, _)| (file.first(), file.kind.rank(), file.number));
        let live_first = live.first().map(|record| record.0);
        // Each archived log holds generations below the next file's first one.
        let mut sources = Vec::with_capacity(files.len());
        for index in 0..files.len() {
            let end = files.get(index + 1).map(|(file, _)| file.first()).or(live_first).unwrap_or(u64::MAX);
            let (file, opened) = &files[index];
            sources.push(SourceFile { file: *file, end, opened: opened.clone() });
        }
        let timeline = self.dir.join(TIMELINE);
        Ok(Source { generation: state.generation, state, past: Arc::clone(&self.past), base: self.base.load(std::sync::atomic::Ordering::Acquire), files: sources, live, timeline, journal: self.journal })
    }
}

fn poisoned() -> StorageError { StorageError::backend("Glacier history lock poisoned") }

/// Puts `bytes` in place of the file at `path` (synced, replaced atomically); returns their count.
fn replace(path: &Path, bytes: &[u8]) -> StorageResult<u64> {
    let temporary = path.with_extension("tmp");
    fs::write(&temporary, bytes).and_then(|()| fs::File::open(&temporary)?.sync_all()).and_then(|()| fs::rename(&temporary, path)).map_err(io_error("rewrite history file", path))?;
    Ok(bytes.len() as u64)
}

/// Writes `name` holding `generation`, that logs may be compressed, and where files are moved (synced, replaced atomically).
fn write_base(dir: &Path, name: &str, generation: u64, away: Option<&Away>) -> StorageResult<()> {
    let temporary = dir.join(format!("{name}.tmp"));
    fs::write(&temporary, format!("{generation} {PACKS}{}", away.map_or_else(String::new, |away| format!(" {}", away.words())))).map_err(io_error("write history base", &temporary))?;
    fs::File::open(&temporary).and_then(|file| file.sync_all()).map_err(io_error("sync history base", &temporary))?;
    fs::rename(&temporary, dir.join(name)).map_err(io_error("install history base", dir))?;
    sync_dir(dir)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HistKind { Baseline, Segment, Deletes, Wal }

impl HistKind {
    const fn rank(self) -> u8 { match self { Self::Baseline => 0, Self::Segment => 1, Self::Deletes => 2, Self::Wal => 3 } }
}

/// A history file named after its generation (a log: after its base).
#[derive(Clone, Copy, Debug)]
pub(super) struct HistFile { kind: HistKind, pub(super) generation: u64, pub(super) number: u64 }

impl HistFile {
    /// Whether it is a segment of rows, not a log.
    pub(super) const fn rows(&self) -> bool { matches!(self.kind, HistKind::Baseline | HistKind::Segment) }

    /// Name of the deleted rows kept beside a segment of rows (its own, by another extension).
    fn dead_name(&self) -> String { format!("{}-{:020}-{:08}.dead", if self.kind == HistKind::Baseline { "b" } else { "s" }, self.generation, self.number) }

    /// First generation the file may hold.
    const fn first(&self) -> u64 { match self.kind { HistKind::Wal => self.generation + 1, _ => self.generation } }
}

fn parse_name(name: &str) -> Option<HistFile> {
    let (kind, rest) = name.split_once('-')?;
    let (stem, extension) = rest.rsplit_once('.')?;
    let kind = match (kind, extension) {
        ("b", "g6" | "seg") => HistKind::Baseline,
        ("s", "g6" | "seg") => HistKind::Segment,
        ("d", "log") => HistKind::Deletes,
        ("w", "log") => HistKind::Wal,
        _ => return None,
    };
    let (generation, number) = match stem.split_once('-') {
        Some((generation, number)) => (generation.parse().ok()?, number.parse().ok()?),
        None => (stem.parse().ok()?, 0),
    };
    Some(HistFile { kind, generation, number })
}

#[derive(Clone, Debug)]
enum Opened { Rows { collection: CollectionId, part: SegmentPart }, Log(Placed) }

#[derive(Debug)]
struct SourceFile {
    file: HistFile,
    /// Generations of the file are below this one.
    end: u64,
    opened: Opened,
}

/// History of a Glacier store at one generation.
#[derive(Debug)]
pub(super) struct Source {
    generation: u64,
    state: Arc<State>,
    past: Arc<PastStates>,
    base: u64,
    files: Vec<SourceFile>,
    /// Commits of the live log, up to `generation`.
    live: Vec<(u64, Vec<LogEntry>)>,
    timeline: PathBuf,
    journal: bool,
}

/// What [`History::purge`] removed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HistoryPurge {
    /// Versions (and deletes) no longer kept.
    pub versions: u64,
    /// Files removed whole.
    pub files: u64,
    /// Bytes given back by removed and rewritten files.
    pub bytes: u64,
    /// For each Place that lost versions, the generation from which every state of it is still whole: the latest,
    /// over its documents, of the first event kept after one removed. What `as of` may read when the last versions
    /// are kept ([`crate::storage::history::HistoryBound::From`]).
    pub floors: std::collections::HashMap<String, u64>,
}

/// An event of a document seen by a purge: where it is, and the floor of its Place when its document was read.
struct Seen { generation: u64, file: usize, at: Option<(usize, usize)>, delete: bool, floor: Option<(u32, Rule)> }

/// What the purge keeps of a Place: the events after the one current at `generation` (`erase`: the Place keeps
/// nothing, its rows leave the disk), or the last `Last` versions of each document.
#[derive(Clone, Copy)]
enum Rule { Before { generation: u64, erase: bool }, Last(u64) }

/// The rule of a Place the history keeps whole.
const UNBOUND: Rule = Rule::Before { generation: 0, erase: false };

/// A segment of rows is written again without its purged rows once this share of them is purged (one in four).
const REWRITE_SHARE: u64 = 4;

impl History {
    /// Removes the versions no read of the past needs any more. `floor_of` gives, for the Place of a document
    /// (its `_place`, `None` without one), the time (Unix milliseconds) from which its past is read, `None` to
    /// keep it all: a version is removed once the next event of its document is at or before the last commit of
    /// that time, and a delete once it is the last event left of its document and as old. Every state from the
    /// floor on is rebuilt as before. `source` lists the files at a state whose log is empty (a checkpoint).
    ///
    /// Logs are rewritten without the removed events. A segment of rows (baseline, large commit) goes once every
    /// row is removed, is written again without its removed rows once [`REWRITE_SHARE`] of them are, or as soon
    /// as one belongs to a Place whose floor is `i64::MAX` (nothing of its past is kept: its bytes leave the
    /// disk); below that it keeps the list of its removed rows beside it. A segment written again takes a new
    /// `number` from `next_number`, so the list of the old one never applies to it. Each file is replaced at
    /// once and each removal stands alone: an interrupted purge leaves a valid history, the next one resumes
    /// (stopped between the new segment and the removal of the old one, the rows of both show until then).
    pub(super) fn purge(&self, source: &Source, floor_of: &dyn Fn(Option<&str>) -> Option<Retention>, snapshots_of: &dyn Fn(&str) -> Vec<u64>, next_number: &dyn Fn() -> StorageResult<u64>) -> StorageResult<HistoryPurge> {
        // The past states kept were built from the files a purge rewrites.
        let _clear = Cleared(&self.past);
        // What a purge stopped while writing a segment left.
        for entry in fs::read_dir(&self.dir).map_err(io_error("list history", &self.dir))?.flatten() {
            if entry.file_name().to_str().is_some_and(|name| name.ends_with(".g6.tmp")) { let _ = fs::remove_file(entry.path()); }
        }
        let timeline = source.timeline()?;
        // The rule of each Place met, and its index in `places` and `pins` (the generations of its snapshots).
        let (mut rules, mut places) = (std::collections::HashMap::<Option<String>, (u32, Rule)>::new(), Vec::<Option<String>>::new());
        let pins = std::cell::RefCell::new(Vec::<Vec<u64>>::new());
        // The past of `_activity` and `_commits` is never kept: their rows go as they would from a Place that keeps
        // nothing.
        let mut floor = |collection: &CollectionId, document: &crate::model::Document| {
            let unkept = collection.as_str() == crate::helpers::ACTIVITY_COLLECTION || collection.as_str() == crate::helpers::COMMITS_COLLECTION;
            let scoped = document.get(crate::helpers::PLACE_SCOPE_FIELD).and_then(crate::model::Value::as_str);
            // A document of a system collection outside any Place asks the rule of its collection (`floor_of("_pools")`).
            let system = !unkept && scoped.is_none() && collection.as_str().starts_with('_');
            let place = if unkept || system { Some(collection.as_str()) } else { scoped };
            *rules.entry(place.map(str::to_owned)).or_insert_with(|| {
                let rule = match if unkept { Some(Retention::Since(i64::MAX)) } else { floor_of(place) } {
                    None => UNBOUND,
                    Some(Retention::Since(millis)) => Rule::Before { generation: timeline.entries.iter().take_while(|entry| entry.millis <= millis).last().map_or(0, |entry| entry.generation), erase: millis == i64::MAX },
                    Some(Retention::Versions(count)) => Rule::Last(count),
                };
                places.push((!unkept && !system).then(|| place.map(str::to_owned)).flatten());
                pins.borrow_mut().push(if unkept || system { Vec::new() } else { place.map(snapshots_of).unwrap_or_default() });
                (u32::try_from(places.len() - 1).unwrap_or(u32::MAX), rule)
            })
        };
        // The events of each document after the baseline, in generation order (the order of the files).
        let mut documents = std::collections::HashMap::<(CollectionId, DocumentId), Vec<Seen>>::new();
        for (file, listed) in source.files.iter().enumerate() {
            match &listed.opened {
                Opened::Log(placed) => for (record, (generation, entries)) in wal::replay(placed.path())?.0.iter().enumerate() {
                    for (entry, logged) in entries.iter().enumerate() {
                        let (key, delete, floor) = match logged {
                            LogEntry::Put { collection, id, document, .. } => ((collection.clone(), *id), false, Some(floor(collection, document))),
                            LogEntry::Delete { collection, id } => ((collection.clone(), *id), true, None),
                        };
                        documents.entry(key).or_default().push(Seen { generation: *generation, file, at: Some((record, entry)), delete, floor });
                    }
                },
                Opened::Rows { collection, part } if listed.file.kind == HistKind::Segment => part_rows(part, false, &[], None, &mut |id, _, _| {
                    documents.entry((collection.clone(), id)).or_default().push(Seen { generation: listed.file.generation, file, at: None, delete: false, floor: None });
                    Ok(true)
                })?,
                Opened::Rows { .. } => {}
            }
        }
        let rows_of = |file: usize| match &source.files[file].opened { Opened::Rows { part, .. } => Collection { segments: vec![part.clone()], ..Collection::default() }, Opened::Log(_) => Collection::default() };
        let mut scratch = Scratch::default();
        let (mut entries, mut rows) = (std::collections::HashMap::<usize, HashSet<(usize, usize)>>::new(), std::collections::HashMap::<usize, Vec<DocumentId>>::new());
        // Segments of rows holding a removed row of a Place that keeps nothing.
        let mut erased = HashSet::<usize>::new();
        let mut purged = HistoryPurge::default();
        // By index of its Place, the generation from which its past is whole.
        let mut whole_from = std::collections::HashMap::<u32, u64>::new();
        for ((collection, id), mut events) in documents {
            // The version of the baseline comes first, when the document was there.
            let baseline = source.files.iter().enumerate().find_map(|(file, listed)| match &listed.opened {
                Opened::Rows { collection: target, .. } if listed.file.kind == HistKind::Baseline && *target == collection => rows_of(file).get(&id, &mut scratch).transpose().map(|stored| stored.map(|stored| Seen { generation: source.base, file, at: None, delete: false, floor: Some(floor(&collection, stored.document())) })),
                _ => None,
            }).transpose()?;
            events.splice(0..0, baseline);
            // The versions after each event (a delete is an event, not a version).
            let mut after = vec![0u64; events.len()];
            for index in (0..events.len().saturating_sub(1)).rev() { after[index] = after[index + 1] + u64::from(!events[index + 1].delete); }
            let (mut kept, mut last_floor, mut last_removed) = (false, (u32::MAX, UNBOUND), None);
            for index in 0..events.len() {
                let event = &events[index];
                // A delete follows the Place of the version it removed; a row is read for its Place only when judged.
                let floor = match (event.delete, event.floor, events.get(index + 1)) {
                    (true, ..) => last_floor,
                    (false, Some(floor), _) => floor,
                    (false, None, Some(_)) => rows_of(event.file).get(&id, &mut scratch)?.map_or((u32::MAX, UNBOUND), |stored| floor(&collection, stored.document())),
                    (false, None, None) => (u32::MAX, UNBOUND),
                };
                last_floor = floor;
                let removed = match (floor.1, events.get(index + 1)) {
                    (Rule::Last(count), _) => after[index] >= count,
                    (Rule::Before { generation, .. }, Some(next)) => next.generation <= generation,
                    (Rule::Before { generation, .. }, None) => event.delete && !kept && event.generation <= generation,
                };
                // A snapshot of the Place keeps the event current at its generation.
                let pinned = || pins.borrow().get(floor.0 as usize).is_some_and(|snapshots| snapshots.iter().any(|&snapshot| event.generation <= snapshot && events.get(index + 1).is_none_or(|next| snapshot < next.generation)));
                let removed = removed && !pinned();
                if !removed { kept = true; continue; }
                purged.versions += 1;
                last_removed = Some((index, floor.0));
                match event.at {
                    Some(at) => { entries.entry(event.file).or_default().insert(at); }
                    None => {
                        rows.entry(event.file).or_default().push(id);
                        if matches!(floor.1, Rule::Before { erase: true, .. }) { erased.insert(event.file); }
                    }
                }
            }
            // Before the event after the last one removed, this document's past is no longer whole.
            if let Some((Some(next), place)) = last_removed.map(|(index, place)| (events.get(index + 1), place)) {
                let floor = whole_from.entry(place).or_default();
                *floor = (*floor).max(next.generation);
            }
        }
        purged.floors = whole_from.into_iter().filter_map(|(place, generation)| Some((places.get(place as usize)?.clone()?, generation))).collect();
        let size = |path: &Path| fs::metadata(path).map_or(0, |metadata| metadata.len());
        // What leaves each commit, chained once the files are written ([`chain`]).
        let mut gone = std::collections::BTreeMap::<u64, Sum>::new();
        for (file, removed) in entries {
            let Opened::Log(placed) = &source.files[file].opened else { continue };
            let path = placed.path();
            let mut bytes = Vec::new();
            for (record, (generation, logged)) in wal::replay(path)?.0.into_iter().enumerate() {
                let (left, out): (Vec<_>, Vec<_>) = logged.into_iter().enumerate().partition(|(entry, _)| !removed.contains(&(record, *entry)));
                out.iter().for_each(|(_, logged)| gone.entry(generation).or_default().add(&chain::event(logged)));
                let left = left.into_iter().map(|(_, logged)| logged).collect::<Vec<_>>();
                if !left.is_empty() { bytes.extend(wal::encode_record(generation, &left)?); }
            }
            let before = size(path);
            let left = if bytes.is_empty() { placed.remove()?; purged.files += 1; 0 } else { self.replace_log(path, &bytes)? };
            purged.bytes += before.saturating_sub(left);
        }
        for (file, ids) in rows {
            let Opened::Rows { part, collection } = &source.files[file].opened else { continue };
            let (single, mut dead) = (rows_of(file), part.dead.as_deref().cloned().unwrap_or_else(|| DeadRows::with_rows(part.segment.rows())));
            for id in ids {
                if let Some(stored) = single.get(&id, &mut scratch)? { gone.entry(source.files[file].file.generation).or_default().add(&chain::put(collection, &id, stored.version(), stored.document())); }
                if let Some(super::Location::Segment { row, .. }) = single.locate(super::key(&id), &mut scratch)? { dead.insert(row); }
            }
            let path = part.segment.path().to_owned();
            let (beside, placed) = (path.with_extension("dead"), self.placed(&path)?);
            if dead.count() >= part.segment.rows() {
                purged.bytes += size(&path);
                purged.files += 1;
                placed.remove()?;
            } else if erased.contains(&file) || dead.count() * REWRITE_SHARE >= part.segment.rows() {
                // Written whole and synced under a temporary name, then named, then the old one goes.
                let listed = HistFile { number: next_number()?, ..source.files[file].file };
                let written = self.dir.join(listed.dead_name()).with_extension("g6");
                let temporary = written.with_extension("g6.tmp");
                let mut segment = super::segment::SegmentWriter::create(&temporary, collection.as_str())?;
                part_rows(&SegmentPart { segment: Arc::clone(&part.segment), dead: Some(Arc::new(dead)) }, true, &[], None, &mut |id, version, document| {
                    segment.push(id, version, document.ok_or_else(|| StorageError::backend("Glacier: a history row without its document"))?)?;
                    Ok(true)
                })?;
                segment.finish()?;
                fs::File::open(&temporary).and_then(|file| file.sync_all()).and_then(|()| fs::rename(&temporary, &written)).map_err(io_error("write history segment", &written))?;
                sync_dir(&self.dir)?;
                purged.bytes += size(&path).saturating_sub(size(&written));
                placed.remove()?;
            } else { replace(&beside, &dead.to_bytes())?; }
        }
        self.sync_all()?;
        if let Some(chain) = &self.chain { gone.iter().for_each(|(generation, sum)| chain.append(Kind::Purge, *generation, &sum.bytes(), &[])); }
        Ok(purged)
    }
}

/// The digests of the rows of a history segment (puts), added to `sum`.
fn rows_content(collection: &CollectionId, part: &SegmentPart, sum: &mut Sum) -> StorageResult<()> {
    part_rows(part, true, &[], None, &mut |id, version, document| {
        sum.add(&chain::put(collection, &id, version, &*document.ok_or_else(|| StorageError::backend("Glacier: a history row without its document"))?));
        Ok(true)
    })
}

/// What [`History::verify`] found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChainCheck {
    /// The generation after which the chain covers the commits (`None`: no chain).
    pub from: Option<u64>,
    /// The last commit chained, and the last link (hex).
    pub generation: u64,
    pub head: String,
    /// Commits chained, and those whose content is whole (what is left plus what purges removed).
    pub commits: u64,
    pub verified: u64,
    /// Commits whose content changed: an event added, changed or removed other than by a purge.
    pub altered: Vec<u64>,
    /// Generations with events but no link: a commit added behind the store's back, or one whose link a crash lost
    /// (written right after the commit, without sync, as its time).
    pub unchained: Vec<u64>,
    /// The first link that does not follow from those before (the chain or a commit's time or author was edited).
    pub broken: Option<u64>,
    /// Commits before the chain started, not verified.
    pub before: u64,
}

/// The event of commit `generation` a log entry tells, and its collection.
fn log_event(generation: u64, entry: &LogEntry) -> (&CollectionId, HistoryEvent) {
    match entry {
        LogEntry::Put { collection, id, version, document } => (collection, HistoryEvent { generation, op: HistoryOp::Put, id: *id, version: *version, document: Some(Arc::clone(document)) }),
        LogEntry::Delete { collection, id } => (collection, HistoryEvent { generation, op: HistoryOp::Delete, id: *id, version: DocumentVersion::NONE, document: None }),
    }
}

/// The events of `collection` among `entries`; a put a scoped replay left out ([`wal::skipped`]) comes without its
/// document.
fn log_events(generation: u64, entries: &[LogEntry], collection: &CollectionId, ids: Option<&HashSet<DocumentId>>, visitor: &mut dyn FnMut(HistoryEvent) -> StorageResult<bool>) -> StorageResult<bool> {
    let skipped = wal::skipped();
    for entry in entries {
        let (target, mut event) = log_event(generation, entry);
        if target != collection { continue; }
        event.document = event.document.filter(|document| !Arc::ptr_eq(document, &skipped));
        if ids.is_some_and(|ids| !ids.contains(&event.id)) { continue; }
        if !visitor(event)? { return Ok(false); }
    }
    Ok(true)
}

impl Source {
    /// `collection` as it was at `generation`, read like a live one: its live segments without the rows of the
    /// documents an event touched since, the history segments with only the versions these documents had then,
    /// and the versions held by logs as its delta. Rows are matched by identifier, one pass over each segment
    /// holding some, and kept or left out by bitmap: no document is decoded. `None` when no event touched it since.
    pub(super) fn collection_at(&self, collection: &CollectionId, generation: u64) -> StorageResult<Option<Collection>> {
        let mut touched = Vec::new();
        self.events(collection, generation, self.generation, None, false, &mut |event| { touched.push(super::key(&event.id)); Ok(true) })?;
        if touched.is_empty() { return Ok(None); }
        touched.sort_unstable();
        touched.dedup();
        // The version of each touched document then: the last event up to `generation`, files in generation order.
        let mut then = vec![None; touched.len()];
        let logged = |entries: &[LogEntry], then: &mut [Option<Then>]| for entry in entries {
            let (target, id, version) = match entry {
                LogEntry::Put { collection: target, id, version, document } => (target, id, Some(Then::Logged(DeltaRow { version: version.get(), document: Arc::clone(document) }))),
                LogEntry::Delete { collection: target, id } => (target, id, None),
            };
            if target == collection { if let Ok(at) = touched.binary_search(&super::key(id)) { then[at] = version; } }
        };
        for (file, source) in self.files.iter().enumerate() {
            if source.file.first() > generation { break; }
            match &source.opened {
                Opened::Rows { collection: target, part } if target == collection && source.file.generation <= generation => part.segment.rows_among(&touched, &mut |row, at| {
                    if !part.dead.as_ref().is_some_and(|dead| dead.contains(row)) { then[at] = Some(Then::Row(file, row)); }
                })?,
                Opened::Rows { .. } => {}
                Opened::Log(placed) => for (_, entries) in placed.read(|path| wal::replay_collection(path, collection, &[], None))?.into_iter().filter(|(logged, _)| *logged <= generation) { logged(&entries, &mut then); },
            }
        }
        self.live.iter().filter(|(logged, _)| *logged <= generation).for_each(|(_, entries)| logged(entries, &mut then));
        let mut segments = Vec::new();
        let mut delta = std::collections::BTreeMap::new();
        if let Some(current) = self.state.collections.get(collection) {
            for part in &current.segments {
                let mut dead = part.dead.as_deref().cloned().unwrap_or_else(|| DeadRows::with_rows(part.segment.rows()));
                part.segment.rows_among(&touched, &mut |row, _| { dead.insert(row); })?;
                segments.push(SegmentPart { segment: Arc::clone(&part.segment), dead: Some(Arc::new(dead)) });
            }
            delta.extend(current.delta.iter().filter(|(key, _)| touched.binary_search(key).is_err()).map(|(key, row)| (*key, row.clone())));
        }
        let mut kept = std::collections::BTreeMap::<usize, DeadRows>::new();
        for (key, version) in touched.iter().zip(then) {
            match version {
                Some(Then::Row(file, row)) => { kept.entry(file).or_insert_with(|| DeadRows::with_rows(self.part(file).segment.rows())).insert(row); }
                Some(Then::Logged(row)) => { delta.insert(*key, row); }
                None => {}
            }
        }
        segments.extend(kept.into_iter().map(|(file, kept)| { let part = self.part(file); SegmentPart { segment: Arc::clone(&part.segment), dead: Some(Arc::new(kept.others(part.segment.rows()))) } }));
        let live = segments.iter().map(SegmentPart::live).sum::<u64>() + delta.len() as u64;
        let mut at = Collection { segments, delta: delta.into(), live, changed: generation, ..Collection::default() };
        at.refresh_overlap();
        Ok(Some(at))
    }

    fn part(&self, file: usize) -> &SegmentPart {
        match &self.files[file].opened { Opened::Rows { part, .. } => part, Opened::Log(_) => unreachable!("a row of a history segment") }
    }
}

/// Past states built for `as of` reads ([`Source::collection_at`]), kept across queries: reads at one date build
/// it once. A state is keyed by its collection, its generation and the last commit that changed the collection: a
/// commit elsewhere leaves it valid, one to the collection makes another key. A purge clears them all.
#[derive(Debug, Default)]
pub(super) struct PastStates(std::sync::Mutex<std::collections::VecDeque<(PastKey, Option<Arc<Collection>>, usize)>>);

type PastKey = (CollectionId, u64, u64);

/// States kept, and the bytes they may hold (bitmaps of rows, versions from logs).
const PAST_STATES: usize = 8;
const PAST_BYTES: usize = 256 << 20;

impl PastStates {
    fn get(&self, key: &PastKey) -> Option<Option<Arc<Collection>>> {
        let mut states = crate::helpers::lock_unpoisoned(&self.0);
        let at = states.iter().position(|(kept, ..)| kept == key)?;
        let state = states.remove(at)?;
        let found = state.1.clone();
        states.push_front(state);
        Some(found)
    }

    fn put(&self, key: PastKey, at: Option<Arc<Collection>>) {
        // Each segment part keeps a bitmap of its rows; a version from a log is counted at a typical document.
        let bytes = at.as_ref().map_or(0, |at| at.segments.iter().map(|part| part.segment.rows().div_ceil(8) as usize).sum::<usize>() + at.delta.len() * 512);
        if bytes > PAST_BYTES { return; }
        let mut states = crate::helpers::lock_unpoisoned(&self.0);
        states.push_front((key, at, bytes));
        while states.len() > PAST_STATES || states.iter().map(|state| state.2).sum::<usize>() > PAST_BYTES { states.pop_back(); }
    }

    fn clear(&self) { crate::helpers::lock_unpoisoned(&self.0).clear(); }
}

/// Clears the past states when dropped, whatever ends a purge.
struct Cleared<'a>(&'a PastStates);

impl Drop for Cleared<'_> {
    fn drop(&mut self) { self.0.clear(); }
}

/// Where the version of a document at a past generation is.
#[derive(Clone)]
enum Then {
    /// A row of a history segment (file, row).
    Row(usize, u64),
    Logged(DeltaRow),
}

impl HistorySource for Source {
    fn generation(&self) -> u64 { self.generation }

    fn floor(&self) -> u64 { self.base }

    fn keeps_baseline(&self) -> bool { !self.journal }

    fn collections(&self) -> StorageResult<Vec<CollectionId>> {
        let mut names = std::collections::BTreeSet::new();
        let add = |names: &mut std::collections::BTreeSet<CollectionId>, entries: &[LogEntry]| for entry in entries {
            let (LogEntry::Put { collection, .. } | LogEntry::Delete { collection, .. }) = entry;
            if !names.contains(collection) { names.insert(collection.clone()); }
        };
        for source in &self.files {
            match &source.opened {
                Opened::Rows { collection, .. } => { names.insert(collection.clone()); }
                Opened::Log(placed) => placed.read(wal::replay)?.0.iter().for_each(|(_, entries)| add(&mut names, entries)),
            }
        }
        self.live.iter().for_each(|(_, entries)| add(&mut names, entries));
        Ok(names.into_iter().collect())
    }

    fn events(&self, collection: &CollectionId, after: u64, upto: u64, ids: Option<&HashSet<DocumentId>>, documents: bool, visitor: &mut dyn FnMut(HistoryEvent) -> StorageResult<bool>) -> StorageResult<()> {
        self.scoped_events(collection, after, upto, ids, documents, &[], None, visitor)
    }

    fn scoped_events(&self, collection: &CollectionId, after: u64, upto: u64, ids: Option<&HashSet<DocumentId>>, documents: bool, scope: &[(String, String)], fields: Option<&[String]>, visitor: &mut dyn FnMut(HistoryEvent) -> StorageResult<bool>) -> StorageResult<()> {
        // The fields a document keeps include those of the scope, which the plan's scope filter reads again.
        let fields = fields.map(|fields| fields.iter().cloned().chain(scope.iter().map(|(field, _)| field.clone())).collect::<Vec<_>>());
        let fields = fields.as_deref();
        let upto = upto.min(self.generation);
        for source in &self.files {
            if source.file.first() > upto { break; }
            if source.end <= after + 1 && source.file.kind == HistKind::Wal { continue; }
            match &source.opened {
                Opened::Rows { collection: target, part } => {
                    let generation = source.file.generation;
                    if target != collection || generation <= after { continue; }
                    let op = if source.file.kind == HistKind::Baseline { HistoryOp::Baseline } else { HistoryOp::Put };
                    match ids {
                        Some(ids) => {
                            let single = Collection { segments: vec![part.clone()], ..Collection::default() };
                            let mut sorted = ids.iter().copied().collect::<Vec<_>>();
                            sorted.sort();
                            let mut scratch = Scratch::default();
                            for id in sorted {
                                if let Some(stored) = single.get(&id, &mut scratch)? {
                                    let event = HistoryEvent { generation, op, id, version: stored.version(), document: Some(stored.shared_document()) };
                                    if !visitor(event)? { return Ok(()); }
                                }
                            }
                        }
                        None => {
                            let mut more = true;
                            part_rows(part, documents, scope, fields, &mut |id, version, document| {
                                more = visitor(HistoryEvent { generation, op, id, version, document })?;
                                Ok(more)
                            })?;
                            if !more { return Ok(()); }
                        }
                    }
                }
                Opened::Log(placed) => {
                    for (generation, entries) in placed.read(|path| wal::replay_collection(path, collection, scope, fields))? {
                        if generation <= after || generation > upto { continue; }
                        if !log_events(generation, &entries, collection, ids, visitor)? { return Ok(()); }
                    }
                }
            }
        }
        for (generation, entries) in &self.live {
            if *generation <= after || *generation > upto { continue; }
            if !log_events(*generation, entries, collection, ids, visitor)? { return Ok(()); }
        }
        Ok(())
    }

    fn every_event(&self, after: u64, upto: u64, fields: &[String], rows: &dyn Fn(&CollectionId, u64) -> bool, visitor: &mut dyn FnMut(&CollectionId, HistoryEvent) -> StorageResult<()>) -> StorageResult<()> {
        let upto = upto.min(self.generation);
        let log = |records: &[(u64, Vec<LogEntry>)], visitor: &mut dyn FnMut(&CollectionId, HistoryEvent) -> StorageResult<()>| records.iter().filter(|(generation, _)| *generation > after && *generation <= upto).try_for_each(|(generation, entries)| {
            entries.iter().try_for_each(|entry| { let (collection, event) = log_event(*generation, entry); visitor(collection, event) })
        });
        for source in self.files.iter().take_while(|source| source.file.first() <= upto) {
            let generation = source.file.generation;
            match &source.opened {
                Opened::Rows { collection, .. } if generation <= after || !rows(collection, generation) => {}
                Opened::Rows { collection, part } => {
                    let op = if source.file.kind == HistKind::Baseline { HistoryOp::Baseline } else { HistoryOp::Put };
                    part_rows(part, !fields.is_empty(), &[], Some(fields), &mut |id, version, document| visitor(collection, HistoryEvent { generation, op, id, version, document }).map(|()| true))?;
                }
                Opened::Log(_) if source.end <= after + 1 && source.file.kind == HistKind::Wal => {}
                Opened::Log(placed) => log(&placed.read(|path| wal::replay_fields(path, fields))?, visitor)?,
            }
        }
        log(&self.live, visitor)
    }

    fn read_at(&self, collection: &CollectionId, generation: u64) -> StorageResult<Option<Option<Arc<dyn StorageRead + Send + Sync>>>> {
        let key = (collection.clone(), generation, self.state.collections.get(collection).map_or(0, |current| current.changed));
        let at = match self.past.get(&key) {
            Some(at) => at,
            None => { let at = self.collection_at(collection, generation)?.map(Arc::new); self.past.put(key, at.clone()); at }
        };
        let Some(at) = at else { return Ok(Some(None)) };
        let state = State { generation, collections: std::iter::once((collection.clone(), at)).collect() };
        Ok(Some(Some(Arc::new(super::read::Snapshot::new(Arc::new(state))))))
    }

    fn timeline(&self) -> StorageResult<Timeline> { let timeline = TimelineFile::read(&self.timeline)?; Ok(timeline) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] fn past_states_keep_the_last_used_within_their_count() { let states = PastStates::default(); let key = |generation| (CollectionId::parse("c").unwrap(), generation, 1); for generation in 0..=PAST_STATES as u64 { states.put(key(generation), None); } assert!(states.get(&key(0)).is_none()); assert!(matches!(states.get(&key(1)), Some(None))); states.put(key(99), None); assert!(states.get(&key(1)).is_some() && states.get(&key(2)).is_none()); states.clear(); assert!(states.get(&key(1)).is_none()); }

    #[test] fn history_file_names_parse() { let wal = parse_name("w-00000000000000000007.log").unwrap(); assert_eq!((wal.kind, wal.generation, wal.first()), (HistKind::Wal, 7, 8)); let segment = parse_name("s-00000000000000000009-00000012.seg").unwrap(); assert_eq!((segment.kind, segment.generation, segment.number), (HistKind::Segment, 9, 12)); assert_eq!(parse_name("b-00000000000000000003-00000001.g6").unwrap().kind, HistKind::Baseline); assert!(parse_name("b-00000000000000000003-00000001.dead").is_none()); assert!(parse_name("TIMELINE").is_none()); }
}
