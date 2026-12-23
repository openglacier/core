#![cfg_attr(rustfmt, rustfmt_skip)]
//! Write-ahead log of the commits not yet folded into segments.
//!
//! ```text
//! record = payload_len u32 | checksum u64 | payload
//! payload = generation u64 | count var | entry*
//! entry   = op u8 | collection bytes | id [16] | version var | document (put only)
//! ```
//! A torn or corrupt tail record ends the replay; the file is cut there.
//! Records are only ever appended, so a crash can tear the last one alone: a
//! bad record followed by a valid later one is corruption, and the store
//! refuses to open rather than cut the valid commits behind it
//! ([`replay_store_log`]).
//!
//! A log kept by the history ([`super::history`]) is compressed whole by zstd once archived ([`compress`]): a zstd
//! frame, told by its first bytes, which no record starts with (they would be its length, 4 GB). It reads as before.

use std::{ fs::{File, OpenOptions}, io::Write, path::{Path, PathBuf}, sync::Arc };

use super::{
    encoding::ZSTD_LEVEL,
    codec::{checksum, corrupt, decode_document, encode_document, put_bytes, put_u32, put_u64, put_u8, put_var, decode_document_fields, document_holds, skip_document, Reader},
    segment::io_error,
};
use crate::{model::{Document, Value}, storage::{CollectionId, DocumentId, DocumentVersion, KeyUsage, StorageResult}};

const OP_PUT: u8 = 0;
const OP_DELETE: u8 = 1;
const HEADER_BYTES: usize = 12;
/// First bytes of a zstd frame.
pub(super) const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// One logged mutation.
#[derive(Clone, Debug)]
pub(super) enum LogEntry {
    Put { collection: CollectionId, id: DocumentId, version: DocumentVersion, document: Arc<Document> },
    Delete { collection: CollectionId, id: DocumentId },
}

#[must_use]
pub(super) fn wal_path(dir: &Path, sequence: u64) -> PathBuf { dir.join(wal_file_name(sequence)) }

#[must_use]
pub(super) fn wal_file_name(sequence: u64) -> String { format!("wal-{sequence:08}.log") }

/// The log file. Commits encode their records ([`Wal::record`]); the store writes and syncs those of several
/// commits at once ([`super::GlacierBackend::sync_log`]).
#[derive(Debug)]
pub(super) struct Wal { path: PathBuf, file: Arc<File>, bytes: u64 }

impl Wal {
    pub(super) fn open(path: &Path, valid_len: u64) -> StorageResult<Self> {
        let file = OpenOptions::new().create(true).read(true).write(true).truncate(false).open(path).map_err(io_error("open wal", path))?;
        file.set_len(valid_len).map_err(io_error("truncate wal", path))?;
        let mut wal = Self { path: path.to_owned(), file: Arc::new(file), bytes: valid_len };
        wal.seek_end()?;
        Ok(wal)
    }

    fn seek_end(&mut self) -> StorageResult<()> {
        use std::io::Seek;
        (&*self.file).seek(std::io::SeekFrom::Start(self.bytes)).map_err(io_error("seek wal", &self.path))?;
        Ok(())
    }

    #[must_use]
    pub(super) const fn bytes(&self) -> u64 { self.bytes }

    /// The log file, to sync it without the writer lock.
    #[must_use]
    pub(super) fn file(&self) -> Arc<File> { Arc::clone(&self.file) }


    /// Writes and syncs the record of a commit at once (a log no commit waits on).
    pub(super) fn append(&mut self, generation: u64, entries: &[LogEntry]) -> StorageResult<()> {
        let (before, record) = (self.bytes, self.record(generation, entries)?);
        if let Err(error) = (&*self.file).write_all(&record).and_then(|()| self.file.sync_data()) {
            // Drop the partial record so the log stays a valid prefix.
            self.bytes = before;
            let _ = self.file.set_len(self.bytes);
            let _ = self.seek_end();
            return Err(io_error("append wal", &self.path)(error));
        }
        Ok(())
    }

    /// The record of a commit, counted in [`Self::bytes`]: the caller hands it to the store's pending writes.
    pub(super) fn record(&mut self, generation: u64, entries: &[LogEntry]) -> StorageResult<Vec<u8>> {
        let record = encode_record(generation, entries)?;
        self.bytes += record.len() as u64;
        Ok(record)
    }
}

/// The record of one commit, as a log holds it.
pub(super) fn encode_record(generation: u64, entries: &[LogEntry]) -> StorageResult<Vec<u8>> {
    {
        let mut payload = Vec::with_capacity(64 + entries.len() * 128);
        put_u64(&mut payload, generation);
        put_var(&mut payload, entries.len() as u64);
        for entry in entries {
            match entry {
                LogEntry::Put { collection, id, version, document } => {
                    put_u8(&mut payload, OP_PUT);
                    put_bytes(&mut payload, collection.as_str().as_bytes());
                    payload.extend_from_slice(id.as_bytes());
                    put_var(&mut payload, version.get());
                    encode_document(&mut payload, document);
                }
                LogEntry::Delete { collection, id } => {
                    put_u8(&mut payload, OP_DELETE);
                    put_bytes(&mut payload, collection.as_str().as_bytes());
                    payload.extend_from_slice(id.as_bytes());
                    put_var(&mut payload, 0);
                }
            }
        }
        let mut record = Vec::with_capacity(HEADER_BYTES + payload.len());
        put_u32(&mut record, u32::try_from(payload.len()).map_err(|_| corrupt("wal record too large"))?);
        put_u64(&mut record, checksum(&payload));
        record.extend_from_slice(&payload);
        Ok(record)
    }
}

/// The records `raw` of a log as one zstd frame with its checksum, read back before it is returned: it replaces the
/// only copy of a past.
pub(super) fn compress(raw: &[u8]) -> StorageResult<Vec<u8>> {
    let failed = |error| io_error("compress log", Path::new("hist"))(error);
    let mut compressor = zstd::bulk::Compressor::new(ZSTD_LEVEL).map_err(failed)?;
    compressor.include_checksum(true).map_err(failed)?;
    let packed = compressor.compress(raw).map_err(failed)?;
    if zstd::bulk::decompress(&packed, raw.len()).map_err(failed)? != raw { return Err(corrupt("compressed log")); }
    Ok(packed)
}

/// The records of a log, decompressed when they are, and the bytes of its file.
fn read_log(path: &Path) -> StorageResult<(Vec<u8>, u64)> {
    let bytes = std::fs::read(path).map_err(io_error("read wal", path))?;
    let stored = bytes.len() as u64;
    Ok((if bytes.starts_with(&ZSTD_MAGIC) { zstd::decode_all(&bytes[..]).map_err(io_error("decompress log", path))? } else { bytes }, stored))
}

/// Reads every complete record; returns them with the valid byte length.
pub(super) fn replay(path: &Path) -> StorageResult<(Vec<(u64, Vec<LogEntry>)>, u64)> { replay_only(path, None) }

/// The records of an archived log holding entries of `collection`, with those entries only: the others are
/// skipped without decoding their documents (a read of the past of one collection, [`super::history`]), and so are
/// its puts whose document does not hold each top-level field of `scope` as that text (a Place read), which come
/// with [`skipped`] in place of theirs: they keep the positions of their record.
/// With `fields`, the documents kept hold only these top-level fields (the others read past undecoded).
pub(super) fn replay_collection(path: &Path, collection: &CollectionId, scope: &[(String, String)], fields: Option<&[String]>) -> StorageResult<Vec<(u64, Vec<LogEntry>)>> {
    Ok(replay_only(path, Some(Only { collection: Some(collection), scope, fields }))?.0.into_iter().filter(|(_, entries)| !entries.is_empty()).collect())
}

/// The records of an archived log, the documents holding only the top-level `fields`.
pub(super) fn replay_fields(path: &Path, fields: &[String]) -> StorageResult<Vec<(u64, Vec<LogEntry>)>> { Ok(replay_only(path, Some(Only { collection: None, scope: &[], fields: Some(fields) }))?.0) }

/// What a replay keeps: see [`replay_collection`] (`None`: of every collection) and [`replay_fields`].
#[derive(Clone, Copy)]
struct Only<'a> { collection: Option<&'a CollectionId>, scope: &'a [(String, String)], fields: Option<&'a [String]> }

/// The document a scoped replay gives a put of another Place: one shared empty document, told by its address.
pub(super) fn skipped() -> Arc<Document> {
    static SKIPPED: std::sync::OnceLock<Arc<Document>> = std::sync::OnceLock::new();
    Arc::clone(SKIPPED.get_or_init(|| Arc::new(Document::new())))
}

fn replay_only(path: &Path, only: Option<Only<'_>>) -> StorageResult<(Vec<(u64, Vec<LogEntry>)>, u64)> {
    let mut records = Vec::new();
    let (bytes, _) = read_log(path)?;
    let valid = read_records(&bytes, |payload| decode_record(payload, only).map(|record| records.push(record)))?;
    Ok((records, valid))
}

/// Bytes of a log per text of the top-level field `key` of the documents put, read without decoding them; under ""
/// what names none: the other documents, the deletes and the framing. They add up to the file: those of a compressed
/// one are shared as in its records.
pub(super) fn usage(path: &Path, key: &str) -> StorageResult<KeyUsage> {
    let (mut usage, fields) = (KeyUsage::new(), [key.to_owned()]);
    let (bytes, stored) = read_log(path)?;
    read_records(&bytes, |payload| {
        let mut reader = Reader::new(payload);
        reader.u64()?;
        for _ in 0..reader.len()? {
            let before = reader.remaining();
            let op = reader.u8()?;
            reader.bytes()?;
            reader.take(16)?;
            reader.var()?;
            if op != OP_PUT { continue; }
            let document = decode_document_fields(&mut reader, &fields)?;
            let Some(name) = document.get(key).and_then(Value::as_str) else { continue };
            let bytes = (before - reader.remaining()) as u64;
            match usage.get_mut(name) { Some(total) => *total += bytes, None => { usage.insert(name.to_owned(), bytes); } }
        }
        Ok(())
    })?;
    for total in usage.values_mut() { *total = (u128::from(*total) * u128::from(stored) / bytes.len().max(1) as u128) as u64; }
    let rest = stored.saturating_sub(usage.values().sum());
    *usage.entry(String::new()).or_default() += rest;
    Ok(usage)
}

/// Hands `visit` the payload of each complete record, up to the first one it cannot read; returns the valid length.
fn read_records(bytes: &[u8], mut visit: impl FnMut(&[u8]) -> StorageResult<()>) -> StorageResult<u64> {
    let mut at = 0usize;
    while bytes.len() - at >= HEADER_BYTES {
        let mut header = Reader::new(&bytes[at..at + HEADER_BYTES]);
        let len = header.u32()? as usize;
        let expected = header.u64()?;
        let Some(payload) = bytes.get(at + HEADER_BYTES..at + HEADER_BYTES + len) else { break };
        if checksum(payload) != expected { break; }
        if visit(payload).is_err() { break; }
        at += HEADER_BYTES + len;
    }
    Ok(at as u64)
}

/// [`replay`] for the log a store opens on (commits after `base`): a bad
/// record with a valid later record behind it is an error, not a torn tail.
pub(super) fn replay_store_log(path: &Path, base: u64) -> StorageResult<(Vec<(u64, Vec<LogEntry>)>, u64)> {
    if !path.exists() { return Ok((Vec::new(), 0)); }
    let (records, valid) = replay(path)?;
    if std::fs::metadata(path).map_or(true, |metadata| metadata.len() <= valid) { return Ok((records, valid)); }
    let bytes = std::fs::read(path).map_err(io_error("read wal", path))?;
    let after = records.last().map_or(base, |record| record.0);
    if let Some((offset, generation)) = later_record(&bytes, valid as usize + 1, after) {
        return Err(corrupt(&format!(
            "wal {} is corrupt at byte {valid}: commit {generation} at byte {offset} is intact behind it (move the log aside to open the store without the commits after {after})",
            path.display()
        )));
    }
    Ok((records, valid))
}

/// The first complete, valid record at or after `from` whose generation
/// follows `after` (within what the log can hold), with its offset.
fn later_record(bytes: &[u8], from: usize, after: u64) -> Option<(usize, u64)> {
    let most = after.saturating_add(1 + (bytes.len() / HEADER_BYTES) as u64);
    for at in from..bytes.len().saturating_sub(HEADER_BYTES + 8) + 1 {
        let len = u32::from_le_bytes(bytes[at..at + 4].try_into().ok()?) as usize;
        let Some(payload) = bytes.get(at + HEADER_BYTES..(at + HEADER_BYTES).checked_add(len)?) else { continue };
        if payload.len() < 8 { continue; }
        let generation = u64::from_le_bytes(payload[..8].try_into().ok()?);
        if generation <= after || generation > most { continue; }
        let expected = u64::from_le_bytes(bytes[at + 4..at + HEADER_BYTES].try_into().ok()?);
        if checksum(payload) == expected && decode_record(payload, None).is_ok() { return Some((at, generation)); }
    }
    None
}

/// One record; with `only`, the entries of that collection alone (and its puts within the scope), the others read
/// past undecoded.
fn decode_record(payload: &[u8], only: Option<Only<'_>>) -> StorageResult<(u64, Vec<LogEntry>)> {
    let mut reader = Reader::new(payload);
    let generation = reader.u64()?;
    let count = reader.len()?;
    let mut entries = Vec::with_capacity(if only.is_some() { 0 } else { count.min(payload.len()) });
    for _ in 0..count {
        let op = reader.u8()?;
        let name = reader.bytes()?;
        if let Some(Only { collection, scope, .. }) = only {
            let other = collection.is_some_and(|collection| collection.as_str().as_bytes() != name);
            if other || (op == OP_PUT && !scope.is_empty()) {
                let mut at = reader;
                at.take(16)?;
                at.var()?;
                if other || !document_holds(at, scope)? {
                    let mut entry = Reader::new(&[]);
                    std::mem::swap(&mut entry, &mut reader);
                    let id = DocumentId::from_bytes(entry.take(16)?.try_into().map_err(|_| corrupt("wal id"))?);
                    let version = DocumentVersion::new(entry.var()?);
                    reader = entry;
                    match op { OP_PUT => skip_document(&mut reader)?, OP_DELETE => {} _ => return Err(corrupt("wal op")) }
                    if let Some(collection) = collection.filter(|_| !other) {
                        entries.push(LogEntry::Put { collection: collection.clone(), id, version, document: skipped() });
                    }
                    continue;
                }
            }
        }
        let collection = CollectionId::parse(std::str::from_utf8(name).map_err(|_| corrupt("wal collection"))?).map_err(|_| corrupt("wal collection"))?;
        let id = DocumentId::from_bytes(reader.take(16)?.try_into().map_err(|_| corrupt("wal id"))?);
        let version = DocumentVersion::new(reader.var()?);
        entries.push(match op {
            OP_PUT => LogEntry::Put { collection, id, version, document: Arc::new(match only.and_then(|only| only.fields) {
                Some(fields) => decode_document_fields(&mut reader, fields)?,
                None => decode_document(&mut reader)?,
            }) },
            OP_DELETE => LogEntry::Delete { collection, id },
            _ => return Err(corrupt("wal op")),
        });
    }
    if reader.remaining() != 0 { return Err(corrupt("wal record trailing bytes")); }
    Ok((generation, entries))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Value;

    #[test] fn wal_replays_complete_records_and_cuts_a_torn_tail() { let dir = std::env::temp_dir().join(format!("og-g6-wal-{}", std::process::id())); let _ = std::fs::remove_dir_all(&dir); std::fs::create_dir_all(&dir).unwrap(); let path = wal_path(&dir, 1); let collection = CollectionId::parse("users").unwrap(); let mut document = Document::new(); document.insert("name", Value::string("Ada")); let mut wal = Wal::open(&path, 0).unwrap(); wal.append(1, &[LogEntry::Put { collection: collection.clone(), id: DocumentId::synthetic(1, 1), version: DocumentVersion::INITIAL, document: Arc::new(document) }]).unwrap(); wal.append(2, &[LogEntry::Delete { collection, id: DocumentId::synthetic(1, 1) }]).unwrap(); let full = wal.bytes(); drop(wal); let mut file = OpenOptions::new().append(true).open(&path).unwrap(); file.write_all(&[9, 0, 0, 0, 1, 2]).unwrap(); drop(file); let (records, valid) = replay(&path).unwrap(); assert_eq!(valid, full); assert_eq!(records.iter().map(|record| record.0).collect::<Vec<_>>(), vec![1, 2]); assert!(matches!(&records[0].1[0], LogEntry::Put { document, .. } if document.get("name") == Some(&Value::string("Ada")))); std::fs::remove_dir_all(&dir).unwrap(); }
}

#[cfg(test)]
mod filtered_tests {
    use super::*;
    use crate::Value;

    /// The entries of one collection, the others read past undecoded: nested objects, arrays, numbers, floats, deletes.
    #[test] fn a_collection_replay_keeps_its_entries_and_steps_over_the_others() { let dir = std::env::temp_dir().join(format!("og-g6-wal-only-{}", std::process::id())); let _ = std::fs::remove_dir_all(&dir); std::fs::create_dir_all(&dir).unwrap(); let path = wal_path(&dir, 1); let (users, other) = (CollectionId::parse("users").unwrap(), CollectionId::parse("users_archive").unwrap()); let mut nested = Document::new(); nested.insert("deep", Value::array([Value::object(Document::from_fields([("f", Value::float(1.5).unwrap())])), Value::signed(-4), Value::string("x"), Value::Null])); nested.insert("at", Value::Timestamp(7)); let put = |collection: &CollectionId, n: u64, document: Document| LogEntry::Put { collection: collection.clone(), id: DocumentId::synthetic(1, n), version: DocumentVersion::INITIAL, document: Arc::new(document) }; let mut wal = Wal::open(&path, 0).unwrap(); wal.append(1, &[put(&other, 1, nested.clone()), put(&users, 2, Document::from_fields([("name", Value::string("Ada"))])), LogEntry::Delete { collection: other.clone(), id: DocumentId::synthetic(1, 1) }]).unwrap(); wal.append(2, &[put(&other, 3, nested.clone())]).unwrap(); wal.append(3, &[LogEntry::Delete { collection: users.clone(), id: DocumentId::synthetic(1, 2) }, put(&other, 4, nested)]).unwrap(); drop(wal); let only = replay_collection(&path, &users, &[], None).unwrap(); assert_eq!(only.iter().map(|(generation, entries)| (*generation, entries.len())).collect::<Vec<_>>(), [(1, 1), (3, 1)], "generation 2 holds none of users"); assert!(matches!(&only[0].1[0], LogEntry::Put { document, .. } if document.get("name") == Some(&Value::string("Ada")))); assert!(matches!(&only[1].1[0], LogEntry::Delete { .. })); let all = replay(&path).unwrap().0; assert_eq!(replay_collection(&path, &other, &[], None).unwrap().iter().map(|(_, entries)| entries.len()).sum::<usize>(), all.iter().flat_map(|(_, entries)| entries).filter(|entry| matches!(entry, LogEntry::Put { collection, .. } | LogEntry::Delete { collection, .. } if *collection == other)).count()); std::fs::remove_dir_all(&dir).unwrap(); }

    /// Within a scope, the puts of other Places are read past (a Place read), deletes kept.
    #[test] fn a_scoped_replay_keeps_the_puts_of_its_place() { let dir = std::env::temp_dir().join(format!("og-g6-wal-scope-{}", std::process::id())); let _ = std::fs::remove_dir_all(&dir); std::fs::create_dir_all(&dir).unwrap(); let path = wal_path(&dir, 1); let users = CollectionId::parse("users").unwrap(); let put = |n: u64, document: Document| LogEntry::Put { collection: users.clone(), id: DocumentId::synthetic(1, n), version: DocumentVersion::INITIAL, document: Arc::new(document) }; let at = |place: Value| Document::from_fields([("deep", Value::array([Value::Null, Value::signed(-1)])), ("_place", place), ("name", Value::string("x"))]); let mut wal = Wal::open(&path, 0).unwrap(); wal.append(1, &[put(1, at(Value::string("p1"))), put(2, at(Value::string("p2"))), put(3, at(Value::signed(1))), put(4, Document::from_fields([("name", Value::string("none"))])), LogEntry::Delete { collection: users.clone(), id: DocumentId::synthetic(1, 2) }]).unwrap(); drop(wal); let scope = [("_place".to_owned(), "p1".to_owned())]; let kept = replay_collection(&path, &users, &scope, None).unwrap(); assert_eq!(kept[0].1.len(), 5, "every entry keeps its position"); let skipped = skipped(); let read = kept[0].1.iter().filter(|entry| !matches!(entry, LogEntry::Put { document, .. } if Arc::ptr_eq(document, &skipped))).collect::<Vec<_>>(); assert_eq!(read.len(), 2); assert!(matches!(read[0], LogEntry::Put { id, document, .. } if *id == DocumentId::synthetic(1, 1) && document.get("name").is_some())); assert!(matches!(read[1], LogEntry::Delete { .. })); assert!(matches!(&kept[0].1[1], LogEntry::Put { id, .. } if *id == DocumentId::synthetic(1, 2))); assert_eq!(replay_collection(&path, &users, &[], None).unwrap()[0].1.len(), 5); std::fs::remove_dir_all(&dir).unwrap(); }
}
