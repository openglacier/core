//! The chain of the history (`hist/CHAIN`): what tells a history rewritten behind the store's back.
//!
//! Each commit appends a link: SHA-256 of the link before it, of its generation, of its record in the timeline (time
//! and author) and of its content, the sum (mod 2^256) of the digests of its events. Because the content is a sum, a
//! purge that removes events adds a link with the sum of what it removed, by generation: what is left plus what the
//! purges removed gives back the content of each commit. [`super::history::History::verify`] reads it all again.
//!
//! The chain proves nothing against whoever rewrites it whole, links included: the head
//! ([`ChainHead`]) kept outside the store (a copy of it in another system, a mail) is what proves that the past up to
//! it was not rewritten since.
//!
//! ```text
//! record = kind u8 | generation u64 | digest [32] | link [32]   (little endian)
//! kind   = 0 start (the chain covers the commits after generation) | 1 commit (digest: its content)
//!        | 2 purge (digest: the sum of the events of generation a purge removed)
//! link   = SHA-256(link before | kind | generation | digest | the commit's timeline record, for a commit)
//! ```
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::fs::{File, OpenOptions};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use sha2::{Digest as _, Sha256};

use super::wal::LogEntry;
use crate::model::Document;
use crate::storage::{CollectionId, DocumentId, DocumentVersion, StorageError, StorageResult};

pub(super) const CHAIN: &str = "CHAIN";
const RECORD: usize = 1 + 8 + 32 + 32;
pub(super) type Hash = [u8; 32];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind { Start = 0, Commit = 1, Purge = 2 }

/// A sum of digests modulo 2^256: the content of a commit, whatever the order its events are read in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Sum([u64; 4]);

impl Sum {
    pub(super) fn add(&mut self, digest: &Hash) {
        let mut carry = false;
        for (limb, chunk) in self.0.iter_mut().zip(digest.chunks_exact(8)) {
            let (value, first) = limb.overflowing_add(u64::from_le_bytes(chunk.try_into().expect("8 bytes")));
            let (value, second) = value.overflowing_add(u64::from(carry));
            (*limb, carry) = (value, first || second);
        }
    }
    pub(super) fn plus(mut self, other: Self) -> Self { self.add(&other.bytes()); self }
    pub(super) fn bytes(self) -> Hash {
        let mut bytes = [0; 32];
        bytes.chunks_exact_mut(8).zip(self.0).for_each(|(chunk, limb)| chunk.copy_from_slice(&limb.to_le_bytes()));
        bytes
    }
}

std::thread_local! {
    /// The bytes an event is hashed from, kept between events.
    static BYTES: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The digest of one event: a put (its collection, document id, version and document) or, `document` `None`, a delete.
fn digest(collection: &CollectionId, id: &DocumentId, put: Option<(DocumentVersion, &Document)>) -> Hash {
    BYTES.with_borrow_mut(|bytes| {
        bytes.clear();
        bytes.push(u8::from(put.is_none()));
        super::codec::put_bytes(bytes, collection.as_str().as_bytes());
        bytes.extend_from_slice(id.as_bytes());
        if let Some((version, document)) = put {
            bytes.extend_from_slice(&version.get().to_le_bytes());
            super::codec::encode_document(bytes, document);
        }
        Sha256::digest(&bytes[..]).into()
    })
}

pub(super) fn put(collection: &CollectionId, id: &DocumentId, version: DocumentVersion, document: &Document) -> Hash { digest(collection, id, Some((version, document))) }

pub(super) fn event(entry: &LogEntry) -> Hash {
    match entry {
        LogEntry::Put { collection, id, version, document } => put(collection, id, *version, document),
        LogEntry::Delete { collection, id } => digest(collection, id, None),
    }
}

/// The content of a commit: the sum of the digests of its events.
pub(super) fn content(entries: &[LogEntry]) -> Sum {
    let mut sum = Sum::default();
    entries.iter().for_each(|entry| sum.add(&event(entry)));
    sum
}

/// One record of the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Link { pub kind: Kind, pub generation: u64, pub digest: Hash, pub link: Hash }

pub(super) fn link(before: &Hash, kind: Kind, generation: u64, digest: &Hash, record: &[u8]) -> Hash {
    let mut hasher = Sha256::new();
    hasher.update(before);
    hasher.update([kind as u8]);
    hasher.update(generation.to_le_bytes());
    hasher.update(digest);
    hasher.update(record);
    hasher.finalize().into()
}

/// The last link: what to keep outside the store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainHead { pub generation: u64, pub head: String }

/// The chain file, appended under its lock, with its last link.
#[derive(Debug)]
pub(super) struct Chain { path: PathBuf, file: Mutex<(File, Option<Hash>)> }

impl Chain {
    pub(super) fn open(dir: &Path) -> StorageResult<Self> {
        let path = dir.join(CHAIN);
        let last = read(&path)?.last().map(|link| link.link);
        let file = OpenOptions::new().create(true).append(true).open(&path).map_err(|error| StorageError::backend(format!("history: open chain {}: {error}", path.display())))?;
        Ok(Self { path, file: Mutex::new((file, last)) })
    }

    pub(super) fn path(&self) -> &Path { &self.path }

    /// Appends a record; a chain not started yet starts before `generation` (its first commit), or at it for a
    /// start. Errors are ignored as for the timeline (the commit is already durable): a commit left out shows as not
    /// chained when verified.
    pub(super) fn append(&self, kind: Kind, generation: u64, digest: &Hash, record: &[u8]) {
        let Ok(mut guard) = self.file.lock() else { return };
        let (file, last) = &mut *guard;
        let mut bytes = Vec::with_capacity(2 * RECORD);
        let mut push = |kind: Kind, generation: u64, digest: &Hash, record: &[u8], before: &Hash| {
            let linked = link(before, kind, generation, digest, record);
            bytes.push(kind as u8);
            bytes.extend_from_slice(&generation.to_le_bytes());
            bytes.extend_from_slice(digest);
            bytes.extend_from_slice(&linked);
            linked
        };
        let before = match *last {
            Some(before) => before,
            None => push(Kind::Start, if kind == Kind::Start { generation } else { generation.saturating_sub(1) }, &[0; 32], &[], &[0; 32]),
        };
        let linked = if kind == Kind::Start && last.is_none() { before } else { push(kind, generation, digest, record, &before) };
        if file.write_all(&bytes).is_ok() { *last = Some(linked); }
    }

    pub(super) fn head(&self) -> StorageResult<Option<ChainHead>> {
        let links = read(&self.path)?;
        Ok(links.last().map(|last| ChainHead { generation: links.iter().rev().find(|link| link.kind != Kind::Purge).map_or(0, |link| link.generation), head: crate::helpers::hex(&last.link) }))
    }
}

/// Every complete record of a chain file (none when it is missing).
pub(super) fn read(path: &Path) -> StorageResult<Vec<Link>> {
    let mut bytes = Vec::new();
    match File::open(path) {
        Ok(mut file) => { file.read_to_end(&mut bytes).map_err(|error| StorageError::backend(format!("history: read chain {}: {error}", path.display())))?; }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(StorageError::backend(format!("history: open chain {}: {error}", path.display()))),
    }
    bytes.chunks_exact(RECORD).map(|record| {
        let kind = match record[0] { 0 => Kind::Start, 1 => Kind::Commit, 2 => Kind::Purge, _ => return Err(StorageError::backend("Glacier corrupt data: hist/CHAIN record kind")) };
        Ok(Link { kind, generation: u64::from_le_bytes(record[1..9].try_into().expect("8 bytes")), digest: record[9..41].try_into().expect("32 bytes"), link: record[41..73].try_into().expect("32 bytes") })
    }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn a_sum_does_not_depend_on_the_order_and_carries_across_limbs() { let (a, b) = ([0xFF; 32], [1; 32]); let (mut one, mut two) = (Sum::default(), Sum::default()); one.add(&a); one.add(&b); two.add(&b); two.add(&a); assert_eq!(one, two); let mut wrap = Sum::default(); wrap.add(&[0xFF; 32]); wrap.add(&{ let mut one = [0; 32]; one[0] = 1; one }); assert_eq!(wrap.bytes(), [0; 32], "2^256 - 1 + 1 wraps to 0"); }
}
