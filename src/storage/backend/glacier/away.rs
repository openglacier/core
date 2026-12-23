#![cfg_attr(rustfmt, rustfmt_skip)]
//! A directory of its own for the history, usually on another disk (`OGD_HISTORY_PATH`).
//!
//! Commits always write to `hist/`, on the store's file system: they rename logs and hard link segments there. The
//! files are moved to the other directory afterwards ([`super::history::History::offload`]), but those the live state
//! still shares, which take no room in `hist/`. Then:
//!
//! - `BASE` (or `JOURNAL`) names the directory, and an identifier the directory holds too, in `STORE`: a missing disk,
//!   an empty mount point or the directory of another store is refused, never read as a shorter past. An ogd that
//!   does not know the setting refuses the store.
//! - A file is copied, synced, compared and named before the one in `hist/` goes. Stopped in between, both exist: the
//!   one in `hist/` counts, and the next move writes the other again.
//! - A read lists `hist/` first and keeps both places of a file ([`Placed`]): moved meanwhile, it is found again.

use std::{ fs, io::Read, path::{Path, PathBuf} };

use super::{manifest::sync_dir, segment::io_error};
use crate::storage::{StorageError, StorageResult};

/// Name, in the directory, of the file holding the identifier of its store.
const MARK: &str = "STORE";

/// The directory of a store's moved history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Away { pub(super) dir: PathBuf, id: String }

impl Away {
    /// What [`Self::words`] wrote in `BASE`.
    pub(super) fn parse(words: &str) -> Option<Self> { words.split_once(' ').map(|(id, dir)| Self { dir: dir.into(), id: id.to_owned() }) }

    pub(super) fn words(&self) -> String { format!("{} {}", self.id, self.dir.display()) }

    /// Fails unless the directory is there and is this store's.
    pub(super) fn check(&self) -> StorageResult<()> {
        if self.is_there() { return Ok(()); }
        Err(StorageError::backend(format!("Glacier: the history of this store was moved to {} (OGD_HISTORY_PATH), which is missing or belongs to another store: mount its disk, or set OGD_HISTORY_PATH to where that directory now is", self.dir.display())))
    }

    fn is_there(&self) -> bool { fs::read_to_string(self.dir.join(MARK)).is_ok_and(|id| id == self.id) }

    /// Takes `dir` for the history of the store in `store`: an empty directory, created when only its last part is
    /// missing. `STORE` alone in it is what a first start stopped before `BASE` left.
    pub(super) fn adopt(dir: &Path, store: &Path) -> StorageResult<Self> {
        let refused = |why: &str| StorageError::backend(format!("Glacier: OGD_HISTORY_PATH={} {why}", dir.display()));
        let text = dir.to_str().ok_or_else(|| refused("is not UTF-8"))?;
        if !dir.is_absolute() || text.trim() != text || text.contains('\n') { return Err(refused("must be an absolute path")); }
        if !dir.exists() { fs::create_dir(dir).map_err(io_error("create OGD_HISTORY_PATH", dir))?; }
        let whole = |path: &Path| path.canonicalize().map_err(io_error("read OGD_HISTORY_PATH", path));
        if whole(dir)?.starts_with(whole(store)?) { return Err(refused("is in the store: choose a directory outside it")); }
        let mut names = fs::read_dir(dir).map_err(io_error("list OGD_HISTORY_PATH", dir))?.flatten().map(|entry| entry.file_name());
        if names.any(|name| name != MARK && name != "lost+found") { return Err(refused("holds files, and not the history of this store: choose an empty directory")); }
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).map_err(|error| refused(&format!("cannot be named: {error}")))?;
        let away = Self { dir: dir.to_owned(), id: crate::helpers::hex(&id) };
        let mark = dir.join(MARK);
        fs::write(&mark, &away.id).and_then(|()| fs::File::open(&mark)?.sync_all()).map_err(io_error("write OGD_HISTORY_PATH", &mark))?;
        sync_dir(dir)?;
        Ok(away)
    }

    /// The same history, found at `dir`: its directory was moved there by hand.
    pub(super) fn followed(&self, dir: &Path) -> StorageResult<Self> {
        let found = Self { dir: dir.to_owned(), id: self.id.clone() };
        if found.is_there() { return Ok(found); }
        Err(StorageError::backend(format!("Glacier: OGD_HISTORY_PATH={} does not hold the history of this store, moved to {}: move that directory there first (ogd stopped)", dir.display(), self.dir.display())))
    }

    /// Forgets the directory once nothing of the history is left in it.
    pub(super) fn leave(&self) { let _ = fs::remove_file(self.dir.join(MARK)); }
}

/// Where a history file is: in `hist/`, unless moved, meanwhile or before it was listed.
#[derive(Clone, Debug)]
pub(super) struct Placed { pub(super) here: Option<PathBuf>, pub(super) away: Option<PathBuf> }

impl Placed {
    /// The file, while nothing moves it (a purge, a release, a move).
    pub(super) fn path(&self) -> &Path { self.here.as_deref().or(self.away.as_deref()).expect("a history file is somewhere") }

    /// What `work` reads of the file, found again when it is moved meanwhile. Removed by a purge, it holds nothing any
    /// more; gone with its directory, it is an error.
    pub(super) fn read<T: Default>(&self, work: impl Fn(&Path) -> StorageResult<T>) -> StorageResult<T> {
        let mut last = Ok(T::default());
        for path in [&self.here, &self.away].into_iter().flatten() { last = work(path); if last.is_ok() || path.exists() { return last; } }
        let gone = self.away.as_deref().and_then(Path::parent).is_some_and(|dir| !dir.join(MARK).exists());
        if gone { last } else { Ok(T::default()) }
    }

    /// Removes the file, and its `.dead` marks, wherever a copy is: the one that would show again goes first.
    pub(super) fn remove(&self) -> StorageResult<()> {
        for path in [&self.away, &self.here].into_iter().flatten() {
            match fs::remove_file(path) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(io_error("remove history file", path)(error)),
                _ => { let _ = fs::remove_file(path.with_extension("dead")); }
            }
        }
        Ok(())
    }
}

/// Moves a history file into `dir`, with its `.dead` marks: they are there before it, and leave after it.
pub(super) fn move_file(from: &Path, dir: &Path) -> StorageResult<u64> {
    let name = from.file_name().ok_or_else(|| StorageError::backend("Glacier: a history file without a name"))?;
    let (to, marks) = (dir.join(name), from.with_extension("dead"));
    let marks_to = to.with_extension("dead");
    if marks.exists() { copy(&marks, &marks_to)?; } else if marks_to.exists() { fs::remove_file(&marks_to).map_err(io_error("remove history file", &marks_to))?; }
    let bytes = copy(from, &to)?;
    sync_dir(dir)?;
    fs::remove_file(from).map_err(io_error("remove moved history file", from))?;
    let _ = fs::remove_file(marks);
    Ok(bytes)
}

/// Copies a file under a temporary name, synced and compared, then names it.
fn copy(from: &Path, to: &Path) -> StorageResult<u64> {
    let temporary = to.with_extension("tmp");
    let copied = fs::copy(from, &temporary).and_then(|bytes| {
        fs::File::open(&temporary)?.sync_all()?;
        if !same(from, &temporary)? { return Err(std::io::Error::other("the copy differs")); }
        fs::rename(&temporary, to)?;
        Ok(bytes)
    });
    copied.map_err(|error| { let _ = fs::remove_file(&temporary); io_error("move history file", to)(error) })
}

fn same(left: &Path, right: &Path) -> std::io::Result<bool> {
    const PART: u64 = 1 << 20;
    let (mut left, mut right) = (fs::File::open(left)?, fs::File::open(right)?);
    let (mut a, mut b) = (Vec::new(), Vec::new());
    loop {
        a.clear();
        b.clear();
        (&mut left).take(PART).read_to_end(&mut a)?;
        (&mut right).take(PART).read_to_end(&mut b)?;
        if a != b { return Ok(false); }
        if a.is_empty() { return Ok(true); }
    }
}
