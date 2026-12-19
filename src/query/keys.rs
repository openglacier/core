#![cfg_attr(rustfmt, rustfmt_skip)]
//! Dense identifiers for the distinct keys of rows, shared by `distinct`,
//! `group` and `pivot`.
//!
//! A key is one or more fields. Each field's values get dense identifiers of
//! their own ([`ValueIds`]), found from the typed cell of a batch column
//! (tag and bits, borrowed text, or the dictionary code of a source string)
//! without building a value or an encoded key; several fields combine their
//! value identifiers; a key of two fields or more takes its scalar cells as
//! they are (tag and bits) and only its texts and composites by identifier
//! ([`KeyTable::new`]). Two rows get the same key exactly when their encoded
//! keys (`write_projected_ref_distinct_key_indexes`) are equal: a scalar
//! cell's tag and bits, and a string's text, are what its encoding holds.
//! The encoded key of a key is built only when a consumer asks for it, once.

use std::collections::HashMap;
use std::hash::BuildHasherDefault;

use crate::model::{Number, Value};
use crate::storage::{BlockCodes, BlockColumn, ProjectedValueRef};

use super::batch::{Column, Tag};
use super::codec::{encode_bytes, encode_len, encode_value};

/// Multiply-rotate hasher with a murmur3 final mix: grouping codes stored
/// as floats have zero low mantissa bits, which a bare multiplicative hash
/// would send to the same buckets.
#[derive(Default)]
pub(crate) struct KeyHasher(u64);

impl std::hash::Hasher for KeyHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0u8; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.write_u64(u64::from_le_bytes(word));
        }
    }

    #[inline]
    fn write_u8(&mut self, value: u8) {
        self.write_u64(u64::from(value));
    }

    #[inline]
    fn write_u32(&mut self, value: u32) {
        self.write_u64(u64::from(value));
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0.rotate_left(5) ^ value).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    #[inline]
    fn finish(&self) -> u64 {
        let mut hash = self.0;
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        hash ^ (hash >> 33)
    }
}

pub(crate) type KeyMap<K> = HashMap<K, u32, BuildHasherDefault<KeyHasher>>;

/// Bytes charged per identifier besides its encoding (map entries, value).
const ENTRY_BYTES: usize = 64;

/// Scalar tags of a date and a timestamp cell, after those of the texts
/// ([`ValueIds::TEXT`]) and of the identifiers ([`ATOM_ID`]).
const DATE: u8 = 7;
const TIMESTAMP: u8 = 8;

/// One cell, as the identifiers see it.
enum Cell<'a> {
    Scalar(u8, u64),
    Text(&'a str),
    /// Array or object.
    Composite(Value),
}

impl Cell<'_> {
    #[inline]
    fn of_column(column: &Column, row: usize) -> Cell<'_> {
        match column.tag(row) {
            Tag::Missing => Cell::Scalar(0, 0),
            Tag::Null => Cell::Scalar(1, 0),
            Tag::Bool => Cell::Scalar(2, column.bits(row)),
            Tag::Signed => Cell::Scalar(3, column.bits(row)),
            Tag::Unsigned => Cell::Scalar(4, column.bits(row)),
            Tag::Float => Cell::Scalar(5, column.bits(row)),
            Tag::Str => Cell::Text(column.str(row)),
            Tag::Other | Tag::List => Cell::Composite(column.value(row).expect("present cell")),
            Tag::Date => Cell::Scalar(DATE, column.bits(row)),
            Tag::Timestamp => Cell::Scalar(TIMESTAMP, column.bits(row)),
        }
    }

    #[inline]
    fn of_ref<'a>(value: Option<&'a ProjectedValueRef<'a>>) -> Cell<'a> {
        match value {
            None => Cell::Scalar(0, 0),
            Some(ProjectedValueRef::Null) => Cell::Scalar(1, 0),
            Some(ProjectedValueRef::Bool(value)) => Cell::Scalar(2, u64::from(*value)),
            Some(ProjectedValueRef::Signed(value)) => Cell::Scalar(3, *value as u64),
            Some(ProjectedValueRef::Unsigned(value)) => Cell::Scalar(4, *value),
            Some(ProjectedValueRef::Float(value)) => Cell::Scalar(5, value.to_bits()),
            Some(ProjectedValueRef::String(text)) => Cell::Text(text),
            Some(ProjectedValueRef::Owned(value)) => Cell::of_value(value),
        }
    }

    #[inline]
    fn of_block<'a>(column: &'a BlockColumn<'_, 'a>, row: usize) -> Cell<'a> {
        match column {
            BlockColumn::Signed(values) => Cell::Scalar(3, values[row] as u64),
            BlockColumn::Unsigned(values) => Cell::Scalar(4, values[row]),
            BlockColumn::Floats(values) => Cell::Scalar(5, values[row].to_bits()),
            BlockColumn::Strings(texts) => Cell::Text(texts[row]),
            BlockColumn::Values(values) => Cell::of_ref(values[row].as_ref()),
            BlockColumn::Dates(values) => Cell::Scalar(DATE, values[row] as u64),
            BlockColumn::Timestamps(values) => Cell::Scalar(TIMESTAMP, values[row] as u64),
        }
    }

    /// The encoded component of a scalar ([`KeyTable::write_component`]: presence, tag, big-endian word) as one
    /// number of the same order; `None` for a text or a composite.
    #[inline]
    fn order(&self) -> Option<u128> {
        let (tag, word) = match *self {
            Cell::Scalar(0, _) => return Some(0),
            Cell::Scalar(1, _) => (0, 0),
            Cell::Scalar(2, bits) => (1 + u8::from(bits != 0), 0),
            Cell::Scalar(tag @ 3..=5, bits) => (tag, bits),
            Cell::Scalar(DATE, bits) => (9, bits),
            Cell::Scalar(TIMESTAMP, bits) => (10, bits),
            _ => return None,
        };
        Some(1 << 72 | u128::from(tag) << 64 | u128::from(word))
    }

    /// Adds the cell to a key's hash ([`KeyTable::key_hash`]).
    #[inline]
    fn hash(&self, hasher: &mut KeyHasher) {
        match self {
            Cell::Scalar(tag, bits) => std::hash::Hasher::write_u64(hasher, bits ^ u64::from(*tag) << 56),
            Cell::Text(text) => std::hash::Hasher::write(hasher, text.as_bytes()),
            Cell::Composite(value) => {
                let mut bytes = Vec::new();
                encode_value(&mut bytes, value);
                std::hash::Hasher::write(hasher, &bytes);
            }
        }
    }

    fn of_value(value: &Value) -> Cell<'_> {
        match value {
            Value::Null => Cell::Scalar(1, 0),
            Value::Bool(value) => Cell::Scalar(2, u64::from(*value)),
            Value::Number(Number::Signed(value)) => Cell::Scalar(3, *value as u64),
            Value::Number(Number::Unsigned(value)) => Cell::Scalar(4, *value),
            Value::Number(Number::Float(value)) => Cell::Scalar(5, value.to_bits()),
            Value::String(text) => Cell::Text(text),
            Value::Date(days) => Cell::Scalar(DATE, *days as u64),
            Value::Timestamp(millis) => Cell::Scalar(TIMESTAMP, *millis as u64),
            other => Cell::Composite(other.clone()),
        }
    }

    /// The value (`None`: missing).
    fn value(&self) -> Option<Value> {
        Some(match *self {
            Cell::Scalar(0, _) => return None,
            Cell::Scalar(1, _) => Value::Null,
            Cell::Scalar(2, bits) => Value::Bool(bits != 0),
            Cell::Scalar(3, bits) => Value::Number(Number::Signed(bits as i64)),
            Cell::Scalar(4, bits) => Value::Number(Number::Unsigned(bits)),
            Cell::Scalar(DATE, bits) => Value::Date(bits as i64),
            Cell::Scalar(TIMESTAMP, bits) => Value::Timestamp(bits as i64),
            Cell::Scalar(_, bits) => Value::Number(Number::Float(f64::from_bits(bits))),
            Cell::Text(text) => Value::string(text),
            Cell::Composite(ref value) => value.clone(),
        })
    }
}

/// Dense identifiers of the values of one field, in order of first sight.
#[derive(Default)]
pub(crate) struct ValueIds {
    /// Scalars (word: their bits) and texts (word: their hash), with
    /// their cell tag (texts: `TEXT`).
    words: WordIndex,
    composites: KeyMap<Box<[u8]>>,
    /// Value of each identifier (`None`: missing).
    values: Vec<Option<Value>>,
    /// Dictionary of `by_code`, and the identifier of each of its codes
    /// (`u32::MAX`: not seen yet).
    dictionary: Option<u64>,
    by_code: Vec<u32>,
    last: Option<(u8, u64, u32)>,
    /// Text and identifier of the last string seen: equal keys often follow
    /// each other.
    last_text: Option<(String, u32)>,
    bytes: usize,
    scratch: Vec<u8>,
}

impl ValueIds {
    /// Identifier of cell `row` of `column`.
    #[inline(always)]
    pub(crate) fn of_column(&mut self, column: &Column, row: usize) -> u32 {
        match column.code(row) {
            Some((dictionary, code)) => self.of_code(dictionary, code, || Cell::of_column(column, row)),
            None => match column.tag(row) {
                // Numbers are looked up inline.
                Tag::Float => self.of_scalar(5, column.bits(row)),
                Tag::Signed => self.of_scalar(3, column.bits(row)),
                Tag::Unsigned => self.of_scalar(4, column.bits(row)),
                _ => self.of_cell(Cell::of_column(column, row)),
            },
        }
    }

    /// Identifier of a cell under `code` of `dictionary`, looked up once per
    /// code; `cell` gives the cell for a code not seen yet.
    #[inline(always)]
    fn of_code<'c>(&mut self, dictionary: u64, code: u32, cell: impl FnOnce() -> Cell<'c>) -> u32 {
        if self.dictionary != Some(dictionary) {
            self.dictionary = Some(dictionary);
            self.by_code.clear();
        }
        let code = code as usize;
        if let Some(&id) = self.by_code.get(code) {
            if id != u32::MAX {
                return id;
            }
        }
        let id = self.of_cell(cell());
        if code >= self.by_code.len() {
            self.by_code.resize(code + 1, u32::MAX);
        }
        self.by_code[code] = id;
        id
    }

    /// Identifier of a value read row by row (`None`: missing).
    pub(crate) fn of_ref(&mut self, value: Option<&ProjectedValueRef<'_>>) -> u32 {
        self.of_cell(Cell::of_ref(value))
    }

    #[inline]
    fn of_cell(&mut self, cell: Cell<'_>) -> u32 {
        match cell {
            Cell::Scalar(tag, bits) => self.of_scalar(tag, bits),
            Cell::Text(text) => {
                if let Some((last, id)) = &self.last_text {
                    if last.as_str() == text {
                        return *id;
                    }
                }
                let id = self.of_word(WordIndex::hash(text.as_bytes()), Self::TEXT, &cell, Some(text));
                let (last, last_id) = self.last_text.get_or_insert_with(|| (String::new(), id));
                last.clear();
                last.push_str(text);
                *last_id = id;
                id
            }
            Cell::Composite(ref value) => {
                self.scratch.clear();
                encode_value(&mut self.scratch, value);
                match self.composites.get(self.scratch.as_slice()) {
                    Some(id) => *id,
                    None => {
                        let id = self.add(&cell);
                        self.bytes += self.scratch.len() * 2;
                        self.composites.insert(Box::from(self.scratch.as_slice()), id);
                        id
                    }
                }
            }
        }
    }

    /// Identifier of a scalar: looked up inline, inserted out of line.
    #[inline(always)]
    fn of_scalar(&mut self, tag: u8, bits: u64) -> u32 {
        if let Some((last_tag, last_bits, id)) = self.last {
            if (last_tag, last_bits) == (tag, bits) {
                return id;
            }
        }
        let id = match self.words.find(bits, tag) {
            Some(id) => id,
            None => self.of_word(bits, tag, &Cell::Scalar(tag, bits), None),
        };
        self.last = Some((tag, bits, id));
        id
    }

    fn add(&mut self, cell: &Cell<'_>) -> u32 {
        let id = u32::try_from(self.values.len()).expect("fewer than 2^32 distinct values");
        self.values.push(cell.value());
        self.bytes += ENTRY_BYTES + if let Cell::Text(text) = cell { text.len() } else { 0 };
        id
    }

    /// Tag of the texts in `words`, beside the scalar tags of [`Cell`].
    const TEXT: u8 = 6;

    /// Identifier of a scalar, or of `text` (its word is a hash, checked
    /// against the candidate's value), found by its word and tag in `words`.
    #[inline(never)]
    fn of_word(&mut self, word: u64, tag: u8, cell: &Cell<'_>, text: Option<&str>) -> u32 {
        let next = u32::try_from(self.values.len()).expect("fewer than 2^32 distinct values");
        let id = self.words.find_or_insert(word, tag, next, |id| text.is_none_or(|text| self.values[id as usize].as_ref().and_then(Value::as_str) == Some(text)));
        if id == next {
            self.add(cell);
        }
        id
    }

    /// Identifiers of cells `rows` of `column` (`None`: no row holds the
    /// field), appended to `ids`. (Touching their slots first costs as
    /// much as it saves: the slots of 121 k values are L2/L3 hits.)
    pub(crate) fn of_rows(&mut self, column: Option<&Column>, rows: &[u32], ids: &mut Vec<u32>) {
        let Some(column) = column else {
            let missing = self.of_ref(None);
            ids.resize(ids.len() + rows.len(), missing);
            return;
        };
        ids.extend(rows.iter().map(|row| self.of_column(column, *row as usize)));
    }

    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.values.len()
    }

    /// Cell of identifier `id`.
    fn cell(&self, id: u32) -> Cell<'_> {
        self.values[id as usize].as_ref().map_or(Cell::Scalar(0, 0), Cell::of_value)
    }

    /// Value of identifier `id` (`None`: missing).
    #[must_use]
    pub(crate) fn value(&self, id: u32) -> Option<&Value> {
        self.values[id as usize].as_ref()
    }

    /// Bytes retained, estimated.
    #[must_use]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes + self.by_code.len() * 4
    }
}

/// Open-addressing index of words to dense keys, without an allocation per
/// key: a slot holds a word (a value itself, or its hash), a tag telling
/// apart equal words of different kinds, and the key; `same` checks a
/// candidate key when the word is a hash.
#[derive(Default)]
struct WordIndex {
    /// `(word, key, tag)`, `key == EMPTY` for a free slot; a power-of-two
    /// length.
    slots: Vec<(u64, u32, u8)>,
    used: usize,
}

impl WordIndex {
    const EMPTY: u32 = u32::MAX;
    /// Slots beyond which the index outgrows the caches (16 MiB).
    const CACHED_SLOTS: usize = 1 << 20;

    fn hash(bytes: &[u8]) -> u64 {
        let mut hasher = KeyHasher::default();
        std::hash::Hasher::write(&mut hasher, bytes);
        std::hash::Hasher::finish(&hasher)
    }

    #[inline]
    fn slot_of(word: u64, mask: usize) -> usize {
        let mut hasher = KeyHasher::default();
        std::hash::Hasher::write_u64(&mut hasher, word);
        std::hash::Hasher::finish(&hasher) as usize & mask
    }

    /// Key of scalar `(word, tag)`, if present.
    #[inline(always)]
    fn find(&self, word: u64, tag: u8) -> Option<u32> {
        self.probe(word, tag, |_| true).ok()
    }

    /// Key of `(word, tag)`, or `next` once inserted.
    #[inline]
    fn find_or_insert(&mut self, word: u64, tag: u8, next: u32, same: impl Fn(u32) -> bool) -> u32 {
        if (self.used + 1) * 2 > self.slots.len() {
            self.grow();
        }
        self.probe(word, tag, same).unwrap_or_else(|at| {
            self.slots[at] = (word, next, tag);
            self.used += 1;
            next
        })
    }

    /// Key of `(word, tag)` that `same` accepts, else the free slot ending
    /// its probe (`usize::MAX`: no slot yet).
    #[inline(always)]
    fn probe(&self, word: u64, tag: u8, same: impl Fn(u32) -> bool) -> Result<u32, usize> {
        let mask = self.slots.len().checked_sub(1).ok_or(usize::MAX)?;
        let mut at = Self::slot_of(word, mask);
        loop {
            let (stored, key, stored_tag) = self.slots[at];
            if key == Self::EMPTY {
                return Err(at);
            }
            if stored == word && stored_tag == tag && same(key) {
                return Ok(key);
            }
            at = (at + 1) & mask;
        }
    }

    /// Reads the slots where `words` are looked up first, before the
    /// lookups: the loads are independent, so their cache misses overlap.
    fn touch(&self, words: impl Iterator<Item = u64>) {
        let mask = self.slots.len().wrapping_sub(1);
        if mask != usize::MAX {
            std::hint::black_box(words.fold(0u32, |sum, word| sum ^ self.slots[Self::slot_of(word, mask)].1));
        }
    }

    fn grow(&mut self) {
        let slots = (self.slots.len() * 2).max(64);
        let old = std::mem::replace(&mut self.slots, vec![(0, Self::EMPTY, 0); slots]);
        let mask = slots - 1;
        for slot in old.into_iter().filter(|slot| slot.1 != Self::EMPTY) {
            let mut at = Self::slot_of(slot.0, mask);
            while self.slots[at].1 != Self::EMPTY {
                at = (at + 1) & mask;
            }
            self.slots[at] = slot;
        }
    }
}

/// Distinct byte strings numbered in order of first sight, held end to end in one buffer: no allocation per
/// string, where a map of boxed strings makes one and frees it.
#[derive(Default)]
pub(crate) struct ByteKeys {
    bytes: Vec<u8>,
    ends: Vec<usize>,
    index: WordIndex,
}

impl ByteKeys {
    /// Number of `key`, and whether it is new.
    pub(crate) fn insert(&mut self, key: &[u8]) -> (u32, bool) {
        let next = u32::try_from(self.ends.len()).expect("fewer than 2^32 distinct keys");
        let (bytes, ends) = (&self.bytes, &self.ends);
        let id = self.index.find_or_insert(WordIndex::hash(key), 0, next, |id| Self::slice(bytes, ends, id) == key);
        if id == next {
            self.bytes.extend_from_slice(key);
            self.ends.push(self.bytes.len());
        }
        (id, id == next)
    }

    /// The string numbered `id`.
    #[must_use]
    pub(crate) fn key(&self, id: u32) -> &[u8] { Self::slice(&self.bytes, &self.ends, id) }

    #[must_use]
    pub(crate) fn len(&self) -> usize { self.ends.len() }

    fn slice<'a>(bytes: &'a [u8], ends: &[usize], id: u32) -> &'a [u8] {
        let id = id as usize;
        &bytes[id.checked_sub(1).map_or(0, |before| ends[before])..ends[id]]
    }
}

/// Dense identifiers of the distinct keys of rows, in order of first sight.
pub(crate) struct KeyTable {
    fields: Vec<ValueIds>,
    /// Value identifiers of each key of two fields or more, `width` per key.
    tuples: Vec<u32>,
    /// Tuples by their word: two fields packed in one, else their hash.
    by_tuple: WordIndex,
    keys: usize,
    /// Per value of the first field, the word and key of its latest tuple
    /// (`u32::MAX`: none): rows of one value often repeat its tuple, found
    /// here without a lookup in `by_tuple`.
    recent: Vec<(u64, u32)>,
    /// Whether `batch` uses `recent`: decided on one batch in 64, from how
    /// often it held the row's tuple, and the batches counted.
    recent_on: bool,
    batches: u32,
    /// Per field, the value identifiers of the current batch's rows.
    batch: Vec<Vec<u32>>,
    tuple: Vec<u32>,
    /// Compact keys (two fields or more, [`Self::new`]): per key, `width` atoms, a scalar's bits under its cell
    /// tag, a text or composite's identifier in its field under [`ATOM_ID`]; found by their hash in `by_tuple`.
    compact: bool,
    words: Vec<u64>,
    tags: Vec<u8>,
    atoms: Vec<(u64, u8)>,
}

/// Rank of each identifier of `order` (one number per distinct value, of its encoded order, with its identifier
/// `0..len`).
fn ranks_of(mut order: Vec<(u128, u32)>) -> Vec<u32> {
    order.sort_unstable();
    let mut ranks = vec![0u32; order.len()];
    for (rank, (_, id)) in order.into_iter().enumerate() {
        ranks[id as usize] = rank as u32;
    }
    ranks
}

/// Tag of an atom holding a field's value identifier (a text or a composite), beside the scalar cell tags.
const ATOM_ID: u8 = 6;

impl KeyTable {
    /// A table of keys of `width` fields: two fields or more, compact keys, their scalar cells held as they are
    /// (no value per distinct scalar, one lookup per row), unless the first cells it sees hold texts.
    #[must_use]
    pub(crate) fn new(width: usize) -> Self {
        Self { compact: width > 1, ..Self::by_fields(width) }
    }

    /// A table whose keys combine dense identifiers of each field's values, which a bounded group reads field by
    /// field ([`Self::batch_field`]).
    #[must_use]
    pub(crate) fn by_fields(width: usize) -> Self {
        assert!(width > 0, "a key has at least one field");
        Self { fields: (0..width).map(|_| ValueIds::default()).collect(), tuples: Vec::new(), by_tuple: WordIndex::default(), keys: 0, recent: Vec::new(), recent_on: true, batches: 0, batch: vec![Vec::new(); width], tuple: Vec::with_capacity(width), compact: false, words: Vec::new(), tags: Vec::new(), atoms: Vec::with_capacity(width) }
    }

    /// Key of the atoms in `atoms` (compact keys), created when new.
    #[inline]
    fn of_atoms(&mut self, atoms: &[(u64, u8)]) -> u32 {
        let next = u32::try_from(self.keys).expect("fewer than 2^32 distinct keys");
        let mut hasher = KeyHasher::default();
        for (word, tag) in atoms {
            std::hash::Hasher::write_u64(&mut hasher, *word);
            std::hash::Hasher::write_u8(&mut hasher, *tag);
        }
        let (words, tags, width) = (&self.words, &self.tags, atoms.len());
        let key = self.by_tuple.find_or_insert(std::hash::Hasher::finish(&hasher), 0, next, |key| {
            let at = key as usize * width;
            atoms.iter().zip(&words[at..at + width]).zip(&tags[at..at + width]).all(|((atom, word), tag)| atom.0 == *word && atom.1 == *tag)
        });
        if key == next {
            self.words.extend(atoms.iter().map(|atom| atom.0));
            self.tags.extend(atoms.iter().map(|atom| atom.1));
            self.keys += 1;
        }
        key
    }

    /// Atom of cell `row` of `column` in field `field` (compact keys).
    #[inline(always)]
    fn atom_of_column(values: &mut ValueIds, column: &Column, row: usize) -> (u64, u8) {
        match column.tag(row) {
            Tag::Missing => (0, 0),
            Tag::Null => (0, 1),
            Tag::Bool => (column.bits(row), 2),
            Tag::Signed => (column.bits(row), 3),
            Tag::Unsigned => (column.bits(row), 4),
            Tag::Float => (column.bits(row), 5),
            Tag::Date => (column.bits(row), DATE),
            Tag::Timestamp => (column.bits(row), TIMESTAMP),
            Tag::Str | Tag::Other | Tag::List => (u64::from(values.of_column(column, row)), ATOM_ID),
        }
    }

    /// Atom of a cell read row by row (compact keys).
    fn atom_of_ref(values: &mut ValueIds, value: Option<&ProjectedValueRef<'_>>) -> (u64, u8) {
        match Cell::of_ref(value) {
            Cell::Scalar(tag, bits) => (bits, tag),
            cell => (u64::from(values.of_cell(cell)), ATOM_ID),
        }
    }

    /// Keys of every row of a block's key column, for a one-field key, into
    /// `keys`.
    pub(crate) fn block_keys(&mut self, column: &BlockColumn<'_, '_>, codes: Option<BlockCodes<'_>>, keys: &mut Vec<u32>) {
        let [field] = self.fields.as_mut_slice() else { unreachable!("a one-field key") };
        keys.clear();
        // Past the caches, the block's slots are read first: their misses overlap.
        let far = field.words.slots.len() > WordIndex::CACHED_SLOTS;
        match (column, codes) {
            (BlockColumn::Signed(values), None) => {
                if far { field.words.touch(values.iter().map(|value| *value as u64)); }
                return keys.extend(values.iter().map(|value| field.of_scalar(3, *value as u64)));
            }
            (BlockColumn::Unsigned(values), None) => {
                if far { field.words.touch(values.iter().copied()); }
                return keys.extend(values.iter().map(|value| field.of_scalar(4, *value)));
            }
            (BlockColumn::Floats(values), None) => return keys.extend(values.iter().map(|value| field.of_scalar(5, value.to_bits()))),
            _ => {}
        }
        let cell = |row: usize| Cell::of_block(column, row);
        match codes {
            Some(BlockCodes { dictionary, codes, .. }) => keys.extend(codes.iter().enumerate().map(|(row, &code)| match code {
                BlockCodes::NONE => field.of_cell(cell(row)),
                code => field.of_code(dictionary, code, || cell(row)),
            })),
            None => keys.extend((0..column.len()).map(|row| field.of_cell(cell(row)))),
        }
    }

    /// Fields of a key.
    #[must_use]
    pub(crate) fn width(&self) -> usize {
        self.fields.len()
    }

    /// Keys seen so far.
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        if self.fields.len() == 1 { self.fields[0].len() } else { self.keys }
    }

    /// Key of each row of `selection`, into `keys` (cleared first): `columns`
    /// holds the key fields of a batch, `None` for a field no row holds.
    pub(crate) fn batch(&mut self, columns: &[Option<&Column>], selection: &[u32], keys: &mut Vec<u32>) {
        keys.clear();
        if let [column] = columns {
            return self.fields[0].of_rows(*column, selection, keys);
        }
        // Keys holding texts keep identifiers by fields, which find a row's tuple again through `recent`: an
        // empty table decides on its first batch.
        if self.compact && self.keys == 0 && columns.iter().flatten().any(|column| selection.iter().any(|row| matches!(column.tag(*row as usize), Tag::Str | Tag::Other | Tag::List))) {
            self.compact = false;
        }
        if self.compact {
            let mut atoms = std::mem::take(&mut self.atoms);
            for &row in selection {
                atoms.clear();
                atoms.extend(self.fields.iter_mut().zip(columns).map(|(values, column)| match column {
                    Some(column) => Self::atom_of_column(values, column, row as usize),
                    None => (0, 0),
                }));
                keys.push(self.of_atoms(&atoms));
            }
            self.atoms = atoms;
            return;
        }
        self.batch_fields(columns, selection);
        // One batch in 64 decides whether `recent` serves the next ones.
        let sampled = self.batches % 64 == 0;
        self.batches = self.batches.wrapping_add(1);
        if self.recent_on || sampled {
            let hits = self.batch_recent(selection.len(), keys);
            if sampled {
                self.recent_on = hits * 4 >= selection.len();
            }
            return;
        }
        let batch = &self.batch;
        self.by_tuple.touch((0..selection.len()).map(|position| Self::word(batch.iter().map(|ids| ids[position]))));
        let mut tuple = std::mem::take(&mut self.tuple);
        for position in 0..selection.len() {
            tuple.clear();
            tuple.extend(self.batch.iter().map(|ids| ids[position]));
            let key = self.of_tuple(&tuple);
            keys.push(key);
        }
        self.tuple = tuple;
    }

    /// [`Self::batch`]'s keys of the `rows` rows of the last
    /// [`Self::batch_fields`], through `recent`: returns the rows found
    /// there. Out of [`Self::batch`]: its loop keeps its code.
    #[inline(never)]
    fn batch_recent(&mut self, rows: usize, keys: &mut Vec<u32>) -> usize {
        let (batch, recent) = (&self.batch, &self.recent);
        let word = |position: usize| Self::word(batch.iter().map(|ids| ids[position]));
        let latest = |position: usize| recent.get(batch[0][position] as usize).and_then(|&(word, key)| (key != u32::MAX).then_some((word, key)));
        self.by_tuple.touch((0..rows).filter(|position| latest(*position).is_none_or(|(latest, _)| latest != word(*position))).map(word));
        let (width, mut hits) = (self.batch.len(), 0);
        let mut tuple = std::mem::take(&mut self.tuple);
        for position in 0..rows {
            tuple.clear();
            tuple.extend(self.batch.iter().map(|ids| ids[position]));
            let (word, first) = (Self::word(tuple.iter().copied()), tuple[0] as usize);
            let found = self.recent.get(first).filter(|(latest, key)| *latest == word && *key != u32::MAX && (width == 2 || self.tuples[*key as usize * width..][..width] == *tuple)).map(|(_, key)| *key);
            hits += usize::from(found.is_some());
            let key = found.unwrap_or_else(|| self.of_tuple(&tuple));
            if first >= self.recent.len() {
                self.recent.resize(first + 1, (0, u32::MAX));
            }
            self.recent[first] = (word, key);
            keys.push(key);
        }
        self.tuple = tuple;
        hits
    }

    /// Finds the value identifiers of every key field of the rows of
    /// `selection` ([`Self::batch_value`]), without their keys yet
    /// ([`Self::key_at`]).
    pub(crate) fn batch_fields(&mut self, columns: &[Option<&Column>], selection: &[u32]) {
        for ((field, column), ids) in self.fields.iter_mut().zip(columns).zip(&mut self.batch) {
            ids.clear();
            field.of_rows(*column, selection, ids);
        }
    }

    /// Like [`Self::batch_fields`] for field `field` only, and only for the
    /// rows at `positions` of `selection` (all of them when `None`): the
    /// others keep no identifier for that field.
    pub(crate) fn batch_field(&mut self, field: usize, column: Option<&Column>, selection: &[u32], positions: Option<&[u32]>) {
        debug_assert!(!self.compact, "field by field, keys by fields ([`Self::by_fields`])");
        let (values, ids) = (&mut self.fields[field], &mut self.batch[field]);
        match positions {
            None => {
                ids.clear();
                values.of_rows(column, selection, ids);
            }
            Some(positions) => {
                ids.resize(selection.len(), u32::MAX);
                for &position in positions {
                    let position = position as usize;
                    ids[position] = match column {
                        Some(column) => values.of_column(column, selection[position] as usize),
                        None => values.of_ref(None),
                    };
                }
            }
        }
    }

    /// Value identifier of field `field` of the row at `position` of the
    /// last [`Self::batch_fields`].
    #[inline]
    #[must_use]
    pub(crate) fn batch_value(&self, field: usize, position: usize) -> u32 {
        self.batch[field][position]
    }

    /// Key of the row at `position` of the last [`Self::batch_fields`].
    #[inline]
    pub(crate) fn key_at(&mut self, position: usize) -> u32 {
        if self.fields.len() == 1 {
            return self.batch[0][position];
        }
        let mut tuple = std::mem::take(&mut self.tuple);
        tuple.clear();
        tuple.extend(self.batch.iter().map(|ids| ids[position]));
        let key = self.of_tuple(&tuple);
        self.tuple = tuple;
        key
    }

    /// Writes the encoded key component of value `id` of field `field`, as
    /// [`Self::write_key`] writes it.
    pub(crate) fn write_component(&self, field: usize, id: u32, output: &mut Vec<u8>) {
        match self.fields[field].value(id) {
            Some(value) => {
                output.push(1);
                encode_value(output, value);
            }
            None => output.push(0),
        }
    }

    /// Bytes before the first component in [`Self::write_key`].
    pub(crate) const KEY_HEADER: usize = 9;

    /// Key of one row read row by row: its key fields in `values`.
    /// Cell of field `field` of key `key`.
    fn cell(&self, key: u32, field: usize) -> Cell<'_> {
        if self.compact {
            let at = key as usize * self.fields.len() + field;
            return match (self.words[at], self.tags[at]) {
                (id, ATOM_ID) => self.fields[field].cell(id as u32),
                (bits, tag) => Cell::Scalar(tag, bits),
            };
        }
        let id = if self.fields.len() == 1 { key } else { self.tuples[key as usize * self.fields.len() + field] };
        self.fields[field].cell(id)
    }

    /// A hash of key `key` read from its cells: a key hashes alike in every table of the same fields (the
    /// partition of a key among the tables of a parallel scan's workers).
    pub(crate) fn key_hash(&self, key: u32) -> u64 {
        Self::hash_cells((0..self.fields.len()).map(|field| self.cell(key, field)))
    }

    #[inline]
    fn hash_cells<'a>(cells: impl Iterator<Item = Cell<'a>>) -> u64 {
        let mut hasher = KeyHasher::default();
        cells.for_each(|cell| cell.hash(&mut hasher));
        std::hash::Hasher::finish(&hasher)
    }

    /// [`Self::key_hash`] of the key of row `row` of a batch, its key fields in `columns` (`None`: a field no row
    /// holds).
    #[inline]
    pub(crate) fn column_hash(columns: &[Option<&Column>], row: usize) -> u64 {
        Self::hash_cells(columns.iter().map(|column| column.map_or(Cell::Scalar(0, 0), |column| Cell::of_column(column, row))))
    }

    /// [`Self::key_hash`] of the one-field key of row `row` of a storage block's key column.
    #[inline]
    pub(crate) fn block_hash(column: &BlockColumn<'_, '_>, row: usize) -> u64 {
        Self::hash_cells(std::iter::once(Cell::of_block(column, row)))
    }

    /// Whether a key field took a text.
    pub(crate) fn holds_texts(&self) -> bool {
        self.fields.iter().any(|field| field.last_text.is_some())
    }

    /// [`Self::key_hash`] of a key read row by row.
    pub(crate) fn ref_hash(values: &[Option<ProjectedValueRef<'_>>]) -> u64 {
        Self::hash_cells(values.iter().map(|value| Cell::of_ref(value.as_ref())))
    }

    /// Key of key `key` of `other`, a table of the same fields, added when new: [`Self::row`] of its values,
    /// read as cells, no value built.
    pub(crate) fn absorb(&mut self, other: &Self, key: u32) -> u32 {
        if let [field] = self.fields.as_mut_slice() {
            return field.of_cell(other.cell(key, 0));
        }
        if self.compact && self.keys == 0 && (0..self.fields.len()).any(|field| !matches!(other.cell(key, field), Cell::Scalar(..))) {
            self.compact = false;
        }
        if self.compact {
            let mut atoms = std::mem::take(&mut self.atoms);
            atoms.clear();
            atoms.extend(self.fields.iter_mut().enumerate().map(|(field, ids)| match other.cell(key, field) {
                Cell::Scalar(tag, bits) => (bits, tag),
                cell => (u64::from(ids.of_cell(cell)), ATOM_ID),
            }));
            let key = self.of_atoms(&atoms);
            self.atoms = atoms;
            return key;
        }
        let mut tuple = std::mem::take(&mut self.tuple);
        tuple.clear();
        tuple.extend(self.fields.iter_mut().enumerate().map(|(field, ids)| ids.of_cell(other.cell(key, field))));
        let key = self.of_tuple(&tuple);
        self.tuple = tuple;
        key
    }

    pub(crate) fn row(&mut self, values: &[Option<ProjectedValueRef<'_>>]) -> u32 {
        if let ([field], [value]) = (self.fields.as_mut_slice(), values) {
            return field.of_ref(value.as_ref());
        }
        if self.compact && self.keys == 0 && values.iter().flatten().any(|value| matches!(value, ProjectedValueRef::String(_) | ProjectedValueRef::Owned(_))) {
            self.compact = false;
        }
        if self.compact {
            let mut atoms = std::mem::take(&mut self.atoms);
            atoms.clear();
            atoms.extend(self.fields.iter_mut().zip(values).map(|(field, value)| Self::atom_of_ref(field, value.as_ref())));
            let key = self.of_atoms(&atoms);
            self.atoms = atoms;
            return key;
        }
        let mut tuple = std::mem::take(&mut self.tuple);
        tuple.clear();
        tuple.extend(self.fields.iter_mut().zip(values).map(|(field, value)| field.of_ref(value.as_ref())));
        let key = self.of_tuple(&tuple);
        self.tuple = tuple;
        key
    }

    /// Word of a tuple in `by_tuple`: two identifiers packed, else their hash.
    #[inline]
    fn word(mut ids: impl ExactSizeIterator<Item = u32>) -> u64 {
        if ids.len() == 2 {
            return u64::from(ids.next().unwrap_or(0)) << 32 | u64::from(ids.next().unwrap_or(0));
        }
        let mut hasher = KeyHasher::default();
        ids.for_each(|id| std::hash::Hasher::write_u32(&mut hasher, id));
        std::hash::Hasher::finish(&hasher)
    }

    #[inline]
    fn of_tuple(&mut self, tuple: &[u32]) -> u32 {
        let next = u32::try_from(self.keys).expect("fewer than 2^32 distinct keys");
        let (tuples, packed) = (&self.tuples, tuple.len() == 2);
        let key = self.by_tuple.find_or_insert(Self::word(tuple.iter().copied()), 0, next, |key| packed || tuples[key as usize * tuple.len()..][..tuple.len()] == *tuple);
        if key == next {
            self.tuples.extend_from_slice(tuple);
            self.keys += 1;
        }
        key
    }

    /// Value of field `field` of `key` (`None`: missing).
    #[must_use]
    pub(crate) fn value(&self, key: u32, field: usize) -> Option<std::borrow::Cow<'_, Value>> {
        if self.compact {
            let at = key as usize * self.fields.len() + field;
            return match (self.words[at], self.tags[at]) {
                (id, ATOM_ID) => self.fields[field].value(id as u32).map(std::borrow::Cow::Borrowed),
                (bits, tag) => Cell::Scalar(tag, bits).value().map(std::borrow::Cow::Owned),
            };
        }
        let id = if self.fields.len() == 1 { key } else { self.tuples[key as usize * self.fields.len() + field] };
        self.fields[field].value(id).map(std::borrow::Cow::Borrowed)
    }

    /// Writes the explicit-field distinct key of `key`, byte for byte as
    /// `write_projected_ref_distinct_key_indexes` does for its values.
    pub(crate) fn write_key(&self, key: u32, output: &mut Vec<u8>) {
        output.clear();
        output.push(1);
        encode_len(output, self.fields.len());
        for field in 0..self.fields.len() {
            match self.value(key, field) {
                Some(value) => {
                    output.push(1);
                    encode_value(output, &value);
                }
                None => output.push(0),
            }
        }
    }

    /// Writes the whole-document distinct key of the document holding the
    /// present fields of `key`, named `names` (in name order), as
    /// `RuntimeMaterializer::write_distinct_key` does for the document.
    pub(crate) fn write_document_key(&self, key: u32, names: &[&str], output: &mut Vec<u8>) {
        output.clear();
        output.push(0);
        encode_len(output, (0..self.fields.len()).filter(|field| self.value(key, *field).is_some()).count());
        for (field, name) in names.iter().enumerate() {
            if let Some(value) = self.value(key, field) {
                encode_bytes(output, name.as_bytes());
                encode_value(output, &value);
            }
        }
    }

    /// Sorts `items` in the order of their keys' [`Self::write_key`] bytes:
    /// each field's values are ranked once by their encoded component, then
    /// items by their keys' ranks (components are prefix-free, so the first
    /// field whose components differ decides, as it does for the bytes).
    /// Each item's ranks are read once, packed into one word when they fit.
    pub(crate) fn sort_by_key<T: Copy>(&self, items: &mut [T], key_of: impl Fn(&T) -> u32) {
        let width = self.fields.len();
        // Compact keys rank each field's component of every key, others each field's values.
        let ranks = (0..width).map(|field| if self.compact { self.key_ranks(field) } else { self.field_ranks(field) }).collect::<Vec<_>>();
        let id = |key: u32, field: usize| if width == 1 || self.compact { key } else { self.tuples[key as usize * width + field] };
        let bits = ranks.iter().map(|ranks| usize::BITS - ranks.len().leading_zeros()).collect::<Vec<_>>();
        if bits.iter().sum::<u32>() <= 64 {
            let mut keyed = items.iter().map(|item| (ranks.iter().zip(&bits).enumerate().fold(0u64, |word, (field, (ranks, bits))| word << bits | u64::from(ranks[id(key_of(item), field) as usize])), *item)).collect::<Vec<_>>();
            keyed.sort_unstable_by_key(|(word, _)| *word);
            items.iter_mut().zip(keyed).for_each(|(item, (_, sorted))| *item = sorted);
            return;
        }
        items.sort_unstable_by(|left, right| {
            let (left, right) = (key_of(left), key_of(right));
            (0..width).map(|field| ranks[field][id(left, field) as usize].cmp(&ranks[field][id(right, field) as usize])).find(|ordering| ordering.is_ne()).unwrap_or(std::cmp::Ordering::Equal)
        });
    }

    /// Rank of the component of field `field` of each key (compact keys), equal components equal ranks: the
    /// field's distinct atoms are ranked, once each.
    fn key_ranks(&self, field: usize) -> Vec<u32> {
        let width = self.fields.len();
        let (mut index, mut distinct, mut local) = (WordIndex::default(), Vec::<(u64, u8)>::new(), Vec::with_capacity(self.keys));
        for key in 0..self.keys {
            let atom = (self.words[key * width + field], self.tags[key * width + field]);
            let next = distinct.len() as u32;
            let id = index.find_or_insert(atom.0, atom.1, next, |_| true);
            if id == next {
                distinct.push(atom);
            }
            local.push(id);
        }
        if let Some(order) = distinct.iter().zip(0..).map(|(&(word, tag), id)| (tag != ATOM_ID).then(|| Cell::Scalar(tag, word).order()).flatten().map(|order| (order, id))).collect::<Option<Vec<_>>>() {
            let ranks = ranks_of(order);
            return local.into_iter().map(|id| ranks[id as usize]).collect();
        }
        let (mut encoded, mut ends) = (Vec::new(), Vec::with_capacity(distinct.len()));
        for &(word, tag) in &distinct {
            let value = if tag == ATOM_ID { self.fields[field].value(word as u32).cloned() } else { Cell::Scalar(tag, word).value() };
            match value {
                Some(value) => {
                    encoded.push(1);
                    encode_value(&mut encoded, &value);
                }
                None => encoded.push(0),
            }
            ends.push(encoded.len());
        }
        let component = |id: u32| &encoded[if id == 0 { 0 } else { ends[id as usize - 1] }..ends[id as usize]];
        let mut order = (0..distinct.len() as u32).collect::<Vec<_>>();
        order.sort_unstable_by(|left, right| component(*left).cmp(component(*right)));
        let mut ranks = vec![0u32; distinct.len()];
        for (rank, id) in order.into_iter().enumerate() {
            ranks[id as usize] = rank as u32;
        }
        local.into_iter().map(|id| ranks[id as usize]).collect()
    }

    /// Rank of each value of field `field` in the order of its encoded
    /// component ([`Self::write_component`]).
    fn field_ranks(&self, field: usize) -> Vec<u32> {
        let count = self.fields[field].len();
        if let Some(order) = (0..count as u32).map(|id| self.fields[field].cell(id).order().map(|order| (order, id))).collect::<Option<Vec<_>>>() {
            return ranks_of(order);
        }
        let (mut encoded, mut ends) = (Vec::new(), Vec::with_capacity(count));
        for id in 0..count as u32 {
            self.write_component(field, id, &mut encoded);
            ends.push(encoded.len());
        }
        let component = |id: u32| &encoded[if id == 0 { 0 } else { ends[id as usize - 1] }..ends[id as usize]];
        let mut order = (0..count as u32).collect::<Vec<_>>();
        order.sort_unstable_by(|left, right| component(*left).cmp(component(*right)));
        let mut ranks = vec![0u32; count];
        for (rank, id) in order.into_iter().enumerate() {
            ranks[id as usize] = rank as u32;
        }
        ranks
    }

    /// Bytes retained, estimated.
    #[must_use]
    pub(crate) fn bytes(&self) -> usize {
        if self.compact {
            return self.fields.iter().map(ValueIds::bytes).sum::<usize>() + self.keys * self.fields.len() * 9 + self.by_tuple.slots.len() * 16;
        }
        self.fields.iter().map(ValueIds::bytes).sum::<usize>() + self.keys * (self.fields.len() * 8 + ENTRY_BYTES) + self.recent.len() * 16
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] fn absorbed_keys_match_rows_of_their_values() { let cells = [None, Some(Value::Null), Some(Value::signed(0)), Some(Value::Bool(false)), Some(Value::unsigned(0)), Some(Value::Number(Number::Float(0.0))), Some(Value::Number(Number::Float(-0.0))), Some(Value::Date(0)), Some(Value::string("")), Some(Value::string("a")), Some(Value::Array(vec![Value::signed(1)].into()))]; let (mut left, mut right) = (Vec::new(), Vec::new()); for width in [1, 2, 3] { for kinds in [8, cells.len()] { for mut source in [KeyTable::new(width), KeyTable::by_fields(width)] { for n in (0..kinds * kinds).rev() { let row = (0..width).map(|field| cells[(n / kinds.pow(field as u32 % 2) + field) % kinds].as_ref().map(ProjectedValueRef::borrowed)).collect::<Vec<_>>(); source.row(&row); } let (mut absorbed, mut by_rows) = (KeyTable::new(width), KeyTable::new(width)); for key in (0..source.len() as u32).rev() { let values = (0..width).map(|field| source.value(key, field).map(ProjectedValueRef::from_cow)).collect::<Vec<_>>(); assert_eq!(absorbed.absorb(&source, key), by_rows.row(&values)); let merged = absorbed.len() as u32 - 1; absorbed.write_key(merged, &mut left); source.write_key(key, &mut right); if left == right { assert_eq!(absorbed.key_hash(merged), source.key_hash(key)); } } assert_eq!(absorbed.len(), by_rows.len()); for key in 0..absorbed.len() as u32 { absorbed.write_key(key, &mut left); by_rows.write_key(key, &mut right); assert_eq!((&left, absorbed.key_hash(key)), (&right, by_rows.key_hash(key))); } } } } }
    #[test] fn byte_keys_number_strings_in_order_of_first_sight() { let mut keys = ByteKeys::default(); let words: Vec<Vec<u8>> = (0..1000u32).map(|n| n.to_string().into_bytes()).collect(); words.iter().enumerate().for_each(|(n, word)| assert_eq!(keys.insert(word), (n as u32, true))); assert_eq!(keys.insert(b""), (1000, true)); assert_eq!(keys.insert(b"17"), (17, false)); assert_eq!((keys.key(17), keys.key(1000), keys.len()), (&b"17"[..], &b""[..], 1001)); }
    #[test] fn block_keys_of_typed_numbers_match_their_cells() { let mut table = KeyTable::new(1); let mut keys = Vec::new(); table.block_keys(&BlockColumn::Floats(&[2.0, 1.5, 2.0, -0.0, 0.0]), None, &mut keys); assert_eq!(keys, [0, 1, 0, 2, 3]); table.block_keys(&BlockColumn::Signed(&[2, 2]), None, &mut keys); assert_eq!(keys, [4, 4]); assert_eq!(table.fields[0].value(1), Some(&Value::Number(Number::Float(1.5)))); }
    /// Compact keys number, give back, encode and order keys as keys by fields do: cells of equal bits and other
    /// kinds (missing, null, 0, false, 0 unsigned, 0.0, -0.0), texts, composites.
    #[test] fn scalar_keys_sort_as_their_encoded_keys() { let cells = [None, Some(Value::Null), Some(Value::Bool(true)), Some(Value::Bool(false)), Some(Value::signed(-1)), Some(Value::signed(i64::MIN)), Some(Value::signed(3)), Some(Value::unsigned(u64::MAX)), Some(Value::unsigned(3)), Some(Value::Number(Number::Float(-0.0))), Some(Value::Number(Number::Float(0.0))), Some(Value::Number(Number::Float(-2.5))), Some(Value::Number(Number::Float(1e300))), Some(Value::Date(-3)), Some(Value::Date(7)), Some(Value::Timestamp(-1)), Some(Value::Timestamp(5))]; for width in [1, 2] { let mut table = if width == 1 { KeyTable::by_fields(1) } else { KeyTable::new(2) }; let keys = cells.iter().flat_map(|left| cells.iter().take(if width == 1 { 1 } else { cells.len() }).map(move |right| (left, right))).map(|(left, right)| { let values = [left.as_ref().map(ProjectedValueRef::borrowed), right.as_ref().map(ProjectedValueRef::borrowed)]; table.row(&values[..width]) }).collect::<Vec<_>>(); assert!(width == 1 || table.compact); let mut sorted = keys.clone(); table.sort_by_key(&mut sorted, |key| *key); sorted.dedup(); let mut encoded = keys.iter().map(|key| { let mut bytes = Vec::new(); table.write_key(*key, &mut bytes); (bytes, *key) }).collect::<Vec<_>>(); encoded.sort(); encoded.dedup(); assert_eq!(sorted, encoded.into_iter().map(|(_, key)| key).collect::<Vec<_>>(), "width {width}"); } }
    #[test] fn compact_keys_match_keys_by_fields() { let cells = [None, Some(Value::Null), Some(Value::signed(0)), Some(Value::Bool(false)), Some(Value::unsigned(0)), Some(Value::Number(Number::Float(0.0))), Some(Value::Number(Number::Float(-0.0))), Some(Value::signed(-1)), Some(Value::string("")), Some(Value::string("a")), Some(Value::Array(vec![Value::signed(1)].into()))]; let (mut compact, mut fields) = (KeyTable::new(2), KeyTable::by_fields(2)); assert!(compact.compact && !fields.compact); let mut keys = Vec::new(); for (n, left) in cells.iter().enumerate() { for right in cells.iter().skip(n % 3) { let values = [left.as_ref().map(ProjectedValueRef::borrowed), right.as_ref().map(ProjectedValueRef::borrowed)]; let key = compact.row(&values); assert_eq!(key, fields.row(&values)); keys.push(key); } } assert_eq!(compact.len(), fields.len()); let (mut left, mut right) = (Vec::new(), Vec::new()); for key in 0..compact.len() as u32 { for field in 0..2 { assert_eq!(compact.value(key, field), fields.value(key, field)); } compact.write_key(key, &mut left); fields.write_key(key, &mut right); assert_eq!(left, right); } let (mut by_compact, mut by_fields) = (keys.clone(), keys.clone()); compact.sort_by_key(&mut by_compact, |key| *key); fields.sort_by_key(&mut by_fields, |key| *key); assert_eq!(by_compact, by_fields); let scalars = &cells[..8]; let (mut lefts, mut rights) = (Vec::new(), Vec::new()); for left in scalars { for right in scalars { lefts.push(left.clone()); rights.push(right.clone()); } } let (left, right) = (super::super::batch::Column::of_cells(&lefts), super::super::batch::Column::of_cells(&rights)); let (mut batched, mut found, mut rows) = (KeyTable::new(2), Vec::new(), KeyTable::by_fields(2)); batched.batch(&[Some(&left), Some(&right)], &(0..lefts.len() as u32).collect::<Vec<_>>(), &mut found); assert!(batched.compact, "scalar keys stay compact"); let expected = lefts.iter().zip(&rights).map(|(left, right)| rows.row(&[left.as_ref().map(ProjectedValueRef::borrowed), right.as_ref().map(ProjectedValueRef::borrowed)])).collect::<Vec<_>>(); assert_eq!(found, expected, "batches find the keys rows find"); let mut texts = KeyTable::new(2); texts.row(&[Some(ProjectedValueRef::String("a")), None]); assert!(!texts.compact, "keys holding texts go by fields"); }
}
