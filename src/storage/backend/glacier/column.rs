#![cfg_attr(rustfmt, rustfmt_skip)]
//! One column chunk (one top-level field over one row group), plus the
//! identifier and version chunks.
//!
//! A cell carries a kind tag (missing, null, false, true, signed, unsigned,
//! float, string, nested). Tags are stored as one constant, as a dominant
//! kind with sorted exceptions, or bit-packed. Each kind holding a payload
//! has its own dense stream; a per-block rank table gives each stream's
//! position at the start of every 1 024-row block, so any block decodes
//! independently.

use std::sync::{Arc, Mutex};

use super::{
    codec::{corrupt, encode_value, put_bytes, put_u128, put_u32, put_u64, put_u8, Reader},
    encoding::{compress_ints, compressed_ints_len, decompress_ints, pack, signed_from_key, signed_key, write_byte_strings, write_floats, write_ints, ByteStrings, Floats, Ints, Region, INT_ZSTD},
};
use crate::{memory::{MemoryClass, MemoryGovernor, MemoryReservation}, model::{Number, Value}, storage::{FieldBounds, LoadCell, StorageResult}};

/// Rows per independently decodable block.
pub(super) const BLOCK: usize = 1024;

pub(super) const K_MISSING: u8 = 0;
pub(super) const K_NULL: u8 = 1;
pub(super) const K_FALSE: u8 = 2;
pub(super) const K_TRUE: u8 = 3;
pub(super) const K_SIGNED: u8 = 4;
pub(super) const K_UNSIGNED: u8 = 5;
pub(super) const K_FLOAT: u8 = 6;
pub(super) const K_STRING: u8 = 7;
pub(super) const K_NESTED: u8 = 8;
/// Days since 1970-01-01, a stream of signed integers.
pub(super) const K_DATE: u8 = 9;
/// Epoch milliseconds, a stream of signed integers.
pub(super) const K_TIMESTAMP: u8 = 10;
pub(super) const KINDS: usize = 11;
const STREAM_KINDS: [u8; 7] = [K_SIGNED, K_UNSIGNED, K_FLOAT, K_STRING, K_NESTED, K_DATE, K_TIMESTAMP];

const TAGS_CONST: u8 = 0;
const TAGS_SPARSE: u8 = 1;
const TAGS_PACKED: u8 = 2;

/// Per-field fact slots, in [`crate::model::PhysicalKind`] order.
pub(super) const FACTS: usize = 8;

#[must_use]
pub(super) const fn fact_index(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        Value::String(_) => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
        Value::Date(_) => 6,
        Value::Timestamp(_) => 7,
    }
}

/// The kind tag of a cell.
#[must_use]
pub(super) const fn cell_kind(cell: LoadCell<'_>) -> u8 {
    match cell {
        LoadCell::Missing => K_MISSING,
        LoadCell::Null => K_NULL,
        LoadCell::Bool(false) => K_FALSE,
        LoadCell::Bool(true) => K_TRUE,
        LoadCell::Signed(_) => K_SIGNED,
        LoadCell::Unsigned(_) => K_UNSIGNED,
        LoadCell::Float(_) => K_FLOAT,
        LoadCell::Str(_) => K_STRING,
        LoadCell::Nested(_) => K_NESTED,
        LoadCell::Date(_) => K_DATE,
        LoadCell::Timestamp(_) => K_TIMESTAMP,
    }
}

/// The fact slot of a present cell, as [`fact_index`] its value's.
#[must_use]
pub(super) const fn cell_fact(cell: LoadCell<'_>) -> usize {
    match cell {
        LoadCell::Missing | LoadCell::Null => 0,
        LoadCell::Bool(_) => 1,
        LoadCell::Signed(_) | LoadCell::Unsigned(_) | LoadCell::Float(_) => 2,
        LoadCell::Str(_) => 3,
        LoadCell::Nested(value) => fact_index(value),
        LoadCell::Date(_) => 6,
        LoadCell::Timestamp(_) => 7,
    }
}

/// Strings longer than this are not kept as chunk bounds.
const MAX_BOUND_BYTES: usize = 64;

/// What a reader can know of a chunk without decoding it.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct ChunkStats {
    /// Bit `k` set when some cell has kind `k` (`K_*`).
    pub(super) kinds: u16,
    pub(super) bounds: FieldBounds,
}

impl ChunkStats {
    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.kinds.to_le_bytes());
        let bounds = &self.bounds;
        let flags = u8::from(bounds.signed.is_some()) | u8::from(bounds.unsigned.is_some()) << 1 | u8::from(bounds.float.is_some()) << 2 | u8::from(bounds.string.is_some()) << 3 | u8::from(bounds.date.is_some()) << 4 | u8::from(bounds.timestamp.is_some()) << 5;
        put_u8(out, flags);
        if let Some((low, high)) = bounds.signed { put_u64(out, low as u64); put_u64(out, high as u64); }
        if let Some((low, high)) = bounds.unsigned { put_u64(out, low); put_u64(out, high); }
        if let Some((low, high)) = bounds.float { put_u64(out, low.to_bits()); put_u64(out, high.to_bits()); }
        if let Some((low, high)) = &bounds.string { put_bytes(out, low.as_bytes()); put_bytes(out, high.as_bytes()); }
        for (low, high) in [bounds.date, bounds.timestamp].into_iter().flatten() { put_u64(out, low as u64); put_u64(out, high as u64); }
    }

    pub(super) fn decode(reader: &mut Reader<'_>) -> StorageResult<Self> {
        let kinds = u16::from_le_bytes(reader.take(2)?.try_into().map_err(|_| corrupt("chunk kinds"))?);
        let flags = reader.u8()?;
        let mut bounds = FieldBounds::default();
        if flags & 1 != 0 { bounds.signed = Some((reader.u64()? as i64, reader.u64()? as i64)); }
        if flags & 2 != 0 { bounds.unsigned = Some((reader.u64()?, reader.u64()?)); }
        if flags & 4 != 0 { bounds.float = Some((f64::from_bits(reader.u64()?), f64::from_bits(reader.u64()?))); }
        if flags & 8 != 0 { bounds.string = Some((Arc::from(reader.str()?), Arc::from(reader.str()?))); }
        if flags & 16 != 0 { bounds.date = Some((reader.u64()? as i64, reader.u64()? as i64)); }
        if flags & 32 != 0 { bounds.timestamp = Some((reader.u64()? as i64, reader.u64()? as i64)); }
        Ok(Self { kinds, bounds })
    }
}

/// Encodes one column chunk; `cells[row]` is the field value of that row.
pub(super) fn write_column(cells: &[LoadCell<'_>], out: &mut Vec<u8>) -> ChunkStats {
    let rows = cells.len();
    let tags = cells.iter().map(|cell| cell_kind(*cell)).collect::<Vec<_>>();
    let mut counts = [0usize; KINDS];
    for tag in &tags {
        counts[*tag as usize] += 1;
    }
    let present = counts.iter().enumerate().filter(|(_, count)| **count > 0).fold(0u16, |mask, (kind, _)| mask | (1 << kind));
    let mut stats = ChunkStats { kinds: present, bounds: FieldBounds::default() };
    let mut long_string = false;
    for cell in cells {
        match cell {
            LoadCell::Str(text) if text.len() > MAX_BOUND_BYTES => long_string = true,
            cell => stats.bounds.add_cell(*cell),
        }
    }
    if long_string {
        stats.bounds.string = None;
    }
    let dominant = (0..KINDS).max_by_key(|kind| counts[*kind]).unwrap_or(0) as u8;
    let exceptions = rows - counts[dominant as usize];

    put_u32(out, rows as u32);
    if exceptions == 0 {
        put_u8(out, TAGS_CONST);
        put_u8(out, dominant);
    } else if exceptions * 10 < rows {
        put_u8(out, TAGS_SPARSE);
        put_u8(out, dominant);
        put_u32(out, exceptions as u32);
        for (row, tag) in tags.iter().enumerate().filter(|(_, tag)| **tag != dominant) {
            put_u32(out, row as u32);
            put_u8(out, *tag);
        }
    } else {
        put_u8(out, TAGS_PACKED);
        pack(tags.iter().map(|tag| u64::from(*tag)), rows, 4, out);
    }
    out.extend_from_slice(&present.to_le_bytes());

    let streams = STREAM_KINDS.iter().copied().filter(|kind| present & (1 << kind) != 0).collect::<Vec<_>>();
    for kind in &streams {
        put_u32(out, counts[*kind as usize] as u32);
    }
    if exceptions != 0 {
        let mut ranks = [0u32; KINDS];
        for (row, tag) in tags.iter().enumerate() {
            if row % BLOCK == 0 {
                for kind in &streams {
                    put_u32(out, ranks[*kind as usize]);
                }
            }
            ranks[*tag as usize] += 1;
        }
    }
    for kind in streams {
        let mut stream = Vec::new();
        let values = cells.iter().zip(&tags).filter(|(_, tag)| **tag == kind).map(|(cell, _)| *cell);
        match kind {
            K_SIGNED => write_ints(&values.filter_map(|cell| match cell { LoadCell::Signed(v) => Some(signed_key(v)), _ => None }).collect::<Vec<_>>(), &mut stream),
            K_UNSIGNED => write_ints(&values.filter_map(|cell| match cell { LoadCell::Unsigned(v) => Some(v), _ => None }).collect::<Vec<_>>(), &mut stream),
            K_FLOAT => write_floats(&values.filter_map(|cell| match cell { LoadCell::Float(v) => Some(v), _ => None }).collect::<Vec<_>>(), &mut stream),
            K_STRING => write_byte_strings(&values.filter_map(|cell| match cell { LoadCell::Str(text) => Some(text.as_bytes()), _ => None }).collect::<Vec<_>>(), true, &mut stream),
            K_DATE | K_TIMESTAMP => write_ints(&values.filter_map(|cell| match cell { LoadCell::Date(v) | LoadCell::Timestamp(v) => Some(signed_key(v)), _ => None }).collect::<Vec<_>>(), &mut stream),
            _ => {
                let encoded = values.filter_map(|cell| match cell { LoadCell::Nested(value) => { let mut bytes = Vec::new(); encode_value(&mut bytes, value); Some(bytes) } _ => None }).collect::<Vec<_>>();
                write_byte_strings(&encoded.iter().map(Vec::as_slice).collect::<Vec<_>>(), false, &mut stream);
            }
        }
        // Integers compressed whole when it pays ([`compress_ints`]).
        let stream = if matches!(kind, K_SIGNED | K_UNSIGNED | K_DATE | K_TIMESTAMP) { compress_ints(stream) } else { stream };
        put_u32(out, stream.len() as u32);
        out.extend_from_slice(&stream);
    }
    stats
}

/// Byte range of a string in the text of its column ([`ColumnReader::str`]).
pub(super) use crate::storage::TextSpan as Span;

/// A [`Span`] of a range of the text.
fn span_of((start, end): (usize, usize)) -> StorageResult<Span> {
    Ok(Span { start: u32::try_from(start).map_err(|_| corrupt("string range"))?, end: u32::try_from(end).map_err(|_| corrupt("string range"))? })
}

/// A decoded cell: a string is its span in its column's text, a nested value
/// borrows the mapped segment.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Cell<'a> {
    Missing,
    Null,
    Bool(bool),
    Signed(i64),
    Unsigned(u64),
    Float(f64),
    /// String with its dictionary code (`u32::MAX` when plain).
    Str(Span, u32),
    Nested(&'a [u8]),
    Date(i64),
    Timestamp(i64),
}

/// The text of a string stream: in the mapped segment, or decompressed and
/// shared ([`TextCache`]).
#[derive(Clone, Debug)]
enum Text<'a> {
    Mapped(&'a str),
    Shared(Arc<String>),
}

impl Text<'_> {
    fn as_str(&self) -> &str {
        match self { Self::Mapped(text) => text, Self::Shared(text) => text.as_str() }
    }
}

/// A chunk's key among a store's texts: (segment, group, field).
type TextKey = (u64, usize, usize);

/// A stream decompressed: a text, or an integer stream's bytes ([`IntStream`]).
#[derive(Clone, Debug)]
enum Shared {
    Text(Arc<String>),
    Ints(Arc<Vec<u8>>),
}

impl Shared {
    fn len(&self) -> usize { match self { Self::Text(text) => text.len(), Self::Ints(bytes) => bytes.len() } }
}

/// Decompressed texts of the chunks a store's scans and reads open, shared by every segment. Up to the
/// budget its governor gives ([`crate::MemoryProfileConfig::text_cache_bytes`], reserved as
/// [`MemoryClass::PageCache`]) a text stays until its segment goes; past it a text joins only the
/// latest ones, [`Self::RECENT`] in all. A scan wider than the budget keeps the share of its chunks
/// that fits instead of each chunk evicting the next, and repeated reads of a row group (identifier
/// lookups) still decompress each chunk once.
#[derive(Debug, Default)]
pub(super) struct TextCache {
    state: Mutex<Texts>,
}

#[derive(Debug, Default)]
struct Texts {
    /// By chunk and stream kind.
    kept: std::collections::HashMap<(TextKey, u8), Shared>,
    recent: std::collections::VecDeque<((TextKey, u8), Shared)>,
    /// Bytes `kept` may hold, and their reservation.
    budget: usize,
    reserved: Option<MemoryReservation>,
}

impl TextCache {
    /// Bytes of the latest texts kept past the budget.
    const RECENT: usize = 64 << 20;

    fn lock(&self) -> std::sync::MutexGuard<'_, Texts> { self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner) }

    /// Keeps texts within `governor`'s budget from now on, the texts kept so far dropped.
    pub(super) fn govern(&self, governor: &MemoryGovernor) {
        let mut texts = self.lock();
        texts.kept.clear();
        texts.budget = governor.profile().text_cache_bytes;
        texts.reserved = governor.reserve(MemoryClass::PageCache, 0).ok();
    }

    /// Drops the texts of a segment that goes.
    pub(super) fn forget(&self, segment: u64) {
        let mut texts = self.lock();
        let before = texts.kept.len();
        texts.recent.retain(|(key, _)| key.0 .0 != segment);
        if before == 0 { return; }
        let mut freed = 0;
        texts.kept.retain(|key, text| key.0 .0 != segment || { freed += text.len(); false });
        if let Some(reserved) = &mut texts.reserved { reserved.shrink_by(freed); }
    }

    fn get(&self, key: TextKey, make: impl FnOnce() -> StorageResult<String>) -> StorageResult<Arc<String>> {
        match self.shared((key, K_STRING), || Ok(Shared::Text(Arc::new(make()?))))? {
            Shared::Text(text) => Ok(text),
            Shared::Ints(_) => Err(corrupt("cached text")),
        }
    }

    /// The integer stream of `kind` of chunk `key`, decompressed by `make`.
    fn ints(&self, key: TextKey, kind: u8, make: impl FnOnce() -> StorageResult<Vec<u8>>) -> StorageResult<Arc<Vec<u8>>> {
        match self.shared((key, kind), || Ok(Shared::Ints(Arc::new(make()?))))? {
            Shared::Ints(bytes) => Ok(bytes),
            Shared::Text(_) => Err(corrupt("cached integers")),
        }
    }

    fn shared(&self, key: (TextKey, u8), make: impl FnOnce() -> StorageResult<Shared>) -> StorageResult<Shared> {
        {
            let texts = self.lock();
            if let Some(text) = texts.kept.get(&key).or_else(|| texts.recent.iter().find(|(known, _)| *known == key).map(|(_, text)| text)) {
                return Ok(text.clone());
            }
        }
        let text = make()?;
        let mut texts = self.lock();
        let texts = &mut *texts;
        let held = texts.reserved.as_ref().map_or(0, MemoryReservation::bytes);
        if held + text.len() <= texts.budget && texts.reserved.as_mut().is_some_and(|reserved| reserved.try_grow(text.len()).is_ok()) {
            // Another thread may have made the same text meanwhile.
            let known = texts.kept.insert(key, text.clone()).map_or(0, |known| known.len());
            if let Some(reserved) = &mut texts.reserved { reserved.shrink_by(known); }
        } else {
            texts.recent.push_front((key, text.clone()));
            let mut kept = 0;
            texts.recent.retain(|(_, text)| { kept += text.len(); kept <= Self::RECENT });
        }
        Ok(text)
    }
}

#[derive(Clone, Copy, Debug)]
enum Tags<'a> {
    Const(u8),
    Sparse { dominant: u8, exceptions: &'a [u8] },
    Packed(&'a [u8]),
}

/// Kind counts of a block up to a row, kept between reads of one column
/// ([`ColumnReader::get_ranked`]).
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct RankCursor {
    block: Option<usize>,
    row: usize,
    ranks: [usize; KINDS],
}

/// Random-access reader of one column chunk.
#[derive(Clone, Debug)]
pub(super) struct ColumnReader<'a> {
    rows: usize,
    tags: Tags<'a>,
    present: u16,
    ranks: &'a [u8],
    stream_count: usize,
    signed: Option<IntStream<'a>>,
    unsigned: Option<IntStream<'a>>,
    floats: Option<Floats<'a>>,
    strings: Option<ByteStrings<'a>>,
    /// `strings`' bytes, validated as UTF-8 (decompressed first) on the
    /// first block decode.
    text: std::cell::OnceCell<Text<'a>>,
    /// Spans of the dictionary entries of `strings`, found on the first block decode.
    dictionary: std::cell::OnceCell<Vec<Span>>,
    /// The dictionary entries themselves, when the text is read in place.
    mapped: std::cell::OnceCell<Option<Vec<&'a str>>>,
    /// The code of the empty dictionary entry ([`Self::empty_code`]).
    empty: std::cell::OnceCell<u32>,
    nested: Option<ByteStrings<'a>>,
    dates: Option<IntStream<'a>>,
    timestamps: Option<IntStream<'a>>,
    /// The integer streams decompressed, by [`Self::int_slot`], on their first read.
    unpacked: [std::cell::OnceCell<Arc<Vec<u8>>>; 4],
    /// Where the decompressed text is shared, and this chunk's key there.
    texts: Option<(&'a TextCache, TextKey)>,
}

/// An integer stream: read in place, or compressed whole ([`INT_ZSTD`]), its `count` values read once
/// decompressed ([`ColumnReader::ints`]).
#[derive(Clone, Copy, Debug)]
enum IntStream<'a> {
    Mapped(Ints<'a>),
    Compressed { bytes: &'a [u8], count: usize },
}

impl<'a> IntStream<'a> {
    fn read(bytes: &'a [u8], count: usize) -> StorageResult<Self> {
        if bytes.first() == Some(&INT_ZSTD) {
            return Ok(Self::Compressed { bytes, count });
        }
        Ints::read(&mut Reader::new(bytes), count).map(Self::Mapped)
    }
}

impl<'a> ColumnReader<'a> {
    pub(super) fn open(bytes: &'a [u8]) -> StorageResult<Self> {
        let mut reader = Reader::new(bytes);
        let rows = reader.u32()? as usize;
        let tags = match reader.u8()? {
            TAGS_CONST => Tags::Const(reader.u8()?),
            TAGS_SPARSE => {
                let dominant = reader.u8()?;
                let count = reader.u32()? as usize;
                Tags::Sparse { dominant, exceptions: reader.take(count.checked_mul(5).ok_or_else(|| corrupt("tag exceptions"))?)? }
            }
            TAGS_PACKED => Tags::Packed(reader.take((rows * 4).div_ceil(8) + 16)?),
            _ => return Err(corrupt("tag mode")),
        };
        let present = u16::from_le_bytes(reader.take(2)?.try_into().map_err(|_| corrupt("kinds"))?);
        let streams = STREAM_KINDS.iter().copied().filter(|kind| present & (1 << kind) != 0).collect::<Vec<_>>();
        let mut counts = [0usize; KINDS];
        for kind in &streams {
            counts[*kind as usize] = reader.u32()? as usize;
        }
        if counts.iter().sum::<usize>() > rows {
            return Err(corrupt("kind counts"));
        }
        let ranks = if matches!(tags, Tags::Const(_)) { &[][..] } else { reader.take(rows.div_ceil(BLOCK) * streams.len() * 4)? };
        let mut column = Self { rows, tags, present, ranks, stream_count: streams.len(), signed: None, unsigned: None, floats: None, strings: None, text: std::cell::OnceCell::new(), dictionary: std::cell::OnceCell::new(), mapped: std::cell::OnceCell::new(), empty: std::cell::OnceCell::new(), nested: None, dates: None, timestamps: None, unpacked: Default::default(), texts: None };
        for kind in streams {
            let len = reader.u32()? as usize;
            let mut stream = Reader::new(reader.take(len)?);
            let count = counts[kind as usize];
            match kind {
                K_SIGNED => column.signed = Some(IntStream::read(stream.take(len)?, count)?),
                K_UNSIGNED => column.unsigned = Some(IntStream::read(stream.take(len)?, count)?),
                K_FLOAT => column.floats = Some(Floats::read(&mut stream, count)?),
                K_STRING => column.strings = Some(ByteStrings::read(&mut stream, count)?),
                K_DATE => column.dates = Some(IntStream::read(stream.take(len)?, count)?),
                K_TIMESTAMP => column.timestamps = Some(IntStream::read(stream.take(len)?, count)?),
                _ => column.nested = Some(ByteStrings::read(&mut stream, count)?),
            }
        }
        Ok(column)
    }

    /// The integer stream of `kind`, and its place in [`Self::unpacked`].
    const fn int_slot(&self, kind: u8) -> (Option<IntStream<'a>>, usize) {
        match kind { K_SIGNED => (self.signed, 0), K_UNSIGNED => (self.unsigned, 1), K_DATE => (self.dates, 2), K_TIMESTAMP => (self.timestamps, 3), _ => (None, 0) }
    }

    /// The integer stream of `kind`: in place, or decompressed on its first read (shared through
    /// [`Self::with_texts`]), checked then, read again unchecked.
    fn ints(&self, kind: u8) -> StorageResult<Option<Ints<'_>>> {
        let (stream, slot) = self.int_slot(kind);
        let (bytes, count) = match stream {
            None => return Ok(None),
            Some(IntStream::Mapped(ints)) => return Ok(Some(ints)),
            Some(IntStream::Compressed { bytes, count }) => (bytes, count),
        };
        let unpacked = match self.unpacked[slot].get() {
            Some(unpacked) => unpacked,
            None => {
                let make = || { let stream = decompress_ints(bytes)?; Ints::read(&mut Reader::new(&stream), count)?; Ok(stream) };
                let stream = match self.texts { Some((texts, key)) => texts.ints(key, kind, make)?, None => Arc::new(make()?) };
                self.unpacked[slot].get_or_init(|| stream)
            }
        };
        Ints::read_checked(&mut Reader::new(unpacked), count, false).map(Some)
    }

    /// The reader sharing its decompressed text in `texts` under `key`.
    #[must_use]
    pub(super) const fn with_texts(mut self, texts: &'a TextCache, key: TextKey) -> Self {
        self.texts = Some((texts, key));
        self
    }

    #[must_use]
    pub(super) const fn rows(&self) -> usize { self.rows }

    /// The string at `span` of this column's text.
    #[inline]
    pub(super) fn str(&self, span: Span) -> StorageResult<&str> {
        if let Some(text) = self.text.get() {
            return text.as_str().get(span.range()).ok_or_else(|| corrupt("string range"));
        }
        match self.strings.ok_or_else(|| corrupt("string stream"))?.region().raw() {
            // A lone read of a text in place validates only its own string.
            Some(region) => std::str::from_utf8(region.get(span.range()).ok_or_else(|| corrupt("string range"))?).map_err(|_| corrupt("string utf-8")),
            None => self.text()?.get(span.range()).ok_or_else(|| corrupt("string range")),
        }
    }

    #[inline]
    fn tag(&self, row: usize) -> u8 {
        match self.tags {
            Tags::Const(kind) => kind,
            Tags::Sparse { dominant, exceptions } => {
                let (mut low, mut high) = (0usize, exceptions.len() / 5);
                while low < high {
                    let middle = (low + high) / 2;
                    let at = exception_row(exceptions, middle);
                    if at < row { low = middle + 1 } else if at > row { high = middle } else { return exceptions[middle * 5 + 4] }
                }
                dominant
            }
            Tags::Packed(bytes) => (bytes.get(row / 2).copied().unwrap_or(0) >> ((row % 2) * 4)) & 0x0F,
        }
    }

    fn ranks_at(&self, block: usize) -> [usize; KINDS] {
        let mut ranks = [0usize; KINDS];
        let mut at = block * self.stream_count * 4;
        for kind in STREAM_KINDS.iter().filter(|kind| self.present & (1 << **kind) != 0) {
            ranks[*kind as usize] = self.ranks.get(at..at + 4).map_or(0, |b| u32::from_le_bytes(b.try_into().unwrap_or([0; 4])) as usize);
            at += 4;
        }
        ranks
    }

    #[inline]
    fn cell(&self, kind: u8, rank: usize) -> StorageResult<Cell<'a>> {
        Ok(match kind {
            K_MISSING => Cell::Missing,
            K_NULL => Cell::Null,
            K_FALSE => Cell::Bool(false),
            K_TRUE => Cell::Bool(true),
            K_SIGNED => Cell::Signed(signed_from_key(self.ints(K_SIGNED)?.ok_or_else(|| corrupt("signed stream"))?.get(rank))),
            K_UNSIGNED => Cell::Unsigned(self.ints(K_UNSIGNED)?.ok_or_else(|| corrupt("unsigned stream"))?.get(rank)),
            K_FLOAT => Cell::Float(self.floats.ok_or_else(|| corrupt("float stream"))?.get(rank)),
            K_STRING => {
                let strings = self.strings.ok_or_else(|| corrupt("string stream"))?;
                let code = strings.code(rank);
                if let (Some(code), Some(dictionary)) = (code, self.dictionary.get()) {
                    return Ok(Cell::Str(dictionary.get(code).copied().ok_or_else(|| corrupt("dictionary code"))?, code as u32));
                }
                Cell::Str(span_of(strings.range(rank))?, code.map_or(u32::MAX, |code| code as u32))
            }
            K_NESTED => Cell::Nested(self.nested.ok_or_else(|| corrupt("nested stream"))?.get(rank)?),
            K_DATE => Cell::Date(signed_from_key(self.ints(K_DATE)?.ok_or_else(|| corrupt("date stream"))?.get(rank))),
            K_TIMESTAMP => Cell::Timestamp(signed_from_key(self.ints(K_TIMESTAMP)?.ok_or_else(|| corrupt("timestamp stream"))?.get(rank))),
            _ => return Err(corrupt("cell kind")),
        })
    }

    /// Decodes rows `[block * BLOCK, block * BLOCK + out.len())`.
    pub(super) fn decode_block(&self, block: usize, out: &mut [Cell<'a>], scratch: &mut Scratch) -> StorageResult<()> {
        let start = block * BLOCK;
        let len = out.len();
        if start + len > self.rows {
            return Err(corrupt("block range"));
        }
        if self.strings.is_some() {
            self.text()?;
        }
        if let Tags::Const(kind) = self.tags {
            return self.decode_const(kind, start, out, scratch);
        }
        let mut ranks = self.ranks_at(block);
        match self.tags {
            Tags::Sparse { dominant, exceptions } => {
                // The block's exceptions with their ranks; the dominant cells decoded at once into the front of `out`,
                // then spread from the back to their rows around the exceptions.
                let mut spread = Vec::new();
                let mut at = lower_exception(exceptions, start);
                while at * 5 < exceptions.len() && exception_row(exceptions, at) < start + len {
                    let kind = exceptions[at * 5 + 4];
                    spread.push((exception_row(exceptions, at) - start, self.cell(kind, ranks[kind as usize % KINDS])?));
                    ranks[kind as usize % KINDS] += 1;
                    at += 1;
                }
                let mut dominants = len - spread.len();
                self.decode_const(dominant, ranks[dominant as usize % KINDS], &mut out[..dominants], scratch)?;
                for row in (0..len).rev() {
                    match spread.last() {
                        Some((exception, cell)) if *exception == row => {
                            out[row] = *cell;
                            spread.pop();
                        }
                        _ => {
                            dominants -= 1;
                            out[row] = out[dominants];
                        }
                    }
                }
            }
            _ => {
                // Mixed kinds: each kind's cells decoded at once, kind after kind, then taken in row order.
                let kinds = (start..start + len).map(|row| self.tag(row) as usize).collect::<Vec<_>>();
                if kinds.iter().any(|kind| *kind >= KINDS) {
                    return Err(corrupt("cell kind"));
                }
                let mut at = [0usize; KINDS];
                kinds.iter().for_each(|kind| at[*kind] += 1);
                let mut decoded = vec![Cell::Missing; len];
                let mut from = 0;
                for (kind, slot) in at.iter_mut().enumerate() {
                    let count = std::mem::replace(slot, from);
                    if count > 0 {
                        self.decode_const(kind as u8, ranks[kind], &mut decoded[from..from + count], scratch)?;
                        from += count;
                    }
                }
                for (slot, kind) in out.iter_mut().zip(&kinds) {
                    *slot = decoded[at[*kind]];
                    at[*kind] += 1;
                }
            }
        }
        Ok(())
    }

    fn decode_const(&self, kind: u8, start: usize, out: &mut [Cell<'a>], scratch: &mut Scratch) -> StorageResult<()> {
        let len = out.len();
        match kind {
            K_SIGNED | K_UNSIGNED | K_DATE | K_TIMESTAMP => {
                let stream = self.ints(kind)?.ok_or_else(|| corrupt("integer stream"))?;
                let ints = &mut scratch.ints[..len];
                stream.decode(start, ints);
                for (slot, value) in out.iter_mut().zip(ints.iter()) {
                    *slot = match kind { K_SIGNED => Cell::Signed(signed_from_key(*value)), K_DATE => Cell::Date(signed_from_key(*value)), K_TIMESTAMP => Cell::Timestamp(signed_from_key(*value)), _ => Cell::Unsigned(*value) };
                }
            }
            K_FLOAT => {
                let stream = self.floats.ok_or_else(|| corrupt("float stream"))?;
                let (ints, floats) = (&mut scratch.ints[..len], &mut scratch.floats[..len]);
                stream.decode(start, ints, floats, None);
                for (slot, value) in out.iter_mut().zip(floats.iter()) {
                    *slot = Cell::Float(*value);
                }
            }
            K_STRING if self.strings.is_some_and(|strings| strings.dictionary_len() > 0) => {
                let dictionary = self.dictionary()?;
                let strings = self.strings.ok_or_else(|| corrupt("string stream"))?;
                let codes = &mut scratch.ints[..len];
                strings.codes(start, codes);
                for (slot, code) in out.iter_mut().zip(codes.iter()) {
                    *slot = Cell::Str(dictionary.get(*code as usize).copied().ok_or_else(|| corrupt("dictionary code"))?, *code as u32);
                }
            }
            K_STRING | K_NESTED => {
                for (offset, slot) in out.iter_mut().enumerate() {
                    *slot = self.cell(kind, start + offset)?;
                }
            }
            _ => out.fill(self.cell(kind, 0)?),
        }
        Ok(())
    }

    /// Kind of every cell of rows `[start, start + len)` when they share one
    /// that [`TypedBlock`] holds (signed, unsigned, float, string).
    fn uniform_kind(&self, start: usize, len: usize) -> Option<u8> {
        let kind = match self.tags {
            Tags::Const(kind) => kind,
            Tags::Sparse { dominant, exceptions } => {
                let next = lower_exception(exceptions, start);
                if next * 5 < exceptions.len() && exception_row(exceptions, next) < start + len {
                    return None;
                }
                dominant
            }
            Tags::Packed(_) => return None,
        };
        matches!(kind, K_SIGNED | K_UNSIGNED | K_FLOAT | K_STRING | K_DATE | K_TIMESTAMP).then_some(kind)
    }

    /// Whether rows `[block * BLOCK, block * BLOCK + len)` share one scalar
    /// kind (none lacks the field).
    pub(super) fn uniform(&self, block: usize, len: usize) -> bool {
        self.uniform_kind(block * BLOCK, len).is_some()
    }

    /// Decodes rows `[block * BLOCK, block * BLOCK + len)` into `out` when
    /// they share one kind; returns `false` (and leaves `out` unspecified)
    /// otherwise.
    /// `number_codes`: also the dictionary codes of number cells.
    pub(super) fn decode_typed(&self, block: usize, len: usize, out: &mut TypedBlock, scratch: &mut Scratch, number_codes: bool) -> StorageResult<bool> {
        let start = block * BLOCK;
        if start + len > self.rows {
            return Err(corrupt("block range"));
        }
        let Some(kind) = self.uniform_kind(start, len) else { return Ok(false) };
        // Position in the kind's stream of the block's first row.
        let rank = if matches!(self.tags, Tags::Const(_)) { start } else { self.ranks_at(block)[kind as usize] };
        out.kind = kind;
        out.codes.clear();
        // Number streams under a dictionary give their codes, as strings do.
        match kind {
            K_SIGNED | K_DATE | K_TIMESTAMP => {
                out.signed.resize(len, 0);
                self.ints(kind)?.ok_or_else(|| corrupt("signed stream"))?.decode_map(rank, &mut scratch.ints, &mut out.signed, number_codes.then_some(&mut out.codes), signed_from_key);
            }
            K_UNSIGNED => {
                out.unsigned.resize(len, 0);
                self.ints(K_UNSIGNED)?.ok_or_else(|| corrupt("unsigned stream"))?.decode_map(rank, &mut scratch.ints, &mut out.unsigned, number_codes.then_some(&mut out.codes), |value| value);
            }
            K_FLOAT => {
                out.floats.resize(len, 0.0);
                self.floats.ok_or_else(|| corrupt("float stream"))?.decode(rank, &mut scratch.ints, &mut out.floats, number_codes.then_some(&mut out.codes));
            }
            _ => {
                let strings = self.strings.ok_or_else(|| corrupt("string stream"))?;
                out.strings.clear();
                if strings.dictionary_len() > 0 {
                    // Entries are checked against the text when read ([`Self::mapped_dictionary`]).
                    let codes = &mut scratch.ints[..len];
                    strings.codes(rank, codes);
                    if codes.iter().any(|code| *code as usize >= strings.dictionary_len()) {
                        return Err(corrupt("dictionary code"));
                    }
                    out.codes.extend(codes.iter().map(|code| *code as u32));
                } else {
                    // Spans are checked against the text when read ([`Self::text_at`]).
                    for position in rank..rank + len {
                        out.strings.push(span_of(strings.range(position))?);
                    }
                }
            }
        }
        Ok(true)
    }

    /// Whether some number of the chunk lies within `low..=high`, every one a signed integer listed by its
    /// dictionary (or one value); `None` otherwise ([`crate::storage::GroupValues::any_signed`]).
    pub(super) fn any_signed(&self, low: i64, high: i64) -> Option<bool> {
        if self.unsigned.is_some() || self.floats.is_some() {
            return None;
        }
        self.ints(K_SIGNED).ok()??.any_within(signed_key(low), signed_key(high))
    }

    /// Every string of the chunk, when they all come from its dictionary.
    pub(super) fn dictionary_strings(&self) -> StorageResult<Option<Vec<&str>>> {
        if !self.strings.is_some_and(|strings| strings.dictionary_len() > 0) {
            return Ok(None);
        }
        if let Some(mapped) = self.mapped_dictionary()? {
            return Ok(Some(mapped.to_vec()));
        }
        let (dictionary, text) = (self.dictionary()?, self.text()?);
        Ok(Some(dictionary.iter().map(|span| &text[span.range()]).collect()))
    }

    /// The dictionary entries, found once, when the text is read in place
    /// (a decompressed text is resolved span by span instead).
    pub(super) fn mapped_dictionary(&self) -> StorageResult<Option<&[&'a str]>> {
        if let Some(mapped) = self.mapped.get() {
            return Ok(mapped.as_deref());
        }
        let strings = self.strings.filter(|strings| strings.dictionary_len() > 0);
        let mapped = match strings.map(|_| self.text()).transpose()?.and(self.text.get()) {
            Some(Text::Mapped(text)) => {
                let strings = strings.ok_or_else(|| corrupt("string stream"))?;
                Some((0..strings.dictionary_len()).map(|code| { let range = strings.entry_range(code); text.get(range.0..range.1).ok_or_else(|| corrupt("dictionary range")) }).collect::<StorageResult<Vec<_>>>()?)
            }
            _ => None,
        };
        Ok(self.mapped.get_or_init(|| mapped).as_deref())
    }

    /// The code of the dictionary's empty string, from the lengths of its entries alone (no text is read),
    /// [`crate::storage::BlockCodes::NONE`] when it holds none.
    pub(super) fn empty_code(&self) -> u32 {
        *self.empty.get_or_init(|| self.strings.and_then(|strings| (0..strings.dictionary_len()).find(|code| { let (start, end) = strings.entry_range(*code); start == end })).map_or(crate::storage::BlockCodes::NONE, |code| code as u32))
    }

    /// The text of each entry of the dictionary, `None` when the strings have none.
    pub(super) fn dictionary_texts(&self) -> StorageResult<Option<crate::storage::DictionaryTexts<'_>>> {
        if !self.strings.is_some_and(|strings| strings.dictionary_len() > 0) {
            return Ok(None);
        }
        Ok(Some(crate::storage::DictionaryTexts { spans: self.dictionary()?, text: self.text()? }))
    }

    /// The text when it is decompressed and shared ([`Text::Shared`]), read first (a text read in place is never
    /// shared).
    pub(super) fn shared_text(&self) -> StorageResult<Option<&Arc<String>>> {
        if self.strings.is_some_and(|strings| matches!(strings.region(), Region::Compressed { .. })) {
            self.text()?;
        }
        Ok(match self.text.get() { Some(Text::Shared(text)) => Some(text), _ => None })
    }

    /// The spans of the dictionary entries, each checked against the text.
    pub(super) fn dictionary(&self) -> StorageResult<&[Span]> {
        if let Some(dictionary) = self.dictionary.get() {
            return Ok(dictionary);
        }
        let strings = self.strings.ok_or_else(|| corrupt("string stream"))?;
        let text = self.text()?;
        let dictionary = (0..strings.dictionary_len()).map(|code| { let range = strings.entry_range(code); text.get(range.0..range.1).ok_or_else(|| corrupt("dictionary range"))?; span_of(range) }).collect::<StorageResult<Vec<_>>>()?;
        Ok(self.dictionary.get_or_init(|| dictionary))
    }

    /// The text holding the bytes `range` of the string stream, and where it
    /// starts: a text read in place and not yet validated is validated
    /// only there (a block's strings, while they are in cache).
    pub(super) fn text_at(&self, range: std::ops::Range<usize>) -> StorageResult<(&str, usize)> {
        if let Some(text) = self.text.get() {
            return Ok((text.as_str(), 0));
        }
        match self.strings.ok_or_else(|| corrupt("string stream"))?.region().raw() {
            Some(bytes) => Ok((std::str::from_utf8(bytes.get(range.clone()).ok_or_else(|| corrupt("string range"))?).map_err(|_| corrupt("string utf-8"))?, range.start)),
            None => Ok((self.text()?, 0)),
        }
    }

    /// The bytes its compressed streams gain decompressed.
    #[must_use]
    pub(super) fn expanded_bytes(&self) -> u64 {
        let texts = [self.strings, self.nested].into_iter().flatten().map(|stream| match stream.region() { Region::Compressed { bytes, raw } => (raw as u64).saturating_sub(bytes.len() as u64), Region::Raw(_) => 0 });
        let ints = [self.signed, self.unsigned, self.dates, self.timestamps].into_iter().flatten().map(|stream| match stream { IntStream::Compressed { bytes, .. } => compressed_ints_len(bytes).saturating_sub(bytes.len() as u64), IntStream::Mapped(_) => 0 });
        texts.chain(ints).sum()
    }

    /// The text of the string stream: validated in place, or decompressed
    /// (shared through [`Self::with_texts`]).
    pub(super) fn text(&self) -> StorageResult<&str> {
        if let Some(text) = self.text.get() {
            return Ok(text.as_str());
        }
        let region = self.strings.ok_or_else(|| corrupt("string stream"))?.region();
        let text = match region {
            Region::Raw(bytes) => Text::Mapped(std::str::from_utf8(bytes).map_err(|_| corrupt("string utf-8"))?),
            Region::Compressed { .. } => {
                let make = || String::from_utf8(region.decompress()?).map_err(|_| corrupt("string utf-8"));
                Text::Shared(match self.texts { Some((texts, key)) => texts.get(key, make)?, None => Arc::new(make()?) })
            }
        };
        Ok(self.text.get_or_init(|| text).as_str())
    }

    /// [`fact_index`] of a row's value (`None` when missing), decoding
    /// only a nested value.
    pub(super) fn fact(&self, row: usize, cursor: &mut RankCursor) -> StorageResult<Option<usize>> {
        Ok(match self.tag(row) {
            K_MISSING => None,
            K_NULL => Some(0),
            K_FALSE | K_TRUE => Some(1),
            K_STRING => Some(3),
            K_NESTED => cell_value(self.get_ranked(row, cursor)?, Some(self), None)?.as_ref().map(fact_index),
            _ => Some(2),
        })
    }

    /// Decodes one row, counting the kinds before it from where `cursor`
    /// stopped when it is in the same block: ascending rows of a block cost
    /// one pass over its tags.
    pub(super) fn get_ranked(&self, row: usize, cursor: &mut RankCursor) -> StorageResult<Cell<'a>> {
        if row >= self.rows {
            return Err(corrupt("row out of range"));
        }
        let kind = self.tag(row);
        if let Tags::Const(_) = self.tags {
            return self.cell(kind, row);
        }
        let block = row / BLOCK;
        if cursor.block != Some(block) || cursor.row > row {
            *cursor = RankCursor { block: Some(block), row: block * BLOCK, ranks: self.ranks_at(block) };
        }
        for earlier in cursor.row..row {
            cursor.ranks[self.tag(earlier) as usize % KINDS] += 1;
        }
        cursor.row = row;
        self.cell(kind, cursor.ranks[kind as usize % KINDS])
    }
}

#[inline]
fn exception_row(exceptions: &[u8], at: usize) -> usize {
    u32::from_le_bytes(exceptions[at * 5..at * 5 + 4].try_into().unwrap_or([0; 4])) as usize
}

fn lower_exception(exceptions: &[u8], row: usize) -> usize { crate::helpers::partition_point(exceptions.len() / 5, |at| exception_row(exceptions, at) < row) }

/// One block of one column decoded into a slice of its single kind
/// ([`ColumnReader::decode_typed`]); only the slice of `kind` is valid.
#[derive(Debug, Default)]
pub(super) struct TypedBlock {
    pub(super) kind: u8,
    /// Integers of signed, date and timestamp kinds.
    pub(super) signed: Vec<i64>,
    pub(super) unsigned: Vec<u64>,
    pub(super) floats: Vec<f64>,
    /// Spans of the strings in their column's text ([`ColumnReader::str`]),
    /// when they come without a dictionary (else `codes` give them).
    pub(super) strings: Vec<Span>,
    /// Dictionary codes of the values (empty without a dictionary).
    pub(super) codes: Vec<u32>,
}

impl TypedBlock {
    /// Keeps the rows at `live` (ascending offsets).
    pub(super) fn retain(&mut self, live: &[usize]) {
        fn keep<T: Copy>(values: &mut Vec<T>, live: &[usize]) {
            if values.is_empty() {
                return;
            }
            for (to, from) in live.iter().enumerate() {
                values[to] = values[*from];
            }
            values.truncate(live.len());
        }
        match self.kind {
            K_SIGNED | K_DATE | K_TIMESTAMP => keep(&mut self.signed, live),
            K_UNSIGNED => keep(&mut self.unsigned, live),
            K_FLOAT => keep(&mut self.floats, live),
            _ => keep(&mut self.strings, live),
        }
        keep(&mut self.codes, live);
    }
}

/// Reusable decode buffers of one block, and the last identifier block
/// [`IdsReader::find`] decoded, keyed by where its reader's bytes live
/// (they outlive the scratch: both live under one state).
#[derive(Debug)]
pub(super) struct Scratch {
    ints: Vec<u64>,
    lows: Vec<u64>,
    floats: Vec<f64>,
    /// The identifier blocks decoded last, each with its chunk's anchors and its block, replaced in turn: rows looked
    /// up in ascending order through segments whose ranges overlap (a delta flushed beside the rows it replaced)
    /// decode each block of each once, instead of again at every row.
    ids: Vec<((usize, usize), Vec<u128>)>,
    ids_next: usize,
}

/// Identifier blocks a [`Scratch`] keeps decoded.
const ID_BLOCKS: usize = 4;

impl Default for Scratch {
    fn default() -> Self { Self { ints: vec![0; BLOCK], lows: vec![0; BLOCK], floats: vec![0.0; BLOCK], ids: Vec::new(), ids_next: 0 } }
}

impl Scratch {
    /// The row of `id` in the identifier chunk `chunk`, when its block is one decoded last (`Some(None)`: not there).
    pub(super) fn find_in_block(&self, chunk: &[u8], id: u128) -> Option<Option<usize>> {
        let range = chunk.as_ptr_range();
        self.ids.iter().find(|((anchors, _), ids)| (range.start as usize..range.end as usize).contains(anchors) && ids.first() <= Some(&id) && Some(&id) <= ids.last())
            .map(|((_, block), ids)| ids.binary_search(&id).ok().map(|offset| block * BLOCK + offset))
    }
}

const IDS_DELTA: u8 = 0;
const IDS_RAW: u8 = 1;
const IDS_SPLIT: u8 = 2;

/// Encodes strictly increasing identifiers: block anchors, then the deltas
/// when each fits 64 bits, else the high halves as deltas within each block
/// and the low halves as values (two integer streams).
pub(super) fn write_ids(ids: &[u128], out: &mut Vec<u8>) {
    let deltas = ids.iter().enumerate().map(|(row, id)| if row % BLOCK == 0 { Some(0) } else { u64::try_from(id - ids[row - 1]).ok() }).collect::<Option<Vec<_>>>();
    put_u8(out, if deltas.is_some() { IDS_DELTA } else { IDS_SPLIT });
    put_u32(out, ids.len() as u32);
    for id in ids.iter().step_by(BLOCK) {
        put_u128(out, *id);
    }
    match deltas {
        Some(deltas) => write_ints(&deltas, out),
        None => {
            let high = |id: u128| (id >> 64) as u64;
            write_ints(&ids.iter().enumerate().map(|(row, id)| if row % BLOCK == 0 { 0 } else { high(*id) - high(ids[row - 1]) }).collect::<Vec<_>>(), out);
            write_ints(&ids.iter().map(|id| *id as u64).collect::<Vec<_>>(), out);
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum IdStreams<'a> {
    Delta(Ints<'a>),
    Split { high: Ints<'a>, low: Ints<'a> },
    Raw(&'a [u8]),
}

/// Reader of an identifier chunk.
#[derive(Clone, Copy, Debug)]
pub(super) struct IdsReader<'a> {
    rows: usize,
    anchors: &'a [u8],
    streams: IdStreams<'a>,
}

impl<'a> IdsReader<'a> {
    pub(super) fn open(bytes: &'a [u8]) -> StorageResult<Self> {
        let mut reader = Reader::new(bytes);
        let mode = reader.u8()?;
        let rows = reader.u32()? as usize;
        let anchors = reader.take(rows.div_ceil(BLOCK) * 16)?;
        let streams = match mode {
            IDS_DELTA => IdStreams::Delta(Ints::read(&mut reader, rows)?),
            IDS_SPLIT => IdStreams::Split { high: Ints::read(&mut reader, rows)?, low: Ints::read(&mut reader, rows)? },
            IDS_RAW => IdStreams::Raw(reader.take(rows * 16)?),
            _ => return Err(corrupt("identifier mode")),
        };
        Ok(Self { rows, anchors, streams })
    }

    #[must_use]
    pub(super) const fn rows(&self) -> usize { self.rows }

    #[inline]
    fn anchor(&self, block: usize) -> u128 {
        self.anchors.get(block * 16..block * 16 + 16).map_or(0, |b| u128::from_le_bytes(b.try_into().unwrap_or([0; 16])))
    }

    /// Decodes the identifiers of one block into `out` (cleared first).
    pub(super) fn decode_block(&self, block: usize, out: &mut Vec<u128>, scratch: &mut Scratch) {
        out.clear();
        let start = block * BLOCK;
        let len = BLOCK.min(self.rows.saturating_sub(start));
        match self.streams {
            IdStreams::Delta(deltas) => {
                let ints = &mut scratch.ints[..len];
                deltas.decode(start, ints);
                let mut id = self.anchor(block);
                for delta in ints.iter() {
                    id = id.wrapping_add(u128::from(*delta));
                    out.push(id);
                }
            }
            IdStreams::Split { high, low } => {
                let (highs, lows) = (&mut scratch.ints[..len], &mut scratch.lows[..len]);
                high.decode(start, highs);
                low.decode(start, lows);
                let mut at = (self.anchor(block) >> 64) as u64;
                out.extend(highs.iter().zip(lows.iter()).map(|(delta, low)| {
                    at = at.wrapping_add(*delta);
                    u128::from(at) << 64 | u128::from(*low)
                }));
            }
            IdStreams::Raw(raw) => out.extend(raw[start * 16..(start + len) * 16].chunks_exact(16).map(|b| u128::from_le_bytes(b.try_into().unwrap_or([0; 16])))),
        }
    }

    /// Block whose identifier range can hold `id`, if any.
    pub(super) fn block_of(&self, id: u128) -> Option<usize> {
        crate::helpers::partition_point(self.rows.div_ceil(BLOCK), |block| self.anchor(block) <= id).checked_sub(1)
    }

    /// Row holding `id`, if any: ascending identifiers decode each block once.
    pub(super) fn find(&self, id: u128, scratch: &mut Scratch) -> Option<usize> {
        let block = self.block_of(id)?;
        let at = (self.anchors.as_ptr() as usize, block);
        let slot = match scratch.ids.iter().position(|(kept, _)| *kept == at) {
            Some(slot) => slot,
            None => {
                let slot = if scratch.ids.len() < ID_BLOCKS { scratch.ids.push((at, Vec::with_capacity(BLOCK))); scratch.ids.len() - 1 } else { (scratch.ids_next + 1) % ID_BLOCKS };
                scratch.ids_next = slot;
                let mut ids = std::mem::take(&mut scratch.ids[slot].1);
                self.decode_block(block, &mut ids, scratch);
                scratch.ids[slot] = (at, ids);
                slot
            }
        };
        scratch.ids[slot].1.binary_search(&id).ok().map(|offset| block * BLOCK + offset)
    }
}

/// Owned conversion of a cell decoded from `column` (`None` for a missing field).
pub(super) fn cell_value(cell: Cell<'_>, column: Option<&ColumnReader<'_>>, strings: Option<&mut StringCache>) -> StorageResult<Option<Value>> {
    Ok(Some(match cell {
        Cell::Missing => return Ok(None),
        Cell::Null => Value::Null,
        Cell::Bool(value) => Value::Bool(value),
        Cell::Signed(value) => Value::Number(Number::Signed(value)),
        Cell::Unsigned(value) => Value::Number(Number::Unsigned(value)),
        Cell::Float(value) => Value::Number(Number::Float(value)),
        Cell::Str(span, code) => {
            let text = column.ok_or_else(|| corrupt("string reader"))?.str(span)?;
            Value::String(match strings {
                Some(cache) if code != u32::MAX => cache.get(code, text),
                _ => Arc::from(text),
            })
        }
        Cell::Nested(bytes) => super::codec::decode_value(&mut Reader::new(bytes))?,
        Cell::Date(days) => Value::Date(days),
        Cell::Timestamp(millis) => Value::Timestamp(millis),
    }))
}

/// Shares one `Arc<str>` per dictionary code within a chunk.
#[derive(Debug, Default)]
pub(super) struct StringCache {
    entries: Vec<Option<Arc<str>>>,
}

impl StringCache {
    pub(super) fn clear(&mut self) { self.entries.clear(); }

    fn get(&mut self, code: u32, text: &str) -> Arc<str> {
        let code = code as usize;
        if code >= self.entries.len() {
            if code > 1 << 20 {
                return Arc::from(text);
            }
            self.entries.resize(code + 1, None);
        }
        self.entries[code].get_or_insert_with(|| Arc::from(text)).clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(cells: &[Option<Value>]) {
        let refs = cells.iter().map(|cell| LoadCell::from(cell.as_ref())).collect::<Vec<_>>();
        let mut out = Vec::new();
        write_column(&refs, &mut out);
        let column = ColumnReader::open(&out).unwrap();
        let mut scratch = Scratch::default();
        for block in 0..cells.len().div_ceil(BLOCK) {
            let len = BLOCK.min(cells.len() - block * BLOCK);
            let mut decoded = vec![Cell::Missing; len];
            column.decode_block(block, &mut decoded, &mut scratch).unwrap();
            for (offset, cell) in decoded.into_iter().enumerate() {
                let row = block * BLOCK + offset;
                assert_eq!(cell_value(cell, Some(&column), None).unwrap(), cells[row], "row {row}");
                assert_eq!(cell_value(column.get_ranked(row, &mut RankCursor::default()).unwrap(), Some(&column), None).unwrap(), cells[row], "get {row}");
            }
        }
    }

    #[test] fn constant_kind_columns_round_trip() { round_trip(&(0..3000).map(|v| Some(Value::float(f64::from(v) / 4.0).unwrap())).collect::<Vec<_>>()); round_trip(&(0..2000).map(|v| Some(Value::string(format!("s{}", v % 7)))).collect::<Vec<_>>()); /* Compressed texts: plain (each distinct) and as a dictionary, among other kinds. */ round_trip(&(0..5000).map(|v| Some(Value::string(format!("https://example.org/é/{v}")))).collect::<Vec<_>>()); round_trip(&(0..6000).map(|v| Some(if v % 11 == 0 { Value::signed(v) } else { Value::string(format!("https://example.org/page/{}", v % 700)) })).collect::<Vec<_>>()); round_trip(&vec![None; 1500]); round_trip(&vec![Some(Value::Null); 10]); }
    #[test] fn sparse_kind_columns_round_trip() { round_trip(&(0..5000).map(|v| Some(if v % 97 == 0 { Value::signed(-v) } else if v % 1001 == 0 { Value::Null } else { Value::float(v as f64 + 0.5).unwrap() })).collect::<Vec<_>>()); /* Exceptions on a block's first and last rows, among dictionary strings. */ round_trip(&(0..4000).map(|v| if [0, 1023, 1024, 2047, 3999].contains(&v) || v % 333 == 5 { None } else if v % 500 == 7 { Some(Value::signed(v)) } else { Some(Value::string(format!("a{}", v % 40))) }).collect::<Vec<_>>()); }
    #[test] fn packed_kind_columns_round_trip() { round_trip(&(0..4100).map(|v| match v % 6 { 0 => None, 1 => Some(Value::bool(v % 4 == 1)), 2 => Some(Value::unsigned(v as u64 * 1_000_000_007)), 3 => Some(Value::string("x")), 4 => Some(Value::array([Value::signed(v)])), _ => Some(Value::signed(i64::MIN + v)) }).collect::<Vec<_>>()); }
    #[test] fn identifier_blocks_of_overlapping_chunks_stay_decoded() { let (mut old, mut new) = (Vec::new(), Vec::new()); write_ids(&(0..3000u128).map(|v| v * 2).collect::<Vec<_>>(), &mut old); write_ids(&(0..3000u128).map(|v| v * 2 + 1).collect::<Vec<_>>(), &mut new); let (old_reader, new_reader) = (IdsReader::open(&old).unwrap(), IdsReader::open(&new).unwrap()); let mut scratch = Scratch::default(); for id in 0..200u128 { let reader = if id % 2 == 0 { &old_reader } else { &new_reader }; assert_eq!(reader.find(id, &mut scratch), Some(usize::try_from(id / 2).unwrap())); assert_eq!(scratch.find_in_block(&old, 2 * (id / 2)), Some(Some(usize::try_from(id / 2).unwrap())), "{id}"); } assert_eq!(scratch.ids.len(), 2); }
    #[test] fn identifiers_round_trip_and_find() { for ids in [(0..3000u128).map(|v| (7u128 << 100) + v * 3).collect::<Vec<_>>(), (0..2100u128).map(|v| v << 80).collect::<Vec<_>>(), (0..2500u128).map(|v| ((0x01a0_0010_0058_7000 + (v / 12) * 0x1_0000) << 64) | (0xbb10_7cba_3899_2b20 + 2 * (v % 12))).collect::<Vec<_>>(), { let mut ids = (0..1500u128).map(|v| ((v / 3) << 64) | u128::from(v.wrapping_mul(0x9E37_79B9_7F4A_7C15) as u64)).collect::<Vec<_>>(); ids.sort_unstable(); ids.dedup(); ids }] { let mut out = Vec::new(); write_ids(&ids, &mut out); let reader = IdsReader::open(&out).unwrap(); let mut scratch = Scratch::default(); let mut block = Vec::new(); let mut all = Vec::new(); for b in 0..ids.len().div_ceil(BLOCK) { reader.decode_block(b, &mut block, &mut scratch); all.extend_from_slice(&block); } assert_eq!(all, ids); for (row, id) in ids.iter().enumerate().step_by(37) { assert_eq!(reader.find(*id, &mut scratch), Some(row)); } assert_eq!(reader.find(ids[5] + 1, &mut scratch), None); if ids[0] > 0 { assert_eq!(reader.find(ids[0] - 1, &mut scratch), None); } assert_eq!(reader.find(ids[ids.len() - 1] + 1, &mut scratch), None); } }
    #[test] fn integer_streams_compressed_whole_read_back_alike() { /* Few frequent values: the stream is compressed (INT_ZSTD), read by block, by row, typed, through the cache and pruned alike. */ let cells = (0..20_000i64).map(|v| Some(if v % 50 == 0 { Value::Null } else { Value::signed([3, 1 << 40, -7, 1 << 50, 12][(v * v % 7) as usize % 5] + v % 3) })).collect::<Vec<_>>(); round_trip(&cells); let refs = cells.iter().map(|cell| LoadCell::from(cell.as_ref())).collect::<Vec<_>>(); let mut out = Vec::new(); write_column(&refs, &mut out); let cache = TextCache::default(); let column = ColumnReader::open(&out).unwrap().with_texts(&cache, (1, 0, 0)); assert!(matches!(column.signed, Some(IntStream::Compressed { .. }))); assert!(column.expanded_bytes() > 0); let mut typed = TypedBlock::default(); assert!(!column.decode_typed(1, BLOCK, &mut typed, &mut Scratch::default(), true).unwrap() || typed.signed.len() == BLOCK); assert_eq!(column.any_signed(1 << 40, 1 << 40), Some(true)); assert_eq!(column.any_signed(100, 1000), Some(false)); assert_eq!(cache.ints((1, 0, 0), K_SIGNED, || panic!("cached")).unwrap().len(), compressed_ints_len(match column.signed { Some(IntStream::Compressed { bytes, .. }) => bytes, _ => &[] }) as usize); }
    #[test] fn texts_stay_within_their_governed_budget_until_their_segment_goes() { let governor = MemoryGovernor::with_limit(400); let cache = TextCache::default(); cache.govern(&governor); let held = || governor.snapshot().classes.iter().find(|class| class.class == MemoryClass::PageCache).map_or(0, |class| class.current_bytes); let text = |n: usize| move || Ok("x".repeat(n)); cache.get((1, 0, 0), text(60)).unwrap(); cache.get((2, 0, 0), text(60)).unwrap(); assert_eq!(held(), 60); assert_eq!(cache.get((1, 0, 0), || panic!("kept")).unwrap().len(), 60); assert_eq!(cache.get((2, 0, 0), || panic!("recent")).unwrap().len(), 60); cache.forget(1); assert_eq!(held(), 0); assert_eq!(cache.get((1, 0, 0), text(10)).unwrap().len(), 10); assert_eq!(held(), 10); }
}
