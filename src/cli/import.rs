//! `import FILE [COLLECTION]`: streams a CSV or TSV file into a collection.
//!
//! The file is read record by record (quoted fields, doubled quotes, line
//! breaks inside quotes, CRLF, UTF-8 BOM; other bytes read as Latin-1); with
//! `--escaped`, records are lines and cells take backslash escapes (`\t`,
//! `\n`, `\\`…) and no quotes, as PostgreSQL and ClickHouse write TSV. The
//! first record names the fields, unless `--names` gives them.
//!
//! Rows go out column by column, as `collection.load` batches of about
//! 7 MiB: the load commits once, at the last batch. A column is typed as a
//! whole: integers (no leading zero, 64-bit), floats (`12,5` too with a `;`
//! or tab separator), `true`/`false`, or text; a batch widens a column's
//! type for the batches after it (integer, float, text). An empty cell is
//! null, except in a text column where it is the empty text. A reader thread
//! cuts the file into batches of records, workers (`OGD_MAX_THREADS`) cut them
//! into typed columns while the server writes the batch before.
#![cfg_attr(rustfmt, rustfmt_skip)]
use std::{fs::File, io::{self, BufRead, BufReader}, path::Path, sync::mpsc, thread, time::Instant};

use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};
use serde_json::{json, Value};

use super::Result;

const BATCH_BYTES: usize = 7 << 20;

pub(super) struct ImportArgs { pub path: String, pub collection: String, separator: Option<u8>, text: bool, escaped: bool, names: Option<Vec<String>> }

/// `FILE [COLLECTION] [--sep C] [--text] [--escaped] [--names a,b,…|@FILE]`; the collection defaults to the file stem.
pub(super) fn parse_args(input: &str) -> Result<ImportArgs> {
    let invalid = |message: String| io::Error::new(io::ErrorKind::InvalidInput, message);
    let (mut words, mut separator, mut text, mut escaped, mut names) = (Vec::new(), None, false, false, None);
    let mut parts = split_words(input).into_iter();
    while let Some(word) = parts.next() {
        match word.as_str() {
            "--text" => text = true,
            "--escaped" => escaped = true,
            "--sep" => separator = Some(match parts.next().as_deref() { Some("tab" | "\\t") => b'\t', Some(s) if s.len() == 1 => s.as_bytes()[0], _ => return Err(invalid("--sep expects one character or tab".into()).into()) }),
            "--names" => {
                let list = parts.next().ok_or_else(|| invalid("--names expects a,b,… or @FILE".into()))?;
                let list = match list.strip_prefix('@') { Some(path) => std::fs::read_to_string(expand_home(path)).map_err(|error| invalid(format!("{path}: {error}")))?, None => list };
                names = Some(list.split([',', '\t', '\n']).map(str::trim).filter(|name| !name.is_empty()).map(str::to_owned).collect());
            }
            _ if word.starts_with("--") => return Err(invalid(format!("unknown import option {word}")).into()),
            _ => words.push(word),
        }
    }
    let [path, rest @ ..] = &words[..] else { return Err(invalid("usage: import FILE [COLLECTION] [--sep C] [--text] [--escaped] [--names a,b,…|@FILE]".into()).into()) };
    let path = expand_home(path);
    let collection = match rest { [] => collection_name(Path::new(&path).file_stem().and_then(|s| s.to_str()).unwrap_or("import")), [name] => name.clone(), _ => return Err(invalid("import takes FILE [COLLECTION]".into()).into()) };
    if !collection.starts_with(char::is_alphabetic) || !collection.chars().all(crate::helpers::is_identifier_continue) {
        return Err(invalid(format!("{collection:?} is not a collection identifier (a letter first; `_` names are system collections)")).into());
    }
    Ok(ImportArgs { path, collection, separator, text, escaped, names })
}

/// Words split on blanks, with `"…"` or `'…'` keeping spaces in a path.
fn split_words(input: &str) -> Vec<String> {
    let (mut words, mut word, mut quote, mut open) = (Vec::new(), String::new(), None, false);
    for c in input.chars() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), c) => word.push(c),
            (None, '"' | '\'') => { quote = Some(c); open = true }
            (None, c) if c.is_whitespace() => { if open || !word.is_empty() { words.push(std::mem::take(&mut word)) } open = false }
            (None, c) => word.push(c),
        }
    }
    if open || !word.is_empty() { words.push(word) }
    words
}

pub(super) fn expand_home(path: &str) -> String {
    match (path.strip_prefix("~/"), std::env::var("HOME")) { (Some(rest), Ok(home)) => format!("{home}/{rest}"), _ => path.to_owned() }
}

/// A file stem made a collection identifier: other characters become `_`,
/// and a stem that would start with a digit or `_` (system) gets a `t` first.
fn collection_name(stem: &str) -> String {
    let name: String = stem.chars().map(|c| if crate::helpers::is_identifier_continue(c) { c } else { '_' }).collect();
    if name.starts_with(|c: char| c.is_alphabetic()) { name } else { format!("t{name}") }
}

/// The type of a column, widened by each batch: integer, float, text; booleans
/// stay booleans only among booleans, dates among dates (a timestamp among
/// timestamps), each a strict ISO-8601 text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Kind { #[default] Empty, Int, Float, Bool, Text, Date, Timestamp }

impl Kind {
    fn of(cell: &str, decimal_comma: bool) -> Self {
        if cell.is_empty() { return Self::Empty }
        if cell == "true" || cell == "false" { return Self::Bool }
        match crate::query::dates::typed(cell) { Some(crate::Value::Date(_)) => return Self::Date, Some(_) => return Self::Timestamp, None => {} }
        let digits = cell.strip_prefix(['-', '+']).unwrap_or(cell);
        if !digits.starts_with(|c: char| c.is_ascii_digit()) || (digits.len() > 1 && digits.starts_with('0') && digits.as_bytes()[1].is_ascii_digit()) { return Self::Text }
        if digits.bytes().all(|b| b.is_ascii_digit()) { return if cell.parse::<i64>().is_ok() { Self::Int } else { Self::Text } }
        if float(cell, decimal_comma).is_some() { Self::Float } else { Self::Text }
    }

    const fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::Empty, kind) | (kind, Self::Empty) => kind,
            (Self::Int, Self::Int) => Self::Int,
            (Self::Int | Self::Float, Self::Int | Self::Float) => Self::Float,
            (Self::Bool, Self::Bool) => Self::Bool,
            (Self::Date, Self::Date) => Self::Date,
            (Self::Date | Self::Timestamp, Self::Date | Self::Timestamp) => Self::Timestamp,
            _ => Self::Text,
        }
    }
}

fn float(cell: &str, decimal_comma: bool) -> Option<f64> {
    let parsed = if decimal_comma && cell.matches(',').count() == 1 && !cell.contains('.') { cell.replace(',', ".").parse::<f64>() } else { cell.parse::<f64>() };
    parsed.ok().filter(|value| value.is_finite())
}

/// One column of a batch: its cells end to end in `text`, cut at `ends`; `encoded`, its cells as a MessagePack array
/// written by the worker under the type `encoded_as`.
#[derive(Default)]
struct Column { text: String, ends: Vec<usize>, kind: Kind, encoded: Vec<u8>, encoded_as: Kind }

impl Column {
    fn cells(&self) -> impl Iterator<Item = &str> { self.ends.iter().scan(0, |start, &end| { let cell = &self.text[*start..end]; *start = end; Some(cell) }) }
    fn encode(&mut self, decimal_comma: bool) -> std::result::Result<(), rmp_serde::encode::Error> {
        self.encoded = rmp_serde::to_vec(&Cells(self, decimal_comma))?;
        self.encoded_as = self.kind;
        Ok(())
    }
}

/// The cells of a column under its type.
struct Cells<'c>(&'c Column, bool);
impl Serialize for Cells<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.ends.len()))?;
        for cell in self.0.cells() {
            match self.0.kind {
                Kind::Text => seq.serialize_element(cell)?,
                _ if cell.is_empty() => seq.serialize_element(&())?,
                Kind::Int => seq.serialize_element(&cell.parse::<i64>().unwrap_or_default())?,
                Kind::Float => seq.serialize_element(&float(cell, self.1).unwrap_or_default())?,
                Kind::Bool => seq.serialize_element(&(cell == "true"))?,
                Kind::Date => seq.serialize_element(&crate::query::dates::parse_iso(cell).map_or(0, crate::query::dates::day_of))?,
                Kind::Timestamp => seq.serialize_element(&crate::query::dates::parse_iso(cell).unwrap_or_default())?,
                Kind::Empty => seq.serialize_element(&())?,
            }
        }
        seq.end()
    }
}

/// The rows of one batch, column by column, written as `collection.load` data: each column as the bytes of its
/// array (`bin`), the server finding them without reading their cells.
struct Batch<'a> { collection: &'a str, batch: u64, names: &'a [String], columns: &'a [Column], decimal_comma: bool, end: bool }

impl Serialize for Batch<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        struct Encoded<'c>(&'c Column, bool);
        impl Serialize for Encoded<'_> {
            fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
                if self.0.encoded_as == self.0.kind && !self.0.encoded.is_empty() { return serializer.serialize_bytes(&self.0.encoded) }
                serializer.serialize_bytes(&rmp_serde::to_vec(&Cells(self.0, self.1)).map_err(serde::ser::Error::custom)?)
            }
        }
        struct Columns<'c>(&'c Batch<'c>);
        impl Serialize for Columns<'_> {
            fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
                let mut map = serializer.serialize_map(Some(self.0.columns.len()))?;
                for (name, column) in self.0.names.iter().zip(self.0.columns) { map.serialize_entry(name, &Encoded(column, self.0.decimal_comma))?; }
                map.end()
            }
        }
        // Dates and timestamps go as integers (days, milliseconds), their type beside.
        let types = self.names.iter().zip(self.columns).filter_map(|(name, column)| match column.kind { Kind::Date => Some((name, "date")), Kind::Timestamp => Some((name, "timestamp")), _ => None }).collect::<std::collections::BTreeMap<_, _>>();
        let mut map = serializer.serialize_map(Some(4 + usize::from(!types.is_empty())))?;
        map.serialize_entry("collection", self.collection)?;
        map.serialize_entry("batch", &self.batch)?;
        map.serialize_entry("columns", &Columns(self))?;
        if !types.is_empty() { map.serialize_entry("types", &types)?; }
        map.serialize_entry("end", &self.end)?;
        map.end()
    }
}

/// The connection batches go out on: a batch is sent before the reply to the
/// one before is read, so the server writes one while the next is encoded.
pub(super) trait Channel {
    fn send(&mut self, batch: &dyn erased::Data) -> Result<u64>;
    fn receive(&mut self, id: u64) -> Result<Value>;
}

/// Runs the import over `channel` (`collection.load` batches out, their
/// replies in), reporting each batch to `progress`. Returns the summary.
pub(super) fn run(args: &ImportArgs, channel: &mut dyn Channel, mut progress: impl FnMut(String) -> Result<()>) -> Result<Value> {
    let file = File::open(&args.path).map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", args.path)))?;
    let total = file.metadata().map(|metadata| metadata.len()).unwrap_or(0);
    let mut reader = Reader::new(BufReader::with_capacity(1 << 20, file), args.escaped);
    let separator = match &args.names { Some(_) => args.separator.unwrap_or(b'\t'), None => {
        reader.record()?.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "empty file"))?;
        args.separator.unwrap_or_else(|| detect_separator(&args.path, &reader.raw_header))
    } };
    let names = match &args.names { Some(names) => field_names(names), None => field_names(&split_record(&reader.raw_header, separator, false)?) };
    let (text, decimal_comma, started) = (args.text, separator != b',', Instant::now());
    // One thread reads whole records into raw batches; workers ([`crate::helpers::max_threads`]) cut them into
    // typed columns; this thread takes them back in order, each column typed by every batch read so far.
    let (width, escaped, threads) = (names.len(), reader.escaped, crate::helpers::max_threads());
    let (raw_tx, raw_rx) = mpsc::sync_channel::<(u64, io::Result<(Vec<u8>, Vec<usize>, u64)>)>(2 * threads);
    let (tx, rx) = mpsc::sync_channel::<(u64, io::Result<(Vec<Column>, u64)>)>(2 * threads);
    let producer = thread::spawn(move || {
        let (mut raw, mut ends, mut sequence) = (Vec::new(), Vec::new(), 0u64);
        loop {
            let record = match reader.record() { Ok(record) => record, Err(error) => { let _ = raw_tx.send((sequence, Err(error))); return } };
            let done = record.is_none();
            if let Some(record) = record.filter(|r| !r.iter().all(|b| b.is_ascii_whitespace())) {
                raw.extend_from_slice(&record);
                ends.push(raw.len());
            }
            if (done && !ends.is_empty()) || raw.len() >= BATCH_BYTES {
                if raw_tx.send((sequence, Ok((std::mem::take(&mut raw), std::mem::take(&mut ends), reader.bytes_read)))).is_err() { return }
                sequence += 1;
            }
            if done { return }
        }
    });
    let raw_rx = std::sync::Mutex::new(raw_rx);
    let workers = thread::scope(|scope| -> Result<_> {
        for _ in 0..threads {
            let (raw_rx, tx) = (&raw_rx, tx.clone());
            scope.spawn(move || {
                let mut cells = Vec::new();
                loop {
                    let Ok((sequence, raw)) = raw_rx.lock().map_err(drop).and_then(|raw_rx| raw_rx.recv().map_err(drop)) else { return };
                    let columns = raw.and_then(|(raw, ends, read)| {
                        let mut columns = (0..width).map(|_| Column::default()).collect::<Vec<_>>();
                        let mut start = 0;
                        let mut unescaped = String::new();
                        for end in ends {
                            let record = &raw[start..end];
                            start = end;
                            let count = std::cell::Cell::new(0);
                            let mut push = |cell: &str| {
                                if let Some(column) = columns.get_mut(count.get()) {
                                    column.text.push_str(cell);
                                    column.ends.push(column.text.len());
                                    if column.kind != Kind::Text { column.kind = column.kind.join(Kind::of(cell, decimal_comma)) }
                                }
                                count.set(count.get() + 1);
                            };
                            // A record of valid UTF-8 is cut in place (cells end at ASCII separators); else cell by cell.
                            match std::str::from_utf8(record) {
                                Ok(text) if escaped || !text.contains('"') => split_text(text, separator, escaped, &mut unescaped, &mut push),
                                _ => { split_into(record, separator, escaped, &mut cells)?; cells.iter().for_each(|cell| push(cell)) }
                            }
                            if count.get() > width { return Err(io::Error::new(io::ErrorKind::InvalidData, format!("a record holds {} cells, the header names {width}", count.get()))) }
                            for _ in count.get()..width { push("") }
                        }
                        for column in &mut columns { column.encode(decimal_comma).map_err(io::Error::other)? }
                        Ok((columns, read))
                    });
                    if tx.send((sequence, columns)).is_err() { return }
                }
            });
        }
        drop(tx);
        Ok(sender(args, channel, &names, (text, decimal_comma), total, started, rx, &mut progress))
    });
    drop(raw_rx);
    let _ = producer.join();
    let (imported, batches) = workers??;
    Ok(json!({"collection": args.collection, "imported": imported, "requests": batches, "seconds": (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0}))
}

/// Sends the batches of `rx` in order, each column typed by the batches before it, and reads their replies:
/// the rows imported and the requests sent.
#[allow(clippy::too_many_arguments)]
fn sender(args: &ImportArgs, channel: &mut dyn Channel, names: &[String], (text, decimal_comma): (bool, bool), total: u64, started: Instant, rx: mpsc::Receiver<(u64, io::Result<(Vec<Column>, u64)>)>, progress: &mut dyn FnMut(String) -> Result<()>) -> Result<(u64, u64)> {
    let mut kinds = vec![if text { Kind::Text } else { Kind::Empty }; names.len()];
    // Batches the workers finished ahead of their turn.
    let mut ahead = std::collections::BTreeMap::new();
    let mut next = 0u64;
    let mut rx = std::iter::from_fn(move || loop {
        if let Some(batch) = ahead.remove(&next) { next += 1; return Some(batch) }
        let (sequence, batch) = rx.recv().ok()?;
        ahead.insert(sequence, batch);
    }).peekable();
    let (mut imported, mut batches) = (0u64, 0u64);
    fn batch<'b>(args: &'b ImportArgs, names: &'b [String], decimal_comma: bool, number: u64, columns: &'b [Column], end: bool) -> Batch<'b> { Batch { collection: &args.collection, batch: number, names, columns, decimal_comma, end } }
    let mut waiting: Option<(u64, u64)> = None;
    if rx.peek().is_none() {
        waiting = Some((channel.send(&batch(args, names, decimal_comma, 0, &[], true))?, 0));
    }
    while let Some(next) = rx.next() {
        let (mut columns, read) = next?;
        for (column, kind) in columns.iter_mut().zip(&mut kinds) {
            *kind = kind.join(column.kind);
            column.kind = *kind;
        }
        let sent = channel.send(&batch(args, names, decimal_comma, batches, &columns, rx.peek().is_none()))?;
        batches += 1;
        if let Some((id, read)) = waiting.replace((sent, read)) {
            let reply = channel.receive(id)?;
            let rows = reply.get("rows").and_then(Value::as_u64).unwrap_or(0);
            let share = (read * 100).checked_div(total).map_or_else(String::new, |share| format!("{share}%, "));
            progress(format!("import {}: {rows} rows ({share}{:.0} rows/s)", args.collection, rows as f64 / started.elapsed().as_secs_f64().max(1e-3)))?;
        }
    }
    if let Some((id, _)) = waiting {
        imported = channel.receive(id)?.get("inserted").and_then(Value::as_u64).unwrap_or(0);
    }
    Ok((imported, batches))
}

/// The data of one request, whatever its type, for the client to encode.
pub(super) mod erased {
    pub trait Data { fn encode(&self, id: u64, op: &str) -> std::result::Result<Vec<u8>, crate::protocol::ProtocolError>; }
    impl<T: serde::Serialize> Data for T {
        fn encode(&self, id: u64, op: &str) -> std::result::Result<Vec<u8>, crate::protocol::ProtocolError> {
            #[derive(serde::Serialize)]
            struct Request<'a, T> { version: u16, id: u64, op: &'a str, data: &'a T }
            crate::protocol::encode_message(&Request { version: crate::protocol::PROTOCOL_VERSION, id, op, data: self }, crate::protocol::MessageKind::Request, crate::protocol::MAX_REQUEST_BYTES)
        }
    }
}

/// Tab for `.tsv`/`.tab`, else the most frequent of `, ; \t |` in the header.
fn detect_separator(path: &str, header: &[u8]) -> u8 {
    let extension = Path::new(path).extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase();
    if extension == "tsv" || extension == "tab" { return b'\t' }
    b",;\t|".iter().copied().max_by_key(|s| (header.iter().filter(|b| **b == *s).count(), *s == b',')).unwrap_or(b',')
}

/// Header cells made unique and non-empty: `column_N` for a blank, `name_2` for a repeat.
fn field_names(cells: &[String]) -> Vec<String> {
    let mut names: Vec<String> = Vec::with_capacity(cells.len());
    for (index, cell) in cells.iter().enumerate() {
        let base = if cell.trim().is_empty() { format!("column_{}", index + 1) } else { cell.trim().to_owned() };
        let (mut name, mut n) = (base.clone(), 1);
        while names.contains(&name) { n += 1; name = format!("{base}_{n}") }
        names.push(name);
    }
    names
}

fn split_record(record: &[u8], separator: u8, escaped: bool) -> Result<Vec<String>> {
    let mut cells = Vec::new();
    split_into(record, separator, escaped, &mut cells)?;
    Ok(cells)
}

/// The cells of one record: quotes removed and `""` read as `"`, or with
/// `escaped`, backslash escapes read. `cells` keeps its strings from record
/// to record: past the first records, splitting allocates nothing.
fn split_into(record: &[u8], separator: u8, escaped: bool, cells: &mut Vec<String>) -> io::Result<()> {
    let record = record.strip_suffix(b"\n").unwrap_or(record);
    let record = record.strip_suffix(b"\r").unwrap_or(record);
    let (mut count, mut cell, mut quoted, mut i) = (0, Vec::new(), false, 0);
    let mut push = |cell: &mut Vec<u8>| {
        if cells.len() == count { cells.push(String::new()) }
        let target = &mut cells[count];
        target.clear();
        match std::str::from_utf8(cell) { Ok(text) => target.push_str(text), Err(_) => target.extend(cell.iter().map(|&b| char::from(b))) }
        cell.clear();
        count += 1;
    };
    while i <= record.len() {
        let byte = record.get(i).copied();
        match (escaped, quoted, byte) {
            (true, _, Some(b'\\')) => { i += 1; cell.push(match record.get(i) { Some(b't') => b'\t', Some(b'n') => b'\n', Some(b'r') => b'\r', Some(b'b') => 8, Some(b'f') => 12, Some(b'0') => 0, Some(&c) => c, None => b'\\' }) }
            (false, true, Some(b'"')) if record.get(i + 1) == Some(&b'"') => { cell.push(b'"'); i += 1 }
            (false, true, Some(b'"')) => quoted = false,
            (false, true, Some(b)) => cell.push(b),
            (false, true, None) => return Err(io::Error::new(io::ErrorKind::InvalidData, "unterminated quoted field")),
            (false, false, Some(b'"')) if cell.iter().all(u8::is_ascii_whitespace) => { cell.clear(); quoted = true }
            (_, _, Some(b)) if b == separator => push(&mut cell),
            (_, _, Some(b)) => cell.push(b),
            (_, _, None) => push(&mut cell),
        }
        i += 1;
    }
    cells.truncate(count);
    Ok(())
}

/// The cells of a record without quotes, as [`split_into`] reads them, handed to `push` as slices of `record`
/// (a cell with backslash escapes, under `escaped`, read into `unescaped`).
fn split_text(record: &str, separator: u8, escaped: bool, unescaped: &mut String, push: &mut dyn FnMut(&str)) {
    let record = record.strip_suffix('\n').unwrap_or(record);
    let record = record.strip_suffix('\r').unwrap_or(record);
    let bytes = record.as_bytes();
    let (mut start, mut i, mut escapes) = (0, 0, false);
    while i <= bytes.len() {
        match bytes.get(i) {
            Some(b'\\') if escaped => { escapes = true; i += 1 }
            Some(b) if *b != separator => {}
            _ => {
                let cell = &record[start..i];
                if escapes {
                    let mut out = Vec::with_capacity(cell.len());
                    let mut chars = cell.bytes();
                    while let Some(b) = chars.next() {
                        out.push(if b == b'\\' { match chars.next() { Some(b't') => b'\t', Some(b'n') => b'\n', Some(b'r') => b'\r', Some(b'b') => 8, Some(b'f') => 12, Some(b'0') => 0, Some(c) => c, None => b'\\' } } else { b });
                    }
                    unescaped.clear();
                    match String::from_utf8(out) { Ok(text) => unescaped.push_str(&text), Err(error) => unescaped.extend(error.as_bytes().iter().map(|&b| char::from(b))) }
                    push(unescaped);
                } else {
                    push(cell);
                }
                (start, escapes) = (i + 1, false);
            }
        }
        i += 1;
    }
}

/// Reads whole records: a line break inside quotes continues the record
/// (never with `escaped`, where a record is a line).
struct Reader<R> { input: R, bytes_read: u64, raw_header: Vec<u8>, first: bool, escaped: bool }

impl<R: BufRead> Reader<R> {
    fn new(input: R, escaped: bool) -> Self { Self { input, bytes_read: 0, raw_header: Vec::new(), first: true, escaped } }

    fn record(&mut self) -> io::Result<Option<Vec<u8>>> {
        let mut record = Vec::new();
        loop {
            let read = self.input.read_until(b'\n', &mut record)?;
            self.bytes_read += read as u64;
            if read == 0 { return Ok((!record.is_empty()).then_some(record)) }
            if self.escaped || record.iter().filter(|b| **b == b'"').count() % 2 == 0 { break }
        }
        if std::mem::take(&mut self.first) {
            if record.starts_with(b"\xEF\xBB\xBF") { record.drain(..3); }
            self.raw_header = record.clone();
        }
        Ok(Some(record))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// A batch as the server reads it, its columns as JSON arrays.
    fn decoded(batch: &Batch<'_>) -> Value { let input: crate::operation::CollectionLoadInput = rmp_serde::from_slice(&rmp_serde::to_vec_named(batch).unwrap()).unwrap(); let columns = input.columns.0.into_iter().map(|(name, cells)| (name.to_string(), Value::Array(cells.into_values().iter().map(|cell| cell.as_ref().map_or(Value::Null, crate::helpers::value_to_json)).collect()))).collect::<serde_json::Map<_, _>>(); let mut value = json!({"collection": input.collection, "batch": input.batch, "columns": columns, "end": input.end}); if !input.types.is_empty() { value["types"] = json!(input.types) } value }
    fn kinds(cells: &[&str]) -> Kind { cells.iter().fold(Kind::Empty, |kind, cell| kind.join(Kind::of(cell, false))) }
    #[test] fn types_columns_as_a_whole() { assert_eq!([kinds(&["12", "-3", ""]), kinds(&["12", "1.5"]), kinds(&["12", "007"]), kinds(&["true", ""]), kinds(&["true", "1"]), kinds(&["9007199254740993"]), kinds(&["99999999999999999999"]), kinds(&["", ""]), kinds(&["inf"])], [Kind::Int, Kind::Float, Kind::Text, Kind::Bool, Kind::Text, Kind::Int, Kind::Text, Kind::Empty, Kind::Text]); assert_eq!(Kind::of("12,5", true), Kind::Float); assert_eq!(Kind::of("12,5", false), Kind::Text); }
    #[test] fn iso_dates_type_columns_as_dates_or_timestamps() { assert_eq!([kinds(&["2013-07-15", ""]), kinds(&["2013-07-15", "2013-07-15 12:00:00"]), kinds(&["2013-07-15 12:00:00"]), kinds(&["2013-07-15", "12"]), kinds(&["2013-07-15", "15/07/2013"])], [Kind::Date, Kind::Timestamp, Kind::Timestamp, Kind::Text, Kind::Text]); let column = |kind, cells: &[&str]| { let mut c = Column { kind, ..Column::default() }; for cell in cells { c.text.push_str(cell); c.ends.push(c.text.len()); } c }; let names = ["d".to_owned(), "t".to_owned()]; let columns = [column(Kind::Date, &["2013-07-15", ""]), column(Kind::Timestamp, &["2013-07-15 12:34:56", "1970-01-01"])]; let batch = Batch { collection: "c", batch: 0, names: &names, columns: &columns, decimal_comma: false, end: true }; let value = decoded(&batch); assert_eq!(value["columns"], json!({"d": [15_901, null], "t": [1_373_891_696_000_i64, 0]})); assert_eq!(value["types"], json!({"d": "date", "t": "timestamp"})); }
    #[test] fn batches_encode_typed_columns() { let column = |kind, cells: &[&str]| { let mut c = Column { kind, ..Column::default() }; for cell in cells { c.text.push_str(cell); c.ends.push(c.text.len()); } c }; let columns = [column(Kind::Int, &["9007199254740993", ""]), column(Kind::Text, &["", "a\"b"]), column(Kind::Float, &["1,5", "2"])]; let names = ["i".to_owned(), "t".to_owned(), "f".to_owned()]; let batch = Batch { collection: "c", batch: 2, names: &names, columns: &columns, decimal_comma: true, end: true }; let value = decoded(&batch); assert_eq!(value, json!({"collection": "c", "batch": 2, "columns": {"i": [9_007_199_254_740_993_i64, null], "t": ["", "a\"b"], "f": [1.5, 2.0]}, "end": true})); }
    #[test] fn splits_quoted_and_escaped_records() { assert_eq!(split_record(b"a,\"b,\"\"c\"\"\",,d\r\n", b',', false).unwrap(), ["a", "b,\"c\"", "", "d"]); assert!(split_record(b"\"open", b',', false).is_err()); assert_eq!(split_record(b"\"q\tx\\ty\\\\z\t\n", b'\t', true).unwrap(), ["\"q", "x\ty\\z", ""]); }
    #[test] fn reads_records_across_lines() { let mut r = Reader::new(&b"\xEF\xBB\xBFh1;h2\n\"x\ny\";2\n3;4"[..], false); assert_eq!(r.record().unwrap().unwrap(), b"h1;h2\n"); assert_eq!(r.record().unwrap().unwrap(), b"\"x\ny\";2\n"); assert_eq!(r.record().unwrap().unwrap(), b"3;4"); assert!(r.record().unwrap().is_none()); let mut e = Reader::new(&b"\"a\n\"b\n"[..], true); assert_eq!(e.record().unwrap().unwrap(), b"\"a\n"); }
    #[test] fn names_and_separators() { assert_eq!(field_names(&["a".into(), "".into(), "a".into()]), ["a", "column_2", "a_2"]); assert_eq!(detect_separator("x.csv", b"a;b;c,d"), b';'); assert_eq!(detect_separator("x.tsv", b"a,b"), b'\t'); assert_eq!(collection_name("2024-sales"), "t2024_sales"); }
    #[test] fn parses_args() { let a = parse_args("'my file.csv' sales --sep ;").unwrap(); assert_eq!((a.path.as_str(), a.collection.as_str(), a.separator), ("my file.csv", "sales", Some(b';'))); assert_eq!(parse_args("/tmp/ventes-2025.tsv").unwrap().collection, "ventes_2025"); assert!(parse_args("a.csv _system").is_err()); let n = parse_args("h.tsv hits --escaped --names a,b").unwrap(); assert_eq!((n.escaped, n.names), (true, Some(vec!["a".to_owned(), "b".to_owned()]))); }
}
