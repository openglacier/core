//! What each field of a collection holds (`collections.describe`, lot L0 of wip/LIENS_DONNEES.md): its types, the rows
//! that fill it, its distinct values (all of them with their rows up to [`VALUES_CAP`], for the links between
//! collections), the most frequent, their length and shape, its role, and the texts it determines (a code's label,
//! §11.3, by entity when a code means one thing in each, T3) and the field it is written from (a prefix or the code
//! before a separator, T5 and T7 of lot L5), and its keys of two fields, neither one alone (T3). Read by the engine's own `group`, in the scope and under the filters of who
//! asks. A profile is kept while its collection does not change; a changed one is answered stale while a thread reads it
//! again.
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::{collections::HashMap, sync::{Arc, Mutex}};

use serde_json::{json, Map, Value as JsonValue};

use crate::{helpers::{lock_unpoisoned, now_millis, value_to_json}, model::value::PhysicalKind, query::DocumentScope, Document, Engine, Value};

/// The distinct values a field keeps; above, only their number.
pub(crate) const VALUES_CAP: u64 = 100_000;
/// The first rows that tell a collection's fields.
const OBSERVED: usize = 1_000;
/// The profiles an engine keeps, and the bytes of their values, the least recently asked leaving first.
const KEPT: usize = 64;
const KEPT_BYTES: usize = 256 << 20;
/// The (code, text) pairs measured at most in a collection, and the fields tested as written from another.
const LABEL_PAIRS: usize = 16;
/// An entity has at most so many values: a code labelled in each one apart is labelled by the pair (T3).
const ENTITIES: u64 = 64;
const ENTITY_WORDS: &[&str] = &["entity", "entite", "entité", "societe", "société", "company", "org"];
/// The fields tried as part of a key of two, the most varied first, and the keys kept.
const KEY_FIELDS: usize = 6;
const KEYS: usize = 4;
/// What separates the two values of a pair as [`pair`] writes it.
pub(crate) const PAIR: char = '\u{1f}';

/// A key of two fields of a collection, neither one alone (T3: `ventes_tiers` (type, code), a journal by its entity):
/// the pairs of values of 99 % of the rows holding both are their own, those rows being nine in ten. With each pair, as
/// [`pair`] writes it, and its rows.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Key { pub fields: [String; 2], pub tuples: HashMap<String, u64> }

/// Two values as one, as a [`Key`] keeps them.
pub(crate) fn pair(a: &str, b: &str) -> String { format!("{a}{PAIR}{b}") }

/// The text a code determines, by the entity's field when it determines it in each entity apart (`journal_code` in a
/// FEC of several companies): the share of its values with a single text, those with more.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Label { pub field: String, pub share: f64, pub conflicts: u64, pub by: Option<String> }

/// How a field's values are written from another's (T5 and T7 of wip/LIENS_DONNEES.md): the code before a separator
/// (`"974 CASTELNAUD"` -> `"974"`), a prefix of a fixed length (`"1701052123"` -> `"1701"`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Transform { Head(&'static str), Prefix(usize) }

/// The separators a code is written before, the most telling first.
pub(crate) const SEPARATORS: [&str; 3] = [" - ", " ", "-"];

impl Transform {
    pub(crate) fn apply(self, value: &str) -> &str {
        match self {
            Self::Head(separator) => value.split(separator).next().unwrap_or(value),
            Self::Prefix(length) => value.char_indices().nth(length).map_or(value, |(at, _)| &value[..at]),
        }
    }

    /// The expression writing it from `field`, null where the field is (a text function fails on null).
    pub(crate) fn expression(self, field: &str) -> String {
        let text = format!("to_string({field}?)");
        let inner = match self { Self::Head(separator) => format!("at(split({text}, {}), 0)", json!(separator)), Self::Prefix(length) => format!("substr({text}, 0, {length})") };
        format!("if({field}? != null, {inner}, null)")
    }

    pub(crate) fn to_json(self, field: &str) -> JsonValue {
        let mut out = match self { Self::Head(separator) => json!({"kind": "head", "separator": separator}), Self::Prefix(length) => json!({"kind": "prefix", "length": length}) };
        out["expression"] = self.expression(field).into();
        out
    }

    /// `values` written so, with their rows, compared as codes are ([`key`]).
    pub(crate) fn values(self, values: &HashMap<String, u64>) -> HashMap<String, u64> {
        let mut out = HashMap::new();
        for (value, rows) in values { *out.entry(code(self.apply(value))).or_default() += rows }
        out
    }
}

/// One field of a [`Profile`].
#[derive(Debug, Default)]
pub(crate) struct Field {
    pub path: String,
    /// The rows of each type (as `type()` names it), `null` for a null or missing value.
    pub types: Vec<(&'static str, u64)>,
    pub filled: u64,
    pub distinct: u64,
    /// Each distinct value, as [`key`] writes it, with its rows: all of them up to [`VALUES_CAP`], none for a measure.
    pub values: Option<HashMap<String, u64>>,
    pub top: Vec<(JsonValue, u64)>,
    pub length: Option<(usize, usize)>,
    pub shape: Option<String>,
    pub role: &'static str,
    /// A measure of integers that may be codes all the same ([`Evidence::numbers`]): its values are kept, for links only.
    pub numbered: bool,
    /// Texts of words, names or sentences, not codes ([`Evidence::texts`]): never a link's key.
    pub words: bool,
    /// The text fields this one determines.
    pub labels: Vec<Label>,
    /// The field this one is written from, how, and the share of the rows holding both it holds so.
    pub derived: Option<(String, Transform, f64)>,
    /// Why the field was not read.
    pub skipped: Option<String>,
}

#[derive(Debug)]
pub(crate) struct Profile { pub collection: String, pub documents: u64, pub fields: Vec<Field>, pub keys: Vec<Key>, pub at: i64 }

/// The profiles of an engine, under their scope and collection, with the change token they were read at.
#[derive(Debug, Default)]
pub(crate) struct Profiles(Mutex<HashMap<String, Kept>>);

#[derive(Debug)]
struct Kept { token: JsonValue, profile: Arc<Profile>, asked: i64, refreshing: bool, bytes: usize }

/// The profile of `collection` in `scope` (og-core's own without one), and whether it is stale: the kept one while the
/// collection has not changed; after a change, the last one while a thread reads it again.
pub(crate) fn describe(engine: &Engine, scope: Option<&DocumentScope>, collection: &str) -> Result<(Arc<Profile>, bool), String> {
    let Some(token) = engine.change_token(collection, scope.map(DocumentScope::place_id)) else { return Ok((Arc::new(profile(engine, scope, collection)?), false)) };
    let key = format!("{scope:?}\n{collection}");
    let stale = match lock_unpoisoned(&engine.profiles.0).get_mut(&key) {
        Some(kept) if kept.token == token => { kept.asked = now_millis(); return Ok((Arc::clone(&kept.profile), false)) }
        Some(kept) => Some((Arc::clone(&kept.profile), !std::mem::replace(&mut kept.refreshing, true))),
        None => None,
    };
    let Some((profile, start)) = stale else { return Ok((keep(engine, key, token, profile(engine, scope, collection)?), false)) };
    if start {
        let (engine, scope, collection, key) = (engine.clone(), scope.cloned(), collection.to_owned(), key.clone());
        let done = |engine: &Engine, key: &str| if let Some(kept) = lock_unpoisoned(&engine.profiles.0).get_mut(key) { kept.refreshing = false };
        let (spawner, failed) = (engine.clone(), key.clone());
        let spawned = std::thread::Builder::new().name("og-profile".into()).spawn(move || match self::profile(&engine, scope.as_ref(), &collection) {
            Ok(profile) => drop(keep(&engine, key, token, profile)),
            Err(_) => done(&engine, &key),
        });
        if spawned.is_err() { done(&spawner, &failed); }
    }
    Ok((profile, true))
}

fn keep(engine: &Engine, key: String, token: JsonValue, profile: Profile) -> Arc<Profile> {
    let bytes = profile.fields.iter().flat_map(|field| field.values.iter().flatten()).chain(profile.keys.iter().flat_map(|key| &key.tuples)).map(|(value, _)| value.len() + 48).sum();
    let profile = Arc::new(profile);
    let mut kept = lock_unpoisoned(&engine.profiles.0);
    kept.insert(key.clone(), Kept { token, profile: Arc::clone(&profile), asked: now_millis(), refreshing: false, bytes });
    while kept.len() > KEPT || kept.len() > 1 && kept.values().map(|kept| kept.bytes).sum::<usize>() > KEPT_BYTES {
        let Some(oldest) = kept.iter().filter(|(other, _)| **other != key).min_by_key(|(_, kept)| kept.asked).map(|(key, _)| key.clone()) else { break };
        kept.remove(&oldest);
    }
    profile
}

fn profile(engine: &Engine, scope: Option<&DocumentScope>, collection: &str) -> Result<Profile, String> {
    let read = |text: String| crate::view::documents(engine, scope, &text);
    let documents = count(read(format!("on {collection} | count as n"))?.first());
    let mut names = Vec::<String>::new();
    read(format!("on {collection} | limit {OBSERVED}"))?.iter().for_each(|row| paths("", row, &mut names));
    let mut fields = names.into_iter().map(|path| match measure(&read, collection, &path) {
        Ok(field) => field,
        Err(error) => Field { path, skipped: Some(error), ..Field::default() },
    }).collect::<Vec<_>>();
    labels(&read, collection, &mut fields);
    derived(&read, collection, &mut fields);
    let keys = keys(&read, collection, &fields, documents);
    Ok(Profile { collection: collection.to_owned(), documents, fields, keys, at: now_millis() })
}

/// The paths of `document`'s fields, those of its objects to three levels, its system fields left out.
fn paths(prefix: &str, document: &Document, names: &mut Vec<String>) {
    for (name, value) in document.iter() {
        if prefix.is_empty() && name.as_str().starts_with('_') { continue }
        let path = if prefix.is_empty() { name.as_str().to_owned() } else { format!("{prefix}.{}", name.as_str()) };
        match value.as_object() {
            Some(object) if prefix.matches('.').count() < 2 => paths(&path, object, names),
            _ => if !names.contains(&path) { names.push(path) },
        }
    }
}

type Read<'a> = dyn Fn(String) -> Result<Vec<Document>, String> + 'a;

/// One field, by its distinct values: all of them with their rows when they are at most [`VALUES_CAP`], else their
/// number and the rows of each type.
fn measure(read: &Read<'_>, collection: &str, path: &str) -> Result<Field, String> {
    if !crate::view::is_name(path) { return Err("not a plain field name".into()) }
    let groups = format!("on {collection} | group | by {path} as v | count as n | end");
    let distinct = count(read(format!("{groups} | count as n"))?.first());
    let (mut field, mut types) = (Field { path: path.to_owned(), ..Field::default() }, HashMap::<&'static str, u64>::new());
    let mut evidence = None;
    if distinct > VALUES_CAP + 1 {
        for row in read(format!("on {collection} | derive t = type({path}?) | group | by t | count as n | end"))? {
            let kind = PhysicalKind::ALL.iter().map(|kind| kind.as_str()).find(|kind| row.get("t").and_then(Value::as_str) == Some(*kind)).unwrap_or("null");
            *types.entry(kind).or_default() += count(Some(&row));
        }
        field.distinct = distinct - u64::from(types.contains_key("null"));
    } else {
        let (mut values, mut shapes, mut seen) = (HashMap::new(), HashMap::<String, u64>::new(), Evidence::new());
        for row in read(groups)? {
            let (value, rows) = (row.get("v").cloned().unwrap_or(Value::Null), count(Some(&row)));
            *types.entry(value.physical_kind().as_str()).or_default() += rows;
            if value.is_null() { continue }
            field.distinct += 1;
            if let Some(key) = key(&value) { *values.entry(key).or_default() += rows; }
            if let Some(text) = value.as_str() {
                let length = text.chars().count();
                field.length = Some(field.length.map_or((length, length), |(low, high)| (low.min(length), high.max(length))));
                *shapes.entry(shape(text)).or_default() += rows;
            }
            match (value.as_number(), value.as_str()) { (Some(number), _) => seen.number(number.to_f64()), (_, Some(text)) => seen.text(text), _ => {} }
            field.top.push((value_to_json(&value), rows));
        }
        field.top.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.to_string().cmp(&b.0.to_string())));
        field.top.truncate(5);
        field.shape = shapes.into_iter().max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(&a.0))).map(|(shape, _)| shape);
        field.values = Some(values);
        evidence = Some(seen);
    }
    field.filled = types.iter().filter(|(kind, _)| **kind != "null").map(|(_, rows)| rows).sum();
    field.types = types.into_iter().collect();
    field.types.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    (field.role, field.numbered, field.words) = role(&field, evidence.as_ref());
    // A measure's values join nothing: they are not kept, but a numbered one's.
    if field.role == "measure" && !field.numbered { field.values = None; }
    Ok(field)
}


fn count(row: Option<&Document>) -> u64 {
    row.and_then(|row| row.get("n")).and_then(Value::as_number).and_then(|number| number.to_i64()).map_or(0, |n| n.max(0) as u64)
}

/// A value as links compare it: a text trimmed, an integer without decimals (`1701000050.0` meets `"1701000050"`), a
/// date or a timestamp as its ISO text; `None` for null, objects and arrays.
pub(crate) fn key(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(code(text)),
        Value::Number(number) => Some(match (number.to_i64(), number.to_f64()) {
            (Some(integer), _) => integer.to_string(),
            (None, float) if float.fract() == 0.0 && float.abs() < 9.0e15 => (float as i64).to_string(),
            (None, float) => float.to_string(),
        }),
        Value::Bool(flag) => Some(flag.to_string()),
        Value::Date(_) | Value::Timestamp(_) => value.time_text(),
        Value::Null | Value::Array(_) | Value::Object(_) => None,
    }
}

/// A text as a code compares: trimmed, in capitals, a number written with leading zeros without them (`"0c000012"` meets
/// `"0C000012"`, `"010"` meets `10`).
fn code(text: &str) -> String {
    let text = text.trim();
    if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) { let bare = text.trim_start_matches('0'); return if bare.is_empty() { "0".into() } else { bare.into() } }
    text.to_uppercase()
}

/// The shape of a text: a digit is `9`, a letter `A`, anything else itself, at most 32 characters.
fn shape(text: &str) -> String {
    text.chars().take(32).map(|c| if c.is_ascii_digit() { '9' } else if c.is_alphabetic() { 'A' } else { c }).collect()
}

const CODE_WORDS: &[&str] = &["code", "id", "ref", "réf", "reference", "référence", "numero", "numéro", "num", "no", "siret", "siren", "cp", "postal", "zip", "tel", "téléphone", "phone", "iban", "compte", "account"];
const OBJECT_WORDS: &[&str] = &["client", "customer", "fournisseur", "supplier", "vendor", "article", "produit", "product", "item", "sku", "societe", "société", "company", "entite", "entité", "entity", "site", "magasin", "store", "agence", "branch", "salarie", "salarié", "employee", "matricule", "projet", "project", "commande", "order", "facture", "invoice"];
/// Words naming an amount or a quantity: integers so named are measures whatever their values.
const MEASURE_WORDS: &[&str] = &["montant", "amount", "prix", "price", "cout", "coût", "cost", "total", "qte", "qté", "quantite", "quantité", "quantity", "qty", "solde", "balance", "debit", "débit", "credit", "crédit", "ca", "salaire", "salary", "eur", "usd", "poids", "weight", "surface", "taux", "rate", "pct", "remise", "discount", "marge", "margin", "effectif", "heures", "hours", "duree", "durée", "nombre", "nb", "count"];
pub(crate) const LABEL_WORDS: &[&str] = &["lib", "libelle", "libellé", "label", "name", "nom", "designation", "désignation", "raison", "intitule", "intitulé", "description", "desc"];
/// Fields an import writes for its own bookkeeping: never a code nor a label (§11.4).
pub(crate) const BOOKKEEPING: &[&str] = &["import_id"];

/// The role of a field, its distinct values read ([`Evidence`]), as the import tells a file's column (`import/profile.rs`):
/// a date is time, a number [`Evidence::numbers`], a text a date by its shape or [`Evidence::texts`]; whether a measure
/// may hold codes, whether a text is words. Past [`VALUES_CAP`] values, unread: a number is a measure unless named as a
/// code, a text an axis when so named or when its values repeat.
fn role(field: &Field, evidence: Option<&Evidence>) -> (&'static str, bool, bool) {
    let repeats = field.distinct < field.filled && field.distinct <= 2.max(field.filled / 2);
    match (field.types.iter().find(|(kind, _)| *kind != "null").map_or("null", |(kind, _)| *kind), evidence) {
        ("date" | "timestamp", _) => ("time", false, false),
        ("number", Some(evidence)) => { let (role, numbered) = evidence.numbers(&field.path, field.distinct); (role, numbered, false) }
        ("number", None) => (if named(&field.path, CODE_WORDS) { "axis" } else { "measure" }, false, false),
        ("string", _) if field.shape.as_deref().is_some_and(|shape| DATE_SHAPES.iter().any(|date| shape.starts_with(date))) => ("time", false, false),
        ("string", Some(evidence)) => { let (role, words) = evidence.texts(&field.path, repeats); (role, false, words) }
        ("string", None) => (if named(&field.path, CODE_WORDS) || repeats { "axis" } else { "attribute" }, false, false),
        _ => ("attribute", false, false),
    }
}

/// What the distinct values of a column tell of it, whatever its name (§12.24 of wip/LIENS_DONNEES.md): read the same
/// from a file's column by the import and from a stored field, so both give it the same role.
#[derive(Debug, Clone)]
pub(crate) struct Evidence { numbers: u64, decimals: bool, negative: bool, years: bool, days: bool, zero: bool, tens: u64, round: u64, low: f64, high: f64, widths: [u64; 24], zeros: bool, texts: u64, codes: u64, spaced: u64 }

impl Evidence {
    pub(crate) fn new() -> Self { Self { numbers: 0, decimals: false, negative: false, years: true, days: true, zero: false, tens: 0, round: 0, low: f64::INFINITY, high: f64::NEG_INFINITY, widths: [0; 24], zeros: false, texts: 0, codes: 0, spaced: 0 } }

    /// One distinct number.
    pub(crate) fn number(&mut self, value: f64) {
        self.numbers += 1;
        self.decimals |= value.fract() != 0.0;
        self.negative |= value < 0.0;
        self.zero |= value == 0.0;
        if value.abs() >= 10.0 && value.fract() == 0.0 { self.tens += 1; if value % 10.0 == 0.0 { self.round += 1 } }
        self.years &= value.fract() == 0.0 && (1900.0..=2200.0).contains(&value);
        // A day as milliseconds since 1970, how a month or a day is stored as a number: between 1900 and 2200.
        self.days &= value % 86_400_000.0 == 0.0 && (-2_208_988_800_000.0..=7_258_118_400_000.0).contains(&value) && value != 0.0;
        (self.low, self.high) = (self.low.min(value), self.high.max(value));
        let digits = if value.abs() < 1.0 { 1 } else { value.abs().log10().floor() as usize + 1 };
        self.widths[digits.min(23)] += 1;
    }

    /// One distinct text: a code is one word of 32 characters at most holding a digit (`X00001`, `CTR-17088-001`,
    /// `0C000012`, `202958`); words hold a space. Digits after a zero are a number's code.
    pub(crate) fn text(&mut self, text: &str) {
        let text = text.trim();
        if text.is_empty() { return }
        self.texts += 1;
        let word = !text.contains(char::is_whitespace);
        if word && text.chars().count() <= 32 && text.bytes().any(|byte| byte.is_ascii_digit()) { self.codes += 1 }
        if !word { self.spaced += 1 }
        if text.len() > 1 && text.starts_with('0') && text.bytes().all(|byte| byte.is_ascii_digit()) { self.zeros = true }
    }

    /// The role of numbers, and whether a measure may hold codes all the same. Days written as milliseconds: time.
    /// Decimals or a negative: a measure. Integers
    /// written with leading zeros, years, or nine in ten of them of one width of three digits or more (`239979641`,
    /// `202958`, `5140`): codes, unless named as an amount or a quantity. Other integers are codes when named so; else a
    /// measure that may hold codes (an article numbered 14 to 961, a folio) when twenty values at least, none 0, not a
    /// run from 1 (counts, ranks), and not round as quantities are (a third of them tens at least): links tell
    /// (`links::numbered`).
    pub(crate) fn numbers(&self, name: &str, distinct: u64) -> (&'static str, bool) {
        let named = |list: &[&str]| named(name, list);
        if self.days && self.numbers > 0 { return ("time", false) }
        if self.decimals || self.negative { return ("measure", false) }
        let (width, most) = self.widths.iter().enumerate().max_by_key(|(_, count)| **count).map_or((0, 0), |(width, count)| (width, *count));
        let fixed = width >= 3 && self.numbers >= 2 && most * 10 >= self.numbers * 9;
        if self.zeros || !named(MEASURE_WORDS) && (self.years && self.numbers > 0 || fixed || named(CODE_WORDS) || named(OBJECT_WORDS)) { return ("axis", false) }
        let run = self.low <= 1.0 && self.high - self.low < 2.0 * distinct as f64;
        ("measure", !named(MEASURE_WORDS) && distinct >= 20 && !run && !self.zero && self.round * 3 < self.tens.max(1))
    }

    /// The role of texts, and whether they are words. Codes (nine in ten of the values), texts named as codes and texts
    /// whose values repeat are axes, others attributes; texts half of which hold a space are words: labels, names,
    /// sentences.
    pub(crate) fn texts(&self, name: &str, repeats: bool) -> (&'static str, bool) {
        let codes = self.texts >= 2 && self.codes * 10 >= self.texts * 9;
        (if codes || repeats || named(name, CODE_WORDS) { "axis" } else { "attribute" }, !codes && self.spaced * 2 >= self.texts.max(1))
    }
}

/// The shapes of a date or a month written as text.
const DATE_SHAPES: [&str; 5] = ["9999-99-99", "99/99/9999", "99-99-9999", "9999/99/99", "9999-99"];

/// Whether a word of `path` (split at `_`, `-`, `.` and a lower to upper case change), or that word without a plural
/// `s`, is in `list`.
pub(crate) fn named(path: &str, list: &[&str]) -> bool { words(path).iter().any(|word| list.contains(&word.as_str()) || word.strip_suffix('s').is_some_and(|word| list.contains(&word))) }

pub(crate) fn words(path: &str) -> Vec<String> {
    let (mut words, mut previous) = (Vec::<String>::new(), ' ');
    for c in path.chars() {
        if !c.is_alphanumeric() { previous = ' '; continue }
        if words.is_empty() || previous == ' ' || c.is_uppercase() && previous.is_lowercase() { words.push(String::new()); }
        words.last_mut().into_iter().for_each(|word| word.extend(c.to_lowercase()));
        previous = c;
    }
    words
}

/// The texts each code determines in the same collection (§11.3), kept when 90 % of its values have a single text. A
/// code is an axis named as a code or a business object, a number, or a text of digits without a space; its text, a text
/// field with from a quarter as many distinct values to a quarter more (a renamed code has two). The pairs measured are
/// the most likely first: a text named as a label, sharing the code's first word, longer than the code. A pair whose
/// combinations pass the code's distinct values by a quarter is left: it is no dependency.
fn labels(read: &Read<'_>, collection: &str, fields: &mut [Field]) {
    let kept = |field: &Field| field.values.is_some() && field.skipped.is_none() && field.distinct >= 3 && !BOOKKEEPING.contains(&field.path.as_str());
    let strings = |field: &Field| field.types.iter().filter(|(kind, _)| *kind == "string").map(|(_, rows)| rows).sum::<u64>();
    let code = |field: &Field| field.role == "axis" && !named(&field.path, LABEL_WORDS) && (named(&field.path, CODE_WORDS) || named(&field.path, OBJECT_WORDS) || strings(field) == 0 || field.shape.as_deref().is_some_and(|shape| shape.contains('9') && !shape.contains(' ')));
    let score = |code: &Field, text: &Field| {
        let first = |field: &Field| words(&field.path).into_iter().next().unwrap_or_default();
        4 * u8::from(named(&text.path, LABEL_WORDS)) + 2 * u8::from(first(code) == first(text) || text.path.starts_with(&code.path)) + u8::from(text.length.map(|(_, high)| high) > code.length.map(|(_, high)| high))
    };
    let mut pairs = fields.iter().enumerate().filter(|(_, field)| kept(field) && code(field))
        .flat_map(|(at, code)| fields.iter().enumerate().filter(move |(other, text)| *other != at && kept(text) && strings(text) * 20 >= text.filled * 19 && text.role != "measure" && text.distinct <= code.distinct + code.distinct / 4 && text.distinct * 4 >= code.distinct).map(move |(other, text)| (std::cmp::Reverse(score(code, text)), at, other)))
        .collect::<Vec<_>>();
    pairs.sort();
    let entity = fields.iter().find(|field| field.role == "axis" && field.values.is_some() && (2..=ENTITIES).contains(&field.distinct) && named(&field.path, ENTITY_WORDS)).map(|field| field.path.clone());
    for (_, at, other) in pairs.into_iter().take(LABEL_PAIRS) {
        let (code, text, distinct) = (fields[at].path.clone(), fields[other].path.clone(), fields[at].distinct);
        // The codes with a single text, and all of them, by the entity's field too when given.
        let single = |by: Option<&str>| -> Option<(u64, u64)> {
            let entity = by.map(|by| format!("{by} as e, ")).unwrap_or_default();
            let rows = read(format!("on {collection} | group | by {entity}{code} as c, {text} as t | count as n | end")).ok()?;
            let mut texts = HashMap::<(Option<String>, String), u64>::new();
            for row in &rows {
                if let (Some(code), Some(_)) = (row.get("c").and_then(key), row.get("t").and_then(key)) { *texts.entry((row.get("e").and_then(key), code)).or_default() += 1; }
            }
            Some((texts.values().filter(|texts| **texts == 1).count() as u64, texts.len() as u64))
        };
        if read(format!("on {collection} | group | by {code} as c, {text} as t | count as n | end | count as n")).map_or(true, |rows| count(rows.first()) > distinct + distinct / 4 + 1) { continue }
        let Some((one, all)) = single(None) else { continue };
        let found = if one * 10 >= all * 9 { Some((one, all, None)) } else if one * 2 >= all {
            entity.as_deref().filter(|entity| *entity != code && *entity != text).and_then(|entity| single(Some(entity)).filter(|(one, all)| one * 10 >= all * 9).map(|(one, all)| (one, all, Some(entity.to_owned()))))
        } else { None };
        if let Some((one, all, by)) = found.filter(|(_, all, _)| *all >= 2) { fields[at].labels.push(Label { field: text, share: (one as f64 / all as f64 * 1000.0).round() / 1000.0, conflicts: all - one, by }); }
    }
}

/// The fields written from another of the same rows (T5, T6, T7): a text axis whose values are, in 99 % of the rows
/// holding both, a fixed-length prefix of another axis's or its code before a separator (`client_type` the four first
/// characters of `client`, `family2` the article's code before its `-`), the other having more values. Tested on the
/// value sets first, then on the rows, [`LABEL_PAIRS`] at most.
fn derived(read: &Read<'_>, collection: &str, fields: &mut [Field]) {
    // A code of its own on each row (an article list's) is an attribute; what is written from it repeats, an axis.
    let text = |field: &Field, roles: &[&str]| roles.contains(&field.role) && field.values.is_some() && field.skipped.is_none() && field.distinct >= 2 && field.length.is_some() && !BOOKKEEPING.contains(&field.path.as_str());
    let mut tested = 0;
    for at in 0..fields.len() {
        let all: &[Field] = fields;
        let (own, Some((low, high))) = (&all[at], all[at].length.filter(|_| text(&all[at], &["axis"]))) else { continue };
        // The code before a separator first, as links try it: it holds when the codes' lengths change.
        let transforms = SEPARATORS.map(Transform::Head).into_iter().chain((low == high).then_some(Transform::Prefix(low))).collect::<Vec<_>>();
        let sources = all.iter().enumerate().filter(|(other, from)| *other != at && text(from, &["axis", "attribute"]) && from.distinct > own.distinct && from.length.is_some_and(|(low, _)| low > high)).map(|(other, _)| other).collect::<Vec<_>>();
        let found = transforms.iter().flat_map(|transform| sources.iter().map(move |other| (*transform, *other))).find(|(transform, other)| {
            let (Some(values), Some(from)) = (&own.values, &all[*other].values) else { return false };
            // A field written from another holds what is written from its values: a sample of them tells most pairs apart.
            let sample = from.keys().take(64).collect::<Vec<_>>();
            if sample.iter().filter(|value| values.contains_key(&code(transform.apply(value)))).count() * 10 < sample.len() * 9 { return false }
            let written = transform.values(from);
            values.keys().filter(|value| written.contains_key(*value)).count() * 100 >= values.len() * 99 && written.len() * 10 <= values.len() * 11
        });
        let Some((transform, other)) = found else { continue };
        if tested == LABEL_PAIRS { return }
        tested += 1;
        let (path, from) = (fields[at].path.clone(), fields[other].path.clone());
        let Ok(rows) = read(format!("on {collection} | where {from}? != null and {path}? != null | derive ok = {} == {path} | group | by ok | count as n | end", transform.expression(&from))) else { continue };
        let (mut same, mut all) = (0, 0);
        for row in &rows { let n = count(Some(row)); all += n; if row.get("ok").and_then(Value::as_bool) == Some(true) { same += n } }
        if all > 0 && same * 100 >= all * 99 { fields[at].derived = Some((from, transform, (same as f64 / all as f64 * 1000.0).round() / 1000.0)); }
    }
}

/// The keys of two fields of a collection of [`VALUES_CAP`] rows at most (a list a code refers to, not a collection of
/// facts): a code qualified by a field of [`ENTITIES`] values at most (a type, an entity, a source), of the [`KEY_FIELDS`]
/// most varied fields that are no key alone, filled in nine rows in ten, neither a measure, a time, a flag, a label nor
/// free text, whose values could make as many pairs as rows; [`KEYS`] at most. Any field paired with a code that is
/// almost a key alone makes pairs of their own: only a qualifier, a category, tells codes that repeat apart (LP ONE:
/// (code, city), (number, quantity left)).
fn keys(read: &Read<'_>, collection: &str, fields: &[Field], documents: u64) -> Vec<Key> {
    if !(2..=VALUES_CAP).contains(&documents) { return Vec::new() }
    let part = |field: &&Field| field.values.is_some() && field.skipped.is_none() && !matches!(field.role, "measure" | "time") && field.distinct >= 2 && field.distinct * 100 < field.filled * 99 && field.filled * 10 >= documents * 9
        && field.length.is_none_or(|(_, high)| high <= 64) && !field.types.iter().any(|(kind, _)| *kind == "bool") && !named(&field.path, LABEL_WORDS) && !BOOKKEEPING.contains(&field.path.as_str()) && crate::view::is_name(&field.path);
    let mut parts = fields.iter().filter(part).collect::<Vec<_>>();
    parts.sort_by_key(|field| std::cmp::Reverse(field.distinct));
    parts.truncate(KEY_FIELDS);
    let mut out = Vec::new();
    for (at, a) in parts.iter().enumerate() {
        for b in &parts[at + 1..] {
            if out.len() == KEYS { return out }
            // The code repeats (3 rows and 1 % at least) and the qualifier is a category: each value on 4 rows or more.
            let repeated = a.filled - a.distinct;
            if a.distinct.saturating_mul(b.distinct) * 100 < a.filled.min(b.filled) * 99 || b.distinct > ENTITIES || a.distinct <= b.distinct || repeated < 3 || repeated * 100 < a.filled || b.distinct * 4 > b.filled { continue }
            let (x, y) = (&a.path, &b.path);
            let Ok(rows) = read(format!("on {collection} | where {x}? != null and {y}? != null | group | by {x} as a, {y} as b | count as n | end")) else { continue };
            let (mut tuples, mut all) = (HashMap::new(), 0);
            for row in &rows {
                if let (Some(a), Some(b)) = (row.get("a").and_then(key), row.get("b").and_then(key)) { let rows = count(Some(row)); all += rows; *tuples.entry(pair(&a, &b)).or_default() += rows; }
            }
            if all * 10 >= documents * 9 && tuples.len() as u64 * 100 >= all * 99 { out.push(Key { fields: [x.clone(), y.clone()], tuples }) }
        }
    }
    out
}

/// The first and last of a time field's values: numbers as numbers, else texts and dates in their order (ISO).
fn range(values: &HashMap<String, u64>) -> Option<JsonValue> {
    match values.keys().map(|value| value.parse::<f64>().ok()).collect::<Option<Vec<_>>>() {
        Some(numbers) if !numbers.is_empty() => Some(json!([numbers.iter().copied().fold(f64::INFINITY, f64::min), numbers.iter().copied().fold(f64::NEG_INFINITY, f64::max)])),
        Some(_) => None,
        None => Some(json!([values.keys().min()?, values.keys().max()?])),
    }
}

/// The profile as `collections.describe` answers it.
pub(crate) fn to_json(profile: &Profile, stale: bool) -> JsonValue {
    let fields = profile.fields.iter().map(|field| {
        let mut out = Map::new();
        out.insert("path".into(), field.path.clone().into());
        if let Some(skipped) = &field.skipped { out.insert("skipped".into(), skipped.clone().into()); return JsonValue::Object(out) }
        out.insert("types".into(), field.types.iter().map(|(kind, rows)| ((*kind).to_owned(), JsonValue::from(*rows))).collect::<Map<_, _>>().into());
        for (name, value) in [("filled", json!(field.filled)), ("empty", json!(profile.documents.saturating_sub(field.filled))), ("distinct", json!(field.distinct)), ("unique", json!(field.filled > 0 && field.distinct == field.filled)), ("valuesKept", json!(field.values.is_some())), ("role", json!(field.role))] { out.insert(name.into(), value); }
        if field.numbered { out.insert("numbered".into(), true.into()); }
        if field.words { out.insert("words".into(), true.into()); }
        if !field.top.is_empty() { out.insert("top".into(), field.top.iter().map(|(value, rows)| json!([value, rows])).collect::<Vec<_>>().into()); }
        if let Some((min, max)) = field.length { out.insert("length".into(), json!({"min": min, "max": max})); }
        if let Some(shape) = &field.shape { out.insert("shape".into(), shape.clone().into()); }
        if let Some(range) = field.values.as_ref().filter(|_| field.role == "time").and_then(range) { out.insert("range".into(), range); }
        if !field.labels.is_empty() { out.insert("labels".into(), field.labels.iter().map(|label| { let mut out = json!({"field": label.field, "share": label.share, "conflicts": label.conflicts}); if let Some(by) = &label.by { out["by"] = by.clone().into() } out }).collect::<Vec<_>>().into()); }
        if let Some((from, transform, share)) = &field.derived { out.insert("derived".into(), json!({"from": from, "transform": transform.to_json(from), "share": share})); }
        JsonValue::Object(out)
    }).collect::<Vec<_>>();
    let mut out = json!({"collection": profile.collection, "documents": profile.documents, "profiledAt": profile.at, "stale": stale, "observedRows": OBSERVED, "fields": fields});
    if !profile.keys.is_empty() { out["keys"] = profile.keys.iter().map(|key| json!({"fields": key.fields, "distinct": key.tuples.len()})).collect::<Vec<_>>().into() }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{model::value::Number, storage::MemoryStorage};

    fn engine() -> Engine {
        let engine = Engine::new(Arc::new(MemoryStorage::new()));
        crate::view::execute(&engine, None, r#"on values [{client: "C01", name: "Ada", ref: "R1", account: 601, amount: 10.5, day: "2025-01-02", entry: "02/01/2025", address: {country: "FR"}}, {client: "C01", name: "Ada", ref: "R2", account: 601, amount: 3, day: "2025-01-02"}, {client: "C01", name: "Ada", ref: "R3", account: 602, amount: 7, day: "2025-02-01"}, {client: "C02", name: "Bob", ref: "R4", account: 602, amount: 1, day: "2025-02-01", note: "late"}, {client: "C02", name: "Bob", ref: "R5", account: 603, amount: 2, day: "2025-03-01"}, {client: "C03", name: "Cy", ref: "R6", account: 603, amount: 2, day: "2025-03-01"}] | derive day = to_date(day) | into sales"#, false).unwrap();
        engine
    }
    fn field<'a>(profile: &'a Profile, path: &str) -> &'a Field { profile.fields.iter().find(|field| field.path == path).unwrap() }

    #[test] fn values_tell_codes_measures_times_and_words_whatever_the_names() { let numbers = |name: &str, values: &[f64]| { let mut evidence = Evidence::new(); values.iter().for_each(|value| evidence.number(*value)); evidence.numbers(name, values.len() as u64) }; let texts = |values: &[&str]| { let mut evidence = Evidence::new(); values.iter().for_each(|value| evidence.text(value)); evidence.texts("x", false) }; let range = |from: i32, to: i32| (from..to).map(f64::from).collect::<Vec<_>>(); assert_eq!(numbers("x", &[239_979_641.0, 492_942_123.0, 190_487_303.0]), ("axis", false)); assert_eq!(numbers("x", &range(202_944, 203_000)), ("axis", false)); assert_eq!(numbers("x", &[2.5, 3.0]), ("measure", false)); assert_eq!(numbers("x", &[-4.0, 120.0, 130.0]), ("measure", false)); assert_eq!(numbers("x", &[2024.0, 2025.0]), ("axis", false)); assert_eq!(numbers("quantité", &[2024.0, 2025.0]), ("measure", false)); assert_eq!(numbers("x", &[1_669_852_800_000.0, 1_672_531_200_000.0]), ("time", false)); /* Numbers 14 to 399, of no one width: maybe codes; counts from 0, or round, not. */ assert_eq!(numbers("x", &range(14, 400)), ("measure", true)); assert_eq!(numbers("x", &range(0, 300)), ("measure", false)); assert_eq!(numbers("x", &range(3, 300).iter().map(|value| value * 10.0).collect::<Vec<_>>()), ("measure", false)); assert_eq!(numbers("x", &range(1, 300)), ("measure", false)); assert_eq!(texts(&["X00001", "X00002", "CTR-17088-001"]), ("axis", false)); assert_eq!(texts(&["Epsilon Groupe SAS", "Proxima Industrie", "Valoria"]), ("attribute", true)); assert_eq!(texts(&["Nord", "Sud", "Est"]), ("attribute", false)); }
    #[test] fn values_meet_as_links_compare_them() { assert_eq!(key(&Value::string(" C01 ")), Some("C01".into())); assert_eq!([key(&Value::string("0c000012")), key(&Value::string("010")), key(&Value::string(" 000 "))], [Some("0C000012".into()), Some("10".into()), Some("0".into())]); assert_eq!(key(&Value::Number(Number::float(1_701_000_050.0).unwrap())), Some("1701000050".into())); assert_eq!(key(&Value::Number(Number::float(2.5).unwrap())), Some("2.5".into())); assert_eq!(key(&Value::date(20_090)), Some("2025-01-02".into())); assert_eq!(key(&Value::Null), None); assert_eq!(shape("AB-12é"), "AA-99A"); assert_eq!(words("compte_lib CAFacture tPeriode"), ["compte", "lib", "cafacture", "t", "periode"]); assert!(named("ecriture_libelles", LABEL_WORDS) && !named("libre", LABEL_WORDS)); }
    #[test] fn a_profile_tells_each_field_its_values_role_and_labels() { let engine = engine(); let (profile, stale) = describe(&engine, None, "sales").unwrap(); assert!(!stale); assert_eq!(profile.documents, 6); let client = field(&profile, "client"); assert_eq!((client.filled, client.distinct, client.role, client.length, client.shape.as_deref()), (6, 3, "axis", Some((3, 3)), Some("A99"))); assert_eq!(client.top[0], (json!("C01"), 3)); assert_eq!(client.labels, [Label { field: "name".into(), share: 1.0, conflicts: 0, by: None }]); assert_eq!(client.values.as_ref().unwrap()["C02"], 2); let roles = ["ref", "account", "amount", "day", "entry", "address.country"].map(|path| field(&profile, path).role); assert_eq!(roles, ["axis", "axis", "measure", "time", "time", "attribute"]); assert_eq!(field(&profile, "day").types, [("date", 6)]); let amount = field(&profile, "amount"); assert!(amount.values.is_none() && !amount.top.is_empty()); let note = field(&profile, "note"); assert_eq!((note.filled, note.types.as_slice()), (1, [("null", 5), ("string", 1)].as_slice())); let out = to_json(&profile, stale); let reference = out["fields"].as_array().unwrap().iter().find(|field| field["path"] == "ref").unwrap(); assert_eq!((reference["unique"].clone(), reference["empty"].clone()), (json!(true), json!(0))); assert_eq!(out["documents"], 6); let day = out["fields"].as_array().unwrap().iter().find(|field| field["path"] == "day").unwrap(); assert!(day["range"][0].as_str().zip(day["range"][1].as_str()).is_some_and(|(first, last)| first.len() == 10 && first <= last)); }
    #[test] fn a_code_labelled_in_each_entity_and_a_field_written_from_another_are_told() { let engine = Engine::new(Arc::new(MemoryStorage::new())); /* Ten journals, two of them named apart by each of two companies; a client's type its four first digits, a family its article's code before the dash. */ let rows = (0..200).map(|n| { let (entity, journal) = (["PDP", "PLP"][n / 10 % 2], n % 10); let label = if journal < 2 { format!("Journal {journal} {entity}") } else { format!("Journal {journal}") }; format!(r#"{{entity: "{entity}", journal_code: "J{journal:02}", journal_lib: "{label}", client: "{}{:06}", client_type: "{}", article: "{}.{:03}-{:03}.0", family: "{}.{:03}"}}"#, 1701 + n % 3, n, 1701 + n % 3, n % 4, n % 7, n, n % 4, n % 7) }).collect::<Vec<_>>().join(", "); crate::view::execute(&engine, None, &format!("on values [{rows}] | into fec"), false).unwrap(); let (profile, _) = describe(&engine, None, "fec").unwrap(); assert_eq!(field(&profile, "journal_code").labels, [Label { field: "journal_lib".into(), share: 1.0, conflicts: 0, by: Some("entity".into()) }]); assert_eq!(field(&profile, "client_type").derived, Some(("client".into(), Transform::Prefix(4), 1.0))); assert_eq!(field(&profile, "family").derived, Some(("article".into(), Transform::Head("-"), 1.0))); assert_eq!(to_json(&profile, false)["fields"].as_array().unwrap().iter().find(|field| field["path"] == "client_type").unwrap()["derived"]["transform"]["expression"], "if(client? != null, substr(to_string(client?), 0, 4), null)"); assert_eq!((Transform::Head(" ").apply("974 CASTELNAUD"), Transform::Prefix(4).apply("17"), Transform::Head(" - ").expression("site")), ("974", "17", r#"if(site? != null, at(split(to_string(site?), " - "), 0), null)"#.to_owned())); }
    #[test] fn a_profile_is_kept_until_its_collection_changes_then_read_again_in_the_background() { let engine = engine(); let (first, _) = describe(&engine, None, "sales").unwrap(); assert!(Arc::ptr_eq(&first, &describe(&engine, None, "sales").unwrap().0)); crate::view::execute(&engine, None, r#"on sales | insert {client: "C04"}"#, false).unwrap(); let (stale, flag) = describe(&engine, None, "sales").unwrap(); assert!(flag && Arc::ptr_eq(&first, &stale)); let start = std::time::Instant::now(); while describe(&engine, None, "sales").unwrap().1 { assert!(start.elapsed().as_secs() < 10, "never read again"); std::thread::sleep(std::time::Duration::from_millis(10)); } assert_eq!(describe(&engine, None, "sales").unwrap().0.documents, 7); /* A Place reads its own rows. */ crate::view::execute(&engine, None, r#"on sales | insert {_place: "p", client: "P1"}"#, false).unwrap(); let (place, _) = describe(&engine, Some(&DocumentScope::for_place("p")), "sales").unwrap(); assert_eq!((place.documents, field(&place, "client").distinct), (1, 1)); }
}
