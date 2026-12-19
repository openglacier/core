#![cfg_attr(rustfmt, rustfmt_skip)]
//! Compiler of an intent into an App (wip/APP_MODELE_SEMANTIQUE.md, step 7). The language model writes a short intent,
//! one key per line (`src/service/intent_rules.txt`); this code turns it into an App definition og-hub renders as it renders the
//! Builder's: report blocks over the sources of the Place, a filter bar carrying the period, granularity and comparison.
//!
//! - Finance indicators read the view `finance.indicators` (sources `indicators`, `history`, `history_month`, as the
//!   finance Apps name them); a table of the Place (`ventes`, `creances`…) reads one grouped query by month and by the
//!   axes the intent names, whose fields carry the units, directions and aggregations of `place.schema`. A measure
//!   averaged over rows (`aggregate: avg`) is summed with the number of rows and read as their ratio.
//! - Template blocks (`modele:creances.clientaging`) copy the block an installed App offers (`template` on the block,
//!   listed by `place.schema`) with the sources it reads.
//! - A period of N months (`12m`) is a rolling window of the analysis bar (`r12`); finance indicators by entity read the
//!   view with one row per entity (`byEntity`); a ranking by `tri: … asc` or `ecart asc|desc` sets the order of its block.
//! - Every analysis has the same structure (2026-12-18): its object in a sentence (`objet`, with what the data lack), its
//!   key indicators on one line (`cles`, five at most), its charts and short tables, the first beside a commentary, then
//!   its sources: the data, opened in the Tableur, and the installed Apps that show the same.
//! - What the runtime cannot show yet is compiled to the closest it can and listed in `gaps`, never dropped silently
//!   (a ratio of two indicators, a template the Place lacks).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Map, Value as JsonValue};

use crate::helpers::{fnv1a64, JsonFields};

#[derive(Debug, Clone, PartialEq)]
pub struct Intent {
    pub but: String, pub mesures: Vec<String>, pub dims: Vec<String>, pub filtres: Vec<(String, String)>, pub periode: String,
    pub gran: String, pub cmp: String, pub blocs: Vec<String>, pub top: Option<u32>, pub tri: Option<String>, pub note: Option<String>,
    /// The key indicators heading the App, beside the measures asked; the object of the analysis, in a sentence.
    pub cles: Vec<String>, pub objet: Option<String>,
    /// The parts of the structure a follow-up took off (`-blocs: kpi`, `-blocs: commentaire`).
    pub sans: Vec<String>,
}

impl Default for Intent {
    fn default() -> Self { Intent { but: String::new(), mesures: vec![], dims: vec![], filtres: vec![], periode: "dernier".into(), gran: "ytd".into(), cmp: "n1".into(), blocs: vec![], top: None, tri: None, note: None, cles: vec![], objet: None, sans: vec![] } }
}

/// Values of a list key, split on the commas outside parentheses (`ratio(a, b)` stays one value, written without spaces).
fn split_values(text: &str) -> Vec<String> {
    let (mut out, mut depth, mut current) = (vec![], 0i32, String::new());
    for character in text.chars() {
        match character { '(' => depth += 1, ')' => depth -= 1, ',' if depth == 0 => { out.push(std::mem::take(&mut current)); continue; } _ => {} }
        current.push(character);
    }
    out.push(current);
    out.into_iter().map(|value| { let value = value.trim(); if value.starts_with("ratio(") { value.split_whitespace().collect() } else { value.to_owned() } }).filter(|value: &String| !value.is_empty()).collect()
}

/// A list without its repeats nor a ratio of a measure to itself: what a model looping on one item writes.
fn distinct(values: Vec<String>) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    for value in values {
        let to_itself = value.strip_prefix("ratio(").and_then(|rest| rest.strip_suffix(')')).and_then(|inner| inner.split_once(',')).is_some_and(|(a, b)| a == b);
        if !to_itself && !out.contains(&value) { out.push(value); }
    }
    out
}

fn filter_pair(value: &str) -> Option<(String, String)> { let (axis, code) = value.split_once('=')?; Some((axis.trim().to_owned(), code.trim().to_owned())) }

impl Intent {
    /// An intent, or the previous one with a diff applied: `+key: values` adds, `-key: values` removes, `=key: value`
    /// replaces. A key with one value (period, granularity, comparison, top, sort) is always replaced, whatever the sign.
    pub fn parse(text: &str, previous: Option<&Intent>) -> Intent {
        let mut intent = previous.cloned().unwrap_or_default();
        for line in text.lines() {
            let line = line.trim();
            let (sign, rest) = match line.chars().next() { Some(sign @ ('+' | '-' | '=')) => (sign, line[1..].trim_start()), _ => ('=', line) };
            let Some((key, value)) = rest.split_once(':') else { continue };
            let (key, value) = (key.trim(), value.trim());
            let list = match key {
                "mesures" => &mut intent.mesures, "dims" => &mut intent.dims, "blocs" => &mut intent.blocs, "cles" => &mut intent.cles,
                "filtres" => {
                    let pairs: Vec<_> = split_values(value).iter().filter_map(|value| filter_pair(value)).collect();
                    match (sign, previous.is_some()) {
                        ('-', _) => intent.filtres.retain(|pair| !pairs.contains(pair)),
                        ('+', _) => for pair in pairs { if !intent.filtres.contains(&pair) { intent.filtres.push(pair); } },
                        _ => intent.filtres = pairs,
                    }
                    continue;
                }
                "but" => { intent.but = value.into(); continue; }
                "periode" => { intent.periode = value.into(); continue; }
                "gran" => { intent.gran = value.into(); continue; }
                "cmp" => { intent.cmp = value.into(); continue; }
                "top" => { intent.top = value.parse().ok(); continue; }
                "tri" => { intent.tri = Some(value.into()).filter(|value: &String| !value.is_empty()); continue; }
                "note" => { intent.note = Some(value.into()).filter(|value: &String| !value.is_empty()); continue; }
                "objet" => { intent.objet = Some(value.into()).filter(|value: &String| !value.is_empty()); continue; }
                _ => continue,
            };
            let values = distinct(split_values(value));
            match sign {
                '-' => list.retain(|item| !values.contains(item)),
                '+' => for value in &values { if !list.contains(value) { list.push(value.clone()); } },
                _ => list.clone_from(&values),
            }
            match (key, sign) {
                // A measure taken off is no key indicator either; other measures bring their own.
                ("mesures", '-') => intent.cles.retain(|item| !values.contains(item)),
                ("mesures", '=') if previous.is_some() => intent.cles.clear(),
                ("blocs", '-') => for value in values { if !intent.sans.contains(&value) { intent.sans.push(value); } },
                ("blocs", _) => intent.sans.retain(|item| !values.contains(item)),
                _ => {}
            }
        }
        intent
    }

    /// The period equivalences of the bench (`run.py`, `normp`): the latest month is `dernier`, `M03` the last March the
    /// data hold, the current year `ytd`, and a year to date shown by year is a year to date.
    pub fn normalize(&mut self, last: (i32, u32)) {
        let (year, month) = last;
        if let Some(wanted) = self.periode.strip_prefix('M').and_then(|text| text.parse::<u32>().ok()).filter(|_| self.periode.len() == 3) {
            self.periode = format!("{}-{wanted:02}", if wanted > month { year - 1 } else { year });
        }
        if self.periode == format!("{year}-{month:02}") { self.periode = "dernier".into(); }
        if self.periode == year.to_string() { self.periode = "ytd".into(); }
        if self.periode == "ytd" && self.gran == "annee" { self.gran = "ytd".into(); }
    }
}

// ---------------------------------------------------------------- catalog of the Place

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Lang { Fr, En }

#[derive(Debug, Clone)]
struct Label { fr: String, en: String }
impl Label {
    fn of(value: Option<&JsonValue>, fallback: &str) -> Label {
        match value {
            Some(JsonValue::Object(map)) => { let fr = map.str_field("fr").unwrap_or(fallback).to_owned(); Label { en: map.str_field("en").map_or_else(|| fr.clone(), str::to_owned), fr } }
            Some(JsonValue::String(text)) => Label { fr: text.clone(), en: text.clone() },
            _ => Label { fr: fallback.into(), en: fallback.into() },
        }
    }
    fn get(&self, lang: Lang) -> &str { if lang == Lang::Fr { &self.fr } else { &self.en } }
}

#[derive(Debug, Clone)]
struct Field { name: String, label: Label, unit: String, good: String, aggregate: String, ratio: Option<(String, String)>, axis: bool, dimension: Option<String>,
    /// For an axis, its referential (`values`): the collection, its code field and its label field.
    values: Option<(String, String, String)>,
    /// For a measure, the finance indicator it details (`ventes.revenue` details `ca`).
    indicator: Option<String>,
    /// For an axis the row lacks, reached through a referential ([`reached`]): the key on the row, the referential and its code.
    via: Option<(String, String, String)> }

#[derive(Debug, Clone)]
struct Table { collection: String, fields: Vec<Field>, columns: Vec<String>,
    /// What its App calls it, and the instance of that App.
    label: Label, owner: String,
    /// Its dates are milliseconds (`held::filled`).
    epoch: bool }
impl Table { fn field(&self, name: &str) -> Option<&Field> { self.fields.iter().find(|field| field.name == name) } }

/// An App installed in the Place: what its blocks show, in their order.
#[derive(Debug, Clone)]
struct Installed { instance: String, app: String, name: Label, shows: Vec<String> }

/// A block an installed App offers: its node, the sources it reads, the instance of the App.
#[derive(Debug, Clone)]
struct Template { block: JsonValue, sources: Map<String, JsonValue>, instance: String }

#[derive(Debug, Clone)]
pub struct Catalog { last: (i32, u32), opening: u32, indicators: BTreeMap<String, Field>, tables: BTreeMap<String, Table>, templates: BTreeMap<String, Template>, apps: Vec<Installed> }

fn month_of(text: &str) -> Option<(i32, u32)> { let (year, month) = text.split_once('-')?; Some((year.parse().ok()?, month.get(..2)?.parse().ok().filter(|month| (1..=12).contains(month))?)) }

impl Catalog {
    /// The unit of an indicator (`amount`, `days`, `percent`…).
    pub fn indicator_unit(&self, id: &str) -> Option<&str> { self.indicators.get(id).map(|field| field.unit.as_str()) }
    /// The month the fiscal year opens (1: January).
    pub fn opening(&self) -> u32 { self.opening }

    /// From the answer of `place.schema` (its template blocks included), the rows of `finance.indicators.definitions` and
    /// the last month of the data (`2026-09`).
    pub fn new(schema: &JsonValue, definitions: &[JsonValue], last: &str) -> Result<Catalog, String> {
        let last = month_of(last).ok_or_else(|| format!("invalid last month {last:?}"))?;
        let indicators = definitions.iter().filter_map(|row| {
            let id = row.str_field("id")?;
            Some((id.to_owned(), Field { name: id.into(), label: Label { fr: row.str_field("label_fr").unwrap_or(id).into(), en: row.str_field("label_en").unwrap_or(id).into() },
                unit: row.str_field("unit").unwrap_or("amount").into(), good: row.str_field("good").unwrap_or("up").into(), aggregate: "last".into(), ratio: None, axis: false, dimension: None, values: None, indicator: None, via: None }))
        }).collect();
        let mut tables = BTreeMap::new();
        for collection in schema.array_field("collections").map_or(&[][..], Vec::as_slice) {
            let field_of = |field: &JsonValue| -> Option<Field> {
                let name = field.str_field("name")?;
                let ratio = (field.str_field("type") == Some("ratio")).then(|| (field.string_field("num"), field.string_field("den")));
                let measure = field.str_field("role") == Some("measure") || field.str_field("type") == Some("number") && field.get("role").is_none();
                let axis = field.str_field("role") == Some("axis");
                (measure || axis || ratio.is_some()).then(|| Field { name: name.into(), label: Label::of(field.get("label"), name), unit: field.str_field("unit").unwrap_or("number").into(),
                    good: field.str_field("good").unwrap_or("up").into(), aggregate: field.str_field("aggregate").unwrap_or("sum").into(), ratio, axis, dimension: field.str_field("dimension").map(str::to_owned),
                    values: field["values"].str_field("source").zip(field["values"].str_field("code")).filter(|_| axis)
                        .map(|(source, code)| (source.to_owned(), code.to_owned(), field["values"].str_field("label").unwrap_or(code).to_owned())),
                    indicator: field.str_field("indicator").filter(|_| !axis).map(str::to_owned), via: None })
            };
            let mut fields: Vec<Field> = collection.array_field("fields").map_or(&[][..], Vec::as_slice).iter().filter_map(field_of).collect();
            fields.extend(reached(schema, collection).into_iter().filter_map(|(key, source, code, field)| Some(Field { values: None, via: Some((key, source, code)), ..field_of(field)? })));
            let columns = collection.array_field("fields").map_or(&[][..], Vec::as_slice).iter().filter_map(|field| field.str_field("name")).map(str::to_owned).collect();
            let Some(name) = collection.str_field("name") else { continue };
            let owner = collection["owner"].string_field("instanceId");
            let label = schema.array_field("tables").into_iter().flatten().find(|table| table.str_field("collection") == Some(name) && table.str_field("instanceId") == Some(owner.as_str())).and_then(|table| table.get("label"));
            tables.insert(name.to_owned(), Table { collection: name.into(), fields, columns, label: Label::of(label, name), owner, epoch: collection["epoch"] == true });
        }
        let templates = schema.array_field("templates").map_or(&[][..], Vec::as_slice).iter()
            .map(|template| (template.string_field("name"), Template { block: template["block"].clone(), sources: template.object_field("sources").cloned().unwrap_or_default(), instance: template.string_field("instanceId") })).collect();
        let apps = schema.array_field("instances").map_or(&[][..], Vec::as_slice).iter().map(|instance| Installed { instance: instance.string_field("instanceId"), app: instance.string_field("appId"), name: Label::of(instance.get("name"), instance.str_field("appId").unwrap_or_default()),
            shows: instance.array_field("shows").map_or(&[][..], Vec::as_slice).iter().filter_map(JsonValue::as_str).map(str::to_owned).collect() }).collect();
        Ok(Catalog { last, opening: 1, indicators, tables, templates, apps })
    }

    // What the check of the data reads (`held.rs`).
    pub fn is_table(&self, name: &str) -> bool { self.tables.contains_key(name) }
    pub fn source_label(&self, name: &str, lang: Lang) -> String { self.tables.get(name).map_or(name, |table| table.label.get(lang)).to_owned() }
    /// The App whose tables hold a collection.
    pub fn owner_name(&self, name: &str, lang: Lang) -> Option<String> { let owner = &self.tables.get(name)?.owner; Some(self.apps.iter().find(|app| app.instance == *owner)?.name.get(lang).to_owned()) }
    /// The dated tables of the App a template comes from (none: it reads the accounts), and its name.
    pub fn template_data(&self, name: &str, lang: Lang) -> (Vec<String>, String) {
        let instance = self.templates.get(name).map(|template| template.instance.as_str()).unwrap_or_default();
        let dated = self.tables.values().filter(|table| table.owner == instance && table.columns.iter().any(|column| column == "date")).map(|table| table.collection.clone()).collect();
        (dated, self.apps.iter().find(|app| app.instance == instance).map_or(name, |app| app.name.get(lang)).to_owned())
    }
    /// The fields of the sources of an App a measure is read from: a ratio by both its terms, an average by its sum.
    pub fn read_by(&self, id: &str) -> Vec<(String, String)> {
        if let Some(inner) = id.strip_prefix("ratio(").and_then(|rest| rest.strip_suffix(')')) { return inner.split(',').flat_map(|part| self.read_by(part.trim())).collect(); }
        let Some((table, name)) = id.split_once('.') else { return vec![(FINANCE.into(), id.into())] };
        let read = |field: &Field| if field.aggregate == "avg" { format!("{}_sum", field.name) } else { field.name.clone() };
        match self.tables.get(table).map(|table| (table, table.field(name))) {
            Some((found, Some(field))) => match &field.ratio { Some((num, den)) => [num, den].into_iter().map(|part| (table.to_owned(), found.field(part).map_or_else(|| part.clone(), read))).collect(), None => vec![(table.to_owned(), read(field))] },
            _ => vec![(table.to_owned(), name.to_owned())],
        }
    }
    /// The measure of a table detailing a finance indicator.
    pub fn detail_of(&self, table: &str, indicator: &str) -> Option<String> { self.tables.get(table)?.fields.iter().find(|field| !field.axis && field.indicator.as_deref() == Some(indicator)).map(|field| field.name.clone()) }
    pub fn label_of(&self, id: &str, lang: Lang) -> String {
        if let Some((num, den)) = id.strip_prefix("ratio(").and_then(|rest| rest.strip_suffix(')')).and_then(|inner| inner.split_once(',')) { return format!("{} / {}", self.label_of(num.trim(), lang), self.label_of(den.trim(), lang)); }
        match id.split_once('.') { Some((table, name)) => self.tables.get(table).and_then(|table| table.field(name)), None => self.indicators.get(id) }.map_or(id, |field| field.label.get(lang)).to_owned()
    }

    /// What an intent is about: its measures, a table's measure named by the indicator it details, a ratio by both terms.
    pub fn subject(&self, intent: &Intent) -> BTreeSet<String> {
        let name = |id: &str| id.split_once('.').and_then(|(table, name)| self.tables.get(table)?.field(name)?.indicator.clone()).unwrap_or_else(|| id.to_owned());
        intent.mesures.iter().flat_map(|id| id.strip_prefix("ratio(").and_then(|rest| rest.strip_suffix(')')).map_or(vec![id.as_str()], |inner| inner.split(',').collect())).map(|id| name(id.trim())).collect()
    }
}

/// The last line of an analysis: the data it reads, opened in the Tableur, then the installed Apps that show the same
/// (those its templates come from, those holding its tables, those showing most of its indicators, the most specific
/// first), three at most.
fn sources_of(groups: &[(String, Group)], templates: &[&Template], catalog: &Catalog, lang: Lang) -> Vec<JsonValue> {
    let mut items: Vec<JsonValue> = groups.iter().map(|(source, _)| { let label = catalog.tables.get(source).map_or(source.as_str(), |table| table.label.get(lang)); json!({"kind": "data", "collection": source, "label": label}) }).collect();
    let installed = |instance: &str| catalog.apps.iter().find(|app| app.instance == instance);
    let mut named: Vec<&Installed> = templates.iter().filter_map(|template| installed(&template.instance)).collect();
    for (source, entry) in groups {
        if source != FINANCE { named.extend(catalog.tables.get(source).and_then(|table| installed(&table.owner))); continue; }
        let shows = |app: &Installed| entry.measures.iter().chain(&entry.keys).filter(|field| app.shows.contains(&field.name)).count();
        let mut ranked: Vec<&Installed> = catalog.apps.iter().filter(|app| shows(app) > 0).collect();
        ranked.sort_by_key(|app| (std::cmp::Reverse(shows(app)), app.shows.len()));
        named.extend(ranked.into_iter().take(2));
    }
    let mut found: Vec<&Installed> = vec![];
    for app in named { if !app.shows.is_empty() && !found.iter().any(|other| other.instance == app.instance) { found.push(app); } }
    items.extend(found.into_iter().take(3).map(|app| json!({"kind": "app", "instanceId": app.instance, "appId": app.app, "label": app.name.get(lang)})));
    items
}

/// The axes `collection` reaches through its referentials, one hop (wip/LIENS_DONNEES.md §5.3): those its axes name
/// (`values`) and the relations the Place saved from them (`links`) to the code of a referential (a `values` source, a
/// referential of the Place): a relation to another field may be N:N, its row one of many. Each labelled axis of a
/// referential but its code, its label and the organisation, that the collection lacks and one key only reaches: (key,
/// referential, code, axis).
pub fn reached<'a>(schema: &'a JsonValue, collection: &JsonValue) -> Vec<(String, String, String, &'a JsonValue)> {
    fn list(value: &JsonValue) -> &[JsonValue] { value.as_array().map_or(&[][..], Vec::as_slice) }
    let name = collection.str_field("name").unwrap_or_default();
    let own: BTreeSet<&str> = list(&collection["fields"]).iter().filter_map(|field| field.str_field("name")).collect();
    let referential = |link: &JsonValue| { let (source, code) = (link["to"].str_field("collection"), link["to"].str_field("field"));
        list(&schema["collections"]).iter().flat_map(|other| list(&other["fields"])).any(|field| field["values"].str_field("source") == source && field["values"].str_field("code") == code)
            || list(&schema["referentials"]).iter().any(|item| item.str_field("collection") == source && item["key"].as_array().is_some_and(|key| key.len() == 1 && key[0].as_str() == code)) };
    let mut keys: Vec<(String, String, String, Option<&str>)> = vec![];
    for field in list(&collection["fields"]).iter().filter(|field| field.str_field("role") == Some("axis")) {
        let key = field.string_field("name");
        if let (Some(source), Some(code)) = (field["values"].str_field("source"), field["values"].str_field("code")) { keys.push((key.clone(), source.into(), code.into(), field["values"].str_field("label"))); }
        let saved = list(&schema["links"]).iter().filter(|link| link["from"].str_field("collection") == Some(name) && link["from"].str_field("field") == Some(key.as_str()) && referential(link));
        keys.extend(saved.map(|link| (key.clone(), link["to"].string_field("collection"), link["to"].string_field("field"), None)));
    }
    let mut out: Vec<(String, String, String, &JsonValue)> = vec![];
    for (key, source, code, label) in keys.into_iter().filter(|(_, source, _, _)| source != name) {
        let Some(target) = list(&schema["collections"]).iter().find(|other| other.str_field("name") == Some(source.as_str())) else { continue };
        for field in list(&target["fields"]) {
            let Some(axis) = field.str_field("name") else { continue };
            if field.str_field("role") != Some("axis") || field["label"].is_null() || axis == code || Some(axis) == label || field.str_field("dimension") == Some("org") || own.contains(axis)
                || out.iter().any(|(other, _, _, seen)| *other == key && seen.str_field("name") == Some(axis)) { continue }
            out.push((key.clone(), source.clone(), code.clone(), field));
        }
    }
    // An axis two keys reach is ambiguous (the type of the client or of the salesperson): left.
    let names: Vec<String> = out.iter().map(|(_, _, _, field)| field.string_field("name")).collect();
    out.retain(|(_, _, _, field)| names.iter().filter(|name| field.str_field("name") == Some(name.as_str())).count() == 1);
    out
}

// ---------------------------------------------------------------- compilation

#[derive(Debug)]
pub struct Compiled { pub definition: JsonValue, pub gaps: Vec<String> }

/// A source of the App: the finance indicators, or one table of the Place.
#[derive(Debug, Default)]
struct Group { measures: Vec<Field>, axes: Vec<Field>,
    /// The key indicators beside the measures asked: read with them, shown on the line of indicators only.
    keys: Vec<Field> }

pub(super) const FINANCE: &str = "finance";

/// Indicators heading an analysis at most: one line.
const KEYS: usize = 5;
/// The values of an axis past its largest, folded in one: it counts in the totals and in no ranking (og-hub analytics.js).
pub(super) const REST: &str = "…";
pub(super) fn month_text(month: i32) -> String { format!("{}-{:02}", month.div_euclid(12), month.rem_euclid(12) + 1) }
/// Rows a table shows at most: the rest is in the data its sources open.
const ROWS: u32 = 10;

pub fn compile(intent: &Intent, catalog: &Catalog, lang: Lang) -> Result<Compiled, String> { compile_noted(intent, catalog, lang, &[]) }

/// Compiles an intent; `notes` say what the data of the Place lack for it, under its object.
pub fn compile_noted(intent: &Intent, catalog: &Catalog, lang: Lang, notes: &[String]) -> Result<Compiled, String> {
    if intent.but == "hors" { return Err("hors".into()); }
    let mut intent = intent.clone();
    intent.normalize(catalog.last);
    let mut gaps = vec![];
    // Measures and axes by source, in the order of the intent.
    let mut groups: Vec<(String, Group)> = vec![];
    fn group<'a>(groups: &'a mut Vec<(String, Group)>, name: &str) -> &'a mut Group {
        if let Some(index) = groups.iter().position(|(key, _)| key == name) { return &mut groups[index].1; }
        groups.push((name.to_owned(), Group::default()));
        &mut groups.last_mut().unwrap().1
    }
    let resolve = |id: &str| -> Result<(String, Field), String> {
        if let Some((table, name)) = id.split_once('.') {
            let field = catalog.tables.get(table).and_then(|t| t.field(name)).ok_or_else(|| format!("unknown identifier {id:?}"))?;
            return Ok((table.to_owned(), field.clone()));
        }
        if let Some(field) = catalog.indicators.get(id) { return Ok((FINANCE.into(), field.clone())); }
        if id == "entity" { return Ok((FINANCE.into(), Field { name: "entity".into(), label: Label { fr: "Département".into(), en: "Department".into() }, unit: String::new(), good: String::new(), aggregate: String::new(), ratio: None, axis: true, dimension: Some("org".into()), values: None, indicator: None, via: None })); }
        Err(format!("unknown identifier {id:?}"))
    };
    for id in &intent.mesures {
        if let Some(inner) = id.strip_prefix("ratio(").and_then(|rest| rest.strip_suffix(')')) {
            let (num, den) = inner.split_once(',').ok_or_else(|| format!("invalid ratio {id:?}"))?;
            let ((source, num), (other, den)) = (resolve(num)?, resolve(den)?);
            if source != other { return Err(format!("{id}: a ratio reads one table")); }
            if source == FINANCE { gaps.push(format!("ratio:{id}")); continue; }
            let label = Label { fr: format!("{} / {}", num.label.fr, den.label.fr), en: format!("{} / {}", num.label.en, den.label.en) };
            let entry = group(&mut groups, &source);
            for part in [&num, &den] { if !entry.measures.iter().any(|field| field.name == part.name) { entry.measures.push(Field { label: Label { fr: String::new(), en: String::new() }, ..part.clone() }); } }
            entry.measures.push(Field { name: format!("{}_{}", num.name, den.name), label, unit: if num.unit == den.unit { "percent".into() } else { num.unit.clone() }, good: num.good.clone(), aggregate: "ratio".into(), ratio: Some((num.name, den.name)), axis: false, dimension: None, values: None, indicator: None, via: None });
            continue;
        }
        let (source, field) = resolve(id)?;
        if field.axis { return Err(format!("{id} is an axis, not a measure")); }
        let entry = group(&mut groups, &source);
        if !entry.measures.iter().any(|item| item.name == field.name) { entry.measures.push(field); }
    }
    if groups.is_empty() { return Err("no measure".into()); }
    let mut dims = vec![];
    for id in &intent.dims {
        let (source, field) = resolve(id)?;
        if !field.axis { return Err(format!("{id} is not an axis")); }
        // An axis of the organisation is the same referential in every source: each one reads its own.
        if field.dimension.as_deref() == Some("org") {
            for (key, entry) in groups.iter_mut() {
                let own = if key == FINANCE { Some(field.clone()) } else { catalog.tables[key.as_str()].fields.iter().find(|item| item.axis && item.dimension.as_deref() == Some("org")).cloned() };
                let Some(own) = own else { continue };
                if key != FINANCE { entry.axes.push(own.clone()); }
                dims.push((key.clone(), own));
            }
            continue;
        }
        // An axis of a table the intent reads no measure of: the measure of that table declared as detailing one it reads (the
        // revenue of the sales details the revenue of the accounts) takes its place.
        if !groups.iter().any(|(key, _)| *key == source) {
            let details = |field: &Field, measure: &Field| !field.axis && field.indicator.as_ref().is_some_and(|indicator| *indicator == measure.name || measure.indicator.as_ref() == Some(indicator));
            let found = groups.iter().enumerate().find_map(|(at, (_, entry))| entry.measures.iter().position(|measure| !measure.label.fr.is_empty()
                && catalog.tables[source.as_str()].fields.iter().any(|field| details(field, measure))).map(|index| (at, index)));
            let Some((at, index)) = found else { gaps.push(format!("dims:{id}:sans-mesure")); continue };
            let replaced = groups[at].1.measures.remove(index);
            let equivalent = catalog.tables[source.as_str()].fields.iter().find(|field| details(field, &replaced)).unwrap().clone();
            if groups[at].1.measures.is_empty() && !dims.iter().any(|(key, _)| *key == groups[at].0) { groups.remove(at); }
            group(&mut groups, &source).measures.push(equivalent);
        }
        if source != FINANCE { group(&mut groups, &source).axes.push(field.clone()); }
        dims.push((source, field));
    }
    let mut filters = vec![];
    for (id, code) in &intent.filtres {
        let (source, field) = resolve(id)?;
        if source != FINANCE && !groups.iter().any(|(key, _)| *key == source) { gaps.push(format!("filtres:{id}:sans-mesure")); continue; }
        let entry = group(&mut groups, &source);
        if source != FINANCE && !entry.axes.iter().any(|axis| axis.name == field.name) { entry.axes.push(field.clone()); }
        filters.push((source, field, code.clone()));
    }

    // The key indicators the intent adds to its measures, each read in a source it reads already: the measure of a table
    // detailing it when the indicators are not read.
    let shown = |groups: &[(String, Group)]| groups.iter().map(|(_, entry)| entry.measures.iter().filter(|field| !field.label.fr.is_empty()).count() + entry.keys.len()).sum::<usize>();
    for id in &intent.cles {
        if shown(&groups) >= KEYS { break; }
        let Some((source, field)) = resolve(id).ok().filter(|(_, field)| !field.axis) else { continue };
        let found = if groups.iter().any(|(key, _)| *key == source) { Some((source, field)) } else {
            groups.iter().filter(|(key, _)| key != FINANCE).find_map(|(key, _)| Some((key.clone(), catalog.tables[key.as_str()].fields.iter().find(|item| !item.axis && item.indicator.as_ref() == Some(&field.name))?.clone())))
        };
        let Some((source, field)) = found else { continue };
        let entry = group(&mut groups, &source);
        if !entry.measures.iter().chain(&entry.keys).any(|item| item.name == field.name && !item.label.fr.is_empty()) { entry.keys.push(field); }
    }

    // Period, granularity and comparison: the defaults of the main filter bar.
    let (year, month) = catalog.last;
    let fiscal_end = (catalog.opening + 10) % 12 + 1;
    let gran = match intent.gran.as_str() { "mois" => "month", "trimestre" => "quarter", "annee" => "year", _ => "ytd" };
    // The window of the analysis bar; the intent's granularity stays the grain of series and tables (`mois` over `12m`).
    let (period, gran): (String, String) = match intent.periode.as_str() {
        "dernier" => ("latest".into(), gran.into()),
        "ytd" => ("latest".into(), "ytd".into()),
        "dernier-T" => { let end = (year * 12 + month as i32 - 1) - (month as i32 % 3); (format!("{}-{:02}", end.div_euclid(12), end.rem_euclid(12) + 1), "quarter".into()) }
        text if text.ends_with('m') && text[..text.len() - 1].parse::<u32>().is_ok_and(|months| (1..=60).contains(&months)) => ("latest".into(), format!("r{}", &text[..text.len() - 1])),
        text => match (text.len(), text.split_once("-T")) {
            (4, _) => { let y: i32 = text.parse().map_err(|_| format!("invalid period {text:?}"))?; (format!("{y}-{fiscal_end:02}"), "year".into()) }
            (_, Some((y, q))) => { let q: u32 = q.parse().ok().filter(|q| (1..=4).contains(q)).ok_or_else(|| format!("invalid period {text:?}"))?; (format!("{y}-{:02}", q * 3), "quarter".into()) }
            _ => { month_of(text).ok_or_else(|| format!("invalid period {text:?}"))?; (text.to_owned(), gran.into()) }
        },
    };
    let grain = match intent.gran.as_str() { "mois" => "month", "trimestre" => "quarter", _ => gran.as_str() };
    let finance = groups.iter().any(|(key, _)| key == FINANCE);
    let compare = match intent.cmp.as_str() {
        "aucun" => "none",
        "budget" | "forecast" if !finance => { gaps.push(format!("cmp:{}:sans-budget", intent.cmp)); "n1" }
        other @ ("n1" | "n2" | "m1" | "budget" | "forecast") => other,
        other => { gaps.push(format!("cmp:{other}")); "n1" }
    };
    // A ranking runs the largest first; `asc` the smallest (the most unfavourable gaps for `ecart asc`).
    let order = intent.tri.as_deref().map(|tri| if tri.ends_with(" asc") { "asc" } else { "desc" });
    let by_gap = intent.tri.as_deref().is_some_and(|tri| tri.starts_with("ecart"));

    let end = month_of(&period).map_or(year * 12 + month as i32 - 1, |(year, month)| year * 12 + month as i32 - 1);
    let span = gran.strip_prefix('r').and_then(|span| span.parse::<i32>().ok()).unwrap_or(12).max(12);

    // Sources.
    let mut data = Map::new();
    let text = |fr: &str, en: &str| if lang == Lang::Fr { fr.to_owned() } else { en.to_owned() };
    let months_of = |collection: &str| json!({"type": "query", "scope": "place", "query": format!("on {collection} | group | by date | count as lines | end | sort date desc")});
    for (source, entry) in &groups {
        if source == FINANCE {
            data.insert("indicators".into(), json!({"type": "view", "view": "finance.indicators"}));
            data.insert("history".into(), json!({"type": "view", "view": "finance.indicators", "series": true}));
            data.insert("history_month".into(), json!({"type": "view", "view": "finance.indicators", "series": true, "gran": "month"}));
            data.insert("months".into(), months_of("finance").as_object().map(|query| { let mut query = query.clone(); query.insert("query".into(), json!("on finance | where scenario == \"actual\" | group | by date | count as lines | end | sort date desc")); JsonValue::Object(query) }).unwrap());
            data.insert("entities".into(), json!({"type": "query", "scope": "place", "query": "on finance | group | by entity | count as lines | end | sort entity"}));
            // Detailed by entity: one row per entity, not their consolidation.
            if dims.iter().any(|(key, _)| key == FINANCE) {
                data.insert("indicators_entity".into(), json!({"type": "view", "view": "finance.indicators", "byEntity": true}));
                data.insert("history_month_entity".into(), json!({"type": "view", "view": "finance.indicators", "series": true, "gran": "month", "byEntity": true}));
            }
            continue;
        }
        let table = &catalog.tables[source];
        let mut fields = vec![json!({"name": "date", "type": "month"})];
        let mut axes: Vec<&Field> = entry.axes.iter().collect();
        if let Some(entity) = table.fields.iter().find(|field| field.axis && field.dimension.as_deref() == Some("org")) { if !axes.iter().any(|axis| axis.name == entity.name) { axes.push(entity); } }
        // Each axis is read on the row, completed by its referentials (`values` of the axes): the label of an axis from its
        // own referential (then the field of that name on the row, then the code), an axis the row may lack from the
        // referential of another axis declaring it (the family of the article). Rows are grouped by the axes and the keys of
        // those referentials, joined to them, then grouped again by the axes when a key was only there to join.
        let referential = |axis: &Field| axis.values.as_ref().filter(|(source, _, _)| *source != table.collection).and_then(|(source, code, label)| Some((catalog.tables.get(source)?, code.clone(), label.clone())));
        let provider = |axis: &Field| axis.via.clone().or_else(|| table.fields.iter().filter(|key| key.axis && key.name != axis.name).find_map(|key| referential(key).filter(|(other, _, _)| other.columns.contains(&axis.name)).map(|(other, code, _)| (key.name.clone(), other.collection.clone(), code))));
        let mut joins: Vec<(String, String, String)> = vec![];
        let mut join = |key: &str, collection: &str, code: &str| -> String {
            let at = joins.iter().position(|(k, c, _)| k == key && c == collection).unwrap_or_else(|| { joins.push((key.to_owned(), collection.to_owned(), code.to_owned())); joins.len() - 1 });
            format!("_r{at}")
        };
        // An axis may hold 70 000 clients: its largest over the period and the year before, the others folded in one (`REST`,
        // which counts in the totals and in no ranking), or the screen would be sent every client of every month.
        let ranked = entry.measures.iter().chain(&entry.keys).find(|field| intent.tri.as_deref().and_then(|tri| tri.split(' ').next()).is_some_and(|id| id == format!("{source}.{}", field.name)));
        let ranked = ranked.or(entry.measures.first()).map(|field| field.ratio.as_ref().map_or(&field.name, |(_, den)| den));
        let since = if table.epoch { String::new() } else { format!(" | where date >= \"{}\"{}", month_text(end - 2 * span + 1), if period == "latest" { String::new() } else { format!(" and date < \"{}\"", month_text(end + 1)) }) };
        let most = if axes.iter().filter(|axis| axis.name != "entity").count() > 1 { 50 } else { 200 };
        let mut tops: Vec<String> = vec![];
        let mut capped = |name: &str| -> String {
            let Some(ranked) = ranked.filter(|_| table.columns.iter().any(|column| column == name)) else { return format!("{name}? as {name}") };
            let asked: String = filters.iter().filter(|(on, field, _)| on == source && field.name == name).map(|(_, _, code)| format!(" or {name}? == {}", json!(code))).collect();
            tops.push(format!("$top_{name} = (on {}{since} | group | by {name}? as {name} | sum {ranked}? as _rank | end | sort _rank {} | limit {most} | select {name})", table.collection, if order == Some("asc") && !by_gap { "asc" } else { "desc" }));
            format!("if({name}? in $top_{name}.{name}{asked}, {name}, \"{REST}\") as {name}")
        };
        let (mut derives, mut keys, mut labels): (Vec<String>, Vec<String>, Vec<String>) = (vec![], vec![], vec![]);
        let mut sums: Vec<String> = vec![];
        let mut by = vec!["date".to_owned()];
        for axis in &axes {
            by.push(if axis.dimension.as_deref() == Some("org") || axis.name == "entity" || provider(axis).is_some() { format!("{0}? as {0}", axis.name) } else { capped(&axis.name) });
            let mut field = json!({"name": axis.name, "type": "text", "role": "axis", "label": {"fr": axis.label.fr, "en": axis.label.en}});
            if let Some(dimension) = &axis.dimension { field["dimension"] = json!(dimension); }
            fields.push(field);
            if let Some((key, collection, code)) = provider(axis) {
                if !axes.iter().any(|other| other.name == key) && !keys.contains(&key) { keys.push(key.clone()); }
                let alias = join(&key, &collection, &code);
                derives.push(format!("{0} = coalesce({0}, get(coalesce(at({alias}, 0), {{}}), \"{0}\"))", axis.name));
            }
            if axis.values.is_some() {
                let name = format!("{}_label", axis.name);
                let (_, _, label) = axis.values.clone().unwrap();
                let own = table.columns.contains(&label).then(|| { sums.push(format!("first {label}? as {name}")); name.clone() });
                let joined = referential(axis).map(|(other, code, label)| format!("get(coalesce(at({}, 0), {{}}), \"{label}\")", join(&axis.name, &other.collection, &code)));
                derives.push(format!("{name} = coalesce({})", joined.into_iter().chain(own).chain([axis.name.clone()]).collect::<Vec<_>>().join(", ")));
                labels.push(name.clone());
                fields.push(json!({"name": name, "type": "text", "label": {"fr": axis.label.fr, "en": axis.label.en}}));
            }
        }
        by.extend(keys.iter().map(|key| format!("{key}? as {key}")));
        let measure = |field: &Field, fields: &mut Vec<JsonValue>, sums: &mut Vec<String>| {
            let mut out = json!({"name": field.name, "role": "measure", "label": {"fr": field.label.fr, "en": field.label.en}, "unit": field.unit, "good": field.good});
            if field.aggregate == "avg" {
                sums.push(format!("sum {0} as {0}_sum", field.name));
                fields.push(json!({"name": format!("{}_sum", field.name), "type": "number", "aggregate": "sum"}));
                out["type"] = json!("ratio"); out["num"] = json!(format!("{}_sum", field.name)); out["den"] = json!("lines");
            } else { sums.push(format!("sum {0}? as {0}", field.name)); out["type"] = json!("number"); out["aggregate"] = json!(field.aggregate); }
            fields.push(out);
        };
        // A part of a ratio asked as a key indicator is read once, with its label.
        let read: Vec<&Field> = entry.measures.iter().filter(|field| !field.label.fr.is_empty() || !entry.keys.iter().any(|key| key.name == field.name)).chain(&entry.keys).collect();
        for field in &read {
            if let Some((num, den)) = &field.ratio {
                for part in [num, den] {
                    if !fields.iter().any(|item| item["name"] == json!(part)) && !read.iter().any(|item| &item.name == part) {
                        let part = table.field(part).ok_or_else(|| format!("ratio {} reads unknown field {part:?}", field.name))?;
                        measure(&Field { label: Label { fr: String::new(), en: String::new() }, ..part.clone() }, &mut fields, &mut sums);
                    }
                }
                continue;
            }
            measure(field, &mut fields, &mut sums);
        }
        for field in read.iter().filter(|field| field.ratio.is_some()) {
            let (num, den) = field.ratio.clone().unwrap();
            fields.push(json!({"name": field.name, "type": "ratio", "num": num, "den": den, "role": "measure", "label": {"fr": field.label.fr, "en": field.label.en}, "unit": field.unit, "good": field.good}));
        }
        fields.push(json!({"name": "lines", "type": "number", "aggregate": "sum"}));
        let mut query = format!("on {} | group | by {} | {} | count as lines | end", table.collection, by.join(", "), sums.join(" | "));
        for (at, (key, collection, code)) in joins.iter().enumerate() { query += &format!(" | lookup {collection} as _r{at} on _r{at}.{code} == {key} into _r{at}"); }
        if !derives.is_empty() { query += &format!(" | derive {}", derives.join(", ")); }
        if !tops.is_empty() { query = format!("let {} | {query}", tops.join(", ")); }
        if !keys.is_empty() {
            let outs: Vec<&str> = sums.iter().filter(|sum| sum.starts_with("sum ")).filter_map(|sum| sum.rsplit(" as ").next()).chain(["lines"]).collect();
            let regroup: Vec<String> = ["date".to_owned()].into_iter().chain(axes.iter().map(|axis| axis.name.clone())).chain(labels.iter().cloned()).collect();
            query += &format!(" | group | by {} | {} | end", regroup.join(", "), outs.iter().map(|out| format!("sum {out}")).collect::<Vec<_>>().join(" | "));
        }
        data.insert(source.clone(), json!({"type": "query", "scope": "place", "query": query, "fields": fields, "analytics": {"time": "date", "opening": catalog.opening}}));
        if !finance && !data.contains_key("months") { data.insert("months".into(), months_of(&table.collection)); }
    }

    // Filter bar: the period, the organisation, the values the request names, granularity and comparison.
    let first = groups[0].0.clone();
    let mut bar = vec![json!({"name": "period", "label": text("Données au", "Data at"), "kind": "period", "field": "date", "source": "months", "table": "months", "default": period, "multiple": false})];
    let org_code = filters.iter().find(|(_, field, _)| field.dimension.as_deref() == Some("org")).map(|(_, _, code)| code.clone()).unwrap_or_default();
    if finance { bar.push(json!({"name": "entity", "label": text("Département", "Department"), "kind": "choice", "field": "entity", "source": "entities", "table": "entities", "default": org_code, "multiple": false})); }
    else if catalog.tables[&first].fields.iter().any(|field| field.axis && field.name == "entity") { bar.push(json!({"name": "entity", "label": text("Département", "Department"), "kind": "choice", "field": "entity", "source": first, "table": first, "default": org_code, "multiple": false})); }
    for (source, field, code) in &filters {
        if field.dimension.as_deref() == Some("org") { continue; }
        bar.push(json!({"name": format!("{source}.{}", field.name), "label": field.label.get(lang), "kind": "choice", "field": field.name, "source": source, "table": source, "default": code, "multiple": false}));
    }
    let mut grans = vec!["month", "quarter", "ytd", "year"];
    if gran.starts_with('r') { grans.push(gran.as_str()); }
    bar.push(json!({"name": "gran", "label": text("Période", "Period"), "kind": "granularity", "default": gran, "options": grans}));
    let mut options: Vec<&str> = if finance { vec!["n1", "n2", "budget", "forecast", "landing", "none"] } else { vec!["n1", "n2", "none"] };
    if compare == "m1" { options.insert(2, "m1"); }
    bar.push(json!({"name": "compare", "label": text("Comparaison", "Comparison"), "kind": "compare", "default": compare, "options": options}));
    let bar = json!({"type": "filterbar", "w": 12, "access": "read", "formatControl": true, "filters": bar});

    // Blocks: each keyword of the intent, on each source. The indicators and the commentary are part of the structure.
    let blocs: Vec<String> = if intent.blocs.is_empty() {
        match intent.but.as_str() { "tendance" => vec!["courbe"], "comparer" | "expliquer" => vec!["ecarts"], "decomposer" => vec!["repartition"], "classer" => vec!["classement"], "detail" => vec!["tableau"], _ => vec!["courbe"] }.into_iter().map(str::to_owned).collect()
    } else { intent.blocs.clone() };
    let cmp = compare != "none";
    let top = intent.top;
    let by_label = |field: &Field| format!("{} {}", text("par", "by"), field.label.get(lang).to_lowercase());
    let title_of = |fields: &[&Field]| fields.iter().map(|field| field.label.get(lang)).collect::<Vec<_>>().join(", ");
    // The values a block shows for an axis: its labels, when the rows hold them.
    let category = |axis: &Field| if axis.values.is_some() { format!("{}_label", axis.name) } else { axis.name.clone() };
    let labelled = |entry: &Group| entry.measures.iter().filter(|field| !field.label.fr.is_empty()).cloned().collect::<Vec<_>>();
    let axes_of = |source: &str| dims.iter().filter(|(key, _)| key == source).map(|(_, field)| field.clone()).collect::<Vec<Field>>();
    // The charts and tables, each with the source it comments (none for a block of an installed App).
    let mut visuals: Vec<(JsonValue, Option<usize>)> = vec![];
    let mut templates: Vec<&Template> = vec![];
    let mut build = |bloc: &str, visuals: &mut Vec<(JsonValue, Option<usize>)>, gaps: &mut Vec<String>| {
        if let Some(name) = bloc.strip_prefix("modele:") {
            let Some(template) = catalog.templates.get(name) else { gaps.push(format!("modele:{name}")); return };
            for (key, value) in &template.sources { data.entry(key.clone()).or_insert_with(|| value.clone()); }
            if let Some(source) = template.block.str_field("source") { if data.get(source) != template.sources.get(source) { gaps.push(format!("modele:{name}:source")); } }
            templates.push(template);
            visuals.push((template.block.clone(), None));
            return;
        }
        for (at, (source, entry)) in groups.iter().enumerate() {
            let measures = labelled(entry);
            let measures: Vec<&Field> = measures.iter().collect();
            if measures.is_empty() { continue; }
            let names: Vec<&str> = measures.iter().map(|field| field.name.as_str()).collect();
            let finance = source == FINANCE;
            let axes = axes_of(source);
            let (axis, axis2) = (axes.first(), axes.get(1));
            let (monthly, flat) = match (finance, axis.is_some()) { (true, false) => ("history_month", "indicators"), (true, true) => ("history_month_entity", "indicators_entity"), _ => (source.as_str(), source.as_str()) };
            let with_order = |mut opts: JsonValue| { if let Some(order) = order { opts["order"] = json!(order); } opts };
            let with_top = |mut opts: JsonValue, default: u32| { opts["top"] = json!(top.unwrap_or(default)); opts };
            let titled = |fields: &[&Field]| match axis { Some(axis) => format!("{} {}", title_of(fields), by_label(axis)), None => title_of(fields) };
            let crossed = |fields: &[&Field]| match axis2 { Some(other) => format!("{} {} {}", titled(fields), text("et", "and"), other.label.get(lang).to_lowercase()), None => titled(fields) };
            // Two keywords may ask for the same chart (`barres` and `classement` by the same axis): once, in the order asked.
            let mut add = |block: JsonValue| {
                let same = visuals.iter_mut().find(|(other, _)| ["type", "source", "fields", "category", "category2"].iter().all(|key| other[*key] == block[*key]));
                match same { Some((other, _)) => if !block["opts"]["order"].is_null() { *other = block; }, None => visuals.push((block, Some(at))) }
            };
            match bloc {
                "objectif" => if let Some(axis) = axis { add(json!({"type": "bullet", "w": 6, "source": flat, "fields": [names[0]], "category": axis.name, "title": titled(&measures[..1]), "opts": with_top(json!({}), 6)})); },
                "courbe" => match axis {
                    Some(axis) => add(json!({"type": "line", "w": 6, "h": "M", "source": monthly, "fields": [names[0]], "category": category(axis), "title": titled(&measures[..1]), "opts": with_top(json!({"area": false, "cmp": false}), 5)})),
                    None => add(json!({"type": "line", "w": 6, "h": "M", "source": monthly, "fields": names.iter().take(3).collect::<Vec<_>>(), "title": title_of(&measures[..measures.len().min(3)]), "opts": {"area": measures.len() == 1, "cmp": cmp}})),
                },
                "barres" => match axis {
                    Some(axis) => add(json!({"type": "bars", "w": 6, "h": "M", "source": flat, "fields": [names[0]], "category": category(axis), "title": titled(&measures[..1]), "opts": with_top(json!({"cmp": cmp}), 12)})),
                    None => add(json!({"type": "bars", "w": 6, "h": "M", "source": monthly, "fields": [names[0]], "title": title_of(&measures[..1]), "opts": {"cmp": cmp, "quarters": grain == "quarter"}})),
                },
                "classement" => match axis {
                    Some(axis) => for field in measures.iter().take(2) {
                        if by_gap { add(json!({"type": "variance", "w": 6, "source": flat, "fields": [field.name], "category": category(axis), "title": titled(&[field]), "opts": with_order(with_top(json!({}), 10))})); }
                        else { add(json!({"type": "bars", "w": 6, "h": "M", "source": flat, "fields": [field.name], "category": category(axis), "title": titled(&[field]), "opts": with_order(with_top(json!({"cmp": cmp}), 10))})); }
                    },
                    None => gaps.push(format!("classement:{source}:sans-axe")),
                },
                "repartition" => match axis {
                    Some(axis) => add(json!({"type": "donut", "w": 6, "source": flat, "fields": [names[0]], "category": category(axis), "title": titled(&measures[..1]), "opts": with_top(json!({}), 8)})),
                    None => gaps.push(format!("repartition:{source}:sans-axe")),
                },
                // Short tables: the first rows of the first two measures, side by side, unless a second axis takes the width.
                "tableau" => match axis {
                    Some(axis) => for field in measures.iter().take(if axis2.is_some() { 1 } else { 2 }) {
                        let mut block = json!({"type": "matrix", "w": if axis2.is_some() { 12 } else { 6 }, "h": "L", "source": flat, "fields": [field.name], "category": category(axis), "title": crossed(&[field]), "opts": with_order(with_top(json!({"rows": "category", "cols": if axis2.is_some() { "category" } else { "scenarios" }}), ROWS))});
                        if let Some(axis2) = axis2 { block["category2"] = json!(category(axis2)); }
                        add(block);
                    },
                    None => {
                        let cols = match grain { "month" => "months", "quarter" => "quarters", _ => "scenarios" };
                        add(json!({"type": "matrix", "w": if cols == "scenarios" { 6 } else { 12 }, "source": if grain == "month" { monthly } else { flat }, "fields": names, "title": title_of(&measures), "opts": {"rows": "measures", "cols": cols}}));
                    }
                },
                "ecarts" => {
                    if !cmp { gaps.push(format!("ecarts:{source}:sans-comparaison")); }
                    match axis {
                        Some(axis) => add(json!({"type": "variance", "w": 6, "source": flat, "fields": [names[0]], "category": category(axis), "title": titled(&measures[..1]), "opts": if by_gap { with_order(with_top(json!({}), 12)) } else { with_top(json!({}), 12) }})),
                        None => add(json!({"type": "variance", "w": 6, "source": flat, "fields": names, "title": title_of(&measures), "opts": with_top(json!({}), 12)})),
                    }
                }
                "cascade" => {
                    let mut block = json!({"type": "waterfall", "w": 6, "h": "M", "source": flat, "fields": names, "title": titled(&measures), "opts": with_top(json!({}), 8)});
                    if let Some(axis) = axis { block["category"] = json!(category(axis)); block["fields"] = json!([names[0]]); }
                    add(block);
                }
                other => gaps.push(format!("bloc:{other}")),
            }
        }
    };
    for bloc in blocs.iter().filter(|bloc| !["kpi", "commentaire"].contains(&bloc.as_str())) { build(bloc, &mut visuals, &mut gaps); }
    // Indicators alone (« quel est mon CA ? »), or a block the axes do not allow: what changes over time, or by axis.
    if visuals.is_empty() { build(if dims.is_empty() { "courbe" } else { "barres" }, &mut visuals, &mut gaps); }

    // Two blocks of the same measures say what each shows of them.
    let titles: Vec<String> = visuals.iter().map(|(block, _)| block.str_field("title").unwrap_or_default().to_owned()).collect();
    for (at, (block, source)) in visuals.iter_mut().enumerate() {
        if source.is_none() || titles.iter().filter(|title| **title == titles[at]).count() < 2 { continue; }
        let shows = match block.str_field("type").unwrap_or_default() {
            "line" => text("évolution", "over time"), "bars" if block["category"].is_null() => text("par période", "by period"), "bars" => text("classement", "ranking"), "donut" => text("répartition", "share"),
            "variance" => text("écarts", "variances"), "waterfall" => text("cascade", "bridge"), "bullet" => text("objectif", "target"), _ => text("détail", "detail"),
        };
        block["title"] = json!(format!("{} · {shows}", titles[at]));
    }

    // Line 2: the key indicators, the measures asked first, on one line whatever their sources.
    let without = |part: &str| intent.sans.iter().any(|item| item == part);
    let mut left = KEYS;
    let mut keys: Vec<(String, Vec<String>)> = vec![];
    for (source, entry) in &groups {
        let names: Vec<String> = labelled(entry).iter().chain(&entry.keys).map(|field| field.name.clone()).take(left).collect();
        left -= names.len();
        if !names.is_empty() { keys.push((if source == FINANCE { "history".into() } else { source.clone() }, names)); }
    }
    let total: usize = keys.iter().map(|(_, names)| names.len()).sum();
    let mut widths = 12;
    let indicators: Vec<JsonValue> = keys.iter().enumerate().map(|(at, (source, names))| {
        let w = if at + 1 == keys.len() { widths } else { (12 * names.len() / total.max(1)).max(2) };
        widths -= w;
        json!({"type": "sparks", "w": w, "source": source, "fields": names, "opts": {"trend": true}})
    }).collect();

    // Line 3: the first chart or table that leaves room for it, beside its commentary; a wide one goes under it.
    let commented = |at: Option<usize>| { let (source, entry) = &groups[at.unwrap_or(0)];
        let names: Vec<String> = labelled(entry).iter().map(|field| field.name.clone()).take(KEYS).collect();
        json!({"type": "narrative", "source": if source == FINANCE { "indicators" } else { source.as_str() }, "fields": names, "title": text("Commentaire", "Commentary")}) };
    let narrow = |block: &JsonValue| block["w"].as_u64().is_some_and(|w| w <= 8);
    let beside = visuals.iter().position(|(block, _)| narrow(block));
    let mut rows: Vec<JsonValue> = vec![];
    if !without("commentaire") {
        let mut comment = commented(beside.map_or(visuals.first().and_then(|(_, at)| *at), |at| visuals[at].1));
        match beside {
            Some(at) => { let (mut block, _) = visuals.remove(at); block["w"] = json!(8); comment["w"] = json!(4); rows.extend([block, comment]); }
            None => { comment["w"] = json!(12); rows.push(comment); }
        }
    }
    // The others two by two; one alone on its row takes the whole width.
    let mut others: Vec<JsonValue> = visuals.into_iter().map(|(block, _)| block).collect();
    let mut index = 0;
    while index < others.len() {
        let start = index;
        while index < others.len() && others[index]["w"] == json!(6) { index += 1; }
        if (index - start) % 2 == 1 { others[index - 1]["w"] = json!(12); }
        if index == start { index += 1; }
    }
    rows.extend(others);

    let measures_title = groups.iter().flat_map(|(_, entry)| entry.measures.iter()).filter(|field| !field.label.fr.is_empty()).take(3).map(|field| field.label.get(lang).to_owned()).collect::<Vec<_>>().join(", ");
    let title = match dims.first() { Some((_, axis)) => format!("{measures_title} {}", by_label(axis)), None => measures_title };
    // The tile: the first indicator and the first chart.
    let first_chart = rows.iter().find(|block| block["type"] != "narrative").cloned();
    let mut tile: Vec<JsonValue> = keys.first().map(|(source, names)| json!({"type": "kpi", "w": 6, "source": source, "fields": [names[0]], "opts": {"trend": true}})).into_iter().chain(first_chart).collect();
    for node in &mut tile { node["w"] = json!(6); }
    // Line 1: the object of the analysis, and what the data lack for it.
    let objet = intent.objet.clone().or_else(|| intent.note.clone()).unwrap_or_else(|| title.clone());
    let head = json!({"type": "callout", "w": 12, "tone": if notes.is_empty() { "info" } else { "watch" }, "title": objet, "text": notes.join(" ")});
    let sources = json!({"type": "sources", "w": 12, "items": sources_of(&groups, &templates, catalog, lang)});
    let mut views = vec![bar, head];
    if !without("kpi") { views.extend(indicators); }
    views.extend(rows);
    views.push(sources);
    let source_text = format!("{intent:?}");
    let definition = json!({
        "id": format!("generated.{:08x}", fnv1a64(source_text.as_bytes()) as u32), "name": title, "version": "0.1.0", "tone": "glacier",
        "description": objet,
        "settings": {"analysis": {"gran": gran, "compare": compare}},
        "data": data,
        "views": {"tile": tile, "full": views},
        "presentation": {"mark": "✦", "tile": {"eyebrow": text("Généré", "Generated")}, "report": {"format": "app", "title": title, "subtitle": intent.note.clone().unwrap_or_default()}},
        "generated": {"gaps": gaps},
    });
    Ok(Compiled { definition, gaps })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] fn a_looping_list_keeps_each_item_once_and_no_ratio_to_itself() { assert_eq!(Intent::parse("but: classer\nmesures: creances.provision, ratio(creances.provision, creances.value), ratio(creances.value, creances.value), ratio(creances.provision, creances.value)\nblocs: kpi, kpi", None).mesures, ["creances.provision", "ratio(creances.provision,creances.value)"]); }
    #[test] fn intents_parse_lists_ratios_filters_and_apply_diffs() { let intent = Intent::parse("but: comparer\nmesures: ventes.revenue, ratio(ventes.margin,  ventes.revenue)\ndims: ventes.client\nfiltres: ventes.family=F08\nperiode: 2025\ncmp: aucun\nblocs: kpi, tableau\ntop: 10\ntri: ventes.revenue desc", None); assert_eq!(intent.mesures, ["ventes.revenue", "ratio(ventes.margin,ventes.revenue)"]); assert_eq!(intent.filtres, [("ventes.family".to_owned(), "F08".to_owned())]); assert_eq!((intent.top, intent.tri.as_deref()), (Some(10), Some("ventes.revenue desc"))); let next = Intent::parse("+mesures: ventes.margin\n-blocs: kpi\n+gran: mois\n=cmp: n1", Some(&intent)); assert_eq!(next.mesures.len(), 3); assert_eq!(next.blocs, ["tableau"]); assert_eq!((next.gran.as_str(), next.cmp.as_str(), next.dims.len()), ("mois", "n1", 1)); }
    #[test] fn periods_normalize_as_the_bench_scores_them() { let mut intent = Intent { periode: "M03".into(), ..Intent::default() }; intent.normalize((2026, 9)); assert_eq!(intent.periode, "2026-03"); intent.periode = "M11".into(); intent.normalize((2026, 9)); assert_eq!(intent.periode, "2025-11"); intent.periode = "2026-09".into(); intent.normalize((2026, 9)); assert_eq!(intent.periode, "dernier"); intent.periode = "2026".into(); intent.gran = "annee".into(); intent.normalize((2026, 9)); assert_eq!((intent.periode.as_str(), intent.gran.as_str()), ("ytd", "ytd")); }
    /// Sales of clients and articles: the group of a client is reached through its referential (`values`), the family of an
    /// article through a relation the Place saved to the articles' key, not the depot of a lot it saved to a field that is no
    /// key; a group both reach is ambiguous, a field without label is no axis to offer.
    fn reaching(saved: bool) -> JsonValue { json!({"collections": [{"name": "ventes", "fields": [{"name": "client", "role": "axis", "label": "Client", "values": {"source": "clients", "code": "code", "label": "name"}}, {"name": "article", "role": "axis", "label": "Article"}, {"name": "amount", "role": "measure", "label": "CA"}]}, {"name": "clients", "fields": [{"name": "code", "role": "axis", "label": "Code"}, {"name": "name", "role": "axis", "label": "Nom"}, {"name": "group", "role": "axis", "label": "Groupe"}, {"name": "note", "role": "axis"}]}, {"name": "articles", "fields": [{"name": "code", "role": "axis", "label": "Article"}, {"name": "family", "role": "axis", "label": "Famille"}, {"name": "group", "role": "axis", "label": "Groupe"}]}, {"name": "lots", "fields": [{"name": "article", "role": "axis", "label": "Article"}, {"name": "depot", "role": "axis", "label": "Dépôt"}]}], "referentials": [{"collection": "articles", "key": ["code"]}], "links": if saved { json!([{"from": {"collection": "ventes", "field": "article"}, "to": {"collection": "articles", "field": "code"}}, {"from": {"collection": "ventes", "field": "article"}, "to": {"collection": "lots", "field": "article"}}]) } else { json!([]) }}) }
    #[test] fn an_axis_of_a_referential_is_read_through_its_key() { let query = |schema: &JsonValue, dim: &str| { let catalog = Catalog::new(schema, &[], "2026-09").unwrap(); compile(&Intent::parse(&format!("but: classer\nmesures: ventes.amount\ndims: ventes.{dim}"), None), &catalog, Lang::Fr).map(|compiled| compiled.definition["data"]["ventes"]["query"].as_str().unwrap().to_owned()) }; let names = |schema: &JsonValue| reached(schema, &schema["collections"][0]).iter().map(|(key, source, code, field)| format!("{key}>{source}.{code}:{}", field.string_field("name"))).collect::<Vec<_>>(); assert_eq!(names(&reaching(false)), ["client>clients.code:group"]); assert_eq!(names(&reaching(true)), ["article>articles.code:family"]); assert_eq!(query(&reaching(false), "group").unwrap(), "on ventes | group | by date, group? as group, client? as client | sum amount? as amount | count as lines | end | lookup clients as _r0 on _r0.code == client into _r0 | derive group = coalesce(group, get(coalesce(at(_r0, 0), {}), \"group\")) | group | by date, group | sum amount | sum lines | end"); assert!(query(&reaching(true), "family").unwrap().contains("| lookup articles as _r0 on _r0.code == article into _r0 | derive family = coalesce(family, get(coalesce(at(_r0, 0), {}), \"family\")) | group | by date, family |")); assert_eq!(query(&reaching(true), "group"), Err("unknown identifier \"ventes.group\"".to_owned())); assert!(crate::service::generate::catalog_text(&reaching(true), &[], "2026-09").contains("\nventes.family : Famille [axe]\n")); }
    #[test] fn an_app_reads_in_four_lines_its_object_its_indicators_a_commented_chart_its_sources() {
        let catalog = Catalog::new(&reaching(false), &[], "2026-09").unwrap();
        let app = |text: &str, notes: &[String]| compile_noted(&Intent::parse(text, None), &catalog, Lang::Fr, notes).unwrap().definition["views"]["full"].as_array().unwrap().clone();
        let types = |views: &[JsonValue]| views.iter().map(|view| format!("{}:{}", view.string_field("type"), view["w"])).collect::<Vec<_>>();
        let views = app("but: classer\nmesures: ventes.amount\ndims: ventes.client\nblocs: kpi, classement, courbe, tableau\nobjet: Voir les clients qui font le CA.", &[]);
        assert_eq!(types(&views), ["filterbar:12", "callout:12", "sparks:12", "bars:8", "narrative:4", "line:6", "matrix:6", "sources:12"]);
        assert_eq!((views[1].str_field("title"), views[1].str_field("tone"), views[6]["opts"]["top"].as_u64()), (Some("Voir les clients qui font le CA."), Some("info"), Some(ROWS as u64)));
        let titles: Vec<&str> = [3, 5, 6].iter().filter_map(|at| views[*at].str_field("title")).collect();
        assert!(titles[0].ends_with(" · classement") && titles[1].ends_with(" · évolution") && titles[2].ends_with(" · détail"), "{titles:?}");
        assert_eq!(views[7]["items"][0], json!({"kind": "data", "collection": "ventes", "label": "ventes"}));
        // What the data lack is told under the object; a part taken off stays off; indicators alone still get a chart.
        let views = app("but: synthese\nmesures: ventes.amount\nblocs: kpi", &["Pas de budget.".into()]);
        assert_eq!((views[1].str_field("tone"), views[1].str_field("text")), (Some("watch"), Some("Pas de budget.")));
        assert_eq!(types(&views[2..]), ["sparks:12", "line:8", "narrative:4", "sources:12"]);
        let mut kept = Intent::parse("but: synthese\nmesures: ventes.amount\nblocs: kpi, courbe", None);
        kept = Intent::parse("-blocs: commentaire\n=objet: Voir le CA.", Some(&kept));
        assert_eq!(types(compile(&kept, &catalog, Lang::Fr).unwrap().definition["views"]["full"].as_array().unwrap()), ["filterbar:12", "callout:12", "sparks:12", "line:12", "sources:12"]);
    }
    /// Writes the template blocks of the installed Apps into the place.schema fixture of the bench, as og-core lists them
    /// (`OG_SCHEMA_FIXTURE=llm-bench/results/place-schema-finance.json`).
    #[test] #[ignore] fn refresh_schema_fixture_templates() { let Ok(path) = std::env::var("OG_SCHEMA_FIXTURE") else { return }; let mut schema: JsonValue = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap(); let apps: Vec<JsonValue> = serde_json::from_str(include_str!("../../apps.json")).unwrap(); let installed: Vec<(JsonValue, JsonValue)> = schema["instances"].as_array().unwrap().iter().filter_map(|instance| Some((instance.clone(), apps.iter().find(|app| app["appId"] == instance["appId"])?.clone()))).collect(); schema["templates"] = crate::daemon::place_schema(&installed)["templates"].clone(); std::fs::write(path, serde_json::to_string_pretty(&schema).unwrap() + "\n").unwrap(); }
}
