#![cfg_attr(rustfmt, rustfmt_skip)]
//! What the Place holds of an analysis (2026-12-18): an App is never shown over data that are not there. The model only
//! reads the tables with rows and their fields with values (`filled`). Then, before an App is sent, the sources a compiled App reads are probed (`probes`: the months they hold, and of each the measures and the axes with
//! a value), then `fit` brings the intent to what can be shown, each change told in a note under the object of the App:
//!
//! - a table without rows, a measure or an axis without value over the period: taken off;
//! - a period without data: the last month of the data instead;
//! - a comparison without data (the year before, the budget): no comparison;
//! - nothing left of what was asked: no App, a text saying what lacks and what the Place holds.
//!
//! A measure that is zero everywhere counts as without data: the finance views answer 0 where no account was posted.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value as JsonValue};

use super::compile::{month_text, Catalog, Intent, Lang, FINANCE, REST};
use crate::helpers::{is_identifier, JsonFields};

/// The templates of installed Apps that cannot do without some fields of their tables (`reads`, one of them at least).
fn needs(schema: &JsonValue) -> impl Iterator<Item = (&JsonValue, Vec<&str>)> {
    schema["templates"].as_array().into_iter().flatten().map(|template| (template, template["reads"].as_array().into_iter().flatten().filter_map(JsonValue::as_str).collect::<Vec<_>>())).filter(|(_, reads)| !reads.is_empty())
}

/// The query of the last month of a dated table, and of which of its measures and axes hold a value.
pub fn filled_query(schema: &JsonValue, name: &str, fields: &[JsonValue], actual: &str) -> String {
    let needed: BTreeSet<&str> = needs(schema).flat_map(|(_, reads)| reads).collect();
    let read = fields.iter().filter(|field| field.str_field("aggregate") != Some("ratio")).filter_map(|field| Some((field.str_field("name").filter(|name| is_identifier(name))?, field.str_field("role")?))).map(|(name, role)| match role {
        _ if needed.contains(name) => format!(" | max {name}? as {name}"),
        "measure" => format!(" | max {name}? as {name} | min {name}? as _min_{name}"), "axis" => format!(" | max {name}? as {name}"), _ => String::new() }).collect::<String>();
    format!("on {name}{actual} | where exists(date) | group | by \"all\" as _all | max date as date{read} | end")
}

fn valued(value: &JsonValue) -> bool { match value { JsonValue::String(text) => !text.trim().is_empty(), JsonValue::Bool(_) => true, value => value.as_f64().is_some_and(|value| value != 0.0) } }

/// The schema the model writes Apps from: without the dated tables that have no row, nor the measures and axes that hold no
/// value in the others, nor the templates that lack what they read (`rows`: the answer of `filled_query` by table). A Place without any row keeps them all: its Apps
/// are then refused in words (`fit`).
pub fn filled(schema: &JsonValue, rows: &[(String, JsonValue)]) -> JsonValue {
    let owned = |template: &JsonValue, name: &str| schema["collections"].as_array().into_iter().flatten().any(|collection| collection.str_field("name") == Some(name) && collection["owner"]["instanceId"] == template["instanceId"]);
    let idle: BTreeSet<String> = needs(schema).filter(|(template, reads)| !rows.iter().any(|(name, row)| owned(template, name) && reads.iter().any(|field| valued(&row[*field])))).map(|(template, _)| template.string_field("name")).collect();
    let mut schema = schema.clone();
    if let Some(templates) = schema["templates"].as_array_mut().filter(|_| !rows.is_empty()) { templates.retain(|template| !idle.contains(&template.string_field("name"))); }
    let Some(collections) = schema["collections"].as_array_mut().filter(|_| !rows.is_empty()) else { return schema };
    let dated = |collection: &JsonValue| collection["fields"].as_array().is_some_and(|fields| fields.iter().any(|field| field.str_field("name") == Some("date")));
    let row_of = |collection: &JsonValue| rows.iter().find(|(name, _)| collection.str_field("name") == Some(name)).map(|(_, row)| row);
    collections.retain(|collection| !dated(collection) || row_of(collection).is_some());
    for collection in collections {
        let Some(row) = row_of(collection) else { continue };
        let epoch = row["date"].is_number();
        let holds = |name: &str| [&row[name], &row[&format!("_min_{name}")]].into_iter().any(valued);
        if let Some(fields) = collection["fields"].as_array_mut() {
            fields.retain(|field| { let name = |key: &str| field.str_field(key).unwrap_or_default(); match name("role") { _ if row.get(name("name")).is_none() && name("aggregate") != "ratio" => true, "measure" if name("aggregate") == "ratio" => [name("num"), name("den")].iter().all(|part| row.get(*part).is_none() || holds(part)), "measure" | "axis" => holds(name("name")), _ => true } });
        }
        if epoch { collection["epoch"] = true.into(); }
    }
    schema
}

/// A query telling what a source of the App holds.
#[derive(Debug, Clone, PartialEq)]
pub struct Probe { pub source: String, pub query: String, pub params: JsonValue }

/// What the probes answered: by source and month (by scenario for the finance indicators, whose months are windows of the
/// period shown), the fields with a value.
#[derive(Debug, Default)]
pub struct Held { pub cells: BTreeMap<(String, String), BTreeMap<i32, BTreeSet<String>>>, pub latest: Option<i32> }

#[derive(Debug)]
pub enum Fit { Shown(Box<Intent>, Vec<String>), Absent(String) }

const ACTUAL: &str = "actual";

pub fn month_index(text: &str) -> Option<i32> { let (year, month) = text.get(..7)?.split_once('-')?; Some(year.parse::<i32>().ok()? * 12 + month.parse::<i32>().ok().filter(|month| (1..=12).contains(month))? - 1) }
fn named(month: i32, lang: Lang) -> String {
    const FR: [&str; 12] = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre", "novembre", "décembre"];
    const EN: [&str; 12] = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
    format!("{} {}", if lang == Lang::Fr { FR } else { EN }[month.rem_euclid(12) as usize], month.div_euclid(12))
}

/// The analysis bar of a compiled App: the month asked (none: the last of the data), the months its granularity spans at
/// `end`, how far its comparison goes back (none: a scenario, or no comparison).
struct Bar { asked: Option<i32>, gran: String, compare: String }
impl Bar {
    fn of(definition: &JsonValue) -> Bar {
        let filters = definition["views"]["full"][0]["filters"].as_array().map_or(&[][..], Vec::as_slice);
        let value = |name: &str| filters.iter().find(|filter| filter.str_field("name") == Some(name)).map(|filter| filter.string_field("default")).unwrap_or_default();
        Bar { asked: month_index(&value("period")), gran: value("gran"), compare: value("compare") }
    }
    fn span(&self, end: i32, opening: u32) -> i32 {
        match self.gran.as_str() { "month" => 1, "quarter" => 3, "year" => 12, "ytd" => (end.rem_euclid(12) - (opening as i32 - 1)).rem_euclid(12) + 1, rolling => rolling.trim_start_matches('r').parse().unwrap_or(12) }
    }
    fn back(&self) -> Option<i32> { match self.compare.as_str() { "n1" => Some(12), "n2" => Some(24), "m1" => Some(1), _ => None } }
}

/// The sources of an App read from a table of the Place: (name, its query, its fields).
fn tables(definition: &JsonValue) -> impl Iterator<Item = (&String, &str, &Vec<JsonValue>)> {
    definition["data"].as_object().into_iter().flatten().filter_map(|(name, source)| Some((name, source.str_field("query")?, source.array_field("fields")?)))
}

/// The probes of a compiled App. `latest` is the last month of the actual the finance views read, `actual` its version
/// when the Place names one: they are asked over the month wanted and the last one, each with its comparison.
pub fn probes(intent: &Intent, definition: &JsonValue, catalog: &Catalog, latest: Option<i32>, actual: Option<&str>) -> Vec<Probe> {
    let bar = Bar::of(definition);
    let mut out = vec![];
    for (name, query, fields) in tables(definition) {
        let literal = |code: &str| format!("\"{}\"", code.replace('\\', "\\\\").replace('"', "\\\""));
        let choices = definition["views"]["full"][0]["filters"].as_array().into_iter().flatten()
            .filter(|filter| filter.str_field("kind") == Some("choice") && filter.str_field("source") == Some(name) && filter.str_field("name") != Some("entity"))
            .filter_map(|filter| Some((filter.str_field("field")?, filter.str_field("default").filter(|code| !code.is_empty())?)))
            .map(|(field, code)| match code.parse::<f64>() { Ok(_) => format!(" | where {field} == {} or {field} == {code}", literal(code)), Err(_) => format!(" | where {field} == {}", literal(code)) }).collect::<String>();
        let read = fields.iter().filter_map(|field| Some((field.str_field("name").filter(|name| is_identifier(name) && *name != "lines")?, field))).filter_map(|(name, field)| match field.str_field("type") {
            Some("number") => Some(format!(" | sum {name} as {name}")), Some("text") if field.str_field("role") == Some("axis") => Some(format!(" | max {name} where {name} != \"{REST}\" as {name}")), _ => None }).collect::<String>();
        out.push(Probe { source: name.clone(), query: format!("{query}{choices} | group | by date | sum lines as lines{read} | end"), params: JsonValue::Null });
    }
    let indicators = |source: &str| definition["data"][source].str_field("view") == Some("finance.indicators");
    // What its blocks show and every indicator of the intent, shown or not, a ratio by its terms.
    let terms: Vec<String> = intent.mesures.iter().chain(&intent.cles).flat_map(|id| catalog.read_by(id)).filter(|(source, _)| source == FINANCE).map(|(_, id)| id).collect();
    let ids: BTreeSet<&str> = definition["views"]["full"].as_array().into_iter().flatten().filter(|block| block.str_field("source").is_some_and(indicators)).flat_map(|block| block["fields"].as_array().into_iter().flatten().filter_map(JsonValue::as_str))
        .chain(terms.iter().map(String::as_str)).filter(|id| catalog.indicator_unit(id).is_some() && is_identifier(id)).collect();
    if let Some(latest) = latest.filter(|_| !ids.is_empty() && indicators("indicators")) {
        let shifts: BTreeSet<i32> = [0, bar.asked.map_or(0, |asked| asked - latest)].into_iter().flat_map(|at| [at, at - bar.back().unwrap_or(12)]).collect();
        let mut params = json!({"end": format!("{}-01", month_text(latest)), "gran": bar.gran, "shifts": shifts, "consolidate": true});
        if let Some(span) = bar.gran.strip_prefix('r').and_then(|span| span.parse::<u32>().ok()) { params["gran"] = json!("rolling"); params["span"] = json!(span); }
        if let Some(actual) = actual { params["actual"] = json!(actual); }
        out.push(Probe { source: FINANCE.into(), query: format!("on view finance.indicators | select scenario, shift, {}", ids.into_iter().collect::<Vec<_>>().join(", ")), params });
    }
    out
}

impl Held {
    /// The rows a probe answered, `month` reading the month of one of a table.
    pub fn add(&mut self, probe: &Probe, rows: &[JsonValue], month: impl Fn(&JsonValue) -> Option<i32>) {
        let finance = probe.source == FINANCE;
        self.cells.entry((probe.source.clone(), ACTUAL.into())).or_default();
        for row in rows {
            let at = if finance { self.latest.zip(row["shift"].as_i64()).map(|(latest, shift)| latest + shift as i32) } else { month(row) };
            let Some(at) = at else { continue };
            let held = row.as_object().into_iter().flatten().filter(|(_, value)| match value { JsonValue::Number(value) => value.as_f64().is_some_and(|value| value != 0.0), JsonValue::String(text) => !text.trim().is_empty(), _ => false }).map(|(name, _)| name.clone());
            let scenario = if finance { row.string_field("scenario") } else { ACTUAL.to_owned() };
            self.cells.entry((probe.source.clone(), scenario)).or_default().entry(at).or_default().extend(held.filter(|name| !finance || !["scenario", "shift"].contains(&name.as_str())));
        }
    }
    /// The fields of a source with a value between two months.
    fn over(&self, source: &str, scenario: &str, from: i32, to: i32) -> BTreeSet<&str> { self.cells.get(&(source.to_owned(), scenario.to_owned())).into_iter().flat_map(|months| months.range(from..=to.max(from))).flat_map(|(_, names)| names).map(String::as_str).collect() }
    fn last(&self, source: &str) -> Option<i32> { self.cells.get(&(source.to_owned(), ACTUAL.into()))?.iter().rev().find(|(_, names)| !names.is_empty()).map(|(month, _)| *month).filter(|month| source != FINANCE || Some(*month) <= self.latest) }
}

/// Brings an intent to what the Place holds of the App it compiled to. `ends` is the last month of each dated collection
/// of the Place that has rows.
pub fn fit(intent: &Intent, definition: &JsonValue, catalog: &Catalog, held: &Held, ends: &[(String, String)], lang: Lang) -> Fit {
    let say = |fr: String, en: String| if lang == Lang::Fr { fr } else { en };
    let bar = Bar::of(definition);
    let (mut out, mut notes) = (intent.clone(), vec![]);
    let sources: Vec<&str> = held.cells.keys().filter(|(_, scenario)| scenario == ACTUAL).map(|(source, _)| source.as_str()).collect();
    let quoted = |names: &[String]| names.iter().map(|name| say(format!("« {name} »"), format!("“{name}”"))).collect::<Vec<_>>().join(", ");
    let label = |source: &str| catalog.source_label(source, lang);
    // No App, then: what lacks, and the tables the Place does hold.
    let absent = |reason: String| {
        let tables: Vec<String> = ends.iter().filter(|(name, _)| catalog.is_table(name)).filter_map(|(name, month)| Some((label(name), named(month_index(month)?, lang)))).map(|(name, month)| say(format!("{name} (jusqu'à {month})"), format!("{name} (up to {month})"))).collect();
        let rest = if tables.is_empty() { say("La Place ne contient encore aucune donnée datée.".into(), "The Place holds no dated data yet.".into()) } else { say(format!("La Place contient : {}.", tables.join(", ")), format!("The Place holds: {}.", tables.join(", "))) };
        Fit::Absent(say(format!("Je n'ai pas construit d'App : {reason}\n\n{rest}"), format!("I built no App: {reason}\n\n{rest}")))
    };
    if sources.is_empty() { return Fit::Shown(Box::new(out), notes); }

    // Blocks of installed Apps: those whose App has tables, none with a row.
    let held_tables: BTreeSet<&str> = ends.iter().map(|(name, _)| name.as_str()).collect();
    out.blocs.retain(|bloc| {
        let Some(name) = bloc.strip_prefix("modele:") else { return true };
        let (dated, app) = catalog.template_data(name, lang);
        let holds = if dated.is_empty() { held_tables.contains(FINANCE) } else { dated.iter().any(|table| held_tables.contains(table.as_str())) };
        if !holds { notes.push(say(format!("{} n'a pas de données dans cette Place.", quoted(std::slice::from_ref(&app))), format!("{} has no data in this Place.", quoted(std::slice::from_ref(&app))))); }
        holds
    });

    // The month shown: the one asked while a source holds data over it, else the last of the data.
    let empty: Vec<&str> = sources.iter().copied().filter(|source| held.last(source).is_none()).collect();
    let Some(last) = sources.iter().filter_map(|source| held.last(source)).max() else {
        let names: Vec<String> = empty.iter().map(|source| label(source)).collect();
        // Rows, but none under the value asked: the value is at fault, not the table.
        let filtered = !intent.filtres.is_empty() && empty.iter().all(|source| held_tables.contains(source));
        return absent(if filtered { let codes: Vec<String> = intent.filtres.iter().map(|(_, code)| code.clone()).collect(); say(format!("aucune donnée pour {} dans {}.", quoted(&codes), quoted(&names)), format!("no data for {} in {}.", quoted(&codes), quoted(&names))) }
            else { let app = empty.iter().find_map(|source| catalog.owner_name(source, lang)).map(|app| say(format!(" Elles s'importent depuis l'App « {app} »."), format!(" They are imported from the App “{app}”."))).unwrap_or_default();
                say(format!("{} n'a aucune donnée dans cette Place.{app}", quoted(&names)), format!("{} has no data in this Place.{app}", quoted(&names))) });
    };
    let newest = if sources.contains(&FINANCE) { held.latest } else { sources.iter().filter_map(|source| ends.iter().find(|(name, _)| name == source)).filter_map(|(_, month)| month_index(month)).max() }.unwrap_or(last);
    let end = bar.asked.unwrap_or(newest);
    let window = |source: &str, end: i32| if source == FINANCE { (end, end) } else { (end - bar.span(end, catalog.opening()) + 1, end) };
    let over = |source: &str, scenario: &str, end: i32| { let (from, to) = window(source, end); held.over(source, scenario, from, to) };
    if !sources.iter().any(|source| !over(source, ACTUAL, end).is_empty()) {
        out.periode = month_text(last);
        if bar.asked.is_some_and(|asked| asked > last) { notes.push(say(format!("Les données s'arrêtent à {} : c'est la période affichée.", named(last, lang)), format!("The data stop at {}: the period shown.", named(last, lang)))); }
        else { notes.push(say(format!("Aucune donnée sur la période demandée : l'App montre {}, la dernière qui en a.", named(last, lang)), format!("No data over the period asked: the App shows {}, the last with some.", named(last, lang)))); }
        // What it holds then is another reading: its largest clients are those of that period.
        return Fit::Shown(Box::new(out), notes);
    }

    // What each source lacks over it: the sources, the measures, the axes.
    let silent: Vec<&str> = sources.iter().copied().filter(|source| over(source, ACTUAL, end).is_empty()).collect();
    let parts = |id: &str| -> Vec<(String, String)> { catalog.read_by(id).into_iter().filter_map(|(source, field)| if sources.contains(&source.as_str()) { Some((source, field)) } else { sources.iter().find_map(|table| catalog.detail_of(table, &field).map(|name| ((*table).to_owned(), name))) }).collect() };
    let held_at = |id: &str, scenario: &str, end: i32| parts(id).iter().all(|(source, field)| over(source, scenario, end).contains(field.as_str()));
    let missing: Vec<String> = out.mesures.iter().filter(|id| !held_at(id, ACTUAL, end)).cloned().collect();
    if !missing.is_empty() {
        let names = quoted(&missing.iter().map(|id| catalog.label_of(id, lang)).collect::<Vec<_>>());
        if missing.len() == out.mesures.len() { return absent(say(format!("{names} : aucune donnée {}.", if silent.len() == sources.len() { "dans cette Place".to_owned() } else { format!("à {}", named(end, lang)) }), format!("{names}: no data {}.", if silent.len() == sources.len() { "in this Place".to_owned() } else { format!("at {}", named(end, lang)) }))); }
        notes.push(say(format!("Sans données, donc non affiché : {names}."), format!("Without data, so not shown: {names}.")));
        out.mesures.retain(|id| !missing.contains(id));
        // Nothing of a table left: neither its axes nor its values.
        let read: BTreeSet<String> = out.mesures.iter().flat_map(|id| parts(id)).map(|(source, _)| source).collect();
        let kept = |id: &str| id.split_once('.').is_none_or(|(table, _)| read.contains(table) || !sources.contains(&table));
        out.dims.retain(|id| kept(id));
        out.filtres.retain(|(id, _)| kept(id));
    }
    out.cles.retain(|id| held_at(id, ACTUAL, end));
    let bare: Vec<String> = out.dims.iter().filter(|id| id.split_once('.').is_some_and(|(table, field)| sources.contains(&table) && !over(table, ACTUAL, end).contains(field))).cloned().collect();
    if !bare.is_empty() {
        let names = quoted(&bare.iter().map(|id| catalog.label_of(id, lang)).collect::<Vec<_>>());
        notes.push(say(format!("{names} n'est pas renseigné dans les données : pas de détail par cet axe."), format!("{names} is not filled in the data: no detail by this axis.")));
        out.dims.retain(|id| !bare.contains(id));
    }

    // The comparison: the same months earlier, or the scenario.
    let compared = match (bar.back(), bar.compare.as_str()) { (Some(back), _) => out.mesures.iter().any(|id| held_at(id, ACTUAL, end - back)), (None, scenario @ ("budget" | "forecast")) => out.mesures.iter().any(|id| held_at(id, scenario, end)), _ => true };
    // No budget or forecast: the year before, when the data have it.
    let scenario = match bar.compare.as_str() { "budget" => Some(("Aucun budget", "No budget")), "forecast" => Some(("Aucune prévision", "No forecast")), _ => None };
    if let Some((fr, en)) = scenario.filter(|_| !compared && out.mesures.iter().any(|id| held_at(id, ACTUAL, end - 12))) {
        notes.push(say(format!("{fr} dans la Place : comparaison avec N-1."), format!("{en} in the Place: compared with the prior year.")));
        out.cmp = "n1".into();
        out.blocs.retain(|bloc| bloc != "objectif");
    } else if !compared {
        notes.push(match bar.compare.as_str() {
            "budget" => say("Aucun budget dans la Place : pas de comparaison.".into(), "No budget in the Place: no comparison.".into()),
            "forecast" => say("Aucune prévision dans la Place : pas de comparaison.".into(), "No forecast in the Place: no comparison.".into()),
            _ => say(format!("Pas de données à {} : pas de comparaison.", named(end - bar.back().unwrap_or(0), lang)), format!("No data at {}: no comparison.", named(end - bar.back().unwrap_or(0), lang))),
        });
        out.cmp = "aucun".into();
        out.blocs.retain(|bloc| !["ecarts", "objectif"].contains(&bloc.as_str()));
        if out.blocs.is_empty() && ["comparer", "expliquer"].contains(&out.but.as_str()) { out.but = "synthese".into(); }
        if out.tri.as_deref().is_some_and(|tri| tri.starts_with("ecart")) { out.tri = None; }
    }
    Fit::Shown(Box::new(out), notes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::compile::compile;

    /// What an intent on sales by client becomes when the table holds `fields` at each of these months.
    fn fitted(text: &str, months: &[(&str, &[&str])]) -> Fit {
        let schema = json!({"collections": [{"name": "ventes", "label": "Ventes", "fields": [{"name": "date", "type": "month"}, {"name": "client", "role": "axis", "label": "Client"}, {"name": "amount", "role": "measure", "label": "CA"}, {"name": "cost", "role": "measure", "label": "Coût"}]}]});
        let catalog = Catalog::new(&schema, &[], "2026-09").unwrap();
        let intent = Intent::parse(text, None);
        let definition = compile(&intent, &catalog, Lang::Fr).unwrap().definition;
        let mut held = Held::default();
        for probe in probes(&intent, &definition, &catalog, None, None) {
            assert!(probe.query.contains("| by date | sum lines as lines"), "{}", probe.query);
            let rows: Vec<JsonValue> = months.iter().map(|(month, fields)| { let mut row = json!({"date": month, "lines": 1, "amount": 0, "cost": null, "client": ""}); for field in *fields { row[*field] = if *field == "client" { json!("C1") } else { json!(5) }; } row }).collect();
            held.add(&probe, &rows, |row| row.str_field("date").and_then(month_index));
        }
        let ends: Vec<(String, String)> = months.last().map(|(month, _)| ("ventes".to_owned(), (*month).to_owned())).into_iter().collect();
        fit(&intent, &definition, &catalog, &held, &ends, Lang::Fr)
    }
    /// A Place without a budget compares with the year before when it has it, with nothing else.
    #[test] fn a_budget_the_place_lacks_gives_way_to_the_year_before() {
        let catalog = Catalog::new(&json!({"collections": [{"name": "finance", "fields": [{"name": "date", "type": "month"}]}]}), &[json!({"id": "ca", "label_fr": "CA"})], "2022-12").unwrap();
        let intent = Intent::parse("but: comparer\nmesures: ca\ncmp: budget\nblocs: ecarts, objectif", None);
        let definition = compile(&intent, &catalog, Lang::Fr).unwrap().definition;
        let end = month_index("2022-12").unwrap();
        let of = |shifts: &[i64]| { let mut held = Held { latest: Some(end), ..Held::default() }; for probe in probes(&intent, &definition, &catalog, Some(end), None) { assert_eq!(probe.params["shifts"], json!([-12, 0])); held.add(&probe, &shifts.iter().map(|shift| json!({"scenario": ACTUAL, "shift": shift, "ca": 5})).collect::<Vec<_>>(), |_| None); } kept(fit(&intent, &definition, &catalog, &held, &[("finance".into(), "2022-12".into())], Lang::Fr)) };
        let (before, notes) = of(&[-12, 0]);
        assert_eq!((before.cmp.as_str(), before.blocs.as_slice(), notes.as_str()), ("n1", &["ecarts".to_owned()][..], "Aucun budget dans la Place : comparaison avec N-1."));
        let (alone, notes) = of(&[0]);
        assert_eq!((alone.cmp.as_str(), alone.blocs.len(), notes.as_str()), ("aucun", 0, "Aucun budget dans la Place : pas de comparaison."));
    }
    fn kept(fit: Fit) -> (Intent, String) { match fit { Fit::Shown(intent, notes) => (*intent, notes.join(" ")), Fit::Absent(text) => panic!("{text}") } }

    const ALL: &[&str] = &["amount", "cost", "client"];
    const ASKED: &str = "but: comparer\nmesures: ventes.amount, ventes.cost\ndims: ventes.client\ncmp: n1\nblocs: ecarts";

    #[test] fn the_model_reads_only_the_tables_with_rows_and_the_fields_with_values() {
        let table = |name: &str| json!({"name": name, "fields": [{"name": "date"}, {"name": "client", "role": "axis"}, {"name": "age", "role": "measure"}, {"name": "value", "role": "measure"}, {"name": "rate", "role": "measure", "aggregate": "ratio", "num": "age", "den": "value"}]});
        let mut schema = json!({"collections": [table("ventes"), table("vide"), {"name": "clients", "fields": [{"name": "code", "role": "axis"}]}], "templates": [{"name": "aging", "instanceId": "i"}, {"name": "kpis"}]});
        assert!(filled_query(&schema, "ventes", schema["collections"][0]["fields"].as_array().unwrap(), "").ends_with("| max date as date | max client? as client | max age? as age | min age? as _min_age | max value? as value | min value? as _min_value | end"));
        let read = filled(&schema, &[("ventes".into(), json!({"date": "2026-09", "client": "C1", "age": null, "_min_age": null, "value": 0, "_min_value": -5}))]);
        let names = |at: usize| read["collections"][at]["fields"].as_array().unwrap().iter().map(|field| field.string_field("name")).collect::<Vec<_>>();
        assert_eq!((read["collections"].as_array().unwrap().len(), names(0), names(1)), (2, vec!["date".to_owned(), "client".into(), "value".into()], vec!["code".to_owned()]));
        assert_eq!(filled(&schema, &[]), schema);
        // A block of an App is offered when a table of its App holds one of the fields it needs.
        schema["collections"][0]["owner"] = json!({"instanceId": "i"});
        schema["templates"][0]["reads"] = json!(["age"]);
        let offered = |age: JsonValue| filled(&schema, &[("ventes".into(), json!({"date": "2026-09", "age": age}))])["templates"].as_array().unwrap().len();
        assert_eq!((offered(JsonValue::Null), offered(json!(12))), (1, 2));
    }
    #[test] fn data_that_hold_everything_leave_the_app_as_asked() { let (intent, notes) = kept(fitted(ASKED, &[("2025-09", ALL), ("2026-09", ALL)])); assert_eq!((notes.as_str(), intent.cmp.as_str(), intent.mesures.len()), ("", "n1", 2)); }
    #[test] fn a_comparison_without_data_is_taken_off_and_told() { let (intent, notes) = kept(fitted(ASKED, &[("2026-09", ALL)])); assert_eq!((intent.cmp.as_str(), intent.blocs.len()), ("aucun", 0)); assert!(notes.contains("septembre 2025"), "{notes}"); }
    #[test] fn a_period_past_the_data_shows_their_last_month() { let (intent, notes) = kept(fitted(&ASKED.replace("cmp: n1", "periode: 2027-03\ncmp: aucun"), &[("2026-08", ALL), ("2026-09", ALL)])); assert_eq!(intent.periode, "2026-09"); assert!(notes.contains("s'arrêtent à septembre 2026"), "{notes}"); }
    #[test] fn a_measure_or_an_axis_without_value_is_not_shown() { let (intent, notes) = kept(fitted(ASKED, &[("2025-09", &["amount"]), ("2026-09", &["amount"])])); assert_eq!((intent.mesures, intent.dims.len()), (vec!["ventes.amount".to_owned()], 0)); assert!(notes.contains("« Coût »") && notes.contains("« Client »"), "{notes}"); }
    #[test] fn nothing_to_show_is_said_in_words() { for months in [&[][..], &[("2026-09", &["client"][..])]] { let Fit::Absent(text) = fitted(ASKED, months) else { panic!("an App") }; assert!(text.contains("Je n'ai pas construit d'App"), "{text}"); } }
}
