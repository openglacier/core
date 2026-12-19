//! The links between the collections of a Place (`place.links`, lot L1 of wip/LIENS_DONNEES.md), computed on read from
//! the profiles of their fields (`describe.rs`) and never stored. Two fields meet by their exact values, in memory: a
//! reference when the second is a key (N:1, or 1:1 between two keys), a conformed axis when neither is (N:N). A link
//! tells the share of the first field's values and rows found in the second, the share of the second it uses, its
//! orphans, whether the names agree and the label either end brings (a key's own, or a code's text in its facts, §11.3).
//! The relations a Place saves (`_place_links`, lot L2) come with those its Apps declare; who may write in the Place
//! saves or removes one. From one collection, the axes its references reach, two at most. Lot L5: a field met through a
//! transform of its values (its code before a separator, a prefix: `transform`, the expression writing them), and the
//! fields a profile tells written from a linked one, reached by writing them (`derive`); a link to a key of two fields
//! (T3), from two fields of another collection meeting each one, measured on their pairs of values (`keys`).
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::{collections::HashMap, sync::Arc};

use serde_json::{json, Value as JsonValue};

use crate::{describe::{self, Field, Profile, Transform}, helpers::{now_millis, quoted, JsonFields}, query::DocumentScope, storage::UuidV7Generator, Engine};

/// The values of a field read before a pair is measured whole.
const SAMPLE: usize = 256;
/// The links kept from each field, the best first.
const BEST: usize = 3;
/// A field with fewer distinct values is a small domain (§3.7): statuses, scenarios, months.
const SMALL: u64 = 20;
/// Fewer distinct values, or under a twentieth of the other side's, meet another field's by chance unless the names agree.
const FEW: usize = 100;
/// The collections profiled at once.
const PROFILERS: usize = 4;
/// A text longer than this is free text, never a key.
const LONGEST: usize = 64;

/// One end of a [`Link`]: a field, its distinct values, whether each row holds its own, the text that names its values.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct End { pub collection: String, pub field: String, pub distinct: u64, pub unique: bool, pub label: Option<String> }

/// A link: its shares are NaN (`null`) for a declared link whose field's values are not kept; `saved` tells a relation of
/// the Place (`linkId`, `createdBy`, `createdAt`); `transform`, how `from`'s values are written to meet `to`'s; `keys`,
/// the pairs of fields of a link to a key of two (`from` and `to` the first of them), none for a link on one field;
/// `when`, the values of a small axis of `from`'s rows where it holds `to`'s codes ([`sliced`]), its shares measured there.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Link { pub from: End, pub to: End, pub kind: &'static str, pub cardinality: &'static str, pub declared: bool, pub saved: Option<JsonValue>, pub inclusion: f64, pub rows: f64, pub used: f64, pub orphans: u64, pub orphan_rows: u64, pub samples: Vec<String>, pub sample_rows: Vec<u64>, pub named: bool, pub score: f64, pub transform: Option<Transform>, pub keys: Vec<(String, String)>, pub when: Option<(String, Vec<String>)> }

impl Link {
    fn id(&self) -> String {
        let fields = |side: fn(&(String, String)) -> &String, own: &str| if self.keys.is_empty() { own.to_owned() } else { self.keys.iter().map(side).cloned().collect::<Vec<_>>().join("+") };
        format!("{}.{}>{}.{}", self.from.collection, fields(|key| &key.0, &self.from.field), self.to.collection, fields(|key| &key.1, &self.to.field))
    }
}

/// A link an App declares or the Place saved, from a collection's field (`*`: any collection holding it) to another, with
/// the text that names its values.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Declared { pub from: (String, String), pub to: (String, String), pub label: Option<String>, pub saved: Option<JsonValue> }

/// A field a collection reaches through references (`via`, their ids), and whether all of them are declared; `derive`, the
/// expression writing it from the collection's own field, for a field written from a linked one.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Axis { pub collection: String, pub field: String, pub label: Option<String>, pub via: Vec<String>, pub declared: bool, pub derive: Option<String> }

/// What the links of a Place were read from: whether a profile was stale, and the collections that could not be read.
pub(crate) struct Links { pub links: Vec<Link>, pub axes: Vec<Axis>, pub stale: bool, pub failed: Vec<(String, String)>, pub empty: Vec<String> }

/// The collection of the relations a Place saves.
const SAVED: &str = "_place_links";

/// The relations `place` saved, oldest first, as `place.schema` lists them (`links`).
pub(crate) fn saved(engine: &Engine, place: &str) -> Result<Vec<JsonValue>, String> {
    crate::view::execute(engine, None, &format!("on {SAVED} | where placeId == {} | sort createdAt, linkId | select linkId, from, to, label, createdBy, createdAt", crate::helpers::query_string(place)), true)
}

/// Saves in `place` the relation from a field of a collection to another, named by `label`, by `actor`; the relation
/// between the same fields keeps its id and takes the label.
pub(crate) fn save(engine: &Engine, place: &str, from: (&str, &str), to: (&str, &str), label: Option<&str>, actor: &str) -> Result<JsonValue, String> {
    let ends = |(collection, field): (&str, &str)| json!({"collection": collection, "field": field});
    let run = |text: String| crate::view::execute(engine, None, &text, false);
    if let Some(mut link) = saved(engine, place)?.into_iter().find(|link| link["from"] == ends(from) && link["to"] == ends(to)) {
        run(format!("{} | set label = {}", quoted!("on _place_links | where placeId == {} and linkId == {}", place, &link.string_field("linkId")), json!(label)))?;
        link["label"] = json!(label);
        return Ok(link)
    }
    let link = json!({"linkId": UuidV7Generator::new().next_id().to_string(), "from": ends(from), "to": ends(to), "label": label, "createdBy": actor, "createdAt": now_millis()});
    let mut stored = link.clone();
    stored["placeId"] = place.into();
    run(format!("on {SAVED} | insert {stored}"))?;
    Ok(link)
}

/// Removes the relation `link` of `place`; false when the Place holds none such.
pub(crate) fn remove(engine: &Engine, place: &str, link: &str) -> Result<bool, String> {
    let selected = quoted!("on _place_links | where placeId == {} and linkId == {}", place, link);
    if crate::view::execute(engine, None, &format!("{selected} | limit 1"), true)?.is_empty() { return Ok(false) }
    crate::view::execute(engine, None, &format!("{selected} | delete"), false).map(|_| true)
}

/// The links `place.schema` declares: a field's `values` (`source`, `code`, `label`), a `dimension` to the referential a
/// table `provides` (by its one-field key), `entity`, wherever it is, to the Organisation's `org`, then the relations the
/// Place saved (`links`): standard links, whatever their values.
pub(crate) fn declared(schema: &JsonValue) -> Vec<Declared> {
    let referential = |name: &str| schema["referentials"].as_array().into_iter().flatten().find(|item| item.str_field("name") == Some(name))
        .and_then(|item| match item["key"].as_array().map(Vec::as_slice) { Some([key]) => Some((item.string_field("collection"), key.as_str()?.to_owned())), _ => None });
    let mut out = referential("org").map(|to| Declared { from: ("*".into(), "entity".into()), to, label: None, saved: None }).into_iter().collect::<Vec<_>>();
    for collection in schema["collections"].as_array().into_iter().flatten() {
        for field in collection.array_field("fields").into_iter().flatten() {
            let values = &field["values"];
            let to = match (values.str_field("source"), values.str_field("code")) { (Some(source), Some(code)) => Some((source.to_owned(), code.to_owned())), _ => field.str_field("dimension").and_then(referential) };
            if let Some(to) = to.filter(|to| to.0 != collection.string_field("name")) { out.push(Declared { from: (collection.string_field("name"), field.string_field("name")), to, label: values.str_field("label").map(str::to_owned), saved: None }) }
        }
    }
    let end = |end: &JsonValue| (end.string_field("collection"), end.string_field("field"));
    // A relation's label names the link, not the field that names the values.
    out.extend(schema["links"].as_array().into_iter().flatten().map(|link| Declared { from: end(&link["from"]), to: end(&link["to"]), label: None, saved: Some(json!({"linkId": link["linkId"], "label": link["label"], "createdBy": link["createdBy"], "createdAt": link["createdAt"]})) }));
    out
}

/// The links between `collections` in `scope`, `declared` first: those between the collections `only` names, touching
/// `from` and `to`, when given, the [`BEST`] from each field. A guessed link a declared one tells (the same, or two fields
/// declared to one referential) is left. With `from` alone, the axes it reaches.
pub(crate) fn links(engine: &Engine, scope: Option<&DocumentScope>, collections: &[String], declared: &[Declared], only: Option<&[String]>, from: Option<&str>, to: Option<&str>) -> Links {
    let within = |name: &str| only.is_none_or(|only| only.iter().any(|kept| kept == name));
    let wanted = collections.iter().filter(|collection| within(collection) && from.zip(to).is_none_or(|(from, to)| [from, to].contains(&collection.as_str()))).collect::<Vec<_>>();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let read = std::thread::scope(|threads| {
        let workers = (0..PROFILERS.min(wanted.len())).map(|_| threads.spawn(|| {
            let mut out = Vec::new();
            while let Some(collection) = wanted.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)) { out.push(((*collection).clone(), describe::describe(engine, scope, collection))) }
            out
        })).collect::<Vec<_>>();
        workers.into_iter().flat_map(|worker| worker.join().unwrap_or_default()).collect::<Vec<_>>()
    });
    let (mut profiles, mut stale, mut failed) = (Vec::new(), false, Vec::new());
    for (collection, profile) in read {
        match profile { Ok((profile, old)) => { stale |= old; profiles.push(profile) } Err(error) => failed.push((collection, error)) }
    }
    profiles.sort_by(|a, b| a.collection.cmp(&b.collection));
    // A collection read without a row: empty, or no collection of that name in the scope.
    let empty = profiles.iter().filter(|profile| profile.documents == 0).map(|profile| profile.collection.clone()).collect();
    let field = |collection: &str, path: &str| profiles.iter().find(|profile| profile.collection == collection).and_then(|profile| Some((&**profile, profile.fields.iter().find(|field| field.path == path)?)));
    let mut standard = Vec::<Declared>::new();
    for link in declared.iter().filter(|link| link.from.0 != "*" && field(&link.from.0, &link.from.1).is_some()) {
        if !standard.iter().any(|other| other.from == link.from && other.to == link.to) { standard.push(link.clone()) }
    }
    for any in declared.iter().filter(|link| link.from.0 == "*") {
        for profile in profiles.iter().filter(|profile| profile.collection != any.to.0 && field(&profile.collection, &any.from.1).is_some()) {
            let from = (profile.collection.clone(), any.from.1.clone());
            if !standard.iter().any(|link| link.from == from) { standard.push(Declared { from, ..any.clone() }) }
        }
    }
    let target = |end: &End| standard.iter().find(|link| link.from.0 == end.collection && link.from.1 == end.field).map(|link| &link.to);
    let mut links = between(&profiles);
    links.extend(composites(engine, scope, &profiles));
    let sliced = sliced(engine, scope, &profiles, &links);
    links.extend(sliced);
    // Two fields referencing one key: their conformed link tells nothing more than their references.
    let references = links.iter().filter(|link| link.kind == "reference" && link.keys.is_empty()).map(|link| ((link.from.collection.clone(), link.from.field.clone()), (link.to.collection.clone(), link.to.field.clone()))).collect::<Vec<_>>();
    let referenced = |end: &End| references.iter().filter(|(from, _)| from.0 == end.collection && from.1 == end.field).map(|(_, to)| to).collect::<Vec<_>>();
    links.retain(|link| link.kind != "conformed" || !referenced(&link.from).iter().any(|key| referenced(&link.to).contains(key)));
    let is = |end: &End, (collection, field): &(String, String)| end.collection == *collection && end.field == *field;
    links.retain(|link| { let (a, b) = (target(&link.from), target(&link.to)); !(a.is_some() && a == b || a.is_some_and(|a| is(&link.to, a)) || b.is_some_and(|b| is(&link.from, b))) });
    qualify(engine, scope, &profiles, &mut links);
    let sides = |link: &Declared| (field(&link.from.0, &link.from.1).and_then(|(profile, field)| side(profile, field)), field(&link.to.0, &link.to.1).and_then(|(profile, field)| side(profile, field)));
    links.extend(standard.iter().map(|link| { let (from, to) = sides(link); told(link, from.as_ref(), to.as_ref()) }));
    links.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| (&a.from.collection, &a.from.field, &a.to.collection).cmp(&(&b.from.collection, &b.from.field, &b.to.collection))));
    links.retain(|link| within(&link.from.collection) && within(&link.to.collection));
    let axes = from.filter(|_| to.is_none()).map(|from| reach(&profiles, &links, from)).unwrap_or_default();
    links.retain(|link| [from, to].into_iter().flatten().all(|name| link.from.collection == name || link.to.collection == name));
    let mut kept = HashMap::<(String, String), usize>::new();
    links.retain(|link| { let seen = kept.entry((link.from.collection.clone(), if link.keys.is_empty() { link.from.field.clone() } else { link.id() })).or_default(); *seen += 1; *seen <= BEST });
    Links { links, axes, stale, failed, empty }
}

/// The axes `from` reaches through references and declared links, one then two at most (§12.3): the fields grouped by of
/// each collection reached, but its key and its label, each once, by the best path first.
fn reach(profiles: &[Arc<Profile>], links: &[Link], from: &str) -> Vec<Axis> {
    // A link qualified by a small axis ([`qualify`]) is followed by its code, a key alone.
    let single = |link: &Link| link.keys.is_empty() || profiles.iter().find(|profile| profile.collection == link.to.collection).and_then(|profile| profile.fields.iter().find(|field| field.path == link.to.field)).is_some_and(|field| field.filled > 0 && field.distinct * 100 >= field.filled * 99);
    let step = |collection: &str| links.iter().filter(move |link| (link.kind == "reference" || link.declared) && single(link) && link.from.collection == collection).collect::<Vec<_>>();
    let firsts = step(from).into_iter().map(|link| vec![link]).collect::<Vec<_>>();
    let seconds = firsts.iter().flat_map(|path| step(&path[0].to.collection).into_iter().filter(|link| link.to.collection != from).map(|link| vec![path[0], link])).collect::<Vec<_>>();
    let mut axes = Vec::<Axis>::new();
    for path in firsts.iter().chain(&seconds) {
        let last = path[path.len() - 1];
        let Some(profile) = profiles.iter().find(|profile| profile.collection == last.to.collection) else { continue };
        for field in profile.fields.iter().filter(|field| field.role == "axis" && field.distinct >= 2 && field.path != last.to.field && Some(&field.path) != last.to.label.as_ref() && !describe::BOOKKEEPING.contains(&field.path.as_str())) {
            if axes.iter().any(|axis| axis.collection == profile.collection && axis.field == field.path) { continue }
            axes.push(Axis { collection: profile.collection.clone(), field: field.path.clone(), label: field.labels.first().map(|label| label.field.clone()), via: path.iter().map(|link| link.id()).collect(), declared: path.iter().all(|link| link.declared), derive: None });
        }
    }
    // A field written from a linked one is written the same way from this end (`creances` reaches `client_type`, the four
    // first characters of `client`, through `creances.client <-> ventes.client`), whatever the link's kind.
    let own = |name: &str| profiles.iter().find(|profile| profile.collection == from).is_some_and(|profile| profile.fields.iter().any(|field| field.path == name));
    for link in links.iter().filter(|link| link.transform.is_none() && link.keys.is_empty() && (link.from.collection == from) != (link.to.collection == from)) {
        let (mine, other) = if link.from.collection == from { (&link.from, &link.to) } else { (&link.to, &link.from) };
        let Some(profile) = profiles.iter().find(|profile| profile.collection == other.collection) else { continue };
        for field in &profile.fields {
            let Some((_, transform, _)) = field.derived.as_ref().filter(|(source, _, _)| *source == other.field) else { continue };
            if own(&field.path) || axes.iter().any(|axis| axis.field == field.path && axis.derive.is_some()) { continue }
            axes.push(Axis { collection: profile.collection.clone(), field: field.path.clone(), label: field.labels.first().map(|label| label.field.clone()), via: vec![link.id()], declared: link.declared, derive: Some(transform.expression(&mine.field)) });
        }
    }
    axes
}

/// Every link guessed between the fields of `profiles`; then, between two fields that did not meet, the codes one writes
/// before a separator (`"974 CASTELNAUD"`), or, their names agreeing, its prefix of the other's fixed length (T5, T7).
fn between(profiles: &[Arc<Profile>]) -> Vec<Link> {
    let sides = profiles.iter().flat_map(|profile| profile.fields.iter().filter_map(|field| side(profile, field))).filter(guessed).collect::<Vec<_>>();
    let (mut links, mut met) = (Vec::new(), std::collections::HashSet::new());
    for (at, a) in sides.iter().enumerate() {
        for (other, b) in sides.iter().enumerate().skip(at + 1).filter(|(_, b)| b.profile.collection != a.profile.collection) {
            // A key is the target of a reference; between two keys, or two fields that are none, the larger collection's
            // field leads.
            // A measure that may hold codes (`numbered`) meets from its side, another such only as a key.
            let (from, to) = match (a.key, b.key) {
                _ if a.field.numbered && b.field.numbered => match (a.key, b.key) { (false, true) => (a, b), (true, false) => (b, a), _ => continue },
                _ if a.field.numbered => (a, b), _ if b.field.numbered => (b, a),
                (false, true) => (a, b), (true, false) => (b, a), _ if b.profile.documents > a.profile.documents => (b, a), _ => (a, b) };
            if let Some(link) = meet(from, to) { met.insert((at, other)); links.push(link) }
        }
    }
    let unmet = |at: usize, other: usize| sides[other].profile.collection != sides[at].profile.collection && !met.contains(&(at.min(other), at.max(other)));
    for (at, a) in sides.iter().enumerate().filter(|(_, a)| !a.field.numbered) {
        let head = describe::SEPARATORS.into_iter().map(Transform::Head).find(|transform| headed(a, *transform)).map(|transform| (transform, transform.values(a.values)));
        for (_, b) in sides.iter().enumerate().filter(|(other, b)| unmet(at, *other) && !b.field.numbered) {
            let prefix = (b.lengths.0 == b.lengths.1 && b.lengths.1 < a.lengths.0 && agree(a, b)).then(|| Transform::Prefix(b.lengths.0)).map(|transform| (transform, transform.values(a.values)));
            // The first way that meets: the code before its separator, then the prefix.
            // Written over, words are codes (`"002000 MAIS"` gives `002000`).
            links.extend(head.iter().chain(&prefix).find_map(|(transform, values)| meet(&Side { key: false, prose: false, ..side_of(a.profile, a.field, values) }, b).map(|link| Link { transform: Some(*transform), ..link })));
        }
    }
    links
}

/// The links to each key of two fields of `profiles` (T3): from two fields of another collection, each meeting one of the
/// key's on a sample of its values (60 % when their names agree, 90 % otherwise), then measured on their pairs of values,
/// [`VALUES_CAP`](describe::VALUES_CAP) at most, at the same thresholds, both names agreeing for 60 %.
fn composites(engine: &Engine, scope: Option<&DocumentScope>, profiles: &[Arc<Profile>]) -> Vec<Link> {
    let mut out = Vec::new();
    for target in profiles {
        for key in &target.keys {
            let part = |path: &String| target.fields.iter().find(|field| field.path == *path).and_then(|field| side(target, field));
            let (Some(first), Some(second)) = (part(&key.fields[0]), part(&key.fields[1])) else { continue };
            for source in profiles.iter().filter(|source| source.collection != target.collection && source.documents > 0) {
                let sides = source.fields.iter().filter_map(|field| side(source, field)).filter(|side| guessed(side) && !side.field.numbered && crate::view::is_name(&side.field.path)).collect::<Vec<_>>();
                // The field of the source that best meets a part of the key: names that agree, then the share found.
                let best = |to: &Side<'_>, not: Option<&str>| sides.iter().filter(|side| Some(side.field.path.as_str()) != not && side.lengths.0 <= to.lengths.1 && to.lengths.0 <= side.lengths.1).filter_map(|side| {
                    let named = agree(side, to);
                    let share = side.sample.iter().filter(|value| to.values.contains_key(**value)).count() as f64 / side.sample.len().max(1) as f64;
                    (share >= if named { 0.6 } else { 0.9 }).then_some((side, named, share))
                }).max_by(|a, b| a.1.cmp(&b.1).then(a.2.total_cmp(&b.2)));
                let Some((a, first_named, _)) = best(&first, None) else { continue };
                let Some((b, second_named, _)) = best(&second, Some(&a.field.path)) else { continue };
                let Some(tuples) = pairs(engine, scope, &source.collection, a.field, b.field) else { continue };
                let rows = tuples.values().sum::<u64>();
                let named = first_named && second_named;
                let unique = rows > 0 && tuples.len() as u64 * 100 >= rows * 99;
                let mut from = end(a);
                (from.distinct, from.unique) = (tuples.len() as u64, unique && rows == source.documents);
                let to = End { distinct: key.tuples.len() as u64, unique: true, label: display(target, &key.fields).map(|field| field.path.clone()), ..end(&first) };
                let mut link = measure(from, to, &tuples, &key.tuples, "reference", if unique { "1:1" } else { "N:1" }, named);
                if link.inclusion < if named { 0.6 } else { 0.9 } { continue }
                link.samples = link.samples.iter().map(|sample| sample.replace(describe::PAIR, " / ")).collect();
                out.push(Link { score: round(link.inclusion + if named { 0.2 } else { 0.0 }), keys: vec![(a.field.path.clone(), first.field.path.clone()), (b.field.path.clone(), second.field.path.clone())], ..link });
            }
        }
    }
    out
}

/// The links from a field holding the codes of several kinds of things, one kind for some values of a small axis of the
/// same rows (§12.23 of wip/LIENS_DONNEES.md): a ledger's folio is an invoice's number in the sales journals only. A pair
/// of codes no link met, half the first's values found in the second at least, meets on the axis' values whose
/// rows hold nine in ten of their values in the second, [`FEW`] values and a quarter of the rows at least, the other rows a
/// tenth; never days, integers in a run, nor integers the second holds most of whatever they are (`dense_over`). The axis keeping the most rows wins; its values are the link's `when`.
fn sliced(engine: &Engine, scope: Option<&DocumentScope>, profiles: &[Arc<Profile>], met: &[Link]) -> Vec<Link> {
    // Codes, not the texts naming them.
    let sides = profiles.iter().flat_map(|profile| profile.fields.iter().filter_map(|field| side(profile, field))).filter(|side| guessed(side) && side.values.len() >= FEW && !describe::named(&side.field.path, describe::LABEL_WORDS) && !side.sample.iter().all(|value| dated(value))).collect::<Vec<_>>();
    let linked = |a: &Side<'_>, b: &Side<'_>| met.iter().any(|link| [(a, b), (b, a)].iter().any(|(x, y)| link.from.collection == x.profile.collection && link.from.field == x.field.path && link.to.collection == y.profile.collection && link.to.field == y.field.path));
    let (mut out, mut read) = (Vec::new(), HashMap::<(String, String, String), Option<HashMap<String, u64>>>::new());
    for a in &sides {
        let axes = a.profile.fields.iter().filter(|axis| axis.path != a.field.path && axis.role == "axis" && (2..SMALL).contains(&axis.distinct) && axis.values.is_some()).collect::<Vec<_>>();
        if axes.is_empty() { continue }
        for b in sides.iter().filter(|b| b.profile.collection != a.profile.collection && !b.small && !linked(a, b)) {
            let named = agree(a, b);
            if a.dense || b.dense || a.lengths.0 > b.lengths.1 || b.lengths.0 > a.lengths.1 || dense_over(b, a) { continue }
            let hits = a.sample.iter().filter(|key| b.values.contains_key(**key)).count();
            if hits * 2 < a.sample.len() || hits * 10 >= a.sample.len() * 9 { continue }
            let best = axes.iter().filter_map(|axis| {
                let tuples = read.entry((a.profile.collection.clone(), axis.path.clone(), a.field.path.clone())).or_insert_with(|| pairs(engine, scope, &a.profile.collection, axis, a.field)).as_ref()?;
                let mut slices = HashMap::<&str, (HashMap<&str, u64>, u64)>::new();
                for (tuple, count) in tuples {
                    let Some((value, code)) = tuple.split_once(describe::PAIR) else { continue };
                    let slice = slices.entry(value).or_default();
                    *slice.0.entry(code).or_default() += count;
                    if b.values.contains_key(code) { slice.1 += 1 }
                }
                let mut kept = slices.iter().filter(|(_, (codes, found))| *found * 10 >= codes.len() as u64 * 9).map(|(value, _)| (*value).to_owned()).collect::<Vec<_>>();
                kept.sort();
                let mut values = HashMap::<String, u64>::new();
                for value in &kept { for (code, count) in &slices[value.as_str()].0 { *values.entry((*code).to_owned()).or_default() += count } }
                // The kept rows a quarter of the field's at least, the others a tenth.
                let (rows, all) = (values.values().sum::<u64>(), a.values.values().sum::<u64>());
                (values.len() >= FEW && rows * 4 >= all && rows * 10 <= all * 9).then(|| (rows, axis.path.clone(), kept, values))
            }).max_by_key(|(rows, ..)| *rows);
            let Some((_, axis, kept, values)) = best else { continue };
            let link = measure(end(a), end(b), &values, b.values, if b.key { "reference" } else { "conformed" }, if b.key { "N:1" } else { "N:N" }, named);
            if link.inclusion >= 0.9 { out.push(Link { score: round(link.inclusion - 0.1 + if named { 0.2 } else { 0.0 }), when: Some((axis, kept)), ..link }) }
        }
    }
    out
}

/// The references to a key completed by the small axis that qualifies their code on both sides (§12.25 of
/// wip/LIENS_DONNEES.md): a country before a registry number, a jurisdiction before a contract number, the number alone a
/// key all the same. The source's axis holds nine in ten of its values in the target's; the names tell which axis
/// qualifies a code: the one sharing a word with it, else its collection's own (sharing none with its other fields but
/// its keys), one on each side; on nine in ten of the rows that meet, the source's value is the target's.
fn qualify(engine: &Engine, scope: Option<&DocumentScope>, profiles: &[Arc<Profile>], links: &mut [Link]) {
    fn shares(a: &str, b: &str) -> bool { let b = core(b); core(a).iter().any(|word| b.contains(word)) }
    fn small<'a>(profile: &'a Profile, code: &str) -> Vec<&'a Field> { profile.fields.iter().filter(|axis| axis.path != code && axis.role == "axis" && !axis.words && axis.skipped.is_none() && axis.values.is_some() && (2..SMALL).contains(&axis.distinct)).collect() }
    // An empty value is none: a key of two with an empty part joins nothing.
    fn meets(a: &Field, b: &Field) -> bool { a.values.as_ref().zip(b.values.as_ref()).is_some_and(|(a, b)| { let a = a.keys().filter(|value| !value.is_empty()).collect::<Vec<_>>(); a.iter().filter(|value| b.contains_key(**value)).count() * 10 >= a.len() * 9 }) }
    fn one<'a>(profile: &Profile, code: &Field, axes: Vec<&'a Field>) -> Option<&'a Field> {
        let own = |axis: &&Field| profile.fields.iter().filter(|field| field.distinct >= SMALL && field.path != axis.path && shares(&axis.path, &field.path)).all(|field| field.filled > 0 && field.distinct * 100 >= field.filled * 99);
        let (named, other): (Vec<_>, Vec<_>) = axes.into_iter().partition(|axis| shares(&axis.path, &code.path));
        let chosen = if named.is_empty() { other.into_iter().filter(own).collect() } else { named };
        <[&Field; 1]>::try_from(chosen).ok().map(|[axis]| axis)
    }
    let mut read = HashMap::<(String, String, String), Option<HashMap<String, u64>>>::new();
    let mut tuples = |profile: &Profile, a: &Field, b: &Field| read.entry((profile.collection.clone(), a.path.clone(), b.path.clone())).or_insert_with(|| pairs(engine, scope, &profile.collection, a, b)).as_ref().map(|tuples| tuples.iter().filter(|(tuple, _)| tuple.split(describe::PAIR).all(|part| !part.is_empty())).map(|(tuple, count)| (tuple.clone(), *count)).collect::<HashMap<_, _>>());
    let field = |end: &End| profiles.iter().find(|profile| profile.collection == end.collection).and_then(|profile| Some((&**profile, profile.fields.iter().find(|field| field.path == end.field)?)));
    for link in links.iter_mut().filter(|link| link.kind == "reference" && !link.declared && link.keys.is_empty() && link.transform.is_none() && link.when.is_none()) {
        let (Some((source, code)), Some((target, key))) = (field(&link.from), field(&link.to)) else { continue };
        let theirs = small(target, &key.path);
        let Some(from) = one(source, code, small(source, &code.path).into_iter().filter(|axis| theirs.iter().any(|other| meets(axis, other))).collect()) else { continue };
        let Some(to) = one(target, key, theirs.into_iter().filter(|other| meets(from, other)).collect()) else { continue };
        let (Some(mine), Some(their)) = (tuples(source, code, from), tuples(target, key, to)) else { continue };
        let qualifier = their.keys().filter_map(|tuple| tuple.split_once(describe::PAIR)).collect::<HashMap<_, _>>();
        let (met, agreed) = mine.iter().filter_map(|(tuple, count)| tuple.split_once(describe::PAIR).and_then(|(value, axis)| qualifier.get(value).map(|other| (*count, *other == axis)))).fold((0, 0), |(met, agreed), (count, same)| (met + count, agreed + if same { count } else { 0 }));
        if met == 0 || agreed * 10 < met * 9 { continue }
        let measured = measure(End { distinct: mine.len() as u64, ..link.from.clone() }, End { distinct: their.len() as u64, ..link.to.clone() }, &mine, &their, link.kind, link.cardinality, link.named);
        if measured.inclusion < if link.named { 0.6 } else { 0.9 } { continue }
        *link = Link { score: round(measured.inclusion + if link.named { 0.2 } else { 0.0 }), samples: measured.samples.iter().map(|sample| sample.replace(describe::PAIR, " / ")).collect(), keys: vec![(code.path.clone(), key.path.clone()), (from.path.clone(), to.path.clone())], ..measured };
    }
}

/// Whether `value` is written as a day (`2025-09-23`): days meet days whatever the rows.
fn dated(value: &str) -> bool { value.len() >= 10 && value.as_bytes()[4] == b'-' && value.as_bytes()[7] == b'-' && value[..4].bytes().all(|byte| byte.is_ascii_digit()) }

/// The pairs of values of two fields of `collection`, with their rows, when they are [`VALUES_CAP`](describe::VALUES_CAP) at most.
fn pairs(engine: &Engine, scope: Option<&DocumentScope>, collection: &str, a: &Field, b: &Field) -> Option<HashMap<String, u64>> {
    let read = |text: String| crate::view::documents(engine, scope, &text).ok();
    let groups = format!("on {collection} | where {0}? != null and {1}? != null | group | by {0} as a, {1} as b | count as n | end", a.path, b.path);
    let count = |rows: &[crate::Document]| rows.first().and_then(|row| row.get("n")).and_then(crate::Value::as_number).map_or(0, |n| n.to_f64() as u64);
    if a.distinct.saturating_mul(b.distinct) > describe::VALUES_CAP && count(&read(format!("{groups} | count as n"))?) > describe::VALUES_CAP { return None }
    let mut out = HashMap::new();
    for row in read(groups)? {
        if let (Some(x), Some(y)) = (row.get("a").and_then(describe::key), row.get("b").and_then(describe::key)) { *out.entry(describe::pair(&x, &y)).or_default() += count(std::slice::from_ref(&row)) }
    }
    Some(out)
}

/// Whether nine in ten of `side`'s values are written as a code before `head`'s separator: a word holding a digit.
fn headed(side: &Side<'_>, head: Transform) -> bool {
    let code = |value: &&&str| { let code = head.apply(value); code.len() < value.len() && code.len() <= 16 && !code.contains(' ') && code.bytes().any(|byte| byte.is_ascii_digit()) };
    side.sample.len() >= 2 && side.sample.iter().filter(code).count() * 10 >= side.sample.len() * 9
}

/// A field whose values are kept, with what its pairs are first told by.
struct Side<'a> { profile: &'a Profile, field: &'a Field, values: &'a HashMap<String, u64>, key: bool, prose: bool, small: bool, dense: bool, lengths: (usize, usize), sample: Vec<&'a str>, words: Vec<String>, place: Vec<String> }

fn side<'a>(profile: &'a Profile, field: &'a Field) -> Option<Side<'a>> { field.values.as_ref().map(|values| side_of(profile, field, values)) }

/// `field`'s side with `values`, its own or written over.
fn side_of<'a>(profile: &'a Profile, field: &'a Field, values: &'a HashMap<String, u64>) -> Side<'a> {
    let lengths = values.keys().fold((usize::MAX, 0), |(low, high), key| (low.min(key.len()), high.max(key.len())));
    // Integers 1..N meet any other 1..M (§3.7): a run from 0 or 1, as `describe::Evidence::numbers` tells counts.
    let range = values.keys().try_fold((i64::MAX, i64::MIN), |(low, high), key| key.parse::<i64>().ok().map(|value| (low.min(value), high.max(value))));
    let dense = range.is_some_and(|(low, high)| low <= 1 && i128::from(high) - i128::from(low) <= 2 * i128::from(field.distinct));
    Side { profile, field, values, key: field.filled > 0 && field.distinct * 100 >= field.filled * 99, prose: field.words, small: (values.len() as u64) < SMALL, dense, lengths, sample: values.keys().take(SAMPLE).map(String::as_str).collect(), words: core(&field.path), place: core(&profile.collection).into_iter().filter(|word| !word.chars().all(|c| c.is_ascii_digit())).collect() }
}

/// A field a link is guessed from: neither a measure (but a numbered one), a time, a flag, a constant, free text nor an
/// import's bookkeeping.
fn guessed(side: &Side<'_>) -> bool {
    let kind = side.field.types.iter().find(|(kind, _)| *kind != "null").map_or("null", |(kind, _)| *kind);
    side.field.skipped.is_none() && (side.field.numbered || !matches!(side.field.role, "measure" | "time")) && kind != "bool" && side.values.len() >= 2 && !describe::BOOKKEEPING.contains(&side.field.path.as_str()) && side.field.length.is_none_or(|(_, high)| high <= LONGEST)
}

/// The link from `from` to `to` if their values meet: 60 % when their names agree, 90 % otherwise, of `from`'s values for
/// a reference, of the fewer side's for a conformed axis; [`FEW`] values or a dense range of integers only with names that
/// agree; two small domains sharing their values are an axis in common, not a link, and so are words but those of a key.
fn meet(from: &Side<'_>, to: &Side<'_>) -> Option<Link> {
    if from.field.numbered { return numbered(from, to) }
    let (reference, named) = (to.key, agree(from, to));
    let (low, high) = (from.values.len().min(to.values.len()), from.values.len().max(to.values.len()));
    if (low < FEW || low * 20 < high || from.dense || to.dense) && !named || from.lengths.0 > to.lengths.1 || to.lengths.0 > from.lengths.1 { return None }
    let least = if named { 0.6 } else { 0.9 };
    if reference && (to.values.len() as f64) < from.values.len() as f64 * least || !reference && (from.prose || to.prose) { return None }
    let (fewer, more) = if reference || from.values.len() <= to.values.len() { (from, to) } else { (to, from) };
    let hits = fewer.sample.iter().filter(|key| more.values.contains_key(**key)).count();
    if (hits as f64) < fewer.sample.len() as f64 * (least - 0.15) { return None }
    let link = measure(end(from), end(to), from.values, to.values, if reference { "reference" } else { "conformed" }, match (reference, from.key) { (true, true) => "1:1", (true, false) => "N:1", _ => "N:N" }, named);
    let shared = if reference { link.inclusion } else { link.inclusion.max(link.used) };
    (shared >= least && (reference || !(from.small || to.small))).then_some(Link { score: round(shared + if named { 0.2 } else { 0.0 }), ..link })
}

/// The link from a measure that may hold codes (`describe::Field::numbered`) to a code of another collection: nine in ten
/// of its values found there, whatever the names, a twentieth of the code's values at least, their lengths overlapping;
/// to a code that is no key, one holding fewer than half the integers of the measure's range, lest they be found by chance.
fn numbered(from: &Side<'_>, to: &Side<'_>) -> Option<Link> {
    if !to.key && dense_over(to, from) || to.small || from.values.len() * 20 < to.values.len() || from.lengths.0 > to.lengths.1 || to.lengths.0 > from.lengths.1 { return None }
    let hits = from.sample.iter().filter(|key| to.values.contains_key(**key)).count();
    if hits * 4 < from.sample.len() * 3 { return None }
    let link = measure(end(from), end(to), from.values, to.values, if to.key { "reference" } else { "conformed" }, if to.key { "N:1" } else { "N:N" }, agree(from, to));
    (link.inclusion >= 0.9).then_some(Link { score: link.inclusion, ..link })
}

/// Whether `to` holds half the integers of `from`'s range at least: any integers there are found in it, by chance.
fn dense_over(to: &Side<'_>, from: &Side<'_>) -> bool {
    let Some((low, high)) = from.values.keys().try_fold((i64::MAX, i64::MIN), |(low, high), key| key.parse::<i64>().ok().map(|value| (low.min(value), high.max(value)))) else { return false };
    let within = to.values.keys().filter(|key| key.parse::<i64>().is_ok_and(|value| (low..=high).contains(&value))).count();
    within as f64 * 2.0 >= (high - low + 1) as f64
}

/// A declared link, measured when both its fields' values are kept (an empty referential holds none).
fn told(link: &Declared, from: Option<&Side<'_>>, to: Option<&Side<'_>>) -> Link {
    let bare = |(collection, field): &(String, String)| End { collection: collection.clone(), field: field.clone(), distinct: 0, unique: false, label: None };
    let mut target = to.map_or_else(|| bare(&link.to), end);
    target.label = link.label.clone().or(target.label);
    // A referential's key, empty, is told one.
    let (one, key) = (from.is_some_and(|from| from.key), to.is_none_or(|to| to.key));
    let (kind, cardinality) = match (one, key) { (true, true) => ("reference", "1:1"), (false, true) => ("reference", "N:1"), (true, false) => ("conformed", "1:N"), (false, false) => ("conformed", "N:N") };
    let empty = HashMap::new();
    match from {
        Some(from) => { let named = to.is_some_and(|to| agree(from, to)); let measured = measure(end(from), target, from.values, to.map_or(&empty, |to| to.values), kind, cardinality, named); Link { declared: true, saved: link.saved.clone(), score: round(2.0 + measured.inclusion), ..measured } }
        None => Link { from: bare(&link.from), to: target, kind, cardinality, declared: true, saved: link.saved.clone(), inclusion: f64::NAN, rows: f64::NAN, used: f64::NAN, orphans: 0, orphan_rows: 0, samples: Vec::new(), sample_rows: Vec::new(), named: false, score: 2.0, transform: None, keys: Vec::new(), when: None },
    }
}

/// How `from`'s values meet `to`'s: the share of its values and its rows found, the share of `to`'s used, its orphans,
/// the most frequent first.
fn measure(from: End, to: End, values: &HashMap<String, u64>, other: &HashMap<String, u64>, kind: &'static str, cardinality: &'static str, named: bool) -> Link {
    let (mut found, mut rows, mut all, mut orphans) = (0_u64, 0_u64, 0_u64, Vec::new());
    for (key, count) in values {
        all += count;
        if other.contains_key(key) { found += 1; rows += count } else { orphans.push((*count, key.as_str())) }
    }
    orphans.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(b.1)));
    let share = |part: u64, whole: u64| round(part as f64 / whole.max(1) as f64);
    Link { from, to, kind, cardinality, declared: false, saved: None, inclusion: share(found, values.len() as u64), rows: share(rows, all), used: share(found, other.len() as u64), orphans: orphans.len() as u64, orphan_rows: all - rows, samples: orphans.iter().take(5).map(|(_, key)| (*key).to_owned()).collect(), sample_rows: orphans.iter().take(5).map(|(count, _)| *count).collect(), named, score: 0.0, transform: None, keys: Vec::new(), when: None }
}

fn round(share: f64) -> f64 { (share * 1000.0).round() / 1000.0 }

/// The text of `profile` naming its rows: one named as a label, the most varied, none of `but`.
fn display<'a>(profile: &'a Profile, but: &[String]) -> Option<&'a Field> {
    profile.fields.iter().filter(|field| !but.contains(&field.path) && field.skipped.is_none() && field.types.iter().any(|(kind, _)| *kind == "string") && describe::named(&field.path, describe::LABEL_WORDS)).max_by_key(|field| field.distinct)
}

fn end(side: &Side<'_>) -> End {
    // A key's label is a text of its collection named as one, the most varied; a code's, the text it determines.
    let label = side.field.labels.first().map(|label| label.field.clone()).or_else(|| side.key.then(|| display(side.profile, std::slice::from_ref(&side.field.path))).flatten().map(|field| field.path.clone()));
    End { collection: side.profile.collection.clone(), field: side.field.path.clone(), distinct: side.field.distinct, unique: side.field.filled > 0 && side.field.distinct == side.field.filled, label }
}

/// Words that tell how a value is written, not what it is (§3.2), and those of an imported collection's name.
const AFFIXES: &[&str] = &["id", "code", "cd", "ref", "reference", "num", "numero", "no", "nr", "fk", "key", "cle", "data", "import"];
/// Words for one kind of thing, the first standing for all.
const SYNONYMS: &[&[&str]] = &[&["libelle", "lib", "label", "name", "nom", "designation", "intitule"], &["client", "customer", "cli", "clt"], &["fournisseur", "supplier", "vendor", "fourn", "frs"], &["article", "produit", "product", "item", "sku", "art", "pdt"], &["societe", "company", "entite", "entity", "org", "organisation", "organization"], &["site", "magasin", "store", "agence", "branch", "depot"], &["salarie", "employee", "matricule", "collaborateur"], &["compte", "account", "cpt"], &["commande", "order", "cde"], &["facture", "invoice", "fac"], &["projet", "project"], &["famille", "family"], &["vente", "sale"]];

/// Whether two fields' names agree (§3.2): the same name, the words of one all in the other, or, for a field named only as a
/// code, in the name of its collection (`client` and `ventes_clients.code`); a word of letters may be a typo apart
/// (`car01` and `car05` are two).
fn agree(a: &Side<'_>, b: &Side<'_>) -> bool {
    let within = |x: &[String], y: &[String]| !x.is_empty() && x.iter().all(|word| y.iter().any(|other| word == other || word.chars().chain(other.chars()).all(char::is_alphabetic) && crate::search::near(word, other)));
    a.field.path == b.field.path || within(&a.words, &b.words) || within(&b.words, &a.words) || b.words.is_empty() && within(&a.words, &b.place) || a.words.is_empty() && within(&b.words, &a.place)
}

/// The words of a name that tell what it holds: accents folded, singular, without [`AFFIXES`] and single letters, a synonym
/// as the first of its [`SYNONYMS`].
fn core(name: &str) -> Vec<String> {
    describe::words(name).iter().map(|word| crate::search::normalize(word).replace(' ', "")).filter(|word| word.len() > 1 || word.chars().all(|c| c.is_ascii_digit()))
        .map(|word| match (word.strip_suffix("ies"), word.strip_suffix('s')) { (Some(stem), _) if stem.len() > 2 => format!("{stem}y"), (_, Some(single)) if single.len() > 2 && !single.ends_with('s') => single.to_owned(), _ => word })
        .filter(|word| !AFFIXES.contains(&word.as_str()))
        .map(|word| SYNONYMS.iter().find(|kind| kind.contains(&word.as_str())).map_or(word, |kind| kind[0].to_owned()))
        .collect()
}

/// The links as `place.links` answers them.
pub(crate) fn to_json(links: &Links) -> JsonValue {
    let end = |end: &End| { let mut out = json!({"collection": end.collection, "field": end.field, "distinct": end.distinct, "unique": end.unique}); if let Some(label) = &end.label { out["label"] = label.clone().into() } out };
    json!({
        "stale": links.stale,
        "failed": links.failed.iter().map(|(collection, error)| json!({"collection": collection, "error": error})).collect::<Vec<_>>(),
        "empty": links.empty,
        "links": links.links.iter().map(|link| {
            let mut out = json!({"id": link.id(), "from": end(&link.from), "to": end(&link.to),
                "kind": link.kind, "cardinality": link.cardinality, "declared": link.declared, "inclusion": link.inclusion, "rowsInclusion": link.rows, "targetUsed": link.used,
                "orphans": {"count": link.orphans, "rows": link.orphan_rows, "samples": link.samples, "sampleRows": link.sample_rows}, "named": link.named, "score": link.score});
            if let (Some(out), Some(JsonValue::Object(saved))) = (out.as_object_mut(), &link.saved) { out.extend(saved.clone()) }
            if let Some(transform) = link.transform { out["transform"] = transform.to_json(&link.from.field) }
            if let Some((field, values)) = &link.when { out["when"] = json!({"field": field, "values": values}) }
            if !link.keys.is_empty() { out["keys"] = link.keys.iter().map(|(from, to)| json!({"from": from, "to": to})).collect::<Vec<_>>().into() }
            out
        }).collect::<Vec<_>>(),
        "axes": links.axes.iter().map(|axis| {
            let mut out = json!({"collection": axis.collection, "field": axis.field, "via": axis.via, "declared": axis.declared});
            for (name, value) in [("label", &axis.label), ("derive", &axis.derive)] { if let Some(value) = value { out[name] = value.clone().into() } }
            out
        }).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemoryStorage;

    /// Sales of clients and articles, a client list and an article list, debts of the same clients with their names, and
    /// the traps: small domains (entities, years: conformed only whole and named alike), dense ranges of line numbers under
    /// other names, client codes of another system.
    fn engine() -> Engine {
        let engine = Engine::new(Arc::new(MemoryStorage::new()));
        let run = |text: String| drop(crate::view::execute(&engine, None, &text, false).unwrap());
        let client = |n: u64| format!("17010{:05}", n % 40);
        run(format!("on values [{}] | into sales", (0..400).map(|n| format!(r#"{{client: "{}", article: "A{:03}", entity: "Div {}", year: {}, line_no: {n}, amount: {}}}"#, client(n), n % 25, ["A", "B", "C"][n as usize % 3], 2020 + n % 5, n * 7 % 100)).collect::<Vec<_>>().join(", ")));
        run(format!("on values [{}] | into clients", (0..40).map(|n| format!(r#"{{code: "{}", name: "Client {n}", type: "T{}"}}"#, client(n), n % 4)).collect::<Vec<_>>().join(", ")));
        run(format!("on values [{}] | into articles", (0..25).map(|n| format!(r#"{{article: "A{n:03}", designation: "Article {n}", family: "F{}"}}"#, n % 5)).collect::<Vec<_>>().join(", ")));
        run(format!("on values [{}] | into debts", (0..120).map(|n| format!(r#"{{client: "{}", name: "Client {}", entity: "Div {}", row_id: {n}, due: {}}}"#, client(n * 3), n * 3 % 40, ["A", "B"][n as usize % 2], n * 13 % 97)).collect::<Vec<_>>().join(", ")));
        run(format!("on values [{}] | into families", (0..5).map(|n| format!(r#"{{code: "F{n}", label: "Family {n}", group: "G{}"}}"#, n % 2)).collect::<Vec<_>>().join(", ")));
        run(format!("on values [{}] | into other", (0..60).map(|n| format!(r#"{{client: "C{n:05}", year: {}, seq_no: {n}}}"#, 2020 + n % 5)).collect::<Vec<_>>().join(", ")));
        engine
    }
    fn names(links: &Links) -> Vec<String> { links.links.iter().map(|link| format!("{}.{}>{}.{} {}", link.from.collection, link.from.field, link.to.collection, link.to.field, link.cardinality)).collect() }

    #[test] fn names_agree_by_their_words_not_their_spelling() { assert_eq!(core("CodeClients"), ["client"]); assert_eq!(core("num_fac_société"), ["facture", "societe"]); assert_eq!(core("data_import_ventes_articles"), ["vente", "article"]); assert_eq!(core("tPeriode"), ["periode"]); assert_eq!(core("column_5"), ["column", "5"]); assert_eq!(core("lib_compte"), ["libelle", "compte"]); assert_eq!(core("families"), ["famille"]); }
    #[test] fn references_and_conformed_axes_come_from_the_values_with_their_labels_and_orphans() { let engine = engine(); let collections = ["sales", "clients", "articles", "debts", "other"].map(String::from); let all = links(&engine, None, &collections, &[], None, None, None); assert!(!all.stale && all.failed.is_empty()); let mut found = names(&all); found.sort(); assert_eq!(found, ["debts.client>clients.code N:1", "debts.name>clients.name N:1", "sales.article>articles.article N:1", "sales.client>clients.code N:1"]); /* Entities and years, a few values both hold, are axes in common, not links; two fields referencing one key are linked by it. */ assert!(all.links.iter().all(|link| !["entity", "year"].contains(&link.from.field.as_str()) && link.to.collection != "debts")); let link = &all.links.iter().find(|link| link.to.collection == "articles").unwrap(); assert_eq!((link.inclusion, link.rows, link.used, link.orphans, link.named, link.to.label.as_deref()), (1.0, 1.0, 1.0, 0, true, Some("designation"))); let apart = links(&engine, None, &collections, &[], Some(&["sales".into(), "debts".into()]), None, None); let shared = apart.links.iter().find(|link| link.to.collection == "debts").unwrap(); assert_eq!((shared.inclusion, shared.used, shared.kind, shared.to.label.as_deref()), (1.0, 1.0, "conformed", Some("name"))); let by_name = all.links.iter().find(|link| link.from.collection == "sales" && link.to.collection == "clients").unwrap(); assert!(by_name.named && by_name.to.unique); /* The links of one collection, or between two. */ assert_eq!(names(&links(&engine, None, &collections, &[], None, Some("articles"), None)), ["sales.article>articles.article N:1"]); assert_eq!(names(&links(&engine, None, &collections, &[], None, Some("debts"), Some("clients"))), ["debts.client>clients.code N:1", "debts.name>clients.name N:1"]); }
    #[test] fn orphans_lower_a_link_until_it_falls_under_the_names_threshold() { let engine = engine(); crate::view::execute(&engine, None, &format!("on values [{}] | into stock", (0..50).map(|n| format!(r#"{{article: "A{:03}"}}"#, n % 25 + if n % 25 < 10 { 100 } else { 0 })).collect::<Vec<_>>().join(", ")), false).unwrap(); let found = links(&engine, None, &["stock".into(), "articles".into()], &[], None, None, None); let link = &found.links[0]; assert_eq!((link.inclusion, link.orphans, link.samples.len()), (0.6, 10, 5)); assert!(link.samples.iter().all(|sample| sample.starts_with("A1"))); /* The same values under a name that does not agree need 90 %. */ crate::view::execute(&engine, None, "on stock | derive thing = article | select thing | into stock2", false).unwrap(); assert!(links(&engine, None, &["stock2".into(), "articles".into()], &[], None, None, None).links.is_empty()); }
    #[test] fn declared_links_come_first_whatever_their_values_and_leave_the_guesses_they_tell() { let engine = engine(); let schema = json!({"referentials": [{"name": "org", "collection": "org", "key": ["code"]}, {"name": "levels", "collection": "levels", "key": ["source", "code"]}], "collections": [{"name": "sales", "fields": [{"name": "entity", "dimension": "org"}, {"name": "article", "values": {"source": "articles", "code": "article", "label": "designation"}}, {"name": "client", "dimension": "levels"}]}, {"name": "articles", "fields": [{"name": "article", "values": {"source": "articles", "code": "article"}}]}]}); let declared = declared(&schema); assert_eq!(declared.iter().map(|link| format!("{}.{}>{}.{}", link.from.0, link.from.1, link.to.0, link.to.1)).collect::<Vec<_>>(), ["*.entity>org.code", "sales.entity>org.code", "sales.article>articles.article"]); let collections = ["sales", "clients", "articles", "debts", "other"].map(String::from); let all = links(&engine, None, &collections, &declared, None, None, None); assert_eq!(names(&all)[..3], ["sales.article>articles.article N:1", "debts.entity>org.code N:1", "sales.entity>org.code N:1"]); /* The Organisation holds no entity yet: every one is an orphan. */ let entity = &all.links[2]; assert!(entity.declared && entity.to.distinct == 0); assert_eq!((entity.inclusion, entity.orphans, entity.samples.len()), (0.0, 3, 3)); assert_eq!(entity.orphan_rows, entity.sample_rows.iter().sum::<u64>()); assert_eq!((all.links[0].inclusion, all.links[0].to.label.as_deref()), (1.0, Some("designation"))); /* Entities declared to one referential, an article declared to its list: no guess repeats them. */ let mut guessed = all.links.iter().filter(|link| !link.declared).map(|link| format!("{}.{}>{}.{}", link.from.collection, link.from.field, link.to.collection, link.to.field)).collect::<Vec<_>>(); guessed.sort(); assert_eq!(guessed, ["debts.client>clients.code", "debts.name>clients.name", "sales.client>clients.code"]); assert_eq!(to_json(&Links { links: vec![Link { inclusion: f64::NAN, ..entity.clone() }], axes: Vec::new(), stale: false, failed: Vec::new(), empty: Vec::new() })["links"][0]["inclusion"], JsonValue::Null); /* A collection of no row, as one of another name, is told. */ let asked = ["sales".to_owned(), "customers".to_owned()]; assert_eq!(links(&engine, None, &asked, &declared, Some(&asked), None, None).empty, ["customers"]); }
    #[test] fn integers_of_one_width_are_codes_and_others_may_be_whose_values_a_key_holds() { let engine = Engine::new(Arc::new(MemoryStorage::new())); let run = |text: String| drop(crate::view::execute(&engine, None, &text, false).unwrap()); run(format!("on values [{}] | into journal", (0..300).map(|n| format!("{{piece: {}, qty: {}, boxes: {}}}", 202_944 + n % 150, 1 + n % 9, n % 40 * 10)).collect::<Vec<_>>().join(", "))); run(format!("on values [{}] | into ventes", (0..800).map(|n| format!("{{facture: {}, line: {n}}}", 202_900 + n % 400)).collect::<Vec<_>>().join(", "))); let (profile, _) = describe::describe(&engine, None, "journal").unwrap(); let role = |path: &str| profile.fields.iter().find(|field| field.path == path).map(|field| (field.role, field.numbered)).unwrap(); assert_eq!([role("piece"), role("qty"), role("boxes")], [("axis", false), ("measure", false), ("measure", false)]); let found = links(&engine, None, &["journal".into(), "ventes".into()], &[], None, None, None).links; assert_eq!(found.iter().map(|link| format!("{} {} {}", link.id(), link.cardinality, link.used)).collect::<Vec<_>>(), ["ventes.facture>journal.piece N:N 1"]); /* Articles numbered 10 to 399, written with no width of their own: a stock's are found among them. */ run(format!("on values [{}] | into articles", (10..400).map(|n| format!(r#"{{agn: {n}, ordre: {}}}"#, n % 7)).collect::<Vec<_>>().join(", "))); run(format!("on values [{}] | into stocks", (0..3000).map(|n| format!(r#"{{agn_material: {}, stock_quantity: {}}}"#, 14 + n % 350, n % 40)).collect::<Vec<_>>().join(", "))); let found = links(&engine, None, &["articles".into(), "stocks".into()], &[], None, None, None).links; assert_eq!(found.iter().map(|link| format!("{} {} {}", link.id(), link.kind, link.cardinality)).collect::<Vec<_>>(), ["stocks.agn_material>articles.agn reference N:1"]); }
    #[test] #[ignore] fn scratch_links_of_dumped_files() { let engine = Engine::new(Arc::new(MemoryStorage::new())); let dir = std::env::var("LINKS_DIR").unwrap(); let mut names = Vec::new(); for entry in std::fs::read_dir(&dir).unwrap() { let path = entry.unwrap().path(); names.push(path.file_stem().unwrap().to_string_lossy().into_owned()); for line in std::fs::read_to_string(&path).unwrap().lines() { drop(crate::view::execute(&engine, None, line, false).unwrap()) } } let start = std::time::Instant::now(); let found = links(&engine, None, &names, &[], None, None, None); eprintln!("{:?}", start.elapsed()); for link in &found.links { eprintln!("{:60} {:10} {} incl {} rows {} used {} score {} {:?}", link.id(), link.kind, link.cardinality, link.inclusion, link.rows, link.used, link.score, link.when) } }
    #[test] fn a_key_of_two_fields_is_met_by_two_fields_of_another_collection_on_their_pairs() { let engine = Engine::new(Arc::new(MemoryStorage::new())); let run = |text: String| drop(crate::view::execute(&engine, None, &text, false).unwrap()); /* A code means a client or a supplier by its type; sales name both, a ledger holds codes of neither pair. */ run(format!("on values [{}] | into tiers", (0..60).map(|n| format!(r#"{{type: "{}", code: "T{:03}", name: "Tiers {n}"}}"#, ["C", "F"][n / 30], n % 30)).collect::<Vec<_>>().join(", "))); run(format!("on values [{}] | into sales", (0..300).map(|n| format!(r#"{{type: "{}", tiers: "T{:03}", amount: {n}}}"#, ["C", "F"][n % 2], n % 29)).collect::<Vec<_>>().join(", "))); run(format!("on values [{}] | into ledger", (0..200).map(|n| format!(r#"{{kind: "{}", account: "A{:03}"}}"#, ["C", "F"][n % 2], n % 40)).collect::<Vec<_>>().join(", "))); let (profile, _) = describe::describe(&engine, None, "tiers").unwrap(); assert_eq!(profile.keys.iter().map(|key| (key.fields.clone(), key.tuples.len())).collect::<Vec<_>>(), [(["code".to_owned(), "type".to_owned()], 60)]); assert_eq!(describe::to_json(&profile, false)["keys"], json!([{"fields": ["code", "type"], "distinct": 60}])); let all = links(&engine, None, &["tiers", "sales", "ledger"].map(String::from), &[], None, None, None); let composite = all.links.iter().filter(|link| !link.keys.is_empty()).collect::<Vec<_>>(); assert_eq!(composite.iter().map(|link| (link.id(), link.cardinality, link.inclusion, link.rows, link.from.distinct, link.to.label.as_deref())).collect::<Vec<_>>(), [("sales.tiers+type>tiers.code+type".to_owned(), "N:1", 1.0, 1.0, 58, Some("name"))]); let out = to_json(&all); let link = out["links"].as_array().unwrap().iter().find(|link| link.get("keys").is_some()).unwrap(); assert_eq!((&link["keys"], &link["to"]["unique"]), (&json!([{"from": "tiers", "to": "code"}, {"from": "type", "to": "type"}]), &json!(true))); /* Orphan pairs are told as such; no axis is reached through a key of two. */ run(r#"on values [{type: "F", tiers: "T999"}, {type: "X", tiers: "T001"}] | into sales"#.into()); let again = links(&engine, None, &["tiers", "sales"].map(String::from), &[], None, Some("sales"), None); let link = again.links.iter().find(|link| !link.keys.is_empty()).unwrap(); assert_eq!((link.orphans, link.samples.clone()), (2, vec!["T001 / X".to_owned(), "T999 / F".to_owned()])); assert!(again.axes.is_empty()); /* The join the Agent is told reads both keys. */ let joined = crate::view::execute(&engine, None, r#"on sales as s | where amount? == 31 | lookup tiers as t | where t.code == s.tiers and t.type == s.type | first | into t | end | derive name = get(at(t, 0), "name")"#, true).unwrap(); assert_eq!(joined[0]["name"], "Tiers 32"); }
    #[test] fn a_reference_to_a_key_is_qualified_by_the_small_axis_its_name_or_its_collection_gives_on_both_sides() { let engine = Engine::new(Arc::new(MemoryStorage::new())); let run = |text: String| drop(crate::view::execute(&engine, None, &text, false).unwrap()); /* Registry numbers by country, contracts by jurisdiction; a ledger's contract carries its country, its third party none of its own. */ let (country, registry) = (|n: usize| ["FR", "BE", "LU"][n % 3], |n: usize| 239_979_641 + n * 7919); run(format!("on values [{}] | into orgs", (0..120).map(|n| format!(r#"{{pays: "{}", registre: "{}", name: "Org {n}"}}"#, country(n), registry(n))).collect::<Vec<_>>().join(", "))); run(format!("on values [{}] | into contracts", (0..120).map(|n| format!(r#"{{juridiction: "{}", contrat: "CTR-{n:05}", registre_client: "{}", statut_contrat: "{}"}}"#, country(n), registry(n), ["Actif", "Suspendu"][n % 2])).collect::<Vec<_>>().join(", "))); run(format!("on values [{}] | into ledger", (0..400).map(|n| format!(r#"{{pays_contrat: "{}", contrat_ref: "CTR-{:05}", registre_tiers: "{}", amount: {n}}}"#, country(n % 120), n % 120, registry(n % 120))).collect::<Vec<_>>().join(", "))); let all = links(&engine, None, &["orgs", "contracts", "ledger"].map(String::from), &[], None, None, None); let ids = all.links.iter().map(Link::id).collect::<Vec<_>>(); for id in ["ledger.contrat_ref+pays_contrat>contracts.contrat+juridiction", "ledger.registre_tiers>orgs.registre"] { assert!(ids.contains(&id.to_owned()), "{id} in {ids:?}") } assert!(ids.iter().any(|id| id.contains("registre_client+juridiction") && id.contains("registre+pays")), "{ids:?}"); /* Reached through its code; a country that disagrees leaves the code alone. */ let reached = links(&engine, None, &["contracts", "ledger"].map(String::from), &[], None, Some("ledger"), None); assert!(reached.axes.iter().any(|axis| axis.field == "statut_contrat"), "{:?}", reached.axes); run(format!("on values [{}] | into sites", (0..120).map(|n| format!(r#"{{pays_contrat: "{}", contrat: "CTR-{n:05}"}}"#, country(n + 1))).collect::<Vec<_>>().join(", "))); let again = links(&engine, None, &["contracts", "sites"].map(String::from), &[], None, None, None); assert_eq!(again.links.iter().map(|link| (link.keys.len(), [link.from.field.as_str(), link.to.field.as_str()])).collect::<Vec<_>>(), [(0, ["contrat", "contrat"])]); }
    #[test] fn a_field_meets_another_through_its_code_before_a_separator_or_its_prefix_and_reaches_what_is_written_from_it() { let engine = engine(); let run = |text: String| drop(crate::view::execute(&engine, None, &text, false).unwrap()); /* Stocks name a site by its code then its name, a price list by its code; sales tell a client's type, the four first digits of its code. */ run(format!("on values [{}] | into stocks", (0..30).map(|n| format!(r#"{{site: "{} Site {n}", qty: {n}}}"#, 900 + n)).collect::<Vec<_>>().join(", "))); run(format!("on values [{}] | into prices", (0..90).map(|n| format!(r#"{{site: "{}", price: {n}}}"#, 900 + n % 30)).collect::<Vec<_>>().join(", "))); run(format!("on values [{}] | into orders", (0..300).map(|n| format!(r#"{{client: "{}{:06}", client_type: "{}"}}"#, 1701 + n % 3, n % 120, 1701 + n % 3)).collect::<Vec<_>>().join(", "))); run(format!("on values [{}] | into dues", (0..120).map(|n| format!(r#"{{client: "{}{:06}", due: {n}}}"#, 1701 + n % 3, n)).collect::<Vec<_>>().join(", "))); let collections = ["stocks", "prices", "orders", "dues"].map(String::from); let all = links(&engine, None, &collections, &[], None, None, None); let written = all.links.iter().filter(|link| link.transform.is_some()).map(|link| format!("{}.{}>{}.{} {:?}", link.from.collection, link.from.field, link.to.collection, link.to.field, link.transform.unwrap())).collect::<std::collections::BTreeSet<_>>(); /* A client's type, five values, is an axis both share, not a link. */ assert_eq!(written.into_iter().collect::<Vec<_>>(), ["stocks.site>prices.site Head(\" \")"]); let out = to_json(&all); let site = out["links"].as_array().unwrap().iter().find(|link| link["from"]["collection"] == "stocks").unwrap(); assert_eq!((&site["inclusion"], &site["transform"]["expression"]), (&json!(1.0), &json!(r#"if(site? != null, at(split(to_string(site?), " "), 0), null)"#))); /* Dues reach a client's type by writing it from their own client. */ let axes = links(&engine, None, &collections, &[], None, Some("dues"), None).axes; assert_eq!(axes.iter().map(|axis| (axis.field.as_str(), axis.derive.as_deref())).collect::<Vec<_>>(), [("client_type", Some("if(client? != null, substr(to_string(client?), 0, 4), null)"))]); }
    #[test] fn a_place_saves_its_relations_and_a_collection_reaches_axes_through_references() { let engine = engine(); let first = save(&engine, "p", ("debts", "name"), ("clients", "name"), Some("Nom"), "ada").unwrap(); let again = save(&engine, "p", ("debts", "name"), ("clients", "name"), None, "bob").unwrap(); assert_eq!((&again["linkId"], &again["label"], &again["createdBy"]), (&first["linkId"], &JsonValue::Null, &json!("ada"))); save(&engine, "q", ("sales", "client"), ("clients", "code"), None, "ada").unwrap(); assert_eq!(saved(&engine, "p").unwrap(), std::slice::from_ref(&again)); /* A saved relation is a declared link, with its id. */ let collections = ["sales", "clients", "articles", "debts", "other", "families"].map(String::from); let found = links(&engine, None, &collections, &declared(&json!({"links": saved(&engine, "p").unwrap()})), None, Some("debts"), Some("clients")); assert_eq!(names(&found), ["debts.name>clients.name N:1", "debts.client>clients.code N:1"]); assert!(found.links[0].declared && found.links[0].saved.as_ref().unwrap()["linkId"] == first["linkId"]); let out = to_json(&found); assert_eq!((&out["links"][0]["createdBy"], &out["links"][0]["label"], &out["links"][0]["to"].get("label")), (&json!("ada"), &JsonValue::Null, &None)); /* Saved between two fields that are no key, both ways: no guess repeats it. */ save(&engine, "p", ("debts", "client"), ("sales", "client"), Some("Clients"), "ada").unwrap(); let both = links(&engine, None, &collections, &declared(&json!({"links": saved(&engine, "p").unwrap()})), Some(&["sales".into(), "debts".into()]), None, None); assert_eq!(names(&both)[0], "debts.client>sales.client N:N"); assert!(!names(&both).contains(&"sales.client>debts.client N:N".to_owned())); assert_eq!(to_json(&both)["links"][0]["label"], "Clients"); /* Links between a set of collections: no key of clients there, the clients of sales and debts meet. */ assert_eq!(names(&links(&engine, None, &collections, &[], Some(&["sales".into(), "articles".into(), "debts".into()]), None, None)), ["sales.article>articles.article N:1", "sales.client>debts.client N:N"]); assert_eq!(names(&links(&engine, None, &collections, &[], Some(&["sales".into(), "articles".into()]), None, None)), ["sales.article>articles.article N:1"]); /* The axes sales reaches: an article's family, a client's type, then a family's group. */ let axes = links(&engine, None, &collections, &[], None, Some("sales"), None).axes; assert_eq!(axes.iter().map(|axis| format!("{}.{} {}", axis.collection, axis.field, axis.via.join(" "))).collect::<Vec<_>>(), ["articles.family sales.article>articles.article", "clients.type sales.client>clients.code", "families.group sales.article>articles.article articles.family>families.code"]); assert!(axes.iter().all(|axis| !axis.declared)); assert!(remove(&engine, "p", first.str_field("linkId").unwrap()).unwrap() && !remove(&engine, "p", "none").unwrap()); assert!(saved(&engine, "p").unwrap().len() == 1 && saved(&engine, "q").unwrap().len() == 1); }
}
