//! Pools and policies of the commercial mode (`OGD_ENROLLMENT_MODE=policy`, see POLICIES in `wip/README.md`).
//!
//! An identity enrolls with a token of a policy and takes that policy; a policy belongs to a pool,
//! the client company. Every limit is optional: a key left out means no limit, or allowed. This
//! module holds the admin operations and the checks the enrollment and device paths call.
#![cfg_attr(rustfmt, rustfmt_skip)]

use super::*;
use crate::storage::history::{HistoryBound, Retention};
use super::serve::{failed, reply, Handled, Stop};
use super::serve::{authorization_denied, permission_granted};
use crate::operation::{IdentityListInput, IdentityPolicySetInput, IdentityStateSetInput, PolicyCreateInput, PolicyIdInput, PolicyListInput, PolicyTokenCreateInput, PolicyTokenRevokeInput, PolicyUpdateInput, PoolAdminSetInput, PoolCreateInput, PoolIdInput, PoolInviteInput, PoolSettingsSetInput, PoolUpdateInput};

/// Enrollment tokens of a policy: `ogp_` and 64 hex digits (256 random bits), kept as their SHA-256.
const TOKEN_PREFIX: &str = "ogp_";

/// Allowed keys of each section, and the kind of their values.
/// `historyDays`: the days of history (`as of`, `history`) the Places of the pool read ([`history_floor`]);
/// `historyVersions`, instead: the last versions of each document they keep, the current one included (at least 1).
/// Of their files: `fileVersionDays`, the days a replaced version is kept, or `fileVersions`, the last versions of
/// each file, the current one included (at least 1); `trashDays`, the days an entry stays in the trash.
const POOL_LIMITS: &[&str] = &["users", "storage", "places", "historyDays", "historyVersions", "fileVersionDays", "fileVersions", "trashDays"];
/// A pool keeps the history of its data, and the versions of its files, either by days or by versions.
const EXCLUSIVE_LIMITS: [[&str; 2]; 2] = [["historyDays", "historyVersions"], ["fileVersionDays", "fileVersions"]];
/// Counts of at least 1.
const AT_LEAST_ONE: [&str; 3] = ["devices", "historyVersions", "fileVersions"];
const POLICY_LIMITS: &[&str] = &["users", "storage", "places"];
const PER_USER: &[&str] = &["devices", "storage", "places"];
const RIGHTS: &[&str] = &["createPlace", "publicSharing", "externalSharing"];
const APPS: &[&str] = &["included", "addons"];
/// An invitation of a pool admin (`pool.invite`) is valid this long.
const INVITATION_DAYS: u64 = 7;
const DAY_MS: u64 = 86_400_000;

#[derive(Clone, Copy)]
enum Kind { Count, Flag, Ids }

/// A section checked against its allowed keys: counts are non-negative integers, flags booleans,
/// ids arrays of non-empty strings. `devices` per user and `historyVersions` are at least 1 (enrollment adds a
/// device; a document or a file has its current version); the limits of a pair of [`EXCLUSIVE_LIMITS`] exclude each other.
/// A count past 2^32 comes as a float from a MessagePack client (msgpackr writes such integers as
/// float64): a whole float is taken as the integer it holds, and kept as one.
fn section(name: &str, value: &JsonValue, keys: &[&str], kind: Kind) -> Result<JsonValue, String> {
    let Some(object) = value.as_object() else { return Err(format!("{name} must be an object")) };
    let mut checked = object.clone();
    for (key, item) in object {
        if !keys.contains(&key.as_str()) { return Err(format!("{name}.{key} is not a known setting (expected one of: {})", keys.join(", "))); }
        let whole = item.as_u64().or_else(|| item.as_f64().filter(|float| float.fract() == 0.0 && (0.0..9_007_199_254_740_992.0).contains(float)).map(|float| float as u64));
        if let (Kind::Count, Some(whole)) = (kind, whole) {
            checked.insert(key.clone(), serde_json::json!(whole));
        }
        let valid = match kind {
            Kind::Count => whole.is_some_and(|count| !AT_LEAST_ONE.contains(&key.as_str()) || count >= 1),
            Kind::Flag => item.is_boolean(),
            Kind::Ids => item.as_array().is_some_and(|ids| ids.iter().all(|id| id.as_str().is_some_and(|id| !id.trim().is_empty()))),
        };
        if !valid {
            return Err(match kind {
                Kind::Count if AT_LEAST_ONE.contains(&key.as_str()) => format!("{name}.{key} must be an integer of at least 1"),
                Kind::Count => format!("{name}.{key} must be a non-negative integer"),
                Kind::Flag => format!("{name}.{key} must be true or false"),
                Kind::Ids => format!("{name}.{key} must be an array of App ids"),
            });
        }
    }
    if let Some([days, versions]) = EXCLUSIVE_LIMITS.iter().find(|pair| pair.iter().all(|key| object.contains_key(*key))) {
        return Err(format!("{name}.{days} and {name}.{versions} exclude each other: what is kept is counted either in days or in versions"));
    }
    Ok(JsonValue::Object(checked))
}

/// The sections of a policy given in a create or update request, checked.
fn policy_sections(id: RequestId, limits: Option<&JsonValue>, per_user: Option<&JsonValue>, rights: Option<&JsonValue>, apps: Option<&JsonValue>) -> Result<Vec<(&'static str, JsonValue)>, Stop> {
    let mut sections = Vec::new();
    for (field, value, keys, kind) in [("limits", limits, POLICY_LIMITS, Kind::Count), ("perUser", per_user, PER_USER, Kind::Count), ("rights", rights, RIGHTS, Kind::Flag), ("apps", apps, APPS, Kind::Ids)] {
        if let Some(value) = value {
            match section(field, value, keys, kind) {
                Ok(value) => sections.push((field, value)),
                Err(message) => reject!(id, "policy.invalid_setting", message),
            }
        }
    }
    Ok(sections)
}

fn label_of(id: RequestId, label: &str) -> Result<String, Stop> {
    let label = label.trim();
    if label.is_empty() || label.len() > 120 { reject!(id, "policy.invalid_label", "a label holds 1 to 120 bytes"); }
    Ok(label.to_owned())
}

fn active_pool(cx: Cx<'_>, pool_id: &str) -> Result<JsonValue, Stop> {
    match cx.first(quoted!("on _pools | where poolId == {} and state == \"active\" | limit 1", pool_id))? {
        Some(pool) => Ok(pool),
        None => reject!(cx.id, "pool.not_found", "no active pool has this poolId"),
    }
}

fn active_policy(cx: Cx<'_>, policy_id: &str) -> Result<JsonValue, Stop> {
    match cx.first(quoted!("on _policies | where policyId == {} and state == \"active\" | limit 1", policy_id))? {
        Some(policy) => Ok(policy),
        None => reject!(cx.id, "policy.not_found", "no active policy has this policyId"),
    }
}

fn count(cx: Cx<'_>, query: String) -> Result<u64, Stop> {
    Ok(cx.first(format!("{query} | count"))?.and_then(|row| row.u64_field("count")).unwrap_or(0))
}

/// Active identities of a policy.
fn policy_users(cx: Cx<'_>, policy_id: &str) -> Result<u64, Stop> {
    count(cx, quoted!("on _identities | where policyId? == {} and state == \"active\"", policy_id))
}

/// Active identities of every active policy of a pool.
fn pool_users(cx: Cx<'_>, pool_id: &str) -> Result<u64, Stop> {
    let mut total = 0u64;
    for policy in cx.documents(quoted!("on _policies | where poolId == {} and state == \"active\" | select policyId", pool_id))? {
        total = total.saturating_add(policy_users(cx, &policy.string_field("policyId"))?);
    }
    Ok(total)
}

/// Seats held by invitations not used yet (single-use tokens, active and not expired) of a policy, but `except`.
fn reserved(cx: Cx<'_>, policy_id: &str, except: Option<&str>) -> Result<u64, Stop> {
    let now = unix_time_millis();
    let tokens = cx.documents(quoted!("on _policy_tokens | where policyId == {} and state == \"active\" and singleUse? == true", policy_id))?;
    Ok(tokens.iter().filter(|token| token.u64_field("expiresAt").is_none_or(|expires| expires > now) && token.str_field("tokenId") != except).count() as u64)
}

/// The same for every active policy of a pool.
fn pool_reserved(cx: Cx<'_>, pool_id: &str, except: Option<&str>) -> Result<u64, Stop> {
    let mut total = 0u64;
    for policy in cx.documents(quoted!("on _policies | where poolId == {} and state == \"active\" | select policyId", pool_id))? {
        total = total.saturating_add(reserved(cx, &policy.string_field("policyId"), except)?);
    }
    Ok(total)
}

fn limit(document: &JsonValue, section: &str, key: &str) -> Option<u64> {
    document.get(section).and_then(|section| section.get(key)).and_then(JsonValue::as_u64)
}

// ---- Settings of the pool admins (`_pool_settings`): the shape of a pool or a policy, which only restricts it ----

/// `contract` (a pool or a policy) restricted by `settings` of the same shape: the smaller count, a right both
/// allow, the Apps both include. A setting never widens the contract.
fn restrict(contract: &JsonValue, settings: &JsonValue) -> JsonValue {
    let mut effective = contract.clone();
    for section in ["limits", "perUser"] {
        for (key, value) in settings[section].as_object().into_iter().flatten() {
            let Some(value) = value.as_u64() else { continue };
            effective[section][key] = limit(contract, section, key).map_or(value, |contract| contract.min(value)).into();
        }
    }
    for (key, value) in settings["rights"].as_object().into_iter().flatten() {
        if value.as_bool() == Some(false) { effective["rights"][key] = false.into(); }
    }
    let ids = |document: &JsonValue, key: &str| document["apps"][key].as_array().map(|list| list.iter().filter_map(JsonValue::as_str).map(str::to_owned).collect::<Vec<_>>());
    for key in APPS {
        let Some(kept) = ids(settings, key) else { continue };
        // Without a selection in the contract (the whole store), included Apps are the settings' own; add-ons need one.
        let allowed = match ids(contract, key) { Some(contract) => kept.into_iter().filter(|app| contract.contains(app)).collect(), None if *key == "included" => kept, None => continue };
        effective["apps"][*key] = allowed.into();
    }
    effective
}

/// The settings of a pool (`policy_id` `None`) or of one of its policies: `{}` when none.
fn pool_settings(cx: Cx<'_>, pool_id: &str, policy_id: Option<&str>) -> Result<JsonValue, Stop> {
    let target = policy_id.map_or_else(|| "policyId? == null".to_owned(), |policy_id| format!("policyId == {}", query_string(policy_id)));
    Ok(cx.first(format!("on _pool_settings | where poolId == {} and {target} | limit 1", query_string(pool_id)))?.map_or_else(|| serde_json::json!({}), |row| row["values"].clone()))
}

/// A pool or a policy as it applies: restricted by its settings. A settings read that fails leaves the contract.
pub(super) fn restricted(engine: &Engine, document: JsonValue) -> JsonValue {
    let (pool_id, policy_id) = match document.str_field("policyId") {
        Some(policy_id) => (document.string_field("poolId"), Some(policy_id.to_owned())),
        None => (document.string_field("poolId"), None),
    };
    match pool_settings(Cx::node(engine), &pool_id, policy_id.as_deref()) {
        Ok(settings) if settings.as_object().is_some_and(|settings| !settings.is_empty()) => restrict(&document, &settings),
        _ => document,
    }
}

/// Refuses settings that would widen `contract`: a count above it, a right it refuses, an App it does not offer.
fn within(id: RequestId, contract: &JsonValue, settings: &JsonValue) -> Result<(), Stop> {
    let effective = restrict(contract, settings);
    // A contract that counts in days is not narrowed by versions, nor the other way.
    for (kept, other) in EXCLUSIVE_LIMITS.iter().flat_map(|[days, versions]| [(*days, *versions), (*versions, *days)]) {
        if limit(contract, "limits", kept).is_some() && settings["limits"].get(other).is_some() { reject!(id, "pool.settings_beyond_contract", format!("limits.{other}: the subscription counts it by {kept}")); }
    }
    for section in ["limits", "perUser"] {
        for (key, value) in settings[section].as_object().into_iter().flatten() {
            if limit(&effective, section, key) != value.as_u64() { reject!(id, "pool.settings_beyond_contract", format!("{section}.{key} is above what the subscription allows ({})", limit(contract, section, key).unwrap_or_default())); }
        }
    }
    for (key, value) in settings["rights"].as_object().into_iter().flatten() {
        if value.as_bool() == Some(true) && !right(contract, key) { reject!(id, "pool.settings_beyond_contract", format!("rights.{key} is not allowed by the subscription")); }
    }
    for key in APPS {
        if settings["apps"][*key].as_array().is_some_and(|kept| Some(kept.len()) != effective["apps"][*key].as_array().map(Vec::len)) {
            reject!(id, "pool.settings_beyond_contract", format!("apps.{key} names an App the subscription does not offer"));
        }
    }
    Ok(())
}

// ---- Pool admins (`_pool_admins`) ----

/// Who runs a delegated admin operation: the platform (the operation's permission) or the admins of some pools,
/// inside them only.
enum Scope { Platform, Pools(Vec<String>) }

impl Scope {
    fn allows(&self, pool_id: &str) -> bool { match self { Self::Platform => true, Self::Pools(pools) => pools.iter().any(|pool| pool == pool_id) } }
    fn require(&self, id: RequestId, pool_id: &str) -> Result<(), Stop> {
        if self.allows(pool_id) { Ok(()) } else { reject!(id, "pool.admin_required", "only an admin of this pool may do this") }
    }
}

fn scope(settings: &ConnectionSettings, cx: Cx<'_>, principal: &Principal, action: AuthorizationAction, resource: &str) -> Result<Scope, Stop> {
    if permission_granted(settings, cx.engine, principal, action, resource) { return Ok(Scope::Platform); }
    let pools = match principal_identity_id(principal) { Some(identity_id) => admin_pools(cx, identity_id)?, None => Vec::new() };
    if pools.is_empty() { return Err(authorization_denied(cx.id, principal, action, resource).into()); }
    Ok(Scope::Pools(pools))
}

/// The active pools `identity_id` administers.
fn admin_pools(cx: Cx<'_>, identity_id: &str) -> Result<Vec<String>, Stop> {
    let mut pools = Vec::new();
    for row in cx.documents(quoted!("on _pool_admins | where identityId == {}", identity_id))? {
        let pool_id = row.string_field("poolId");
        if count(cx, quoted!("on _pools | where poolId == {} and state == \"active\"", &pool_id))? > 0 { pools.push(pool_id); }
    }
    Ok(pools)
}

/// The admins of a pool.
fn pool_admins(cx: Cx<'_>, pool_id: &str) -> Result<Vec<String>, Stop> {
    Ok(cx.documents(quoted!("on _pool_admins | where poolId == {} | sort createdAt", pool_id))?.iter().map(|row| row.string_field("identityId")).collect())
}

/// The pool an identity belongs to, through its policy; `None` without a policy.
fn identity_pool(cx: Cx<'_>, identity: &JsonValue) -> Result<Option<String>, Stop> {
    let policy_id = identity.string_field("policyId");
    if policy_id.is_empty() { return Ok(None); }
    Ok(cx.first(quoted!("on _policies | where policyId == {} | limit 1", &policy_id))?.map(|policy| policy.string_field("poolId")))
}

/// What the pool admins are told of (invitations, admins, settings): the events, at their simplest.
fn tell_admins(cx: Cx<'_>, pool_id: &str, event: &str, payload: JsonValue) {
    if let Ok(admins) = pool_admins(cx, pool_id) { publish_durable_event(cx.engine, Audience::identities(admins), event, payload); }
}

fn invitation_mail(to: &str, pool: &str, link: &str, expires_at: u64, language: Option<&str>) -> MailSendInput {
    let french = language.is_some_and(|language| language.to_ascii_lowercase().starts_with("fr"));
    let (year, month, day) = crate::query::dates::civil_from_days(i64::try_from(expires_at / DAY_MS).unwrap_or_default());
    let day = if french { format!("{day:02}/{month:02}/{year}") } else { format!("{year}-{month:02}-{day:02}") };
    let (subject, text) = if french {
        (format!("Invitation à rejoindre {pool}"), format!("Bonjour,\n\nVous êtes invité à rejoindre {pool}. Créez votre compte en ouvrant ce lien :\n\n{link}\n\nCe lien sert une seule fois et expire le {day}. Si vous ne vous attendiez pas à cette invitation, ignorez ce message.\n"))
    } else {
        (format!("Invitation to join {pool}"), format!("Hello,\n\nYou are invited to join {pool}. Create your account by opening this link:\n\n{link}\n\nThe link works once and expires on {day}. If you did not expect this invitation, ignore this message.\n"))
    };
    MailSendInput { to: vec![to.to_owned()], subject, text, ..MailSendInput::default() }
}

/// Whether one more identity fits in `policy` and its pool, under the settings of the pool's admins. `already`
/// is an identity already counted in the policy (moving it again takes no seat). Invitations not used yet hold
/// their seat, but `token`, the one being used.
fn check_seat(cx: Cx<'_>, policy: &JsonValue, already: bool, token: Option<&str>) -> Result<(), Stop> {
    if already { return Ok(()); }
    let policy = restricted(cx.engine, policy.clone());
    let policy_id = policy.string_field("policyId");
    if let Some(max) = limit(&policy, "limits", "users") {
        let users = policy_users(cx, &policy_id)?.saturating_add(reserved(cx, &policy_id, token)?);
        if users >= max { reject!(cx.id, "policy.users_limit", format!("the policy {:?} holds {users} users and invitations, its limit is {max}", policy.string_field("label"))); }
    }
    let pool = restricted(cx.engine, active_pool(cx, &policy.string_field("poolId"))?);
    if let Some(max) = limit(&pool, "limits", "users") {
        let pool_id = pool.string_field("poolId");
        let users = pool_users(cx, &pool_id)?.saturating_add(pool_reserved(cx, &pool_id, token)?);
        if users >= max { reject!(cx.id, "pool.users_limit", format!("the pool {:?} holds {users} users and invitations, its limit is {max}", pool.string_field("label"))); }
    }
    Ok(())
}

fn token_hash(token: &str) -> String {
    crate::helpers::hex(&sha2::Sha256::digest(token.as_bytes()))
}

fn new_token() -> Result<String, String> {
    let mut random = [0u8; 32];
    getrandom::fill(&mut random).map_err(|error| error.to_string())?;
    Ok(format!("{TOKEN_PREFIX}{}", crate::helpers::hex(&random)))
}

/// A new token of `policy_id` and its record (to insert): `single_use` until its first enrollment, `days` valid.
fn new_token_record(id: RequestId, policy_id: &str, name: Option<String>, single_use: bool, days: Option<u64>) -> Result<(String, JsonValue), Stop> {
    let name = name.map(|name| name.trim().to_owned()).unwrap_or_default();
    if name.len() > 80 { reject!(id, "policy.invalid_name", "a token name holds at most 80 bytes"); }
    let token = new_token().map_err(failed(id, "policy.token_failed"))?;
    let now = unix_time_millis();
    let mut record = serde_json::json!({
        "tokenId": UuidV7Generator::new().next_id().to_string(), "policyId": policy_id, "name": name,
        "tokenHash": token_hash(&token), "tokenHint": &token[..TOKEN_PREFIX.len() + 6], "state": "active", "createdAt": now,
    });
    if single_use { record["singleUse"] = true.into(); }
    if let Some(days) = days.filter(|days| *days > 0) { record["expiresAt"] = now.saturating_add(days.min(365).saturating_mul(DAY_MS)).into(); }
    Ok((token, record))
}

/// `text` for a URL query: unreserved bytes kept, the others as `%XX`.
/// The link of an invitation; with an address, it carries it as the login, in the mail as in the reply to the admin
/// (who may share the link by hand).
fn invitation_link(base: &str, token: &str, email: Option<&str>) -> String {
    match email {
        Some(email) => format!("{base}/join/{token}?login={}", query_component(email)),
        None => format!("{base}/join/{token}"),
    }
}

fn query_component(text: &str) -> String {
    text.bytes().map(|byte| if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) { char::from(byte).to_string() } else { format!("%{byte:02X}") }).collect()
}

/// Whether `identity_id` is the last active admin of the pool.
fn last_admin(cx: Cx<'_>, pool_id: &str, identity_id: &str) -> Result<bool, Stop> {
    let admins = pool_admins(cx, pool_id)?;
    if !admins.iter().any(|admin| admin == identity_id) { return Ok(false); }
    for other in admins.iter().filter(|admin| *admin != identity_id) {
        if count(cx, quoted!("on _identities | where identityId == {} and state == \"active\"", other))? > 0 { return Ok(false); }
    }
    Ok(true)
}

/// Takes away the Places shared with a deactivated identity (its `place.access` entries).
fn remove_place_access(cx: Cx<'_>, identity_id: &str) -> Result<(), Stop> {
    for sharing in cx.documents(quoted!("on _sharings | where target == {} | select sharingId", identity_id))? {
        let sharing_id = sharing.string_field("sharingId");
        let Some(place_id) = sharing_id.strip_prefix("place-access:").and_then(|rest| rest.strip_suffix(&format!(":{identity_id}"))) else { continue };
        let audience = place_audience(cx, place_id).ok();
        cx.documents(quoted!("on _sharings | where sharingId == {} | delete", &sharing_id))?;
        if let Some(audience) = audience { publish_durable_event(cx.engine, audience, "place.access.removed", serde_json::json!({"placeId": place_id, "identityId": identity_id})); }
    }
    Ok(())
}

/// A token as an admin sees it: never the token nor its hash.
fn token_json(record: &JsonValue) -> JsonValue {
    let mut token = serde_json::Map::new();
    for field in ["tokenId", "policyId", "name", "tokenHint", "state", "createdAt", "revokedAt", "singleUse", "expiresAt", "admin", "email", "invitedBy", "usedBy", "usedAt"] {
        if let Some(value) = record.get(field) { token.insert(field.to_owned(), value.clone()); }
    }
    JsonValue::Object(token)
}

// ---- Checks called by the enrollment and device paths ----

/// The policy an enrollment token belongs to and the token's id, once the token (not expired), its policy and its
/// pool are active and a seat is free. Refusals do not tell an unknown token from a revoked or used one.
pub(super) fn enrollment_policy(cx: Cx<'_>, token: &str) -> Result<(String, String), Stop> {
    if !token.starts_with(TOKEN_PREFIX) || token.len() > 200 { reject!(cx.id, "auth.enrollment_denied", "identity enrollment is not allowed"); }
    let Some(record) = cx.first(quoted!("on _policy_tokens | where tokenHash == {} and state == \"active\" | limit 1", &token_hash(token)))? else {
        reject!(cx.id, "auth.enrollment_denied", "identity enrollment is not allowed");
    };
    if record.u64_field("expiresAt").is_some_and(|expires| expires <= unix_time_millis()) { reject!(cx.id, "auth.enrollment_denied", "identity enrollment is not allowed"); }
    let (policy_id, token_id) = (record.string_field("policyId"), record.string_field("tokenId"));
    let Some(policy) = cx.first(quoted!("on _policies | where policyId == {} and state == \"active\" | limit 1", &policy_id))? else {
        reject!(cx.id, "auth.enrollment_denied", "identity enrollment is not allowed");
    };
    check_seat(cx, &policy, false, Some(&token_id))?;
    Ok((policy_id, token_id))
}

/// Checked again when the enrollment completes: another enrollment may have taken the last seat.
pub(super) fn enrollment_seat(cx: Cx<'_>, policy_id: &str, token_id: &str) -> Result<(), Stop> {
    let policy = active_policy(cx, policy_id)?;
    check_seat(cx, &policy, false, Some(token_id))
}

/// Takes a single-use token for `identity_id`: the `set` only matches while it is active, so of two enrollments
/// with it, the second finds nothing and is refused. A token of several uses is left as it is.
pub(super) fn take_token(cx: Cx<'_>, token_id: &str, identity_id: &str) -> Result<(), Stop> {
    let single = cx.first(quoted!("on _policy_tokens | where tokenId == {} | limit 1", token_id))?.is_some_and(|token| token.bool_field("singleUse") == Some(true));
    if !single { return Ok(()); }
    let taken = cx.documents(format!("on _policy_tokens | where tokenId == {} and state == \"active\" | set state = \"used\", usedBy = {}, usedAt = {}", query_string(token_id), query_string(identity_id), unix_time_millis()))?;
    if taken.is_empty() { reject!(cx.id, "auth.enrollment_denied", "identity enrollment is not allowed"); }
    Ok(())
}

/// An enrollment that failed after [`take_token`] gives its token back.
pub(super) fn give_token_back(cx: Cx<'_>, token_id: &str) {
    let _ = cx.run(quoted!("on _policy_tokens | where tokenId == {} and state == \"used\" | set state = \"active\", usedBy = null, usedAt = null", token_id));
}

/// After an enrollment: a token marked `admin` (the subscriber's, from the billing) makes the identity an admin of
/// the pool of its policy.
pub(super) fn token_admin(cx: Cx<'_>, token_id: &str, identity_id: &str, now: u64) -> Result<(), Stop> {
    let Some(token) = cx.first(quoted!("on _policy_tokens | where tokenId == {} | limit 1", token_id))? else { return Ok(()) };
    if token.bool_field("admin") != Some(true) { return Ok(()); }
    let pool_id = active_policy(cx, &token.string_field("policyId"))?.string_field("poolId");
    cx.run(insert_query("_pool_admins", serde_json::json!({"poolId": pool_id, "identityId": identity_id, "createdAt": now})))?;
    Ok(())
}

/// Whether `identity_id` may hold one more active device under its policy (`perUser.devices`).
/// An identity without a policy (the platform admin, an open-mode identity) has no limit.
pub(super) fn check_new_device(cx: Cx<'_>, identity_id: &str) -> Result<(), Stop> {
    let identity = cx.first(quoted!("on _identities | where identityId == {} | limit 1", identity_id))?;
    let Some(policy_id) = identity.as_ref().and_then(|identity| identity.str_field("policyId")).filter(|policy_id| !policy_id.is_empty()) else { return Ok(()) };
    let Some(policy) = cx.first(quoted!("on _policies | where policyId == {} | limit 1", policy_id))? else { return Ok(()) };
    let Some(max) = limit(&restricted(cx.engine, policy), "perUser", "devices") else { return Ok(()) };
    let devices = count(cx, quoted!("on _devices | where identityId == {} and state == \"active\"", identity_id))?;
    if devices >= max { reject!(cx.id, "policy.devices_limit", format!("{devices} active devices, the limit of the policy is {max}: revoke one first")); }
    Ok(())
}

/// Refuses to sign in an identity an admin deactivated (`identity.state.set`). Only the explicit
/// `inactive` state is refused: older records without a state stay usable.
pub(super) fn require_identity_not_inactive(cx: Cx<'_>, identity_id: &str) -> Result<(), Stop> {
    let inactive = cx.first(quoted!("on _identities | where identityId == {} and state? == \"inactive\" | limit 1", identity_id))?;
    if inactive.is_some() { reject!(cx.id, "auth.identity_inactive", "this identity has been deactivated"); }
    Ok(())
}

/// The active policy of an identity and its pool; `None` without a policy (the platform admin, an
/// open-mode identity), which no limit or right applies to.
fn policy_chain(cx: Cx<'_>, identity_id: &str) -> Result<Option<(JsonValue, Option<JsonValue>)>, Stop> {
    let identity = cx.first(quoted!("on _identities | where identityId == {} | limit 1", identity_id))?;
    let Some(policy_id) = identity.as_ref().map(|identity| identity.string_field("policyId")).filter(|policy_id| !policy_id.is_empty()) else { return Ok(None) };
    let Some(policy) = cx.first(quoted!("on _policies | where policyId == {} and state == \"active\" | limit 1", &policy_id))? else { return Ok(None) };
    let pool = cx.first(quoted!("on _pools | where poolId == {} and state == \"active\" | limit 1", &policy.string_field("poolId")))?;
    Ok(Some((restricted(cx.engine, policy), pool.map(|pool| restricted(cx.engine, pool)))))
}

/// How the pool of an Owner keeps the history of its Places: `historyDays` (0: nothing; `i64::MAX`, its bytes
/// leave the disk) or `historyVersions`; `None` without either.
fn retention(pool: &JsonValue) -> Option<Retention> {
    let since = |days: u64| if days == 0 { i64::MAX } else { crate::helpers::now_millis().saturating_sub(i64::try_from(days).unwrap_or(i64::MAX).saturating_mul(86_400_000)) };
    limit(pool, "limits", "historyDays").map(|days| Retention::Since(since(days))).or_else(|| limit(pool, "limits", "historyVersions").map(Retention::Versions))
}

/// The past a query of `place_id` reads (`as of`, `history`), from the pool of its Owner: from a time with
/// `historyDays`, from the first state the purge left whole with `historyVersions` ([`HISTORY_FLOORS`]); `None`
/// without a pool, without a limit, or before a purge removed anything. `historyDays: 0` refuses the query.
pub(super) fn history_floor(cx: Cx<'_>, place_id: &str) -> Result<Option<HistoryBound>, Stop> {
    let Some(place) = cx.first(quoted!("on _places | where placeId == {} and state == \"active\" | limit 1", place_id))? else { return Ok(None) };
    let Some((_, Some(pool))) = policy_chain(cx, &place.string_field("ownerIdentityId"))? else { return Ok(None) };
    match retention(&pool) {
        Some(Retention::Since(i64::MAX)) => reject!(cx.id, "pool.history_limit", format!("the pool {:?} keeps no history: `as of` and `history` are not available", pool.string_field("label"))),
        Some(Retention::Since(floor)) => Ok(Some(HistoryBound::Since(floor))),
        Some(Retention::Versions(_)) => Ok(cx.first(quoted!("on _history_floors | where placeId == {} | limit 1", place_id))?.and_then(|floor| floor.u64_field("generation")).map(HistoryBound::From)),
        None => Ok(None),
    }
}

/// Per Place, the generation from which its past is whole, once a purge removed some of it (`HistoryPurge::floors`).
const HISTORY_FLOORS: &str = "_history_floors";

/// Keeps what a purge tells of each Place: the generation from which its past is whole only moves forward.
pub(super) fn record_history_floors(cx: Cx<'_>, floors: &std::collections::HashMap<String, u64>) -> Result<(), Stop> {
    for (place_id, generation) in floors {
        let kept = cx.first(quoted!("on _history_floors | where placeId == {} | limit 1", place_id))?.and_then(|floor| floor.u64_field("generation"));
        if kept.is_some_and(|kept| kept >= *generation) { continue; }
        cx.documents(quoted!("on _history_floors | where placeId == {} | delete", place_id))?;
        cx.documents(insert_query(HISTORY_FLOORS, serde_json::json!({"placeId": place_id, "generation": generation, "at": unix_time_millis()})))?;
    }
    Ok(())
}

/// For the purges: the Places of the pools `rule` gives something for (deleted Places included, they go the same
/// way), each with it. A Place of no such pool keeps everything.
fn pool_places<T: Copy>(cx: Cx<'_>, rule: impl Fn(&JsonValue) -> Option<T>) -> Result<std::collections::HashMap<String, T>, Stop> {
    let mut places = std::collections::HashMap::new();
    for pool in cx.documents("on _pools | where state? == \"active\"")? {
        let pool = restricted(cx.engine, pool);
        let Some(kept) = rule(&pool) else { continue };
        for policy in cx.documents(quoted!("on _policies | where poolId? == {} | select policyId", &pool.string_field("poolId")))? {
            for identity in cx.documents(quoted!("on _identities | where policyId? == {} | select identityId", &policy.string_field("policyId")))? {
                for place in cx.documents(quoted!("on _places | where ownerIdentityId? == {} | select placeId", &identity.string_field("identityId")))? {
                    places.insert(place.string_field("placeId"), kept);
                }
            }
        }
    }
    Ok(places)
}

/// For the purge of the history: the Places of the pools bound by `historyDays` or `historyVersions`, each with how
/// its past is kept.
pub(super) fn history_floors(cx: Cx<'_>) -> Result<std::collections::HashMap<String, Retention>, Stop> {
    pool_places(cx, retention)
}

/// What the pool of a Place keeps of its files: the replaced versions (`fileVersionDays`: since a time; `fileVersions`:
/// the last of each file, the current one included) and the trash (`trashDays`: the entries trashed since a time).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FileRetention { pub versions: Option<Retention>, pub trash_since: Option<i64> }

/// For the purge of the files: the Places of the pools bound by `fileVersionDays`, `fileVersions` or `trashDays`.
pub(super) fn file_retentions(cx: Cx<'_>) -> Result<std::collections::HashMap<String, FileRetention>, Stop> {
    let since = |days: u64| crate::helpers::now_millis().saturating_sub(i64::try_from(days).unwrap_or(i64::MAX).saturating_mul(86_400_000));
    pool_places(cx, |pool| {
        let versions = limit(pool, "limits", "fileVersionDays").map(|days| Retention::Since(since(days))).or_else(|| limit(pool, "limits", "fileVersions").map(Retention::Versions));
        let trash_since = limit(pool, "limits", "trashDays").map(since);
        (versions.is_some() || trash_since.is_some()).then_some(FileRetention { versions, trash_since })
    })
}

/// A right of the policy: absent means allowed.
fn right(policy: &JsonValue, key: &str) -> bool { policy.get("rights").and_then(|rights| rights.get(key)).and_then(JsonValue::as_bool).unwrap_or(true) }

/// Active Places owned by the identities of a policy (every state: a deactivated user's Places stay).
fn policy_places(cx: Cx<'_>, policy_id: &str) -> Result<u64, Stop> {
    let mut total = 0u64;
    for identity in cx.documents(quoted!("on _identities | where policyId? == {} | select identityId", policy_id))? {
        total = total.saturating_add(count(cx, quoted!("on _places | where ownerIdentityId == {} and state == \"active\"", &identity.string_field("identityId")))?);
    }
    Ok(total)
}

/// `place.create` under the creator's policy: the `createPlace` and `publicSharing` rights, then the
/// Place limits per user, of the policy and of its pool.
pub(super) fn check_place_create(cx: Cx<'_>, identity_id: &str, public: bool) -> Result<(), Stop> {
    let Some((policy, pool)) = policy_chain(cx, identity_id)? else { return Ok(()) };
    if !right(&policy, "createPlace") { reject!(cx.id, "policy.create_place_denied", format!("the policy {:?} does not allow creating Places", policy.string_field("label"))); }
    if public && !right(&policy, "publicSharing") { reject!(cx.id, "policy.public_sharing_denied", format!("the policy {:?} does not allow public Places", policy.string_field("label"))); }
    if let Some(max) = limit(&policy, "perUser", "places") {
        let places = count(cx, quoted!("on _places | where ownerIdentityId == {} and state == \"active\"", identity_id))?;
        if places >= max { reject!(cx.id, "policy.user_places_limit", format!("{places} Places, the limit per user of the policy is {max}: delete one first")); }
    }
    if let Some(max) = limit(&policy, "limits", "places") {
        let places = policy_places(cx, &policy.string_field("policyId"))?;
        if places >= max { reject!(cx.id, "policy.places_limit", format!("the policy {:?} holds {places} Places, its limit is {max}", policy.string_field("label"))); }
    }
    if let Some(pool) = pool.as_ref() {
        if let Some(max) = limit(pool, "limits", "places") {
            let mut places = 0u64;
            for other in cx.documents(quoted!("on _policies | where poolId == {} and state == \"active\" | select policyId", &pool.string_field("poolId")))? {
                places = places.saturating_add(policy_places(cx, &other.string_field("policyId"))?);
            }
            if places >= max { reject!(cx.id, "pool.places_limit", format!("the pool {:?} holds {places} Places, its limit is {max}", pool.string_field("label"))); }
        }
    }
    Ok(())
}

/// Opening a Place to the public, under its Owner's policy (`publicSharing`).
pub(super) fn check_public_sharing(cx: Cx<'_>, owner_identity_id: &str) -> Result<(), Stop> {
    let Some((policy, _)) = policy_chain(cx, owner_identity_id)? else { return Ok(()) };
    if !right(&policy, "publicSharing") { reject!(cx.id, "policy.public_sharing_denied", format!("the policy {:?} does not allow public Places", policy.string_field("label"))); }
    Ok(())
}

/// Sharing with `target_identity_id`, under the owner's policy (`externalSharing`): a target outside
/// the owner's pool (another pool, or no policy) is external.
pub(super) fn check_external_sharing(cx: Cx<'_>, owner_identity_id: &str, target_identity_id: &str) -> Result<(), Stop> {
    let Some((policy, _)) = policy_chain(cx, owner_identity_id)? else { return Ok(()) };
    if right(&policy, "externalSharing") { return Ok(()); }
    let pool_id = policy.string_field("poolId");
    let target_pool = policy_chain(cx, target_identity_id)?.map(|(policy, _)| policy.string_field("poolId"));
    if target_pool.as_deref() != Some(pool_id.as_str()) { reject!(cx.id, "policy.external_sharing_denied", format!("the policy {:?} allows sharing only inside its pool", policy.string_field("label"))); }
    Ok(())
}

// ---- Apps (step 4): what a policy offers, checked at installation and on writes ----

/// A platform App: built in and without a Store card (Query, Ask, Files, Builder…). Always
/// available, whatever the policy. The built-in Apps with a card (Finance and its reports,
/// Organisation, games) are offered like the published ones.
pub(super) fn app_is_platform(app: &JsonValue) -> bool {
    app.str_field("createdBy") == Some("system") && !app["definition"]["store"].is_object()
}

crate::helpers::named! {
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Availability { Included => "included", Addon => "addon", Hidden => "hidden" }
}

/// The Apps a policy offers, when it restricts them (`apps.included` or `apps.addons` given).
#[derive(Debug)]
pub(super) struct AppOffer { label: String, included: std::collections::BTreeSet<String>, addons: std::collections::BTreeSet<String> }

impl AppOffer {
    /// Platform Apps and private Apps (their creator's own work) are always included.
    pub(super) fn of(&self, app: &JsonValue) -> Availability {
        if app_is_platform(app) || !app_is_public(app) { return Availability::Included; }
        let app_id = app.str_field("appId").unwrap_or_default();
        if self.included.contains(app_id) { Availability::Included } else if self.addons.contains(app_id) { Availability::Addon } else { Availability::Hidden }
    }

    /// Whether the policy includes `app_id` by name (not only as a platform or private App).
    pub(super) fn includes(&self, app_id: &str) -> bool { self.included.contains(app_id) }

    fn from_policy(policy: &JsonValue) -> Option<Self> {
        let apps = policy.get("apps").filter(|apps| apps.is_object())?;
        let ids = |key: &str| apps.get(key).and_then(JsonValue::as_array).map(|list| list.iter().filter_map(JsonValue::as_str).map(str::to_owned).collect::<std::collections::BTreeSet<_>>());
        let (included, addons) = (ids("included"), ids("addons"));
        if included.is_none() && addons.is_none() { return None; }
        Some(Self { label: policy.string_field("label"), included: included.unwrap_or_default(), addons: addons.unwrap_or_default() })
    }
}

/// The App offer of an identity's policy; `None` when nothing restricts its Apps (no policy, or a
/// policy without an `apps` selection: the whole store).
pub(super) fn app_offer(cx: Cx<'_>, identity_id: &str) -> Result<Option<AppOffer>, Stop> {
    Ok(policy_chain(cx, identity_id)?.and_then(|(policy, _)| AppOffer::from_policy(&policy)))
}

/// The Apps an App requires (`definition.requires.apps`), installed with it.
fn required_apps(app: &JsonValue) -> Vec<String> {
    app["definition"]["requires"]["apps"].as_array()
        .map(|list| list.iter().filter_map(JsonValue::as_str).filter(|id| !id.is_empty()).map(str::to_owned).collect()).unwrap_or_default()
}

fn app_name(app: &JsonValue) -> String {
    app.str_field("name").or_else(|| app.str_field("appId")).unwrap_or_default().to_owned()
}

/// `app.instance.create` under the Place Owner's policy (the Owner alone installs): the App is
/// included, and so is every App it requires.
pub(super) fn check_app_install(cx: Cx<'_>, owner_identity_id: &str, app: &JsonValue) -> Result<(), Stop> {
    let Some(offer) = app_offer(cx, owner_identity_id)? else { return Ok(()) };
    match offer.of(app) {
        Availability::Included => {}
        Availability::Addon => reject!(cx.id, "policy.app_addon", format!("{:?} is an add-on of the policy {:?}: an administrator includes it first", app_name(app), offer.label)),
        Availability::Hidden => reject!(cx.id, "policy.app_not_included", format!("{:?} is not included in the policy {:?}", app_name(app), offer.label)),
    }
    for required in required_apps(app) {
        // A requirement missing from the store is reported by the Hub, not here.
        let Some(other) = cx.first(quoted!("on _apps | where appId == {} and state == \"active\" | limit 1", &required))? else { continue };
        if offer.of(&other) != Availability::Included {
            reject!(cx.id, "policy.app_requirement_not_included", format!("{:?} requires {:?}, which the policy {:?} does not include", app_name(app), app_name(&other), offer.label));
        }
    }
    Ok(())
}

/// Instances of `place_id` whose App its Owner's policy no longer includes: they stay, with their
/// data (still counted), and are read-only. Empty when nothing restricts the Owner's Apps.
pub(super) fn read_only_instances(cx: Cx<'_>, owner_identity_id: &str, instances: &[JsonValue]) -> Result<std::collections::BTreeSet<String>, Stop> {
    let mut read_only = std::collections::BTreeSet::new();
    let Some(offer) = app_offer(cx, owner_identity_id)? else { return Ok(read_only) };
    let mut apps: HashMap<String, Availability> = HashMap::new();
    for instance in instances {
        let (Some(instance_id), Some(app_id)) = (instance.str_field("instanceId"), instance.str_field("appId")) else { continue };
        let availability = match apps.get(app_id) {
            Some(availability) => *availability,
            None => {
                // An App deleted from the store keeps its instances as they were.
                let availability = cx.first(quoted!("on _apps | where appId == {} and state == \"active\" | limit 1", app_id))?.map_or(Availability::Included, |app| offer.of(&app));
                apps.insert(app_id.to_owned(), availability);
                availability
            }
        };
        if availability != Availability::Included { read_only.insert(instance_id.to_owned()); }
    }
    Ok(read_only)
}

/// A write through an App instance whose App the Place Owner's policy no longer includes.
pub(super) fn check_instance_write(cx: Cx<'_>, place_id: &str, instance_id: &str) -> Result<(), Stop> {
    let Some(place) = cx.first(quoted!("on _places | where placeId == {} and state == \"active\" | limit 1", place_id))? else { return Ok(()) };
    let Some(instance) = cx.first(quoted!("on _app_instances | where instanceId == {} and state == \"active\" | limit 1", instance_id))? else { return Ok(()) };
    if !read_only_instances(cx, &place.string_field("ownerIdentityId"), std::slice::from_ref(&instance))?.is_empty() {
        reject!(cx.id, "policy.app_read_only", format!("{:?} is no longer included in the policy of the Place Owner: it is read-only", instance.str_field("name").unwrap_or_else(|| instance.str_field("appId").unwrap_or_default())));
    }
    Ok(())
}

/// The collections an App's tables declare (`model.tables.*.collection`, named in `model.collections`).
fn app_collections(app: &JsonValue) -> std::collections::BTreeSet<String> {
    let model = &app["definition"]["model"];
    model["tables"].as_object().into_iter().flatten().filter_map(|(_, table)| {
        let declared = &model["collections"][table.string_field("collection")];
        declared.as_str().or_else(|| declared.str_field("name")).filter(|name| !name.is_empty()).map(str::to_owned)
    }).collect()
}

/// A write in a Place outside any App instance (a direct query) to `collection`: refused when the
/// collection belongs to an instance its Owner's policy made read-only and no writable instance of
/// the Place declares it (a collection several Apps share stays writable while one of them is included).
pub(super) fn check_collection_write(cx: Cx<'_>, place_id: &str, collection: &str) -> Result<(), Stop> {
    let Some(place) = cx.first(quoted!("on _places | where placeId == {} and state == \"active\" | limit 1", place_id))? else { return Ok(()) };
    let owner = place.string_field("ownerIdentityId");
    if app_offer(cx, &owner)?.is_none() { return Ok(()); }
    let instances = cx.documents(quoted!("on _app_instances | where placeId == {} and state == \"active\"", place_id))?;
    let read_only = read_only_instances(cx, &owner, &instances)?;
    if read_only.is_empty() { return Ok(()); }
    let (mut locked_by, mut writable) = (None, false);
    let mut apps: HashMap<String, std::collections::BTreeSet<String>> = HashMap::new();
    for instance in &instances {
        let app_id = instance.string_field("appId");
        if !apps.contains_key(&app_id) {
            let collections = cx.first(quoted!("on _apps | where appId == {} and state == \"active\" | limit 1", &app_id))?.map(|app| app_collections(&app)).unwrap_or_default();
            apps.insert(app_id.clone(), collections);
        }
        if !apps[&app_id].contains(collection) { continue; }
        if read_only.contains(&instance.string_field("instanceId")) { locked_by.get_or_insert_with(|| instance.str_field("name").unwrap_or(&app_id).to_owned()); } else { writable = true; }
    }
    if let (Some(name), false) = (locked_by, writable) {
        reject!(cx.id, "policy.app_read_only", format!("{collection:?} belongs to {name:?}, no longer included in the policy of the Place Owner: it is read-only"));
    }
    Ok(())
}

// ---- Admin operations (permission `policy.manage`; `identity.state.set`: `identity.manage`) ----
// The delegated ones (`DynamicPermission`) also serve the admins of a pool, inside it (`Scope`).

/// An identity, refused unless the scope covers its pool. Returns it and its pool.
fn scoped_identity(cx: Cx<'_>, scope: &Scope, identity_id: &str) -> Result<(JsonValue, Option<String>), Stop> {
    let Some(identity) = cx.first(quoted!("on _identities | where identityId == {} | limit 1", identity_id))? else {
        reject!(cx.id, "identity.not_found", "no identity has this identityId");
    };
    let pool = identity_pool(cx, &identity)?;
    if !matches!(scope, Scope::Platform) { scope.require(cx.id, pool.as_deref().unwrap_or_default())?; }
    Ok((identity, pool))
}

#[allow(clippy::too_many_lines)]
pub(super) fn handle_policy_operation(writer: &mut Writer, settings: &ConnectionSettings, engine: &Engine, principal: &Principal, operation: RoutedOperation) -> Handled {
    let cx = Cx { engine, id: operation.id() };
    let policies = || scope(settings, cx, principal, AuthorizationAction::PolicyManage, "_policies");
    match operation {
        RoutedOperation::IdentityStateSet(Routed { id, input: IdentityStateSetInput { identity_id, state } }) => {
            let scope = scope(settings, cx, principal, AuthorizationAction::IdentityManage, "_identities")?;
            if state != "active" && state != "inactive" { reject!(id, "identity.invalid_state", "an identity state is active or inactive"); }
            if principal_identity_id(principal) == Some(identity_id.as_str()) { reject!(id, "identity.self_state", "an identity cannot change its own state"); }
            let (identity, pool) = scoped_identity(cx, &scope, &identity_id)?;
            // Coming back takes a seat again in the policy and its pool.
            let policy_id = identity.string_field("policyId");
            if state == "active" && identity.str_field("state") != Some("active") && !policy_id.is_empty() {
                let policy = active_policy(cx, &policy_id)?;
                check_seat(cx, &policy, false, None)?;
            }
            // A pool admin never leaves the pool without an active admin.
            if let (Scope::Pools(_), Some(pool_id), "inactive") = (&scope, pool.as_deref(), state.as_str()) {
                if last_admin(cx, pool_id, &identity_id)? { reject!(id, "pool.last_admin", "the pool needs another active admin first"); }
            }
            let now = unix_time_millis();
            let stamp = if state == "inactive" { format!(", deactivatedAt = {now}") } else { String::new() };
            cx.documents(format!("on _identities | where identityId == {} | set state = {}, updatedAt = {now}{stamp}", query_string(&identity_id), query_string(&state)))?;
            // A deactivated member loses the Places shared with it; coming back, it is given them again.
            if state == "inactive" { remove_place_access(cx, &identity_id)?; }
            // Connections already signed in keep their session until they reconnect.
            publish_durable_event(engine, Audience::identities([identity_id.clone()]), "identity.state.updated", serde_json::json!({"identityId": identity_id, "state": state, "updatedAt": now}));
            Ok(reply(writer, id, serde_json::json!({"identityId": identity_id, "state": state, "updatedAt": now}))?)
        }
        // Identities for the admin screen: those of one policy, else all (people and gateways), with
        // their classic login if any and their active devices. A pool admin sees the identities of its pools.
        RoutedOperation::IdentityList(Routed { id, input: IdentityListInput { policy_id } }) => {
            let scope = policies()?;
            if let Some(policy_id) = policy_id.as_deref() { scope.require(id, &active_policy(cx, policy_id)?.string_field("poolId"))?; }
            let query = match policy_id.as_deref() {
                Some(policy_id) => quoted!("on _identities | where policyId? == {} | sort createdAt", policy_id),
                None => "on _identities | sort createdAt".to_owned(),
            };
            let mut pools: HashMap<String, String> = HashMap::new();
            let mut identities = Vec::new();
            for identity in cx.documents(query)? {
                if let Scope::Pools(_) = scope {
                    let policy_id = identity.string_field("policyId");
                    if !pools.contains_key(&policy_id) { let pool = identity_pool(cx, &identity)?.unwrap_or_default(); pools.insert(policy_id.clone(), pool); }
                    if !scope.allows(&pools[&policy_id]) { continue; }
                }
                let identity_id = identity.string_field("identityId");
                let login = cx.first(quoted!("on _credentials | where identityId == {} | limit 1", &identity_id))?.map(|credential| credential.string_field("login"));
                let devices = count(cx, quoted!("on _devices | where identityId == {} and state == \"active\"", &identity_id))?;
                let mut entry = serde_json::json!({"identityId": identity_id, "login": login, "devices": devices, "current": principal_identity_id(principal) == Some(identity_id.as_str())});
                for field in ["policyId", "state", "kind", "createdAt", "deactivatedAt", "tokenId"] {
                    if let Some(value) = identity.get(field) { entry[field] = value.clone(); }
                }
                identities.push(entry);
            }
            Ok(reply(writer, id, serde_json::json!({"identities": identities}))?)
        }
        RoutedOperation::PoolCreate(Routed { id, input: PoolCreateInput { label, limits } }) => {
            let label = label_of(id, &label)?;
            let limits = match limits.as_ref().map(|limits| section("limits", limits, POOL_LIMITS, Kind::Count)).transpose() {
                Ok(limits) => limits.unwrap_or_else(|| serde_json::json!({})),
                Err(message) => reject!(id, "policy.invalid_setting", message),
            };
            let pool = serde_json::json!({"poolId": UuidV7Generator::new().next_id().to_string(), "label": label, "limits": limits, "state": "active", "createdAt": unix_time_millis()});
            cx.documents(insert_query("_pools", &pool))?;
            Ok(reply(writer, id, serde_json::json!({"pool": pool}))?)
        }
        RoutedOperation::PoolUpdate(Routed { id, input: PoolUpdateInput { pool_id, label, limits } }) => {
            active_pool(cx, &pool_id)?;
            let mut assignments = vec![format!("updatedAt = {}", unix_time_millis())];
            if let Some(label) = label { assignments.push(format!("label = {}", query_string(&label_of(id, &label)?))); }
            if let Some(limits) = limits {
                match section("limits", &limits, POOL_LIMITS, Kind::Count) {
                    Ok(limits) => assignments.push(format!("limits = {limits}")),
                    Err(message) => reject!(id, "policy.invalid_setting", message),
                }
            }
            cx.documents(format!("on _pools | where poolId == {} and state == \"active\" | set {}", query_string(&pool_id), assignments.join(", ")))?;
            Ok(reply(writer, id, serde_json::json!({"pool": active_pool(cx, &pool_id)?}))?)
        }
        // The pools, with their seats and their admins; a pool admin sees its own, as they apply (`effective`).
        RoutedOperation::PoolList(Routed { id, .. }) => {
            let scope = policies()?;
            let mut pools = cx.documents("on _pools | where state == \"active\" | sort label")?;
            pools.retain(|pool| scope.allows(&pool.string_field("poolId")));
            for pool in &mut pools {
                let pool_id = pool.string_field("poolId");
                pool["users"] = pool_users(cx, &pool_id)?.into();
                pool["reserved"] = pool_reserved(cx, &pool_id, None)?.into();
                pool["admins"] = pool_admins(cx, &pool_id)?.into();
                pool["effective"] = restricted(engine, pool.clone())["limits"].clone();
            }
            let scope = if matches!(scope, Scope::Platform) { "platform" } else { "pool" };
            Ok(reply(writer, id, serde_json::json!({"pools": pools, "scope": scope}))?)
        }
        RoutedOperation::PoolDelete(Routed { id, input: PoolIdInput { pool_id } }) => {
            active_pool(cx, &pool_id)?;
            if count(cx, quoted!("on _policies | where poolId == {} and state == \"active\"", &pool_id))? > 0 {
                reject!(id, "pool.not_empty", "the pool still has active policies: delete them first");
            }
            let deleted_at = unix_time_millis();
            cx.documents(format!("on _pools | where poolId == {} | set state = \"deleted\", deletedAt = {deleted_at}", query_string(&pool_id)))?;
            Ok(reply(writer, id, serde_json::json!({"poolId": pool_id, "state": "deleted", "deletedAt": deleted_at}))?)
        }
        RoutedOperation::PolicyCreate(Routed { id, input: PolicyCreateInput { pool_id, label, limits, per_user, rights, apps } }) => {
            active_pool(cx, &pool_id)?;
            let label = label_of(id, &label)?;
            let mut policy = serde_json::json!({"policyId": UuidV7Generator::new().next_id().to_string(), "poolId": pool_id, "label": label, "limits": {}, "perUser": {}, "rights": {}, "apps": {}, "state": "active", "createdAt": unix_time_millis()});
            for (field, value) in policy_sections(id, limits.as_ref(), per_user.as_ref(), rights.as_ref(), apps.as_ref())? { policy[field] = value; }
            cx.documents(insert_query("_policies", &policy))?;
            Ok(reply(writer, id, serde_json::json!({"policy": policy}))?)
        }
        RoutedOperation::PolicyUpdate(Routed { id, input: PolicyUpdateInput { policy_id, label, limits, per_user, rights, apps } }) => {
            active_policy(cx, &policy_id)?;
            let mut assignments = vec![format!("updatedAt = {}", unix_time_millis())];
            if let Some(label) = label { assignments.push(format!("label = {}", query_string(&label_of(id, &label)?))); }
            for (field, value) in policy_sections(id, limits.as_ref(), per_user.as_ref(), rights.as_ref(), apps.as_ref())? { assignments.push(format!("{field} = {value}")); }
            cx.documents(format!("on _policies | where policyId == {} and state == \"active\" | set {}", query_string(&policy_id), assignments.join(", ")))?;
            Ok(reply(writer, id, serde_json::json!({"policy": active_policy(cx, &policy_id)?}))?)
        }
        RoutedOperation::PolicyList(Routed { id, input: PolicyListInput { pool_id } }) => {
            let scope = policies()?;
            if let Some(pool_id) = pool_id.as_deref() { scope.require(id, pool_id)?; }
            let filter = pool_id.map(|pool_id| format!(" and poolId == {}", query_string(&pool_id))).unwrap_or_default();
            let mut policies = cx.documents(format!("on _policies | where state == \"active\"{filter} | sort label"))?;
            policies.retain(|policy| scope.allows(&policy.string_field("poolId")));
            for policy in &mut policies {
                let policy_id = policy.string_field("policyId");
                policy["users"] = policy_users(cx, &policy_id)?.into();
                policy["reserved"] = reserved(cx, &policy_id, None)?.into();
            }
            Ok(reply(writer, id, serde_json::json!({"policies": policies}))?)
        }
        RoutedOperation::PolicyDelete(Routed { id, input: PolicyIdInput { policy_id } }) => {
            active_policy(cx, &policy_id)?;
            if policy_users(cx, &policy_id)? > 0 {
                reject!(id, "policy.in_use", "active identities hold this policy: move them first (identity.policy.set)");
            }
            let deleted_at = unix_time_millis();
            cx.documents(format!("on _policy_tokens | where policyId == {} and state == \"active\" | set state = \"revoked\", revokedAt = {deleted_at}", query_string(&policy_id)))?;
            cx.documents(format!("on _policies | where policyId == {} | set state = \"deleted\", deletedAt = {deleted_at}", query_string(&policy_id)))?;
            Ok(reply(writer, id, serde_json::json!({"policyId": policy_id, "state": "deleted", "deletedAt": deleted_at}))?)
        }
        RoutedOperation::PolicyTokenCreate(Routed { id, input: PolicyTokenCreateInput { policy_id, name, single_use, expires_in_days, admin } }) => {
            let policy = active_policy(cx, &policy_id)?;
            if single_use == Some(true) { check_seat(cx, &policy, false, None)?; }
            let mut record = new_token_record(id, &policy_id, name, single_use == Some(true), expires_in_days)?;
            if admin == Some(true) { record.1["admin"] = true.into(); }
            let (token, record) = record;
            cx.documents(insert_query("_policy_tokens", &record))?;
            // The token is shown once: only its hash is kept.
            Ok(reply(writer, id, serde_json::json!({"token": token, "record": token_json(&record)}))?)
        }
        RoutedOperation::PoolInvite(Routed { id, input: PoolInviteInput { pool_id, policy_id, name, email, link_base, language } }) => {
            policies()?.require(id, &pool_id)?;
            let pool = active_pool(cx, &pool_id)?;
            let policy = match policy_id {
                Some(policy_id) => active_policy(cx, &policy_id)?,
                None => {
                    let mut all = cx.documents(quoted!("on _policies | where poolId == {} and state == \"active\"", &pool_id))?;
                    if all.len() != 1 { reject!(id, "pool.invite_policy_required", "the pool has several policies: choose the one of the invitation"); }
                    all.remove(0)
                }
            };
            if policy.string_field("poolId") != pool_id { reject!(id, "policy.not_found", "no active policy of this pool has this policyId"); }
            let email = email.map(|email| email.trim().to_owned()).filter(|email| !email.is_empty());
            if email.as_deref().is_some_and(|email| !email_address_valid(email)) { reject!(id, "pool.invalid_email", "the invitation needs a valid email address"); }
            let link_base = link_base.map(|base| base.trim().trim_end_matches('/').to_owned()).filter(|base| !base.is_empty());
            if link_base.as_deref().is_some_and(|base| !(base.starts_with("https://") || base.starts_with("http://")) || base.len() > 200 || base.contains(char::is_whitespace)) {
                reject!(id, "pool.invalid_link", "linkBase is the http(s) address of the Hub");
            }
            if email.is_some() && (link_base.is_none() || !settings.mail_enabled()) { reject!(id, "pool.invite_mail_unavailable", "this Core does not send mail: share the link instead"); }
            check_seat(cx, &policy, false, None)?;
            let (token, mut record) = new_token_record(id, &policy.string_field("policyId"), name.or_else(|| email.clone()), true, Some(INVITATION_DAYS))?;
            if let Some(email) = email.as_deref() { record["email"] = email.into(); }
            if let Some(inviter) = principal_identity_id(principal) { record["invitedBy"] = inviter.into(); }
            cx.documents(insert_query("_policy_tokens", &record))?;
            let link = link_base.map(|base| invitation_link(&base, &token, email.as_deref()));
            let mailed = match (email.as_deref(), link.as_deref()) {
                (Some(email), Some(link)) => {
                    settings.send_mail_detached(invitation_mail(email, &pool.string_field("label"), link, record.u64_field("expiresAt").unwrap_or_default(), language.as_deref()));
                    true
                }
                _ => false,
            };
            tell_admins(cx, &pool_id, "pool.invited", serde_json::json!({"poolId": pool_id, "token": token_json(&record)}));
            Ok(reply(writer, id, serde_json::json!({"token": token, "link": link, "mailed": mailed, "record": token_json(&record)}))?)
        }
        RoutedOperation::PoolAdminSet(Routed { id, input: PoolAdminSetInput { pool_id, identity_id, admin } }) => {
            let scope = policies()?;
            scope.require(id, &pool_id)?;
            active_pool(cx, &pool_id)?;
            let (identity, pool) = scoped_identity(cx, &Scope::Platform, &identity_id)?;
            let is_admin = pool_admins(cx, &pool_id)?.contains(&identity_id);
            if admin && !is_admin {
                if pool.as_deref() != Some(pool_id.as_str()) || identity.str_field("state") != Some("active") { reject!(id, "pool.not_member", "only an active member of the pool can be one of its admins"); }
                cx.documents(insert_query("_pool_admins", serde_json::json!({"poolId": pool_id, "identityId": identity_id, "createdAt": unix_time_millis()})))?;
            } else if !admin && is_admin {
                if matches!(scope, Scope::Pools(_)) && last_admin(cx, &pool_id, &identity_id)? { reject!(id, "pool.last_admin", "the pool needs another active admin first"); }
                cx.documents(quoted!("on _pool_admins | where poolId == {} and identityId == {} | delete", &pool_id, &identity_id))?;
            }
            let admins = pool_admins(cx, &pool_id)?;
            tell_admins(cx, &pool_id, "pool.admins.updated", serde_json::json!({"poolId": pool_id, "admins": admins}));
            Ok(reply(writer, id, serde_json::json!({"poolId": pool_id, "admins": admins}))?)
        }
        // The contract of the pool and of its policies, the admins' settings, and what applies.
        RoutedOperation::PoolSettingsGet(Routed { id, input: PoolIdInput { pool_id } }) => {
            policies()?.require(id, &pool_id)?;
            let pool = active_pool(cx, &pool_id)?;
            let mut entries = Vec::new();
            for policy in cx.documents(quoted!("on _policies | where poolId == {} and state == \"active\" | sort label", &pool_id))? {
                let settings = pool_settings(cx, &pool_id, policy.str_field("policyId"))?;
                entries.push(serde_json::json!({"policyId": policy.string_field("policyId"), "label": policy.string_field("label"), "effective": restrict(&policy, &settings), "contract": policy, "settings": settings}));
            }
            let settings = pool_settings(cx, &pool_id, None)?;
            Ok(reply(writer, id, serde_json::json!({"poolId": pool_id, "label": pool.string_field("label"), "pool": {"effective": restrict(&pool, &settings), "contract": pool, "settings": settings}, "policies": entries}))?)
        }
        RoutedOperation::PoolSettingsSet(Routed { id, input: PoolSettingsSetInput { pool_id, policy_id, limits, per_user, rights, apps } }) => {
            policies()?.require(id, &pool_id)?;
            let contract = match policy_id.as_deref() {
                Some(policy_id) => { let policy = active_policy(cx, policy_id)?; if policy.string_field("poolId") != pool_id { reject!(id, "policy.not_found", "no active policy of this pool has this policyId"); } policy }
                None => {
                    if per_user.is_some() || rights.is_some() || apps.is_some() { reject!(id, "policy.invalid_setting", "the settings of a pool hold its limits only"); }
                    active_pool(cx, &pool_id)?
                }
            };
            let mut values = serde_json::json!({});
            if policy_id.is_some() {
                for (field, value) in policy_sections(id, limits.as_ref(), per_user.as_ref(), rights.as_ref(), apps.as_ref())? { values[field] = value; }
            } else if let Some(limits) = limits.as_ref() {
                match section("limits", limits, POOL_LIMITS, Kind::Count) { Ok(limits) => values["limits"] = limits, Err(message) => reject!(id, "policy.invalid_setting", message) }
            }
            within(id, &contract, &values)?;
            let target = policy_id.as_deref().map_or_else(|| "policyId? == null".to_owned(), |policy_id| format!("policyId == {}", query_string(policy_id)));
            cx.documents(format!("on _pool_settings | where poolId == {} and {target} | delete", query_string(&pool_id)))?;
            let empty = values.as_object().is_none_or(|values| values.values().all(|section| section.as_object().is_none_or(serde_json::Map::is_empty)));
            if !empty { cx.documents(insert_query("_pool_settings", serde_json::json!({"poolId": pool_id, "policyId": policy_id, "values": values, "updatedBy": principal_identity_id(principal), "updatedAt": unix_time_millis()})))?; }
            tell_admins(cx, &pool_id, "pool.settings.updated", serde_json::json!({"poolId": pool_id, "policyId": policy_id, "settings": values}));
            Ok(reply(writer, id, serde_json::json!({"poolId": pool_id, "policyId": policy_id, "settings": values, "effective": restrict(&contract, &values)}))?)
        }
        RoutedOperation::PolicyTokenList(Routed { id, input: PolicyIdInput { policy_id } }) => {
            policies()?.require(id, &active_policy(cx, &policy_id)?.string_field("poolId"))?;
            let tokens = cx.documents(quoted!("on _policy_tokens | where policyId == {} | sort createdAt desc", &policy_id))?.iter().map(token_json).collect::<Vec<_>>();
            Ok(reply(writer, id, serde_json::json!({"policyId": policy_id, "tokens": tokens}))?)
        }
        RoutedOperation::PolicyTokenRevoke(Routed { id, input: PolicyTokenRevokeInput { token_id } }) => {
            let scope = policies()?;
            let selected = quoted!("on _policy_tokens | where tokenId == {} and state == \"active\"", &token_id);
            let Some(token) = cx.first(format!("{selected} | limit 1"))? else { reject!(id, "policy.token_not_found", "no active token has this tokenId") };
            let pool = cx.first(quoted!("on _policies | where policyId == {} | limit 1", &token.string_field("policyId")))?.map(|policy| policy.string_field("poolId")).unwrap_or_default();
            scope.require(id, &pool)?;
            let revoked_at = unix_time_millis();
            cx.documents(format!("{selected} | set state = \"revoked\", revokedAt = {revoked_at}"))?;
            Ok(reply(writer, id, serde_json::json!({"tokenId": token_id, "state": "revoked", "revokedAt": revoked_at}))?)
        }
        RoutedOperation::IdentityPolicySet(Routed { id, input: IdentityPolicySetInput { identity_id, policy_id } }) => {
            let scope = policies()?;
            let (identity, pool) = scoped_identity(cx, &scope, &identity_id)?;
            let current = identity.string_field("policyId");
            let assignment = match policy_id.as_deref() {
                Some(policy_id) => {
                    let policy = active_policy(cx, policy_id)?;
                    // A pool admin moves its members between the policies of the pool, never out of it.
                    if matches!(scope, Scope::Pools(_)) && pool.as_deref() != Some(policy.str_field("poolId").unwrap_or_default()) { reject!(id, "pool.admin_required", "only an admin of this pool may do this"); }
                    let active = identity.str_field("state") == Some("active");
                    check_seat(cx, &policy, !active || current == policy_id, None)?;
                    format!("policyId = {}", query_string(policy_id))
                }
                None if matches!(scope, Scope::Platform) => "policyId = null".to_owned(),
                None => reject!(id, "pool.admin_required", "only the platform takes an identity out of every policy"),
            };
            cx.documents(format!("on _identities | where identityId == {} | set {assignment}, updatedAt = {}", query_string(&identity_id), unix_time_millis()))?;
            Ok(reply(writer, id, serde_json::json!({"identityId": identity_id, "policyId": policy_id}))?)
        }
        other => super::serve::diverged(other.id()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] fn sections_accept_known_settings_and_refuse_the_rest() { let ok = |value: JsonValue, keys, kind| section("s", &value, keys, kind).is_ok(); assert!(ok(serde_json::json!({}), POOL_LIMITS, Kind::Count)); assert!(ok(serde_json::json!({"users": 20, "storage": 100_000_000_000_u64}), POOL_LIMITS, Kind::Count)); assert!(ok(serde_json::json!({"devices": 3}), PER_USER, Kind::Count)); /* 10 GB as msgpackr sends it (a float64): kept as the integer. */ assert_eq!(section("s", &serde_json::json!({"storage": 10_000_000_000.0_f64}), POOL_LIMITS, Kind::Count).unwrap()["storage"].as_u64(), Some(10_000_000_000)); assert!(ok(serde_json::json!({"createPlace": false}), RIGHTS, Kind::Flag)); assert!(ok(serde_json::json!({"included": ["finance"], "addons": []}), APPS, Kind::Ids)); for (value, keys, kind) in [(serde_json::json!({"user": 20}), POOL_LIMITS, Kind::Count), (serde_json::json!({"users": -1}), POOL_LIMITS, Kind::Count), (serde_json::json!({"users": 1.5}), POOL_LIMITS, Kind::Count), (serde_json::json!({"devices": 0}), PER_USER, Kind::Count), (serde_json::json!({"createPlace": "no"}), RIGHTS, Kind::Flag), (serde_json::json!({"included": [""]}), APPS, Kind::Ids), (serde_json::json!([1]), POOL_LIMITS, Kind::Count)] { assert!(section("s", &value, keys, kind).is_err(), "{value}"); } }

    /// Seats and devices are counted among identities that mostly have no policy (the admin, older ones).
    #[test] fn seats_and_devices_count_policy_identities_only() { let engine = Engine::new(Arc::new(crate::storage::MemoryStorage::new()) as Arc<dyn StorageEngine>); let id = RequestId::Number(1); for query in [insert_query("_pools", serde_json::json!({"poolId": "pool", "label": "Acme", "limits": {"users": 2}, "state": "active"})), insert_query("_policies", serde_json::json!({"policyId": "std", "poolId": "pool", "label": "Std", "perUser": {"devices": 1}, "state": "active"})), insert_query("_identities", serde_json::json!({"identityId": "admin", "state": "active"})), insert_query("_identities", serde_json::json!({"identityId": "a", "policyId": "std", "state": "active"})), insert_query("_identities", serde_json::json!({"identityId": "gone", "policyId": "std", "state": "inactive"})), insert_query("_devices", serde_json::json!({"deviceId": "a1", "identityId": "a", "state": "active"})), insert_query("_devices", serde_json::json!({"deviceId": "admin1", "identityId": "admin", "state": "active"}))] { Cx { engine: &engine, id }.run(query).unwrap(); } assert_eq!(policy_users(Cx { engine: &engine, id }, "std").ok(), Some(1)); assert_eq!(pool_users(Cx { engine: &engine, id }, "pool").ok(), Some(1)); assert!(enrollment_seat(Cx { engine: &engine, id }, "std", "").is_ok()); assert!(check_new_device(Cx { engine: &engine, id }, "a").is_err()); assert!(check_new_device(Cx { engine: &engine, id }, "admin").is_ok()); Cx { engine: &engine, id }.run(insert_query("_identities", serde_json::json!({"identityId": "b", "policyId": "std", "state": "active"}))).unwrap(); assert!(enrollment_seat(Cx { engine: &engine, id }, "std", "").is_err()); }

    #[test] fn the_past_a_place_reads_follows_the_history_days_of_its_owners_pool() { let engine = Engine::new(Arc::new(crate::storage::MemoryStorage::new()) as Arc<dyn StorageEngine>); let id = RequestId::Number(1); assert!(section("limits", &serde_json::json!({"historyDays": 30}), POOL_LIMITS, Kind::Count).is_ok()); for (collection, document) in [("_pools", serde_json::json!({"poolId": "month", "label": "Month", "limits": {"historyDays": 30}, "state": "active"})), ("_pools", serde_json::json!({"poolId": "free", "label": "Free", "limits": {"historyDays": 0}, "state": "active"})), ("_pools", serde_json::json!({"poolId": "open", "label": "Open", "limits": {"users": 2}, "state": "active"})), ("_policies", serde_json::json!({"policyId": "m", "poolId": "month", "label": "M", "state": "active"})), ("_policies", serde_json::json!({"policyId": "f", "poolId": "free", "label": "F", "state": "active"})), ("_policies", serde_json::json!({"policyId": "o", "poolId": "open", "label": "O", "state": "active"})), ("_identities", serde_json::json!({"identityId": "ada", "policyId": "m", "state": "active"})), ("_identities", serde_json::json!({"identityId": "bob", "policyId": "f", "state": "active"})), ("_identities", serde_json::json!({"identityId": "cy", "policyId": "o", "state": "active"})), ("_identities", serde_json::json!({"identityId": "admin", "state": "active"})), ("_places", serde_json::json!({"placeId": "p-ada", "ownerIdentityId": "ada", "state": "active"})), ("_places", serde_json::json!({"placeId": "p-bob", "ownerIdentityId": "bob", "state": "active"})), ("_places", serde_json::json!({"placeId": "p-cy", "ownerIdentityId": "cy", "state": "active"})), ("_places", serde_json::json!({"placeId": "p-admin", "ownerIdentityId": "admin", "state": "active"}))] { Cx { engine: &engine, id }.run(insert_query(collection, document)).unwrap(); } let (before, Some(HistoryBound::Since(floor))) = (crate::helpers::now_millis(), history_floor(Cx { engine: &engine, id }, "p-ada").ok().flatten()) else { panic!("a floor of days") }; assert!((before - 30 * 86_400_000..=crate::helpers::now_millis() - 30 * 86_400_000).contains(&floor)); assert!(history_floor(Cx { engine: &engine, id }, "p-bob").is_err(), "a pool of 0 day keeps no history"); for unbound in ["p-cy", "p-admin", "p-unknown"] { assert_eq!(history_floor(Cx { engine: &engine, id }, unbound).ok(), Some(None), "{unbound}"); } /* The purge takes the Places of the bound pools, deleted ones included. */ Cx { engine: &engine, id }.run(insert_query("_places", serde_json::json!({"placeId": "p-ada-old", "ownerIdentityId": "ada", "state": "deleted"}))).unwrap(); let floors = history_floors(Cx { engine: &engine, id }).ok().unwrap(); let mut places = floors.keys().map(String::as_str).collect::<Vec<_>>(); places.sort_unstable(); assert_eq!(places, ["p-ada", "p-ada-old", "p-bob"]); assert!(floors["p-bob"] == Retention::Since(i64::MAX) && floors["p-ada"] == floors["p-ada-old"] && matches!(floors["p-ada"], Retention::Since(floor) if floor <= crate::helpers::now_millis() - 30 * 86_400_000)); }

    #[test] fn tokens_are_prefixed_random_and_hashed() { let (a, b) = (new_token().unwrap(), new_token().unwrap()); assert!(a.starts_with(TOKEN_PREFIX) && a.len() == TOKEN_PREFIX.len() + 64 && a != b); assert_eq!(token_hash(&a).len(), 64); assert_ne!(token_hash(&a), token_hash(&b)); }

    #[test] fn app_offer_includes_platform_and_private_apps_and_sorts_the_catalog() { let app = |app_id: &str, created_by: &str, visibility: &str, store: bool| { let mut definition = serde_json::json!({"id": app_id}); if store { definition["store"] = serde_json::json!({"category": {"en": "Finance"}}); } serde_json::json!({"appId": app_id, "name": app_id, "createdBy": created_by, "visibility": visibility, "definition": definition}) }; /* No selection: the whole store. */ assert!(AppOffer::from_policy(&serde_json::json!({"label": "p"})).is_none()); assert!(AppOffer::from_policy(&serde_json::json!({"label": "p", "apps": {}})).is_none()); let offer = AppOffer::from_policy(&serde_json::json!({"label": "p", "apps": {"included": ["system.finance"], "addons": ["system.finance.rh"]}})).expect("a selection restricts"); let files = app("system.files", "system", "public", false); assert!(app_is_platform(&files)); assert_eq!(offer.of(&files), Availability::Included); assert_eq!(offer.of(&app("system.finance", "system", "public", true)), Availability::Included); assert_eq!(offer.of(&app("system.finance.rh", "system", "public", true)), Availability::Addon); assert_eq!(offer.of(&app("system.finance.bilan", "system", "public", true)), Availability::Hidden); assert_eq!(offer.of(&app("acme.crm", "someone", "public", false)), Availability::Hidden); assert_eq!(offer.of(&app("acme.mine", "someone", "private", false)), Availability::Included); /* Only addons given: nothing included but the platform and private Apps. */ let addons_only = AppOffer::from_policy(&serde_json::json!({"apps": {"addons": ["acme.crm"]}})).expect("a selection restricts"); assert_eq!(addons_only.of(&app("acme.crm", "someone", "public", false)), Availability::Addon); assert_eq!(addons_only.of(&app("system.finance", "system", "public", true)), Availability::Hidden); assert_eq!(required_apps(&serde_json::json!({"definition": {"requires": {"apps": ["system.finance", ""]}}})), vec!["system.finance".to_owned()]); }

    #[test] fn app_collections_follow_the_model() { let app = serde_json::json!({"definition": {"model": {"collections": {"ventes": "sales_rows", "stock": {"name": "stock_rows"}, "empty": ""}, "tables": {"a": {"collection": "ventes"}, "b": {"collection": "stock"}, "c": {"collection": "empty"}, "d": {"collection": "unknown"}}}}}); assert_eq!(app_collections(&app).into_iter().collect::<Vec<_>>(), vec!["sales_rows".to_owned(), "stock_rows".to_owned()]); assert!(app_collections(&serde_json::json!({"definition": {}})).is_empty()); }

    fn pool_engine(rows: &[(&str, JsonValue)]) -> Engine { let engine = Engine::new(Arc::new(crate::storage::MemoryStorage::new()) as Arc<dyn StorageEngine>); for (collection, row) in rows { Cx { engine: &engine, id: 1.into() }.run(insert_query(collection, row)).unwrap(); } engine }

    #[test] fn settings_only_restrict_the_contract() { let contract = serde_json::json!({"limits": {"users": 5}, "perUser": {"devices": 3}, "rights": {"externalSharing": false}, "apps": {"included": ["a", "b"], "addons": ["c"]}}); let effective = restrict(&contract, &serde_json::json!({"limits": {"users": 9, "places": 1}, "perUser": {"devices": 2}, "rights": {"publicSharing": false, "externalSharing": true}, "apps": {"included": ["b", "z"]}})); assert_eq!(effective["limits"], serde_json::json!({"users": 5, "places": 1})); assert_eq!(effective["perUser"]["devices"], 2); assert_eq!(effective["rights"], serde_json::json!({"externalSharing": false, "publicSharing": false})); assert_eq!(effective["apps"], serde_json::json!({"included": ["b"], "addons": ["c"]})); assert_eq!(restrict(&serde_json::json!({}), &serde_json::json!({"apps": {"included": ["a"], "addons": ["c"]}}))["apps"], serde_json::json!({"included": ["a"]})); let id = RequestId::Number(1); assert!(within(id, &contract, &serde_json::json!({"limits": {"users": 4}, "rights": {"publicSharing": false}, "apps": {"included": ["a"]}})).is_ok()); for wider in [serde_json::json!({"limits": {"users": 6}}), serde_json::json!({"rights": {"externalSharing": true}}), serde_json::json!({"apps": {"included": ["z"]}}), serde_json::json!({"apps": {"addons": ["a"]}})] { assert!(within(id, &contract, &wider).is_err(), "{wider}"); } }
    #[test] fn invitations_hold_a_seat_until_used_or_expired() { let (now, id) = (unix_time_millis(), RequestId::Number(1)); let engine = pool_engine(&[("_pools", serde_json::json!({"poolId": "pool", "label": "P", "limits": {"users": 3}, "state": "active"})), ("_policies", serde_json::json!({"policyId": "std", "poolId": "pool", "label": "Std", "state": "active"})), ("_identities", serde_json::json!({"identityId": "a", "policyId": "std", "state": "active"})), ("_policy_tokens", serde_json::json!({"tokenId": "t1", "policyId": "std", "singleUse": true, "expiresAt": now + DAY_MS, "state": "active"})), ("_policy_tokens", serde_json::json!({"tokenId": "old", "policyId": "std", "singleUse": true, "expiresAt": now - 1, "state": "active"})), ("_policy_tokens", serde_json::json!({"tokenId": "many", "policyId": "std", "state": "active"}))]); assert_eq!(reserved(Cx { engine: &engine, id }, "std", None).ok(), Some(1)); assert_eq!(pool_reserved(Cx { engine: &engine, id }, "pool", Some("t1")).ok(), Some(0)); assert!(enrollment_seat(Cx { engine: &engine, id }, "std", "t1").is_ok()); Cx { engine: &engine, id }.run(insert_query("_policy_tokens", serde_json::json!({"tokenId": "t2", "policyId": "std", "singleUse": true, "state": "active"}))).unwrap(); assert!(enrollment_seat(Cx { engine: &engine, id }, "std", "many").is_err(), "a, t1 and t2 fill the 3 seats"); assert!(enrollment_seat(Cx { engine: &engine, id }, "std", "t2").is_ok(), "t2 uses its own seat"); }
    #[test] fn a_single_use_token_enrolls_once_and_comes_back_on_failure() { let id = RequestId::Number(1); let engine = pool_engine(&[("_pools", serde_json::json!({"poolId": "pool", "label": "P", "state": "active"})), ("_policies", serde_json::json!({"policyId": "std", "poolId": "pool", "label": "Std", "state": "active"})), ("_policy_tokens", serde_json::json!({"tokenId": "one", "policyId": "std", "singleUse": true, "admin": true, "state": "active"})), ("_policy_tokens", serde_json::json!({"tokenId": "many", "policyId": "std", "state": "active"}))]); assert!(take_token(Cx { engine: &engine, id }, "one", "ada").is_ok()); assert!(take_token(Cx { engine: &engine, id }, "one", "bob").is_err()); give_token_back(Cx { engine: &engine, id }, "one"); assert!(take_token(Cx { engine: &engine, id }, "one", "bob").is_ok()); let used = Cx { engine: &engine, id }.first(r#"on _policy_tokens | where tokenId == "one""#).unwrap().unwrap(); assert_eq!((used.str_field("state"), used.str_field("usedBy")), (Some("used"), Some("bob"))); for _ in 0..2 { assert!(take_token(Cx { engine: &engine, id }, "many", "cy").is_ok()); } assert!(token_admin(Cx { engine: &engine, id }, "many", "cy", 1).is_ok()); assert!(token_admin(Cx { engine: &engine, id }, "one", "bob", 1).is_ok()); assert_eq!(pool_admins(Cx { engine: &engine, id }, "pool").ok(), Some(vec!["bob".to_owned()])); assert_eq!(admin_pools(Cx { engine: &engine, id }, "bob").ok(), Some(vec!["pool".to_owned()])); }
    #[test] fn the_last_active_admin_stays() { let id = RequestId::Number(1); let engine = pool_engine(&[("_pool_admins", serde_json::json!({"poolId": "pool", "identityId": "ada", "createdAt": 1})), ("_pool_admins", serde_json::json!({"poolId": "pool", "identityId": "bob", "createdAt": 2})), ("_identities", serde_json::json!({"identityId": "ada", "state": "active"})), ("_identities", serde_json::json!({"identityId": "bob", "state": "inactive"}))]); assert_eq!(last_admin(Cx { engine: &engine, id }, "pool", "ada").ok(), Some(true)); assert_eq!(last_admin(Cx { engine: &engine, id }, "pool", "bob").ok(), Some(false)); assert_eq!(last_admin(Cx { engine: &engine, id }, "pool", "cy").ok(), Some(false)); Cx { engine: &engine, id }.run(r#"on _identities | where identityId == "bob" | set state = "active""#).unwrap(); assert_eq!(last_admin(Cx { engine: &engine, id }, "pool", "ada").ok(), Some(false)); }
    #[test] fn a_pool_keeps_its_history_by_days_or_by_versions_and_its_places_read_from_the_state_the_purge_left_whole() { let id = RequestId::Number(1); let limits = |value: JsonValue| section("limits", &value, POOL_LIMITS, Kind::Count); assert!(limits(serde_json::json!({"historyVersions": 10})).is_ok() && limits(serde_json::json!({"historyDays": 0})).is_ok()); assert!(limits(serde_json::json!({"historyVersions": 0})).unwrap_err().contains("at least 1")); assert!(limits(serde_json::json!({"historyDays": 30, "historyVersions": 10})).unwrap_err().contains("exclude each other")); /* The same for the versions of the files; the trash counts in days. */ assert!(limits(serde_json::json!({"fileVersions": 5, "trashDays": 30})).is_ok() && limits(serde_json::json!({"fileVersionDays": 0})).is_ok()); assert!(limits(serde_json::json!({"fileVersions": 0})).unwrap_err().contains("at least 1")); assert!(limits(serde_json::json!({"fileVersionDays": 30, "fileVersions": 5})).unwrap_err().contains("exclude each other")); assert!(within(id, &serde_json::json!({"limits": {"fileVersionDays": 30}}), &serde_json::json!({"limits": {"fileVersions": 5}})).is_err()); /* A subscription that sets no retention: the pool's administrators set it, and it is the one applied. */ let open = serde_json::json!({"limits": {"users": 10}}); let chosen = serde_json::json!({"limits": {"historyVersions": 3, "fileVersionDays": 30, "trashDays": 14}}); assert!(within(id, &open, &chosen).is_ok()); let pool = restrict(&open, &chosen); assert_eq!(retention(&pool), Some(Retention::Versions(3))); assert_eq!([limit(&pool, "limits", "fileVersionDays"), limit(&pool, "limits", "trashDays")], [Some(30), Some(14)]); /* A pool admin narrows the kind the subscription keeps, never the other. */ let (days, versions) = (serde_json::json!({"limits": {"historyDays": 30}}), serde_json::json!({"limits": {"historyVersions": 10}})); assert!(within(id, &days, &serde_json::json!({"limits": {"historyDays": 7}})).is_ok() && within(id, &serde_json::json!({}), &versions).is_ok()); assert!(within(id, &days, &versions).is_err() && within(id, &versions, &days).is_err() && within(id, &versions, &serde_json::json!({"limits": {"historyVersions": 20}})).is_err()); let engine = pool_engine(&[("_pools", serde_json::json!({"poolId": "pool", "label": "P", "limits": {"historyVersions": 3}, "state": "active"})), ("_policies", serde_json::json!({"policyId": "std", "poolId": "pool", "label": "Std", "state": "active"})), ("_identities", serde_json::json!({"identityId": "a", "policyId": "std", "state": "active"})), ("_places", serde_json::json!({"placeId": "p", "ownerIdentityId": "a", "state": "active"}))]); assert_eq!(history_floors(Cx { engine: &engine, id }).ok().unwrap()["p"], Retention::Versions(3)); assert_eq!(history_floor(Cx { engine: &engine, id }, "p").ok(), Some(None), "nothing purged yet: the past is whole"); /* The generation the purge tells only moves forward. */ for (told, kept) in [(40, 40), (25, 40), (70, 70)] { record_history_floors(Cx { engine: &engine, id }, &[("p".to_owned(), told)].into()).ok().unwrap(); assert_eq!(history_floor(Cx { engine: &engine, id }, "p").ok(), Some(Some(HistoryBound::From(kept)))); } assert_eq!(Cx { engine: &engine, id }.documents("on _history_floors").ok().unwrap().len(), 1); }

    #[test] fn the_checks_apply_the_settings_of_the_pool_admins() { let id = RequestId::Number(1); let engine = pool_engine(&[("_pools", serde_json::json!({"poolId": "pool", "label": "P", "limits": {"users": 5}, "state": "active"})), ("_policies", serde_json::json!({"policyId": "std", "poolId": "pool", "label": "Std", "perUser": {"devices": 3}, "state": "active"})), ("_identities", serde_json::json!({"identityId": "a", "policyId": "std", "state": "active"})), ("_devices", serde_json::json!({"deviceId": "a1", "identityId": "a", "state": "active"}))]); assert!(check_new_device(Cx { engine: &engine, id }, "a").is_ok() && enrollment_seat(Cx { engine: &engine, id }, "std", "").is_ok()); for (policy, values) in [(Some("std"), serde_json::json!({"perUser": {"devices": 1}, "rights": {"createPlace": false}})), (None, serde_json::json!({"limits": {"users": 1}}))] { Cx { engine: &engine, id }.run(insert_query("_pool_settings", serde_json::json!({"poolId": "pool", "policyId": policy, "values": values}))).unwrap(); } assert!(check_new_device(Cx { engine: &engine, id }, "a").is_err()); assert!(enrollment_seat(Cx { engine: &engine, id }, "std", "").is_err()); assert!(check_place_create(Cx { engine: &engine, id }, "a", false).is_err()); assert_eq!(restricted(&engine, active_pool(Cx { engine: &engine, id }, "pool").ok().unwrap())["limits"]["users"], 1); }
    #[test] fn an_invitation_link_carries_the_address_as_login() { assert_eq!(invitation_link("https://h", "ogp_x", Some("bob@acme.fr")), "https://h/join/ogp_x?login=bob%40acme.fr"); assert_eq!(invitation_link("https://h", "ogp_x", None), "https://h/join/ogp_x"); }
    #[test] fn invitation_links_escape_the_login() { assert_eq!(query_component("ada.l+x@acme.fr"), "ada.l%2Bx%40acme.fr"); assert!(invitation_mail("a@b.fr", "Acme", "https://h/join/ogp_x", 86_400_000 * 20_000, Some("fr")).text.contains("04/10/2024")); }
}
