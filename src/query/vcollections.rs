#![cfg_attr(rustfmt, rustfmt_skip)]
pub const MEMORY: &str = "_memory";
pub const QUERY_MEMORY: &str = "_query_memory";
pub const MEMORY_EVENTS: &str = "_memory_events";
pub const INDEX_OBSERVATIONS: &str = "_index_observations";
/// What each commit the history keeps changed, a row by collection and owner (`_place`, `_app_instance`): what the
/// Timeline of a Place shows, read without the events (`crate::storage::history::commit_changes`).
pub const COMMITS: &str = crate::helpers::COMMITS_COLLECTION;
pub const ALL: [&str; 5] = [MEMORY, QUERY_MEMORY, MEMORY_EVENTS, INDEX_OBSERVATIONS, COMMITS];
#[inline] #[must_use]
pub fn contains(name: &str) -> bool { ALL.contains(&name) }