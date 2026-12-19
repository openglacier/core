#![cfg_attr(rustfmt, rustfmt_skip)]

pub const FEATURE_NAMES: &[&str] = &[
    #[cfg(feature = "db-engine")]
    "db-engine",
    #[cfg(feature = "database")]
    "database",
    #[cfg(feature = "auth")]
    "auth",
    #[cfg(feature = "files")]
    "files",
    #[cfg(feature = "events")]
    "events",
    #[cfg(feature = "data-import")]
    "data-import",
    #[cfg(feature = "llm")]
    "llm",
    #[cfg(feature = "agent")]
    "agent",
    #[cfg(feature = "mailsend")]
    "mailsend",
    #[cfg(feature = "identity")]
    "identity",
    #[cfg(feature = "fabric")]
    "fabric",
    #[cfg(feature = "files-watch")]
    "files-watch",
    #[cfg(feature = "cli")]
    "cli",
    #[cfg(feature = "cli-tui")]
    "cli-tui",
];

#[must_use]
pub const fn feature_names() -> &'static [&'static str] {
    FEATURE_NAMES
}

#[must_use]
pub const fn has_db_engine() -> bool {
    cfg!(feature = "db-engine")
}

#[must_use]
pub const fn has_fabric() -> bool {
    cfg!(feature = "fabric")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn feature_names_do_not_duplicate_entries() { let names = feature_names(); for (index, name) in names.iter().enumerate() { assert!( !names[..index].contains(name), "duplicate feature name: {name}" ); } }
}
