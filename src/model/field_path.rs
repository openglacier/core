#![cfg_attr(rustfmt, rustfmt_skip)]
//! Validated document field paths.

use std::fmt;
use std::iter::FusedIterator;
use std::slice;
use std::sync::Arc;

use crate::{Document, Error, Result, Value};

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FieldPathSegment(Arc<str>);

impl FieldPathSegment {
    #[must_use]
    #[inline]
    pub fn new(value: impl Into<Arc<str>>) -> Self {
        Self(value.into())
    }

    #[must_use]
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for FieldPathSegment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("FieldPathSegment")
            .field(&self.0)
            .finish()
    }
}

impl fmt::Display for FieldPathSegment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl AsRef<str> for FieldPathSegment {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl From<&str> for FieldPathSegment {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<String> for FieldPathSegment {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<Arc<str>> for FieldPathSegment {
    fn from(value: Arc<str>) -> Self {
        Self(value)
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FieldPath {
    pub(crate) segments: Arc<[FieldPathSegment]>,
}

impl FieldPath {
    pub fn parse(path: &str) -> Result<Self> {
        if path.is_empty() {
            return Err(Error::EmptyFieldPath);
        }

        Self::try_from_segments(path.split('.').map(FieldPathSegment::from))
    }

    pub fn try_from_segments<I, S>(segments: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<FieldPathSegment>,
    {
        let segments = segments.into_iter().map(Into::into).collect::<Vec<_>>();

        if segments.is_empty() {
            return Err(Error::EmptyFieldPath);
        }

        if let Some((index, _)) = segments
            .iter()
            .enumerate()
            .find(|(_, segment)| segment.is_empty())
        {
            return Err(Error::EmptyFieldPathSegment { index });
        }

        Ok(Self {
            segments: segments.into(),
        })
    }

    #[must_use]
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.segments.len()
    }

    #[must_use]
    pub fn first(&self) -> &FieldPathSegment {
        self.segments
            .first()
            .expect("a valid field path always contains a segment")
    }

    #[must_use]
    pub fn iter(&self) -> Iter<'_> {
        Iter {
            inner: self.segments.iter(),
        }
    }

    #[must_use]
    pub fn resolve<'document>(&self, document: &'document Document) -> ResolvedValue<'document> {
        let mut segments = self.segments.iter();
        let first = segments
            .next()
            .expect("a valid field path always contains a segment");

        let Some(mut current) = document.get(first.as_str()) else {
            return ResolvedValue::Missing;
        };

        for segment in segments {
            let Some(object) = current.as_object() else {
                return ResolvedValue::Missing;
            };

            let Some(value) = object.get(segment.as_str()) else {
                return ResolvedValue::Missing;
            };

            current = value;
        }
        ResolvedValue::Present(current)
    }

    #[must_use]
    pub fn resolve_value<'document>( &self, document: &'document Document, ) -> Option<&'document Value> {
        self.resolve(document).into_option()
    }
}

impl fmt::Debug for FieldPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FieldPath")
            .field("segments", &self.segments)
            .finish()
    }
}

impl fmt::Display for FieldPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut segments = self.segments.iter();

        if let Some(first) = segments.next() {
            formatter.write_str(first.as_str())?;
        }

        for segment in segments {
            formatter.write_str(".")?;
            formatter.write_str(segment.as_str())?;
        }

        Ok(())
    }
}

impl std::str::FromStr for FieldPath {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

impl TryFrom<String> for FieldPath {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::parse(&value)
    }
}

impl From<FieldPathSegment> for FieldPath {
    fn from(segment: FieldPathSegment) -> Self {
        assert!(
            !segment.is_empty(),
            "a field path segment used directly must not be empty",
        );

        Self {
            segments: vec![segment].into(),
        }
    }
}

impl TryFrom<Vec<FieldPathSegment>> for FieldPath {
    type Error = Error;

    fn try_from(segments: Vec<FieldPathSegment>) -> Result<Self> {
        Self::try_from_segments(segments)
    }
}

impl<'a> IntoIterator for &'a FieldPath {
    type Item = &'a FieldPathSegment;
    type IntoIter = Iter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ResolvedValue<'document> {
    Present(&'document Value),
    Missing,
}

impl<'document> ResolvedValue<'document> {
    #[must_use]
    pub const fn into_option(self) -> Option<&'document Value> {
        match self {
            Self::Present(value) => Some(value),
            Self::Missing => None,
        }
    }
}

impl<'document> From<ResolvedValue<'document>> for Option<&'document Value> {
    fn from(value: ResolvedValue<'document>) -> Self {
        value.into_option()
    }
}

/// Itérateur sur les segments d'un chemin.
#[derive(Debug, Clone)]
pub struct Iter<'a> {
    inner: slice::Iter<'a, FieldPathSegment>,
}

impl<'a> Iterator for Iter<'a> {
    type Item = &'a FieldPathSegment;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl DoubleEndedIterator for Iter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.inner.next_back()
    }
}

impl ExactSizeIterator for Iter<'_> {
    #[inline]
    fn len(&self) -> usize {
        self.inner.len()
    }
}

impl FusedIterator for Iter<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    fn user_document() -> Document {
        let address = Document::from_fields([
            ("city", Value::from("Paris")),
            ("country", Value::from("FR")),
            ("postal_code", Value::Null),
        ]);

        Document::from_fields([
            ("name", Value::from("Tom")),
            ("age", Value::from(21_i64)),
            ("nickname", Value::Null),
            ("address", Value::from(address)),
        ])
    }

    #[test] fn segment_preserves_its_text() { let segment = FieldPathSegment::new("address"); assert_eq!(segment.as_str(), "address"); assert_eq!(segment.to_string(), "address"); }
    #[test] fn parse_accepts_a_single_segment() { let path = FieldPath::parse("name").expect("a single segment must be valid"); assert_eq!(path.len(), 1); assert_eq!(path.first().as_str(), "name"); assert_eq!(path.to_string(), "name"); }
    #[test] fn parse_accepts_nested_segments() { let path = FieldPath::parse("address.city").expect("the path must be valid"); assert_eq!(path.len(), 2); assert_eq!(path.iter().map(FieldPathSegment::as_str).collect::<Vec<_>>(), ["address", "city"]); assert_eq!(path.to_string(), "address.city"); }
    #[test] fn parse_rejects_an_empty_path() { let error = FieldPath::parse("").expect_err("an empty path must be rejected"); assert_eq!(error, Error::EmptyFieldPath); }
    #[test] fn parse_rejects_an_empty_first_segment() { let error = FieldPath::parse(".city").expect_err("an empty first segment must be rejected"); assert_eq!(error, Error::EmptyFieldPathSegment { index: 0 }); }
    #[test] fn parse_rejects_an_empty_middle_segment() { let error = FieldPath::parse("address..city") .expect_err("an empty middle segment must be rejected"); assert_eq!(error, Error::EmptyFieldPathSegment { index: 1 }); }
    #[test] fn parse_rejects_an_empty_last_segment() { let error = FieldPath::parse("address.").expect_err("an empty last segment must be rejected"); assert_eq!(error, Error::EmptyFieldPathSegment { index: 1 }); }
    #[test] fn construction_rejects_an_empty_segment_collection() { let segments: Vec<FieldPathSegment> = Vec::new(); let error = FieldPath::try_from_segments(segments) .expect_err("an empty collection must be rejected"); assert_eq!(error, Error::EmptyFieldPath); }
    #[test] fn construction_rejects_a_programmatic_empty_segment() { let error = FieldPath::try_from_segments([ FieldPathSegment::new("address"), FieldPathSegment::new(""), ]) .expect_err("an empty segment must be rejected"); assert_eq!(error, Error::EmptyFieldPathSegment { index: 1 }); }
    #[test] fn iteration_preserves_segment_order() { let path = FieldPath::parse("user.address.city").expect("the path must be valid"); let segments = path .iter() .map(FieldPathSegment::as_str) .collect::<Vec<_>>(); assert_eq!(segments, vec!["user", "address", "city"]); }
    #[test] fn resolve_finds_a_top_level_value() { let document = user_document(); let path = FieldPath::parse("name").expect("the path must be valid"); assert_eq!( path.resolve(&document), ResolvedValue::Present(&Value::from("Tom")) ); }
    #[test] fn resolve_finds_a_nested_value() { let document = user_document(); let path = FieldPath::parse("address.city").expect("the path must be valid"); assert_eq!( path.resolve(&document), ResolvedValue::Present(&Value::from("Paris")) ); }
    #[test] fn resolve_returns_missing_for_an_absent_top_level_field() { let document = user_document(); let path = FieldPath::parse("missing").expect("the path must be valid"); assert_eq!(path.resolve(&document), ResolvedValue::Missing); }
    #[test] fn resolve_returns_missing_for_an_absent_nested_field() { let document = user_document(); let path = FieldPath::parse("address.missing").expect("the path must be valid"); assert_eq!(path.resolve(&document), ResolvedValue::Missing); }
    #[test] fn resolve_returns_missing_when_an_intermediate_value_is_not_an_object() { let document = user_document(); let path = FieldPath::parse("name.first").expect("the path must be valid"); assert_eq!(path.resolve(&document), ResolvedValue::Missing); }
    #[test] fn resolve_distinguishes_null_from_missing() { let document = user_document(); let null_path = FieldPath::parse("nickname").expect("the path must be valid"); let missing_path = FieldPath::parse("unknown").expect("the path must be valid"); let null_value = null_path.resolve(&document); let missing_value = missing_path.resolve(&document); assert_eq!(null_value, ResolvedValue::Present(&Value::Null)); assert_eq!(missing_value, ResolvedValue::Missing); }
    #[test] fn resolve_detects_nested_null() { let document = user_document(); let path = FieldPath::parse("address.postal_code").expect("the path must be valid"); let resolved = path.resolve(&document); assert_eq!(resolved, ResolvedValue::Present(&Value::Null)); }
    #[test] fn resolve_stops_when_null_is_intermediate() { let document = user_document(); let path = FieldPath::parse("nickname.value").expect("the path must be valid"); assert_eq!(path.resolve(&document), ResolvedValue::Missing); }
    #[test] fn resolve_value_returns_an_option() { let document = user_document(); let city = FieldPath::parse("address.city").expect("the path must be valid"); let missing = FieldPath::parse("address.missing").expect("the path must be valid"); assert_eq!(city.resolve_value(&document), Some(&Value::from("Paris"))); assert_eq!(missing.resolve_value(&document), None); }
    #[test] fn segment_can_form_a_single_segment_path() { let path = FieldPath::from(FieldPathSegment::new("name")); assert_eq!(path.len(), 1); assert_eq!(path.to_string(), "name"); }
    #[test] fn try_from_string_parses_a_path() { let path = FieldPath::try_from(String::from("address.city")).expect("the path must be valid"); assert_eq!(path.to_string(), "address.city"); }
    #[test] fn field_path_is_send_and_sync() { fn assert_send_and_sync<T: Send + Sync>() {} assert_send_and_sync::<FieldPath>(); }
}
