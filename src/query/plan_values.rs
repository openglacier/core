#![cfg_attr(rustfmt, rustfmt_skip)]
//! Values the planner validates and plans carry: collection names, sort
//! keys, insert documents, pivot specifications, set assignments.

use std::{fmt, sync::Arc};

use super::{Expression, ExpressionFieldPath};
use crate::{Document, Number, Value};

use crate::query::ast::{ObjectAst, ObjectKeyAst, ValueAst};
use crate::query::parser::parse_value_source;

/// Result of validating those values.
pub type PlanValueResult<T> = std::result::Result<T, PlanValueError>;

/// Validated collection name.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CollectionName {
    segments: Arc<[Arc<str>]>,
}

impl CollectionName {
    pub fn parse(name: impl AsRef<str>) -> PlanValueResult<Self> {
        let name = name.as_ref();

        if name.is_empty() {
            return Err(PlanValueError::EmptyCollectionName);
        }

        let mut segments = Vec::new();

        for (index, segment) in name.split('.').enumerate() {
            if segment.is_empty() {
                return Err(PlanValueError::EmptyCollectionSegment { index });
            }

            validate_identifier(segment, IdentifierContext::CollectionSegment(index))?;
            segments.push(Arc::<str>::from(segment));
        }

        Ok(Self {
            segments: Arc::from(segments),
        })
    }
}

impl fmt::Debug for CollectionName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("CollectionName")
            .field(&self.to_string())
            .finish()
    }
}

impl fmt::Display for CollectionName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, segment) in self.segments.iter().enumerate() {
            if index > 0 {
                formatter.write_str(".")?;
            }
            formatter.write_str(segment)?;
        }
        Ok(())
    }
}

impl std::str::FromStr for CollectionName {
    type Err = PlanValueError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl TryFrom<String> for CollectionName {
    type Error = PlanValueError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

crate::helpers::named! {
/// Sort order for one key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum SortDirection {
    #[default]
    Ascending => "asc",
    Descending => "desc",
}
}

/// One typed sort key.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SortKey {
    pub(crate) field: ExpressionFieldPath,
    pub(crate) direction: SortDirection,
}

impl SortKey {
    #[must_use]
    #[inline]
    pub const fn field(&self) -> &ExpressionFieldPath {
        &self.field
    }

    #[must_use]
    #[inline]
    pub const fn new(field: ExpressionFieldPath, direction: SortDirection) -> Self {
        Self { field, direction }
    }

    #[must_use]
    pub const fn ascending(field: ExpressionFieldPath) -> Self {
        Self::new(field, SortDirection::Ascending)
    }
}

/// Typed document accepted by `insert`, `_id` included when given.
#[derive(Clone, Debug, PartialEq)]
pub struct InsertDocument {
    document: Arc<Document>,
}

impl InsertDocument {
    pub fn parse(source: impl AsRef<str>) -> PlanValueResult<Self> {
        let source = crate::helpers::non_empty_text(
            source.as_ref(),
            || PlanValueError::EmptyInsertSpecification,
        )?;
        let value = parse_value_source(source)
            .map_err(|error| PlanValueError::InvalidInsertDocument { message: error.to_string().into() })?;
        let ValueAst::Object(object) = value else {
            return Err(PlanValueError::InsertDocumentMustBeObject);
        };
        Ok(Self { document: Arc::new(document_from_ast(&object, source, insert_number)?) })
    }

    #[must_use]
    pub fn document(&self) -> &Document {
        &self.document
    }
}

/// The value a literal (`[…]`, `{…}` with bare or quoted keys, scalars)
/// denotes, numbers read as by a value coercion.
pub(crate) fn value_from_source(source: &str) -> PlanValueResult<Value> {
    let source = crate::helpers::non_empty_text(source, || PlanValueError::EmptyValueSource)?;
    let value = parse_value_source(source).map_err(|error| PlanValueError::InvalidValue { message: error.to_string().into() })?;
    value_from_ast(&value, source, |text| {
        crate::model::parse_number_value(text).map(Value::Number).map_err(|error| PlanValueError::InvalidValue { message: format!("invalid number {text:?}: {error}").into() })
    })
}

/// An `insert` number: a non-negative integer is unsigned, a negative one
/// signed, anything else a float.
fn insert_number(text: &str) -> PlanValueResult<Value> {
    if text.starts_with('-') {
        if let Ok(value) = text.parse::<i64>() {
            return Ok(Number::signed(value).into_value());
        }
    } else if let Ok(value) = text.parse::<u64>() {
        return Ok(Number::unsigned(value).into_value());
    }
    let invalid = |error: String| PlanValueError::InvalidValue { message: format!("number {text:?} cannot be represented: {error}").into() };
    let value = text.parse::<f64>().map_err(|error| invalid(error.to_string()))?;
    Number::float(value).map(Number::into_value).map_err(|error| invalid(error.to_string()))
}

crate::helpers::named! {
/// Supported pivot aggregation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PivotAggregate {
    Sum => "sum",
    First => "first",
    Last => "last",
    Count => "count",
    Average => "avg",
    Minimum => "min",
    Maximum => "max",
    /// `first … by <order>` of a compound `group`: the value of the row of
    /// smallest order.
    FirstBy => "firstby",
    /// `last … by <order>`: the value of the row of largest order.
    LastBy => "lastby",
    /// `list`: the array of the values of the group's rows, in input order.
    List => "list",
}
}

/// One pivot measure.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PivotValue {
    pub(crate) field: ExpressionFieldPath,
    pub(crate) aggregate: PivotAggregate,
    alias: Option<Arc<str>>,
}

impl PivotValue {
    #[must_use]
    #[inline]
    pub const fn field(&self) -> &ExpressionFieldPath {
        &self.field
    }

    #[must_use]
    pub const fn aggregate(&self) -> PivotAggregate {
        self.aggregate
    }

    #[inline]
    pub fn new(
        field: ExpressionFieldPath,
        aggregate: PivotAggregate,
        alias: Option<impl AsRef<str>>,
    ) -> PlanValueResult<Self> {
        let alias = normalize_optional_identifier(alias, IdentifierContext::PivotAlias)?;
        Ok(Self {
            field,
            aggregate,
            alias,
        })
    }

    #[must_use]
    pub fn alias(&self) -> Option<&str> {
        self.alias.as_deref()
    }

    /// Name of the cells this value fills: its alias, else its field's last segment.
    #[must_use]
    pub fn output_name(&self) -> &str {
        self.alias().unwrap_or_else(|| self.field.last())
    }
}

/// Fully resolved pivot contract.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PivotSpecification {
    rows: Arc<[ExpressionFieldPath]>,
    columns: Arc<[ExpressionFieldPath]>,
    values: Arc<[PivotValue]>,
}

impl PivotSpecification {
    pub fn new<R, C, V>(rows: R, columns: C, values: V) -> PlanValueResult<Self>
    where
        R: IntoIterator<Item = ExpressionFieldPath>,
        C: IntoIterator<Item = ExpressionFieldPath>,
        V: IntoIterator<Item = PivotValue>,
    {
        let rows = rows.into_iter().collect::<Vec<_>>();
        let columns = columns.into_iter().collect::<Vec<_>>();
        let values = values.into_iter().collect::<Vec<_>>();

        validate_unique_fields(&rows, FieldListContext::PivotRows)?;
        validate_unique_fields(&columns, FieldListContext::PivotColumns)?;
        validate_pivot_values(&values)?;
        validate_disjoint_fields(&rows, &columns)?;

        Ok(Self {
            rows: Arc::from(rows),
            columns: Arc::from(columns),
            values: Arc::from(values),
        })
    }

    #[must_use]
    pub fn rows(&self) -> &[ExpressionFieldPath] {
        self.rows.as_ref()
    }

    #[must_use]
    pub fn columns(&self) -> &[ExpressionFieldPath] {
        self.columns.as_ref()
    }

    #[must_use]
    pub fn values(&self) -> &[PivotValue] {
        self.values.as_ref()
    }
}

/// One field assignment: the value of an expression (`set`), or none, the field removed (`unset`).
#[derive(Clone, Debug, PartialEq)]
pub struct SetAssignment {
    pub(crate) field: ExpressionFieldPath,
    value: Option<Expression>,
}

impl SetAssignment {
    #[must_use]
    #[inline]
    pub const fn new(field: ExpressionFieldPath, value: Expression) -> Self {
        Self { field, value: Some(value) }
    }

    /// The field removed from the document (`unset`).
    #[must_use]
    pub const fn remove(field: ExpressionFieldPath) -> Self {
        Self { field, value: None }
    }

    /// The value assigned, `None` when the field is removed.
    #[must_use]
    pub const fn value(&self) -> Option<&Expression> {
        self.value.as_ref()
    }
}

crate::helpers::described! {
/// Logical-plan validation error.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PlanValueError {
    EmptyCollectionName => "collection name must not be empty",
    EmptyCollectionSegment { index: usize } => "collection-name segment {index} must not be empty",
    InvalidIdentifierStart { context: IdentifierContext, character: char } => "{context} must start with an alphabetic character or '_', found {character:?}",
    InvalidIdentifierCharacter { context: IdentifierContext, index: usize, character: char } => "invalid character {character:?} at byte index {index} in {context}",
    EmptyFieldList { context: FieldListContext } => "{context} operator requires at least one field",
    DuplicateField { context: FieldListContext, field: ExpressionFieldPath } => "{context} operator uses field {field:?} more than once",
    EmptyInsertSpecification => "insert specification must not be empty",
    InvalidInsertDocument { message: Arc<str> } => "invalid insert document: {message}",
    InsertDocumentMustBeObject => "insert document must be an object value",
    EmptyValueSource => "value source must not be empty",
    InvalidValue { message: Arc<str> } => "invalid value: {message}",
    InvalidValueSpan => "value contains a span outside its source",
    InvalidStringLiteral { message: Arc<str> } => "invalid string literal: {message}",
    DuplicateObjectField { name: Arc<str> } => "object contains duplicate field {name:?}",
    DuplicatePivotValue { field: ExpressionFieldPath } => "pivot uses value field {field:?} more than once",
    DuplicatePivotAlias { alias: Arc<str> } => "pivot uses alias {alias:?} more than once",
    OverlappingPivotAxis { field: ExpressionFieldPath } => "pivot field {field:?} is used by both rows and columns",
}
}

impl std::error::Error for PlanValueError {}

crate::helpers::described! {
/// Identifier location used in diagnostics.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IdentifierContext {
    CollectionSegment(index: usize) => "collection-name segment {index}",
    PivotAlias => "pivot alias",
}
}

crate::helpers::named! {
/// Context for a list of field paths.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FieldListContext {
    PivotRows => "pivot rows",
    PivotColumns => "pivot columns",
    PivotValues => "pivot values",
}
}

fn validate_identifier(identifier: &str, context: IdentifierContext) -> PlanValueResult<()> {
    let mut characters = identifier.char_indices();
    let Some((_, first)) = characters.next() else {
        return match context {
            IdentifierContext::PivotAlias => Err(PlanValueError::InvalidIdentifierStart { context, character: '\0' }),
            IdentifierContext::CollectionSegment(_) => Err(PlanValueError::EmptyCollectionName),
        };
    };

    if !crate::helpers::is_identifier_start(first) {
        return Err(PlanValueError::InvalidIdentifierStart { context, character: first });
    }

    for (index, character) in characters {
        if !crate::helpers::is_identifier_continue(character) {
            return Err(PlanValueError::InvalidIdentifierCharacter { context, index, character });
        }
    }

    Ok(())
}

fn validate_optional_unique_fields( fields: &[ExpressionFieldPath], context: FieldListContext, ) -> PlanValueResult<()> {
    for (index, field) in fields.iter().enumerate() {
        if fields[..index].iter().any(|previous| previous == field) {
            return Err(PlanValueError::DuplicateField { context, field: field.clone() });
        }
    }
    Ok(())
}

fn validate_unique_fields( fields: &[ExpressionFieldPath], context: FieldListContext, ) -> PlanValueResult<()> {
    if fields.is_empty() {
        return Err(PlanValueError::EmptyFieldList { context });
    }
    validate_optional_unique_fields(fields, context)
}

fn validate_pivot_values(values: &[PivotValue]) -> PlanValueResult<()> {
    if values.is_empty() {
        return Err(PlanValueError::EmptyFieldList { context: FieldListContext::PivotValues });
    }
    // Each value names its cells: two values with the same name would share them.
    for (index, value) in values.iter().enumerate() {
        let Some(previous) = values[..index]
            .iter()
            .find(|previous| previous.output_name() == value.output_name())
        else {
            continue;
        };
        return Err(match (previous.alias(), value.alias()) {
            (None, None) if previous.field == value.field => PlanValueError::DuplicatePivotValue { field: value.field.clone() },
            _ => PlanValueError::DuplicatePivotAlias { alias: value.output_name().into() },
        });
    }
    Ok(())
}

fn validate_disjoint_fields( rows: &[ExpressionFieldPath], columns: &[ExpressionFieldPath], ) -> PlanValueResult<()> {
    for field in rows {
        if columns.iter().any(|column| column == field) {
            return Err(PlanValueError::OverlappingPivotAxis { field: field.clone() });
        }
    }
    Ok(())
}

fn normalize_optional_identifier<A>(
    value: Option<A>,
    context: IdentifierContext,
) -> PlanValueResult<Option<Arc<str>>>
where
    A: AsRef<str>,
{
    match value {
        Some(value) => {
            let value = value.as_ref().trim();
            if value.is_empty() {
                return Ok(None);
            }
            validate_identifier(value, context)?;
            Ok(Some(Arc::from(value)))
        }
        None => Ok(None),
    }
}

fn document_from_ast(object: &ObjectAst, source: &str, number: fn(&str) -> PlanValueResult<Value>) -> PlanValueResult<Document> {
    let mut document = Document::new();
    for field in &object.fields {
        let name = object_key_text(field.key, source)?;
        if document.insert(name.as_ref(), value_from_ast(&field.value, source, number)?).is_some() {
            return Err(PlanValueError::DuplicateObjectField { name });
        }
    }
    Ok(document)
}

fn value_from_ast(value: &ValueAst, source: &str, number: fn(&str) -> PlanValueResult<Value>) -> PlanValueResult<Value> {
    match value {
        ValueAst::String(value) => Ok(Value::string(decode_string_literal(value.text(source).ok_or(PlanValueError::InvalidValueSpan)?)?)),
        ValueAst::Number(value) => number(value.text(source).ok_or(PlanValueError::InvalidValueSpan)?),
        ValueAst::Boolean(value) => Ok(Value::bool(value.value())),
        ValueAst::Null(_) => Ok(Value::null()),
        ValueAst::Identifier(value) => Ok(Value::string(value.text(source).ok_or(PlanValueError::InvalidValueSpan)?)),
        ValueAst::Array(value) => value
            .values()
            .iter()
            .map(|value| value_from_ast(value, source, number))
            .collect::<PlanValueResult<Vec<_>>>()
            .map(Value::array),
        ValueAst::Object(value) => document_from_ast(value, source, number).map(Value::object),
    }
}

fn object_key_text(key: ObjectKeyAst, source: &str) -> PlanValueResult<Arc<str>> {
    let text = key
        .text(source)
        .ok_or(PlanValueError::InvalidValueSpan)?;
    match key {
        ObjectKeyAst::Identifier(_) => Ok(Arc::from(text)),
        ObjectKeyAst::String(_) => Ok(Arc::from(decode_string_literal(text)?)),
    }
}

fn decode_string_literal(literal: &str) -> PlanValueResult<String> {
    let inner = literal
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .filter(|_| literal.len() >= 2)
        .ok_or_else(|| PlanValueError::InvalidStringLiteral { message: "expected double-quoted string".into() })?;
    super::syntax::unescape_string(inner).map_err(|character| {
        PlanValueError::InvalidStringLiteral { message: format!("unsupported escape sequence \\{character}").into() }
    })
}

#[cfg(test)]
mod tests {
    impl super::SortKey { pub(crate) const fn descending(field: ExpressionFieldPath) -> Self { Self::new(field, SortDirection::Descending) } }
    use super::*;

    #[test] fn validates_nested_insert_object() { let document = InsertDocument::parse( "{\n                _id: \"u1\",\n                active: true,\n                tags: [\"rust\", \"database\"],\n                address: {city: \"Paris\"},\n            }", ) .unwrap(); assert_eq!(document.document().len(), 4); }
    #[test] fn rejects_non_object_insert_values() { assert!(matches!( InsertDocument::parse(r#""Alice""#).unwrap_err(), PlanValueError::InsertDocumentMustBeObject )); assert!(matches!( InsertDocument::parse("[{name: \"Alice\"}]") .unwrap_err(), PlanValueError::InsertDocumentMustBeObject )); }
    #[test] fn rejects_malformed_insert_document() { assert!(matches!( InsertDocument::parse(r#"{name "Alice"}"#) .unwrap_err(), PlanValueError::InvalidInsertDocument { .. } )); }
}
