#![cfg_attr(rustfmt, rustfmt_skip)]
//! Query abstract syntax tree.

use std::fmt;
use std::slice;

use super::Span;

pub trait Spanned {
    fn span(&self) -> Span;
}

crate::helpers::named! {
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SourceKeyword {
    From => "from",
    On => "on",
}
}

macro_rules! span_ast {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident;
        panic = $panic:literal;
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        $vis struct $name {
            span: Span,
        }

        impl $name {
            /// Construit le nœud à partir de son span.
            ///
            /// # Panics
            ///
            /// Panique lorsque le span est vide.
            #[must_use]
            #[inline]
            pub const fn new(span: Span) -> Self {
                assert!(!span.is_empty(), $panic);
                Self { span }
            }

            /// Retourne le texte couvert par le nœud dans la source.
            #[must_use]
            pub fn text(self, source: &str) -> Option<&str> {
                self.span.slice(source)
            }
        }

        impl Spanned for $name {
            #[inline]
            fn span(&self) -> Span {
                self.span
            }
        }
    };
}

span_ast! {
    /// Nom syntaxique présent dans une requête.
    ///
    /// Un nom peut représenter, selon son contexte :
    ///
    /// - une collection ;
    /// - un alias ;
    /// - un stage ;
    /// - un champ ;
    /// - un symbole futur.
    ///
    /// Le contenu reste dans le texte source et est accessible avec [`NameAst::text`].
    pub struct NameAst;
    panic = "name span must not be empty";
}

impl fmt::Display for NameAst {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "name at {}", self.span)
    }
}

span_ast! {
    /// Chaîne littérale présente dans la source.
    ///
    /// Le span contient le littéral complet, guillemets inclus.
    pub struct StringAst;
    panic = "string span must not be empty";
}

span_ast! {
    /// Nombre littéral présent dans la source.
    ///
    /// L'AST ne choisit volontairement aucun type numérique. Le texte exact est
    /// conservé afin que la normalisation décide ultérieurement entre entier,
    /// décimal ou autre représentation.
    pub struct NumberAst;
    panic = "number span must not be empty";
}

/// Booléen littéral.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BooleanAst {
    value: bool,
    span: Span,
}

impl BooleanAst {
    #[must_use]
    #[inline]
    pub const fn new(value: bool, span: Span) -> Self {
        assert!(!span.is_empty(), "boolean span must not be empty");
        Self { value, span }
    }

    #[must_use]
    pub const fn value(self) -> bool {
        self.value
    }
}

impl Spanned for BooleanAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

span_ast! {
    /// Littéral `null`.
    pub struct NullAst;
    panic = "null span must not be empty";
}

/// Clé syntaxique d'un champ d'objet.
///
/// Les clés simples peuvent être écrites comme des identifiants. Les clés
/// contenant des caractères spéciaux restent accessibles sous forme de chaînes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ObjectKeyAst {
    Identifier(NameAst),
    String(StringAst),
}

impl ObjectKeyAst {
    #[must_use]
    pub fn text(self, source: &str) -> Option<&str> {
        match self {
            Self::Identifier(name) => name.text(source),
            Self::String(string) => string.text(source),
        }
    }
}

impl Spanned for ObjectKeyAst {
    #[inline]
    fn span(&self) -> Span {
        match self {
            Self::Identifier(name) => name.span(),
            Self::String(string) => string.span(),
        }
    }
}

/// Valeur syntaxique générique.
///
/// Les objets et tableaux sont récursifs. Les identifiants restent distincts
/// des chaînes afin que les couches suivantes puissent les interpréter comme
/// références, symboles ou valeurs selon leur contexte.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ValueAst {
    String(StringAst),
    Number(NumberAst),
    Boolean(BooleanAst),
    Null(NullAst),
    Identifier(NameAst),
    Array(ArrayAst),
    Object(ObjectAst),
}

impl Spanned for ValueAst {
    #[inline]
    fn span(&self) -> Span {
        match self {
            Self::String(value) => value.span(),
            Self::Number(value) => value.span(),
            Self::Boolean(value) => value.span(),
            Self::Null(value) => value.span(),
            Self::Identifier(value) => value.span(),
            Self::Array(value) => value.span(),
            Self::Object(value) => value.span(),
        }
    }
}

/// Tableau syntaxique récursif.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ArrayAst {
    open_span: Span,
    values: Vec<ValueAst>,
    close_span: Span,
    span: Span,
}

impl ArrayAst {
    /// Construit un tableau.
    ///
    /// Les virgules ne sont pas matérialisées comme nœuds : leur présence reste
    /// conservée dans le texte couvert par `span`.
    #[must_use]
    #[inline]
    pub fn new(open_span: Span, values: Vec<ValueAst>, close_span: Span, span: Span) -> Self {
        assert!(!open_span.is_empty() && !close_span.is_empty(), "array bracket spans must not be empty");
        assert_parts("array", span, std::iter::once(("opening bracket", open_span)).chain(values.iter().map(|value| ("value", value.span()))).chain([("closing bracket", close_span)]));
        Self {
            open_span,
            values,
            close_span,
            span,
        }
    }

    #[must_use]
    pub fn values(&self) -> &[ValueAst] {
        &self.values
    }
}

impl Spanned for ArrayAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

impl<'ast> IntoIterator for &'ast ArrayAst {
    type Item = &'ast ValueAst;
    type IntoIter = slice::Iter<'ast, ValueAst>;

    fn into_iter(self) -> Self::IntoIter {
        self.values.iter()
    }
}

/// Champ syntaxique d'un objet.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ObjectFieldAst {
    pub(crate) key: ObjectKeyAst,
    colon_span: Span,
    pub(crate) value: ValueAst,
    span: Span,
}

impl ObjectFieldAst {
    #[must_use]
    #[inline]
    pub fn new(key: ObjectKeyAst, colon_span: Span, value: ValueAst, span: Span) -> Self {
        assert!(!colon_span.is_empty(), "object field colon span must not be empty");
        assert_parts("object field", span, [("key", key.span()), ("colon", colon_span), ("value", value.span())]);
        Self {
            key,
            colon_span,
            value,
            span,
        }
    }
}

impl Spanned for ObjectFieldAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

/// Objet syntaxique récursif.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ObjectAst {
    open_span: Span,
    pub(crate) fields: Vec<ObjectFieldAst>,
    close_span: Span,
    span: Span,
}

impl ObjectAst {
    /// Construit un objet.
    ///
    /// Les virgules restent représentées indirectement dans le texte couvert par
    /// le span complet. Cela autorise notamment une virgule finale sans alourdir
    /// la représentation sémantique.
    #[must_use]
    #[inline]
    pub fn new(open_span: Span, fields: Vec<ObjectFieldAst>, close_span: Span, span: Span) -> Self {
        assert!(!open_span.is_empty() && !close_span.is_empty(), "object brace spans must not be empty");
        assert_parts("object", span, std::iter::once(("opening brace", open_span)).chain(fields.iter().map(|field| ("field", field.span()))).chain([("closing brace", close_span)]));
        Self {
            open_span,
            fields,
            close_span,
            span,
        }
    }
}

impl Spanned for ObjectAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

impl<'ast> IntoIterator for &'ast ObjectAst {
    type Item = &'ast ObjectFieldAst;
    type IntoIter = slice::Iter<'ast, ObjectFieldAst>;

    fn into_iter(self) -> Self::IntoIter {
        self.fields.iter()
    }
}

/// Alias syntaxique d'une source.
///
/// Exemple :
///
/// ```text
/// on users as u
///          ^^^^
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SourceAliasAst {
    as_span: Span,
    name: NameAst,
    span: Span,
}

impl SourceAliasAst {
    /// Construit un alias de source.
    ///
    /// `span` doit couvrir le mot-clé `as` et le nom de l'alias.
    ///
    /// # Panics
    ///
    /// Panique lorsque les spans sont incohérents.
    #[must_use]
    #[inline]
    pub fn new(as_span: Span, name: NameAst, span: Span) -> Self {
        assert!(!as_span.is_empty(), "source alias `as` span must not be empty");
        assert_parts("source alias", span, [("`as` span", as_span), ("alias name", name.span)]);
        Self {
            as_span,
            name,
            span,
        }
    }

    #[must_use]
    pub fn name_text(self, source: &str) -> Option<&str> {
        self.name.text(source)
    }
}

impl Spanned for SourceAliasAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

/// Lecture temporelle d'une source.
///
/// ```text
/// on orders as of "2026-09-01T00:00:00Z"
///           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^
/// on orders history
///           ^^^^^^^
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SourceTemporalAst {
    /// `as of <valeur>` : une chaîne (date ISO 8601) ou un nombre (génération).
    AsOf { value: Span, number: bool, span: Span },
    /// `history` : toutes les versions stockées de la collection.
    History { span: Span },
}

impl Spanned for SourceTemporalAst {
    #[inline]
    fn span(&self) -> Span {
        match self {
            Self::AsOf { span, .. } | Self::History { span } => *span,
        }
    }
}

/// Source syntaxique d'un pipeline.
///
/// Exemples :
///
/// ```text
/// from users
/// on orders
/// on users as u
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SourceAst {
    keyword: SourceKeyword,
    keyword_span: Span,
    collection: NameAst,
    alias: Option<SourceAliasAst>,
    temporal: Option<SourceTemporalAst>,
    span: Span,
}

impl SourceAst {
    /// Construit une source sans alias.
    #[must_use]
    #[inline]
    pub fn new( keyword: SourceKeyword, keyword_span: Span, collection: NameAst, span: Span, ) -> Self {
        Self::build(keyword, keyword_span, collection, None, span)
    }

    /// Construit une source avec alias.
    #[must_use]
    pub fn with_alias( keyword: SourceKeyword, keyword_span: Span, collection: NameAst, alias: SourceAliasAst, span: Span, ) -> Self {
        Self::build(keyword, keyword_span, collection, Some(alias), span)
    }

    fn build( keyword: SourceKeyword, keyword_span: Span, collection: NameAst, alias: Option<SourceAliasAst>, span: Span, ) -> Self {
        assert!(!keyword_span.is_empty(), "source keyword span must not be empty");
        assert_parts("source", span, [("keyword span", keyword_span), ("collection span", collection.span)].into_iter().chain(alias.map(|alias| ("alias span", alias.span))));
        Self {
            keyword,
            keyword_span,
            collection,
            alias,
            temporal: None,
            span,
        }
    }

    /// Ajoute une lecture temporelle (`as of …`, `history`) placée entre la
    /// collection et l'alias éventuel.
    ///
    /// # Panics
    ///
    /// Panique lorsque la lecture temporelle sort du span de la source.
    #[must_use]
    pub fn with_temporal(mut self, temporal: SourceTemporalAst) -> Self {
        assert!(
            self.span.contains_span(temporal.span()),
            "source span must contain temporal span",
        );
        self.temporal = Some(temporal);
        self
    }

    #[must_use]
    pub const fn temporal(self) -> Option<SourceTemporalAst> {
        self.temporal
    }

    #[must_use]
    pub fn collection_name(self, source: &str) -> Option<&str> {
        self.collection.text(source)
    }

    #[must_use]
    pub const fn alias(self) -> Option<SourceAliasAst> {
        self.alias
    }

    #[must_use]
    pub fn alias_name(self, source: &str) -> Option<&str> {
        self.alias.and_then(|alias| alias.name_text(source))
    }
}

impl Spanned for SourceAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

/// Fermeture syntaxique d'un sous-pipeline.
///
/// La forme canonique est `| end`. Ce nœud ferme le sous-pipeline courant mais
/// n'est pas lui-même un stage métier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct EndAst {
    pipe_span: Span,
    keyword_span: Span,
    span: Span,
}

impl EndAst {
    #[must_use]
    #[inline]
    pub fn new(pipe_span: Span, keyword_span: Span, span: Span) -> Self {
        assert!(!pipe_span.is_empty() && !keyword_span.is_empty(), "end pipe and keyword spans must not be empty");
        assert_parts("end", span, [("pipe span", pipe_span), ("keyword span", keyword_span)]);
        Self {
            pipe_span,
            keyword_span,
            span,
        }
    }
}

impl Spanned for EndAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

/// Sous-pipeline syntaxique contenu par un stage composé.
///
/// Le sous-pipeline contient zéro ou plusieurs stages et se termine toujours par
/// un [`EndAst`]. Il ne possède pas de source structurelle propre : une forme
/// telle que `| on archived_users` dans un `union` reste un stage générique que
/// la normalisation spécialisée interprétera ensuite.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SubPipelineAst {
    stages: Vec<StageAst>,
    pub(crate) end: EndAst,
    span: Span,
}

impl SubPipelineAst {
    #[must_use]
    #[inline]
    pub fn new(stages: Vec<StageAst>, end: EndAst, span: Span) -> Self {
        assert_parts("sub-pipeline", span, stages.iter().map(|stage| ("stage", stage.span())).chain([("end", end.span())]));
        Self { stages, end, span }
    }

    #[must_use]
    pub fn stage(&self, index: usize) -> Option<&StageAst> {
        self.stages.get(index)
    }

    #[must_use]
    pub const fn stage_count(&self) -> usize {
        self.stages.len()
    }
}

impl Spanned for SubPipelineAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

impl<'ast> IntoIterator for &'ast SubPipelineAst {
    type Item = &'ast StageAst;
    type IntoIter = slice::Iter<'ast, StageAst>;

    fn into_iter(self) -> Self::IntoIter {
        self.stages.iter()
    }
}

/// Stage syntaxique générique.
///
/// L'AST conserve le séparateur `|`, le nom, la zone brute des arguments,
/// l'en-tête, l'éventuel sous-pipeline et le span complet.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StageAst {
    pub(crate) pipe_span: Span,
    name: NameAst,
    pub(crate) arguments_span: Span,
    pub(crate) header_span: Span,
    subpipeline: Option<SubPipelineAst>,
    span: Span,
}

impl StageAst {
    /// Construit un stage simple sans sous-pipeline.
    #[must_use]
    #[inline]
    pub fn new(pipe_span: Span, name: NameAst, arguments_span: Span, span: Span) -> Self {
        Self::validate_header(pipe_span, name, arguments_span, span);
        Self {
            pipe_span,
            name,
            arguments_span,
            header_span: span,
            subpipeline: None,
            span,
        }
    }

    /// Construit un stage composé possédant un sous-pipeline.
    #[must_use]
    pub fn with_subpipeline( pipe_span: Span, name: NameAst, arguments_span: Span, header_span: Span, subpipeline: SubPipelineAst, span: Span, ) -> Self {
        Self::validate_header(pipe_span, name, arguments_span, header_span);
        assert_parts("composite stage", span, [("header span", header_span), ("sub-pipeline span", subpipeline.span())]);
        Self {
            pipe_span,
            name,
            arguments_span,
            header_span,
            subpipeline: Some(subpipeline),
            span,
        }
    }

    fn validate_header(pipe_span: Span, name: NameAst, arguments_span: Span, header_span: Span) {
        assert!(!pipe_span.is_empty(), "stage pipe span must not be empty");
        assert_parts("stage header", header_span, [("pipe span", pipe_span), ("name span", name.span), ("arguments span", arguments_span)]);
    }

    #[must_use]
    pub fn name_text<'source>(&self, source: &'source str) -> Option<&'source str> {
        self.name.text(source)
    }

    #[must_use]
    pub fn arguments_text<'source>(&self, source: &'source str) -> Option<&'source str> {
        self.arguments_span.slice(source)
    }

    #[must_use]
    pub const fn subpipeline(&self) -> Option<&SubPipelineAst> {
        self.subpipeline.as_ref()
    }
}

impl Spanned for StageAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

/// Pipeline syntaxique complet.
///
/// Un pipeline racine possède exactement une source et zéro ou plusieurs
/// stages. Les sous-pipelines sont portés récursivement par les stages composés.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PipelineAst {
    pub(crate) source: SourceAst,
    pub(crate) stages: Vec<StageAst>,
    span: Span,
}

impl PipelineAst {
    #[must_use]
    #[inline]
    pub fn new(source: SourceAst, stages: Vec<StageAst>, span: Span) -> Self {
        assert_parts("pipeline", span, std::iter::once(("source span", source.span())).chain(stages.iter().map(|stage| ("stage", stage.span()))));
        Self {
            source,
            stages,
            span,
        }
    }

    #[must_use]
    pub fn stage(&self, index: usize) -> Option<&StageAst> {
        self.stages.get(index)
    }

    #[must_use]
    pub const fn stage_count(&self) -> usize {
        self.stages.len()
    }
}

impl Spanned for PipelineAst {
    #[inline]
    fn span(&self) -> Span {
        self.span
    }
}

impl<'ast> IntoIterator for &'ast PipelineAst {
    type Item = &'ast StageAst;
    type IntoIter = slice::Iter<'ast, StageAst>;

    fn into_iter(self) -> Self::IntoIter {
        self.stages.iter()
    }
}

/// Panics unless the `parts` of a `node`, each named, lie within its `span`, each ending before the next starts.
#[track_caller]
fn assert_parts<'a>(node: &str, span: Span, parts: impl IntoIterator<Item = (&'a str, Span)>) {
    let mut previous: Option<(&str, Span)> = None;
    for (name, part) in parts {
        assert!(span.contains_span(part), "{node} span must contain {name}");
        if let Some((before, earlier)) = previous {
            assert!(earlier.end() <= part.start(), "{node} {}", if before == name { format!("{name}s must be ordered") } else { format!("{before} must precede {name}") });
        }
        previous = Some((name, part));
    }
}

#[cfg(test)]
mod tests {
    impl super::ArrayAst { pub(crate) const fn is_empty(&self) -> bool { self.values.is_empty() } pub(crate) const fn len(&self) -> usize { self.values.len() } pub(crate) fn value(&self, index: usize) -> Option<&ValueAst> { self.values.get(index) } }
    impl super::EndAst { pub(crate) const fn keyword_span(self) -> Span { self.keyword_span } pub(crate) const fn pipe_span(self) -> Span { self.pipe_span } pub(crate) fn text(self, source: &str) -> Option<&str> { self.span.slice(source) } }
    impl super::ObjectAst { pub(crate) fn field(&self, index: usize) -> Option<&ObjectFieldAst> { self.fields.get(index) } pub(crate) const fn is_empty(&self) -> bool { self.fields.is_empty() } pub(crate) const fn len(&self) -> usize { self.fields.len() } }
    impl super::ObjectKeyAst { pub(crate) const fn is_string(self) -> bool { matches!(self, Self::String(_)) } }
    impl super::PipelineAst { pub(crate) fn into_parts(self) -> (SourceAst, Vec<StageAst>) { (self.source, self.stages) } pub(crate) fn text<'source>(&self, source: &'source str) -> Option<&'source str> { self.span.slice(source) } }
    impl super::SourceAst { pub(crate) const fn collection(self) -> NameAst { self.collection } pub(crate) const fn keyword(self) -> SourceKeyword { self.keyword } pub(crate) const fn keyword_span(self) -> Span { self.keyword_span } }
    impl super::SubPipelineAst { pub(crate) fn empty(end: EndAst) -> Self { Self { stages: Vec::new(), span: end.span(), end, } } pub(crate) const fn is_empty(&self) -> bool { self.stages.is_empty() } }
    impl super::ValueAst { pub(crate) const fn is_array(&self) -> bool { matches!(self, Self::Array(_)) } pub(crate) const fn is_object(&self) -> bool { matches!(self, Self::Object(_)) } pub(crate) fn text<'source>(&self, source: &'source str) -> Option<&'source str> { self.span().slice(source) } }
    impl super::PipelineAst { pub(crate) const fn is_source_only(&self) -> bool { self.stages.is_empty() } pub(crate) fn source_only(source: SourceAst) -> Self { Self { span: source.span(), source, stages: Vec::new(), } } }
    impl super::StageAst { pub(crate) const fn has_arguments(&self) -> bool { !self.arguments_span.is_empty() } }
    impl super::ObjectFieldAst { pub(crate) fn key_text<'source>(&self, source: &'source str) -> Option<&'source str> { self.key.text(source) } }
    use super::*;

    #[inline]
    fn name(start: usize, end: usize) -> NameAst {
        NameAst::new(Span::new(start, end))
    }

    fn users_source() -> SourceAst {
        SourceAst::new(
            SourceKeyword::From,
            Span::new(0, 4),
            name(5, 10),
            Span::new(0, 10),
        )
    }

    #[test] fn source_keyword_has_stable_text() { assert_eq!(SourceKeyword::From.as_str(), "from"); assert_eq!(SourceKeyword::On.as_str(), "on"); assert_eq!(SourceKeyword::From.to_string(), "from"); assert_eq!(SourceKeyword::On.to_string(), "on"); }
    #[test] fn creates_name() { let name = NameAst::new(Span::new(5, 10)); assert_eq!(name.span(), Span::new(5, 10)); assert_eq!(name.text("from users"), Some("users")); }
    #[test] #[should_panic(expected = "name span must not be empty")] fn rejects_empty_name() { let _ = NameAst::new(Span::at(5)); }
    #[test] fn displays_name_compactly() { let name = NameAst::new(Span::new(5, 10)); assert_eq!(name.to_string(), "name at 5..10"); }
    #[test] fn creates_scalar_values() { let string = ValueAst::String(StringAst::new(Span::new(0, 6))); let number = ValueAst::Number(NumberAst::new(Span::new(7, 9))); let boolean = ValueAst::Boolean(BooleanAst::new(true, Span::new(10, 14))); let null = ValueAst::Null(NullAst::new(Span::new(15, 19))); let identifier = ValueAst::Identifier(name(20, 23)); assert_eq!(string.text(r#""John" 42 true null foo"#), Some(r#""John""#)); assert_eq!(number.text(r#""John" 42 true null foo"#), Some("42")); assert_eq!(boolean.text(r#""John" 42 true null foo"#), Some("true")); assert_eq!(null.text(r#""John" 42 true null foo"#), Some("null")); assert_eq!(identifier.text(r#""John" 42 true null foo"#), Some("foo")); }
    #[test] fn creates_array_value() { let source = r#"["rust", 42, true, null]"#; let array = ArrayAst::new( Span::new(0, 1), vec![ ValueAst::String(StringAst::new(Span::new(1, 7))), ValueAst::Number(NumberAst::new(Span::new(9, 11))), ValueAst::Boolean(BooleanAst::new(true, Span::new(13, 17))), ValueAst::Null(NullAst::new(Span::new(19, 23))), ], Span::new(23, 24), Span::new(0, 24), ); assert_eq!(array.len(), 4); assert!(!array.is_empty()); assert_eq!( array.value(0).and_then(|value| value.text(source)), Some(r#""rust""#) ); assert_eq!( array.value(3).and_then(|value| value.text(source)), Some("null") ); let value = ValueAst::Array(array); assert!(value.is_array()); assert_eq!(value.text(source), Some(source)); }
    #[test] fn creates_object_value() { let source = r#"{name: "John", age: 42}"#; let name_field = ObjectFieldAst::new( ObjectKeyAst::Identifier(name(1, 5)), Span::new(5, 6), ValueAst::String(StringAst::new(Span::new(7, 13))), Span::new(1, 13), ); let age_field = ObjectFieldAst::new( ObjectKeyAst::Identifier(name(15, 18)), Span::new(18, 19), ValueAst::Number(NumberAst::new(Span::new(20, 22))), Span::new(15, 22), ); let object = ObjectAst::new( Span::new(0, 1), vec![name_field, age_field], Span::new(22, 23), Span::new(0, 23), ); assert_eq!(object.len(), 2); assert_eq!( object.field(0).and_then(|field| field.key_text(source)), Some("name") ); assert_eq!( object.field(1).and_then(|field| field.key_text(source)), Some("age") ); let value = ValueAst::Object(object); assert!(value.is_object()); assert_eq!(value.text(source), Some(source)); }
    #[test] fn supports_quoted_object_keys() { let source = r#"{"display-name": "John"}"#; let key = ObjectKeyAst::String(StringAst::new(Span::new(1, 15))); let field = ObjectFieldAst::new( key, Span::new(15, 16), ValueAst::String(StringAst::new(Span::new(17, 23))), Span::new(1, 23), ); let object = ObjectAst::new( Span::new(0, 1), vec![field], Span::new(23, 24), Span::new(0, 24), ); assert!(key.is_string()); assert_eq!( object.field(0).and_then(|field| field.key_text(source)), Some(r#""display-name""#) ); }
    #[test] fn supports_nested_values() { let source = r#"{tags: ["rust", "db"]}"#; let array = ArrayAst::new( Span::new(7, 8), vec![ ValueAst::String(StringAst::new(Span::new(8, 14))), ValueAst::String(StringAst::new(Span::new(16, 20))), ], Span::new(20, 21), Span::new(7, 21), ); let field = ObjectFieldAst::new( ObjectKeyAst::Identifier(name(1, 5)), Span::new(5, 6), ValueAst::Array(array), Span::new(1, 21), ); let object = ObjectAst::new( Span::new(0, 1), vec![field], Span::new(21, 22), Span::new(0, 22), ); let value = ValueAst::Object(object); assert_eq!(value.text(source), Some(source)); assert!(value.is_object()); }
    #[test] fn allows_empty_array_and_object() { let array = ArrayAst::new( Span::new(0, 1), Vec::new(), Span::new(1, 2), Span::new(0, 2), ); let object = ObjectAst::new( Span::new(3, 4), Vec::new(), Span::new(4, 5), Span::new(3, 5), ); assert!(array.is_empty()); assert!(object.is_empty()); }
    #[test] fn creates_from_source() { let source = users_source(); assert_eq!(source.keyword(), SourceKeyword::From); assert_eq!(source.keyword_span(), Span::new(0, 4)); assert_eq!(source.collection(), name(5, 10)); assert_eq!(source.span(), Span::new(0, 10)); assert_eq!(source.collection_name("from users"), Some("users")); assert_eq!(source.alias(), None); }
    #[test] fn creates_on_source() { let source = SourceAst::new( SourceKeyword::On, Span::new(0, 2), name(3, 8), Span::new(0, 8), ); assert_eq!(source.keyword(), SourceKeyword::On); assert_eq!(source.collection_name("on users"), Some("users")); }
    #[test] fn creates_source_with_alias() { let source_text = "on users as u"; let alias = SourceAliasAst::new(Span::new(9, 11), name(12, 13), Span::new(9, 13)); let source = SourceAst::with_alias( SourceKeyword::On, Span::new(0, 2), name(3, 8), alias, Span::new(0, 13), ); assert_eq!(source.alias(), Some(alias)); assert_eq!(source.alias_name(source_text), Some("u")); }
    #[test] #[should_panic(expected = "source keyword span must not be empty")] fn rejects_empty_source_keyword() { let _ = SourceAst::new( SourceKeyword::From, Span::at(0), name(1, 6), Span::new(0, 6), ); }
    #[test] #[should_panic(expected = "source span must contain collection span")] fn rejects_source_not_containing_collection() { let _ = SourceAst::new( SourceKeyword::From, Span::new(0, 4), name(5, 10), Span::new(0, 8), ); }
    #[test] fn creates_stage_with_arguments() { let source = "from users | where age > 18"; let stage = StageAst::new( Span::new(11, 12), name(13, 18), Span::new(19, 27), Span::new(11, 27), ); assert_eq!(stage.pipe_span, Span::new(11, 12)); assert_eq!(stage.name_text(source), Some("where")); assert_eq!(stage.arguments_text(source), Some("age > 18")); assert_eq!(stage.header_span, Span::new(11, 27)); assert_eq!(stage.span(), Span::new(11, 27)); assert!(stage.has_arguments()); assert_eq!(stage.subpipeline(), None); }
    #[test] fn creates_stage_without_arguments() { let source = "from users | inspect"; let stage = StageAst::new( Span::new(11, 12), name(13, 20), Span::at(20), Span::new(11, 20), ); assert_eq!(stage.name_text(source), Some("inspect")); assert_eq!(stage.arguments_text(source), Some("")); assert!(!stage.has_arguments()); }
    #[test] fn creates_end_marker() { let source = "| end"; let end = EndAst::new(Span::new(0, 1), Span::new(2, 5), Span::new(0, 5)); assert_eq!(end.pipe_span(), Span::new(0, 1)); assert_eq!(end.keyword_span(), Span::new(2, 5)); assert_eq!(end.text(source), Some(source)); }
    #[test] fn creates_composite_load_stage() { let source = "on users | load | with replace | chunk x | end"; let with_stage = StageAst::new( Span::new(16, 17), name(18, 22), Span::new(23, 30), Span::new(16, 30), ); let chunk_stage = StageAst::new( Span::new(31, 32), name(33, 38), Span::new(39, 40), Span::new(31, 40), ); let end = EndAst::new(Span::new(41, 42), Span::new(43, 46), Span::new(41, 46)); let subpipeline = SubPipelineAst::new( vec![with_stage.clone(), chunk_stage.clone()], end, Span::new(16, 46), ); let load = StageAst::with_subpipeline( Span::new(9, 10), name(11, 15), Span::at(15), Span::new(9, 15), subpipeline, Span::new(9, 46), ); assert_eq!(load.name_text(source), Some("load")); let body = load.subpipeline().expect("load body"); assert_eq!(body.stage_count(), 2); assert_eq!(body.stage(0), Some(&with_stage)); assert_eq!(body.stage(1), Some(&chunk_stage)); assert_eq!(body.end, end); }
    #[test] fn supports_nested_composite_stages() { let source = "on a | union | lookup b | into x | end | end"; let into_stage = StageAst::new( Span::new(24, 25), name(26, 30), Span::new(31, 32), Span::new(24, 32), ); let lookup_end = EndAst::new(Span::new(33, 34), Span::new(35, 38), Span::new(33, 38)); let lookup_body = SubPipelineAst::new(vec![into_stage], lookup_end, Span::new(24, 38)); let lookup_stage = StageAst::with_subpipeline( Span::new(13, 14), name(15, 21), Span::new(22, 23), Span::new(13, 23), lookup_body, Span::new(13, 38), ); let union_end = EndAst::new(Span::new(39, 40), Span::new(41, 44), Span::new(39, 44)); let union_body = SubPipelineAst::new(vec![lookup_stage], union_end, Span::new(13, 44)); let union_stage = StageAst::with_subpipeline( Span::new(5, 6), name(7, 12), Span::at(12), Span::new(5, 12), union_body, Span::new(5, 44), ); let nested_lookup = union_stage .subpipeline() .and_then(|body| body.stage(0)) .expect("nested lookup"); assert_eq!(nested_lookup.name_text(source), Some("lookup")); assert!(nested_lookup.subpipeline().is_some()); }
    #[test] fn creates_empty_subpipeline() { let end = EndAst::new(Span::new(9, 10), Span::new(11, 14), Span::new(9, 14)); let subpipeline = SubPipelineAst::empty(end); assert!(subpipeline.is_empty()); assert_eq!(subpipeline.stage_count(), 0); assert_eq!(subpipeline.end, end); }
    #[test] fn creates_source_only_pipeline() { let pipeline = PipelineAst::source_only(users_source()); assert_eq!(pipeline.source, users_source()); assert_eq!(pipeline.stage_count(), 0); assert!(pipeline.is_source_only()); assert_eq!(pipeline.span(), Span::new(0, 10)); assert_eq!(pipeline.text("from users"), Some("from users")); }
    #[test] fn creates_pipeline_with_stages() { let source_text = "from users | where age > 18 | set active = true"; let where_stage = StageAst::new( Span::new(11, 12), name(13, 18), Span::new(19, 27), Span::new(11, 27), ); let set_stage = StageAst::new( Span::new(28, 29), name(30, 33), Span::new(34, 47), Span::new(28, 47), ); let pipeline = PipelineAst::new( users_source(), vec![where_stage.clone(), set_stage.clone()], Span::new(0, 47), ); assert_eq!(pipeline.stage_count(), 2); assert_eq!(pipeline.stage(0), Some(&where_stage)); assert_eq!(pipeline.stage(1), Some(&set_stage)); assert_eq!(pipeline.stage(2), None); assert_eq!(pipeline.text(source_text), Some(source_text)); }
    #[test] fn iterates_over_stages_in_source_order() { let first = StageAst::new( Span::new(11, 12), name(13, 18), Span::new(19, 27), Span::new(11, 27), ); let second = StageAst::new( Span::new(28, 29), name(30, 33), Span::new(34, 47), Span::new(28, 47), ); let pipeline = PipelineAst::new( users_source(), vec![first.clone(), second.clone()], Span::new(0, 47), ); assert_eq!( pipeline.stages.to_vec(), vec![first.clone(), second.clone()], ); assert_eq!( (&pipeline).into_iter().cloned().collect::<Vec<_>>(), vec![first, second], ); }
    #[test] fn consumes_pipeline_into_parts() { let stage = StageAst::new( Span::new(11, 12), name(13, 18), Span::new(19, 27), Span::new(11, 27), ); let pipeline = PipelineAst::new(users_source(), vec![stage.clone()], Span::new(0, 27)); let (source, stages) = pipeline.into_parts(); assert_eq!(source, users_source()); assert_eq!(stages, vec![stage]); }
    #[test] #[should_panic(expected = "pipeline stages must be ordered")] fn rejects_unordered_stages() { let first = StageAst::new( Span::new(20, 21), name(22, 27), Span::at(27), Span::new(20, 27), ); let second = StageAst::new( Span::new(11, 12), name(13, 18), Span::at(18), Span::new(11, 18), ); let _ = PipelineAst::new(users_source(), vec![first, second], Span::new(0, 27)); }
    #[test] fn syntax_aliases_remain_distinguishable() { let from = SourceAst::new( SourceKeyword::From, Span::new(0, 4), name(5, 10), Span::new(0, 10), ); let on = SourceAst::new( SourceKeyword::On, Span::new(0, 2), name(3, 8), Span::new(0, 8), ); assert_ne!(from.keyword(), on.keyword()); }
    #[test] fn different_literal_arguments_remain_distinguishable() { let first_source = "from users | where age > 18"; let second_source = "from users | where age > 42"; let first = StageAst::new( Span::new(11, 12), name(13, 18), Span::new(19, 27), Span::new(11, 27), ); let second = StageAst::new( Span::new(11, 12), name(13, 18), Span::new(19, 27), Span::new(11, 27), ); assert_eq!(first.arguments_text(first_source), Some("age > 18")); assert_eq!(second.arguments_text(second_source), Some("age > 42")); }
    #[test] fn leaf_ast_nodes_remain_compact() { assert!(std::mem::size_of::<NameAst>() <= 2 * std::mem::size_of::<usize>(),); assert!(std::mem::size_of::<StringAst>() <= 2 * std::mem::size_of::<usize>(),); assert!(std::mem::size_of::<NumberAst>() <= 2 * std::mem::size_of::<usize>(),); assert!(std::mem::size_of::<BooleanAst>() <= 3 * std::mem::size_of::<usize>(),); assert!(std::mem::size_of::<NullAst>() <= 2 * std::mem::size_of::<usize>(),); assert!(std::mem::size_of::<SourceAliasAst>() <= 6 * std::mem::size_of::<usize>(),); assert!(std::mem::size_of::<EndAst>() <= 6 * std::mem::size_of::<usize>(),); }
}
