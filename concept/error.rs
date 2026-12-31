/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{fmt, sync::Arc};

use bytes::util::HexBytesFormatter;
use encoding::{
    error::EncodingError,
    value::{
        label::Label,
        value_type::{ValueType, ValueTypeCategory},
    },
};
use error::typedb_error;
use storage::snapshot::{SnapshotError, SnapshotGetError, iterator::SnapshotIteratorError};

use crate::{
    index::vector_index::VectorIndexError,
    thing::thing_manager::validation::DataValidationError,
    type_::{
        annotation::AnnotationError, attribute_type::AttributeType, constraint::ConstraintError,
        type_manager::validation::SchemaValidationError,
    },
};

typedb_error!(
    pub ConceptWriteError(component = "Concept write", prefix = "COW") {
        SnapshotGet(1, "Concept write failed due to a snapshot read error.", source: SnapshotGetError),
        SnapshotIterate(2, "Concept write failed due to a snapshot iteration error.", source: Arc<SnapshotIteratorError>),
        ConceptRead(3, "Concept write failed due to a concept read error.", typedb_source: Box<ConceptReadError>),
        SchemaValidation(4, "Concept write failed due to a schema validation error.", typedb_source: Box<SchemaValidationError>),
        DataValidation(5, "Concept write failed due to a data validation error.", typedb_source: Box<DataValidationError>),
        Encoding(6, "Concept write failed due to an encoding error.", source: EncodingError),
        Annotation(7, "Concept write failed due to an annotation error.", typedb_source: AnnotationError),

        // TODO: Might refactor these to "InvalidOperationError", or just use unreachable! instead of it.
        SetHasOrderedOwnsUnordered(8, "Concept write failed, due to setting ordered owns as unordered."),
        SetHasUnorderedOwnsOrdered(9, "Concept write failed, due to setting unordered owns as ordered."),
        UnsetHasOrderedOwnsUnordered(10, "Concept write failed, cannot unset an ordered owns when the ownership is unordered."),
        UnsetHasUnorderedOwnsOrdered(11, "Concept write failed, cannot unset an unordered owns when the ownership is ordered"),
        SetPlayersOrderedRoleUnordered(12, "Concept write failed, cannot set relation's ordered role players as unordered."),

        UnimplementedLanguageFeatureCascade(254,"The cascade feature is not yet implemented."),
        UnimplementedFunctionality(13, "Unimplemented functionality encountered: {functionality}.", functionality: error::UnimplementedFeature),
    }
);

impl From<Box<ConceptReadError>> for Box<ConceptWriteError> {
    fn from(error: Box<ConceptReadError>) -> Self {
        Box::new(match *error {
            ConceptReadError::SnapshotGet { source } => ConceptWriteError::SnapshotGet { source },
            ConceptReadError::SnapshotIterate { source } => ConceptWriteError::SnapshotIterate { source },
            ConceptReadError::Encoding { source, .. } => ConceptWriteError::Encoding { source },
            _ => ConceptWriteError::ConceptRead { typedb_source: error },
        })
    }
}

typedb_error! {
    pub ConceptReadError(component = "Concept read", prefix = "COR") {
        SnapshotGet(1, "Failed to read key from storage snapshot.", source: SnapshotGetError),
        SnapshotIterate(2, "Failed to open iterator on storage snapshot.", source: Arc<SnapshotIteratorError>),
        Encoding(3, "Concept encoding error.", source: EncodingError),
        OrderingValueMissing(4, "Ordering type missing."),
        InternalMissingTypeLabel(5, "Internal error: type is missing a label."),
        InternalMissingCardinality(6, "Internal error: missing cardinality."),
        InternalMissingCapability(7, "Internal error: missing trait."),
        InternalMissingValueType(8, "Internal error: missing value type."),
        InternalMissingAttributeValue(9, "Internal error: missing attribute value."),
        InternalMissingRootRelatesForRole(10, "Internal error: root relates missing for role."),
        InternalMissingScopeForRoleTypeLabel(11, "Internal error: missing scope for role type label."),
        InternalMissingSpecialisingRelatesForRole(12, "Internal error: missing specialising relates for role."),
        InternalMissingCardinalityForNonSpecialisingCapability(13, "Internal error: missing cardinality for non-specialising capability."),
        InternalHasWithoutOwns(14, "Internal error: 'has' operation performed without corresponding schema 'owns'."),
        InternalLinksWithoutPlays(15, "Internal error: 'links' operation without corresponding schema 'plays'."),
        InternalLinksWithoutRelates(16, "Internal error: 'links' operation without corresponding 'relates'."),
        CannotGetOwnsDoesntExist(17, "Cannot get 'owns': relationship does not exist.", type_: Label, owns: Label),
        CannotGetPlaysDoesntExist(18, "Cannot get 'plays': relationship does not exist.", type_: Label, plays: Label),
        CannotGetRelatesDoesntExist(19, "Cannot get 'relates': relationship does not exist.", type_: Label, relates: Label),
        Annotation(20, "Annotation error.", typedb_source: AnnotationError),
        Constraint(21, "Constraint error.", typedb_source: Box<ConstraintError>),
        ValueTypeMismatchWithAttributeType(
            22,
            "Attribute type '{attribute_type}' has value type '{expected:?}' and cannot be used with '{provided}'.",
            attribute_type: AttributeType,
            expected: Option<ValueType>,
            provided: ValueType,
        ),
        RelationIndexNotAvailable(23, "Relation index not available for relations of type '{relation_label}'.", relation_label: Label),
        UnimplementedFunctionality(24, "Unimplemented functionality encountered: {functionality}.", functionality: error::UnimplementedFeature),
        InternalIncomparableTypes(25, "Internal error: incomparable types."),
        Format(26, "Formatting error.", source: fmt::Error),
        IidRepresentsWrongInstanceKind(27, "Could not read a concept of the expected kind by IID."),
        FunctionNotFound(28, "Function named '{function_name}' not found.", function_name: String),
        LoadSchemaSnapshot(29, "Failed to load schema keyspace into cached read snapshot.", typedb_source: SnapshotError),
        ValueTypeMismatchWithAttribute(
            30,
            "Attribute required value type {expected} but was given value {actual}.",
            expected: ValueTypeCategory,
            actual: ValueTypeCategory,
        ),
        VectorSearchQueryDimensionMismatch(
            31,
            "Vector search query vector has dimension {provided}, but attribute type '{attribute_type}' expects dimension {expected}.",
            attribute_type: AttributeType,
            expected: u16,
            provided: usize,
        ),
        VectorSearchQueryNotAVector(
            32,
            "Vector search query variable is bound to a non-vector value of type '{actual_type}'.",
            actual_type: String,
        ),
        VectorSearchQueryInvalid(
            33,
            "Vector search query vector is invalid: {reason}.",
            reason: String,
        ),
        VectorSearchFailed(34, "Vector search failed.", typedb_source: VectorIndexError),
    }
}

impl From<fmt::Error> for ConceptReadError {
    fn from(source: fmt::Error) -> Self {
        ConceptReadError::Format { source }
    }
}

typedb_error! {
    pub ConceptDecodeError(component = "Concept decode", prefix = "COD") {
        NoValue(1, "Failed to decode a 'value' from a migration item: no value provided."),
        InvalidDate(2, "Failed to decode a 'date' value from '{days}'.", days: i32),
        InvalidDatetime(3, "Failed to decode a 'datetime' value from '{seconds}', '{nanos}'.", seconds: i64, nanos: u32),
        InvalidDatetimeMillis(4, "Failed to decode a 'datetime' value from millis: '{millis}'.", millis: i64),
        MissingDatetimeTzDatetime(5, "Invalid format of 'datetime_tz': missing the 'datetime' part."),
        MissingDatetimeTzTimezone(6, "Invalid format of 'datetime_tz': missing the 'timezone' part."),
        InvalidDatetimeTzName(7, "Invalid format of 'datetime_tz': timezone provided has name '{name}', which is not an officially recognized timezone.", name: String),
        InvalidDatetimeTzOffset(8, "Invalid format of 'datetime_tz': timezone provided has numerical offset '{offset_seconds}', which is not recognised as a valid value for offset in seconds.", offset_seconds: i32),
        CouldNotDecodeIIDAsEntity(9, "The iid '{iid}' could not be decoded to an entity", iid: HexBytesFormatter<'static>),
        CouldNotDecodeIIDAsRelation(10, "The iid '{iid}' could not be decoded to a relation", iid: HexBytesFormatter<'static>),
        CouldNotDecodeIIDAsAttribute(11, "The iid '{iid}' could not be decoded to an attribute", iid: HexBytesFormatter<'static>),
        VectorTooLong(12, "Failed to decode a 'vector' value: it has {length} elements, more than the maximum of {max}.", length: usize, max: u16),
    }
}
