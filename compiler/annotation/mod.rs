/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::borrow::Cow;

use answer::variable::Variable;
use concept::{
    error::ConceptReadError,
    type_::{TypeAPI, type_manager::TypeManager},
};
use encoding::value::{
    label::Label,
    value_type::{ValueType, ValueTypeCategory},
};
use error::typedb_error;
use expression::ExpressionCompileError;
use ir::pipeline::{ParameterRegistry, VariableRegistry};
use storage::snapshot::ReadableSnapshot;
use typeql::common::Span;

use crate::annotation::{expression::compiled_expression::ExpressionValueType, function::AnnotatedFunctionSignatures};

pub mod expression;
pub mod fetch;
pub mod function;
pub mod inference;
pub mod pipeline;
pub mod type_annotations;
pub mod type_inference;
pub(crate) mod write_type_check;

typedb_error!(
    pub AnnotationError(component = "Query annotation", prefix = "QUA") {
        Unimplemented(0, "Unimplemented: {description}", description: String),
        TypeInference(1, "Type inference error while compiling query annotations.", typedb_source: TypeInferenceError),
        PreambleTypeInference(2, "Type inference error while compiling query preamble functions.", typedb_source: Box<FunctionAnnotationError>),
        ExpressionCompilation(3, "Error inferring correct expression types.", typedb_source: Box<ExpressionCompileError>),
        FetchEntry(4, "Error during type inference for fetch operation for key '{key}'.", key: String, typedb_source: Box<AnnotationError>),
        FetchBlockFunctionInferenceError(5, "Error during type inference for fetch sub-query.", typedb_source: Box<FunctionAnnotationError>),
        ConceptRead(6, "Error while retrieving concept.", typedb_source: Box<ConceptReadError>),
        FetchAttributeNotFound(
            7,
            "Fetching '${var}.{attribute}' failed since the attribute type is not defined.",
            var: String,
            attribute: Label,
            source_span: Option<Span>
        ),
        FetchSingleAttributeNotOwned(
            8,
            "Type checking '${var}.{attribute}' failed, since attribute '{attribute}' cannot be when '${var}' has type '{owner}'.",
            var: String,
            owner: String,
            attribute: String,
            source_span: Option<Span>,
        ),
        FetchAttributesNotOwned(
            9,
            "Type checking '[${var}.{attribute}]' failed, since attribute '{attribute}' cannot be when '${var}' has type '{owner}'.",
            var: String,
            owner: String,
            attribute: String,
            source_span: Option<Span>,
        ),
        FetchSingleAttributeCannotBeOwnedByKind(
            10,
            "Type checking '${var}.{attribute}' failed, since attribute '{attribute}' cannot be when '${var}' has kind '{kind}'.",
            var: String,
            kind: String,
            attribute: String,
            source_span: Option<Span>,
        ),
        FetchAttributesCannotBeOwnedByKind(
            11,
            "Type checking '[${var}.{attribute}]' failed, since attribute '{attribute}' cannot be when '${var}' has kind '{kind}'.",
            var: String,
            kind: String,
            attribute: String,
            source_span: Option<Span>,
        ),
        AttributeFetchCardTooHigh(
            12,
            "Fetch attribute '${var}.{attribute}' must be wrapped in '[]', since this attribute can be owned more than 1 time when '${var}' has type '{owner}', according to the schema's cardinality constraints.",
            var: String,
            owner: String,
            attribute: String,
            source_span: Option<Span>,
        ),
        CouldNotDetermineValueTypeForReducerInput(
            13,
            "The value-type for the reducer input variable '{variable}' could not be determined.",
            variable: String,
            source_span: Option<Span>,
        ),
        ReducerInputVariableDidNotHaveSingleValueType(
            14,
            "The reducer input variable '{variable}' had multiple value-types.",
            variable: String,
            source_span: Option<Span>,
        ),
        UnsupportedValueTypeForReducer(
            15,
            "The input variable to the reducer had an unsupported value-type: '{value_type}'",
            reducer: &'static str,
            variable: String,
            value_type: ValueTypeCategory,
            source_span: Option<Span>,
        ),
        UncomparableValueTypesForSortVariable(
            16,
            "The sort variable '{variable}' could return incomparable value-types '{category1}' & '{category2}'.",
            variable: String,
            category1: ValueTypeCategory,
            category2: ValueTypeCategory,
            source_span: Option<Span>,
        ),
        ReducerInputVariableIsList(
            17,
            "The input variable '{variable}' to the reducer '{reducer}' was a list.",
            reducer: &'static str,
            variable: String,
            source_span: Option<Span>,
        ),
        CouldNotResolveGivenRowDeclaredType(
            18,
            "An error occurred when trying to resolve the type of the given rows at index: {index}.",
            index: usize,
            source_span: Option<Span>,
            typedb_source: TypeInferenceError
        ),
        ValueTypeMismatch(
            19,
            "Argument #{index} to the function '{function_name}' is expected to have value type '{expected}', found '{actual}'.",
            index: usize,
            function_name: Cow<'static, str>,
            expected: ValueType,
            actual: ExpressionValueType,
            source_span: Option<Span>,
        ),
        UnorderedValueTypeForSortVariable(
            20,
            "The sort variable '{variable}' uses values of value-type '{value_type}', which have no ordering.",
            variable: String,
            value_type: ValueTypeCategory,
            source_span: Option<Span>,
        ),
        Internal(100, "Internal error: {message}", message: String),
    }
);

impl From<Box<ConceptReadError>> for AnnotationError {
    fn from(value: Box<ConceptReadError>) -> Self {
        Self::ConceptRead { typedb_source: value }
    }
}

typedb_error!(
    pub FunctionAnnotationError(component = "Function type inference", prefix = "FIN") {
        TypeInference(0, "Type inference error while type checking function '{name}'.", name: String, typedb_source: Box<AnnotationError>),
        CouldNotResolveArgumentType(
            1,
            "An error occurred when trying to resolve the type of the argument at index: {index}.",
            index: usize,
            source_span: Option<Span>,
            typedb_source: TypeInferenceError
        ),
        CouldNotResolveReturnType(
            2,
            "An error occurred when trying to resolve the type at return index: {index}.",
            index: usize,
            typedb_source: TypeInferenceError,
        ),
        ReturnReduce(
            3,
            "Error analysing return reduction.",
            typedb_source: Box<AnnotationError>,
        ),
        SignatureReturnMismatch(
            4,
            "The types inferred for the return statement of function '{function_name}' did not match those declared in the signature. Mismatching index: {mismatching_index}",
            function_name: String,
            mismatching_index: usize,
            source_span: Option<Span>,
        ),
    }
);

typedb_error!(
    pub TypeInferenceError(component = "Type inference", prefix = "INF") {
        ConceptRead(1, "Concept read error.", typedb_source: Box<ConceptReadError>),
        LabelNotResolved(
            2,
            "Type label '{name}' not found.",
            name: String,
            source_span: Option<Span>
        ),
        RoleNameNotResolved(
            3,
            "Role label not found '{name}'. If this is an inherited role type, it can only be used via its original declaring relation.",
            name: String,
            source_span: Option<Span>,
        ),
        IllegalTypeCombinationForWrite(
            4,
            "Left type '{left_type}' across constraint '{constraint_name}' is not compatible with right type '{right_type}'.",
            constraint_name: String,
            left_type: String,
            right_type: String,
            source_span: Option<Span>,
        ),
        IllegalUpdatableTypesDueToCardinality(
            5,
            "Left type '{left_type}' across constraint '{constraint_name}' is not compatible with right type '{right_type}': schema cardinality should not exceed 1 for safe and precise updates.",
            constraint_name: String,
            left_type: String,
            right_type: String,
            source_span: Option<Span>,
        ),
        DetectedUnsatisfiablePattern(
            6,
            "Type-inference derived an empty-set for some variable"
        ),
        InternalValueTypeOfNonAttributeType(
            7,
            "Attempted to resolve value type for a non-attribute type: {label}",
            label: String
        ),
        InternalAttributeTypeWithoutValueType(
            8,
            "Attempted to get a value type for an attribute-type without defined value type: {label}",
            label: String,
        ),
        ValueTypeNotFound(
            9,
            "Value type '{name}' was not found.",
            name: String,
            source_span: Option<Span>,
        ),
        AnnotationsUnavailableForVariableInWrite(
            10,
            "Typing information for the variable '{variable}' is not available. Ensure the variable is available from a previous stage or is inserted in this stage.",
            variable: String,
            source_span: Option<Span>,
        ),
        DetectedUnsatisfiableEdge(
            11,
            "Type-inference was unable to find compatible types for the pair of variables '{left_variable}' & '{right_variable}' across a '{constraint_type}' constraint. Types were:\n- {left_variable}: [{left_types}]\n- {right_variable}: [{right_types}]",
            left_variable: String,
            right_variable: String,
            left_types: String,
            right_types: String,
            constraint_type: String,
            source_span: Option<Span>,
        ),
        ExpressionCompilation(
            12,
            "Expression compilation error.",
            typedb_source: Box<ExpressionCompileError>,
        ),
        VariableMultipleValueTypesInExpression( // Could also be an attribute
            13,
            "The variable '{variable}' must have a single possible value type to be used in an expression, but it could have any of: {value_types}.",
            variable: String,
            value_types: String,
            source_span: Option<Span>,
        ),
        ValueVariableMultipleValueTypes( // Not necessarily used in an expression
            14,
            "All assignments of the variable '{variable}' must have the same value type. Found: {value_types}.",
            // "The value variable '{variable}' must have a single possible value type, but it could have any of: {value_types}.",
            variable: String,
            value_types: String,
            source_span: Option<Span>,
        ),
        InternalUnresolvedExpressions(
            15,
            "Type-inference was unable to resolve types for the following assigned variables: [{assigned_variables}]",
            assigned_variables: String,
        ),
        VectorLengthInvalid(
            16,
            "The vector length '{length}' is invalid: it must be a positive integer no greater than {max}.",
            length: String,
            max: u16,
            source_span: Option<Span>,
        ),
        InternalVertexTypesMismatch(
            254,
            "BUG! Expected vertex to have annotations of kind '{expected}' but it wasn't.",
            expected: String,
        ),
        OptionalTypesUnsupported(255, "Optional types are not yet supported."),
        ListTypesUnsupported(256, "List types are not yet supported."),
    }
);

pub struct PipelineAnnotationContext<'a, Snapshot: ReadableSnapshot> {
    pub(crate) snapshot: &'a Snapshot,
    pub(crate) type_manager: &'a TypeManager,
    pub(crate) annotated_function_signatures: &'a dyn AnnotatedFunctionSignatures,
    pub(crate) variable_registry: &'a mut VariableRegistry,
    pub(crate) parameters: &'a ParameterRegistry,
}

impl<'a, Snapshot: ReadableSnapshot> PipelineAnnotationContext<'a, Snapshot> {
    pub fn new(
        snapshot: &'a Snapshot,
        type_manager: &'a TypeManager,
        annotated_function_signatures: &'a dyn AnnotatedFunctionSignatures,
        variable_registry: &'a mut VariableRegistry,
        parameters: &'a ParameterRegistry,
    ) -> Self {
        Self { snapshot, type_manager, annotated_function_signatures, variable_registry, parameters }
    }

    pub(crate) fn to_parts_mut(
        &mut self,
    ) -> (AnnotationContext<'a, Snapshot>, &mut VariableRegistry, &ParameterRegistry) {
        let Self { snapshot, type_manager, annotated_function_signatures, variable_registry, parameters } = self;
        (AnnotationContext::new(snapshot, type_manager, *annotated_function_signatures), variable_registry, parameters)
    }

    pub(crate) fn name_for_error(&self, variable: Variable) -> String {
        self.variable_registry.get_variable_name_or_unnamed(variable).to_owned()
    }

    pub(crate) fn label_for_error(&self, type_: impl TypeAPI) -> Result<String, TypeInferenceError> {
        match type_.get_label(self.snapshot, self.type_manager) {
            Ok(label) => Ok(label.scoped_name().as_str().to_string()),
            Err(typedb_source) => Err(TypeInferenceError::ConceptRead { typedb_source }),
        }
    }

    pub(crate) fn type_label_for_error(&self, type_: answer::Type) -> Result<String, TypeInferenceError> {
        match type_.get_label(self.snapshot, self.type_manager) {
            Ok(label) => Ok(label.scoped_name().as_str().to_string()),
            Err(typedb_source) => Err(TypeInferenceError::ConceptRead { typedb_source }),
        }
    }
}

pub(crate) struct AnnotationContext<'a, Snapshot: ReadableSnapshot> {
    pub(crate) snapshot: &'a Snapshot,
    pub(crate) type_manager: &'a TypeManager,
    pub(crate) annotated_function_signatures: &'a dyn AnnotatedFunctionSignatures,
}

impl<'a, Snapshot: ReadableSnapshot> AnnotationContext<'a, Snapshot> {
    pub(crate) fn new(
        snapshot: &'a Snapshot,
        type_manager: &'a TypeManager,
        annotated_function_signatures: &'a dyn AnnotatedFunctionSignatures,
    ) -> Self {
        Self { snapshot, type_manager, annotated_function_signatures }
    }

    pub(crate) fn for_pipeline(
        &self,
        variable_registry: &'a mut VariableRegistry,
        parameters: &'a ParameterRegistry,
    ) -> PipelineAnnotationContext<'a, Snapshot> {
        PipelineAnnotationContext::new(
            self.snapshot,
            self.type_manager,
            self.annotated_function_signatures,
            variable_registry,
            parameters,
        )
    }
}

impl From<Box<ConceptReadError>> for TypeInferenceError {
    fn from(typedb_source: Box<ConceptReadError>) -> Self {
        Self::ConceptRead { typedb_source }
    }
}

#[cfg(test)]
pub mod tests {

    use std::sync::Arc;

    use concept::{
        index::vector_index::VectorIndex,
        thing::{statistics::Statistics, thing_manager::ThingManager},
        type_::type_manager::TypeManager,
    };
    use diagnostics::metrics::FsyncMetrics;
    use durability::{DurabilitySequenceNumber, wal::WAL};
    use encoding::{
        EncodingKeyspace,
        graph::{
            definition::definition_key_generator::DefinitionKeyGenerator,
            thing::vertex_generator::ThingVertexGenerator, type_::vertex_generator::TypeVertexGenerator,
        },
    };
    use storage::{MVCCStorage, durability_client::WALClient};
    use test_utils::{TempDir, create_tmp_storage_dir, init_logging};
    use test_utils_storage::create_rocks_resources;

    use crate::annotation::inference::match_inference::{
        NestedTypeInferenceGraphDisjunction, TypeInferenceEdge, TypeInferenceGraph,
    };

    impl PartialEq<Self> for TypeInferenceEdge<'_> {
        fn eq(&self, other: &Self) -> bool {
            self.constraint == other.constraint
                && self.right == other.right
                && self.left == other.left
                && self.left_to_right == other.left_to_right
                && self.right_to_left == other.right_to_left
        }
    }

    impl Eq for TypeInferenceEdge<'_> {}

    impl PartialEq<Self> for TypeInferenceGraph<'_> {
        fn eq(&self, other: &Self) -> bool {
            self.vertices == other.vertices
                && self.edges == other.edges
                && self.nested_disjunctions == other.nested_disjunctions
        }
    }

    impl Eq for TypeInferenceGraph<'_> {}

    impl PartialEq<Self> for NestedTypeInferenceGraphDisjunction<'_> {
        fn eq(&self, other: &Self) -> bool {
            self.disjunction == other.disjunction
        }
    }

    impl Eq for NestedTypeInferenceGraphDisjunction<'_> {}

    pub(crate) fn setup_storage() -> (TempDir, Arc<MVCCStorage<WALClient>>) {
        init_logging();
        let storage_path = create_tmp_storage_dir();
        let wal = WAL::create(&storage_path, FsyncMetrics::disabled()).unwrap();
        let resources = create_rocks_resources();
        let storage = Arc::new(
            MVCCStorage::<WALClient>::create::<EncodingKeyspace>(
                "storage",
                &storage_path,
                WALClient::new(wal),
                &resources,
                None,
            )
            .unwrap(),
        );
        (storage_path, storage)
    }

    pub(crate) fn managers() -> (Arc<TypeManager>, ThingManager) {
        let definition_key_generator = Arc::new(DefinitionKeyGenerator::new());
        let type_vertex_generator = Arc::new(TypeVertexGenerator::new());
        let thing_vertex_generator = Arc::new(ThingVertexGenerator::new());
        let type_manager =
            Arc::new(TypeManager::new(definition_key_generator.clone(), type_vertex_generator.clone(), None));
        let thing_manager = ThingManager::new(
            thing_vertex_generator.clone(),
            type_manager.clone(),
            Arc::new(Statistics::new(DurabilitySequenceNumber::MIN)),
            Arc::new(VectorIndex::create(std::env::temp_dir().join("unsaved_vector_index"))),
        );

        (type_manager, thing_manager)
    }

    pub(crate) mod schema_consts {
        use answer::Type as TypeAnnotation;
        use concept::{
            thing::thing_manager::ThingManager,
            type_::{
                Ordering, OwnerAPI, PlayerAPI, annotation::AnnotationAbstract, attribute_type::AttributeTypeAnnotation,
                entity_type::EntityTypeAnnotation, type_manager::TypeManager,
            },
        };
        use encoding::value::{label::Label, value_type::ValueType};
        use resource::profile::{CommitProfile, StorageCounters};
        use storage::{
            durability_client::WALClient,
            snapshot::{CommittableSnapshot, WritableSnapshot},
        };

        pub(crate) const LABEL_ANIMAL: Label = Label::new_static("animal");
        pub(crate) const LABEL_CAT: Label = Label::new_static("cat");
        pub(crate) const LABEL_DOG: Label = Label::new_static("dog");

        pub(crate) const LABEL_NAME: Label = Label::new_static("name");
        pub(crate) const LABEL_CATNAME: Label = Label::new_static("cat-name");
        pub(crate) const LABEL_DOGNAME: Label = Label::new_static("dog-name");

        pub(crate) const LABEL_FEARS: Label = Label::new_static("fears");
        pub(crate) const LABEL_HAS_FEAR: Label = Label::new_static_scoped("has-fear", "fears", "fears:has-fear");
        pub(crate) const LABEL_IS_FEARED: Label = Label::new_static_scoped("is-feared", "fears", "fears:is-feared");

        pub(crate) fn setup_types<Snapshot: WritableSnapshot + CommittableSnapshot<WALClient>>(
            snapshot_: Snapshot,
            type_manager: &TypeManager,
            thing_manager: &ThingManager,
        ) -> (
            (TypeAnnotation, TypeAnnotation, TypeAnnotation),
            (TypeAnnotation, TypeAnnotation, TypeAnnotation),
            (TypeAnnotation, TypeAnnotation, TypeAnnotation),
        ) {
            // dog sub animal, owns dog-name; cat sub animal owns cat-name;
            // cat-name sub animal-name; dog-name sub animal-name;
            let mut snapshot = snapshot_;

            // Attributes
            let name = type_manager.create_attribute_type(&mut snapshot, &LABEL_NAME).unwrap();
            let catname = type_manager.create_attribute_type(&mut snapshot, &LABEL_CATNAME).unwrap();
            let dogname = type_manager.create_attribute_type(&mut snapshot, &LABEL_DOGNAME).unwrap();
            name.set_annotation(
                &mut snapshot,
                type_manager,
                thing_manager,
                AttributeTypeAnnotation::Abstract(AnnotationAbstract),
                StorageCounters::DISABLED,
            )
            .unwrap();
            catname.set_supertype(&mut snapshot, type_manager, thing_manager, name).unwrap();
            dogname.set_supertype(&mut snapshot, type_manager, thing_manager, name).unwrap();

            name.set_value_type(&mut snapshot, type_manager, thing_manager, ValueType::String).unwrap();
            catname.set_value_type(&mut snapshot, type_manager, thing_manager, ValueType::String).unwrap();
            dogname.set_value_type(&mut snapshot, type_manager, thing_manager, ValueType::String).unwrap();

            // Entities
            let animal = type_manager.create_entity_type(&mut snapshot, &LABEL_ANIMAL).unwrap();
            let cat = type_manager.create_entity_type(&mut snapshot, &LABEL_CAT).unwrap();
            let dog = type_manager.create_entity_type(&mut snapshot, &LABEL_DOG).unwrap();
            cat.set_supertype(&mut snapshot, type_manager, thing_manager, animal).unwrap();
            dog.set_supertype(&mut snapshot, type_manager, thing_manager, animal).unwrap();
            animal
                .set_annotation(
                    &mut snapshot,
                    type_manager,
                    thing_manager,
                    EntityTypeAnnotation::Abstract(AnnotationAbstract),
                    StorageCounters::DISABLED,
                )
                .unwrap();

            // Ownerships
            animal
                .set_owns(
                    &mut snapshot,
                    type_manager,
                    thing_manager,
                    name,
                    Ordering::Unordered,
                    StorageCounters::DISABLED,
                )
                .unwrap();
            cat.set_owns(
                &mut snapshot,
                type_manager,
                thing_manager,
                catname,
                Ordering::Unordered,
                StorageCounters::DISABLED,
            )
            .unwrap();
            dog.set_owns(
                &mut snapshot,
                type_manager,
                thing_manager,
                dogname,
                Ordering::Unordered,
                StorageCounters::DISABLED,
            )
            .unwrap();

            // Relations
            let fears = type_manager.create_relation_type(&mut snapshot, &LABEL_FEARS).unwrap();
            let has_fear = fears
                .create_relates(
                    &mut snapshot,
                    type_manager,
                    thing_manager,
                    LABEL_HAS_FEAR.name().as_str(),
                    Ordering::Unordered,
                    StorageCounters::DISABLED,
                )
                .unwrap()
                .role();
            let is_feared = fears
                .create_relates(
                    &mut snapshot,
                    type_manager,
                    thing_manager,
                    LABEL_IS_FEARED.name().as_str(),
                    Ordering::Unordered,
                    StorageCounters::DISABLED,
                )
                .unwrap()
                .role();
            cat.set_plays(&mut snapshot, type_manager, thing_manager, has_fear, StorageCounters::DISABLED).unwrap();
            dog.set_plays(&mut snapshot, type_manager, thing_manager, is_feared, StorageCounters::DISABLED).unwrap();

            snapshot.commit(&mut CommitProfile::disabled()).unwrap();

            (
                (TypeAnnotation::Entity(animal), TypeAnnotation::Entity(cat), TypeAnnotation::Entity(dog)),
                (
                    TypeAnnotation::Attribute(name),
                    TypeAnnotation::Attribute(catname),
                    TypeAnnotation::Attribute(dogname),
                ),
                (
                    TypeAnnotation::Relation(fears),
                    TypeAnnotation::RoleType(has_fear),
                    TypeAnnotation::RoleType(is_feared),
                ),
            )
        }
    }
}
