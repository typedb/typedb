/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    borrow::Cow,
    collections::{Bound, HashMap, HashSet},
    fmt,
    iter::{self, Map},
    ops::RangeBounds,
    sync::Arc,
};

use bytes::{
    Bytes,
    byte_array::ByteArray,
    util::{concat_bytes, increment},
};
use concurrency::parallel_flat_map;
use encoding::{
    AsBytes, DecodableKey, EncodingKeyspace, Keyable, Prefixed,
    graph::{
        Typed,
        thing::{
            ThingVertex,
            edge::{ThingEdgeHas, ThingEdgeHasReverse, ThingEdgeIndexedRelation, ThingEdgeLinks},
            property::{build_object_vertex_property_has_order, build_object_vertex_property_links_order},
            vertex_attribute::{AttributeID, AttributeVertex, DeterministicAttributeIDPart},
            vertex_generator::ThingVertexGenerator,
            vertex_object::{ObjectID, ObjectVertex},
        },
        type_::{
            property::{TypeVertexProperty, TypeVertexPropertyEncoding},
            vertex::{PrefixedTypeVertexEncoding, TypeID, TypeVertex, TypeVertexEncoding},
        },
    },
    layout::{infix::Infix, prefix::Prefix},
    value::{
        ValueEncodable,
        boolean_bytes::BooleanBytes,
        date_bytes::DateBytes,
        date_time_bytes::DateTimeBytes,
        date_time_tz_bytes::DateTimeTZBytes,
        decimal_bytes::DecimalBytes,
        double_bytes::DoubleBytes,
        duration_bytes::DurationBytes,
        integer_bytes::IntegerBytes,
        primitive_encoding::{decode_u64, encode_u64},
        string_bytes::StringBytes,
        struct_bytes::StructBytes,
        value::{Value, ValueRestriction},
        value_struct::{StructIndexEntry, StructValue},
        value_type::{ValueType, ValueTypeCategory, VectorPrecision},
        vector_bytes::VectorBytes,
        vector_value::VectorValue,
    },
};
use itertools::Itertools;
use lending_iterator::{Peekable, kgroup::KGroupBy};
use primitive::either::Either;
use resource::{
    constants::{
        encoding::StructFieldIDUInt,
        snapshot::{BUFFER_KEY_INLINE, BUFFER_VALUE_INLINE},
    },
    profile::StorageCounters,
};
use storage::{
    key_range::{KeyRange, RangeEnd, RangeStart},
    key_value::{StorageKey, StorageKeyArray, StorageKeyReference},
    snapshot::{
        ReadableSnapshot, SnapshotLookupMode, WritableSnapshot,
        write::{KnownToExist, Write},
    },
};
use tracing::{trace, warn};

use crate::{
    ConceptStatus,
    error::{ConceptReadError, ConceptWriteError},
    index::vector_index::VectorIndex,
    iterator::{InstanceEdgeWalk, InstanceIterator},
    thing::{
        ThingAPI,
        attribute::{Attribute, AttributeIterator},
        cleanup::CleanupIntervals,
        decode_attribute_ids, decode_role_players, encode_attribute_ids, encode_role_players,
        entity::Entity,
        has::Has,
        object::{HasIterator, HasReverseIterator, Object, ObjectAPI},
        relation::{IndexedRelationsIterator, LinksIterator, LinksReverseIterator, Relation, RolePlayer},
        statistics::Statistics,
        r#struct::StructIndexForAttributeTypeIterator,
        thing_manager::validation::{
            DataValidationError, cardinality_validation::CardinalityValidation,
            operation_time_validation::OperationTimeValidation,
        },
    },
    type_::{
        Capability, Independent, ObjectTypeAPI, OwnerAPI, PlayerAPI, TypeAPI,
        attribute_type::AttributeType,
        constraint::{Constraint, get_checked_cardinality_constraints},
        entity_type::EntityType,
        object_type::ObjectType,
        relation_type::RelationType,
        role_type::RoleType,
        type_manager::TypeManager,
    },
};

pub mod validation;

pub(crate) struct ModifiedOwnerHas {
    pub owner: Object,
    pub modified_attribute_types: HashSet<AttributeType>,
}

pub(crate) struct ModifiedRelationLinks {
    pub relation: Relation,
    pub modified_role_types: HashSet<RoleType>,
    pub removed_role_players: HashSet<(Object, RoleType)>,
}

pub(crate) struct ModifiedPlayerLinks {
    pub player: Object,
    pub modified_role_types: HashSet<RoleType>,
}

#[derive(Clone, Copy)]
struct RelationIndexQualification {
    qualified_before: bool,
    qualified_now: bool,
}

#[derive(Debug)]
pub struct ThingManager {
    vertex_generator: Arc<ThingVertexGenerator>,
    type_manager: Arc<TypeManager>,
    statistics: Arc<Statistics>,
    concept_persistence_guarantees: Option<Box<dyn ConceptPersistenceGuarantees>>,
    vector_index: Arc<VectorIndex>,
}

pub trait ConceptPersistenceGuarantees: fmt::Debug + Send + Sync {
    fn object_known_to_exist(&self, type_: ObjectType) -> KnownToExist;

    fn attribute_known_to_exist(&self, type_: AttributeType) -> KnownToExist;

    fn new_attribute_may_exist(&self, type_: AttributeType) -> bool;

    fn new_edge_may_exist(&self) -> bool;
}

impl ThingManager {
    pub fn new(
        vertex_generator: Arc<ThingVertexGenerator>,
        type_manager: Arc<TypeManager>,
        statistics: Arc<Statistics>,
        vector_index: Arc<VectorIndex>,
    ) -> Self {
        Self::new_with_concept_persistence_guarantees(vertex_generator, type_manager, statistics, vector_index, None)
    }

    pub fn new_with_concept_persistence_guarantees(
        vertex_generator: Arc<ThingVertexGenerator>,
        type_manager: Arc<TypeManager>,
        statistics: Arc<Statistics>,
        vector_index: Arc<VectorIndex>,
        concept_persistence_guarantees: Option<Box<dyn ConceptPersistenceGuarantees>>,
    ) -> Self {
        ThingManager { vertex_generator, type_manager, statistics, concept_persistence_guarantees, vector_index }
    }

    pub fn statistics(&self) -> &Statistics {
        &self.statistics
    }

    pub fn type_manager(&self) -> &TypeManager {
        &self.type_manager
    }

    pub fn vector_index(&self) -> &Arc<VectorIndex> {
        &self.vector_index
    }

    /// The committed index of a type, unless this transaction gave the type other parameters.
    pub fn committed_vector_index(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_type: AttributeType,
    ) -> Result<Option<&VectorIndex>, Box<ConceptReadError>> {
        let value_type = attribute_type.get_value_type_without_source(snapshot, self.type_manager())?;
        let index_parameters = self
            .vector_index
            .get_parameters_for_type(attribute_type.vertex().type_id_(), snapshot.open_sequence_number());
        Ok(index_parameters
            .is_some_and(|parameters| value_type == Some(ValueType::Vector(parameters)))
            .then_some(&*self.vector_index))
    }

    /// Return simple iterator of all Concept(Vertex) found for a specific instantiable Type
    /// If this type is an Attribute type, this iterator will not hide the Dependent attributes that have no owners.
    fn get_instances_in<T: ThingAPI>(
        &self,
        snapshot: &impl ReadableSnapshot,
        thing_type: T::TypeAPI,
        keyspace: EncodingKeyspace,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<T> {
        if thing_type.is_abstract(snapshot, self.type_manager()).unwrap() {
            return InstanceIterator::empty();
        }

        let prefix = <T as ThingAPI>::prefix_for_type(thing_type);
        let storage_key_prefix =
            <T as ThingAPI>::Vertex::build_prefix_type(prefix, thing_type.vertex().type_id_(), keyspace);
        let snapshot_iterator = snapshot
            .iterate_range(&KeyRange::new_within(storage_key_prefix, prefix.fixed_width_keys()), storage_counters);
        InstanceIterator::new(snapshot_iterator)
    }

    fn get_instances<T: ThingAPI>(
        &self,
        keyspace: EncodingKeyspace,
        snapshot: &impl ReadableSnapshot,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<T> {
        let (prefix_start, prefix_end_exclusive) = T::PREFIX_RANGE_INCLUSIVE;
        let key_start = T::Vertex::build_prefix_prefix(prefix_start, keyspace);
        let key_end = T::Vertex::build_prefix_prefix(prefix_end_exclusive, keyspace);
        let snapshot_iterator = snapshot.iterate_range(
            &KeyRange::new_variable_width(RangeStart::Inclusive(key_start), RangeEnd::EndPrefixInclusive(key_end)),
            storage_counters,
        );
        InstanceIterator::new(snapshot_iterator)
    }

    fn get_instances_in_range<T: ThingAPI>(
        &self,
        snapshot: &impl ReadableSnapshot,
        type_range: &impl RangeBounds<T::TypeAPI>,
        keyspace: EncodingKeyspace,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<T> {
        let start = match Self::start_type_bound_to_range_start_included_type(type_range.start_bound()) {
            None => return InstanceIterator::empty(),
            Some(start_type_included) => <T as ThingAPI>::Vertex::build_prefix_type(
                <T as ThingAPI>::prefix_for_type(start_type_included),
                start_type_included.vertex().type_id_(),
                keyspace,
            ),
        };
        let end = match Self::end_type_bound_to_range_end_included_type(type_range.end_bound()) {
            None => return InstanceIterator::empty(),
            Some(end_type_included) => <T as ThingAPI>::Vertex::build_prefix_type(
                <T as ThingAPI>::prefix_for_type(end_type_included),
                end_type_included.vertex().type_id_(),
                keyspace,
            ),
        };
        let key_range = KeyRange::new(
            RangeStart::Inclusive(start),
            RangeEnd::EndPrefixInclusive(end),
            <T as ThingAPI>::Vertex::FIXED_WIDTH_ENCODING,
        );
        InstanceIterator::new(snapshot.iterate_range(&key_range, storage_counters))
    }

    pub fn get_instance<T: ThingAPI>(
        &self,
        snapshot: &impl ReadableSnapshot,
        iid: &Bytes<'_, BUFFER_KEY_INLINE>,
        storage_counters: StorageCounters,
    ) -> Result<Option<T>, Box<ConceptReadError>> {
        let Some(vertex) = T::Vertex::try_decode(iid) else {
            return Err(Box::new(ConceptReadError::IidRepresentsWrongInstanceKind {}));
        };
        let as_concept = T::new(vertex);
        Ok(self.instance_exists(snapshot, &as_concept, storage_counters)?.then_some(as_concept))
    }

    pub fn get_objects_in(
        &self,
        snapshot: &impl ReadableSnapshot,
        object_type: ObjectType,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<Object> {
        self.get_instances_in(snapshot, object_type, <Object as ThingAPI>::Vertex::KEYSPACE, storage_counters)
    }

    pub fn get_objects_in_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        object_type_range: &impl RangeBounds<ObjectType>,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<Object> {
        self.get_instances_in_range(
            snapshot,
            object_type_range,
            <Object as ThingAPI>::Vertex::KEYSPACE,
            storage_counters,
        )
    }

    pub fn get_object(
        &self,
        snapshot: &impl ReadableSnapshot,
        iid: &Bytes<'_, BUFFER_KEY_INLINE>,
        storage_counters: StorageCounters,
    ) -> Result<Option<Object>, Box<ConceptReadError>> {
        self.get_instance::<Object>(snapshot, iid, storage_counters)
    }

    pub fn get_entities(
        &self,
        snapshot: &impl ReadableSnapshot,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<Entity> {
        self.get_instances::<Entity>(<Entity as ThingAPI>::Vertex::KEYSPACE, snapshot, storage_counters)
    }

    pub fn get_entities_in(
        &self,
        snapshot: &impl ReadableSnapshot,
        type_: EntityType,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<Entity> {
        self.get_instances_in(snapshot, type_, <Entity as ThingAPI>::Vertex::KEYSPACE, storage_counters)
    }

    pub fn get_entities_in_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        entity_type_range: &impl RangeBounds<EntityType>,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<Entity> {
        self.get_instances_in_range(
            snapshot,
            entity_type_range,
            <Entity as ThingAPI>::Vertex::KEYSPACE,
            storage_counters,
        )
    }

    pub fn get_relations(
        &self,
        snapshot: &impl ReadableSnapshot,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<Relation> {
        self.get_instances::<Relation>(<Relation as ThingAPI>::Vertex::KEYSPACE, snapshot, storage_counters)
    }

    pub fn get_relations_in(
        &self,
        snapshot: &impl ReadableSnapshot,
        type_: RelationType,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<Relation> {
        self.get_instances_in(snapshot, type_, <Relation as ThingAPI>::Vertex::KEYSPACE, storage_counters)
    }

    pub fn get_relations_in_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation_type_range: &impl RangeBounds<RelationType>,
        storage_counters: StorageCounters,
    ) -> InstanceIterator<Relation> {
        self.get_instances_in_range(
            snapshot,
            relation_type_range,
            <Relation as ThingAPI>::Vertex::KEYSPACE,
            storage_counters,
        )
    }

    pub fn get_attributes<Snapshot: ReadableSnapshot>(
        &self,
        snapshot: &Snapshot,
        storage_counters: StorageCounters,
    ) -> Result<impl Iterator<Item = Result<Attribute, Box<ConceptReadError>>>, Box<ConceptReadError>> {
        Ok(self
            .get_attributes_short(snapshot, storage_counters.clone())?
            .chain(self.get_attributes_long(snapshot, storage_counters)?))
    }

    pub fn get_attributes_short<Snapshot: ReadableSnapshot>(
        &self,
        snapshot: &Snapshot,
        storage_counters: StorageCounters,
    ) -> Result<AttributeIterator<InstanceIterator<Attribute>>, Box<ConceptReadError>> {
        let has_reverse_start = ThingEdgeHasReverse::prefix_from_prefix_short(Prefix::VertexAttribute);
        let range = KeyRange::new_within(has_reverse_start, Prefix::VertexAttribute.fixed_width_keys());
        let has_reverse_iterator = HasReverseIterator::new(snapshot.iterate_range(&range, storage_counters.clone()));
        Ok(AttributeIterator::new(
            self.get_instances::<Attribute>(AttributeVertex::keyspace_for_short_encoding(), snapshot, storage_counters),
            has_reverse_iterator,
            self.type_manager().get_independent_attribute_types(snapshot)?,
        ))
    }

    pub fn get_attributes_long<Snapshot: ReadableSnapshot>(
        &self,
        snapshot: &Snapshot,
        storage_counters: StorageCounters,
    ) -> Result<AttributeIterator<InstanceIterator<Attribute>>, Box<ConceptReadError>> {
        let has_reverse_start = ThingEdgeHasReverse::prefix_from_prefix_long(Prefix::VertexAttribute);
        let range = KeyRange::new_within(has_reverse_start, Prefix::VertexAttribute.fixed_width_keys());
        let has_reverse_iterator = HasReverseIterator::new(snapshot.iterate_range(&range, storage_counters.clone()));
        Ok(AttributeIterator::new(
            self.get_instances::<Attribute>(AttributeVertex::keyspace_for_long_encoding(), snapshot, storage_counters),
            has_reverse_iterator,
            self.type_manager().get_independent_attribute_types(snapshot)?,
        ))
    }

    pub fn get_attributes_in(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_type: AttributeType,
        storage_counters: StorageCounters,
    ) -> Result<AttributeIterator<InstanceIterator<Attribute>>, Box<ConceptReadError>> {
        let attribute_value_type =
            attribute_type.get_value_type_without_source(snapshot, self.type_manager.as_ref())?;
        let Some(value_type) = attribute_value_type.as_ref() else {
            return Ok(AttributeIterator::new_empty());
        };

        let has_reverse_prefix =
            ThingEdgeHasReverse::prefix_from_attribute_type(value_type.category(), attribute_type.vertex().type_id_());
        let range = KeyRange::new_within(has_reverse_prefix, ThingEdgeHasReverse::FIXED_WIDTH_ENCODING);
        let has_reverse_iterator = HasReverseIterator::new(snapshot.iterate_range(&range, storage_counters.clone()));
        Ok(AttributeIterator::new(
            self.get_instances_in(
                snapshot,
                attribute_type,
                AttributeVertex::keyspace_for_category(value_type.category()),
                storage_counters,
            ),
            has_reverse_iterator,
            self.type_manager().get_independent_attribute_types(snapshot)?,
        ))
    }

    pub fn get_attribute(
        &self,
        snapshot: &impl ReadableSnapshot,
        iid: &Bytes<'_, BUFFER_KEY_INLINE>,
        storage_counters: StorageCounters,
    ) -> Result<Option<Attribute>, Box<ConceptReadError>> {
        self.get_instance::<Attribute>(snapshot, iid, storage_counters)
    }

    pub(crate) fn get_attribute_value(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute: &Attribute,
        storage_counters: StorageCounters,
    ) -> Result<Value<'static>, Box<ConceptReadError>> {
        match attribute.vertex().attribute_id() {
            AttributeID::Boolean(id) => Ok(Value::Boolean(id.read().as_bool())),
            AttributeID::Integer(id) => Ok(Value::Integer(id.read().as_i64())),
            AttributeID::Double(id) => Ok(Value::Double(id.read().as_f64())),
            AttributeID::Decimal(id) => Ok(Value::Decimal(id.read().as_decimal())),
            AttributeID::Date(id) => Ok(Value::Date(id.read().as_naive_date())),
            AttributeID::DateTime(id) => Ok(Value::DateTime(id.read().as_naive_date_time())),
            AttributeID::DateTimeTZ(id) => Ok(Value::DateTimeTZ(id.read().as_date_time())),
            AttributeID::Duration(id) => Ok(Value::Duration(id.read().as_duration())),
            AttributeID::String(id) => {
                let string = if id.is_inline() {
                    String::from(id.get_inline_id_value().as_str())
                } else {
                    snapshot
                        .get_mapped(
                            attribute.vertex().into_storage_key().as_reference(),
                            |bytes| String::from(StringBytes::new(Bytes::<1>::Reference(bytes)).as_str()),
                            storage_counters,
                        )
                        .map_err(|error| Box::new(ConceptReadError::SnapshotGet { source: error }))?
                        .ok_or(ConceptReadError::InternalMissingAttributeValue {})?
                };
                Ok(Value::String(Cow::Owned(string)))
            }
            AttributeID::Struct(_id) => {
                let struct_value = snapshot
                    .get_mapped(
                        attribute.vertex().into_storage_key().as_reference(),
                        |bytes| StructBytes::new(Bytes::<1>::Reference(bytes)).as_struct(),
                        storage_counters,
                    )
                    .map_err(|error| Box::new(ConceptReadError::SnapshotGet { source: error }))?
                    .ok_or(ConceptReadError::InternalMissingAttributeValue {})?;
                Ok(Value::Struct(Cow::Owned(struct_value)))
            }
            AttributeID::Vector(_id) => {
                let vertex = attribute.vertex();
                let buffered = snapshot
                    .get_mapped_in_lookup_mode(
                        vertex.into_storage_key().as_reference(),
                        SnapshotLookupMode::BufferOnly,
                        |bytes| VectorBytes::new(Bytes::<1>::Reference(bytes)).as_vector(),
                        storage_counters,
                    )
                    .map_err(|error| Box::new(ConceptReadError::SnapshotGet { source: error }))?;
                let vector = match buffered {
                    Some(vector) => vector,
                    None => self
                        .vector_index
                        .get_value_by_attr_vertex(vertex, snapshot.open_sequence_number())
                        .ok_or(ConceptReadError::InternalMissingAttributeValue {})?,
                };
                Ok(Value::Vector(
                    VectorValue::new(Cow::Owned(vector), VectorPrecision::Float32)
                        .expect("Stored vector exceeds the maximum length"),
                ))
            }
        }
    }

    pub fn get_attribute_with_value(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_type: AttributeType,
        value: Value<'_>,
        storage_counters: StorageCounters,
    ) -> Result<Option<Attribute>, Box<ConceptReadError>> {
        let value_type = value.value_type();
        let attribute_value_type = attribute_type.get_value_type_without_source(snapshot, self.type_manager())?;
        if attribute_value_type.is_none() || attribute_value_type.as_ref().unwrap() != &value_type {
            return Ok(None);
        }

        let attribute = match value_type {
            ValueType::Boolean
            | ValueType::Integer
            | ValueType::Double
            | ValueType::Decimal
            | ValueType::Date
            | ValueType::DateTime
            | ValueType::DateTimeTZ
            | ValueType::Duration => {
                debug_assert!(AttributeID::is_inlineable(value.as_reference()));
                match self.get_attribute_with_value_inline(snapshot, attribute_type, value, storage_counters) {
                    Ok(Some(attribute)) => attribute,
                    fail => return fail,
                }
            }
            ValueType::String => {
                if AttributeID::is_inlineable(value.as_reference()) {
                    match self.get_attribute_with_value_inline(snapshot, attribute_type, value, storage_counters) {
                        Ok(Some(attribute)) => attribute,
                        fail => return fail,
                    }
                } else {
                    match self.vertex_generator.find_attribute_id_string_noinline(
                        attribute_type.vertex().type_id_(),
                        value.encode_string::<256>(),
                        snapshot,
                    ) {
                        Ok(Some(id)) => Attribute::new(AttributeVertex::new(
                            attribute_type.vertex().type_id_(),
                            AttributeID::String(id),
                        )),
                        Ok(None) => return Ok(None),
                        Err(err) => return Err(Box::new(ConceptReadError::SnapshotIterate { source: err })),
                    }
                }
            }
            ValueType::Struct(_) => {
                match self.vertex_generator.find_attribute_id_struct(
                    attribute_type.vertex().type_id_(),
                    value.encode_struct::<256>(),
                    snapshot,
                ) {
                    Ok(Some(id)) => Attribute::new(AttributeVertex::new(
                        attribute_type.vertex().type_id_(),
                        AttributeID::Struct(id),
                    )),
                    Ok(None) => return Ok(None),
                    Err(err) => return Err(Box::new(ConceptReadError::SnapshotIterate { source: err })),
                }
            }
            ValueType::Vector(_) => {
                let type_id = attribute_type.vertex().type_id_();
                match self.vertex_generator.find_attribute_id_vector(
                    type_id,
                    value.encode_vector::<256>(),
                    snapshot,
                    &|key| self.vector_index.get_value_by_key(type_id, key, snapshot.open_sequence_number()),
                ) {
                    Ok(Some(id)) => Attribute::new(AttributeVertex::new(
                        attribute_type.vertex().type_id_(),
                        AttributeID::Vector(id),
                    )),
                    Ok(None) => return Ok(None),
                    Err(err) => return Err(Box::new(ConceptReadError::SnapshotIterate { source: err })),
                }
            }
        };

        Ok(Some(attribute))
    }

    pub fn get_attributes_in_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_type: AttributeType,
        value_restriction: &ValueRestriction<'_>,
        storage_counters: StorageCounters,
    ) -> Result<AttributeIterator<InstanceIterator<Attribute>>, Box<ConceptReadError>> {
        let Some(attribute_value_type) = attribute_type.get_value_type_without_source(snapshot, self.type_manager())?
        else {
            return Ok(AttributeIterator::new_empty());
        };
        let value_type_category = attribute_value_type.category();
        match AttributeValueLookup::new(value_restriction, &[value_type_category]) {
            AttributeValueLookup::All => self.get_attributes_in(snapshot, attribute_type, storage_counters),
            AttributeValueLookup::Exact(value) => {
                let attribute_key = self
                    .get_attribute_vertex_prefix_for_equality(attribute_type.vertex().type_id_(), value.as_reference());
                let has_reverse_prefix = ThingEdgeHasReverse::prefix_from_attribute_vertex_prefix(
                    value_type_category,
                    attribute_key.bytes(),
                );
                let attributes_iterator = InstanceIterator::new(
                    snapshot.iterate_range(&KeyRange::new_within(attribute_key, false), storage_counters.clone()),
                );
                let has_reverse_range = KeyRange::new_within(has_reverse_prefix, false);
                let has_reverse_iterator =
                    HasReverseIterator::new(snapshot.iterate_range(&has_reverse_range, storage_counters));
                Ok(AttributeIterator::new(
                    attributes_iterator,
                    has_reverse_iterator,
                    self.type_manager().get_independent_attribute_types(snapshot)?,
                ))
            }
            AttributeValueLookup::Range(lower, upper) => self.get_attributes_in_value_range(
                snapshot,
                attribute_type,
                value_type_category,
                &(lower, upper),
                storage_counters,
            ),
            AttributeValueLookup::Empty => Ok(AttributeIterator::new_empty()),
        }
    }

    fn get_attributes_in_value_range<'a>(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_type: AttributeType,
        value_type_category: ValueTypeCategory,
        value_range: &'a impl RangeBounds<Value<'a>>,
        storage_counters: StorageCounters,
    ) -> Result<AttributeIterator<InstanceIterator<Attribute>>, Box<ConceptReadError>> {
        let Some((lower, upper)) = Self::get_value_range(value_type_category, value_range) else {
            return Ok(AttributeIterator::new_empty());
        };

        let start_attribute_vertex_bound = self.get_attribute_vertex_prefix_lower_bound(
            attribute_type.vertex().type_id_(),
            value_type_category,
            lower,
        );
        let end_attribute_vertex_bound = self.get_attribute_vertex_prefix_upper_bound(
            attribute_type.vertex().type_id_(),
            value_type_category,
            upper,
        );

        let has_reverse_start_prefix = start_attribute_vertex_bound
            .map(|start| ThingEdgeHasReverse::prefix_from_attribute_vertex_prefix(value_type_category, start.bytes()));
        let has_reverse_end_prefix = end_attribute_vertex_bound.map(|end| {
            ThingEdgeHasReverse::prefix_from_attribute_vertex_prefix(value_type_category, end.as_reference().bytes())
        });
        let range = KeyRange::new_variable_width(start_attribute_vertex_bound, end_attribute_vertex_bound);
        let attributes_iterator = InstanceIterator::new(snapshot.iterate_range(&range, storage_counters.clone()));
        let has_reverse_range = KeyRange::new_variable_width(has_reverse_start_prefix, has_reverse_end_prefix);
        let has_reverse_iterator =
            HasReverseIterator::new(snapshot.iterate_range(&has_reverse_range, storage_counters));
        Ok(AttributeIterator::new(
            attributes_iterator,
            has_reverse_iterator,
            self.type_manager().get_independent_attribute_types(snapshot)?,
        ))
    }

    fn get_attribute_vertex_prefix_lower_bound(
        &self,
        attribute_type_id: TypeID,
        attribute_value_type_category: ValueTypeCategory,
        value_lower_bound: Bound<Value<'_>>,
    ) -> RangeStart<StorageKey<'static, BUFFER_KEY_INLINE>> {
        let vertex_or_prefix = value_lower_bound
            .map(|lower_value| AttributeVertex::build_or_prefix_for_value_comparison(attribute_type_id, lower_value));
        match vertex_or_prefix {
            Bound::Included(Some(Either::First(vertex))) => RangeStart::Inclusive(vertex.into_storage_key()),
            Bound::Excluded(Some(Either::First(vertex))) => RangeStart::ExcludePrefix(vertex.into_storage_key()),
            Bound::Included(Some(Either::Second(incomplete_attribute_prefix)))
            | Bound::Excluded(Some(Either::Second(incomplete_attribute_prefix))) => {
                // we have to include values above the bound which may share prefix
                RangeStart::Inclusive(incomplete_attribute_prefix)
            }
            // an unordered value has no place in the key order, so the range starts at the type
            Bound::Included(None) | Bound::Excluded(None) | Bound::Unbounded => RangeStart::Inclusive(
                AttributeVertex::build_prefix_type(
                    AttributeVertex::PREFIX,
                    attribute_type_id,
                    AttributeVertex::keyspace_for_category(attribute_value_type_category),
                )
                .resize_to(),
            ),
        }
    }

    fn get_attribute_vertex_prefix_upper_bound(
        &self,
        attribute_type_id: TypeID,
        attribute_value_type_category: ValueTypeCategory,
        value_upper_bound: Bound<Value<'_>>,
    ) -> RangeEnd<StorageKey<'static, BUFFER_KEY_INLINE>> {
        let vertex_or_prefix = value_upper_bound
            .map(|upper_value| AttributeVertex::build_or_prefix_for_value_comparison(attribute_type_id, upper_value));
        match vertex_or_prefix {
            Bound::Included(Some(Either::First(vertex))) => RangeEnd::EndPrefixInclusive(vertex.into_storage_key()),
            Bound::Excluded(Some(Either::First(vertex))) => RangeEnd::EndPrefixExclusive(vertex.into_storage_key()),
            Bound::Included(Some(Either::Second(incomplete_attribute_prefix)))
            | Bound::Excluded(Some(Either::Second(incomplete_attribute_prefix))) => {
                // we have to include values below the bound which may share prefix
                RangeEnd::EndPrefixInclusive(incomplete_attribute_prefix)
            }
            // an unordered value has no place in the key order, so the range ends at the end of the type
            Bound::Included(None) | Bound::Excluded(None) | Bound::Unbounded => {
                let prefix = AttributeVertex::build_prefix_type(
                    AttributeVertex::PREFIX,
                    attribute_type_id,
                    AttributeVertex::keyspace_for_category(attribute_value_type_category),
                );
                let keyspace = prefix.keyspace_id();
                let mut array = prefix.into_bytes().into_array();
                array.increment().unwrap();
                let prefix_key = StorageKey::Array(StorageKeyArray::new_raw(keyspace, array));
                RangeEnd::EndPrefixExclusive(prefix_key.resize_to())
            }
        }
    }

    fn get_attribute_with_value_inline(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_type: AttributeType,
        value: Value<'_>,
        storage_counters: StorageCounters,
    ) -> Result<Option<Attribute>, Box<ConceptReadError>> {
        debug_assert!(AttributeID::is_inlineable(value.as_reference()));
        let attribute_value_type = attribute_type.get_value_type_without_source(snapshot, self.type_manager())?;
        if attribute_value_type.is_none() || attribute_value_type.as_ref().unwrap() != &value.value_type() {
            return Ok(None);
        }
        let vertex = AttributeVertex::new(attribute_type.vertex().type_id_(), AttributeID::build_inline(value));
        snapshot
            .get_mapped(vertex.into_storage_key().as_reference(), |_| Attribute::new(vertex), storage_counters)
            .map_err(|err| Box::new(ConceptReadError::SnapshotGet { source: err }))
    }

    pub(crate) fn get_player_relations_roles(
        &self,
        snapshot: &impl ReadableSnapshot,
        player: impl ObjectAPI,
        storage_counters: StorageCounters,
    ) -> impl Iterator<Item = Result<(Relation, RoleType, u64), Box<ConceptReadError>>> + 'static {
        let prefix = ThingEdgeLinks::prefix_reverse_from_player(player.vertex());
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &player).edges_lookup_mode();
        Iterator::map(
            LinksReverseIterator::new(snapshot.iterate_range_in_lookup_mode(
                &KeyRange::new_within(prefix, ThingEdgeLinks::FIXED_WIDTH_ENCODING_REVERSE),
                snapshot_lookup_mode,
                storage_counters,
            )),
            |result| {
                result.map(|(links, count)| {
                    let (relation, role) = links.into_relation_role();
                    (relation, role, count)
                })
            },
        )
    }

    pub(crate) fn get_attributes_grouped_by_deterministic_id(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_types: &[AttributeType],
        value_restriction: &ValueRestriction<'_>,
        storage_counters: StorageCounters,
    ) -> Result<
        impl for<'b> lending_iterator::LendingIterator<
            Item<'b> = Result<(&'b DeterministicAttributeIDPart, &'b [Attribute]), Box<ConceptReadError>>,
        >,
        Box<ConceptReadError>,
    > {
        let mut iterators = Vec::with_capacity(attribute_types.len());
        for attribute_type in attribute_types {
            iterators.push(self.get_attributes_in_range(
                snapshot,
                *attribute_type,
                value_restriction,
                storage_counters.clone(),
            )?);
        }
        Ok(KGroupBy::new(iterators, |attribute: &Attribute| attribute.vertex().attribute_id().deterministic_part()))
    }

    pub(crate) fn get_player_relations(
        &self,
        snapshot: &impl ReadableSnapshot,
        player: impl ObjectAPI,
        storage_counters: StorageCounters,
    ) -> impl Iterator<Item = Result<Relation, Box<ConceptReadError>>> {
        self.get_player_relations_roles(snapshot, player, storage_counters).map::<Result<Relation, _>, _>(|res| {
            let (rel, _, _) = res?;
            Ok(rel)
        })
    }

    pub(crate) fn get_player_relations_using_role(
        &self,
        snapshot: &impl ReadableSnapshot,
        player: impl ObjectAPI,
        role_type: RoleType,
        storage_counters: StorageCounters,
    ) -> impl Iterator<Item = Result<(Relation, u64), Box<ConceptReadError>>> {
        self.get_player_relations_roles(snapshot, player, storage_counters).filter_map::<Result<(Relation, u64), _>, _>(
            move |item| match item {
                Ok((rel, role, count)) => (role == role_type).then_some(Ok((rel, count))),
                Err(error) => Some(Err(error)),
            },
        )
    }

    pub(crate) fn owner_has_attribute_with_value(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner: impl ObjectAPI,
        attribute_type: AttributeType,
        value: Value<'_>,
        storage_counters: StorageCounters,
    ) -> Result<bool, Box<ConceptReadError>> {
        let value_type = value.value_type();
        OperationTimeValidation::validate_value_type_matches_attribute_type_for_read(
            snapshot,
            self,
            attribute_type,
            value_type.clone(),
        )?;

        let vertex = if AttributeID::is_inlineable(value.as_reference()) {
            // don't need to do an extra lookup to get the attribute vertex - if it exists, it will have this ID
            AttributeVertex::new(attribute_type.vertex().type_id_(), AttributeID::build_inline(value))
        } else {
            // non-inline attributes require an extra lookup before checking for the has edge existence
            let attribute = self.get_attribute_with_value(snapshot, attribute_type, value, storage_counters.clone())?;
            match attribute {
                Some(attribute) => attribute.vertex(),
                None => return Ok(false),
            }
        };

        let has = ThingEdgeHas::new(owner.vertex(), vertex);
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &owner).edges_lookup_mode();
        let has_exists = snapshot
            .get_mapped_in_lookup_mode(
                has.into_storage_key().as_reference(),
                snapshot_lookup_mode,
                |_value| true,
                storage_counters,
            )
            .map_err(|err| Box::new(ConceptReadError::SnapshotGet { source: err }))?
            .unwrap_or(false);
        Ok(has_exists)
    }

    pub(crate) fn owner_has_attribute(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner: impl ObjectAPI,
        attribute: &Attribute,
        storage_counters: StorageCounters,
    ) -> Result<bool, Box<ConceptReadError>> {
        let has = ThingEdgeHas::new(owner.vertex(), attribute.vertex());
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &owner).edges_lookup_mode();
        let has_exists = snapshot
            .get_mapped_in_lookup_mode(
                has.into_storage_key().as_reference(),
                snapshot_lookup_mode,
                |_value| true,
                storage_counters,
            )
            .map_err(|err| Box::new(ConceptReadError::SnapshotGet { source: err }))?
            .unwrap_or(false);
        Ok(has_exists)
    }

    pub fn get_has(&self, snapshot: &impl ReadableSnapshot, storage_counters: StorageCounters) -> HasIterator {
        let key_range = KeyRange::new_within(ThingEdgeHas::prefix(), ThingEdgeHas::FIXED_WIDTH_ENCODING);
        HasIterator::new(snapshot.iterate_range(&key_range, storage_counters))
    }

    pub fn get_has_in(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner_type: ObjectType,
        storage_counters: StorageCounters,
    ) -> HasIterator {
        let prefix = ThingEdgeHas::prefix_from_type(owner_type.vertex());
        let range = KeyRange::new_within(prefix, ThingEdgeHas::FIXED_WIDTH_ENCODING);
        HasIterator::new(snapshot.iterate_range(&range, storage_counters))
    }

    pub fn get_has_from_owner_type_range_unordered(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner_type_range: &impl RangeBounds<ObjectType>,
        storage_counters: StorageCounters,
    ) -> HasIterator {
        let start = match Self::start_type_bound_to_range_start_included_type(owner_type_range.start_bound()) {
            None => return HasIterator::new_empty(),
            Some(start_type_included) => ThingEdgeHas::prefix_from_type(start_type_included.vertex()),
        };
        let end = match Self::end_type_bound_to_range_end_included_type(owner_type_range.end_bound()) {
            None => return HasIterator::new_empty(),
            Some(end_type_included) => ThingEdgeHas::prefix_from_type(end_type_included.vertex()),
        };
        let key_range = KeyRange::new(
            RangeStart::Inclusive(start),
            RangeEnd::EndPrefixInclusive(end),
            ThingEdgeHas::FIXED_WIDTH_ENCODING,
        );
        HasIterator::new(snapshot.iterate_range(&key_range, storage_counters))
    }

    pub fn get_has_reverse_in(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_type: AttributeType,
        storage_counters: StorageCounters,
    ) -> Result<HasReverseIterator, Box<ConceptReadError>> {
        let Some(value_type) = attribute_type.get_value_type_without_source(snapshot, self.type_manager())? else {
            return Ok(HasReverseIterator::new_empty());
        };
        let prefix =
            ThingEdgeHasReverse::prefix_from_attribute_type(value_type.category(), attribute_type.vertex().type_id_());
        let range = KeyRange::new_within(prefix, ThingEdgeHasReverse::FIXED_WIDTH_ENCODING);
        Ok(HasReverseIterator::new(snapshot.iterate_range(&range, storage_counters)))
    }

    /// Given an attribute type, and a value restriction, return an iterator of Has where the owners satisfy it (best effort)
    /// For inlineable values, the restriction is fully respected; for large values it is an approximation and should still be checked afterward
    /// The owner types range hint is fully used when a single complete attribute vertex is matched, constructing the exact
    /// range [att type][att vertex][start owner type] --> [att type][att vertex][end owner type]
    /// Otherwise it only constrains the start and end of the range, so the Has's returned will likely contain owner
    /// types _not_ in the indicated range.
    pub fn get_has_reverse_in_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_type: AttributeType,
        value_restriction: &ValueRestriction<'_>,
        owner_types_range_hint: &impl RangeBounds<ObjectType>,
        storage_counters: StorageCounters,
    ) -> Result<HasReverseIterator, Box<ConceptReadError>> {
        let Some(attribute_value_type) = attribute_type.get_value_type_without_source(snapshot, self.type_manager())?
        else {
            return Ok(HasReverseIterator::new_empty());
        };
        let value_type_category = attribute_value_type.category();
        match AttributeValueLookup::new(value_restriction, &[value_type_category]) {
            AttributeValueLookup::All => self.get_has_reverse_in(snapshot, attribute_type, storage_counters),
            AttributeValueLookup::Exact(value) => {
                let key_range = match AttributeVertex::build_or_prefix_for_value_equality(
                    attribute_type.vertex().type_id_(),
                    value.as_reference(),
                    self.vertex_generator.hasher(),
                ) {
                    Either::First(vertex) => KeyRange::new(
                        Self::has_reverse_start_for_attribute(vertex, owner_types_range_hint),
                        Self::has_reverse_end_for_attribute(vertex, owner_types_range_hint),
                        ThingEdgeHasReverse::FIXED_WIDTH_ENCODING,
                    ),
                    Either::Second(prefix) => KeyRange::new_within(
                        ThingEdgeHasReverse::prefix_from_attribute_vertex_prefix(value_type_category, prefix.bytes())
                            .resize_to(),
                        ThingEdgeHasReverse::FIXED_WIDTH_ENCODING,
                    ),
                };
                Ok(HasReverseIterator::new(snapshot.iterate_range(&key_range, storage_counters)))
            }
            AttributeValueLookup::Range(lower, upper) => self.get_has_reverse_in_value_range(
                snapshot,
                attribute_type,
                value_type_category,
                &(lower, upper),
                owner_types_range_hint,
                storage_counters,
            ),
            AttributeValueLookup::Empty => Ok(HasReverseIterator::new_empty()),
        }
    }

    fn get_has_reverse_in_value_range<'a>(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute_type: AttributeType,
        value_type_category: ValueTypeCategory,
        range: &'a impl RangeBounds<Value<'a>>,
        owner_types_range_hint: &impl RangeBounds<ObjectType>,
        storage_counters: StorageCounters,
    ) -> Result<HasReverseIterator, Box<ConceptReadError>> {
        let Some((value_lower_bound, value_upper_bound)) = Self::get_value_range(value_type_category, range) else {
            return Ok(HasReverseIterator::new_empty());
        };

        let attribute_type_id = attribute_type.vertex().type_id_();
        let lower_vertex_or_prefix = value_lower_bound
            .map(|lower_value| AttributeVertex::build_or_prefix_for_value_comparison(attribute_type_id, lower_value));
        let has_range_start = match lower_vertex_or_prefix {
            Bound::Included(Some(Either::First(vertex))) => {
                Self::has_reverse_start_for_attribute(vertex, owner_types_range_hint)
            }
            Bound::Excluded(Some(Either::First(vertex))) => {
                // trick: increment the vertex, since it is complete, then concat the next type - this will help
                // with hitting the bloom filters
                let storage_key = vertex.into_storage_key();
                let mut byte_array = storage_key.into_owned_array().into_byte_array();
                byte_array.increment().unwrap();
                let next_attribute = AttributeVertex::decode(&byte_array);
                Self::has_reverse_start_for_attribute(next_attribute, owner_types_range_hint)
            }
            Bound::Included(Some(Either::Second(prefix))) | Bound::Excluded(Some(Either::Second(prefix))) => {
                // the prefix is incomplete: values above the bound may share it, so it must stay included, and we
                // shouldn't make assumptions about incrementing to get to value + 1 in sort order
                RangeStart::Inclusive(
                    ThingEdgeHasReverse::prefix_from_attribute_vertex_prefix(value_type_category, prefix.bytes())
                        .resize_to(),
                )
            }
            // an unordered value has no place in the key order, so the range starts at the type
            Bound::Included(None) | Bound::Excluded(None) | Bound::Unbounded => RangeStart::Inclusive(
                ThingEdgeHasReverse::prefix_from_attribute_type(value_type_category, attribute_type_id).resize_to(),
            ),
        };

        let upper_vertex_or_prefix = value_upper_bound
            .map(|upper_value| AttributeVertex::build_or_prefix_for_value_comparison(attribute_type_id, upper_value));
        let has_range_end = match upper_vertex_or_prefix {
            Bound::Included(Some(Either::First(vertex))) => {
                Self::has_reverse_end_for_attribute(vertex, owner_types_range_hint)
            }
            Bound::Excluded(Some(Either::First(vertex))) => {
                RangeEnd::EndPrefixExclusive(ThingEdgeHasReverse::prefix_from_attribute(vertex).resize_to())
            }
            Bound::Included(Some(Either::Second(prefix))) | Bound::Excluded(Some(Either::Second(prefix))) => {
                // the prefix is incomplete: values below the bound may share it, so it must stay included
                RangeEnd::EndPrefixInclusive(
                    ThingEdgeHasReverse::prefix_from_attribute_vertex_prefix(value_type_category, prefix.bytes())
                        .resize_to(),
                )
            }
            // an unordered value has no place in the key order, so the range ends at the end of the type
            Bound::Included(None) | Bound::Excluded(None) | Bound::Unbounded => RangeEnd::EndPrefixInclusive(
                ThingEdgeHasReverse::prefix_from_attribute_type(value_type_category, attribute_type_id).resize_to(),
            ),
        };
        let key_range = KeyRange::new(has_range_start, has_range_end, ThingEdgeHasReverse::FIXED_WIDTH_ENCODING);
        Ok(HasReverseIterator::new(snapshot.iterate_range(&key_range, storage_counters)))
    }

    // The start of the has-reverse edges of a complete attribute vertex, narrowed to the owner types hint
    fn has_reverse_start_for_attribute(
        vertex: AttributeVertex,
        owner_types_range_hint: &impl RangeBounds<ObjectType>,
    ) -> RangeStart<StorageKey<'static, { ThingEdgeHasReverse::LENGTH_BOUND_PREFIX_FROM_TO_TYPE }>> {
        match owner_types_range_hint.start_bound() {
            Bound::Included(start) => {
                let start_type = start.vertex();
                RangeStart::Inclusive(ThingEdgeHasReverse::prefix_from_attribute_to_type(vertex, start_type))
            }
            Bound::Excluded(start) => {
                // increment and treat as included
                let mut bytes: [u8; TypeVertex::LENGTH] = start.vertex().to_bytes().as_ref().try_into().unwrap();
                increment(&mut bytes).unwrap();
                let start_type = TypeVertex::decode(Bytes::Reference(&bytes));
                RangeStart::Inclusive(ThingEdgeHasReverse::prefix_from_attribute_to_type(vertex, start_type))
            }
            Bound::Unbounded => RangeStart::Inclusive(ThingEdgeHasReverse::prefix_from_attribute(vertex).resize_to()),
        }
    }

    // The end of the has-reverse edges of a complete attribute vertex, narrowed to the owner types hint
    fn has_reverse_end_for_attribute(
        vertex: AttributeVertex,
        owner_types_range_hint: &impl RangeBounds<ObjectType>,
    ) -> RangeEnd<StorageKey<'static, { ThingEdgeHasReverse::LENGTH_BOUND_PREFIX_FROM_TO_TYPE }>> {
        match owner_types_range_hint.end_bound() {
            Bound::Included(end) => {
                let end_type = end.vertex();
                RangeEnd::EndPrefixInclusive(ThingEdgeHasReverse::prefix_from_attribute_to_type(vertex, end_type))
            }
            Bound::Excluded(end) => {
                let end_type = end.vertex();
                RangeEnd::EndPrefixExclusive(ThingEdgeHasReverse::prefix_from_attribute_to_type(vertex, end_type))
            }
            Bound::Unbounded => {
                RangeEnd::EndPrefixInclusive(ThingEdgeHasReverse::prefix_from_attribute(vertex).resize_to())
            }
        }
    }

    pub fn get_attributes_by_struct_field<Snapshot: ReadableSnapshot>(
        &self,
        snapshot: &Snapshot,
        attribute_type: AttributeType,
        path_to_field: Vec<StructFieldIDUInt>,
        value: Value<'_>,
        storage_counters: StorageCounters,
    ) -> Result<impl Iterator<Item = Result<Attribute, Box<ConceptReadError>>>, Box<ConceptReadError>> {
        debug_assert!({
            let value_type =
                attribute_type.get_value_type_without_source(snapshot, &self.type_manager).unwrap().unwrap();
            value_type.category() == ValueTypeCategory::Struct
        });

        let index_attribute_iterator = Peekable::new(StructIndexForAttributeTypeIterator::new(
            snapshot,
            &self.vertex_generator,
            attribute_type,
            &path_to_field,
            value.as_reference(),
        )?);
        let has_reverse_prefix = ThingEdgeHasReverse::prefix_from_attribute_type(
            ValueTypeCategory::Struct,
            attribute_type.vertex().type_id_(),
        );
        let range = KeyRange::new_within(has_reverse_prefix, ThingEdgeHasReverse::FIXED_WIDTH_ENCODING);
        let has_reverse_iterator = HasReverseIterator::new(snapshot.iterate_range(&range, storage_counters));
        let iter = AttributeIterator::new(
            index_attribute_iterator,
            has_reverse_iterator,
            self.type_manager.get_independent_attribute_types(snapshot)?,
        );
        Ok(iter)
    }

    pub(crate) fn owner_get_has_unordered_all(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner: impl ObjectAPI,
        storage_counters: StorageCounters,
    ) -> Result<HasIterator, Box<ConceptReadError>> {
        let prefix = ThingEdgeHas::prefix_from_object(owner.vertex());
        let key_range = KeyRange::new_within(prefix, ThingEdgeHas::FIXED_WIDTH_ENCODING);
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &owner).edges_lookup_mode();
        Ok(HasIterator::new(snapshot.iterate_range_in_lookup_mode(&key_range, snapshot_lookup_mode, storage_counters)))
    }

    pub(crate) fn owner_get_has_unordered_in_value_type(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner: impl ObjectAPI,
        attribute_type_range_hint: &impl RangeBounds<AttributeType>,
        value_type_categories: &[ValueTypeCategory],
        value_restriction: &ValueRestriction<'_>,
        storage_counters: StorageCounters,
    ) -> Result<HasIterator, Box<ConceptReadError>> {
        let start_attribute_type =
            match Self::start_type_bound_to_range_start_included_type(attribute_type_range_hint.start_bound()) {
                None => return Ok(HasIterator::new_empty()),
                Some(start_type_included) => start_type_included,
            };
        let end_attribute_type =
            match Self::end_type_bound_to_range_end_included_type(attribute_type_range_hint.end_bound()) {
                None => return Ok(HasIterator::new_empty()),
                Some(end_type_included) => end_type_included,
            };
        match AttributeValueLookup::new(value_restriction, value_type_categories) {
            AttributeValueLookup::All => self.owner_get_has_unordered_in_value_range(
                snapshot,
                owner,
                start_attribute_type,
                end_attribute_type,
                value_type_categories,
                &(Bound::<Value<'_>>::Unbounded, Bound::<Value<'_>>::Unbounded),
                storage_counters,
            ),
            AttributeValueLookup::Exact(value) => {
                let start_attribute_type_id = start_attribute_type.vertex().type_id_();
                let start_attribute_key =
                    self.get_attribute_vertex_prefix_for_equality(start_attribute_type_id, value.as_reference());
                let start = RangeStart::Inclusive(ThingEdgeHas::prefix_from_object_to_type_with_attribute_prefix(
                    owner.vertex(),
                    start_attribute_key.bytes(),
                ));
                let end_attribute_type_id = end_attribute_type.vertex().type_id_();
                let end_attribute_key =
                    self.get_attribute_vertex_prefix_for_equality(end_attribute_type_id, value.as_reference());
                let end = RangeEnd::EndPrefixInclusive(ThingEdgeHas::prefix_from_object_to_type_with_attribute_prefix(
                    owner.vertex(),
                    end_attribute_key.bytes(),
                ));
                let key_range = KeyRange::new(start, end, ThingEdgeHas::FIXED_WIDTH_ENCODING);
                let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &owner).edges_lookup_mode();
                Ok(HasIterator::new(snapshot.iterate_range_in_lookup_mode(
                    &key_range,
                    snapshot_lookup_mode,
                    storage_counters,
                )))
            }
            AttributeValueLookup::Range(lower, upper) => self.owner_get_has_unordered_in_value_range(
                snapshot,
                owner,
                start_attribute_type,
                end_attribute_type,
                value_type_categories,
                &(lower, upper),
                storage_counters,
            ),
            AttributeValueLookup::Empty => Ok(HasIterator::new_empty()),
        }
    }

    fn owner_get_has_unordered_in_value_range<'a>(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner: impl ObjectAPI,
        start_attribute_type: AttributeType,
        end_attribute_type: AttributeType,
        value_type_categories: &[ValueTypeCategory],
        value_range: &'a impl RangeBounds<Value<'a>>,
        storage_counters: StorageCounters,
    ) -> Result<HasIterator, Box<ConceptReadError>> {
        let start_value_bound = match Self::get_value_lower_bound_across_types(value_type_categories, value_range) {
            None => return Ok(HasIterator::new_empty()),
            Some(lower_bound) => lower_bound,
        };
        let end_value_bound = match Self::get_value_upper_bound_across_types(value_type_categories, value_range) {
            None => return Ok(HasIterator::new_empty()),
            Some(upper_bound) => upper_bound,
        };
        let start = self.get_has_from_thing_to_type_unordered_start_bound(
            owner,
            start_attribute_type.vertex().type_id_(),
            start_value_bound,
        );
        let end = self.get_has_from_thing_to_type_unordered_end_bound(
            owner,
            end_attribute_type.vertex().type_id_(),
            end_value_bound,
        );
        let key_range = KeyRange::new(start, end, ThingEdgeHas::FIXED_WIDTH_ENCODING);
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &owner).edges_lookup_mode();
        Ok(HasIterator::new(snapshot.iterate_range_in_lookup_mode(&key_range, snapshot_lookup_mode, storage_counters)))
    }

    pub(crate) fn get_has_from_thing_to_type_unordered(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner: impl ObjectAPI,
        attribute_type: AttributeType,
        value_restriction: &ValueRestriction<'_>,
        storage_counters: StorageCounters,
    ) -> Result<
        Map<
            HasIterator,
            fn(Result<(Has, u64), Box<ConceptReadError>>) -> Result<(Attribute, u64), Box<ConceptReadError>>,
        >,
        Box<ConceptReadError>,
    > {
        let to_attribute: fn(
            Result<(Has, u64), Box<ConceptReadError>>,
        ) -> Result<(Attribute, u64), Box<ConceptReadError>> =
            |result| result.map(|(has, value)| (has.attribute(), value));
        let Some(attribute_value_type) = attribute_type.get_value_type_without_source(snapshot, self.type_manager())?
        else {
            return Ok(Iterator::map(HasIterator::new_empty(), to_attribute));
        };
        let value_type_category = attribute_value_type.category();
        let has_iterator = match AttributeValueLookup::new(value_restriction, &[value_type_category]) {
            AttributeValueLookup::All => self.get_has_from_thing_to_type_in_value_range(
                snapshot,
                owner,
                attribute_type,
                value_type_category,
                &(Bound::<Value<'_>>::Unbounded, Bound::<Value<'_>>::Unbounded),
                storage_counters,
            ),
            AttributeValueLookup::Exact(value) => {
                let attribute_type_id = attribute_type.vertex().type_id_();
                let attribute_key =
                    self.get_attribute_vertex_prefix_for_equality(attribute_type_id, value.as_reference());
                let prefix = ThingEdgeHas::prefix_from_object_to_type_with_attribute_prefix(
                    owner.vertex(),
                    attribute_key.bytes(),
                );
                let key_range = KeyRange::new_within(prefix, ThingEdgeHas::FIXED_WIDTH_ENCODING);
                let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &owner).edges_lookup_mode();
                HasIterator::new(snapshot.iterate_range_in_lookup_mode(
                    &key_range,
                    snapshot_lookup_mode,
                    storage_counters,
                ))
            }
            AttributeValueLookup::Range(lower, upper) => self.get_has_from_thing_to_type_in_value_range(
                snapshot,
                owner,
                attribute_type,
                value_type_category,
                &(lower, upper),
                storage_counters,
            ),
            AttributeValueLookup::Empty => HasIterator::new_empty(),
        };
        Ok(Iterator::map(has_iterator, to_attribute))
    }

    fn get_has_from_thing_to_type_in_value_range<'a>(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner: impl ObjectAPI,
        attribute_type: AttributeType,
        value_type_category: ValueTypeCategory,
        value_range: &'a impl RangeBounds<Value<'a>>,
        storage_counters: StorageCounters,
    ) -> HasIterator {
        let Some((value_lower_bound, value_upper_bound)) = Self::get_value_range(value_type_category, value_range)
        else {
            return HasIterator::new_empty();
        };
        let has_start_bound = self.get_has_from_thing_to_type_unordered_start_bound(
            owner,
            attribute_type.vertex().type_id_(),
            value_lower_bound,
        );
        let has_end_bound = self.get_has_from_thing_to_type_unordered_end_bound(
            owner,
            attribute_type.vertex().type_id_(),
            value_upper_bound,
        );
        let range = KeyRange::new(has_start_bound, has_end_bound, ThingEdgeHas::FIXED_WIDTH_ENCODING);
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &owner).edges_lookup_mode();
        HasIterator::new(snapshot.iterate_range_in_lookup_mode(&range, snapshot_lookup_mode, storage_counters))
    }

    fn get_attribute_vertex_prefix_for_equality(
        &self,
        attribute_type_id: TypeID,
        value: Value<'_>,
    ) -> StorageKey<'static, BUFFER_KEY_INLINE> {
        match AttributeVertex::build_or_prefix_for_value_equality(
            attribute_type_id,
            value,
            self.vertex_generator.hasher(),
        ) {
            Either::First(vertex) => vertex.into_storage_key(),
            Either::Second(prefix) => prefix,
        }
    }

    fn get_has_from_thing_to_type_unordered_start_bound(
        &self,
        owner: impl ObjectAPI,
        attribute_type_id: TypeID,
        value_lower_bound: Bound<Value<'_>>,
    ) -> RangeStart<StorageKey<'static, BUFFER_KEY_INLINE>> {
        let attribute_vertex_lower_bound = self.get_attribute_vertex_prefix_lower_bound(
            attribute_type_id,
            // ### DUMMY - IRRELEVANT - keyspace determined by Has edge later ###
            ValueTypeCategory::Boolean,
            // ### DUMMY - IRRELEVANT ###
            value_lower_bound,
        );
        attribute_vertex_lower_bound.map(|lower_bound| {
            ThingEdgeHas::prefix_from_object_to_type_with_attribute_prefix(owner.vertex(), lower_bound.bytes())
                .resize_to()
        })
    }

    fn get_has_from_thing_to_type_unordered_end_bound(
        &self,
        owner: impl ObjectAPI,
        attribute_type_id: TypeID,
        value_upper_bound: Bound<Value<'_>>,
    ) -> RangeEnd<StorageKey<'static, BUFFER_KEY_INLINE>> {
        let attribute_vertex_upper_bound = self.get_attribute_vertex_prefix_upper_bound(
            attribute_type_id,
            // ### DUMMY - IRRELEVANT - keyspace determined by Has edge later ###
            ValueTypeCategory::Boolean,
            // ### DUMMY - IRRELEVANT ###
            value_upper_bound,
        );
        attribute_vertex_upper_bound.map(|end| {
            ThingEdgeHas::prefix_from_object_to_type_with_attribute_prefix(owner.vertex(), end.bytes()).resize_to()
        })
    }

    pub(crate) fn get_has_from_thing_to_type_ordered(
        &self,
        snapshot: &impl ReadableSnapshot,
        owner: impl ObjectAPI,
        attribute_type: AttributeType,
        storage_counters: StorageCounters,
    ) -> Result<Vec<Attribute>, Box<ConceptReadError>> {
        let key = build_object_vertex_property_has_order(owner.vertex(), attribute_type.vertex());
        let attribute_value_type = attribute_type.get_value_type_without_source(snapshot, self.type_manager())?;
        let value_type = match attribute_value_type.as_ref() {
            None => return Ok(Vec::new()),
            Some(value_type) => value_type,
        };
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &owner).edges_lookup_mode();
        let attributes = snapshot
            .get_mapped_in_lookup_mode(
                key.into_storage_key().as_reference(),
                snapshot_lookup_mode,
                |bytes| {
                    decode_attribute_ids(value_type.category(), bytes)
                        .map(|id| Attribute::new(AttributeVertex::new(attribute_type.vertex().type_id_(), id)))
                        .collect()
                },
                storage_counters,
            )
            .map_err(|err| Box::new(ConceptReadError::SnapshotGet { source: err }))?
            .unwrap_or_else(Vec::new);
        Ok(attributes)
    }

    pub(crate) fn get_owners<Snapshot: ReadableSnapshot>(
        &self,
        snapshot: &Snapshot,
        attribute: &Attribute,
        storage_counters: StorageCounters,
    ) -> impl Iterator<Item = Result<(Object, u64), Box<ConceptReadError>>> + use<Snapshot> {
        let prefix = ThingEdgeHasReverse::prefix_from_attribute(attribute.vertex());
        Iterator::map(
            HasReverseIterator::new(snapshot.iterate_range(
                &KeyRange::new_within(prefix, ThingEdgeHasReverse::FIXED_WIDTH_ENCODING),
                storage_counters,
            )),
            |result| result.map(|(has, count)| (has.owner(), count)),
        )
    }

    pub(crate) fn get_owners_by_type<Snapshot: ReadableSnapshot, Owner: ObjectTypeAPI>(
        &self,
        snapshot: &Snapshot,
        attribute: &Attribute,
        owner_type: Owner,
        storage_counters: StorageCounters,
    ) -> impl Iterator<Item = Result<(Object, u64), Box<ConceptReadError>>> + use<Snapshot, Owner> {
        let prefix = ThingEdgeHasReverse::prefix_from_attribute_to_type(attribute.vertex(), owner_type.vertex());
        Iterator::map(
            HasReverseIterator::new(snapshot.iterate_range(
                &KeyRange::new_within(prefix, ThingEdgeHasReverse::FIXED_WIDTH_ENCODING),
                storage_counters,
            )),
            |result| result.map(|(has, count)| (has.owner(), count)),
        )
    }

    pub fn get_has_reverse_by_attribute_and_owner_type_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute: &Attribute,
        owner_type_range: &impl RangeBounds<ObjectType>,
        storage_counters: StorageCounters,
    ) -> HasReverseIterator {
        let range_start = match owner_type_range.start_bound() {
            Bound::Included(owner_start) => RangeStart::Inclusive(ThingEdgeHasReverse::prefix_from_attribute_to_type(
                attribute.vertex(),
                owner_start.vertex(),
            )),
            Bound::Excluded(owner_start) => RangeStart::ExcludePrefix(
                ThingEdgeHasReverse::prefix_from_attribute_to_type(attribute.vertex(), owner_start.vertex()),
            ),
            Bound::Unbounded => RangeStart::Inclusive(ThingEdgeHasReverse::prefix_from_attribute_to_type_parts(
                attribute.vertex(),
                Prefix::MIN_OBJECT_TYPE_PREFIX,
                TypeID::MIN,
            )),
        };
        let range_end = match owner_type_range.end_bound() {
            Bound::Included(owner_end) => RangeEnd::EndPrefixInclusive(
                ThingEdgeHasReverse::prefix_from_attribute_to_type(attribute.vertex(), owner_end.vertex()),
            ),
            Bound::Excluded(owner_end) => RangeEnd::EndPrefixExclusive(
                ThingEdgeHasReverse::prefix_from_attribute_to_type(attribute.vertex(), owner_end.vertex()),
            ),
            Bound::Unbounded => RangeEnd::EndPrefixInclusive(ThingEdgeHasReverse::prefix_from_attribute_to_type_parts(
                attribute.vertex(),
                Prefix::MAX_OBJECT_TYPE_PREFIX,
                TypeID::MAX,
            )),
        };
        let key_range = KeyRange::new(range_start, range_end, ThingEdgeHasReverse::FIXED_WIDTH_ENCODING);
        HasReverseIterator::new(snapshot.iterate_range(&key_range, storage_counters))
    }

    pub fn get_has_reverse_grouped_by_deterministic_id<Snapshot: ReadableSnapshot>(
        &self,
        snapshot: &Snapshot,
        attribute_types: &[AttributeType],
        value_restriction: &ValueRestriction<'_>,
        storage_counters: StorageCounters,
    ) -> Result<
        impl for<'b> lending_iterator::LendingIterator<
            Item<'b> = Result<(&'b DeterministicAttributeIDPart, &'b [(Has, u64)]), Box<ConceptReadError>>,
        >,
        Box<ConceptReadError>,
    > {
        let mut iterators = Vec::with_capacity(attribute_types.len());
        for attribute_type in attribute_types {
            iterators.push(self.get_has_reverse_in_range(
                snapshot,
                *attribute_type,
                value_restriction,
                &..,
                storage_counters.clone(),
            )?);
        }
        Ok(KGroupBy::new(iterators, |(has, _): &(Has, u64)| {
            has.attribute().vertex().attribute_id().deterministic_part()
        }))
    }

    pub(crate) fn has_owners(
        &self,
        snapshot: &impl ReadableSnapshot,
        attribute: &Attribute,
        buffered_only: bool,
    ) -> bool {
        let prefix = ThingEdgeHasReverse::prefix_from_attribute(attribute.vertex());
        snapshot.any_in_range(&KeyRange::new_within(prefix, ThingEdgeHasReverse::FIXED_WIDTH_ENCODING), buffered_only)
    }

    pub(crate) fn has_links(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation: Relation,
        buffered_only: bool, // FIXME use enums
    ) -> bool {
        let prefix = ThingEdgeLinks::prefix_from_relation(relation.vertex());
        snapshot.any_in_range(&KeyRange::new_within(prefix, ThingEdgeLinks::FIXED_WIDTH_ENCODING), buffered_only)
    }

    pub fn get_links(&self, snapshot: &impl ReadableSnapshot, storage_counters: StorageCounters) -> LinksIterator {
        let key_range = &KeyRange::new_within(ThingEdgeLinks::prefix(), ThingEdgeLinks::FIXED_WIDTH_ENCODING);
        LinksIterator::new(snapshot.iterate_range(key_range, storage_counters))
    }

    pub fn get_links_in(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation_type: RelationType,
        storage_counters: StorageCounters,
    ) -> LinksIterator {
        let prefix = ThingEdgeLinks::prefix_from_relation_type(relation_type.vertex().type_id_());
        let range = KeyRange::new_within(prefix, ThingEdgeLinks::FIXED_WIDTH_ENCODING);
        LinksIterator::new(snapshot.iterate_range(&range, storage_counters))
    }

    pub fn get_links_by_relation_type_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation_type_range: &impl RangeBounds<RelationType>,
        storage_counters: StorageCounters,
    ) -> LinksIterator {
        let start = match Self::start_type_bound_to_range_start_included_type(relation_type_range.start_bound()) {
            None => return LinksIterator::new_empty(),
            Some(start_type) => ThingEdgeLinks::prefix_from_relation_type(start_type.vertex().type_id_()),
        };
        let end = match Self::end_type_bound_to_range_end_included_type(relation_type_range.end_bound()) {
            None => return LinksIterator::new_empty(),
            Some(end_type) => ThingEdgeLinks::prefix_from_relation_type(end_type.vertex().type_id_()),
        };
        LinksIterator::new(snapshot.iterate_range(
            &KeyRange::new(
                RangeStart::Inclusive(start),
                RangeEnd::EndPrefixInclusive(end),
                ThingEdgeLinks::FIXED_WIDTH_ENCODING,
            ),
            storage_counters,
        ))
    }

    pub fn get_links_by_relation_and_player_type_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation: Relation,
        player_type_range: &impl RangeBounds<ObjectType>,
        storage_counters: StorageCounters,
    ) -> LinksIterator {
        let start = match Self::start_type_bound_to_range_start_included_type(player_type_range.start_bound()) {
            None => return LinksIterator::new_empty(),
            Some(start_type) => {
                ThingEdgeLinks::prefix_from_relation_player_type(relation.vertex(), start_type.vertex())
            }
        };
        let end = match Self::end_type_bound_to_range_end_included_type(player_type_range.end_bound()) {
            None => return LinksIterator::new_empty(),
            Some(end_type) => ThingEdgeLinks::prefix_from_relation_player_type(relation.vertex(), end_type.vertex()),
        };
        let key_range = KeyRange::new(
            RangeStart::Inclusive(start),
            RangeEnd::EndPrefixInclusive(end),
            ThingEdgeLinks::FIXED_WIDTH_ENCODING,
        );
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &relation).edges_lookup_mode();
        LinksIterator::new(snapshot.iterate_range_in_lookup_mode(&key_range, snapshot_lookup_mode, storage_counters))
    }

    pub fn get_links_by_relation_and_player(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation: Relation,
        player: impl ObjectAPI,
        storage_counters: StorageCounters,
    ) -> LinksIterator {
        let prefix = ThingEdgeLinks::prefix_from_relation_player(relation.vertex(), player.vertex());
        let snapshot_lookup_mode = ObjectOrigin::of_links(snapshot, relation, &player).edges_lookup_mode();
        LinksIterator::new(snapshot.iterate_range_in_lookup_mode(
            &KeyRange::new_within(prefix, ThingEdgeLinks::FIXED_WIDTH_ENCODING),
            snapshot_lookup_mode,
            storage_counters,
        ))
    }

    pub fn get_links_reverse_in(
        &self,
        snapshot: &impl ReadableSnapshot,
        player_type: ObjectType,
        storage_counters: StorageCounters,
    ) -> LinksReverseIterator {
        let prefix = ThingEdgeLinks::prefix_reverse_from_player_type(
            player_type.vertex().prefix(),
            player_type.vertex().type_id_(),
        );
        let range = KeyRange::new_within(prefix, ThingEdgeLinks::FIXED_WIDTH_ENCODING);
        LinksReverseIterator::new(snapshot.iterate_range(&range, storage_counters))
    }

    pub fn get_links_reverse_by_player_type_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        player_type_range: &impl RangeBounds<ObjectType>,
        storage_counters: StorageCounters,
    ) -> LinksReverseIterator {
        let range_start = match Self::start_type_bound_to_range_start_included_type(player_type_range.start_bound()) {
            None => return LinksReverseIterator::new_empty(),
            Some(start_type) => ThingEdgeLinks::prefix_reverse_from_player_type(
                start_type.vertex().prefix(),
                start_type.vertex().type_id_(),
            ),
        };
        let range_end = match Self::end_type_bound_to_range_end_included_type(player_type_range.end_bound()) {
            None => return LinksReverseIterator::new_empty(),
            Some(end_type) => ThingEdgeLinks::prefix_reverse_from_player_type(
                end_type.vertex().prefix(),
                end_type.vertex().type_id_(),
            ),
        };
        LinksReverseIterator::new(snapshot.iterate_range(
            &KeyRange::new(
                RangeStart::Inclusive(range_start),
                RangeEnd::EndPrefixInclusive(range_end),
                ThingEdgeLinks::FIXED_WIDTH_ENCODING,
            ),
            storage_counters,
        ))
    }

    pub fn get_links_reverse_by_player_and_relation_type_range(
        &self,
        snapshot: &impl ReadableSnapshot,
        player: impl ObjectAPI,
        relation_type_range: &impl RangeBounds<RelationType>,
        storage_counters: StorageCounters,
    ) -> LinksReverseIterator {
        let range_start = match Self::start_type_bound_to_range_start_included_type(relation_type_range.start_bound()) {
            None => return LinksReverseIterator::new_empty(),
            Some(start_type) => ThingEdgeLinks::prefix_reverse_from_player_relation_type(
                player.vertex(),
                start_type.vertex().type_id_(),
            ),
        };
        let range_end = match Self::end_type_bound_to_range_end_included_type(relation_type_range.end_bound()) {
            None => return LinksReverseIterator::new_empty(),
            Some(end_type) => {
                ThingEdgeLinks::prefix_reverse_from_player_relation_type(player.vertex(), end_type.vertex().type_id_())
            }
        };
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &player).edges_lookup_mode();
        LinksReverseIterator::new(snapshot.iterate_range_in_lookup_mode(
            &KeyRange::new(
                RangeStart::Inclusive(range_start),
                RangeEnd::EndPrefixInclusive(range_end),
                ThingEdgeLinks::FIXED_WIDTH_ENCODING,
            ),
            snapshot_lookup_mode,
            storage_counters,
        ))
    }

    pub(crate) fn has_role_player(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation: Relation,
        player: impl ObjectAPI,
        role_type: RoleType,
        storage_counters: StorageCounters,
    ) -> Result<bool, Box<ConceptReadError>> {
        let links = ThingEdgeLinks::new(relation.vertex(), player.vertex(), role_type.vertex());
        let snapshot_lookup_mode = ObjectOrigin::of_links(snapshot, relation, &player).edges_lookup_mode();
        let links_exists = snapshot
            .get_mapped_in_lookup_mode(
                links.into_storage_key().as_reference(),
                snapshot_lookup_mode,
                |_| true,
                storage_counters,
            )
            .map_err(|err| Box::new(ConceptReadError::SnapshotGet { source: err }))?
            .unwrap_or(false);
        Ok(links_exists)
    }

    pub(crate) fn get_role_players<Snapshot: ReadableSnapshot>(
        &self,
        snapshot: &Snapshot,
        relation: Relation,
        storage_counters: StorageCounters,
    ) -> impl Iterator<Item = Result<(RolePlayer, u64), Box<ConceptReadError>>> + use<Snapshot> {
        let prefix = ThingEdgeLinks::prefix_from_relation(relation.vertex());
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &relation).edges_lookup_mode();
        Iterator::map(
            LinksIterator::new(snapshot.iterate_range_in_lookup_mode(
                &KeyRange::new_within(prefix, ThingEdgeLinks::FIXED_WIDTH_ENCODING),
                snapshot_lookup_mode,
                storage_counters,
            )),
            |result| result.map(|(links, count)| (links.into_role_player(), count)),
        )
    }

    pub(crate) fn get_role_players_ordered(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation: Relation,
        role_type: RoleType,
        storage_counters: StorageCounters,
    ) -> Result<Vec<Object>, Box<ConceptReadError>> {
        let key = build_object_vertex_property_links_order(relation.vertex(), role_type.into_vertex());
        let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &relation).edges_lookup_mode();
        let players = snapshot
            .get_mapped_in_lookup_mode(
                key.into_storage_key().as_reference(),
                snapshot_lookup_mode,
                |bytes| decode_role_players(bytes).map(Object::new).collect(),
                storage_counters,
            )
            .map_err(|err| Box::new(ConceptReadError::SnapshotGet { source: err }))?
            .unwrap_or_else(Vec::new);
        Ok(players)
    }

    pub(crate) fn get_role_players_role<Snapshot: ReadableSnapshot>(
        &self,
        snapshot: &Snapshot,
        relation: Relation,
        role_type: RoleType,
        storage_counters: StorageCounters,
    ) -> impl Iterator<Item = Result<(RolePlayer, u64), Box<ConceptReadError>>> + use<Snapshot> {
        self.get_role_players(snapshot, relation, storage_counters).filter_map::<Result<(RolePlayer, u64), _>, _>(
            move |item| match item {
                Ok((role_player, count)) => (role_player.role_type() == role_type).then_some(Ok((role_player, count))),
                Err(error) => Some(Err(error)),
            },
        )
    }

    fn indexed_relation_prefix_in_relation_type(
        relation_type: RelationType,
        start_player_type: ObjectType,
    ) -> StorageKey<'static, { ThingEdgeIndexedRelation::LENGTH_PREFIX_REL_TYPE_ID_START_TYPE }> {
        ThingEdgeIndexedRelation::prefix_relation_type_start_type(
            relation_type.vertex().type_id_(),
            start_player_type.vertex(),
        )
    }

    pub fn get_indexed_relations_in(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation_type: RelationType,
        start_player_type_range: impl RangeBounds<ObjectType>,
        storage_counters: StorageCounters,
    ) -> Result<IndexedRelationsIterator, Box<ConceptReadError>> {
        let start = match Self::start_type_bound_to_range_start_included_type(start_player_type_range.start_bound()) {
            None => return Ok(IndexedRelationsIterator::new_empty()),
            Some(start_player_type) => Self::indexed_relation_prefix_in_relation_type(relation_type, start_player_type),
        };
        let end = match Self::end_type_bound_to_range_end_included_type(start_player_type_range.end_bound()) {
            None => return Ok(IndexedRelationsIterator::new_empty()),
            Some(end_player_type) => Self::indexed_relation_prefix_in_relation_type(relation_type, end_player_type),
        };
        let range = &KeyRange::new(
            RangeStart::Inclusive(start),
            RangeEnd::EndPrefixInclusive(end),
            ThingEdgeIndexedRelation::FIXED_WIDTH_ENCODING,
        );
        self.iterate_indexed_relations(snapshot, range, relation_type, storage_counters)
    }

    pub(crate) fn has_indexed_relation_player(
        &self,
        snapshot: &impl ReadableSnapshot,
        start_player: impl ObjectAPI,
        end_player: Object,
        relation: Relation,
        start_role: RoleType,
        end_role: RoleType,
        storage_counters: StorageCounters,
    ) -> Result<bool, Box<ConceptReadError>> {
        if !relation.type_().relation_index_available(snapshot, self.type_manager())? {
            Err(ConceptReadError::RelationIndexNotAvailable {
                relation_label: relation.type_().get_label(snapshot, self.type_manager())?.to_owned(),
            })?;
        }
        let edge = ThingEdgeIndexedRelation::new(
            start_player.vertex(),
            end_player.vertex(),
            relation.vertex(),
            start_role.vertex().type_id_(),
            end_role.vertex().type_id_(),
        );
        snapshot
            .get::<BUFFER_KEY_INLINE>(edge.into_storage_key().as_reference(), storage_counters)
            .map(|option| option.is_some())
            .map_err(|err| Box::new(ConceptReadError::SnapshotGet { source: err }))
    }

    pub(crate) fn get_indexed_relation_players_from(
        &self,
        snapshot: &impl ReadableSnapshot,
        start: impl ObjectAPI,
        relation_type: RelationType,
        storage_counters: StorageCounters,
    ) -> Result<IndexedRelationsIterator, Box<ConceptReadError>> {
        let prefix = ThingEdgeIndexedRelation::prefix_start(relation_type.vertex().type_id_(), start.vertex());
        self.iterate_indexed_relations(
            snapshot,
            &KeyRange::new_within(prefix, ThingEdgeIndexedRelation::FIXED_WIDTH_ENCODING),
            relation_type,
            storage_counters,
        )
    }

    pub(crate) fn get_indexed_relations_between(
        &self,
        snapshot: &impl ReadableSnapshot,
        start: impl ObjectAPI,
        end: impl ObjectAPI,
        relation_type: RelationType,
        storage_counters: StorageCounters,
    ) -> Result<IndexedRelationsIterator, Box<ConceptReadError>> {
        let prefix =
            ThingEdgeIndexedRelation::prefix_start_end(relation_type.vertex().type_id_(), start.vertex(), end.vertex());
        self.iterate_indexed_relations(
            snapshot,
            &KeyRange::new_within(prefix, ThingEdgeIndexedRelation::FIXED_WIDTH_ENCODING),
            relation_type,
            storage_counters,
        )
    }

    pub(crate) fn get_indexed_relation_roles(
        &self,
        snapshot: &impl ReadableSnapshot,
        start: impl ObjectAPI,
        end: impl ObjectAPI,
        relation: Relation,
        storage_counters: StorageCounters,
    ) -> Result<IndexedRelationsIterator, Box<ConceptReadError>> {
        let prefix =
            ThingEdgeIndexedRelation::prefix_start_end_relation(start.vertex(), end.vertex(), relation.vertex());
        self.iterate_indexed_relations(
            snapshot,
            &KeyRange::new_within(prefix, ThingEdgeIndexedRelation::FIXED_WIDTH_ENCODING),
            relation.type_(),
            storage_counters,
        )
    }

    pub(crate) fn get_indexed_relation_end_roles(
        &self,
        snapshot: &impl ReadableSnapshot,
        start: impl ObjectAPI,
        end: impl ObjectAPI,
        relation: Relation,
        start_role: RoleType,
        storage_counters: StorageCounters,
    ) -> Result<IndexedRelationsIterator, Box<ConceptReadError>> {
        let prefix = ThingEdgeIndexedRelation::prefix_start_end_relation_startrole(
            start.vertex(),
            end.vertex(),
            relation.vertex(),
            start_role.vertex(),
        );
        self.iterate_indexed_relations(
            snapshot,
            &KeyRange::new_within(prefix, ThingEdgeIndexedRelation::FIXED_WIDTH_ENCODING),
            relation.type_(),
            storage_counters,
        )
    }

    pub(crate) fn get_indexed_relations(
        &self,
        snapshot: &impl ReadableSnapshot,
        storage_counters: StorageCounters,
    ) -> IndexedRelationsIterator {
        let key_range =
            KeyRange::new_within(ThingEdgeIndexedRelation::prefix(), ThingEdgeIndexedRelation::FIXED_WIDTH_ENCODING);
        IndexedRelationsIterator::new(snapshot.iterate_range(&key_range, storage_counters))
    }

    fn iterate_indexed_relations<const INLINE_SIZE: usize>(
        &self,
        snapshot: &impl ReadableSnapshot,
        range: &KeyRange<StorageKey<'_, INLINE_SIZE>>,
        relation_type: RelationType,
        storage_counters: StorageCounters,
    ) -> Result<IndexedRelationsIterator, Box<ConceptReadError>> {
        if !relation_type.relation_index_available(snapshot, self.type_manager())? {
            Err(ConceptReadError::RelationIndexNotAvailable {
                relation_label: relation_type.get_label(snapshot, self.type_manager())?.to_owned(),
            })?;
        }
        Ok(IndexedRelationsIterator::new(snapshot.iterate_range(range, storage_counters)))
    }

    pub(crate) fn get_status(
        &self,
        snapshot: &impl ReadableSnapshot,
        vertex: impl ThingVertex,
        storage_counters: StorageCounters,
    ) -> Result<ConceptStatus, Box<ConceptReadError>> {
        let key = vertex.clone().into_storage_key();
        match self.get_buffered_status(snapshot, key.as_reference()) {
            Some(status) => Ok(status),
            None if self.is_persisted_in_storage(snapshot, vertex, storage_counters)? => Ok(ConceptStatus::Persisted),
            None => Ok(ConceptStatus::Nonexistent),
        }
    }

    pub(crate) fn get_buffered_status(
        &self,
        snapshot: &impl ReadableSnapshot,
        key: StorageKeyReference<'_>,
    ) -> Option<ConceptStatus> {
        snapshot.get_write(key).map(|write| match write {
            Write::Insert { .. } => ConceptStatus::Inserted,
            Write::Put { .. } => ConceptStatus::Put,
            Write::Delete { .. } => ConceptStatus::Deleted,
        })
    }

    pub(crate) fn is_persisted_in_storage(
        &self,
        snapshot: &impl ReadableSnapshot,
        vertex: impl ThingVertex,
        storage_counters: StorageCounters,
    ) -> Result<bool, Box<ConceptReadError>> {
        if let Some(concept_persistence_guarantees) = &self.concept_persistence_guarantees {
            // TODO: ugly hack to get around generic trait method: re-decode
            let prefix = vertex.prefix();
            let type_id = vertex.type_id_();
            let known_to_exist = match prefix {
                Prefix::VertexEntity => concept_persistence_guarantees
                    .object_known_to_exist(ObjectType::Entity(EntityType::build_from_type_id(type_id))),
                Prefix::VertexRelation => concept_persistence_guarantees
                    .object_known_to_exist(ObjectType::Relation(RelationType::build_from_type_id(type_id))),
                Prefix::VertexAttribute => {
                    concept_persistence_guarantees.attribute_known_to_exist(AttributeType::build_from_type_id(type_id))
                }
                _ => unreachable!("Expected a thing vertex, got prefix {prefix:?}"),
            };
            match known_to_exist {
                KnownToExist::Exists => return Ok(true),
                KnownToExist::NonExistent => return Ok(false),
                KnownToExist::Unknown => {}
            }
        }
        let key = vertex.into_storage_key();
        Ok(snapshot
            .get_mapped_in_lookup_mode(key.as_reference(), SnapshotLookupMode::StorageOnly, |_| (), storage_counters)
            .map_err(|source| Box::new(ConceptReadError::SnapshotGet { source }))?
            .is_some())
    }

    pub fn instance_exists(
        &self,
        snapshot: &impl ReadableSnapshot,
        instance: &impl ThingAPI,
        storage_counters: StorageCounters,
    ) -> Result<bool, Box<ConceptReadError>> {
        match self.get_status(snapshot, instance.vertex(), storage_counters)? {
            ConceptStatus::Inserted | ConceptStatus::Put | ConceptStatus::Persisted => Ok(true),
            ConceptStatus::Deleted | ConceptStatus::Nonexistent => Ok(false),
        }
    }

    pub fn type_exists(
        &self,
        snapshot: &impl ReadableSnapshot,
        type_: impl TypeAPI,
        storage_counters: StorageCounters,
    ) -> Result<bool, Box<ConceptReadError>> {
        snapshot
            .contains(type_.vertex().into_storage_key().as_reference(), storage_counters)
            .map_err(|error| Box::new(ConceptReadError::SnapshotGet { source: error }))
    }

    pub(crate) fn for_each_new_object<Snapshot: ReadableSnapshot, E>(
        &self,
        snapshot: &mut Snapshot,
        mut visit: impl FnMut(&mut Snapshot, Object) -> Result<(), E>,
    ) -> Result<(), E> {
        let objects = KeyRange::new(
            RangeStart::Inclusive(ObjectVertex::MIN.into_storage_key()),
            RangeEnd::EndPrefixInclusive(ObjectVertex::MAX.into_storage_key()),
            ObjectVertex::FIXED_WIDTH_ENCODING,
        );
        snapshot.visit_writes_in_range(&objects, |snapshot, key, write| match write {
            Write::Insert { .. } => visit(snapshot, Object::new(ObjectVertex::decode(key.bytes()))),
            Write::Delete { .. } => Ok(()),
            Write::Put { .. } => unreachable!("Encountered a Put for an object"),
        })
    }

    pub(crate) fn for_each_owner_with_modified_has<Snapshot: ReadableSnapshot, E>(
        &self,
        snapshot: &mut Snapshot,
        mut visit: impl FnMut(&mut Snapshot, ModifiedOwnerHas) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut group: Option<ModifiedOwnerHas> = None;
        let mut flush = |snapshot: &mut Snapshot, group: Option<ModifiedOwnerHas>| match group {
            Some(modified) => visit(snapshot, modified),
            None => Ok(()),
        };
        snapshot.visit_writes_in_range(
            &KeyRange::new_within(ThingEdgeHas::prefix(), ThingEdgeHas::FIXED_WIDTH_ENCODING),
            |snapshot, key, _| {
                let edge = ThingEdgeHas::decode(Bytes::Reference(key.byte_array()));
                let owner = Object::new(edge.from());
                if group.as_ref().is_none_or(|modified| modified.owner != owner) {
                    flush(snapshot, group.take())?;
                    group = Some(ModifiedOwnerHas { owner, modified_attribute_types: HashSet::new() });
                }
                group.as_mut().unwrap().modified_attribute_types.insert(Attribute::new(edge.to()).type_());
                Ok(())
            },
        )?;
        flush(snapshot, group.take())
    }

    pub(crate) fn for_each_relation_with_modified_links<Snapshot: ReadableSnapshot, E>(
        &self,
        snapshot: &mut Snapshot,
        mut visit: impl FnMut(&mut Snapshot, ModifiedRelationLinks) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut group: Option<ModifiedRelationLinks> = None;
        let mut flush = |snapshot: &mut Snapshot, group: Option<ModifiedRelationLinks>| match group {
            Some(modified) => visit(snapshot, modified),
            None => Ok(()),
        };
        snapshot.visit_writes_in_range(
            &KeyRange::new_within(ThingEdgeLinks::prefix(), ThingEdgeLinks::FIXED_WIDTH_ENCODING),
            |snapshot, key, write| {
                let edge = ThingEdgeLinks::decode(Bytes::reference(key.bytes()));
                let relation = Relation::new(edge.relation());
                if group.as_ref().is_none_or(|modified| modified.relation != relation) {
                    flush(snapshot, group.take())?;
                    group = Some(ModifiedRelationLinks {
                        relation,
                        modified_role_types: HashSet::new(),
                        removed_role_players: HashSet::new(),
                    });
                }
                let player = Object::new(edge.player());
                let role_type = RoleType::build_from_type_id(edge.role_id());
                let modified = group.as_mut().unwrap();
                modified.modified_role_types.insert(role_type);
                if write.is_delete() {
                    modified.removed_role_players.insert((player, role_type));
                }
                Ok(())
            },
        )?;
        flush(snapshot, group.take())
    }

    pub(crate) fn for_each_player_with_modified_links<Snapshot: ReadableSnapshot, E>(
        &self,
        snapshot: &mut Snapshot,
        mut visit: impl FnMut(&mut Snapshot, ModifiedPlayerLinks) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut group: Option<ModifiedPlayerLinks> = None;
        let mut flush = |snapshot: &mut Snapshot, group: Option<ModifiedPlayerLinks>| match group {
            Some(modified) => visit(snapshot, modified),
            None => Ok(()),
        };
        snapshot.visit_writes_in_range(
            &KeyRange::new_within(ThingEdgeLinks::prefix_reverse(), ThingEdgeLinks::FIXED_WIDTH_ENCODING_REVERSE),
            |snapshot, key, _| {
                let edge = ThingEdgeLinks::decode(Bytes::reference(key.bytes()));
                let player = Object::new(edge.player());
                if group.as_ref().is_none_or(|modified| modified.player != player) {
                    flush(snapshot, group.take())?;
                    group = Some(ModifiedPlayerLinks { player, modified_role_types: HashSet::new() });
                }
                group.as_mut().unwrap().modified_role_types.insert(RoleType::build_from_type_id(edge.role_id()));
                Ok(())
            },
        )?;
        flush(snapshot, group.take())
    }

    pub fn start_type_bound_to_range_start_included_type<T: TypeAPI>(start_bound: Bound<&T>) -> Option<T> {
        let bound_inclusive = match start_bound {
            Bound::Included(type_) => *type_,
            Bound::Excluded(type_) => type_.previous_possible()?,
            Bound::Unbounded => T::MIN,
        };
        Some(bound_inclusive)
    }

    fn end_type_bound_to_range_end_included_type<T: TypeAPI>(start_bound: Bound<&T>) -> Option<T> {
        let bound_inclusive = match start_bound {
            Bound::Included(type_) => *type_,
            Bound::Excluded(type_) => type_.previous_possible()?,
            Bound::Unbounded => T::MAX,
        };
        Some(bound_inclusive)
    }

    fn get_value_range<'a>(
        expected_value_type_category: ValueTypeCategory,
        range: &'a impl RangeBounds<Value<'a>>,
    ) -> Option<(Bound<Value<'a>>, Bound<Value<'a>>)> {
        let lower_bound = Self::get_value_lower_bound(expected_value_type_category, range)?;
        let upper_bound = Self::get_value_upper_bound(expected_value_type_category, range)?;
        Some((lower_bound, upper_bound))
    }

    fn get_value_lower_bound_across_types<'a>(
        ordered_possible_value_types: &[ValueTypeCategory],
        range: &'a impl RangeBounds<Value<'a>>,
    ) -> Option<Bound<Value<'a>>> {
        debug_assert!(Self::value_types_in_order(ordered_possible_value_types));
        ordered_possible_value_types
            .iter()
            .filter_map(|value_type_category| Self::get_value_lower_bound(*value_type_category, range))
            .next()
    }

    fn value_types_in_order(value_types: &[ValueTypeCategory]) -> bool {
        if value_types.is_empty() {
            return true;
        }
        let mut current = &value_types[0];
        for other in &value_types[1..] {
            if current.to_bytes() > other.to_bytes() {
                return false;
            }
            current = other;
        }
        true
    }

    fn get_value_upper_bound_across_types<'a>(
        ordered_possible_value_types: &[ValueTypeCategory],
        range: &'a impl RangeBounds<Value<'a>>,
    ) -> Option<Bound<Value<'a>>> {
        debug_assert!(Self::value_types_in_order(ordered_possible_value_types));
        ordered_possible_value_types
            .iter()
            .rev()
            .filter_map(|value_type_category| Self::get_value_upper_bound(*value_type_category, range))
            .next()
    }

    fn get_value_lower_bound<'a>(
        expected_value_type_category: ValueTypeCategory,
        range: &'a impl RangeBounds<Value<'a>>,
    ) -> Option<Bound<Value<'a>>> {
        let start_value_type = match range.start_bound() {
            Bound::Included(value) | Bound::Excluded(value) => value.value_type(),
            Bound::Unbounded => return Some(Bound::Unbounded),
        };
        if !start_value_type.category().is_approximately_castable_to(expected_value_type_category) {
            return None;
        }
        Some(range.start_bound().map(|value| {
            if expected_value_type_category != start_value_type.category() {
                value
                    .as_reference()
                    .approximate_cast_lower_bound(expected_value_type_category)
                    .expect("Failed to do a lower-bound conversion between value types.")
            } else {
                value.as_reference()
            }
        }))
    }

    fn get_value_upper_bound<'a>(
        expected_value_type_category: ValueTypeCategory,
        range: &'a impl RangeBounds<Value<'a>>,
    ) -> Option<Bound<Value<'a>>> {
        let end_value_type = match range.end_bound() {
            Bound::Included(value) | Bound::Excluded(value) => value.value_type(),
            Bound::Unbounded => return Some(Bound::Unbounded),
        };
        if !end_value_type.category().is_approximately_castable_to(expected_value_type_category) {
            return None;
        }
        Some(range.end_bound().map(|value| {
            if expected_value_type_category != end_value_type.category() {
                value
                    .as_reference()
                    .approximate_cast_upper_bound(expected_value_type_category)
                    .expect("Failed to do an upper-bound conversion between value types.")
            } else {
                value.as_reference()
            }
        }))
    }
}

impl ThingManager {
    pub(crate) fn lock_existing_object(&self, snapshot: &mut impl WritableSnapshot, object: impl ObjectAPI) {
        object.vertex().lock_unmodifiable(snapshot);
    }

    pub(crate) fn lock_existing_attribute(&self, snapshot: &mut impl WritableSnapshot, attribute: &Attribute) {
        attribute.vertex().lock_unmodifiable(snapshot);
    }

    pub fn finalise<Snapshot: WritableSnapshot + Sync>(
        &self,
        snapshot: &mut Snapshot,
        storage_counters: StorageCounters,
    ) -> Result<CleanupIntervals, Vec<ConceptWriteError>> {
        self.validate_cardinalities(snapshot, storage_counters.clone())?;

        self.cleanup_relations(snapshot, storage_counters.clone()).map_err(|err| vec![*err])?;
        // For immutable schema, the indices are updated at operation time
        if !Snapshot::IMMUTABLE_SCHEMA {
            self.update_relation_indices_on_schema_commit(snapshot, storage_counters.clone())
                .map_err(|err| vec![*err])?;
        }
        self.cleanup_attributes(snapshot, storage_counters.clone()).map_err(|err| vec![*err])?;

        self.finalise_storage_writes(snapshot)
            .map_err(|error| vec![ConceptWriteError::ConceptRead { typedb_source: error }])
    }

    fn finalise_storage_writes(
        &self,
        snapshot: &mut impl WritableSnapshot,
    ) -> Result<CleanupIntervals, Box<ConceptReadError>> {
        self.create_commit_locks(snapshot)?;
        Ok(Self::collect_cleanup_intervals(snapshot))
    }

    fn create_commit_locks(&self, snapshot: &mut impl WritableSnapshot) -> Result<(), Box<ConceptReadError>> {
        snapshot.visit_writes_in_range(
            &KeyRange::new_within(ThingEdgeHas::prefix(), ThingEdgeHas::FIXED_WIDTH_ENCODING),
            |snapshot, key, _| self.create_has_commit_locks(snapshot, key),
        )?;
        snapshot.visit_writes_in_range(
            &KeyRange::new_within(ThingEdgeLinks::prefix(), ThingEdgeLinks::FIXED_WIDTH_ENCODING),
            |snapshot, key, _| self.create_links_commit_locks(snapshot, key),
        )
    }

    fn create_has_commit_locks(
        &self,
        snapshot: &mut impl WritableSnapshot,
        key: &StorageKeyArray<BUFFER_KEY_INLINE>,
    ) -> Result<(), Box<ConceptReadError>> {
        debug_assert!(ThingEdgeHas::is_has(key));
        let has = ThingEdgeHas::decode(Bytes::Reference(key.bytes()));
        let object = Object::new(has.from());
        let attribute = Attribute::new(has.to());
        let attribute_type = attribute.type_();

        self.add_exclusive_lock_for_unique_constraint(snapshot, &object, attribute)?;
        self.add_exclusive_lock_for_owns_cardinality_constraint(snapshot, &object, attribute_type)
    }

    fn create_links_commit_locks(
        &self,
        snapshot: &mut impl WritableSnapshot,
        key: &StorageKeyArray<BUFFER_KEY_INLINE>,
    ) -> Result<(), Box<ConceptReadError>> {
        debug_assert!(ThingEdgeLinks::is_links(key));
        let role_player = ThingEdgeLinks::decode(Bytes::Reference(key.bytes()));
        let relation = Relation::new(role_player.relation());
        let player = Object::new(role_player.player());
        let role_type = RoleType::build_from_type_id(role_player.role_id());

        self.add_exclusive_lock_for_plays_cardinality_constraint(snapshot, &player, role_type)?;
        self.add_exclusive_lock_for_relates_cardinality_constraint(snapshot, &relation, role_type)?;
        self.add_exclusive_lock_for_relation_index(snapshot, &relation)
    }

    fn collect_cleanup_intervals(snapshot: &impl ReadableSnapshot) -> CleanupIntervals {
        let mut cleanup_intervals = CleanupIntervals::new();
        for (key, write) in snapshot.iterate_writes() {
            if write.is_delete() {
                register_delete_in_cleanup_intervals(&mut cleanup_intervals, StorageKeyArray::from(key));
            }
        }
        cleanup_intervals
    }

    fn add_exclusive_lock_for_unique_constraint(
        &self,
        snapshot: &mut impl WritableSnapshot,
        owner: &Object,
        attribute: Attribute,
    ) -> Result<(), Box<ConceptReadError>> {
        let unique_constraint_opt = owner.type_().get_owned_attribute_type_constraint_unique(
            snapshot,
            self.type_manager(),
            attribute.type_(),
        )?;
        if let Some(unique_constraint) = unique_constraint_opt {
            let attribute_key = attribute.vertex();
            // Note: trade much smaller locks (eg. hashed large values) for rare concurrent lock conflicts when
            //       two different values has to the same hash
            let lock_key = concat_bytes(
                [
                    &Infix::PropertyAnnotationUnique.infix_id().bytes(),
                    &*unique_constraint.source().attribute().vertex().to_bytes(),
                    attribute_key.attribute_id().deterministic_part().bytes(),
                    &*unique_constraint.source().owner().vertex().to_bytes(),
                ]
                .into_iter(),
            );
            snapshot.exclusive_lock_add(lock_key);
        }
        Ok(())
    }

    fn add_exclusive_lock_for_owns_cardinality_constraint(
        &self,
        snapshot: &mut impl WritableSnapshot,
        owner: &Object,
        attribute_type: AttributeType,
    ) -> Result<(), Box<ConceptReadError>> {
        if ObjectOrigin::of(snapshot, owner).is_this_transaction() {
            return Ok(());
        }
        let constraints =
            owner.type_().get_owned_attribute_type_constraints(snapshot, self.type_manager(), attribute_type)?;
        for constraint in get_checked_cardinality_constraints(&constraints) {
            let lock_key = concat_bytes(
                [
                    &Infix::PropertyAnnotationCardinality.infix_id().bytes(),
                    &*owner.vertex().to_bytes(),
                    &Prefix::EdgeOwns.prefix_id().to_bytes(),
                    &*constraint.source().interface().vertex().to_bytes(),
                ]
                .into_iter(),
            );
            snapshot.exclusive_lock_add(lock_key);
        }
        Ok(())
    }

    fn add_exclusive_lock_for_plays_cardinality_constraint(
        &self,
        snapshot: &mut impl WritableSnapshot,
        player: &Object,
        role_type: RoleType,
    ) -> Result<(), Box<ConceptReadError>> {
        if ObjectOrigin::of(snapshot, player).is_this_transaction() {
            return Ok(());
        }
        let constraints = player.type_().get_played_role_type_constraints(snapshot, self.type_manager(), role_type)?;
        for constraint in get_checked_cardinality_constraints(&constraints) {
            let lock_key = concat_bytes(
                [
                    &Infix::PropertyAnnotationCardinality.infix_id().bytes(),
                    &*player.vertex().to_bytes(),
                    &Prefix::EdgePlays.prefix_id().to_bytes(),
                    &*constraint.source().interface().vertex().to_bytes(),
                ]
                .into_iter(),
            );
            snapshot.exclusive_lock_add(lock_key);
        }
        Ok(())
    }

    fn add_exclusive_lock_for_relates_cardinality_constraint(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: &Relation,
        role_type: RoleType,
    ) -> Result<(), Box<ConceptReadError>> {
        if ObjectOrigin::of(snapshot, relation).is_this_transaction() {
            return Ok(());
        }
        let constraints =
            relation.type_().get_related_role_type_constraints(snapshot, self.type_manager(), role_type)?;
        for constraint in get_checked_cardinality_constraints(&constraints) {
            let lock_key = concat_bytes(
                [
                    &Infix::PropertyAnnotationCardinality.infix_id().bytes(),
                    &*relation.vertex().to_bytes(),
                    &Prefix::EdgeRelates.prefix_id().to_bytes(),
                    &*constraint.source().interface().vertex().to_bytes(),
                ]
                .into_iter(),
            );
            snapshot.exclusive_lock_add(lock_key);
        }
        Ok(())
    }

    /// The index holds an entry for each pair of players in a relation, and a transaction only writes the pairs it can see
    /// in its own snapshot. Concurrent changes to the links of the same relation, even through different roles, would
    /// leave the index without the pairs between their players, or with pairs to a player that was removed.
    fn add_exclusive_lock_for_relation_index(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: &Relation,
    ) -> Result<(), Box<ConceptReadError>> {
        if ObjectOrigin::of(snapshot, relation).is_this_transaction()
            || !relation.type_().relation_index_available(snapshot, self.type_manager())?
        {
            return Ok(());
        }
        let lock_key =
            concat_bytes([&Prefix::EdgeLinksIndex.prefix_id().to_bytes(), &*relation.vertex().to_bytes()].into_iter());
        snapshot.exclusive_lock_add(lock_key);
        Ok(())
    }

    fn cleanup_relations<Snapshot: WritableSnapshot + Sync>(
        &self,
        snapshot: &mut Snapshot,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let mut relations_modified = Vec::new();
        if !Snapshot::IMMUTABLE_SCHEMA {
            let relations_without_players =
                self.get_relations_made_dependent_without_players(snapshot, storage_counters.clone())?;
            for relation in relations_without_players {
                self.delete_relation_without_players(
                    snapshot,
                    relation,
                    &mut relations_modified,
                    storage_counters.clone(),
                )?;
            }
        }

        for key in snapshot
            .iterate_writes_range(&KeyRange::new_within(
                ObjectVertex::build_prefix_prefix(Prefix::VertexRelation, ObjectVertex::KEYSPACE),
                ObjectVertex::FIXED_WIDTH_ENCODING,
            ))
            .filter_map(|(key, write)| (!write.is_delete()).then_some(key))
        {
            let relation = Relation::new(ObjectVertex::decode(key.bytes()));
            self.delete_relation_if_without_players(
                snapshot,
                relation,
                &mut relations_modified,
                storage_counters.clone(),
            )?;
        }

        let relations_of_deleted_links = snapshot
            .iterate_writes_range(&KeyRange::new_within(ThingEdgeLinks::prefix(), ThingEdgeLinks::FIXED_WIDTH_ENCODING))
            .filter(|(_, write)| write.is_delete())
            .map(|(key, _)| ThingEdgeLinks::decode(Bytes::Reference(key.byte_array().as_ref())).from())
            .dedup();
        for relation_vertex in relations_of_deleted_links {
            self.delete_relation_if_without_players(
                snapshot,
                Relation::new(relation_vertex),
                &mut relations_modified,
                storage_counters.clone(),
            )?;
        }

        while let Some(relation) = relations_modified.pop() {
            self.delete_relation_if_without_players(
                snapshot,
                relation,
                &mut relations_modified,
                storage_counters.clone(),
            )?;
        }

        Ok(())
    }

    fn delete_relation_if_without_players(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        relations_modified: &mut Vec<Relation>,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let status = relation.get_status(snapshot, self, storage_counters.clone())?;
        if matches!(status, ConceptStatus::Deleted | ConceptStatus::Nonexistent)
            || self.type_manager().get_is_relation_type_independent(snapshot, relation.type_())?
            || relation.has_players(snapshot, self, storage_counters.clone())?
        {
            return Ok(());
        }
        self.delete_relation_without_players(snapshot, relation, relations_modified, storage_counters)
    }

    fn delete_relation_without_players(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        relations_modified: &mut Vec<Relation>,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        for relation_role in relation.get_relations_roles(snapshot, self, storage_counters.clone()) {
            let (relation_played_in, _, _) = relation_role?;
            relations_modified.push(relation_played_in);
        }
        relation.delete(snapshot, self, storage_counters)
    }

    fn get_relations_made_dependent_without_players(
        &self,
        snapshot: &(impl WritableSnapshot + Sync),
        storage_counters: StorageCounters,
    ) -> Result<Vec<Relation>, Box<ConceptReadError>> {
        let relation_types = self.get_relation_types_no_longer_independent(snapshot, storage_counters.clone())?;
        parallel_flat_map(&relation_types, |&relation_type| {
            let mut relations_without_players = Vec::new();
            let mut walk = InstanceEdgeWalk::new(
                self.get_relations_in(snapshot, relation_type, storage_counters.clone()),
                self.get_links_in(snapshot, relation_type, storage_counters.clone()),
                |(links, _)| links.relation(),
            );
            while let Some(relation) = walk.next_instance().transpose()? {
                if walk.next_edge().transpose()?.is_none() {
                    relations_without_players.push(relation);
                }
            }
            Ok(relations_without_players)
        })
    }

    fn get_relation_types_no_longer_independent(
        &self,
        snapshot: &impl WritableSnapshot,
        storage_counters: StorageCounters,
    ) -> Result<Vec<RelationType>, Box<ConceptReadError>> {
        let mut relation_types = Vec::new();
        for (key, write) in snapshot.iterate_writes_range(&KeyRange::new_within(
            TypeVertexProperty::build_prefix(),
            TypeVertexProperty::FIXED_WIDTH_ENCODING,
        )) {
            let bytes = Bytes::reference(key.bytes());
            if !write.is_delete() || !<Independent as TypeVertexPropertyEncoding>::is_decodable_from(bytes.clone()) {
                continue;
            }
            let Ok(relation_type) = RelationType::from_vertex(TypeVertexProperty::decode(bytes).type_vertex()) else {
                continue;
            };
            if self.type_exists(snapshot, relation_type, storage_counters.clone())?
                && !self.type_manager().get_is_relation_type_independent(snapshot, relation_type)?
            {
                relation_types.push(relation_type);
            }
        }
        Ok(relation_types)
    }

    fn cleanup_attributes<Snapshot: WritableSnapshot + Sync>(
        &self,
        snapshot: &mut Snapshot,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let deleted_reverse_has = iter::chain(
            snapshot.iterate_writes_range(&KeyRange::new_within(
                ThingEdgeHasReverse::prefix_key_short(),
                ThingEdgeHasReverse::FIXED_WIDTH_ENCODING,
            )),
            snapshot.iterate_writes_range(&KeyRange::new_within(
                ThingEdgeHasReverse::prefix_key_long(),
                ThingEdgeHasReverse::FIXED_WIDTH_ENCODING,
            )),
        )
        .filter(|(_, write)| write.is_delete());
        for attribute_vertex in deleted_reverse_has
            .map(|(key, _)| ThingEdgeHasReverse::decode(Bytes::Reference(key.byte_array())).from())
            .dedup()
        {
            let attribute = Attribute::new(attribute_vertex);
            let is_independent = attribute.type_().is_independent(snapshot, self.type_manager())?;
            if attribute.get_status(snapshot, self, storage_counters.clone())? == ConceptStatus::Deleted {
                continue;
            }
            if !is_independent && !attribute.has_owners(snapshot, self, storage_counters.clone())? {
                attribute.delete(snapshot, self, storage_counters.clone())?;
            }
        }

        // link together long and short attributes
        let new_attributes = iter::chain(
            snapshot.iterate_writes_range(&KeyRange::new_within(
                AttributeVertex::prefix_key_short(),
                Prefix::VertexAttribute.fixed_width_keys(),
            )),
            snapshot.iterate_writes_range(&KeyRange::new_within(
                AttributeVertex::prefix_key_long(),
                Prefix::VertexAttribute.fixed_width_keys(),
            )),
        )
        .filter(|(_, write)| write.is_put());
        for (key, _write) in new_attributes {
            let attribute = Attribute::new(AttributeVertex::decode(key.bytes()));
            let is_independent = attribute.type_().is_independent(snapshot, self.type_manager())?;
            if !is_independent && !attribute.has_owners(snapshot, self, storage_counters.clone())? {
                self.unput_attribute(snapshot, &attribute, storage_counters.clone())?;
            }
        }

        if !Snapshot::IMMUTABLE_SCHEMA {
            let attributes_without_owners =
                self.get_attributes_made_dependent_without_owners(snapshot, storage_counters.clone())?;
            for attribute in attributes_without_owners {
                attribute.delete(snapshot, self, storage_counters.clone())?;
            }
        }

        Ok(())
    }

    fn get_attributes_made_dependent_without_owners(
        &self,
        snapshot: &(impl WritableSnapshot + Sync),
        storage_counters: StorageCounters,
    ) -> Result<Vec<Attribute>, Box<ConceptReadError>> {
        let attribute_types = self.get_attribute_types_no_longer_independent(snapshot, storage_counters.clone())?;
        parallel_flat_map(&attribute_types, |&attribute_type| {
            let Some(value_type) = attribute_type.get_value_type_without_source(snapshot, self.type_manager())? else {
                return Ok(Vec::new());
            };
            let attributes: InstanceIterator<Attribute> = self.get_instances_in(
                snapshot,
                attribute_type,
                AttributeVertex::keyspace_for_category(value_type.category()),
                storage_counters.clone(),
            );
            let mut walk = InstanceEdgeWalk::new(
                attributes,
                self.get_has_reverse_in(snapshot, attribute_type, storage_counters.clone())?,
                |(has, _)| has.attribute(),
            );
            let mut attributes_without_owners = Vec::new();
            while let Some(attribute) = walk.next_instance().transpose()? {
                if walk.next_edge().transpose()?.is_none() {
                    attributes_without_owners.push(attribute);
                }
            }
            Ok(attributes_without_owners)
        })
    }

    // independence is inherited, and a type can also lose it by changing supertype, so compare with the schema before this transaction
    fn get_attribute_types_no_longer_independent(
        &self,
        snapshot: &impl WritableSnapshot,
        storage_counters: StorageCounters,
    ) -> Result<Vec<AttributeType>, Box<ConceptReadError>> {
        let type_manager = self.type_manager();
        let previously_independent =
            TypeManager::new(type_manager.definition_key_generator(), type_manager.vertex_generator(), None)
                .get_independent_attribute_types(&snapshot.read_snapshot_before_writes())?;
        let independent = type_manager.get_independent_attribute_types(snapshot)?;
        let mut attribute_types = Vec::new();
        for &attribute_type in previously_independent.difference(&independent) {
            if self.type_exists(snapshot, attribute_type, storage_counters.clone())? {
                attribute_types.push(attribute_type);
            }
        }
        Ok(attribute_types)
    }

    fn validate_cardinalities(
        &self,
        snapshot: &mut (impl WritableSnapshot + Sync),
        storage_counters: StorageCounters,
    ) -> Result<(), Vec<ConceptWriteError>> {
        let mut errors = Vec::new();
        let validate_result = CardinalityValidation::validate_commit(snapshot, self, &mut errors, storage_counters);
        if let Err(typedb_source) = validate_result {
            errors.push(DataValidationError::ConceptRead { typedb_source });
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors
                .into_iter()
                .map(|typedb_source| ConceptWriteError::DataValidation { typedb_source: Box::new(typedb_source) })
                .collect())
        }
    }

    fn update_relation_indices_on_schema_commit(
        &self,
        snapshot: &mut impl WritableSnapshot,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        self.update_relation_indices_of_modified_links(snapshot, storage_counters.clone())?;
        self.rebuild_relation_indices_of_requalified_types(snapshot, storage_counters)
    }

    fn update_relation_indices_of_modified_links(
        &self,
        snapshot: &mut impl WritableSnapshot,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let read_error = |typedb_source| Box::new(ConceptWriteError::ConceptRead { typedb_source });
        let mut qualifying_types: HashMap<RelationType, RelationIndexQualification> = HashMap::new();
        self.for_each_relation_with_modified_links(snapshot, |snapshot, modified| {
            let relation_type = modified.relation.type_();
            let qualification = match qualifying_types.get(&relation_type) {
                Some(qualification) => *qualification,
                None => {
                    let qualification =
                        self.relation_index_qualification(snapshot, relation_type).map_err(read_error)?;
                    qualifying_types.insert(relation_type, qualification);
                    qualification
                }
            };
            if !qualification.qualified_before && !qualification.qualified_now {
                return Ok(());
            }
            let status = modified.relation.get_status(snapshot, self, storage_counters.clone()).map_err(read_error)?;
            if status == ConceptStatus::Deleted {
                if qualification.qualified_before {
                    let pairs = modified
                        .removed_role_players
                        .iter()
                        .cartesian_product(modified.removed_role_players.iter())
                        .map(|(start, end)| (*start, *end));
                    self.relation_index_player_pairs_remove(
                        snapshot,
                        modified.relation,
                        pairs,
                        storage_counters.clone(),
                    )?;
                }
                return Ok(());
            }
            if qualification.qualified_before && !modified.removed_role_players.is_empty() {
                let mut counterparts = self
                    .relation_role_players(snapshot, modified.relation, storage_counters.clone())
                    .map_err(read_error)?;
                counterparts.extend(modified.removed_role_players.iter().copied());
                let pairs = modified
                    .removed_role_players
                    .iter()
                    .cartesian_product(counterparts.iter())
                    .flat_map(|(removed, counterpart)| [(*removed, *counterpart), (*counterpart, *removed)]);
                self.relation_index_player_pairs_remove(snapshot, modified.relation, pairs, storage_counters.clone())?;
            }
            self.relation_index_players_update(
                snapshot,
                modified.relation,
                &modified.modified_role_types,
                qualification.qualified_now,
                storage_counters.clone(),
            )
        })
    }

    fn rebuild_relation_indices_of_requalified_types(
        &self,
        snapshot: &mut impl WritableSnapshot,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let read_error = |typedb_source| Box::new(ConceptWriteError::ConceptRead { typedb_source });
        let type_manager = self.type_manager();
        let mut crossing_types = HashMap::new();
        {
            let before_writes = snapshot.read_snapshot_before_writes();
            for relation_type in type_manager.get_relation_types(snapshot).map_err(read_error)? {
                let qualified_now =
                    relation_type.schema_qualifies_for_relation_index(snapshot, type_manager).map_err(read_error)?;
                let qualified_before = relation_type
                    .schema_qualifies_for_relation_index(&before_writes, type_manager)
                    .map_err(read_error)?;
                if qualified_now != qualified_before {
                    crossing_types.insert(relation_type, qualified_now);
                }
            }
        }
        for (relation_type, qualified_now) in crossing_types {
            let role_types: HashSet<RoleType> = relation_type
                .get_relates(snapshot, type_manager)
                .map_err(read_error)?
                .iter()
                .map(|relates| relates.role())
                .collect();
            let relations: Vec<Relation> = self
                .get_relations_in_range(
                    snapshot,
                    &(Bound::Included(relation_type), Bound::Included(relation_type)),
                    storage_counters.clone(),
                )
                .collect::<Result<_, _>>()
                .map_err(read_error)?;
            for relation in relations {
                self.relation_index_players_update(
                    snapshot,
                    relation,
                    &role_types,
                    qualified_now,
                    storage_counters.clone(),
                )?;
            }
        }
        Ok(())
    }

    fn relation_index_players_update(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        affected_role_types: &HashSet<RoleType>,
        qualified_for_relation_index: bool,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        for role_type in affected_role_types {
            for player in relation.get_players_by_role(snapshot, self, *role_type, storage_counters.clone()) {
                let (player, count) =
                    player.map_err(|typedb_source| Box::new(ConceptWriteError::ConceptRead { typedb_source }))?;
                if qualified_for_relation_index {
                    self.relation_index_player_regenerate(
                        snapshot,
                        relation,
                        player.player(),
                        *role_type,
                        count,
                        storage_counters.clone(),
                    )?;
                } else {
                    self.relation_index_player_remove(
                        snapshot,
                        relation,
                        player.player(),
                        *role_type,
                        storage_counters.clone(),
                    )?;
                }
            }
        }
        Ok(())
    }

    fn relation_index_qualification(
        &self,
        snapshot: &impl WritableSnapshot,
        relation_type: RelationType,
    ) -> Result<RelationIndexQualification, Box<ConceptReadError>> {
        let qualified_now = relation_type.schema_qualifies_for_relation_index(snapshot, self.type_manager())?;
        let qualified_before = {
            let before_writes = snapshot.read_snapshot_before_writes();
            relation_type.schema_qualifies_for_relation_index(&before_writes, self.type_manager())?
        };
        Ok(RelationIndexQualification { qualified_now, qualified_before })
    }

    fn relation_role_players(
        &self,
        snapshot: &impl ReadableSnapshot,
        relation: Relation,
        storage_counters: StorageCounters,
    ) -> Result<HashSet<(Object, RoleType)>, Box<ConceptReadError>> {
        relation
            .get_players(snapshot, self, storage_counters)
            .map_ok(|(role_player, _)| (role_player.player(), role_player.role_type()))
            .collect::<Result<HashSet<_>, _>>()
    }

    pub fn create_entity(
        &self,
        snapshot: &mut impl WritableSnapshot,
        entity_type: EntityType,
    ) -> Result<Entity, Box<ConceptWriteError>> {
        OperationTimeValidation::validate_entity_type_is_not_abstract(snapshot, self, entity_type)
            .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        Ok(Entity::new(self.vertex_generator.create_entity(entity_type.vertex().type_id_(), snapshot)))
    }

    /// Create an entity with the given id, which the caller guarantees is unused within the type.
    ///
    /// WARNING: using this will forever bump the internal ID generator to higher than this number.
    /// Do not over-allocate!
    pub fn unsafe_create_entity_with_id(
        &self,
        snapshot: &mut impl WritableSnapshot,
        entity_type: EntityType,
        object_id: ObjectID,
    ) -> Result<Entity, Box<ConceptWriteError>> {
        OperationTimeValidation::validate_entity_type_is_not_abstract(snapshot, self, entity_type)
            .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        let vertex = self
            .vertex_generator
            .unsafe_create_entity_with_id(entity_type.vertex().type_id_(), object_id, snapshot)
            .map_err(|source| ConceptWriteError::Encoding { source })?;
        Ok(Entity::new(vertex))
    }

    pub fn create_relation(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation_type: RelationType,
    ) -> Result<Relation, Box<ConceptWriteError>> {
        OperationTimeValidation::validate_relation_type_is_not_abstract(snapshot, self, relation_type)
            .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        Ok(Relation::new(self.vertex_generator.create_relation(relation_type.vertex().type_id_(), snapshot)))
    }

    /// Create a relation with the given id, which the caller guarantees is unused within the type.
    ///
    /// WARNING: using this will forever bump the internal ID generator to higher than this number.
    /// Do not over-allocate!
    pub fn unsafe_create_relation_with_id(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation_type: RelationType,
        object_id: ObjectID,
    ) -> Result<Relation, Box<ConceptWriteError>> {
        OperationTimeValidation::validate_relation_type_is_not_abstract(snapshot, self, relation_type)
            .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        let vertex = self
            .vertex_generator
            .unsafe_create_relation_with_id(relation_type.vertex().type_id_(), object_id, snapshot)
            .map_err(|source| ConceptWriteError::Encoding { source })?;
        Ok(Relation::new(vertex))
    }

    pub fn create_attribute(
        &self,
        snapshot: &mut impl WritableSnapshot,
        attribute_type: AttributeType,
        value: Value<'_>,
    ) -> Result<Attribute, Box<ConceptWriteError>> {
        OperationTimeValidation::validate_attribute_type_is_not_abstract(snapshot, self, attribute_type)
            .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        OperationTimeValidation::validate_attribute_regex_constraints(
            snapshot,
            self,
            attribute_type,
            value.as_reference(),
        )
        .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        OperationTimeValidation::validate_attribute_range_constraints(
            snapshot,
            self,
            attribute_type,
            value.as_reference(),
        )
        .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        OperationTimeValidation::validate_attribute_values_constraints(
            snapshot,
            self,
            attribute_type,
            value.as_reference(),
        )
        .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        self.put_attribute(snapshot, attribute_type, value)
    }

    pub(crate) fn put_attribute(
        &self,
        snapshot: &mut impl WritableSnapshot,
        attribute_type: AttributeType,
        value: Value<'_>,
    ) -> Result<Attribute, Box<ConceptWriteError>> {
        OperationTimeValidation::validate_value_type_matches_attribute_type_for_write(
            snapshot,
            self,
            attribute_type,
            value.value_type().category(),
            || Ok(value.as_reference()),
        )?;

        let known_to_exist = match self.concept_persistence_guarantees.as_ref() {
            Some(guarantees) if !guarantees.new_attribute_may_exist(attribute_type) => KnownToExist::NonExistent,
            _ => KnownToExist::Unknown,
        };

        let vertex = match value
            .cast(attribute_type.get_value_type_without_source(snapshot, self.type_manager())?.unwrap().category())
            .expect("value type compatibility should have been verified by this point")
        {
            Value::Boolean(bool) => {
                let encoded_boolean = BooleanBytes::build(bool);
                self.vertex_generator.create_attribute_boolean(
                    attribute_type.vertex().type_id_(),
                    encoded_boolean,
                    snapshot,
                    known_to_exist,
                )
            }
            Value::Integer(integer) => {
                let encoded_integer = IntegerBytes::build(integer);
                self.vertex_generator.create_attribute_integer(
                    attribute_type.vertex().type_id_(),
                    encoded_integer,
                    snapshot,
                    known_to_exist,
                )
            }
            Value::Double(double) => {
                let encoded_double = DoubleBytes::build(double);
                self.vertex_generator.create_attribute_double(
                    attribute_type.vertex().type_id_(),
                    encoded_double,
                    snapshot,
                    known_to_exist,
                )
            }
            Value::Decimal(decimal) => {
                let encoded_decimal = DecimalBytes::build(decimal);
                self.vertex_generator.create_attribute_decimal(
                    attribute_type.vertex().type_id_(),
                    encoded_decimal,
                    snapshot,
                    known_to_exist,
                )
            }
            Value::Date(date) => {
                let encoded_date = DateBytes::build(date);
                self.vertex_generator.create_attribute_date(
                    attribute_type.vertex().type_id_(),
                    encoded_date,
                    snapshot,
                    known_to_exist,
                )
            }
            Value::DateTime(date_time) => {
                let encoded_date_time = DateTimeBytes::build(date_time);
                self.vertex_generator.create_attribute_date_time(
                    attribute_type.vertex().type_id_(),
                    encoded_date_time,
                    snapshot,
                    known_to_exist,
                )
            }
            Value::DateTimeTZ(date_time_tz) => {
                let encoded_date_time_tz = DateTimeTZBytes::build(date_time_tz);
                self.vertex_generator.create_attribute_date_time_tz(
                    attribute_type.vertex().type_id_(),
                    encoded_date_time_tz,
                    snapshot,
                    known_to_exist,
                )
            }
            Value::Duration(duration) => {
                let encoded_duration = DurationBytes::build(duration);
                self.vertex_generator.create_attribute_duration(
                    attribute_type.vertex().type_id_(),
                    encoded_duration,
                    snapshot,
                    known_to_exist,
                )
            }
            Value::String(string) => {
                let encoded_string: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(&string);
                self.vertex_generator
                    .create_attribute_string(
                        attribute_type.vertex().type_id_(),
                        encoded_string,
                        snapshot,
                        known_to_exist,
                    )
                    .map_err(|err| ConceptWriteError::SnapshotIterate { source: err })?
            }
            Value::Struct(struct_) => {
                let encoded_struct: StructBytes<'static, BUFFER_KEY_INLINE> = StructBytes::build(&struct_);
                let struct_attribute = self
                    .vertex_generator
                    .create_attribute_struct(attribute_type.vertex().type_id_(), encoded_struct, snapshot)
                    .map_err(|err| ConceptWriteError::SnapshotIterate { source: err })?;
                self.index_struct_fields(snapshot, &struct_attribute, &struct_)?;
                struct_attribute
            }
            Value::Vector(ref vector) => {
                let encoded_vector: VectorBytes<'static, BUFFER_KEY_INLINE> = VectorBytes::build(vector.elements());
                let type_id = attribute_type.vertex().type_id_();
                let opened_at = snapshot.open_sequence_number();
                self.vertex_generator
                    .create_attribute_vector(type_id, encoded_vector, snapshot, &|key| {
                        self.vector_index.get_value_by_key(type_id, key, opened_at)
                    })
                    .map_err(|err| ConceptWriteError::SnapshotIterate { source: err })?
            }
        };
        Ok(Attribute::new(vertex))
    }

    fn index_struct_fields(
        &self,
        snapshot: &mut impl WritableSnapshot,
        attribute_vertex: &AttributeVertex,
        struct_value: &StructValue<'_>,
    ) -> Result<(), Box<ConceptWriteError>> {
        let index_entries = struct_value
            .create_index_entries(snapshot, &self.vertex_generator, attribute_vertex)
            .map_err(|err| ConceptWriteError::SnapshotIterate { source: err })?;
        for entry in index_entries {
            let StructIndexEntry { key, value } = entry;
            match value {
                None => snapshot.put(key.into_storage_key().into_owned_array()),
                Some(value) => snapshot.put_val(key.into_storage_key().into_owned_array(), value.into_array()),
            }
        }
        Ok(())
    }

    pub(crate) fn delete_entity(
        &self,
        snapshot: &mut impl WritableSnapshot,
        entity: Entity,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        self.delete_object(snapshot, entity.vertex(), storage_counters)
    }

    pub(crate) fn delete_relation(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        self.delete_object(snapshot, relation.vertex(), storage_counters)
    }

    fn delete_object(
        &self,
        snapshot: &mut impl WritableSnapshot,
        vertex: ObjectVertex,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let status = self.get_status(snapshot, vertex, storage_counters)?;
        let key = vertex.into_storage_key().into_owned_array();
        snapshot.unmodifiable_lock_remove(&key);
        match status {
            ConceptStatus::Inserted => snapshot.uninsert(key),
            ConceptStatus::Persisted => snapshot.delete(key),
            ConceptStatus::Deleted => (),
            ConceptStatus::Put => unreachable!("Encountered a `put` object"),
            ConceptStatus::Nonexistent => {
                warn!("Skipping delete of an object not in the buffer or in storage");
            }
        }
        Ok(())
    }

    pub(crate) fn delete_attribute(
        &self,
        snapshot: &mut impl WritableSnapshot,
        attribute: Attribute,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let key = attribute.vertex().into_storage_key();
        match self.get_status(snapshot, attribute.vertex(), storage_counters.clone())? {
            ConceptStatus::Put => {
                self.unput_attribute(snapshot, &attribute, storage_counters.clone())?;
                if self.instance_exists(snapshot, &attribute, storage_counters)? {
                    snapshot.delete(key.into_owned_array());
                }
            }
            ConceptStatus::Persisted => snapshot.delete(key.into_owned_array()),
            ConceptStatus::Deleted => (),
            ConceptStatus::Inserted => unreachable!("Encountered an `insert`ed attribute"),
            ConceptStatus::Nonexistent => {
                warn!("Skipping delete of an attribute not in the buffer or in storage");
            }
        }
        Ok(())
    }

    fn unput_attribute(
        &self,
        snapshot: &mut impl WritableSnapshot,
        attribute: &Attribute,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let key = attribute.vertex().into_storage_key();
        let value = if attribute.vertex().attribute_id().is_inline() {
            ByteArray::empty()
        } else {
            snapshot
                .get_mapped(key.as_reference(), ByteArray::copy, storage_counters)
                .map_err(|error| Box::new(ConceptReadError::SnapshotGet { source: error }))?
                .ok_or_else(|| Box::new(ConceptReadError::InternalMissingAttributeValue {}))?
        };
        snapshot.unput_val(key.into_owned_array(), value);
        Ok(())
    }

    pub(crate) fn set_has_unordered(
        &self,
        snapshot: &mut impl WritableSnapshot,
        owner: impl ObjectAPI,
        attribute: &Attribute,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        self.set_has_count(snapshot, owner, attribute, 1, storage_counters)
    }

    pub(crate) fn set_has_count(
        &self,
        snapshot: &mut impl WritableSnapshot,
        owner: impl ObjectAPI,
        attribute: &Attribute,
        count: u64,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let attribute_type = attribute.type_();
        let value_type_category = attribute.vertex().value_type_category();
        let get_value = || attribute.get_value(snapshot, self, storage_counters.clone());
        OperationTimeValidation::validate_value_type_matches_attribute_type_for_write(
            snapshot,
            self,
            attribute_type,
            value_type_category,
            get_value,
        )?;

        OperationTimeValidation::validate_has_unique_constraint(
            snapshot,
            self,
            owner,
            attribute.type_(),
            get_value,
            storage_counters.clone(),
        )
        .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        OperationTimeValidation::validate_has_regex_constraints(snapshot, self, owner, attribute_type, get_value)
            .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        OperationTimeValidation::validate_has_range_constraints(snapshot, self, owner, attribute_type, get_value)
            .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        OperationTimeValidation::validate_has_values_constraints(snapshot, self, owner, attribute_type, get_value)
            .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        if count == 0 {
            self.unset_has(snapshot, owner, attribute, storage_counters.clone())
        } else {
            let has = ThingEdgeHas::new(owner.vertex(), attribute.vertex());
            let has_reverse = ThingEdgeHasReverse::new(attribute.vertex(), owner.vertex());

            let edge_known_to_exist = self.new_edge_known_to_exist(ObjectOrigin::of(snapshot, &owner));
            owner.set_required(snapshot, self, storage_counters.clone())?;
            attribute.set_required(snapshot, self, storage_counters.clone())?;
            snapshot.put_val_with_known_to_exist(
                has.into_storage_key().into_owned_array(),
                ByteArray::copy(&encode_u64(count)),
                edge_known_to_exist,
            );
            snapshot.put_val_with_known_to_exist(
                has_reverse.into_storage_key().into_owned_array(),
                ByteArray::copy(&encode_u64(count)),
                edge_known_to_exist,
            );
            Ok(())
        }
    }

    pub(crate) fn unset_has(
        &self,
        snapshot: &mut impl WritableSnapshot,
        owner: impl ObjectAPI,
        attribute: &Attribute,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let owner_status = owner.get_status(snapshot, self, storage_counters.clone())?;
        let has = ThingEdgeHas::new(owner.vertex(), attribute.vertex()).into_storage_key();
        let has_array = has.clone().into_owned_array();
        let has_reverse_array =
            ThingEdgeHasReverse::new(attribute.vertex(), owner.vertex()).into_storage_key().into_owned_array();

        let snapshot_value_opt = Self::get_snapshot_put_value(snapshot, has.as_reference());
        if let Some(snapshot_value) = snapshot_value_opt {
            snapshot.unput_val(has_array.clone(), snapshot_value.clone());
            snapshot.unput_val(has_reverse_array.clone(), snapshot_value);
        }

        if owner_status != ConceptStatus::Inserted {
            if self.owner_has_attribute(snapshot, owner, attribute, storage_counters)? {
                snapshot.delete(has_array);
                snapshot.delete(has_reverse_array);
            }
        }

        Ok(())
    }

    pub(crate) fn set_has_ordered(
        &self,
        snapshot: &mut impl WritableSnapshot,
        owner: impl ObjectAPI,
        attribute_type: AttributeType,
        attributes: Vec<Attribute>,
        _storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let attribute_value_type = attribute_type
            .get_value_type_without_source(snapshot, self.type_manager())?
            .expect("Value type validation should be implemented in the callers of this method!");
        let key = build_object_vertex_property_has_order(owner.vertex(), attribute_type.vertex());
        let storage_key = key.into_storage_key().into_owned_array();
        let value = encode_attribute_ids(
            attribute_value_type.category(),
            attributes.iter().map(|attr| attr.vertex().attribute_id()),
        );
        let edge_known_to_exist = self.new_edge_known_to_exist(ObjectOrigin::of(snapshot, &owner));

        snapshot.put_val_with_known_to_exist(storage_key.clone(), value, edge_known_to_exist);

        // must lock to fail concurrent transactions updating the same counters
        if ObjectOrigin::of(snapshot, &owner).is_unknown_transaction() {
            snapshot.exclusive_lock_add(storage_key.into_byte_array());
        }
        Ok(())
    }

    pub(crate) fn unset_has_ordered(
        &self,
        snapshot: &mut impl WritableSnapshot,
        owner: impl ObjectAPI,
        attribute_type: AttributeType,
        _storage_counters: StorageCounters,
    ) {
        let order_property = build_object_vertex_property_has_order(owner.vertex(), attribute_type.vertex());
        snapshot.delete(order_property.into_storage_key().into_owned_array())
    }

    pub(crate) fn put_links_unordered(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        player: impl ObjectAPI,
        role_type: RoleType,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let count: u64 = 1;
        relation.set_required(snapshot, self, storage_counters.clone())?;
        player.set_required(snapshot, self, storage_counters.clone())?;

        // must be idempotent, so no lock required -- cannot fail
        let edge_known_to_exist = self.new_edge_known_to_exist(ObjectOrigin::of_links(snapshot, relation, &player));
        let links = ThingEdgeLinks::new(relation.vertex(), player.vertex(), role_type.vertex());
        snapshot.put_val_with_known_to_exist(
            links.into_storage_key().into_owned_array(),
            ByteArray::copy(&encode_u64(count)),
            edge_known_to_exist,
        );
        let links_reverse =
            ThingEdgeLinks::new_reverse(player.clone().vertex(), relation.clone().vertex(), role_type.vertex());
        snapshot.put_val_with_known_to_exist(
            links_reverse.into_storage_key().into_owned_array(),
            ByteArray::copy(&encode_u64(count)),
            edge_known_to_exist,
        );

        if relation.type_().relation_index_available(snapshot, self.type_manager())? {
            self.relation_index_player_regenerate(
                snapshot,
                relation,
                Object::new(player.vertex()),
                role_type,
                1,
                storage_counters,
            )?;
        }
        Ok(())
    }

    pub(crate) fn set_links_ordered(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        role_type: RoleType,
        players: Vec<Object>,
    ) -> Result<(), Box<ConceptWriteError>> {
        let key = build_object_vertex_property_links_order(relation.vertex(), role_type.into_vertex());
        let storage_key = key.into_storage_key().into_owned_array();
        let value = encode_role_players(players.iter().map(|player| player.vertex()));

        let edge_known_to_exist = self.new_edge_known_to_exist(ObjectOrigin::of(snapshot, &relation));

        snapshot.put_val_with_known_to_exist(storage_key.clone(), value, edge_known_to_exist);

        // must lock to fail concurrent transactions updating the same counters
        if ObjectOrigin::of(snapshot, &relation).is_unknown_transaction() {
            snapshot.exclusive_lock_add(storage_key.into_byte_array());
        }

        Ok(())
    }

    pub(crate) fn set_links_count(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        player: impl ObjectAPI,
        role_type: RoleType,
        count: u64,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        if count == 0 {
            self.unset_links(snapshot, relation, player, role_type, storage_counters)
        } else {
            let edge_known_to_exist = self.new_edge_known_to_exist(ObjectOrigin::of_links(snapshot, relation, &player));
            let links = ThingEdgeLinks::new(relation.vertex(), player.vertex(), role_type.vertex());
            let links_reverse = ThingEdgeLinks::new_reverse(player.vertex(), relation.vertex(), role_type.vertex());

            relation.set_required(snapshot, self, storage_counters.clone())?;
            player.set_required(snapshot, self, storage_counters.clone())?;

            snapshot.put_val_with_known_to_exist(
                links.into_storage_key().into_owned_array(),
                ByteArray::copy(&encode_u64(count)),
                edge_known_to_exist,
            );
            snapshot.put_val_with_known_to_exist(
                links_reverse.into_storage_key().into_owned_array(),
                ByteArray::copy(&encode_u64(count)),
                edge_known_to_exist,
            );

            if relation.type_().relation_index_available(snapshot, self.type_manager())? {
                let player = Object::new(player.vertex());
                self.relation_index_player_regenerate(snapshot, relation, player, role_type, count, storage_counters)?
            }
            Ok(())
        }
    }

    /// Delete all counts of the specific role player in a given relation, and update indexes if required
    pub fn unset_links(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        player: impl ObjectAPI,
        role_type: RoleType,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let relation_status = relation.get_status(&*snapshot, self, storage_counters.clone())?;
        let links = ThingEdgeLinks::new(relation.vertex(), player.vertex(), role_type.vertex()).into_storage_key();
        let links_array = links.clone().into_owned_array();
        let links_reverse_array = ThingEdgeLinks::new_reverse(player.vertex(), relation.vertex(), role_type.vertex())
            .into_storage_key()
            .into_owned_array();

        let snapshot_value_opt = Self::get_snapshot_put_value(snapshot, links.as_reference());
        if let Some(snapshot_value) = snapshot_value_opt {
            snapshot.unput_val(links_array.clone(), snapshot_value.clone());
            snapshot.unput_val(links_reverse_array.clone(), snapshot_value);
        }

        if relation_status != ConceptStatus::Inserted {
            if self.has_role_player(snapshot, relation, player, role_type, storage_counters.clone())? {
                snapshot.delete(links_array);
                snapshot.delete(links_reverse_array);
            }
        }

        if relation.type_().relation_index_available(snapshot, self.type_manager())? {
            self.relation_index_player_remove(snapshot, relation, player, role_type, storage_counters)?;
        }
        Ok(())
    }

    /// Add a player to a relation that supports duplicates
    /// Caller must provide a lock that prevents race conditions on the player counts on the relation
    pub(crate) fn increment_links_count(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        player: impl ObjectAPI,
        role_type: RoleType,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let links = ThingEdgeLinks::new(relation.vertex(), player.vertex(), role_type.vertex());
        let snapshot_lookup_mode = ObjectOrigin::of_links(snapshot, relation, &player).edges_lookup_mode();
        let count = snapshot
            .get_mapped_in_lookup_mode(
                links.into_storage_key().as_reference(),
                snapshot_lookup_mode,
                |arr| decode_u64(arr.try_into().unwrap()),
                storage_counters.clone(),
            )
            .map_err(|snapshot_err| Box::new(ConceptReadError::SnapshotGet { source: snapshot_err }))?;

        #[cfg(debug_assertions)]
        {
            let links_reverse = ThingEdgeLinks::new_reverse(player.vertex(), relation.vertex(), role_type.vertex());
            let reverse_count = snapshot
                .get_mapped_in_lookup_mode(
                    links_reverse.into_storage_key().as_reference(),
                    snapshot_lookup_mode,
                    |arr| decode_u64(arr.try_into().unwrap()),
                    storage_counters.clone(),
                )
                .unwrap();
            debug_assert_eq!(&count, &reverse_count, "canonical and reverse links edge count mismatch!");
        }

        self.set_links_count(snapshot, relation, player, role_type, count.unwrap_or(0) + 1, storage_counters)
    }

    /// Remove a player from a relation that supports duplicates
    /// Caller must provide a lock that prevents race conditions on the player counts on the relation
    pub(crate) fn decrement_links_count(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        player: impl ObjectAPI,
        role_type: RoleType,
        decrement_count: u64,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let links = ThingEdgeLinks::new(relation.vertex(), player.vertex(), role_type.vertex());
        let snapshot_lookup_mode = ObjectOrigin::of_links(snapshot, relation, &player).edges_lookup_mode();
        let count = snapshot
            .get_mapped_in_lookup_mode(
                links.into_storage_key().as_reference(),
                snapshot_lookup_mode,
                |arr| decode_u64(arr.try_into().unwrap()),
                storage_counters.clone(),
            )
            .map_err(|snapshot_err| Box::new(ConceptReadError::SnapshotGet { source: snapshot_err }))?;

        #[cfg(debug_assertions)]
        {
            let links_reverse = ThingEdgeLinks::new_reverse(player.vertex(), relation.vertex(), role_type.vertex());
            let reverse_count = snapshot
                .get_mapped_in_lookup_mode(
                    links_reverse.into_storage_key().as_reference(),
                    snapshot_lookup_mode,
                    |arr| decode_u64(arr.try_into().unwrap()),
                    storage_counters.clone(),
                )
                .unwrap();
            debug_assert_eq!(&count, &reverse_count, "canonical and reverse links edge count mismatch!");
        }

        OperationTimeValidation::validate_links_count_to_remove_players(
            snapshot,
            self,
            relation,
            player,
            role_type,
            count,
            decrement_count,
        )
        .map_err(|typedb_source| ConceptWriteError::DataValidation { typedb_source })?;

        debug_assert!(*count.as_ref().unwrap() >= decrement_count);
        self.set_links_count(snapshot, relation, player, role_type, count.unwrap() - decrement_count, storage_counters)
    }

    /// For N duplicate role players, the self-edges are available N-1 times.
    /// For N duplicate player 1, and M duplicate player 2 - from N to M has M index repetitions,
    /// while M to N has N index repetitions.
    pub(crate) fn relation_index_player_regenerate(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        player: Object,
        role_type: RoleType,
        count_for_player: u64,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        debug_assert_ne!(count_for_player, 0);
        let edge_known_to_exist = self.new_edge_known_to_exist(ObjectOrigin::of_links(snapshot, relation, &player));
        let players = relation
            .get_players(snapshot, self, storage_counters)
            .map_ok(|(roleplayer, count)| (roleplayer.player(), roleplayer.role_type(), count));
        for rp in players {
            let (rp_player, rp_role_type, rp_count) = rp?;
            if rp_player.is_same_role_player(rp_role_type, player, role_type) {
                let player_repetitions = count_for_player - 1;
                if player_repetitions > 0 {
                    let index = ThingEdgeIndexedRelation::new(
                        player.vertex(),
                        player.vertex(),
                        relation.vertex(),
                        role_type.vertex().type_id_(),
                        role_type.vertex().type_id_(),
                    );
                    snapshot.put_val_with_known_to_exist(
                        index.into_storage_key().into_owned_array(),
                        ByteArray::copy(&encode_u64(player_repetitions)),
                        edge_known_to_exist,
                    );
                }
            } else {
                let rp_repetitions = rp_count;
                let index = ThingEdgeIndexedRelation::new(
                    player.vertex(),
                    rp_player.vertex(),
                    relation.vertex(),
                    role_type.vertex().type_id_(),
                    rp_role_type.vertex().type_id_(),
                );
                snapshot.put_val_with_known_to_exist(
                    index.into_storage_key().into_owned_array(),
                    ByteArray::copy(&encode_u64(rp_repetitions)),
                    edge_known_to_exist,
                );
                let player_repetitions = count_for_player;
                let index_reverse = ThingEdgeIndexedRelation::new(
                    rp_player.vertex(),
                    player.vertex(),
                    relation.vertex(),
                    rp_role_type.vertex().type_id_(),
                    role_type.vertex().type_id_(),
                );
                snapshot.put_val_with_known_to_exist(
                    index_reverse.into_storage_key().into_owned_array(),
                    ByteArray::copy(&encode_u64(player_repetitions)),
                    edge_known_to_exist,
                );
            }
        }
        Ok(())
    }

    pub(crate) fn relation_index_player_remove(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        player: impl ObjectAPI,
        role_type: RoleType,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        let players = relation
            .get_players(snapshot, self, storage_counters.clone())
            .map_ok(|(roleplayer, _count)| (roleplayer.player(), roleplayer.role_type()));
        for rp in players {
            let (rp_player, rp_role_type) = rp?;

            let index_edge = ThingEdgeIndexedRelation::new(
                player.vertex(),
                rp_player.vertex(),
                relation.vertex(),
                role_type.vertex().type_id_(),
                rp_role_type.vertex().type_id_(),
            );
            let index_edge_reverse = index_edge.into_reverse();

            let index = index_edge.into_storage_key();
            let snapshot_index_value_opt = Self::get_snapshot_put_value(snapshot, index.as_reference());
            let index_array = index.clone().into_owned_array();
            if let Some(snapshot_index_value) = snapshot_index_value_opt {
                snapshot.unput_val(index_array.clone(), snapshot_index_value);
            }

            let index_reverse = index_edge_reverse.into_storage_key();
            let snapshot_index_reverse_value_opt = Self::get_snapshot_put_value(snapshot, index_reverse.as_reference());
            let index_reverse_array = index_reverse.into_owned_array();
            if let Some(snapshot_index_reverse_value) = snapshot_index_reverse_value_opt {
                debug_assert!(!rp_player.is_same_role_player(rp_role_type, Object::new(player.vertex()), role_type));
                snapshot.unput_val(index_reverse_array.clone(), snapshot_index_reverse_value);
            }

            let is_persisted = snapshot
                .get_mapped(index.as_reference(), |_| true, storage_counters.clone())
                .map_err(|err| Box::new(ConceptReadError::SnapshotGet { source: err }))?
                .unwrap_or(false);

            if is_persisted {
                snapshot.delete(index_array);
                if !rp_player.is_same_role_player(rp_role_type, Object::new(player.vertex()), role_type) {
                    snapshot.delete(index_reverse_array);
                }
            }
        }
        Ok(())
    }

    fn relation_index_player_pairs_remove(
        &self,
        snapshot: &mut impl WritableSnapshot,
        relation: Relation,
        role_player_pairs: impl Iterator<Item = ((Object, RoleType), (Object, RoleType))>,
        storage_counters: StorageCounters,
    ) -> Result<(), Box<ConceptWriteError>> {
        for ((start, start_role), (end, end_role)) in role_player_pairs {
            let index_edge = ThingEdgeIndexedRelation::new(
                start.vertex(),
                end.vertex(),
                relation.vertex(),
                start_role.vertex().type_id_(),
                end_role.vertex().type_id_(),
            );
            let index_range =
                KeyRange::new_within(index_edge.into_storage_key(), ThingEdgeIndexedRelation::FIXED_WIDTH_ENCODING);
            let snapshot_lookup_mode = ObjectOrigin::of(snapshot, &relation).edges_lookup_mode();
            let collected = snapshot
                .iterate_range_in_lookup_mode(&index_range, snapshot_lookup_mode, storage_counters.clone())
                .collect_cloned_vec(|k, _| StorageKeyArray::from(k))
                .map_err(|source| Box::new(ConceptWriteError::SnapshotIterate { source }))?;
            collected.into_iter().for_each(|edge| snapshot.delete(edge));
        }
        Ok(())
    }

    pub(crate) fn get_snapshot_put_value(
        snapshot: &mut impl WritableSnapshot,
        key: StorageKeyReference<'_>,
    ) -> Option<ByteArray<BUFFER_VALUE_INLINE>> {
        match snapshot.get_write(key).cloned()? {
            Write::Put { value, .. } => Some(value),
            Write::Delete { .. } => None,
            Write::Insert { .. } => {
                unreachable!("Encountered an `insert` while a `put` was expected in the snapshot.")
            }
        }
    }

    fn new_edge_known_to_exist(&self, origin: ObjectOrigin) -> KnownToExist {
        match origin {
            ObjectOrigin::ThisTransaction => KnownToExist::NonExistent,
            ObjectOrigin::UnknownTransaction => match self.concept_persistence_guarantees.as_ref() {
                Some(guarantees) if !guarantees.new_edge_may_exist() => KnownToExist::NonExistent,
                // a put never assumes the edge is present
                _ => KnownToExist::Unknown,
            },
        }
    }
}

fn register_delete_in_cleanup_intervals(
    cleanup_intervals: &mut CleanupIntervals,
    key: StorageKeyArray<BUFFER_KEY_INLINE>,
) {
    match DecodableKey::try_decode(key.bytes()) {
        Some(DecodableKey::EntityVertex(object)) | Some(DecodableKey::RelationVertex(object)) => {
            let prefix = ObjectVertex::build_prefix_type(object.prefix(), object.type_id_(), object.keyspace());
            cleanup_intervals.insert(
                prefix.resize_to(),
                StorageKey::Array(key).resize_to(),
                ObjectVertex::FIXED_WIDTH_ENCODING,
            );
        }
        Some(DecodableKey::AttributeVertex(attribute)) => {
            let prefix =
                AttributeVertex::build_prefix_type(attribute.prefix(), attribute.type_id_(), attribute.keyspace());
            cleanup_intervals.insert(
                prefix.resize_to(),
                StorageKey::Array(key).resize_to(),
                AttributeVertex::FIXED_WIDTH_ENCODING,
            );
        }

        Some(DecodableKey::ThingEdgeHas(thing_edge_has)) => {
            let prefix = ThingEdgeHas::prefix_from_type(Object::new(thing_edge_has.from()).type_().vertex());
            cleanup_intervals.insert(
                prefix.resize_to(),
                StorageKey::Array(key).resize_to(),
                ThingEdgeHas::FIXED_WIDTH_ENCODING,
            );
        }
        Some(DecodableKey::ThingEdgeHasReverse(thing_edge_has_reverse)) => {
            let prefix = ThingEdgeHasReverse::prefix_from_attribute_type(
                thing_edge_has_reverse.from().value_type_category(),
                thing_edge_has_reverse.from().type_id_(),
            );
            cleanup_intervals.insert(
                prefix.resize_to(),
                StorageKey::Array(key).resize_to(),
                ThingEdgeHasReverse::FIXED_WIDTH_ENCODING,
            );
        }
        Some(DecodableKey::ThingEdgeLinks(thing_edge_links)) => {
            let prefix = if thing_edge_links.is_reverse() {
                ThingEdgeLinks::prefix_reverse_from_player_type(
                    Object::new(thing_edge_links.from()).type_().vertex().prefix(),
                    thing_edge_links.from().type_id_(),
                )
            } else {
                ThingEdgeLinks::prefix_from_relation_type(thing_edge_links.from().type_id_())
            };
            cleanup_intervals.insert(
                prefix.resize_to(),
                StorageKey::Array(key).resize_to(),
                ThingEdgeLinks::FIXED_WIDTH_ENCODING,
            );
        }
        Some(DecodableKey::ThingEdgeIndexedRelation(thing_edge_indexed_relation)) => {
            let prefix = ThingEdgeIndexedRelation::prefix_relation_type_start_type_parts(
                thing_edge_indexed_relation.relation_type_id(),
                Object::new(thing_edge_indexed_relation.from()).type_().vertex().prefix(),
                thing_edge_indexed_relation.from().type_id_(),
            );
            cleanup_intervals.insert(
                prefix.resize_to(),
                StorageKey::Array(key).resize_to(),
                ThingEdgeIndexedRelation::FIXED_WIDTH_ENCODING,
            );
        }

        None
        | Some(DecodableKey::VertexEntityType(_))
        | Some(DecodableKey::VertexRelationType(_))
        | Some(DecodableKey::VertexAttributeType(_))
        | Some(DecodableKey::VertexRoleType(_))
        | Some(DecodableKey::DefinitionStruct(_))
        | Some(DecodableKey::DefinitionFunction(_))
        | Some(DecodableKey::TypeEdgeSub(_))
        | Some(DecodableKey::TypeEdgeSubReverse(_))
        | Some(DecodableKey::TypeEdgeOwns(_))
        | Some(DecodableKey::TypeEdgeOwnsReverse(_))
        | Some(DecodableKey::TypeEdgePlays(_))
        | Some(DecodableKey::TypeEdgePlaysReverse(_))
        | Some(DecodableKey::TypeEdgeRelates(_))
        | Some(DecodableKey::TypeEdgeRelatesReverse(_))
        | Some(DecodableKey::PropertyTypeVertex(_))
        | Some(DecodableKey::PropertyTypeEdge(_))
        | Some(DecodableKey::PropertyObjectVertex(_))
        | Some(DecodableKey::PropertyFunction(_))
        | Some(DecodableKey::IndexLabelToType(_))
        | Some(DecodableKey::IndexNameToDefinitionStruct(_))
        | Some(DecodableKey::IndexNameToDefinitionFunction(_))
        | Some(DecodableKey::IndexValueToStruct(_)) => {
            trace!("Unhandled delete when constructing compaction record!")
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum ObjectOrigin {
    ThisTransaction,
    UnknownTransaction, // Maybe another transaction, or this one but deleted.
}

impl ObjectOrigin {
    pub(crate) fn of(snapshot: &impl ReadableSnapshot, object: &impl ObjectAPI) -> Self {
        let key = object.vertex().into_storage_key();
        snapshot.get_write(key.as_reference()).map_or(Self::UnknownTransaction, |write| match write {
            Write::Insert { .. } => Self::ThisTransaction,
            Write::Put { .. } => unreachable!("Encountered a Put for an Object"),
            Write::Delete { .. } => Self::UnknownTransaction,
        })
    }

    pub(crate) fn is_this_transaction(&self) -> bool {
        matches!(*self, Self::ThisTransaction)
    }

    pub(crate) fn is_unknown_transaction(&self) -> bool {
        matches!(self, Self::UnknownTransaction)
    }

    pub(crate) fn of_links(snapshot: &impl ReadableSnapshot, relation: Relation, player: &impl ObjectAPI) -> Self {
        if Self::of(snapshot, &relation).is_this_transaction() || Self::of(snapshot, player).is_this_transaction() {
            Self::ThisTransaction
        } else {
            Self::UnknownTransaction
        }
    }

    pub(crate) fn edges_lookup_mode(&self) -> SnapshotLookupMode {
        match self {
            Self::ThisTransaction => SnapshotLookupMode::BufferOnly,
            Self::UnknownTransaction => SnapshotLookupMode::BufferAndStorage,
        }
    }
}

// How an attribute lookup scans for a value restriction: every value, the value's exact key, a value range, or nothing
enum AttributeValueLookup<'v, 'a> {
    All,
    Exact(&'v Value<'a>),
    Range(Bound<&'v Value<'a>>, Bound<&'v Value<'a>>),
    Empty,
}

impl<'v, 'a> AttributeValueLookup<'v, 'a> {
    // An equality uses the value's exact key only when no attribute of another of the value types can equal it;
    // otherwise it is the point range [value, value], which is cast to each value type's bounds
    fn new(value_restriction: &'v ValueRestriction<'a>, value_type_categories: &[ValueTypeCategory]) -> Self {
        match value_restriction {
            ValueRestriction::None => Self::All,
            ValueRestriction::Equality(value)
                if Self::equality_matches_only_own_value_type(value, value_type_categories) =>
            {
                Self::Exact(value)
            }
            ValueRestriction::Equality(value) => Self::Range(Bound::Included(value), Bound::Included(value)),
            ValueRestriction::Range(range) => Self::Range(range.start_bound(), range.end_bound()),
            ValueRestriction::Unsatisfiable => Self::Empty,
        }
    }

    // Whether, among the given value types, only attributes of the value's own value type can be equal to it, so that
    // looking up the value's exact key finds every match
    fn equality_matches_only_own_value_type(value: &Value<'_>, value_type_categories: &[ValueTypeCategory]) -> bool {
        let value_type = value.value_type();
        value_type_categories.contains(&value_type.category())
            && value_type_categories.iter().all(|category| {
                *category == value_type.category() || !value_type.category().is_approximately_castable_to(*category)
            })
    }
}
