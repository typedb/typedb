/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::{HashMap, HashSet},
    fmt,
    fmt::{Debug, Display, Formatter},
    marker::PhantomData,
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock, PoisonError, RwLock,
        atomic::{AtomicU64, AtomicUsize},
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    thread,
    time::{Duration, Instant},
};

use bytes::{Bytes, byte_array::ByteArray};
use cache::{CacheError, SpilloverCache};
use concept::{
    error::{ConceptReadError, ConceptWriteError},
    thing::{
        ThingAPI, ThingKind,
        attribute::Attribute,
        entity::Entity,
        has::Has,
        object::{Object, ObjectAPI},
        relation::{Links, Relation},
        thing_manager::{ConceptPersistenceGuarantees, ThingManager},
    },
    type_::{
        Capability, KindAPI, Ordering, OwnerAPI, PlayerAPI, ThingTypeAPI, TypeAPI,
        annotation::{
            AnnotationCardinality, AnnotationCategory, AnnotationIndependent, AnnotationKey, AnnotationUnique,
        },
        attribute_type::{AttributeType, AttributeTypeAnnotation},
        constraint::Constraint,
        object_type::ObjectType,
        owns::{Owns, OwnsAnnotation},
        plays::{Plays, PlaysAnnotation},
        relates::{Relates, RelatesAnnotation},
        relation_type::RelationType,
        role_type::RoleType,
        type_manager::TypeManager,
    },
};
use concurrency::{IntervalRunner, TokioTaskSpawner};
use encoding::{
    graph::{
        Typed,
        thing::{
            ThingVertex,
            vertex_attribute::{AttributeID, AttributeVertex},
            vertex_object::{ObjectID, ObjectVertex},
        },
        type_::vertex::{PrefixedTypeVertexEncoding, TypeID, TypeIDUInt, TypeVertexEncoding},
    },
    value::{ValueEncodable, label::Label, value::Value, value_type::ValueType},
};
use error::typedb_error;
use query::error::QueryError;
use resource::{
    constants::{common::MB, snapshot::BUFFER_KEY_INLINE},
    profile::StorageCounters,
    system_info::SystemInfo,
};
use serde::{Serialize, de::DeserializeOwned};
use storage::{
    StorageCommitError,
    durability_client::WALClient,
    keyspace::CompactionHandle,
    snapshot::{ReadableSnapshot, WritableSnapshot, write::KnownToExist},
};
use tokio::{sync::mpsc, task::JoinHandle};
use tracing::{Level, event};
use typeql::{parse_query, query::SchemaQuery};

use crate::{
    migration::{
        Checksums, Counts, MigrationOperationError,
        importing_database_handle::ImportingDatabaseHandle,
        item::{
            AttributeItem, AttributeReferencedByValue, DecodableItem, EntityItem, Guarantees, ItemKind, ItemOrder,
            LabelCache, LabelScopedId, MigrationItem, OwnedAttribute, Player, RelationItem, Role,
            estimated_object_write_bytes,
        },
    },
    query::execute_schema_query,
    transaction::{TransactionError, TransactionSchema, TransactionWrite},
    with_transaction_parts,
};

macro_rules! is_specializing_fn {
    (
        $fn_name:ident,
        $capability_ty:ty,
        $get_cardinality_method:ident
    ) => {
        fn $fn_name(
            snapshot: &impl ReadableSnapshot,
            type_manager: &TypeManager,
            capability: $capability_ty,
        ) -> Result<bool, DatabaseImportError> {
            let object_type = capability.object();
            let interface_type = capability.interface();
            let cardinalities = object_type
                .$get_cardinality_method(snapshot, type_manager, interface_type)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
            // If this capability is affected by multiple cardinality constraints from the same interface type, then
            // the object type has multiple ownerships of this interface type: some inherited and one declared (specializing)
            let same_interface_type_count = cardinalities
                .into_iter()
                .filter(|constraint| constraint.source().interface() == interface_type)
                .count();
            Ok(same_interface_type_count > 1)
        }
    };
}

macro_rules! for_item_in_write_transaction {
    (
        $self:ident, |$inner_snapshot:ident, $type_manager:ident, $thing_manager:ident| $expr:expr
    ) => {{
        let transaction = $self.get_data_transaction()?;
        let (transaction, result) = with_transaction_parts!(
            TransactionWrite,
            transaction,
            |$inner_snapshot, $type_manager, $thing_manager, _fm, _qm| { $expr }
        );

        $self.data_transaction = Some(transaction);
        result
    }};
}

#[derive(Debug)]
struct SchemaInfo {
    temporarily_independent_attribute_types: HashSet<AttributeType>,
    temporarily_non_independent_attribute_types: HashSet<AttributeType>,
    temporarily_independent_relation_types: HashSet<RelationType>,
    original_keys: HashSet<Owns>,
    original_uniques: HashSet<Owns>,
    original_cardinalities_owns: HashMap<Owns, Option<AnnotationCardinality>>,
    original_cardinalities_plays: HashMap<Plays, Option<AnnotationCardinality>>,
    original_cardinalities_relates: HashMap<Relates, Option<AnnotationCardinality>>,
    temporarily_removed_specializing_owns: HashMap<Owns, (HashSet<OwnsAnnotation>, Ordering)>,
    temporarily_removed_specializing_plays: HashMap<Plays, HashSet<PlaysAnnotation>>,
}

impl SchemaInfo {
    fn new() -> Self {
        Self {
            temporarily_independent_attribute_types: HashSet::new(),
            temporarily_non_independent_attribute_types: HashSet::new(),
            temporarily_independent_relation_types: HashSet::new(),
            original_keys: HashSet::new(),
            original_uniques: HashSet::new(),
            original_cardinalities_owns: HashMap::new(),
            original_cardinalities_plays: HashMap::new(),
            original_cardinalities_relates: HashMap::new(),
            temporarily_removed_specializing_owns: HashMap::new(),
            temporarily_removed_specializing_plays: HashMap::new(),
        }
    }
}

type IID = ByteArray<BUFFER_KEY_INLINE>;

#[derive(Debug, Default)]
struct TransactionDataInfo {
    counts: Counts,
    item_count: u64,
    objects: HashMap<String, Object>,
    attributes: HashMap<String, Attribute>,
    deferred_ownerships: Vec<DeferredOwnership>,
    deferred_links: Vec<DeferredLinks>,
    unresolved_ownerships: usize,
    unresolved_role_players: usize,
}

#[derive(Debug)]
struct DataInfo {
    objects: RwLock<ObjectsInfo>,
    attributes: RwLock<AttributesInfo>,
    checksums: Checksums,
    expected_checksums: OnceLock<Checksums>,
    unresolved_ownerships: AtomicUsize,
    unresolved_role_players: AtomicUsize,
    total_item_count: AtomicU64,
}

impl DataInfo {
    fn new(cache_directory: &PathBuf, database_name: &str) -> Self {
        Self {
            objects: RwLock::new(ObjectsInfo::new(&cache_directory, database_name)),
            attributes: RwLock::new(AttributesInfo::new(cache_directory, database_name)),
            checksums: Checksums::new(),
            expected_checksums: OnceLock::new(),
            unresolved_ownerships: AtomicUsize::new(0),
            unresolved_role_players: AtomicUsize::new(0),
            total_item_count: AtomicU64::new(0),
        }
    }

    fn merge(&self, transaction_data_info: TransactionDataInfo) -> Result<(), DatabaseImportError> {
        let TransactionDataInfo {
            counts,
            item_count,
            objects,
            attributes,
            deferred_ownerships,
            deferred_links,
            unresolved_ownerships,
            unresolved_role_players,
        } = transaction_data_info;
        self.checksums.add(counts);
        {
            let mut objects_info = self.objects.write().unwrap();
            for (original_id, object) in objects {
                objects_info.instance_id_mapping.record(original_id, object)?;
            }
            for deferred in deferred_links {
                objects_info.deferred_links.append(deferred)?;
            }
        }
        {
            let mut attributes_info = self.attributes.write().unwrap();
            for (original_id, attribute) in attributes {
                attributes_info.instance_id_mapping.record(original_id, attribute)?;
            }
            for deferred in deferred_ownerships {
                attributes_info.deferred_ownerships.append(deferred)?;
            }
        }
        self.unresolved_ownerships.fetch_add(unresolved_ownerships, core::sync::atomic::Ordering::Relaxed);
        self.unresolved_role_players.fetch_add(unresolved_role_players, core::sync::atomic::Ordering::Relaxed);
        self.total_item_count.fetch_add(item_count, core::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    fn get_recorded_object(&self, id: &str) -> Result<Option<Object>, DatabaseImportError> {
        match self.objects.read().unwrap().instance_id_mapping.get_iid_by_original_id(id)? {
            Some(iid) => Ok(Some(Object::new(decode_object_vertex(&iid)?))),
            None => Ok(None),
        }
    }

    fn get_attribute_by_original_id(
        &self,
        snapshot: &impl ReadableSnapshot,
        thing_manager: &ThingManager,
        id: &str,
    ) -> Result<Option<Attribute>, DatabaseImportError> {
        let Some(recorded_iid) = self.attributes.read().unwrap().instance_id_mapping.get_iid_by_original_id(id)? else {
            return Ok(None);
        };
        thing_manager
            .get_instance::<Attribute>(snapshot, &Bytes::Array(recorded_iid), StorageCounters::DISABLED)
            .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })
    }

    fn take_deferred_ownerships(&self) -> Option<SpilloverCache<DeferredOwnership>> {
        self.attributes.write().unwrap().deferred_ownerships.take()
    }

    fn take_deferred_links(&self) -> Option<SpilloverCache<DeferredLinks>> {
        self.objects.write().unwrap().deferred_links.take()
    }

    fn unresolved_ownerships(&self) -> usize {
        self.unresolved_ownerships.load(core::sync::atomic::Ordering::Relaxed)
    }

    fn unresolved_role_players(&self) -> usize {
        self.unresolved_role_players.load(core::sync::atomic::Ordering::Relaxed)
    }

    fn has_expected_checksums(&self) -> bool {
        self.expected_checksums.get().is_some()
    }

    fn record_expected_checksums(&self, checksums: Checksums) -> Result<(), DatabaseImportError> {
        self.expected_checksums.set(checksums).map_err(|_| DatabaseImportError::DuplicateClientChecksums {})
    }

    fn verify_checksums(&self) -> Result<(), DatabaseImportError> {
        match self.expected_checksums.get() {
            Some(client_checksums) => {
                if &self.checksums == client_checksums {
                    Ok(())
                } else {
                    let details = format!("client expected {client_checksums}, but recorded {}", &self.checksums);
                    Err(DatabaseImportError::InvalidChecksumsOnDone { details })
                }
            }
            None => Err(DatabaseImportError::NoClientChecksumsOnDone {}),
        }
    }
}

#[derive(Debug)]
struct ObjectsInfo {
    pub instance_id_mapping: InstanceIDMapping<Object>,
    pub deferred_links: SpilloverLog<DeferredLinks>,
}

impl ObjectsInfo {
    fn new(cache_directory: &PathBuf, database_name: &str) -> Self {
        Self {
            instance_id_mapping: InstanceIDMapping::new(cache_directory, database_name),
            deferred_links: SpilloverLog::new(cache_directory, database_name),
        }
    }
}

#[derive(Debug)]
struct AttributesInfo {
    pub instance_id_mapping: InstanceIDMapping<Attribute>,
    pub deferred_ownerships: SpilloverLog<DeferredOwnership>,
}

impl AttributesInfo {
    fn new(cache_directory: &PathBuf, database_name: &str) -> Self {
        Self {
            instance_id_mapping: InstanceIDMapping::new(cache_directory, database_name),
            deferred_ownerships: SpilloverLog::new(cache_directory, database_name),
        }
    }
}

#[derive(Debug)]
struct InstanceIDMapping<T: ThingAPI> {
    original_to_buffered_ids: SpilloverCache<IID>,
    _phantom_data: PhantomData<T>,
}

impl<T: ThingAPI> InstanceIDMapping<T> {
    const CACHE_SPILLOVER_THRESHOLD: usize = 300_000;

    fn new(cache_directory: &PathBuf, database_name: &str) -> Self {
        Self {
            original_to_buffered_ids: SpilloverCache::new(
                cache_directory,
                Some(database_name),
                Self::CACHE_SPILLOVER_THRESHOLD,
            ),
            _phantom_data: PhantomData,
        }
    }

    fn get_iid_by_original_id(&self, id: &str) -> Result<Option<IID>, DatabaseImportError> {
        self.original_to_buffered_ids.get(id).map_err(|source| DatabaseImportError::CacheError { source })
    }

    fn record(&mut self, original_id: String, instance: T) -> Result<(), DatabaseImportError> {
        self.original_to_buffered_ids
            .insert(original_id, instance.iid().into_array())
            .map_err(|source| DatabaseImportError::CacheError { source })
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct DeferredOwnership {
    attribute_original_id: String,
    owner_iid: IID,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct DeferredLinks {
    relation_iid: IID,
    links: Vec<DeferredLink>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct DeferredLink {
    role_type_id: TypeIDUInt,
    player: DeferredPlayer,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
enum DeferredPlayer {
    ByOriginalObjectId(String),
    ByImportedObjectIid(IID),
}

enum ResolvedPlayer {
    Player(Object),
    Missing(String),
}

#[derive(Clone)]
enum ImportConcept {
    Entity(EntityItem),
    Relation(RelationItem),
    Attribute(AttributeItem),
    DeferredOwnership(DeferredOwnership),
    DeferredLinks(DeferredLinks),
}

impl ImportConcept {
    fn phase(&self, item_order: ItemOrder) -> ImportPhase {
        match self {
            Self::Entity(_) => ImportPhase::phase_for(ThingKind::Entity, item_order),
            Self::Relation(_) => ImportPhase::phase_for(ThingKind::Relation, item_order),
            Self::Attribute(_) => ImportPhase::phase_for(ThingKind::Attribute, item_order),
            Self::DeferredOwnership(_) | Self::DeferredLinks(_) => ImportPhase::Deferred,
        }
    }

    fn estimated_write_bytes(&self) -> usize {
        match self {
            Self::Entity(EntityItem { attributes, .. }) => estimated_object_write_bytes(attributes.len(), 0),
            Self::Relation(RelationItem { attributes, roles, .. }) => {
                let players = roles.iter().map(|role| role.players.len()).sum();
                estimated_object_write_bytes(attributes.len(), players)
            }
            Self::Attribute(AttributeItem { value, .. }) => Attribute::estimated_write_bytes(value),
            Self::DeferredOwnership(_) => Has::ESTIMATED_WRITE_BYTES,
            Self::DeferredLinks(DeferredLinks { links, .. }) => links.len() * Links::ESTIMATED_WRITE_BYTES,
        }
    }
}

#[derive(Debug)]
struct SpilloverLog<T: Serialize + DeserializeOwned + Clone> {
    records: Option<SpilloverCache<T>>,
    next_sequence: u64,
}

impl<T: Serialize + DeserializeOwned + Clone> SpilloverLog<T> {
    const CACHE_SPILLOVER_THRESHOLD: usize = 300_000;

    fn new(cache_directory: &PathBuf, database_name: &str) -> Self {
        Self {
            records: Some(SpilloverCache::new(cache_directory, Some(database_name), Self::CACHE_SPILLOVER_THRESHOLD)),
            next_sequence: 0,
        }
    }

    fn append(&mut self, record: T) -> Result<(), DatabaseImportError> {
        let key = format!("{:020}", self.next_sequence);
        self.next_sequence += 1;
        self.records
            .as_mut()
            .expect("Deferred records are only appended before the import stream is done")
            .insert(key, record)
            .map_err(|source| DatabaseImportError::CacheError { source })
    }

    fn take(&mut self) -> Option<SpilloverCache<T>> {
        self.records.take()
    }
}

enum ImportMessage<Source: DecodableItem> {
    Schema(String),
    Items(Vec<Source>),
    Finalize,
}

type ImportResult = Result<u64, DatabaseImportError>;

pub struct DatabaseImporterHandle<Source: DecodableItem> {
    message_sender: Option<mpsc::Sender<ImportMessage<Source>>>,
    error_state: ErrorState,
    join_handle: Option<JoinHandle<ImportResult>>,
}

impl<Source: DecodableItem> DatabaseImporterHandle<Source> {
    pub async fn send_schema(&mut self, schema: String) -> Result<(), DatabaseImportError> {
        self.send_message(ImportMessage::Schema(schema)).await
    }

    pub async fn send(&mut self, item: Source) -> Result<(), DatabaseImportError> {
        self.send_message(ImportMessage::Items(vec![item])).await
    }

    pub async fn send_batch(&mut self, items: Vec<Source>) -> Result<(), DatabaseImportError> {
        self.send_message(ImportMessage::Items(items)).await
    }

    async fn send_message(&mut self, message: ImportMessage<Source>) -> Result<(), DatabaseImportError> {
        let sent = match &self.message_sender {
            Some(sender) => sender.send(message).await.is_ok(),
            None => false,
        };
        if sent { Ok(()) } else { Err(Self::stop_reason(self.join().await)) }
    }

    pub async fn finalize(&mut self) -> ImportResult {
        if let Some(sender) = self.message_sender.take() {
            // If this fails, the importer has already stopped and its result carries the reason.
            let _ = sender.send(ImportMessage::Finalize).await;
        }
        self.join().await
    }

    pub async fn abort(mut self) -> ImportResult {
        self.interrupt();
        self.join().await
    }

    fn interrupt(&mut self) {
        self.error_state.stop_with_error(DatabaseImportError::Interrupted {});
        // dropping sender closes channel to wake up receiver if required
        self.message_sender = None;
    }

    /// Waits for the importer task to finish, e.g. after failing. Only the first completed wait gets its result:
    /// later ones return `ImporterStopped`.
    pub async fn join(&mut self) -> ImportResult {
        // The join handle is only cleared once the task ends, so a cancelled (dropped) wait can be retried.
        let Some(join_handle) = self.join_handle.as_mut() else {
            return Err(DatabaseImportError::ImporterStopped {});
        };
        let result = join_handle.await.unwrap_or_else(|err| {
            event!(Level::ERROR, "The importer task failed: {err}");
            Err(DatabaseImportError::ImporterStopped {})
        });
        self.join_handle = None;
        result
    }

    fn stop_reason(result: ImportResult) -> DatabaseImportError {
        match result {
            Ok(_) => DatabaseImportError::ImporterStopped {},
            Err(err) => err,
        }
    }
}

impl<Source: DecodableItem> Drop for DatabaseImporterHandle<Source> {
    fn drop(&mut self) {
        if self.join_handle.is_some() {
            event!(Level::WARN, "An import was dropped before it was finalised or aborted. Aborting the import.");
            self.interrupt();
        }
    }
}

impl<Source: DecodableItem> std::fmt::Debug for DatabaseImporterHandle<Source> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseImporterHandle").finish_non_exhaustive()
    }
}

pub struct DatabaseImporter<Source: DecodableItem> {
    importing_database: Option<Arc<dyn ImportingDatabaseHandle>>,
    database_name: String,
    configuration: ImporterConfiguration,
    schema_info: SchemaInfo,
    data_info: Arc<DataInfo>,
    error_state: ErrorState,

    schema_imported: bool,
    phase: Option<DatabaseImporterPhase<Source>>,
    bulk_loading_configured: bool,
    bulk_load_compaction: Option<CompactionHandle>,
    activity: Arc<Mutex<ImportActivity>>,
    _progress_logger: IntervalRunner,
}

impl<Source: DecodableItem> Debug for DatabaseImporter<Source> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseImporter").field("database_name", &self.database_name).finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct ImporterConfiguration {
    scratch_directory: PathBuf,
    max_writes_per_commit: usize,
    max_write_bytes_per_commit: usize,
    buffer_size: usize,
    worker_count: usize,
    item_order: ItemOrder,
    attributes_unique: bool,
    label_scoped_ids_present: bool,
    owned_inlined_attributes_referenced_by_value: bool,
}

impl ImporterConfiguration {
    const MAX_WRITES_PER_COMMIT: usize = 10_000;
    const MAX_WRITE_BYTES_PER_COMMIT: usize = 16 * MB as usize;

    pub fn new(scratch_directory: PathBuf) -> Self {
        Self {
            scratch_directory,
            max_writes_per_commit: Self::MAX_WRITES_PER_COMMIT,
            max_write_bytes_per_commit: Self::MAX_WRITE_BYTES_PER_COMMIT,
            buffer_size: 48,
            worker_count: 1,
            item_order: ItemOrder::Unspecified,
            attributes_unique: false,
            label_scoped_ids_present: false,
            owned_inlined_attributes_referenced_by_value: false,
        }
    }

    pub fn with_buffer_size(self, buffer_size: usize) -> Self {
        Self { buffer_size, ..self }
    }

    pub fn with_max_writes_per_commit(self, max_writes_per_commit: usize) -> Self {
        Self { max_writes_per_commit, ..self }
    }

    pub fn with_max_write_bytes_per_commit(self, max_write_bytes_per_commit: usize) -> Self {
        Self { max_write_bytes_per_commit, ..self }
    }

    pub fn with_guarantees(self, guarantees: Guarantees) -> Self {
        let Guarantees {
            item_order,
            attributes_unique,
            label_scoped_ids_present,
            owned_inlined_attributes_referenced_by_value,
        } = guarantees;
        let worker_count = match item_order {
            ItemOrder::Unspecified => 1,
            ItemOrder::AttributesEntitiesRelations => SystemInfo::get_cpu_count().saturating_sub(1).max(1),
        };
        Self {
            worker_count,
            item_order,
            attributes_unique,
            label_scoped_ids_present,
            owned_inlined_attributes_referenced_by_value,
            ..self
        }
    }

    fn as_guarantees(&self) -> Guarantees {
        Guarantees {
            item_order: self.item_order,
            attributes_unique: self.attributes_unique,
            label_scoped_ids_present: self.label_scoped_ids_present,
            owned_inlined_attributes_referenced_by_value: self.owned_inlined_attributes_referenced_by_value,
        }
    }

    fn worker_count(&self) -> usize {
        self.worker_count
    }

    fn use_external_label_scoped_ids(&self) -> bool {
        // object ids are only needed to resolve players by id: with label-scoped ids and the ordering guarantee
        // that players exist, they are never consulted
        matches!(self.item_order, ItemOrder::AttributesEntitiesRelations) && self.label_scoped_ids_present
    }

    fn skip_recording_of_inline_attributes(&self) -> bool {
        // inline attribute ids are only needed to resolve ownerships by id: when ownerships carry the value
        // and the ordering guarantees the attribute exists, they are never consulted
        matches!(self.item_order, ItemOrder::AttributesEntitiesRelations)
            && self.owned_inlined_attributes_referenced_by_value
    }

    fn skip_predecessor_phase_existence_checks(&self) -> bool {
        matches!(self.item_order, ItemOrder::AttributesEntitiesRelations)
    }

    fn commit_retries(&self, phase: ImportPhase) -> usize {
        match (self.item_order, phase) {
            (ItemOrder::AttributesEntitiesRelations, ImportPhase::Entities | ImportPhase::Relations) => 0,
            _ => 3,
        }
    }

    fn use_bulk_load(&self, phase: ImportPhase) -> bool {
        matches!(self.item_order, ItemOrder::AttributesEntitiesRelations)
            && matches!(
                phase,
                ImportPhase::Attributes | ImportPhase::Entities | ImportPhase::Relations | ImportPhase::Deferred
            )
    }
}

impl<Source: DecodableItem> DatabaseImporter<Source> {
    const DRAIN_CHUNK_SIZE: usize = 10_000;
    const PROGRESS_LOG_INTERVAL: Duration = Duration::from_secs(5 * 60);

    pub fn start(
        importing_database: Arc<dyn ImportingDatabaseHandle>,
        importer_configuration: ImporterConfiguration,
        task_spawner: &TokioTaskSpawner,
    ) -> DatabaseImporterHandle<Source> {
        let (sender, receiver) = mpsc::channel(importer_configuration.buffer_size);
        let error_state = ErrorState::default();
        let database_name = importing_database.database_name().to_owned();
        let data_info = Arc::new(DataInfo::new(&importer_configuration.scratch_directory, &database_name));
        let activity = Arc::new(Mutex::new(ImportActivity::default()));
        let progress_logger = Self::start_progress_logger(database_name.clone(), data_info.clone(), activity.clone());
        let importer = Self {
            importing_database: Some(importing_database),
            database_name,
            configuration: importer_configuration,
            schema_info: SchemaInfo::new(),
            data_info,
            error_state: error_state.clone(),
            schema_imported: false,
            phase: None,
            bulk_loading_configured: false,
            bulk_load_compaction: None,
            activity,
            _progress_logger: progress_logger,
        };
        let join_handle = task_spawner.spawn_blocking(move || importer.listen(receiver));
        DatabaseImporterHandle { message_sender: Some(sender), error_state, join_handle: Some(join_handle) }
    }

    fn listen(mut self, mut receiver: mpsc::Receiver<ImportMessage<Source>>) -> ImportResult {
        loop {
            self.check_stopped()?;
            match receiver.blocking_recv() {
                None => return Err(self.error_state.error().unwrap_or(DatabaseImportError::Interrupted {})),
                Some(ImportMessage::Schema(_)) if self.schema_imported => {
                    return Err(DatabaseImportError::SchemaAlreadyImported {});
                }
                Some(ImportMessage::Schema(schema)) => {
                    self.run_stage("defining the schema", |importer| importer.import_schema(schema))?;
                    self.schema_imported = true;
                }
                Some(ImportMessage::Items(_)) if !self.schema_imported => {
                    return Err(DatabaseImportError::ItemBeforeSchema {});
                }
                Some(ImportMessage::Items(items)) => {
                    for item in items {
                        self.check_stopped()?;
                        self.route(item)?;
                    }
                }
                Some(ImportMessage::Finalize) => {
                    self.finish_phase()?;
                    let total_item_count = self.total_item_count();
                    return self.finalize().map(|()| total_item_count);
                }
            }
        }
    }

    fn check_stopped(&self) -> Result<(), DatabaseImportError> {
        match self.error_state.error() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn route(&mut self, item: Source) -> Result<(), DatabaseImportError> {
        match item.kind() {
            ItemKind::Header | ItemKind::Checksums => {
                let decoded = item
                    .decode(&mut LabelCache::default())
                    .map_err(|typedb_source| DatabaseImportError::ItemDecode { typedb_source })?;
                self.apply(decoded)
            }
            ItemKind::Entity | ItemKind::Relation | ItemKind::Attribute => {
                if self.data_info.has_expected_checksums() {
                    return Err(DatabaseImportError::ItemAfterChecksums {});
                }
                self.import_concept(PhaseItem::Encoded(item))
            }
        }
    }

    fn apply(&mut self, item: MigrationItem) -> Result<(), DatabaseImportError> {
        match item {
            MigrationItem::Checksums(checksums) => self.data_info.record_expected_checksums(checksums),
            _ if self.data_info.has_expected_checksums() => Err(DatabaseImportError::ItemAfterChecksums {}),
            MigrationItem::Header { typedb_version, original_database, guarantees } => {
                if self.phase.is_some() {
                    return Err(DatabaseImportError::HeaderAfterItems {});
                }
                self.configuration = self.configuration.clone().with_guarantees(guarantees);
                event!(
                    Level::INFO,
                    "Importing '{original_database}' from TypeDB {typedb_version} to '{}' with {:?}, using {} workers.",
                    self.database_name,
                    self.configuration.as_guarantees(),
                    self.configuration.worker_count()
                );
                Ok(())
            }
            MigrationItem::Entity(entity) => self.import_concept(PhaseItem::Decoded(ImportConcept::Entity(entity))),
            MigrationItem::Relation(relation) => {
                self.import_concept(PhaseItem::Decoded(ImportConcept::Relation(relation)))
            }
            MigrationItem::Attribute(attribute) => {
                self.import_concept(PhaseItem::Decoded(ImportConcept::Attribute(attribute)))
            }
        }
    }

    fn import_concept(&mut self, item: PhaseItem<Source>) -> Result<(), DatabaseImportError> {
        let phase = item.phase(self.configuration.item_order);
        match self.phase.as_ref().map(|current| current.phase) {
            None => {
                self.run_stage("relaxing the schema for the import", Self::relax_schema)?;
                self.start_phase(phase)?;
            }
            Some(current_phase) if current_phase != phase => {
                current_phase.validate_transition(phase, self.configuration.item_order)?;
                self.finish_phase()?;
                self.start_phase(phase)?;
            }
            Some(_) => (),
        }
        self.phase.as_mut().expect("a phase runs while importing").import_item(item)
    }

    fn start_phase(&mut self, phase: ImportPhase) -> Result<(), DatabaseImportError> {
        if self.configuration.use_bulk_load(phase) && !self.bulk_loading_configured {
            self.run_stage("configuring the storage to load data in bulk", Self::enable_bulk_loading)?;
        }
        event!(
            Level::INFO,
            "Import to '{}': starting the {phase} phase after {} items.",
            self.database_name,
            self.total_item_count()
        );
        self.phase = Some(DatabaseImporterPhase::start(self, phase)?);
        self.update_activity(|activity| activity.phase = Some(phase));
        Ok(())
    }

    fn finish_phase(&mut self) -> Result<(), DatabaseImportError> {
        let Some(phase) = self.phase.take() else { return Ok(()) };
        let (import_phase, started) = (phase.phase, phase.started);
        let finished = phase.finish();
        self.update_activity(|activity| activity.phase = None);
        finished?;
        event!(
            Level::INFO,
            "Import to '{}': finished the {import_phase} phase in {}s, with {} items imported so far.",
            self.database_name,
            started.elapsed().as_secs(),
            self.total_item_count()
        );
        Ok(())
    }

    fn start_progress_logger(
        database_name: String,
        data_info: Arc<DataInfo>,
        activity: Arc<Mutex<ImportActivity>>,
    ) -> IntervalRunner {
        let mut logged_at = Instant::now();
        let mut logged_item_count = 0;
        let log_progress = move || {
            let elapsed = logged_at.elapsed();
            let item_count = data_info.total_item_count.load(core::sync::atomic::Ordering::Relaxed);
            let rate = item_count.saturating_sub(logged_item_count) as f64 / elapsed.as_secs_f64();
            let activity = activity.lock().unwrap_or_else(PoisonError::into_inner).to_string();
            event!(
                Level::INFO,
                "Import to '{}': {item_count} items imported, {rate:.0} items/s over the last {}s, {activity}.",
                database_name,
                elapsed.as_secs()
            );
            logged_at = Instant::now();
            logged_item_count = item_count;
        };
        IntervalRunner::new_with_initial_delay(log_progress, Self::PROGRESS_LOG_INTERVAL, Self::PROGRESS_LOG_INTERVAL)
    }

    fn update_activity(&self, update: impl FnOnce(&mut ImportActivity)) {
        update(&mut self.activity.lock().unwrap_or_else(PoisonError::into_inner));
    }

    fn run_stage(
        &mut self,
        stage: &'static str,
        run: impl FnOnce(&mut Self) -> Result<(), DatabaseImportError>,
    ) -> Result<(), DatabaseImportError> {
        self.check_stopped()?;
        event!(Level::INFO, "Import to '{}': {stage}...", self.database_name);
        let started = Instant::now();
        self.update_activity(|activity| activity.stage = Some(stage));
        let ran = run(self);
        self.update_activity(|activity| activity.stage = None);
        ran?;
        event!(
            Level::INFO,
            "Import to '{}': finished {stage} in {}s.",
            self.database_name,
            started.elapsed().as_secs()
        );
        Ok(())
    }

    fn import_schema(&mut self, schema: String) -> Result<(), DatabaseImportError> {
        if schema.trim().is_empty() {
            return Ok(());
        }
        self.submit_original_schema(schema)
    }

    fn finalize(&mut self) -> Result<(), DatabaseImportError> {
        self.run_stage("importing deferred ownerships", Self::import_deferred_ownerships)?;
        self.run_stage("importing deferred links", Self::import_deferred_links)?;
        if self.bulk_loading_configured {
            self.run_stage("starting the background compaction of the bulk loaded data", Self::finish_bulk_loading)?;
        }
        self.run_stage("verifying checksums", |importer| importer.validate_imported_data())?;
        self.run_stage("restoring the schema and validating the data against it", Self::restore_relaxed_schema)?;
        if let Some(compaction) = self.bulk_load_compaction.take() {
            self.run_stage("waiting for the background compaction", |_| {
                compaction.wait();
                Ok(())
            })?;
        }
        self.run_stage("finalising the database", Self::finalise_importing_database)
    }

    fn enable_bulk_loading(&mut self) -> Result<(), DatabaseImportError> {
        self.importing_database()?
            .enable_bulk_loading()
            .map_err(|typedb_source| DatabaseImportError::BulkLoadFailed { typedb_source })?;
        self.bulk_loading_configured = true;
        Ok(())
    }

    fn finish_bulk_loading(&mut self) -> Result<(), DatabaseImportError> {
        let compaction = self
            .importing_database()?
            .finish_bulk_loading()
            .map_err(|typedb_source| DatabaseImportError::BulkLoadFailed { typedb_source })?;
        self.bulk_load_compaction = Some(compaction);
        Ok(())
    }

    fn finalise_importing_database(&mut self) -> Result<(), DatabaseImportError> {
        let Some(importing_database) = self.importing_database.take() else {
            return Err(DatabaseImportError::DoubleFinalisation { name: self.database_name().to_string() });
        };

        match importing_database.try_unwrap() {
            Ok(importing_database) => importing_database
                .finalise()
                .map_err(|typedb_source| DatabaseImportError::FinalisationFailed { typedb_source }),
            Err(_) => Err(DatabaseImportError::ImportingDatabaseStillShared {}),
        }
    }

    fn import_deferred_ownerships(&mut self) -> Result<(), DatabaseImportError> {
        let records = self.data_info.take_deferred_ownerships();
        self.import_deferred(records, "ownerships", ImportConcept::DeferredOwnership)?;
        match self.data_info.unresolved_ownerships() {
            0 => Ok(()),
            count => Err(DatabaseImportError::IncompleteOwnershipsOnDone { count }),
        }
    }

    fn import_deferred_links(&mut self) -> Result<(), DatabaseImportError> {
        let records = self.data_info.take_deferred_links();
        self.import_deferred(records, "relations' links", ImportConcept::DeferredLinks)?;
        match self.data_info.unresolved_role_players() {
            0 => Ok(()),
            count => Err(DatabaseImportError::IncompleteRolesOnDone { count }),
        }
    }

    fn import_deferred<T>(
        &mut self,
        records: Option<SpilloverCache<T>>,
        deferred_name: &str,
        to_import_concept: impl Fn(T) -> ImportConcept,
    ) -> Result<(), DatabaseImportError>
    where
        T: Serialize + DeserializeOwned + Clone,
    {
        let Some(records) = records else { return Ok(()) };
        let mut written = 0u64;
        for chunk in records.into_chunks(Self::DRAIN_CHUNK_SIZE) {
            self.check_stopped()?;
            for (_key, deferred) in chunk.map_err(|source| DatabaseImportError::CacheError { source })? {
                self.import_concept(PhaseItem::Decoded(to_import_concept(deferred)))?;
                written += 1;
            }
        }
        self.finish_phase()?;
        if written > 0 {
            event!(
                Level::INFO,
                "Wrote {written} {deferred_name} deferred until their referenced instances were imported."
            );
        }
        Ok(())
    }

    fn database_name(&self) -> &str {
        &self.database_name
    }

    fn total_item_count(&self) -> u64 {
        self.data_info.total_item_count.load(core::sync::atomic::Ordering::Relaxed)
    }

    fn submit_original_schema(&self, schema: String) -> Result<(), DatabaseImportError> {
        let parsed = parse_query(schema.as_ref())
            .map_err(|typedb_source| DatabaseImportError::SchemaQueryParseFailed { typedb_source })?;
        match parsed.into_structure() {
            typeql::query::QueryStructure::Schema(schema_query) => match &schema_query {
                SchemaQuery::Define(_) => {
                    let transaction = self.open_schema_transaction()?;
                    let (transaction, query_result) = execute_schema_query(transaction, schema_query, schema);
                    query_result.map_err(|typedb_source| DatabaseImportError::SchemaQueryFailed { typedb_source })?;
                    self.commit_schema_transaction(transaction, |typedb_source| {
                        DatabaseImportError::ProvidedSchemaCommitFailed { typedb_source }
                    })
                }
                _ => Err(DatabaseImportError::InvalidSchemaDefineQuery {}),
            },
            _ => Err(DatabaseImportError::InvalidSchemaDefineQuery {}),
        }
    }

    fn relax_schema(&mut self) -> Result<(), DatabaseImportError> {
        let transaction = self.open_schema_transaction()?;
        let (transaction, ()) = with_transaction_parts!(
            TransactionSchema,
            transaction,
            |inner_snapshot, type_manager, thing_manager, _fm, _qm| {
                self.make_attribute_types_independent(&mut inner_snapshot, &type_manager, &thing_manager)?;
                self.check_stopped()?;
                self.make_relation_types_independent(&mut inner_snapshot, &type_manager)?;
                self.check_stopped()?;
                self.relax_capabilities_and_cardinalities(&mut inner_snapshot, &type_manager, &thing_manager)?;
            }
        );

        self.check_stopped()?;
        self.commit_schema_transaction(transaction, |typedb_source| {
            DatabaseImportError::PreparationSchemaCommitFailed { typedb_source }
        })
    }

    fn restore_relaxed_schema(&mut self) -> Result<(), DatabaseImportError> {
        let transaction = self.open_schema_transaction()?;
        let (transaction, ()) = with_transaction_parts!(
            TransactionSchema,
            transaction,
            |inner_snapshot, type_manager, thing_manager, _fm, _qm| {
                self.restore_independent_attribute_types(&mut inner_snapshot, &type_manager, &thing_manager)?;
                self.check_stopped()?;
                self.restore_independent_relation_types(&mut inner_snapshot, &type_manager)?;
                self.check_stopped()?;
                self.restore_capabilities_and_cardinalities(&mut inner_snapshot, &type_manager, &thing_manager)?;
            }
        );

        self.check_stopped()?;
        self.commit_schema_transaction(transaction, |typedb_source| {
            DatabaseImportError::FinalizationSchemaCommitFailed { typedb_source }
        })
    }

    // The @independent constraint is inherited by all subtypes, and a subtype cannot redeclare
    // an inherited constraint. To make every attribute type independent, the annotation is
    // declared on root types only, and existing subtype declarations are temporarily undeclared
    // so they do not become redundant
    fn make_attribute_types_independent(
        &mut self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
        thing_manager: &ThingManager,
    ) -> Result<(), DatabaseImportError> {
        let attribute_types = type_manager
            .get_attribute_types(snapshot)
            .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
        for attribute_type in attribute_types {
            let is_root = attribute_type
                .get_supertype(snapshot, type_manager)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                .is_none();
            let annotation = AttributeTypeAnnotation::Independent(AnnotationIndependent);
            let is_declared_independent = attribute_type
                .get_annotations_declared(snapshot, type_manager)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                .contains(&annotation);
            if is_root && !is_declared_independent {
                attribute_type
                    .set_annotation(snapshot, type_manager, thing_manager, annotation, StorageCounters::DISABLED)
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                self.schema_info.temporarily_independent_attribute_types.insert(attribute_type);
            } else if !is_root && is_declared_independent {
                attribute_type
                    .unset_annotation(snapshot, type_manager, AnnotationCategory::Independent)
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                self.schema_info.temporarily_non_independent_attribute_types.insert(attribute_type);
            }
        }
        Ok(())
    }

    fn make_relation_types_independent(
        &mut self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
    ) -> Result<(), DatabaseImportError> {
        let all_relation_types = type_manager
            .get_relation_types(snapshot)
            .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
        let relation_types = if self.configuration.item_order == ItemOrder::AttributesEntitiesRelations {
            // AER order: we only need to make relations that have any relation players independent
            let mut relation_types = Vec::new();
            for relation_type in all_relation_types {
                if Self::relation_has_relation_players(snapshot, type_manager, relation_type)? {
                    relation_types.push(relation_type);
                }
            }
            relation_types
        } else {
            // Unordered: must make all relations independent, as in the worst case all the links are missing when the relation is imported
            // so we must handle all relations as a Deferred relation - by which time we expect all object instances to exist
            all_relation_types
        };

        for relation_type in relation_types {
            type_manager
                .set_relation_type_independent(snapshot, relation_type)
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
            self.schema_info.temporarily_independent_relation_types.insert(relation_type);
        }
        Ok(())
    }

    fn relation_has_relation_players(
        snapshot: &impl ReadableSnapshot,
        type_manager: &TypeManager,
        relation_type: RelationType,
    ) -> Result<bool, DatabaseImportError> {
        let all_relates = relation_type
            .get_relates(snapshot, type_manager)
            .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
        for relates in all_relates.iter() {
            let player_types = relates
                .role()
                .get_player_types(snapshot, type_manager)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
            if player_types.keys().any(|player_type| matches!(player_type, ObjectType::Relation(_))) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn relax_capabilities_and_cardinalities(
        &mut self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
        thing_manager: &ThingManager,
    ) -> Result<(), DatabaseImportError> {
        let object_types = type_manager
            .get_object_types(snapshot)
            .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
        for object_type in object_types {
            self.relax_owns(snapshot, type_manager, thing_manager, object_type)?;
            self.relax_plays(snapshot, type_manager, thing_manager, object_type)?;
            match object_type {
                ObjectType::Entity(_) => {}
                ObjectType::Relation(relation_type) => {
                    self.relax_relates(snapshot, type_manager, thing_manager, relation_type)?;
                }
            }
        }
        Ok(())
    }

    fn relax_owns(
        &mut self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
        thing_manager: &ThingManager,
        object_type: ObjectType,
    ) -> Result<(), DatabaseImportError> {
        let schema_info = &mut self.schema_info;
        let all_owns = object_type
            .get_owns_declared(snapshot, type_manager)
            .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
        for owns in all_owns.iter() {
            // remove all specializing owns in any configuration
            if Self::is_specializing_owns(snapshot, type_manager, *owns)? {
                let ordering = owns
                    .get_ordering(snapshot, type_manager)
                    .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
                let annotations = owns
                    .get_annotations_declared(snapshot, type_manager)
                    .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
                // TODO: we fully remove specializations... do we need to?
                owns.owner()
                    .unset_owns(snapshot, type_manager, thing_manager, owns.attribute())
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                schema_info.temporarily_removed_specializing_owns.insert(*owns, (annotations.clone(), ordering));
                continue;
            }

            let declared_annotations = owns
                .get_annotations_declared(snapshot, type_manager)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;

            // replace key with only cardinality
            if declared_annotations.iter().any(|annotation| matches!(annotation, OwnsAnnotation::Key(_))) {
                // a key excludes a declared cardinality, so its own cardinality can take its place
                owns.unset_annotation(snapshot, type_manager, thing_manager, AnnotationCategory::Key)
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                let cardinality = match self.configuration.item_order {
                    ItemOrder::AttributesEntitiesRelations => AnnotationKey::CARDINALITY,
                    ItemOrder::Unspecified => Self::relaxed(AnnotationKey::CARDINALITY),
                };
                owns.set_annotation(snapshot, type_manager, thing_manager, OwnsAnnotation::Cardinality(cardinality))
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                schema_info.original_keys.insert(*owns);
                continue;
            }

            // uniqueness is validated once on restore instead of on every ownership
            if declared_annotations.iter().any(|annotation| matches!(annotation, OwnsAnnotation::Unique(_))) {
                owns.unset_annotation(snapshot, type_manager, thing_manager, AnnotationCategory::Unique)
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                schema_info.original_uniques.insert(*owns);
            }

            // handle cardinality
            if self.configuration.item_order == ItemOrder::AttributesEntitiesRelations {
                // attributes precede their owners, so every ownership is written together with its owner
                continue;
            }
            let original_cardinality = owns
                .get_cardinality(snapshot, type_manager)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
            if original_cardinality.start() == 0 {
                continue;
            }
            let declared_cardinality = declared_annotations.iter().find_map(|annotation| match annotation {
                OwnsAnnotation::Cardinality(cardinality) => Some(*cardinality),
                _ => None,
            });
            schema_info.original_cardinalities_owns.insert(*owns, declared_cardinality);
            owns.set_annotation(
                snapshot,
                type_manager,
                thing_manager,
                OwnsAnnotation::Cardinality(Self::relaxed(original_cardinality)),
            )
            .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }
        Ok(())
    }

    fn relax_plays(
        &mut self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
        thing_manager: &ThingManager,
        object_type: ObjectType,
    ) -> Result<(), DatabaseImportError> {
        let schema_info = &mut self.schema_info;
        let all_plays = object_type
            .get_plays_declared(snapshot, type_manager)
            .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
        for plays in all_plays.iter() {
            if Self::is_specializing_plays(snapshot, type_manager, *plays)? {
                let annotations = plays
                    .get_annotations_declared(snapshot, type_manager)
                    .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
                plays
                    .player()
                    .unset_plays(snapshot, type_manager, thing_manager, plays.role())
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                schema_info.temporarily_removed_specializing_plays.insert(*plays, annotations.clone());
                continue;
            }

            let original_cardinality = plays
                .get_cardinality(snapshot, type_manager)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
            if !original_cardinality.requires_validation() {
                continue;
            }
            match plays
                .get_annotations_declared(snapshot, type_manager)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                .iter()
                .find(|annotation| matches!(annotation, PlaysAnnotation::Cardinality(_)))
            {
                Some(PlaysAnnotation::Cardinality(cardinality)) => {
                    schema_info.original_cardinalities_plays.insert(*plays, Some(*cardinality));
                }
                Some(_) => unreachable!("Expected a cardinality annotation"),
                None => {
                    schema_info.original_cardinalities_plays.insert(*plays, None);
                }
            }
            plays
                .set_annotation(
                    snapshot,
                    type_manager,
                    thing_manager,
                    PlaysAnnotation::Cardinality(AnnotationCardinality::unchecked()),
                )
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }
        Ok(())
    }

    fn relax_relates(
        &mut self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
        thing_manager: &ThingManager,
        relation_type: RelationType,
    ) -> Result<(), DatabaseImportError> {
        let schema_info = &mut self.schema_info;
        let all_relates = relation_type
            .get_relates_explicit_declared(snapshot, type_manager)
            .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
        for relates in all_relates.iter() {
            let original_cardinality = relates
                .get_cardinality(snapshot, type_manager)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?;
            if original_cardinality.start() == 0 {
                continue;
            }
            match relates
                .get_annotations_declared(snapshot, type_manager)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                .iter()
                .find(|annotation| matches!(annotation, RelatesAnnotation::Cardinality(_)))
            {
                Some(RelatesAnnotation::Cardinality(cardinality)) => {
                    schema_info.original_cardinalities_relates.insert(*relates, Some(*cardinality));
                }
                Some(_) => unreachable!("Expected a cardinality annotation"),
                None => {
                    schema_info.original_cardinalities_relates.insert(*relates, None);
                }
            }
            relates
                .set_annotation(
                    snapshot,
                    type_manager,
                    thing_manager,
                    RelatesAnnotation::Cardinality(Self::relaxed(original_cardinality)),
                )
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }
        Ok(())
    }

    is_specializing_fn!(is_specializing_owns, Owns, get_owned_attribute_type_constraints_cardinality);

    is_specializing_fn!(is_specializing_plays, Plays, get_played_role_type_constraints_cardinality);

    fn restore_independent_attribute_types(
        &self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
        thing_manager: &ThingManager,
    ) -> Result<(), DatabaseImportError> {
        for attribute_type in &self.schema_info.temporarily_independent_attribute_types {
            attribute_type
                .unset_annotation(snapshot, type_manager, AnnotationCategory::Independent)
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }
        for attribute_type in &self.schema_info.temporarily_non_independent_attribute_types {
            let annotation = AttributeTypeAnnotation::Independent(AnnotationIndependent);
            attribute_type
                .set_annotation(snapshot, type_manager, thing_manager, annotation, StorageCounters::DISABLED)
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }
        Ok(())
    }

    fn restore_independent_relation_types(
        &self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
    ) -> Result<(), DatabaseImportError> {
        for relation_type in &self.schema_info.temporarily_independent_relation_types {
            type_manager
                .unset_relation_type_independent(snapshot, *relation_type)
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }
        Ok(())
    }

    fn relaxed(cardinality: AnnotationCardinality) -> AnnotationCardinality {
        AnnotationCardinality::new(0, cardinality.end())
    }

    fn restore_capabilities_and_cardinalities(
        &self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
        thing_manager: &ThingManager,
    ) -> Result<(), DatabaseImportError> {
        let schema_info = &self.schema_info;
        for (owns, (annotations, ordering)) in &schema_info.temporarily_removed_specializing_owns {
            owns.owner()
                .set_owns(snapshot, type_manager, thing_manager, owns.attribute(), *ordering, StorageCounters::DISABLED)
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
            for annotation in annotations {
                owns.set_annotation(snapshot, type_manager, thing_manager, annotation.clone())
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
            }
        }

        for (plays, annotations) in &schema_info.temporarily_removed_specializing_plays {
            plays
                .player()
                .set_plays(snapshot, type_manager, thing_manager, plays.role(), StorageCounters::DISABLED)
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
            for annotation in annotations {
                plays
                    .set_annotation(snapshot, type_manager, thing_manager, annotation.clone())
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
            }
        }

        for (owns, annotation) in &schema_info.original_cardinalities_owns {
            match annotation {
                Some(cardinality) => owns.set_annotation(
                    snapshot,
                    type_manager,
                    thing_manager,
                    OwnsAnnotation::Cardinality(cardinality.clone()),
                ),
                None => owns.unset_annotation(snapshot, type_manager, thing_manager, AnnotationCategory::Cardinality),
            }
            .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }

        for owns in &schema_info.original_keys {
            owns.unset_annotation(snapshot, type_manager, thing_manager, AnnotationCategory::Cardinality)
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
            owns.set_annotation(snapshot, type_manager, thing_manager, OwnsAnnotation::Key(AnnotationKey))
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }

        for owns in &schema_info.original_uniques {
            owns.set_annotation(snapshot, type_manager, thing_manager, OwnsAnnotation::Unique(AnnotationUnique))
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }

        for (plays, annotation) in &schema_info.original_cardinalities_plays {
            match annotation {
                Some(cardinality) => plays.set_annotation(
                    snapshot,
                    type_manager,
                    thing_manager,
                    PlaysAnnotation::Cardinality(cardinality.clone()),
                ),
                None => plays.unset_annotation(snapshot, type_manager, thing_manager, AnnotationCategory::Cardinality),
            }
            .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }

        for (relates, annotation) in &schema_info.original_cardinalities_relates {
            match annotation {
                Some(cardinality) => relates.set_annotation(
                    snapshot,
                    type_manager,
                    thing_manager,
                    RelatesAnnotation::Cardinality(cardinality.clone()),
                ),
                None => {
                    relates.unset_annotation(snapshot, type_manager, thing_manager, AnnotationCategory::Cardinality)
                }
            }
            .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
        }

        Ok(())
    }

    fn validate_imported_data(&self) -> Result<(), DatabaseImportError> {
        self.data_info.verify_checksums()
    }

    fn open_schema_transaction(&self) -> Result<TransactionSchema<WALClient>, DatabaseImportError> {
        self.importing_database()?
            .open_schema()
            .map_err(|typedb_source| DatabaseImportError::TransactionFailed { typedb_source })
    }

    fn commit_schema_transaction(
        &self,
        transaction: TransactionSchema<WALClient>,
        map_err: impl Fn(MigrationOperationError) -> DatabaseImportError,
    ) -> Result<(), DatabaseImportError> {
        let (_, finalise_result) = transaction.finalise();
        let intent = finalise_result.map_err(|source| map_err(Arc::new(source)))?;
        self.importing_database()?.commit_schema(intent).map_err(map_err)
    }

    fn importing_database(&self) -> Result<&dyn ImportingDatabaseHandle, DatabaseImportError> {
        self.importing_database.as_deref().ok_or(DatabaseImportError::AccessAfterFinalisation {})
    }
}

fn decode_object_vertex(iid: &[u8]) -> Result<ObjectVertex, DatabaseImportError> {
    ObjectVertex::try_decode(iid).ok_or_else(|| DatabaseImportError::ConceptRead {
        typedb_source: Box::new(ConceptReadError::IidRepresentsWrongInstanceKind {}),
    })
}

enum PhaseItem<Source: DecodableItem> {
    Encoded(Source),
    Decoded(ImportConcept),
}

impl<Source: DecodableItem> PhaseItem<Source> {
    fn phase(&self, item_order: ItemOrder) -> ImportPhase {
        let thing_kind = match self {
            Self::Encoded(item) => match item.kind() {
                ItemKind::Entity => ThingKind::Entity,
                ItemKind::Relation => ThingKind::Relation,
                ItemKind::Attribute => ThingKind::Attribute,
                ItemKind::Header | ItemKind::Checksums => unreachable!("headers and checksums are applied on routing"),
            },
            Self::Decoded(concept) => return concept.phase(item_order),
        };
        ImportPhase::phase_for(thing_kind, item_order)
    }

    fn estimated_write_bytes(&self) -> usize {
        match self {
            Self::Encoded(item) => item.estimated_write_bytes(),
            Self::Decoded(concept) => concept.estimated_write_bytes(),
        }
    }
}

#[derive(Debug, Eq, PartialEq, Copy, Clone)]
pub enum ImportPhase {
    AllUnordered,
    Attributes,
    Entities,
    Relations,
    Deferred,
}

impl ImportPhase {
    fn concept_persistence_guarantees(
        &self,
        configuration: &ImporterConfiguration,
    ) -> Option<Box<dyn ConceptPersistenceGuarantees>> {
        match configuration.item_order {
            ItemOrder::Unspecified => None,
            ItemOrder::AttributesEntitiesRelations => {
                Some(Box::new(AttributesEntitiesRelationsConceptPersistenceGuarantees {
                    phase: *self,
                    attributes_unique: configuration.attributes_unique,
                }))
            }
        }
    }

    fn phase_for(thing_kind: ThingKind, item_order: ItemOrder) -> Self {
        match item_order {
            ItemOrder::Unspecified => Self::AllUnordered,
            ItemOrder::AttributesEntitiesRelations => match thing_kind {
                ThingKind::Entity => Self::Entities,
                ThingKind::Relation => Self::Relations,
                ThingKind::Attribute => Self::Attributes,
            },
        }
    }

    fn validate_transition(&self, next_phase: Self, item_order: ItemOrder) -> Result<(), DatabaseImportError> {
        match item_order {
            ItemOrder::Unspecified => match (self, next_phase) {
                (Self::AllUnordered, Self::AllUnordered | Self::Deferred) => Ok(()),
                (_, _) => Err(DatabaseImportError::UnexpectedPhase { order: item_order, phase: next_phase }),
            },
            ItemOrder::AttributesEntitiesRelations => match (self, next_phase) {
                (Self::Attributes, Self::Attributes | Self::Entities | Self::Relations | Self::Deferred) => Ok(()),
                (Self::Attributes, _) => {
                    Err(DatabaseImportError::ItemOrderViolation { order: item_order, current_phase: *self, next_phase })
                }

                (Self::Entities, Self::Entities | Self::Relations | Self::Deferred) => Ok(()),
                (Self::Entities, _) => {
                    Err(DatabaseImportError::ItemOrderViolation { order: item_order, current_phase: *self, next_phase })
                }

                (Self::Relations, Self::Relations | Self::Deferred) => Ok(()),
                (Self::Relations, _) => {
                    Err(DatabaseImportError::ItemOrderViolation { order: item_order, current_phase: *self, next_phase })
                }

                (Self::Deferred, Self::Deferred) => Ok(()),
                (Self::Deferred, _) => {
                    Err(DatabaseImportError::ItemOrderViolation { order: item_order, current_phase: *self, next_phase })
                }

                (Self::AllUnordered, _) => {
                    Err(DatabaseImportError::UnexpectedPhase { order: item_order, phase: next_phase })
                }
            },
        }
    }

    fn is_ahead_of_phase_for(&self, thing_kind: ThingKind, item_order: ItemOrder) -> bool {
        let thing_phase = Self::phase_for(thing_kind, item_order);
        match item_order {
            ItemOrder::Unspecified => false,
            ItemOrder::AttributesEntitiesRelations => match (self, thing_phase) {
                (Self::Attributes, _) => false,

                (Self::Entities, Self::Attributes) => true,
                (Self::Entities, _) => false,

                (Self::Relations, Self::Entities | Self::Attributes) => true,
                (Self::Relations, _) => false,

                (Self::Deferred, Self::Entities | Self::Attributes | Self::Relations) => true,
                (Self::Deferred, _) => false,

                (Self::AllUnordered, _) => false,
            },
        }
    }
}

impl Display for ImportPhase {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[derive(Debug, Default)]
struct ImportActivity {
    stage: Option<&'static str>,
    phase: Option<ImportPhase>,
}

impl Display for ImportActivity {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match (self.stage, self.phase) {
            (Some(stage), Some(phase)) => write!(f, "{stage}, in the {phase} phase"),
            (Some(stage), None) => write!(f, "{stage}"),
            (None, Some(phase)) => write!(f, "in the {phase} phase"),
            (None, None) => write!(f, "waiting for items"),
        }
    }
}

struct DatabaseImporterPhase<Source: DecodableItem> {
    phase: ImportPhase,
    started: Instant,
    sender: Option<SyncSender<Vec<PhaseItem<Source>>>>,
    batch_builder: Vec<PhaseItem<Source>>,
    batch_write_bytes: usize,
    workers: Vec<thread::JoinHandle<()>>,
    error_state: ErrorState,
}

#[derive(Default, Clone)]
struct ErrorState {
    state: Arc<OnceLock<DatabaseImportError>>,
}

impl ErrorState {
    fn stop_with_error(&self, error: DatabaseImportError) {
        let _ = self.state.set(error);
    }

    fn is_errored(&self) -> bool {
        self.state.get().is_some()
    }

    fn error(&self) -> Option<DatabaseImportError> {
        self.state.get().cloned()
    }
}

impl<Source: DecodableItem> DatabaseImporterPhase<Source> {
    const QUEUE_SIZE_MULTIPLIER: usize = 4;
    const BATCH_SIZE: usize = 1_000;
    const MAX_BATCH_WRITE_BYTES: usize = ImporterConfiguration::MAX_WRITE_BYTES_PER_COMMIT;

    fn start(importer: &DatabaseImporter<Source>, import_phase: ImportPhase) -> Result<Self, DatabaseImportError> {
        let (sender, receiver) = sync_channel(importer.configuration.worker_count() * Self::QUEUE_SIZE_MULTIPLIER);
        let receiver = Arc::new(Mutex::new(receiver));
        let mut phase = Self {
            phase: import_phase,
            started: Instant::now(),
            sender: Some(sender),
            batch_builder: Vec::with_capacity(Self::BATCH_SIZE),
            batch_write_bytes: 0,
            workers: Vec::with_capacity(importer.configuration.worker_count()),
            error_state: importer.error_state.clone(),
        };
        for index in 0..importer.configuration.worker_count() {
            let name = format!("importer-{}-{index}", importer.database_name);
            let worker =
                ImportWorker::start(importer, import_phase, receiver.clone(), phase.error_state.clone(), name)?;
            phase.workers.push(worker);
        }
        Ok(phase)
    }

    fn import_item(&mut self, item: PhaseItem<Source>) -> Result<(), DatabaseImportError> {
        self.batch_write_bytes += item.estimated_write_bytes();
        self.batch_builder.push(item);
        if self.batch_builder.len() >= Self::BATCH_SIZE || self.batch_write_bytes >= Self::MAX_BATCH_WRITE_BYTES {
            self.send_batch()?;
        }
        Ok(())
    }

    fn send_batch(&mut self) -> Result<(), DatabaseImportError> {
        if self.batch_builder.is_empty() {
            return Ok(());
        }
        let batch = std::mem::replace(&mut self.batch_builder, Vec::with_capacity(Self::BATCH_SIZE));
        self.batch_write_bytes = 0;
        let sent =
            !self.error_state.is_errored() && self.sender.as_ref().is_some_and(|sender| sender.send(batch).is_ok());
        if sent {
            Ok(())
        } else {
            // the workers have stopped: join them to learn why
            self.join();
            Err(self.error_state.error().unwrap_or(DatabaseImportError::ImporterStopped {}))
        }
    }

    fn finish(mut self) -> Result<(), DatabaseImportError> {
        let sent = self.send_batch();
        self.join();
        self.error_state.error().map_or(Ok(()), Err).and(sent)
    }

    fn join(&mut self) {
        self.sender = None; // drop to drain queue
        for worker in self.workers.drain(..) {
            if let Err(payload) = worker.join() {
                let message = payload
                    .downcast_ref::<&str>()
                    .map(|message| message.to_string())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "unknown reason".to_string());
                self.error_state.stop_with_error(DatabaseImportError::WorkerPanicked { message });
            }
        }
    }

    fn interrupt(&self) {
        self.error_state.stop_with_error(DatabaseImportError::WorkerInterrupted {})
    }
}

impl<Source: DecodableItem> Drop for DatabaseImporterPhase<Source> {
    fn drop(&mut self) {
        if !self.workers.is_empty() {
            self.interrupt();
            self.join();
        }
    }
}

struct ImportWorker {
    importing_database: Arc<dyn ImportingDatabaseHandle>,
    configuration: ImporterConfiguration,
    phase: ImportPhase,
    data_info: Arc<DataInfo>,
    data_transaction: Option<TransactionWrite<WALClient>>,
    transaction_items: Vec<ImportConcept>,
    transaction_write_bytes: usize,
    transaction_data_info: TransactionDataInfo,
    labels: LabelCache,
}

impl ImportWorker {
    fn start<Source: DecodableItem>(
        importer: &DatabaseImporter<Source>,
        phase: ImportPhase,
        receiver: Arc<Mutex<Receiver<Vec<PhaseItem<Source>>>>>,
        error_state: ErrorState,
        name: String,
    ) -> Result<thread::JoinHandle<()>, DatabaseImportError> {
        let worker = Self {
            importing_database: importer
                .importing_database
                .clone()
                .ok_or(DatabaseImportError::AccessAfterFinalisation {})?,
            phase,
            configuration: importer.configuration.clone(),
            data_info: importer.data_info.clone(),
            data_transaction: None,
            transaction_items: Vec::new(),
            transaction_write_bytes: 0,
            transaction_data_info: TransactionDataInfo::default(),
            labels: LabelCache::default(),
        };

        let spawned = thread::Builder::new().name(name).spawn(move || worker.run(receiver, error_state));

        match spawned {
            Ok(handle) => Ok(handle),
            Err(err) => {
                event!(Level::ERROR, "Failed to start an import worker thread: {err}");
                Err(DatabaseImportError::ImporterStopped {})
            }
        }
    }

    fn run<Source: DecodableItem>(
        mut self,
        receiver: Arc<Mutex<Receiver<Vec<PhaseItem<Source>>>>>,
        error_state: ErrorState,
    ) {
        if let Err(error) = self.import_batches(&receiver, &error_state) {
            error_state.stop_with_error(error);
        }
    }

    fn import_batches<Source: DecodableItem>(
        &mut self,
        receiver: &Mutex<Receiver<Vec<PhaseItem<Source>>>>,
        error_state: &ErrorState,
    ) -> Result<(), DatabaseImportError> {
        loop {
            let received = receiver.lock().unwrap().recv();
            let Ok(batch) = received else { break };
            for item in batch {
                if error_state.is_errored() {
                    return Ok(());
                }
                let concept = self.decode(item)?;
                self.write_and_may_commit(concept)?;
            }
        }
        if error_state.is_errored() {
            return Ok(());
        }
        self.commit_with_retry()
    }

    fn decode<Source: DecodableItem>(&mut self, item: PhaseItem<Source>) -> Result<ImportConcept, DatabaseImportError> {
        let item = match item {
            PhaseItem::Encoded(item) => item,
            PhaseItem::Decoded(concept) => return Ok(concept),
        };
        let kind = item.kind();
        let decoded =
            item.decode(&mut self.labels).map_err(|typedb_source| DatabaseImportError::ItemDecode { typedb_source })?;
        match (kind, decoded) {
            (ItemKind::Entity, MigrationItem::Entity(entity)) => Ok(ImportConcept::Entity(entity)),
            (ItemKind::Relation, MigrationItem::Relation(relation)) => Ok(ImportConcept::Relation(relation)),
            (ItemKind::Attribute, MigrationItem::Attribute(attribute)) => Ok(ImportConcept::Attribute(attribute)),
            _ => Err(DatabaseImportError::ItemKindMismatch {}),
        }
    }

    fn write_and_may_commit(&mut self, concept: ImportConcept) -> Result<(), DatabaseImportError> {
        self.transaction_write_bytes += concept.estimated_write_bytes();
        // the items are only kept to reapply them when a commit is retried
        if self.configuration.commit_retries(self.phase) > 0 {
            self.transaction_items.push(concept.clone());
        }
        self.write_item(concept)?;
        if self.reached_commit_limit() { self.commit_with_retry() } else { Ok(()) }
    }

    fn write_item(&mut self, concept: ImportConcept) -> Result<(), DatabaseImportError> {
        self.transaction_data_info.item_count += 1;
        match concept {
            ImportConcept::Entity(EntityItem { globally_unique_id, label, label_scoped_id, attributes }) => {
                self.import_entity(globally_unique_id, label, label_scoped_id, attributes)
            }
            ImportConcept::Relation(RelationItem { globally_unique_id, label, label_scoped_id, attributes, roles }) => {
                self.import_relation(globally_unique_id, label, label_scoped_id, attributes, roles)
            }
            ImportConcept::Attribute(AttributeItem { globally_unique_id, label, value }) => {
                self.import_attribute(globally_unique_id, label, value)
            }
            ImportConcept::DeferredOwnership(deferred) => self.import_deferred_ownership(deferred),
            ImportConcept::DeferredLinks(deferred) => self.import_deferred_links(deferred),
        }
    }

    fn import_attribute(
        &mut self,
        globally_unique_id: String,
        label: Arc<Label>,
        value: Value<'static>,
    ) -> Result<(), DatabaseImportError> {
        for_item_in_write_transaction!(self, |snapshot, type_manager, thing_manager| {
            let attribute_type = type_manager
                .get_attribute_type(&snapshot, &label)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                .ok_or_else(|| DatabaseImportError::UnknownAttributeType { label: (*label).clone() })?;

            debug_assert!(attribute_type.is_independent(&snapshot, &type_manager).unwrap());
            let attribute = thing_manager
                .create_attribute(&mut snapshot, attribute_type, value.as_reference())
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;

            self.transaction_data_info.counts.attribute_count += 1;
            if !(self.configuration.skip_recording_of_inline_attributes()
                && attribute.vertex().attribute_id().is_inline())
            {
                self.transaction_data_info.attributes.insert(globally_unique_id, attribute);
            }

            Ok(())
        })
    }

    fn import_entity(
        &mut self,
        globally_unique_id: String,
        label: Arc<Label>,
        label_scoped_id: Option<u64>,
        owned_attributes: Vec<OwnedAttribute>,
    ) -> Result<(), DatabaseImportError> {
        for_item_in_write_transaction!(self, |snapshot, type_manager, thing_manager| {
            let entity_type = type_manager
                .get_entity_type(&snapshot, &label)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                .ok_or_else(|| DatabaseImportError::UnknownEntityType { label: (*label).clone() })?;

            let entity = if self.configuration.use_external_label_scoped_ids() {
                let scoped_id = label_scoped_id
                    .ok_or_else(|| DatabaseImportError::LabelScopedIdMissing { id: globally_unique_id })?;
                thing_manager
                    .unsafe_create_entity_with_id(&mut snapshot, entity_type, ObjectID::new(scoped_id))
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?
            } else {
                let entity = thing_manager
                    .create_entity(&mut snapshot, entity_type)
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                self.transaction_data_info.objects.insert(globally_unique_id, entity.into_object());
                entity
            };
            self.transaction_data_info.counts.entity_count += 1;

            self.process_owned_attributes(&mut snapshot, &thing_manager, entity.into_object(), owned_attributes)?;
            Ok(())
        })
    }

    fn import_relation(
        &mut self,
        globally_unique_id: String,
        label: Arc<Label>,
        label_scoped_id: Option<u64>,
        owned_attributes: Vec<OwnedAttribute>,
        roles: Vec<Role>,
    ) -> Result<(), DatabaseImportError> {
        if roles.iter().all(|role| role.players.is_empty()) {
            return Err(DatabaseImportError::RelationWithoutRolePlayers { id: globally_unique_id });
        }
        for_item_in_write_transaction!(self, |snapshot, type_manager, thing_manager| {
            let relation_type = type_manager
                .get_relation_type(&snapshot, &label)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                .ok_or_else(|| DatabaseImportError::UnknownRelationType { label: (*label).clone() })?;

            let relation = if self.configuration.use_external_label_scoped_ids() {
                let scoped_id = label_scoped_id
                    .ok_or_else(|| DatabaseImportError::LabelScopedIdMissing { id: globally_unique_id })?;
                thing_manager
                    .unsafe_create_relation_with_id(&mut snapshot, relation_type, ObjectID::new(scoped_id))
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?
            } else {
                let relation = thing_manager
                    .create_relation(&mut snapshot, relation_type)
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                self.transaction_data_info.objects.insert(globally_unique_id, relation.into_object());
                relation
            };
            self.transaction_data_info.counts.relation_count += 1;
            self.process_owned_attributes(&mut snapshot, &thing_manager, relation.into_object(), owned_attributes)?;
            self.process_links(&mut snapshot, &type_manager, &thing_manager, relation, roles)?;
            Ok(())
        })
    }

    fn process_owned_attributes(
        &mut self,
        snapshot: &mut impl WritableSnapshot,
        thing_manager: &ThingManager,
        object: Object,
        owned_attributes: Vec<OwnedAttribute>,
    ) -> Result<(), DatabaseImportError> {
        for OwnedAttribute { globally_unique_id, attribute_by_value } in owned_attributes {
            // lookup-free path: the attribute's inline id is derived from its value, and the ordering guarantees it exists
            let (value, attribute) = if let Some(AttributeReferencedByValue { label, value }) = attribute_by_value {
                if AttributeID::is_inlineable(value.as_reference())
                    && self.configuration.skip_predecessor_phase_existence_checks()
                {
                    let attribute_type = thing_manager
                        .type_manager()
                        .get_attribute_type(snapshot, &label)
                        .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                        .ok_or_else(|| DatabaseImportError::UnknownAttributeType { label: (*label).clone() })?;

                    let expected_value_type = attribute_type
                        .get_value_type_without_source(snapshot, thing_manager.type_manager())
                        .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                        .ok_or_else(|| DatabaseImportError::MissingValueType { label: (*label).clone() })?;
                    let value_value_type = value.value_type();
                    if value_value_type != expected_value_type {
                        return Err(DatabaseImportError::ValueTypeMismatch {
                            label: (*label).clone(),
                            expected_value_type,
                            actual_value: value.into_owned(),
                            actual_value_type: value_value_type,
                        });
                    }

                    // directly construct Attribute
                    let type_id = attribute_type.vertex().type_id_();
                    let attribute_id = AttributeID::build_inline(value.as_reference());
                    let attribute = Attribute::new(AttributeVertex::new(type_id, attribute_id));

                    // pre-cache the value so validations in set_owns can access it without going to disk
                    let value = Arc::new(value);
                    attribute
                        .cache_value(snapshot, thing_manager, value.clone(), StorageCounters::DISABLED)
                        .map_err(|err| DatabaseImportError::ConceptRead { typedb_source: Box::new(err) })?;
                    (Some(value), Some(attribute))
                } else {
                    (Some(Arc::new(value)), None)
                }
            } else {
                (None, None)
            };

            let attribute = match attribute {
                None => {
                    // unoptimized path: map attribute
                    match self.lookup_attribute(snapshot, thing_manager, &globally_unique_id)? {
                        Some(attribute) => {
                            // if we have it, pre-cache the value so validations in set_owns can access it without going to disk
                            if let Some(value) = value {
                                attribute
                                    .cache_value(snapshot, thing_manager, value, StorageCounters::DISABLED)
                                    .map_err(|err| DatabaseImportError::ConceptRead { typedb_source: Box::new(err) })?;
                            }
                            attribute
                        }
                        None => {
                            if self.configuration.skip_recording_of_inline_attributes() {
                                return Err(DatabaseImportError::UnknownOwnedAttribute { id: globally_unique_id });
                            }
                            self.transaction_data_info.deferred_ownerships.push(DeferredOwnership {
                                attribute_original_id: globally_unique_id,
                                owner_iid: object.iid().into_array(),
                            });
                            continue;
                        }
                    }
                }
                Some(attribute) => attribute,
            };
            object
                .set_has_unordered(snapshot, thing_manager, &attribute, StorageCounters::DISABLED)
                .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
            self.transaction_data_info.counts.ownership_count += 1;
        }
        Ok(())
    }

    fn process_links(
        &mut self,
        snapshot: &mut impl WritableSnapshot,
        type_manager: &TypeManager,
        thing_manager: &ThingManager,
        relation: Relation,
        links: Vec<Role>,
    ) -> Result<(), DatabaseImportError> {
        let mut resolved_links = Vec::new();
        let mut defer_links = false;
        for Role { label, players } in links {
            let role_type = type_manager
                .get_role_type(snapshot, &label)
                .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
                .ok_or_else(|| DatabaseImportError::UnknownRoleType { label: (*label).clone() })?;
            for player in players {
                let resolved = if self.configuration.use_external_label_scoped_ids() {
                    Self::resolve_player_by_label_scoped_id(snapshot, type_manager, player)?
                } else {
                    self.resolve_player_by_original_id(player)?
                };
                defer_links |= !matches!(resolved, ResolvedPlayer::Player(Object::Entity(_)));
                resolved_links.push((role_type, resolved));
            }
        }

        if defer_links {
            let links = resolved_links
                .into_iter()
                .map(|(role_type, resolved)| DeferredLink {
                    role_type_id: role_type.vertex().type_id_().as_u16(),
                    player: match resolved {
                        ResolvedPlayer::Player(object) => {
                            DeferredPlayer::ByImportedObjectIid(object.iid().into_array())
                        }
                        ResolvedPlayer::Missing(id) => DeferredPlayer::ByOriginalObjectId(id),
                    },
                })
                .collect();
            self.transaction_data_info
                .deferred_links
                .push(DeferredLinks { relation_iid: relation.iid().into_array(), links });
            Ok(())
        } else {
            for (role_type, resolved) in resolved_links {
                let player = match resolved {
                    ResolvedPlayer::Player(object) => object,
                    ResolvedPlayer::Missing(_) => unreachable!("Non-deferred links must be fully resolved to a player"),
                };
                relation
                    .add_player(snapshot, thing_manager, role_type, player, StorageCounters::DISABLED)
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                self.transaction_data_info.counts.role_count += 1;
            }
            Ok(())
        }
    }

    fn resolve_player_by_original_id(&self, player: Player) -> Result<ResolvedPlayer, DatabaseImportError> {
        let Player { globally_unique_id, label_scoped_id: _ } = player;
        Ok(match self.lookup_object(&globally_unique_id)? {
            Some(object) => ResolvedPlayer::Player(object),
            None => ResolvedPlayer::Missing(globally_unique_id),
        })
    }

    fn resolve_player_by_label_scoped_id(
        snapshot: &impl ReadableSnapshot,
        type_manager: &TypeManager,
        player: Player,
    ) -> Result<ResolvedPlayer, DatabaseImportError> {
        let Player { globally_unique_id: _, label_scoped_id } = player;
        let LabelScopedId { label, label_scoped_id } =
            label_scoped_id.ok_or(DatabaseImportError::PlayerLabelScopedIdMissing {})?;
        let player_type = type_manager
            .get_object_type(snapshot, &label)
            .map_err(|typedb_source| DatabaseImportError::ConceptRead { typedb_source })?
            .ok_or_else(|| DatabaseImportError::UnknownPlayerType { label: (*label).clone() })?;
        let object_id = ObjectID::new(label_scoped_id);
        let object = match player_type {
            ObjectType::Entity(entity_type) => {
                Entity::new(ObjectVertex::build_entity(entity_type.vertex().type_id_(), object_id)).into_object()
            }
            ObjectType::Relation(relation_type) => {
                Relation::new(ObjectVertex::build_relation(relation_type.vertex().type_id_(), object_id)).into_object()
            }
        };
        Ok(ResolvedPlayer::Player(object))
    }

    fn import_deferred_ownership(&mut self, deferred: DeferredOwnership) -> Result<(), DatabaseImportError> {
        let DeferredOwnership { attribute_original_id, owner_iid } = deferred;
        for_item_in_write_transaction!(self, |snapshot, type_manager, thing_manager| {
            let attribute_opt =
                self.data_info.get_attribute_by_original_id(&snapshot, &thing_manager, &attribute_original_id)?;
            match attribute_opt {
                None => {
                    self.transaction_data_info.unresolved_ownerships += 1;
                    Ok(())
                }
                Some(attribute) => {
                    let owner = Object::new(decode_object_vertex(&owner_iid)?);
                    owner
                        .set_has_unordered(&mut snapshot, &thing_manager, &attribute, StorageCounters::DISABLED)
                        .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                    self.transaction_data_info.counts.ownership_count += 1;
                    Ok(())
                }
            }
        })
    }

    fn import_deferred_links(&mut self, deferred: DeferredLinks) -> Result<(), DatabaseImportError> {
        let DeferredLinks { relation_iid, links } = deferred;
        let relation = Relation::new(decode_object_vertex(&relation_iid)?);
        for_item_in_write_transaction!(self, |snapshot, type_manager, thing_manager| {
            for DeferredLink { role_type_id, player } in links {
                let player = match player {
                    DeferredPlayer::ByOriginalObjectId(id) => match self.lookup_object(&id)? {
                        Some(player) => player,
                        None => {
                            self.transaction_data_info.unresolved_role_players += 1;
                            continue;
                        }
                    },
                    DeferredPlayer::ByImportedObjectIid(iid) => Object::new(decode_object_vertex(&iid)?),
                };
                let role_type = RoleType::build_from_type_id(TypeID::new(role_type_id));
                relation
                    .add_player(&mut snapshot, &thing_manager, role_type, player, StorageCounters::DISABLED)
                    .map_err(|typedb_source| DatabaseImportError::ConceptWrite { typedb_source })?;
                self.transaction_data_info.counts.role_count += 1;
            }
            Ok(())
        })
    }

    fn commit_write_transaction(&self, transaction: TransactionWrite<WALClient>) -> Result<(), DatabaseImportError> {
        let map_err = |typedb_source| DatabaseImportError::DataCommitFailed { typedb_source };
        let (_, finalise_result) = transaction.finalise();
        let intent = finalise_result.map_err(|source| map_err(Arc::new(source)))?;
        self.importing_database.commit_data(intent).map_err(map_err)
    }

    fn get_data_transaction(&mut self) -> Result<TransactionWrite<WALClient>, DatabaseImportError> {
        match self.data_transaction.take() {
            Some(transaction) => Ok(transaction),
            None => self
                .importing_database
                .open_write(self.phase.concept_persistence_guarantees(&self.configuration))
                .map_err(|typedb_source| DatabaseImportError::TransactionFailed { typedb_source }),
        }
    }

    fn reached_commit_limit(&self) -> bool {
        let pending_writes =
            self.data_transaction.as_ref().map_or(0, |transaction| transaction.snapshot.operations().len());
        pending_writes >= self.configuration.max_writes_per_commit
            || self.transaction_write_bytes >= self.configuration.max_write_bytes_per_commit
    }

    fn commit_with_retry(&mut self) -> Result<(), DatabaseImportError> {
        let Some(mut transaction) = self.data_transaction.take() else { return Ok(()) };
        let retries = self.configuration.commit_retries(self.phase);
        for attempt in 1.. {
            match self.commit_write_transaction(transaction) {
                Ok(()) => return self.merge_transaction_data_info(),
                Err(error) if attempt <= retries && is_isolation_conflict(&error) => {
                    event!(
                        Level::DEBUG,
                        "Import commit was rejected by an isolation conflict, retrying ({attempt}/{retries})."
                    );
                    transaction = self.reapply_transaction()?;
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("the commit either succeeds or returns its error within the retry limit")
    }

    fn reapply_transaction(&mut self) -> Result<TransactionWrite<WALClient>, DatabaseImportError> {
        self.transaction_data_info = TransactionDataInfo::default();
        let items = std::mem::take(&mut self.transaction_items);
        let written = items.iter().cloned().try_for_each(|item| self.write_item(item));
        self.transaction_items = items;
        written?;
        self.get_data_transaction()
    }

    fn merge_transaction_data_info(&mut self) -> Result<(), DatabaseImportError> {
        self.transaction_items.clear();
        self.transaction_write_bytes = 0;
        let transaction_data_info = std::mem::take(&mut self.transaction_data_info);
        self.data_info.merge(transaction_data_info)
    }

    fn lookup_object(&self, id: &str) -> Result<Option<Object>, DatabaseImportError> {
        match self.transaction_data_info.objects.get(id) {
            Some(object) => Ok(Some(*object)),
            None => self.data_info.get_recorded_object(id),
        }
    }

    fn lookup_attribute(
        &self,
        snapshot: &impl ReadableSnapshot,
        thing_manager: &ThingManager,
        id: &str,
    ) -> Result<Option<Attribute>, DatabaseImportError> {
        match self.transaction_data_info.attributes.get(id) {
            Some(attribute) => Ok(Some(attribute.clone())),
            None => self.data_info.get_attribute_by_original_id(snapshot, thing_manager, id),
        }
    }
}

// TODO: clean this up, very awkward
fn is_isolation_conflict(error: &DatabaseImportError) -> bool {
    match error {
        DatabaseImportError::DataCommitFailed { typedb_source } => {
            StorageCommitError::is_isolation_conflict(typedb_source.as_ref())
        }
        _ => false,
    }
}

impl Drop for ImportWorker {
    fn drop(&mut self) {
        if let Some(data_transaction) = self.data_transaction.take() {
            data_transaction.close();
        }
    }
}

#[derive(Debug)]
struct AttributesEntitiesRelationsConceptPersistenceGuarantees {
    phase: ImportPhase,
    attributes_unique: bool,
}

impl ConceptPersistenceGuarantees for AttributesEntitiesRelationsConceptPersistenceGuarantees {
    fn object_known_to_exist(&self, type_: ObjectType) -> KnownToExist {
        if self.phase.is_ahead_of_phase_for(type_.instances_thing_kind(), ItemOrder::AttributesEntitiesRelations) {
            KnownToExist::Exists
        } else {
            KnownToExist::Unknown
        }
    }

    fn attribute_known_to_exist(&self, type_: AttributeType) -> KnownToExist {
        if self.phase.is_ahead_of_phase_for(type_.instances_thing_kind(), ItemOrder::AttributesEntitiesRelations) {
            KnownToExist::Exists
        } else {
            KnownToExist::Unknown
        }
    }

    fn new_attribute_may_exist(&self, _type: AttributeType) -> bool {
        // unique attribute values make every put in the attributes phase a fresh insert
        !(self.phase == ImportPhase::Attributes && self.attributes_unique)
    }

    fn new_edge_may_exist(&self) -> bool {
        match self.phase {
            // an Import guarantees that edges are only ever added once
            ImportPhase::Attributes | ImportPhase::Entities | ImportPhase::Relations | ImportPhase::Deferred => false,
            ImportPhase::AllUnordered => true,
        }
    }

    fn may_have_concurrent_deletes(&self) -> bool {
        false
    }
}

typedb_error! {
    pub DatabaseImportError(component = "Database import", prefix = "DBI") {
        TransactionFailed(1, "Import transaction failed.", typedb_source: TransactionError),
        ConceptRead(2, "Error reading concepts.", typedb_source: Box<ConceptReadError>),
        ConceptWrite(3, "Error writing concepts.", typedb_source: Box<ConceptWriteError>),
        DataCommitFailed(6, "Import data transaction commit failed.", typedb_source: MigrationOperationError),
        ProvidedSchemaCommitFailed(7, "Imported schema cannot be committed due to errors.", typedb_source: MigrationOperationError),
        PreparationSchemaCommitFailed(8, "Import schema transaction commit failed on preparation. It is a sign of a bug.", typedb_source: MigrationOperationError),
        FinalizationSchemaCommitFailed(9, "Import schema finalization failed: the imported data violates the schema's constraints.", typedb_source: MigrationOperationError),
        SchemaQueryParseFailed(10, "Import schema query parsing failed.", typedb_source: typeql::Error),
        SchemaQueryFailed(11, "Import schema query failed.", typedb_source: Box<QueryError>),
        InvalidSchemaDefineQuery(12, "Import schema query is not a valid define query."),
        DuplicateClientChecksums(13, "Checksums received multiple times. It is a sign of a corrupted file or a client bug."),
        UnknownAttributeType(14, "Cannot process an attribute: attribute type '{label}' does not exist in the schema.", label: Label),
        UnknownEntityType(15, "Cannot process an entity: entity type '{label}' does not exist in the schema.", label: Label),
        UnknownRelationType(16, "Cannot process a relation: relation type '{label}' does not exist in the schema.", label: Label),
        UnknownRoleType(17, "Cannot process a role player: role type '{label}' does not exist in the schema.", label: Label),
        NoClientChecksumsOnDone(18, "Cannot verify the imported database as there are no checksums received from the client. It is a sign of a corrupted file or a client bug."),
        InvalidChecksumsOnDone(19, "Invalid imported database with a checksums mismatch: {details}.", details: String),
        IncompleteOwnershipsOnDone(20, "Invalid imported database with {count} unknown owned attributes. It is a sign of a corrupted file or a client bug.", count: usize),
        IncompleteRolesOnDone(21, "Invalid imported database with {count} unknown role players. It is a sign of a corrupted file or a client bug.", count: usize),
        DoubleFinalisation(22, "Error finalizing import for database '{name}': it was already finalized. It is a sign of a corrupted file or a client bug.", name: String),
        AccessAfterFinalisation(24, "Tried to modify the imported database's state after finalization. It is a sign of a client bug."),
        CacheError(25, "Error writing import data.", source: CacheError),
        FinalisationFailed(26, "Import finalisation failed.", typedb_source: MigrationOperationError),
        Interrupted(27, "The import was interrupted by a close request or server shutdown before completion. The import is aborted and can be retried."),
        ItemBeforeSchema(28, "A migration item was received before the schema. The schema is the first message of an import."),
        SchemaAlreadyImported(29, "The schema of this import was already received. An import carries exactly one schema."),
        ItemAfterChecksums(30, "A migration item was received after the checksums. The checksums are the last item of an import."),
        RelationWithoutRolePlayers(31, "Cannot process relation '{id}': it has no role players, and a relation cannot exist without them. It can be a sign of a corrupted file or a client bug.", id: String),
        ImporterStopped(32, "The importer stopped unexpectedly before the import completed."),
        ItemDecode(33, "A migration item could not be decoded.", typedb_source: MigrationOperationError),
        ImportingDatabaseStillShared(34, "Cannot finalise the import while the importing database is still in use. It is a sign of a bug."),
        WorkerInterrupted(35, "Database import worker was interrupted."),
        WorkerPanicked(36, "Database import worker panicked: {message}", message: String),
        ItemOrderViolation(37, "Expected order {order}, but got an item from {current_phase} followed by one from {next_phase}.", order: ItemOrder, current_phase: ImportPhase, next_phase: ImportPhase),
        PlayerLabelScopedIdMissing(38, "A relation player without a label-scoped id was received, but the import guarantees players are referenced by label-scoped ids. It is a sign of a corrupted file or a client bug."),
        UnexpectedPhase(39, "Internal error - mismatched item order {order} with phase {phase}.", order: ItemOrder, phase: ImportPhase),
        UnknownPlayerType(40, "Cannot process a relation player: the type '{label}' does not exist in the schema.", label: Label),
        LabelScopedIdMissing(41, "Expected entity/relation import message to contain a label-scoped ID, but was missing. Unscoped id: '{id}'", id: String),
        MissingValueType(42, "Cannot process attribute: attribute '{label}' does not have a value type.", label: Label),
        ValueTypeMismatch(43, "Type {label} requires a value type of {expected_value_type} but got value {actual_value} of value type {actual_value_type}.", label: Label, expected_value_type: ValueType, actual_value: Value<'static>, actual_value_type: ValueType),
        HeaderAfterItems(44, "A header was received after instance items. It is a sign of a corrupted file or a client bug."),
        UnknownOwnedAttribute(45, "Cannot process an ownership of unknown attribute '{id}': the import guarantees that attributes precede their owners and that inline attributes are referenced by value. It is a sign of a corrupted file or a client bug.", id: String),
        BulkLoadFailed(46, "Configuring the storage of the imported database to load data in bulk failed.", typedb_source: MigrationOperationError),
        ItemKindMismatch(47, "A received item decoded to a different kind of item than it declared. It is a sign of a corrupted file or a client bug."),
    }
}
