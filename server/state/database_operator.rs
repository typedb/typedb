/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{collections::HashMap, fmt::Debug, sync::Arc};

use async_trait::async_trait;
use concept::thing::thing_manager::ConceptPersistenceGuarantees;
use concurrency::TokioTaskSpawner;
use database::{
    Database, DatabaseDeleteError, DatabaseOpenError,
    database::DatabaseCreateError,
    database_manager::DatabaseManager,
    migration::{
        MigrationOperationError,
        database_importer::{DatabaseImporter, DatabaseImporterHandle, ImporterConfiguration},
        importing_database_handle::{
            ImportingDatabaseHandle, open_import_schema_transaction, open_import_write_transaction,
        },
    },
    transaction::{
        CommitIntent, DataCommitIntent, SchemaCommitIntent, TransactionError, TransactionRead, TransactionSchema,
        TransactionWrite,
    },
};
use durability::DurabilitySequenceNumber;
use futures::future::join_all;
use resource::{constants::server::MAX_CONCURRENT_IMPORTS, profile::CommitProfile};
use storage::{
    durability_client::{DurabilityClient, WALClient},
    snapshot::snapshot_id::SnapshotId,
};
use system::concepts::{DatabasePermission, ServerPermission};
use tokio::{
    sync::{RwLock, Semaphore, mpsc::Sender},
    task::JoinHandle,
};

use crate::{
    authentication::{AccessorDatabasePermissions, AccessorServerPermissions},
    error::{ArcServerStateError, LocalServerStateError, arc_server_state_err},
    service::grpc::migration::import_service::DatabaseImportService,
    state::user_operator::UserOperator,
};
const IMPORT_MESSAGE_BUFFER_SIZE: usize = 16;

#[async_trait]
pub trait DatabaseOperator: Debug + Send + Sync {
    async fn all(&self) -> Result<Vec<String>, ArcServerStateError>;

    async fn contains(&self, name: &str) -> Result<bool, ArcServerStateError>;

    async fn get(&self, name: &str) -> Result<Option<Arc<Database<WALClient>>>, ArcServerStateError>;

    async fn get_unrestricted(&self, name: &str) -> Result<Option<Arc<Database<WALClient>>>, ArcServerStateError>;

    async fn create(&self, accessor: &AccessorServerPermissions, name: &str) -> Result<(), ArcServerStateError>;

    async fn create_unrestricted(&self, name: &str) -> Result<(), ArcServerStateError>;

    /// Deletes the database, then cleans up (best-effort) the permissions & roles on it via the user operator.
    async fn delete(
        &self,
        accessor: &AccessorServerPermissions,
        name: &str,
        user_operator: &dyn UserOperator,
    ) -> Result<(), ArcServerStateError>;

    async fn spawn_import_service(
        &self,
        accessor: &AccessorServerPermissions,
        service: DatabaseImportService,
    ) -> Result<JoinHandle<()>, ArcServerStateError>;

    async fn import_prepare(
        &self,
        name: &str,
        close_sender: Sender<()>,
    ) -> Result<DatabaseImporterHandle, ArcServerStateError>;

    async fn import_discard(&self, name: &str) -> Result<(), ArcServerStateError>;

    async fn schema(&self, accessor: &AccessorDatabasePermissions, name: &str) -> Result<String, ArcServerStateError>;

    async fn type_schema(
        &self,
        accessor: &AccessorDatabasePermissions,
        name: &str,
    ) -> Result<String, ArcServerStateError>;

    async fn schema_commit(
        &self,
        commit_intent: SchemaCommitIntent<WALClient>,
        commit_profile: CommitProfile,
    ) -> (CommitProfile, Result<(), ArcServerStateError>);

    async fn data_commit(
        &self,
        commit_intent: DataCommitIntent<WALClient>,
        commit_profile: CommitProfile,
    ) -> (CommitProfile, Result<(), ArcServerStateError>);

    async fn commit_record_exists(
        &self,
        name: &str,
        open_sequence_number: DurabilitySequenceNumber,
        snapshot_id: SnapshotId,
    ) -> Result<bool, ArcServerStateError>;

    async fn prepare_for_writes(&self) -> Result<(), Box<DatabaseOpenError>>;
}

#[derive(Debug)]
pub(crate) struct ImportInfo {
    close_sender: Sender<()>,
}

#[derive(Debug)]
struct ImportingLocalDatabaseHandle {
    database_manager: Arc<DatabaseManager>,
    staged_database: Arc<Database<WALClient>>,
}

fn import_commit<I: CommitIntent>(
    intent: I,
    map_err: impl FnOnce(I::Error) -> LocalServerStateError,
) -> Result<(), MigrationOperationError> {
    let mut commit_profile = CommitProfile::disabled();
    intent.commit(&mut commit_profile).map_err(|typedb_source| Arc::new(map_err(typedb_source)) as _)
}

impl ImportingDatabaseHandle for ImportingLocalDatabaseHandle {
    fn database_name(&self) -> &str {
        self.staged_database.name()
    }

    fn open_schema(&self) -> Result<TransactionSchema<WALClient>, TransactionError> {
        open_import_schema_transaction(&self.staged_database)
    }

    fn open_write(
        &self,
        concept_persistence_guarantees: Option<Box<dyn ConceptPersistenceGuarantees>>,
    ) -> Result<TransactionWrite<WALClient>, TransactionError> {
        open_import_write_transaction(&self.staged_database, concept_persistence_guarantees)
    }

    fn commit_schema(&self, intent: SchemaCommitIntent<WALClient>) -> Result<(), MigrationOperationError> {
        import_commit(intent, |typedb_source| LocalServerStateError::DatabaseSchemaCommitFailed { typedb_source })
    }

    fn commit_data(&self, intent: DataCommitIntent<WALClient>) -> Result<(), MigrationOperationError> {
        import_commit(intent, |typedb_source| LocalServerStateError::DatabaseDataCommitFailed { typedb_source })
    }

    fn try_unwrap(self: Arc<Self>) -> Result<Box<dyn ImportingDatabaseHandle>, Arc<dyn ImportingDatabaseHandle>> {
        Arc::try_unwrap(self).map(|this| Box::new(this) as _).map_err(|this| this as _)
    }

    fn finalise(self: Box<Self>) -> Result<(), MigrationOperationError> {
        let Self { database_manager, staged_database } = *self;
        let name = staged_database.name().to_owned();
        drop(staged_database);
        database_manager.finalise_imported_database(&name).map_err(|typedb_source| {
            Arc::new(LocalServerStateError::DatabaseImportFinaliseFailed { typedb_source: *typedb_source }) as _
        })
    }
}

#[derive(Debug)]
pub struct LocalDatabaseOperator {
    database_manager: Arc<DatabaseManager>,
    background_task_spawner: TokioTaskSpawner,
    import_permits: Arc<Semaphore>,
    active_imports: Arc<RwLock<HashMap<String, ImportInfo>>>,
}

impl LocalDatabaseOperator {
    pub fn new(database_manager: Arc<DatabaseManager>, background_task_spawner: TokioTaskSpawner) -> Self {
        Self {
            database_manager,
            background_task_spawner,
            import_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_IMPORTS)),
            active_imports: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn record_import(&self, name: String, close_sender: Sender<()>) -> Result<(), DatabaseCreateError> {
        let mut imports = self.active_imports.write().await;
        match imports.get(&name) {
            Some(live) if !live.close_sender.is_closed() => {
                return Err(DatabaseCreateError::IsBeingImported { name });
            }
            _ => imports.insert(name.clone(), ImportInfo { close_sender: close_sender.clone() }),
        };
        drop(imports);

        let imports_for_cleanup = self.active_imports.clone();
        self.background_task_spawner.spawn(async move {
            close_sender.closed().await;
            let mut imports = imports_for_cleanup.write().await;
            if let Some(info) = imports.get(&name) {
                if info.close_sender.same_channel(&close_sender) {
                    imports.remove(&name);
                }
            }
        });
        Ok(())
    }

    pub async fn close_all_imports(&self) {
        let close_senders: Vec<Sender<()>> =
            self.active_imports.read().await.values().map(|info| info.close_sender.clone()).collect();
        join_all(close_senders.iter().map(|sender| async move {
            let _ = sender.send(()).await;
            sender.closed().await;
        }))
        .await;
    }

    pub fn start_importer(&self, importing_database: Arc<dyn ImportingDatabaseHandle>) -> DatabaseImporterHandle {
        let scratch_directory = self.database_manager.import_directory().to_owned();
        let configuration = ImporterConfiguration::new(scratch_directory).with_buffer_size(IMPORT_MESSAGE_BUFFER_SIZE);
        DatabaseImporter::start(importing_database, configuration, &self.background_task_spawner)
    }

    pub fn prepare_imported_database(&self, name: String) -> Result<Arc<Database<WALClient>>, ArcServerStateError> {
        self.database_manager.prepare_imported_database(name).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::DatabaseImportPrepareFailed { typedb_source: *typedb_source })
        })
    }

    pub fn imported_database(&self, name: &str) -> Option<Arc<Database<WALClient>>> {
        self.database_manager.imported_database(name)
    }

    pub fn imported_database_names(&self) -> Vec<String> {
        self.database_manager.imported_database_names()
    }

    pub fn is_abandoned_import(&self, name: &str) -> bool {
        self.database_manager.is_abandoned_import(name)
    }

    pub fn finalise_imported_database(&self, name: &str) -> Result<(), ArcServerStateError> {
        self.database_manager.finalise_imported_database(name).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::DatabaseImportFinaliseFailed { typedb_source: *typedb_source })
        })
    }
}

pub fn get_database_schema<D: DurabilityClient>(
    database: Arc<Database<D>>,
) -> Result<String, Box<LocalServerStateError>> {
    let transaction = TransactionRead::open(database, options::TransactionOptions::default())
        .map_err(|typedb_source| LocalServerStateError::FailedToOpenPrerequisiteTransaction { typedb_source })?;
    let schema =
        transaction.schema().map_err(|error| LocalServerStateError::DatabaseExport { typedb_source: error.into() })?;
    Ok(schema)
}

pub fn get_database_type_schema<D: DurabilityClient>(
    database: Arc<Database<D>>,
) -> Result<String, Box<LocalServerStateError>> {
    let transaction = TransactionRead::open(database, options::TransactionOptions::default())
        .map_err(|typedb_source| LocalServerStateError::FailedToOpenPrerequisiteTransaction { typedb_source })?;
    let type_schema = transaction
        .type_schema()
        .map_err(|error| LocalServerStateError::DatabaseExport { typedb_source: error.into() })?;
    Ok(type_schema)
}

#[async_trait]
impl DatabaseOperator for LocalDatabaseOperator {
    async fn all(&self) -> Result<Vec<String>, ArcServerStateError> {
        Ok(self.database_manager.database_names())
    }

    async fn contains(&self, name: &str) -> Result<bool, ArcServerStateError> {
        Ok(self.database_manager.database(name).is_some())
    }

    async fn get(&self, name: &str) -> Result<Option<Arc<Database<WALClient>>>, ArcServerStateError> {
        Ok(self.database_manager.database(name))
    }

    async fn get_unrestricted(&self, name: &str) -> Result<Option<Arc<Database<WALClient>>>, ArcServerStateError> {
        Ok(self.database_manager.database_unrestricted(name))
    }

    async fn create(&self, accessor: &AccessorServerPermissions, name: &str) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManageDatabases)?;
        self.database_manager
            .put_database(name)
            .map_err(|err| arc_server_state_err(LocalServerStateError::DatabaseCannotBeCreated { typedb_source: *err }))
    }

    async fn create_unrestricted(&self, name: &str) -> Result<(), ArcServerStateError> {
        self.database_manager
            .put_database_unrestricted(name)
            .map_err(|err| arc_server_state_err(LocalServerStateError::DatabaseCannotBeCreated { typedb_source: *err }))
    }

    async fn delete(
        &self,
        accessor: &AccessorServerPermissions,
        name: &str,
        user_operator: &dyn UserOperator,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManageDatabases)?;
        let database_id = self.database_manager.database(name).map(|db| db.database_id());
        self.database_manager.delete_database(name).map_err(|err| {
            arc_server_state_err(LocalServerStateError::DatabaseCannotBeDeleted { typedb_source: err })
        })?;
        if let Some(database_id) = database_id {
            user_operator.clean_up_database_permissions(database_id).await;
        }
        Ok(())
    }

    async fn spawn_import_service(
        &self,
        accessor: &AccessorServerPermissions,
        service: DatabaseImportService,
    ) -> Result<JoinHandle<()>, ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManageDatabases)?;
        let permit = self.import_permits.clone().try_acquire_owned().map_err(|_| {
            arc_server_state_err(LocalServerStateError::ConcurrentImportLimitReached { limit: MAX_CONCURRENT_IMPORTS })
        })?;
        Ok(self.background_task_spawner.spawn(async move {
            let _permit = permit;
            service.listen().await
        }))
    }

    async fn import_prepare(
        &self,
        name: &str,
        close_sender: Sender<()>,
    ) -> Result<DatabaseImporterHandle, ArcServerStateError> {
        let map_err =
            |typedb_source| arc_server_state_err(LocalServerStateError::DatabaseImportPrepareFailed { typedb_source });
        self.record_import(name.to_string(), close_sender).await.map_err(map_err)?;
        let staged_database = self.prepare_imported_database(name.to_string())?;
        let importing_database =
            ImportingLocalDatabaseHandle { database_manager: self.database_manager.clone(), staged_database };
        Ok(self.start_importer(Arc::new(importing_database)))
    }

    async fn import_discard(&self, name: &str) -> Result<(), ArcServerStateError> {
        match self.database_manager.discard_imported_database(name) {
            Ok(()) | Err(DatabaseDeleteError::DatabaseIsNotBeingImported { .. }) => Ok(()),
            Err(typedb_source) => {
                Err(arc_server_state_err(LocalServerStateError::DatabaseImportDiscardFailed { typedb_source }))
            }
        }
    }

    async fn schema(&self, accessor: &AccessorDatabasePermissions, name: &str) -> Result<String, ArcServerStateError> {
        if let Some(database) = self.database_manager.database(name) {
            accessor.validate_has_permission(&DatabasePermission::TransactionRead)?;
            get_database_schema(database).map_err(|boxed| *boxed)
        } else {
            Err(LocalServerStateError::DatabaseNotFound { name: name.to_string() })
        }
        .map_err(arc_server_state_err)
    }

    async fn type_schema(
        &self,
        accessor: &AccessorDatabasePermissions,
        name: &str,
    ) -> Result<String, ArcServerStateError> {
        if let Some(database) = self.database_manager.database(name) {
            accessor.validate_has_permission(&DatabasePermission::TransactionRead)?;
            get_database_type_schema(database).map_err(|boxed| *boxed)
        } else {
            Err(LocalServerStateError::DatabaseNotFound { name: name.to_string() })
        }
        .map_err(arc_server_state_err)
    }

    async fn schema_commit(
        &self,
        commit_intent: SchemaCommitIntent<WALClient>,
        mut commit_profile: CommitProfile,
    ) -> (CommitProfile, Result<(), ArcServerStateError>) {
        tokio::task::spawn_blocking(move || {
            let result = commit_intent.commit(&mut commit_profile).map_err(|typedb_source| {
                arc_server_state_err(LocalServerStateError::DatabaseSchemaCommitFailed { typedb_source })
            });
            commit_profile.end();
            (commit_profile, result)
        })
        .await
        .expect("Schema commit task panicked")
    }

    async fn data_commit(
        &self,
        commit_intent: DataCommitIntent<WALClient>,
        mut commit_profile: CommitProfile,
    ) -> (CommitProfile, Result<(), ArcServerStateError>) {
        tokio::task::spawn_blocking(move || {
            let result = commit_intent.commit(&mut commit_profile).map_err(|typedb_source| {
                arc_server_state_err(LocalServerStateError::DatabaseDataCommitFailed { typedb_source })
            });
            commit_profile.end();
            (commit_profile, result)
        })
        .await
        .expect("Data commit task panicked")
    }

    async fn commit_record_exists(
        &self,
        name: &str,
        open_sequence_number: DurabilitySequenceNumber,
        snapshot_id: SnapshotId,
    ) -> Result<bool, ArcServerStateError> {
        let Some(database) = self.get_unrestricted(name).await? else {
            return Err(Arc::new(LocalServerStateError::DatabaseNotFound { name: name.to_string() }));
        };
        database.commit_record_exists(open_sequence_number, snapshot_id).map_err(|err| {
            arc_server_state_err(LocalServerStateError::DatabaseCommitRecordExistsFailed { typedb_source: *err })
        })
    }

    async fn prepare_for_writes(&self) -> Result<(), Box<DatabaseOpenError>> {
        let database_manager = self.database_manager.clone();
        tokio::task::spawn_blocking(move || database_manager.prepare_for_writes())
            .await
            .expect("prepare_for_writes task panicked")
    }
}
