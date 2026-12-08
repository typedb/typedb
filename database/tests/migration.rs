/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use concept::thing::{attribute::Attribute, thing_manager::ConceptPersistenceGuarantees};
use concurrency::{TokioTaskSpawner, TokioTaskTracker};
use database::{
    Database,
    database_manager::DatabaseManager,
    migration::{
        Checksums, Counts, MigrationOperationError,
        database_exporter::{DatabaseExporter, ExportMessage},
        database_importer::{DatabaseImportError, DatabaseImporter, DatabaseImporterHandle, ImporterConfiguration},
        importing_database_handle::{
            ImportingDatabaseHandle, open_import_schema_transaction, open_import_write_transaction,
        },
        item::{
            AttributeItem, AttributeReferencedByValue, DecodableItem, EntityItem, Guarantees, ItemKind, ItemOrder,
            LabelCache, LabelScopedId, MigrationItem, OwnedAttribute, Player, RelationItem, Role,
            estimated_object_write_bytes,
        },
    },
    transaction::{
        CommitIntent, DataCommitIntent, SchemaCommitIntent, TransactionError, TransactionRead, TransactionSchema,
        TransactionWrite,
    },
};
use encoding::value::{label::Label, value::Value};
use options::TransactionOptions;
use resource::profile::CommitProfile;
use storage::{
    StorageCommitError, durability_client::WALClient, isolation_manager::IsolationConflict, keyspace::CompactionHandle,
};
use test_utils::{create_tmp_dir, init_logging};
use test_utils_database::manager;
use tokio::sync::watch;

const SCHEMA: &str = r#"define
  attribute name, value string;
  entity person, owns name, plays friendship:friend;
  relation friendship, relates friend @card(0..2);
"#;

#[derive(Debug)]
struct TestImportingDatabaseHandle {
    database_manager: Arc<DatabaseManager>,
    staged_database: Arc<Database<WALClient>>,
}

impl ImportingDatabaseHandle for TestImportingDatabaseHandle {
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
        intent.commit(&mut CommitProfile::disabled()).map_err(|error| Arc::new(error) as _)
    }

    fn commit_data(&self, intent: DataCommitIntent<WALClient>) -> Result<(), MigrationOperationError> {
        intent.commit(&mut CommitProfile::disabled()).map_err(|error| Arc::new(error) as _)
    }

    fn enable_bulk_loading(&self) -> Result<(), MigrationOperationError> {
        self.staged_database.enable_bulk_loading().map_err(|error| Arc::new(error) as _)
    }

    fn finish_bulk_loading(&self) -> Result<CompactionHandle, MigrationOperationError> {
        self.staged_database.finish_bulk_loading().map_err(|error| Arc::new(error) as _)
    }

    fn try_unwrap(self: Arc<Self>) -> Result<Box<dyn ImportingDatabaseHandle>, Arc<dyn ImportingDatabaseHandle>> {
        Arc::try_unwrap(self).map(|this| Box::new(this) as _).map_err(|this| this as _)
    }

    fn finalise(self: Box<Self>) -> Result<(), MigrationOperationError> {
        let Self { database_manager, staged_database } = *self;
        let name = staged_database.name().to_owned();
        drop(staged_database);
        database_manager.finalise_imported_database(&name).map_err(|error| Arc::new(error) as _)
    }
}

#[derive(Debug)]
struct RejectingCommitsHandle {
    inner: TestImportingDatabaseHandle,
    rejections_left: Arc<AtomicUsize>,
}

impl ImportingDatabaseHandle for RejectingCommitsHandle {
    fn database_name(&self) -> &str {
        self.inner.database_name()
    }

    fn open_schema(&self) -> Result<TransactionSchema<WALClient>, TransactionError> {
        self.inner.open_schema()
    }

    fn open_write(
        &self,
        concept_persistence_guarantees: Option<Box<dyn ConceptPersistenceGuarantees>>,
    ) -> Result<TransactionWrite<WALClient>, TransactionError> {
        self.inner.open_write(concept_persistence_guarantees)
    }

    fn commit_schema(&self, intent: SchemaCommitIntent<WALClient>) -> Result<(), MigrationOperationError> {
        self.inner.commit_schema(intent)
    }

    fn commit_data(&self, intent: DataCommitIntent<WALClient>) -> Result<(), MigrationOperationError> {
        let rejected =
            self.rejections_left.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(1));
        if rejected.is_ok() {
            drop(intent);
            let conflict = IsolationConflict::ExclusiveLock;
            Err(Arc::new(StorageCommitError::Isolation { name: Arc::from(self.database_name()), conflict }) as _)
        } else {
            self.inner.commit_data(intent)
        }
    }

    fn enable_bulk_loading(&self) -> Result<(), MigrationOperationError> {
        self.inner.enable_bulk_loading()
    }

    fn finish_bulk_loading(&self) -> Result<CompactionHandle, MigrationOperationError> {
        self.inner.finish_bulk_loading()
    }

    fn try_unwrap(self: Arc<Self>) -> Result<Box<dyn ImportingDatabaseHandle>, Arc<dyn ImportingDatabaseHandle>> {
        Arc::try_unwrap(self).map(|this| Box::new(this) as _).map_err(|this| this as _)
    }

    fn finalise(self: Box<Self>) -> Result<(), MigrationOperationError> {
        Box::new(self.inner).finalise()
    }
}

#[derive(Debug)]
struct CountingCommitsHandle {
    inner: TestImportingDatabaseHandle,
    data_commits: Arc<AtomicUsize>,
}

impl ImportingDatabaseHandle for CountingCommitsHandle {
    fn database_name(&self) -> &str {
        self.inner.database_name()
    }

    fn open_schema(&self) -> Result<TransactionSchema<WALClient>, TransactionError> {
        self.inner.open_schema()
    }

    fn open_write(
        &self,
        concept_persistence_guarantees: Option<Box<dyn ConceptPersistenceGuarantees>>,
    ) -> Result<TransactionWrite<WALClient>, TransactionError> {
        self.inner.open_write(concept_persistence_guarantees)
    }

    fn commit_schema(&self, intent: SchemaCommitIntent<WALClient>) -> Result<(), MigrationOperationError> {
        self.inner.commit_schema(intent)
    }

    fn commit_data(&self, intent: DataCommitIntent<WALClient>) -> Result<(), MigrationOperationError> {
        self.data_commits.fetch_add(1, Ordering::Relaxed);
        self.inner.commit_data(intent)
    }

    fn enable_bulk_loading(&self) -> Result<(), MigrationOperationError> {
        self.inner.enable_bulk_loading()
    }

    fn finish_bulk_loading(&self) -> Result<CompactionHandle, MigrationOperationError> {
        self.inner.finish_bulk_loading()
    }

    fn try_unwrap(self: Arc<Self>) -> Result<Box<dyn ImportingDatabaseHandle>, Arc<dyn ImportingDatabaseHandle>> {
        Arc::try_unwrap(self).map(|this| Box::new(this) as _).map_err(|this| this as _)
    }

    fn finalise(self: Box<Self>) -> Result<(), MigrationOperationError> {
        Box::new(self.inner).finalise()
    }
}

const BUFFER_SIZE: usize = 10;

fn importing_database(database_manager: &Arc<DatabaseManager>, name: &str) -> Arc<dyn ImportingDatabaseHandle> {
    Arc::new(test_importing_database(database_manager, name))
}

fn test_importing_database(database_manager: &Arc<DatabaseManager>, name: &str) -> TestImportingDatabaseHandle {
    let staged_database = database_manager.prepare_imported_database(name.to_owned()).expect("prepare");
    TestImportingDatabaseHandle { database_manager: database_manager.clone(), staged_database }
}

fn importer_with_rejected_commits(
    database_manager: &Arc<DatabaseManager>,
    name: &str,
    rejections: usize,
) -> (DatabaseImporterHandle<DecodedItem>, Arc<AtomicUsize>) {
    let rejections_left = Arc::new(AtomicUsize::new(rejections));
    let handle = RejectingCommitsHandle {
        inner: test_importing_database(database_manager, name),
        rejections_left: rejections_left.clone(),
    };
    let importer = DatabaseImporter::start(
        Arc::new(handle),
        ImporterConfiguration::new(database_manager.import_directory().to_owned()).with_buffer_size(BUFFER_SIZE),
        &task_spawner(),
    );
    (importer, rejections_left)
}

// Tests that don't exercise shutdown use an untracked spawner: without a shutdown sender the tracker is closed, but
// it still runs the tasks spawned through it.
fn task_spawner() -> TokioTaskSpawner {
    let (_, shutdown_receiver) = watch::channel(());
    TokioTaskTracker::new(shutdown_receiver).get_spawner()
}

fn importer<Source: DecodableItem>(
    database_manager: &Arc<DatabaseManager>,
    name: &str,
) -> DatabaseImporterHandle<Source> {
    importer_with_spawner(database_manager, name, &task_spawner())
}

fn importer_with_spawner<Source: DecodableItem>(
    database_manager: &Arc<DatabaseManager>,
    name: &str,
    task_spawner: &TokioTaskSpawner,
) -> DatabaseImporterHandle<Source> {
    let scratch_directory = database_manager.import_directory().to_owned();
    DatabaseImporter::start(
        importing_database(database_manager, name),
        ImporterConfiguration::new(scratch_directory).with_buffer_size(BUFFER_SIZE),
        task_spawner,
    )
}

async fn importer_with_schema<Source: DecodableItem>(
    database_manager: &Arc<DatabaseManager>,
    name: &str,
    schema: &str,
) -> DatabaseImporterHandle<Source> {
    let mut importer = importer(database_manager, name);
    importer.send_schema(schema.to_owned()).await.expect("schema");
    importer
}

fn read_transaction(database_manager: &Arc<DatabaseManager>, name: &str) -> TransactionRead<WALClient> {
    let database = database_manager.database(name).expect("imported database is served");
    TransactionRead::open(database, TransactionOptions::default()).expect("open read")
}

fn export_messages(transaction: &TransactionRead<WALClient>, name: &str) -> Vec<ExportMessage> {
    let mut exporter = DatabaseExporter::new(transaction, "3.0.0-test", name).expect("exporter");
    let mut messages = Vec::new();
    while let Some(message) = exporter.next_item().expect("next item") {
        messages.push(message);
    }
    messages
}

/// Splits an exported stream into its schema, which must come first, and its items.
fn export(transaction: &TransactionRead<WALClient>, name: &str) -> (String, Vec<MigrationItem>) {
    let mut messages = export_messages(transaction, name).into_iter();
    let Some(ExportMessage::Schema(schema)) = messages.next() else { panic!("the stream must open with the schema") };
    let items = messages
        .map(|message| match message {
            ExportMessage::Item(item) => item,
            ExportMessage::Schema(_) => panic!("the stream must carry exactly one schema"),
        })
        .collect();
    (schema, items)
}

fn source_items() -> Vec<MigrationItem> {
    let alice = "alice".to_owned();
    let bob = "bob".to_owned();
    vec![
        MigrationItem::Attribute(AttributeItem {
            globally_unique_id: alice.clone(),
            label: Arc::new(Label::build("name", None)),
            value: Value::String("Alice".into()),
        }),
        MigrationItem::Attribute(AttributeItem {
            globally_unique_id: bob.clone(),
            label: Arc::new(Label::build("name", None)),
            value: Value::String("Bob".into()),
        }),
        MigrationItem::Entity(EntityItem {
            globally_unique_id: "p1".to_owned(),
            label: Arc::new(Label::build("person", None)),
            label_scoped_id: None,
            attributes: vec![OwnedAttribute::by_id(alice)],
        }),
        MigrationItem::Entity(EntityItem {
            globally_unique_id: "p2".to_owned(),
            label: Arc::new(Label::build("person", None)),
            label_scoped_id: None,
            attributes: vec![OwnedAttribute::by_id(bob)],
        }),
        MigrationItem::Relation(RelationItem {
            globally_unique_id: "f1".to_owned(),
            label: Arc::new(Label::build("friendship", None)),
            label_scoped_id: None,
            attributes: vec![],
            roles: vec![friends(["p1", "p2"])],
        }),
        MigrationItem::Checksums(Checksums::from_counts(Counts {
            entity_count: 2,
            attribute_count: 2,
            relation_count: 1,
            role_count: 2,
            ownership_count: 2,
        })),
    ]
}

fn friends<const N: usize>(ids: [&str; N]) -> Role {
    Role {
        label: Arc::new(Label::build_scoped("friend", "friendship", None)),
        players: ids.into_iter().map(|id| Player::by_id(id.to_owned())).collect(),
    }
}

struct DecodedItem(MigrationItem);

impl DecodableItem for DecodedItem {
    fn kind(&self) -> ItemKind {
        match &self.0 {
            MigrationItem::Header { .. } => ItemKind::Header,
            MigrationItem::Checksums(_) => ItemKind::Checksums,
            MigrationItem::Entity(_) => ItemKind::Entity,
            MigrationItem::Relation(_) => ItemKind::Relation,
            MigrationItem::Attribute(_) => ItemKind::Attribute,
        }
    }

    fn estimated_write_bytes(&self) -> usize {
        match &self.0 {
            MigrationItem::Header { .. } | MigrationItem::Checksums(_) => 0,
            MigrationItem::Entity(EntityItem { attributes, .. }) => estimated_object_write_bytes(attributes.len(), 0),
            MigrationItem::Relation(RelationItem { attributes, roles, .. }) => {
                let players = roles.iter().map(|role| role.players.len()).sum();
                estimated_object_write_bytes(attributes.len(), players)
            }
            MigrationItem::Attribute(AttributeItem { value, .. }) => Attribute::estimated_write_bytes(value),
        }
    }

    fn decode(self, _: &mut LabelCache) -> Result<MigrationItem, MigrationOperationError> {
        Ok(self.0)
    }
}

fn as_decodable(item: MigrationItem) -> DecodedItem {
    DecodedItem(item)
}

// an item that declares itself an entity, but decodes to the given result
struct DeclaredEntity(Result<MigrationItem, MigrationOperationError>);

impl DecodableItem for DeclaredEntity {
    fn kind(&self) -> ItemKind {
        ItemKind::Entity
    }

    fn estimated_write_bytes(&self) -> usize {
        0
    }

    fn decode(self, _: &mut LabelCache) -> Result<MigrationItem, MigrationOperationError> {
        self.0
    }
}

fn empty_checksums() -> MigrationItem {
    MigrationItem::Checksums(Checksums::new())
}

async fn import_all(mut importer: DatabaseImporterHandle<DecodedItem>, items: Vec<MigrationItem>) {
    importer.send_batch(items.into_iter().map(as_decodable).collect()).await.expect("send");
    importer.finalize().await.expect("import");
}

#[tokio::test]
async fn a_database_without_a_schema_or_data_round_trips() {
    init_logging();
    let data_dir = create_tmp_dir("migration_empty");
    let database_manager = manager(&data_dir);
    import_all(importer_with_schema(&database_manager, "blank", "").await, vec![empty_checksums()]).await;

    let (schema, items) = export(&read_transaction(&database_manager, "blank"), "blank");
    assert!(matches!(items.as_slice(), [MigrationItem::Header { .. }, MigrationItem::Checksums(_)]), "{items:?}");
    import_all(importer_with_schema(&database_manager, "blank-copy", &schema).await, items).await;
    assert!(database_manager.database("blank-copy").is_some());
}

#[tokio::test]
async fn an_exported_stream_opens_with_the_schema_and_closes_with_the_checksums() {
    init_logging();
    let data_dir = create_tmp_dir("migration_stream_shape");
    let database_manager = manager(&data_dir);
    import_all(importer_with_schema(&database_manager, "source", SCHEMA).await, source_items()).await;

    let transaction = read_transaction(&database_manager, "source");
    let (schema, items) = export(&transaction, "source");

    assert!(schema.contains("entity person"), "unexpected schema: {schema}");
    match &items[0] {
        MigrationItem::Header { typedb_version, original_database, guarantees } => {
            assert_eq!(typedb_version, "3.0.0-test");
            assert_eq!(original_database, "source");
            assert_eq!(
                *guarantees,
                Guarantees {
                    item_order: ItemOrder::AttributesEntitiesRelations,
                    attributes_unique: true,
                    label_scoped_ids_present: true,
                    owned_inlined_attributes_referenced_by_value: true,
                }
            );
        }
        other => panic!("the schema must be followed by the header, not {other:?}"),
    }
    for item in &items {
        match item {
            MigrationItem::Entity(EntityItem { label_scoped_id, attributes, .. }) => {
                assert!(label_scoped_id.is_some(), "entities carry their label-scoped id: {item:?}");
                for OwnedAttribute { attribute_by_value, .. } in attributes {
                    let Some(AttributeReferencedByValue { label, value }) = attribute_by_value else {
                        panic!("inline attributes are owned by value: {item:?}")
                    };
                    assert_eq!(**label, Label::build("name", None));
                    assert!(matches!(value, Value::String(name) if name == "Alice" || name == "Bob"), "{item:?}");
                }
            }
            MigrationItem::Relation(RelationItem { label_scoped_id, roles, .. }) => {
                assert!(label_scoped_id.is_some(), "relations carry their label-scoped id: {item:?}");
                for player in roles.iter().flat_map(|role| &role.players) {
                    let Some(LabelScopedId { label, .. }) = &player.label_scoped_id else {
                        panic!("players are referenced by label-scoped id: {item:?}")
                    };
                    assert_eq!(**label, Label::build("person", None));
                }
            }
            _ => (),
        }
    }
    match items.last().expect("a non-empty stream") {
        MigrationItem::Checksums(checksums) => {
            assert_eq!(
                checksums.counts(),
                Counts { entity_count: 2, attribute_count: 2, relation_count: 1, role_count: 2, ownership_count: 2 }
            );
        }
        other => panic!("the stream must close with the checksums, not {other:?}"),
    }
}

#[tokio::test]
async fn an_exported_stream_is_importable_as_it_comes() {
    init_logging();
    let data_dir = create_tmp_dir("migration_round_trip");
    let database_manager = manager(&data_dir);
    import_all(importer_with_schema(&database_manager, "source", SCHEMA).await, source_items()).await;

    let (source_schema, source_items) = {
        let transaction = read_transaction(&database_manager, "source");
        export(&transaction, "source")
    };
    import_all(importer_with_schema(&database_manager, "target", &source_schema).await, source_items).await;

    let transaction = read_transaction(&database_manager, "target");
    let (_, copied_items) = export(&transaction, "target");
    let (MigrationItem::Checksums(copied), MigrationItem::Checksums(original)) = (
        copied_items.last().unwrap(),
        export(&read_transaction(&database_manager, "source"), "source").1.pop().unwrap(),
    ) else {
        panic!("both streams must close with the checksums")
    };
    assert_eq!(copied.counts(), original.counts());
}

#[tokio::test]
async fn an_ownership_of_a_hashed_attribute_is_exported_by_id() {
    init_logging();
    let data_dir = create_tmp_dir("migration_hashed_attribute");
    let database_manager = manager(&data_dir);
    let long_name = "A".repeat(200);
    let counts = Counts { entity_count: 2, attribute_count: 2, relation_count: 0, role_count: 0, ownership_count: 2 };
    let items = vec![
        MigrationItem::Attribute(AttributeItem {
            globally_unique_id: "long".to_owned(),
            label: Arc::new(Label::build("name", None)),
            value: Value::String(long_name.clone().into()),
        }),
        MigrationItem::Attribute(AttributeItem {
            globally_unique_id: "bob".to_owned(),
            label: Arc::new(Label::build("name", None)),
            value: Value::String("Bob".into()),
        }),
        MigrationItem::Entity(EntityItem {
            globally_unique_id: "p1".to_owned(),
            label: Arc::new(Label::build("person", None)),
            label_scoped_id: None,
            attributes: vec![OwnedAttribute::by_id("long".to_owned())],
        }),
        MigrationItem::Entity(EntityItem {
            globally_unique_id: "p2".to_owned(),
            label: Arc::new(Label::build("person", None)),
            label_scoped_id: None,
            attributes: vec![OwnedAttribute::by_id("bob".to_owned())],
        }),
        MigrationItem::Checksums(Checksums::from_counts(counts)),
    ];
    import_all(importer_with_schema(&database_manager, "source", SCHEMA).await, items).await;

    let (schema, exported) = export(&read_transaction(&database_manager, "source"), "source");
    let owned_attributes: Vec<&OwnedAttribute> = exported
        .iter()
        .filter_map(|item| match item {
            MigrationItem::Entity(EntityItem { attributes, .. }) => Some(attributes),
            _ => None,
        })
        .flatten()
        .collect();
    let values: Vec<Option<&Value<'static>>> = owned_attributes
        .iter()
        .map(|OwnedAttribute { attribute_by_value, .. }| attribute_by_value.as_ref().map(|by_value| &by_value.value))
        .collect();
    assert!(
        matches!(values.as_slice(), [None, Some(Value::String(bob))] | [Some(Value::String(bob)), None] if bob == "Bob"),
        "the hashed name must be referenced by id and the inline name sent by value: {owned_attributes:?}"
    );

    import_all(importer_with_schema(&database_manager, "target", &schema).await, exported).await;
    let MigrationItem::Checksums(copied) =
        export(&read_transaction(&database_manager, "target"), "target").1.pop().unwrap()
    else {
        panic!("the stream must close with the checksums")
    };
    assert_eq!(copied.counts(), counts);
}

#[tokio::test]
async fn a_unique_ownership_is_validated_when_the_schema_is_restored() {
    const UNIQUE_SCHEMA: &str = r#"define
  attribute name, value string;
  entity person, owns name @unique, plays friendship:friend;
  relation friendship, relates friend @card(0..2);
"#;
    init_logging();
    let data_dir = create_tmp_dir("migration_unique");
    let database_manager = manager(&data_dir);
    import_all(importer_with_schema(&database_manager, "distinct", UNIQUE_SCHEMA).await, source_items()).await;
    let (schema, _) = export(&read_transaction(&database_manager, "distinct"), "distinct");
    assert!(schema.contains("@unique"), "the unique annotation must be restored: {schema}");

    let mut items = source_items();
    for item in &mut items {
        if let MigrationItem::Entity(EntityItem { attributes, .. }) = item {
            *attributes = vec![OwnedAttribute::by_id("alice".to_owned())];
        }
    }
    let mut importer = importer_with_schema(&database_manager, "shared", UNIQUE_SCHEMA).await;
    importer.send_batch(items.into_iter().map(as_decodable).collect()).await.expect("send");
    let result = importer.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::ConceptWrite { .. })), "{result:?}");
}

#[tokio::test]
async fn a_maximum_plays_cardinality_is_validated_when_the_schema_is_restored() {
    const PLAYS_SCHEMA: &str = r#"define
  entity person, plays friendship:friend @card(0..1);
  relation friendship, relates friend @card(0..2);
"#;
    init_logging();
    let data_dir = create_tmp_dir("migration_plays_maximum");
    let database_manager = manager(&data_dir);
    let person = |id: &str| {
        MigrationItem::Entity(EntityItem {
            globally_unique_id: id.to_owned(),
            label: Arc::new(Label::build("person", None)),
            label_scoped_id: None,
            attributes: vec![],
        })
    };
    let friendship = |id: &str, players: [&str; 2]| {
        MigrationItem::Relation(RelationItem {
            globally_unique_id: id.to_owned(),
            label: Arc::new(Label::build("friendship", None)),
            label_scoped_id: None,
            attributes: vec![],
            roles: vec![friends(players)],
        })
    };
    let checksums = |entity_count: i64| {
        MigrationItem::Checksums(Checksums::from_counts(Counts {
            entity_count,
            relation_count: 2,
            role_count: 4,
            ..Counts::default()
        }))
    };
    // a commit per item, so the friendships count the links of players committed earlier
    let configuration = || {
        ImporterConfiguration::new(database_manager.import_directory().to_owned())
            .with_buffer_size(BUFFER_SIZE)
            .with_max_writes_per_commit(1)
    };

    let items = vec![
        person("p1"),
        person("p2"),
        person("p3"),
        person("p4"),
        friendship("f1", ["p1", "p2"]),
        friendship("f2", ["p3", "p4"]),
        checksums(4),
    ];
    let mut importer =
        DatabaseImporter::start(importing_database(&database_manager, "within"), configuration(), &task_spawner());
    importer.send_schema(PLAYS_SCHEMA.to_owned()).await.expect("schema");
    import_all(importer, items).await;
    let (schema, _) = export(&read_transaction(&database_manager, "within"), "within");
    assert!(schema.contains("plays friendship:friend @card(0..1)"), "the cardinality must be restored: {schema}");

    let items = vec![
        person("p1"),
        person("p2"),
        person("p3"),
        friendship("f1", ["p1", "p2"]),
        friendship("f2", ["p1", "p3"]),
        checksums(3),
    ];
    let mut importer =
        DatabaseImporter::start(importing_database(&database_manager, "exceeded"), configuration(), &task_spawner());
    importer.send_schema(PLAYS_SCHEMA.to_owned()).await.expect("schema");
    importer.send_batch(items.into_iter().map(as_decodable).collect()).await.expect("send");
    let result = importer.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::FinalizationSchemaCommitFailed { .. })), "{result:?}");
}

#[tokio::test]
async fn an_out_of_order_stream_is_rejected() {
    init_logging();
    let data_dir = create_tmp_dir("migration_stream_order");
    let database_manager = manager(&data_dir);

    let mut early = importer(&database_manager, "early");
    early
        .send(as_decodable(MigrationItem::Header {
            typedb_version: "3.0.0-test".to_owned(),
            original_database: "source".to_owned(),
            guarantees: Guarantees::default(),
        }))
        .await
        .expect("send");
    let result = early.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::ItemBeforeSchema { .. })), "{result:?}");

    let mut twice = importer::<DecodedItem>(&database_manager, "twice");
    twice.send_schema(SCHEMA.to_owned()).await.expect("first schema");
    twice.send_schema(SCHEMA.to_owned()).await.expect("second schema");
    let result = twice.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::SchemaAlreadyImported { .. })), "{result:?}");

    let mut late = importer_with_schema(&database_manager, "late", SCHEMA).await;
    for item in source_items() {
        late.send(as_decodable(item)).await.expect("send");
    }
    late.send(as_decodable(MigrationItem::Entity(EntityItem {
        globally_unique_id: "p3".to_owned(),
        label: Arc::new(Label::build("person", None)),
        label_scoped_id: None,
        attributes: vec![],
    })))
    .await
    .expect("send");
    let result = late.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::ItemAfterChecksums { .. })), "{result:?}");

    let mut duplicate = importer_with_schema(&database_manager, "duplicate", SCHEMA).await;
    for item in [empty_checksums(), empty_checksums()] {
        duplicate.send(as_decodable(item)).await.expect("send");
    }
    let result = duplicate.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::DuplicateClientChecksums { .. })), "{result:?}");
}

#[tokio::test]
async fn an_inline_attribute_referenced_by_id_under_the_by_value_guarantee_is_rejected() {
    init_logging();
    let data_dir = create_tmp_dir("migration_owned_attribute_by_id");
    let database_manager = manager(&data_dir);
    let mut importer = importer_with_schema(&database_manager, "target", SCHEMA).await;
    let items = vec![
        MigrationItem::Header {
            typedb_version: "3.0.0-test".to_owned(),
            original_database: "source".to_owned(),
            guarantees: Guarantees {
                item_order: ItemOrder::AttributesEntitiesRelations,
                attributes_unique: true,
                label_scoped_ids_present: false,
                owned_inlined_attributes_referenced_by_value: true,
            },
        },
        MigrationItem::Attribute(AttributeItem {
            globally_unique_id: "bob".to_owned(),
            label: Arc::new(Label::build("name", None)),
            value: Value::String("Bob".into()),
        }),
        MigrationItem::Entity(EntityItem {
            globally_unique_id: "p1".to_owned(),
            label: Arc::new(Label::build("person", None)),
            label_scoped_id: None,
            attributes: vec![OwnedAttribute::by_id("bob".to_owned())],
        }),
        empty_checksums(),
    ];
    for item in items {
        if importer.send(as_decodable(item)).await.is_err() {
            break;
        }
    }
    let result = importer.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::UnknownOwnedAttribute { ref id }) if id == "bob"), "{result:?}");
}

#[tokio::test]
async fn a_relation_whose_players_arrive_later_survives_batch_commits() {
    init_logging();
    let data_dir = create_tmp_dir("migration_deferred_players");
    let database_manager = manager(&data_dir);
    let person = |id: String| {
        MigrationItem::Entity(EntityItem {
            globally_unique_id: id,
            label: Arc::new(Label::build("person", None)),
            label_scoped_id: None,
            attributes: vec![],
        })
    };
    let max_writes_per_commit = 2;
    let padding = max_writes_per_commit * 2;

    let mut items = vec![MigrationItem::Relation(RelationItem {
        globally_unique_id: "f1".to_owned(),
        label: Arc::new(Label::build("friendship", None)),
        label_scoped_id: None,
        attributes: vec![],
        roles: vec![friends(["p1"])],
    })];
    items.extend((0..padding).map(|i| person(format!("pad{i}"))));
    items.push(person("p1".to_owned()));
    items.push(MigrationItem::Checksums(Checksums::from_counts(Counts {
        entity_count: (padding + 1) as i64,
        relation_count: 1,
        role_count: 1,
        ..Counts::default()
    })));
    let configuration = ImporterConfiguration::new(database_manager.import_directory().to_owned())
        .with_buffer_size(BUFFER_SIZE)
        .with_max_writes_per_commit(max_writes_per_commit);
    let mut importer =
        DatabaseImporter::start(importing_database(&database_manager, "deferred"), configuration, &task_spawner());
    importer.send_schema(SCHEMA.to_owned()).await.expect("schema");
    import_all(importer, items).await;

    let transaction = read_transaction(&database_manager, "deferred");
    let relations: Vec<MigrationItem> = export(&transaction, "deferred")
        .1
        .into_iter()
        .filter(|item| matches!(item, MigrationItem::Relation(_)))
        .collect();
    let [MigrationItem::Relation(RelationItem { roles, .. })] = relations.as_slice() else {
        panic!("one relation expected, got {relations:?}")
    };
    assert_eq!(roles.iter().map(|role| role.players.len()).sum::<usize>(), 1);
}

#[tokio::test]
async fn long_attribute_values_are_spread_over_commits() {
    const VALUES: usize = 20;
    const VALUE_BYTES: usize = 1_000;
    const VALUES_PER_COMMIT: usize = 3;
    init_logging();
    let data_dir = create_tmp_dir("migration_long_values");
    let database_manager = manager(&data_dir);

    let mut items: Vec<MigrationItem> = (0..VALUES)
        .flat_map(|i| {
            [
                MigrationItem::Attribute(AttributeItem {
                    globally_unique_id: format!("a{i}"),
                    label: Arc::new(Label::build("name", None)),
                    value: Value::String(format!("{i:0>VALUE_BYTES$}").into()),
                }),
                MigrationItem::Entity(EntityItem {
                    globally_unique_id: format!("p{i}"),
                    label: Arc::new(Label::build("person", None)),
                    label_scoped_id: None,
                    attributes: vec![OwnedAttribute::by_id(format!("a{i}"))],
                }),
            ]
        })
        .collect();
    items.push(MigrationItem::Checksums(Checksums::from_counts(Counts {
        entity_count: VALUES as i64,
        attribute_count: VALUES as i64,
        ownership_count: VALUES as i64,
        ..Counts::default()
    })));

    let data_commits = Arc::new(AtomicUsize::new(0));
    let handle = CountingCommitsHandle {
        inner: test_importing_database(&database_manager, "long-values"),
        data_commits: data_commits.clone(),
    };
    let configuration = ImporterConfiguration::new(database_manager.import_directory().to_owned())
        .with_buffer_size(BUFFER_SIZE)
        .with_max_write_bytes_per_commit(VALUES_PER_COMMIT * VALUE_BYTES);
    let mut importer = DatabaseImporter::start(Arc::new(handle), configuration, &task_spawner());
    importer.send_schema(SCHEMA.to_owned()).await.expect("schema");
    import_all(importer, items).await;

    assert!(data_commits.load(Ordering::Relaxed) >= VALUES / VALUES_PER_COMMIT, "{data_commits:?}");
    let (_, items) = export(&read_transaction(&database_manager, "long-values"), "long-values");
    let exported_values = items.iter().filter(|item| matches!(item, MigrationItem::Attribute(_))).count();
    assert_eq!(exported_values, VALUES);
}

#[tokio::test]
async fn a_relation_playing_in_another_relation_is_linked_at_the_end() {
    const NESTED_SCHEMA: &str = r#"define
  entity person, plays friendship:friend, plays endorsement:endorser;
  relation friendship, relates friend @card(0..2), plays endorsement:subject;
  relation endorsement, relates subject, relates endorser;
"#;
    init_logging();
    let data_dir = create_tmp_dir("migration_relation_players");
    let database_manager = manager(&data_dir);
    let person = |id: &str| {
        MigrationItem::Entity(EntityItem {
            globally_unique_id: id.to_owned(),
            label: Arc::new(Label::build("person", None)),
            label_scoped_id: None,
            attributes: vec![],
        })
    };

    // The friendship is imported before the endorsement, but a relation player is deferred anyway, and with it
    // the endorsement's entity player
    let items = vec![
        person("p1"),
        person("p2"),
        MigrationItem::Relation(RelationItem {
            globally_unique_id: "f1".to_owned(),
            label: Arc::new(Label::build("friendship", None)),
            label_scoped_id: None,
            attributes: vec![],
            roles: vec![friends(["p1", "p2"])],
        }),
        MigrationItem::Relation(RelationItem {
            globally_unique_id: "e1".to_owned(),
            label: Arc::new(Label::build("endorsement", None)),
            label_scoped_id: None,
            attributes: vec![],
            roles: vec![
                Role {
                    label: Arc::new(Label::build_scoped("subject", "endorsement", None)),
                    players: vec![Player::by_id("f1".to_owned())],
                },
                Role {
                    label: Arc::new(Label::build_scoped("endorser", "endorsement", None)),
                    players: vec![Player::by_id("p1".to_owned())],
                },
            ],
        }),
        MigrationItem::Checksums(Checksums::from_counts(Counts {
            entity_count: 2,
            relation_count: 2,
            role_count: 4,
            ..Counts::default()
        })),
    ];
    import_all(importer_with_schema(&database_manager, "nested", NESTED_SCHEMA).await, items).await;

    let (_, items) = export(&read_transaction(&database_manager, "nested"), "nested");
    let player_counts: Vec<usize> = items
        .iter()
        .filter_map(|item| match item {
            MigrationItem::Relation(RelationItem { roles, .. }) => {
                Some(roles.iter().map(|role| role.players.len()).sum())
            }
            _ => None,
        })
        .collect();
    assert_eq!(player_counts, vec![2, 2], "{items:?}");
}

#[tokio::test]
async fn a_commit_rejected_by_an_isolation_conflict_is_retried() {
    init_logging();
    let data_dir = create_tmp_dir("migration_commit_retried");
    let database_manager = manager(&data_dir);
    let (mut importer, rejections_left) = importer_with_rejected_commits(&database_manager, "retried", 2);
    importer.send_schema(SCHEMA.to_owned()).await.expect("schema");
    import_all(importer, source_items()).await;
    assert_eq!(rejections_left.load(Ordering::Relaxed), 0);

    let transaction = read_transaction(&database_manager, "retried");
    let (_, items) = export(&transaction, "retried");
    let counts = items
        .iter()
        .find_map(|item| match item {
            MigrationItem::Checksums(checksums) => Some(checksums.counts()),
            _ => None,
        })
        .expect("checksums");
    assert_eq!(
        counts,
        Counts { entity_count: 2, attribute_count: 2, relation_count: 1, role_count: 2, ownership_count: 2 }
    );
}

#[tokio::test]
async fn a_commit_rejected_more_often_than_the_retries_fails_the_import() {
    init_logging();
    let data_dir = create_tmp_dir("migration_commit_rejected");
    let database_manager = manager(&data_dir);
    let (mut importer, rejections_left) = importer_with_rejected_commits(&database_manager, "rejected", 4);
    importer.send_schema(SCHEMA.to_owned()).await.expect("schema");
    importer.send_batch(source_items().into_iter().map(as_decodable).collect()).await.expect("send");
    let result = importer.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::DataCommitFailed { .. })), "{result:?}");
    assert_eq!(rejections_left.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn a_relation_without_role_players_is_rejected() {
    init_logging();
    let data_dir = create_tmp_dir("migration_playerless_relation");
    let database_manager = manager(&data_dir);

    let no_roles = vec![];
    let empty_role = vec![friends([])];
    for (name, roles) in [("no-roles", no_roles), ("empty-role", empty_role)] {
        let mut importer = importer_with_schema(&database_manager, name, SCHEMA).await;
        importer
            .send(as_decodable(MigrationItem::Relation(RelationItem {
                globally_unique_id: "f1".to_owned(),
                label: Arc::new(Label::build("friendship", None)),
                label_scoped_id: None,
                attributes: vec![],
                roles,
            })))
            .await
            .expect("send");
        let result = importer.finalize().await;
        assert!(matches!(result, Err(DatabaseImportError::RelationWithoutRolePlayers { .. })), "{result:?}");
    }
}

#[tokio::test]
async fn an_item_that_fails_to_decode_fails_the_import() {
    init_logging();
    let data_dir = create_tmp_dir("migration_decode_failure");
    let database_manager = manager(&data_dir);

    let mut importer = importer_with_schema(&database_manager, "undecodable", SCHEMA).await;
    // Any TypeDB error stands in for the server's item decoding error, raised by the worker decoding the entity.
    let undecodable = DeclaredEntity(Err(Arc::new(DatabaseImportError::ImporterStopped {}) as _));
    importer.send_batch(vec![undecodable]).await.expect("send");
    let result = importer.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::ItemDecode { .. })), "{result:?}");
}

#[tokio::test]
async fn an_item_that_decodes_to_another_kind_fails_the_import() {
    init_logging();
    let data_dir = create_tmp_dir("migration_kind_mismatch");
    let database_manager = manager(&data_dir);

    let mut importer = importer_with_schema(&database_manager, "mismatched", SCHEMA).await;
    importer.send_batch(vec![DeclaredEntity(Ok(empty_checksums()))]).await.expect("send");
    let result = importer.finalize().await;
    assert!(matches!(result, Err(DatabaseImportError::ItemKindMismatch { .. })), "{result:?}");
}

#[tokio::test]
async fn an_aborted_import_stops_the_importer() {
    init_logging();
    let data_dir = create_tmp_dir("migration_abort");
    let database_manager = manager(&data_dir);

    let aborted = importer_with_schema::<DecodedItem>(&database_manager, "aborted", SCHEMA).await;
    let result = aborted.abort().await;
    assert!(matches!(result, Err(DatabaseImportError::Interrupted { .. })), "{result:?}");
}

#[tokio::test]
async fn shutdown_waits_for_an_importer_whose_handle_was_dropped() {
    init_logging();
    let data_dir = create_tmp_dir("migration_dropped_handle");
    let database_manager = manager(&data_dir);
    let (shutdown_sender, shutdown_receiver) = watch::channel(());
    let task_tracker = TokioTaskTracker::new(shutdown_receiver);

    let mut dropped = importer_with_spawner::<DecodedItem>(&database_manager, "dropped", &task_tracker.get_spawner());
    dropped.send_schema(SCHEMA.to_owned()).await.expect("schema");
    drop(dropped);
    shutdown_sender.send(()).expect("shutdown");
    task_tracker.join().await;

    // The importer has stopped and released the staged database, which can now be discarded.
    database_manager.discard_imported_database("dropped").expect("discard");
}
