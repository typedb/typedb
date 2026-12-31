/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::sync::Arc;

use concept::thing::ThingAPI;
use database::{
    Database,
    query::{execute_schema_query, execute_write_query_in_schema, execute_write_query_in_write},
    transaction::{CommitIntent, TransactionRead, TransactionSchema, TransactionWrite},
};
use diagnostics::diagnostics_manager::DiagnosticsManager;
use encoding::{
    graph::{
        Typed,
        type_::vertex::{TypeID, TypeVertexEncoding},
    },
    value::label::Label,
};
use executor::{ExecutionInterrupt, pipeline::stage::StageIterator};
use options::{MvccCleanupStrategy, QueryOptions, TransactionOptions};
use query::given_rows::GivenRowsSimple;
use resource::profile::CommitProfile;
use storage::{durability_client::WALClient, sequence_number::SequenceNumber};
use test_utils::create_tmp_storage_dir;
use test_utils_storage::create_rocks_resources;

fn open_db(path: &std::path::Path) -> Arc<Database<WALClient>> {
    let diagnostics_manager = Arc::new(DiagnosticsManager::new_disabled());
    let resources = create_rocks_resources();
    Arc::new(
        Database::<WALClient>::open(path, &diagnostics_manager, &resources, MvccCleanupStrategy::Disabled)
            .expect("database open"),
    )
}

fn define_schema(db: Arc<Database<WALClient>>) {
    run_schema_query(
        db,
        r#"define
            attribute embedding, value vector(3, "float32") @index(hnsw:cosine);
            entity item owns embedding @card(0..);
        "#,
    );
}

fn run_schema_query(db: Arc<Database<WALClient>>, schema: &str) {
    let tx = TransactionSchema::open(db, TransactionOptions::default()).expect("schema txn");
    let query = typeql::parse_query(schema).unwrap().into_structure().into_schema();
    let (tx, result) = execute_schema_query(tx, query, schema.to_string());
    result.expect("schema query");
    let (_profile, intent) = tx.finalise();
    intent.expect("schema commit intent").commit(&mut CommitProfile::disabled()).expect("schema commit");
}

fn insert_vectors(db: Arc<Database<WALClient>>, query: &str) {
    let tx = TransactionWrite::open(db, TransactionOptions::default()).expect("write txn");
    let pipeline = std::sync::Arc::new(typeql::parse_query(query).unwrap().into_structure().into_pipeline());
    let (tx, result) = execute_write_query_in_write(
        tx,
        QueryOptions::default_grpc(),
        pipeline,
        None::<GivenRowsSimple>,
        query.to_string(),
        ExecutionInterrupt::new_uninterruptible(),
    );
    result.expect("insert query");
    let (_profile, intent) = tx.finalise();
    intent.expect("commit intent").commit(&mut CommitProfile::disabled()).expect("data commit");
}

fn lookup_embedding_type_id(db: &Arc<Database<WALClient>>) -> TypeID {
    lookup_attribute_type_id(db, "embedding")
}

fn lookup_attribute_type_id(db: &Arc<Database<WALClient>>, label: &str) -> TypeID {
    let tx = TransactionRead::open(db.clone(), TransactionOptions::default()).expect("read txn");
    let attribute_type = tx
        .type_manager
        .get_attribute_type(tx.snapshot.as_ref(), &Label::build(label, None))
        .unwrap()
        .expect("attribute type");
    let type_id = attribute_type.vertex().type_id_();
    tx.close();
    type_id
}

#[test]
fn vectors_survive_restart_via_wal_replay_and_checkpoint() {
    let tmp = create_tmp_storage_dir();
    let db_path = tmp.join("vector-durability");

    let type_id;
    {
        let db = open_db(&db_path);
        define_schema(db.clone());
        insert_vectors(
            db.clone(),
            r#"insert
                $a isa item, has embedding vector([1.0, 0.0, 0.0], "float32");
                $b isa item, has embedding vector([0.0, 1.0, 0.0], "float32");
                $c isa item, has embedding vector([0.0, 0.0, 1.0], "float32");
            "#,
        );
        type_id = lookup_embedding_type_id(&db);
        assert_eq!(db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX), 3);
        drop(db);
    }

    {
        let db = open_db(&db_path);
        assert_eq!(
            db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX),
            3,
            "vectors must be rebuilt from the WAL tail on restart"
        );
        drop(db);
    }

    {
        let db = open_db(&db_path);
        let store = db.vector_index();
        assert_eq!(
            store.get_count_for_type(type_id, SequenceNumber::MAX),
            3,
            "vectors must be restored from the checkpoint extension"
        );

        let results = store
            .search_attributes_by_approximate_nearest_neighbour(type_id, &[1.0, 0.0, 0.0], 3, SequenceNumber::MAX)
            .unwrap();
        let mut found: Vec<Vec<f32>> = results
            .iter()
            .filter_map(|(attribute, _)| store.get_value_by_attr_vertex(attribute.vertex(), SequenceNumber::MAX))
            .collect();
        found.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(found, vec![vec![0.0, 0.0, 1.0], vec![0.0, 1.0, 0.0], vec![1.0, 0.0, 0.0]]);
    }
}

#[test]
fn a_type_that_reuses_the_id_of_an_undefined_type_gets_its_own_index() {
    let tmp = create_tmp_storage_dir();
    let db = open_db(&tmp.join("vector-undefine"));
    define_schema(db.clone());
    insert_vectors(db.clone(), r#"insert $a isa item, has embedding vector([1.0, 0.0, 0.0], "float32");"#);
    let old_type_id = lookup_embedding_type_id(&db);
    assert_eq!(db.vector_index().get_count_for_type(old_type_id, SequenceNumber::MAX), 1);

    insert_vectors(db.clone(), "match $x isa item; delete $x;");
    insert_vectors(db.clone(), "match $e isa embedding; delete $e;");
    run_schema_query(db.clone(), "undefine embedding;");

    run_schema_query(
        db.clone(),
        r#"define attribute embedding2, value vector(4, "float32") @index(hnsw:cosine); entity item owns embedding2 @card(0..);"#,
    );
    assert_eq!(lookup_attribute_type_id(&db, "embedding2"), old_type_id);
    assert_eq!(db.vector_index().get_count_for_type(old_type_id, SequenceNumber::MAX), 0);
    insert_vectors(db.clone(), r#"insert $a isa item, has embedding2 vector([0.0, 1.0, 0.0, 0.0], "float32");"#);
    assert_eq!(
        db.vector_index().get_count_for_type(lookup_attribute_type_id(&db, "embedding2"), SequenceNumber::MAX),
        1
    );
}

#[test]
fn database_reopens_after_vector_type_is_redefined_within_the_checkpoint_interval() {
    let tmp = create_tmp_storage_dir();
    let db_path = tmp.join("vector-redefine-restart");
    {
        let db = open_db(&db_path);
        define_schema(db.clone());
        insert_vectors(db.clone(), r#"insert $a isa item, has embedding vector([1.0, 0.0, 0.0], "float32");"#);
        insert_vectors(db.clone(), "match $x isa item; delete $x;");
        insert_vectors(db.clone(), "match $e isa embedding; delete $e;");
        run_schema_query(db.clone(), "undefine embedding;");
        run_schema_query(
            db.clone(),
            r#"define attribute embedding2, value vector(4, "float32") @index(hnsw:cosine); entity item owns embedding2 @card(0..);"#,
        );
        insert_vectors(db.clone(), r#"insert $a isa item, has embedding2 vector([0.0, 1.0, 0.0, 0.0], "float32");"#);
        drop(db);
    }
    {
        let db = open_db(&db_path);
        let type_id = lookup_attribute_type_id(&db, "embedding2");
        assert_eq!(db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX), 1);
        assert_eq!(
            db.vector_index()
                .search_attributes_by_approximate_nearest_neighbour(
                    type_id,
                    &[0.0, 1.0, 0.0, 0.0],
                    1,
                    SequenceNumber::MAX
                )
                .unwrap()
                .len(),
            1,
            "the redefined type must be searchable after the restart"
        );
        insert_vectors(db.clone(), r#"insert $a isa item, has embedding2 vector([1.0, 0.0, 0.0, 0.0], "float32");"#);
        assert_eq!(db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX), 2);
    }
}

#[test]
fn database_reopens_after_vector_type_is_redefined_in_one_transaction() {
    let tmp = create_tmp_storage_dir();
    let db_path = tmp.join("vector-redefine-one-transaction");
    {
        let db = open_db(&db_path);
        define_schema(db.clone());
        insert_vectors(db.clone(), r#"insert $a isa item, has embedding vector([1.0, 0.0, 0.0], "float32");"#);

        let define = |tx, schema: &str| {
            let query = typeql::parse_query(schema).unwrap().into_structure().into_schema();
            let (tx, result) = execute_schema_query(tx, query, schema.to_string());
            result.expect("schema query");
            tx
        };
        let write = |tx, query: &str| {
            let pipeline = Arc::new(typeql::parse_query(query).unwrap().into_structure().into_pipeline());
            let (tx, result) = execute_write_query_in_schema(
                tx,
                QueryOptions::default_grpc(),
                pipeline,
                None::<GivenRowsSimple>,
                query.to_string(),
                ExecutionInterrupt::new_uninterruptible(),
            );
            result.expect("write query");
            tx
        };
        let mut tx = TransactionSchema::open(db.clone(), TransactionOptions::default()).expect("schema txn");
        tx = write(tx, "match $e isa embedding; delete $e;");
        tx = define(tx, "undefine embedding;");
        tx = define(
            tx,
            r#"define attribute embedding, value vector(4, "float32") @index(hnsw:cosine); entity item owns embedding @card(0..);"#,
        );
        tx = write(tx, r#"insert $a isa item, has embedding vector([0.0, 1.0, 0.0, 0.0], "float32");"#);
        let (_profile, intent) = tx.finalise();
        intent.expect("schema commit intent").commit(&mut CommitProfile::disabled()).expect("schema commit");
        drop(db);
    }
    {
        let db = open_db(&db_path);
        let type_id = lookup_embedding_type_id(&db);
        let store = db.vector_index();
        assert_eq!(store.get_count_for_type(type_id, SequenceNumber::MAX), 1);
        assert_eq!(
            store
                .search_attributes_by_approximate_nearest_neighbour(
                    type_id,
                    &[0.0, 1.0, 0.0, 0.0],
                    1,
                    SequenceNumber::MAX
                )
                .unwrap()
                .len(),
            1,
            "the redefined type must be searchable after the restart"
        );
    }
}

#[test]
fn deleted_vectors_stay_in_the_index_but_not_in_results_across_restart() {
    let tmp = create_tmp_storage_dir();
    let db_path = tmp.join("vector-delete-replay");
    let type_id;
    {
        let db = open_db(&db_path);
        define_schema(db.clone());
        insert_vectors(
            db.clone(),
            r#"insert
                $a isa item, has embedding vector([1.0, 0.0, 0.0], "float32");
                $b isa item, has embedding vector([0.0, 1.0, 0.0], "float32");
                $c isa item, has embedding vector([0.0, 0.0, 1.0], "float32");
            "#,
        );
        type_id = lookup_embedding_type_id(&db);
        insert_vectors(db.clone(), r#"match $e isa embedding; $e == vector([1.0, 0.0, 0.0], "float32"); delete $e;"#);
        assert_eq!(db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX), 3);
        assert_eq!(search(&db, "[1.0, 0.0, 0.0]"), 2);
        drop(db);
    }
    for recovered_from in ["the WAL", "the checkpoint"] {
        let db = open_db(&db_path);
        assert_eq!(
            db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX),
            3,
            "recovered from {recovered_from}"
        );
        assert_eq!(search(&db, "[1.0, 0.0, 0.0]"), 2, "recovered from {recovered_from}");
    }
}

const DELETE_ALL: [&str; 2] = ["match $x isa item; delete $x;", "match $e isa embedding; delete $e;"];

#[test]
fn a_type_recreated_with_the_same_dimensions_gets_a_new_index_across_restart() {
    let tmp = create_tmp_storage_dir();
    let db_path = tmp.join("vector-recreate-same-dimensions");
    let type_id;
    {
        let db = open_db(&db_path);
        define_schema(db.clone());
        insert_vectors(db.clone(), r#"insert $a isa item, has embedding vector([1.0, 0.0, 0.0], "float32");"#);
        type_id = lookup_embedding_type_id(&db);
        DELETE_ALL.iter().for_each(|query| insert_vectors(db.clone(), query));
        run_schema_query(db.clone(), "undefine embedding;");
        define_schema(db.clone());
        assert_eq!(lookup_embedding_type_id(&db), type_id);
        // the new index is still empty here, so only the index itself tells it apart from the old one
        db.checkpoint().unwrap();
        assert_eq!(index_directories(&db_path, type_id).len(), 2);
        insert_vectors(db.clone(), r#"insert $a isa item, has embedding vector([0.0, 1.0, 0.0], "float32");"#);
        assert_eq!(db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX), 1);
        drop(db);
    }
    for recovered_from in ["the checkpoint and the WAL", "the checkpoint"] {
        let db = open_db(&db_path);
        assert_eq!(
            db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX),
            1,
            "recovered from {recovered_from}"
        );
        assert_eq!(search(&db, "[1.0, 0.0, 0.0]"), 1, "recovered from {recovered_from}");
        db.checkpoint().unwrap();
        assert_eq!(index_directories(&db_path, type_id).len(), 2, "recovered from {recovered_from}");
    }
}

#[test]
fn changing_the_dimensions_of_a_supertype_starts_new_indexes_for_its_subtypes() {
    let tmp = create_tmp_storage_dir();
    let db_path = tmp.join("vector-redefine-supertype");
    let type_id;
    {
        let db = open_db(&db_path);
        run_schema_query(
            db.clone(),
            r#"define
                attribute embedding @abstract, value vector(3, "float32") @index(hnsw:cosine);
                attribute text-embedding sub embedding;
                entity item owns text-embedding @card(0..);
            "#,
        );
        insert_vectors(db.clone(), r#"insert $a isa item, has text-embedding vector([1.0, 0.0, 0.0], "float32");"#);
        type_id = lookup_attribute_type_id(&db, "text-embedding");
        DELETE_ALL.iter().for_each(|query| insert_vectors(db.clone(), query));
        run_schema_query(db.clone(), r#"redefine attribute embedding value vector(4, "float32");"#);
        insert_vectors(
            db.clone(),
            r#"insert $a isa item, has text-embedding vector([0.0, 1.0, 0.0, 0.0], "float32");"#,
        );
        assert_eq!(db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX), 1);
        assert_eq!(search(&db, "[0.0, 1.0, 0.0, 0.0]"), 1);
        drop(db);
    }
    for recovered_from in ["the WAL", "the checkpoint"] {
        let db = open_db(&db_path);
        assert_eq!(
            db.vector_index().get_count_for_type(type_id, SequenceNumber::MAX),
            1,
            "recovered from {recovered_from}"
        );
        assert_eq!(search(&db, "[0.0, 1.0, 0.0, 0.0]"), 1, "recovered from {recovered_from}");
    }
}

#[test]
fn an_unrelated_schema_change_keeps_the_index() {
    let tmp = create_tmp_storage_dir();
    let db_path = tmp.join("vector-unrelated-schema-change");
    let db = open_db(&db_path);
    define_schema(db.clone());
    insert_vectors(db.clone(), r#"insert $a isa item, has embedding vector([1.0, 0.0, 0.0], "float32");"#);
    run_schema_query(db.clone(), "define attribute name, value string; item owns name;");
    define_schema(db.clone());

    assert_eq!(search(&db, "[1.0, 0.0, 0.0]"), 1);
    db.checkpoint().unwrap();
    assert_eq!(index_directories(&db_path, lookup_embedding_type_id(&db)).len(), 1);
}

#[test]
fn overlapping_checkpoints_all_succeed() {
    let tmp = create_tmp_storage_dir();
    let db_path = tmp.join("vector-overlapping-checkpoints");
    {
        let db = open_db(&db_path);
        define_schema(db.clone());
        insert_vectors(db.clone(), r#"insert $a isa item, has embedding vector([1.0, 0.0, 0.0], "float32");"#);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| (0..5).for_each(|_| db.checkpoint().unwrap()));
            }
        });
    }
    let db = open_db(&db_path);
    assert_eq!(search(&db, "[1.0, 0.0, 0.0]"), 1);
}

/// The sequence numbers in `vector-index/<type id>/`.
fn index_directories(db_path: &std::path::Path, type_id: TypeID) -> Vec<u64> {
    let type_dir = format!("{:#06x}", u16::from_be_bytes(type_id.to_bytes()));
    std::fs::read_dir(db_path.join("vector-index").join(type_dir))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_str().unwrap().parse().unwrap())
        .collect()
}

fn search(db: &Arc<Database<WALClient>>, reference_point: &str) -> usize {
    let tx = TransactionRead::open(db.clone(), TransactionOptions::default()).expect("read txn");
    let query = format!(
        r#"match let $e, $_ in cosine_similarity_search(embedding, vector({reference_point}, "float32"), -1.0);"#
    );
    let pipeline = tx
        .query_manager
        .prepare_read_pipeline(
            tx.snapshot.clone(),
            &tx.type_manager,
            tx.thing_manager.clone(),
            tx.function_manager.clone(),
            &typeql::parse_query(&query).unwrap().into_structure().into_pipeline(),
            None::<GivenRowsSimple>,
            &query,
            None,
        )
        .expect("search query");
    let (rows, _context) = pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    rows.collect_owned().unwrap().len()
}

/// V1 and V2 are different vectors whose seahash shares its first 7 bytes, found by a cycle search.
#[test]
fn a_vector_whose_hash_collides_with_a_deleted_vector_takes_the_next_tail() {
    const V1: [f32; 3] = [963642.0, 498693.0, 12274.0];
    const V2: [f32; 3] = [172567.0, 151875.0, 60298.0];
    const HASH: u64 = 0x00c27b84973ade;
    let (key_1, key_2) = (HASH << 8 | 0x80, HASH << 8 | 0x81);

    let tmp = create_tmp_storage_dir();
    let db_path = tmp.join("vector-hash-collision");
    let db = open_db(&db_path);
    define_schema(db.clone());
    let type_id = lookup_embedding_type_id(&db);
    insert_vectors(db.clone(), &format!(r#"insert $a isa item, has embedding vector({V1:?}, "float32");"#));
    insert_vectors(db.clone(), "match $e isa embedding; delete $e;");
    insert_vectors(db.clone(), &format!(r#"insert $b isa item, has embedding vector({V2:?}, "float32");"#));
    assert_eq!(search(&db, &format!("{V2:?}")), 1, "only V2 is visible");
    db.checkpoint().unwrap();
    drop(db);

    // usearch, as restored from the checkpoint
    let db = open_db(&db_path);
    let index = db.vector_index();
    assert_eq!(index.get_count_for_type(type_id, SequenceNumber::MAX), 2);
    assert_eq!(index.get_value_by_key(type_id, key_1, SequenceNumber::MAX), Some(V1.to_vec()));
    assert_eq!(index.get_value_by_key(type_id, key_2, SequenceNumber::MAX), Some(V2.to_vec()));
    for key in [key_1, key_2] {
        println!("usearch  {key:#018x} -> {:?}", index.get_value_by_key(type_id, key, SequenceNumber::MAX).unwrap());
    }
    drop(db);

    // RocksDB, read straight from disk: [vertex][inverted sequence number][operation] -> value
    let keyspace = encoding::graph::thing::vertex_attribute::AttributeVertex::keyspace_for_category(
        encoding::value::value_type::ValueTypeCategory::Vector,
    );
    let prefix = encoding::graph::thing::vertex_attribute::VectorAttributeID::key_prefix(type_id);
    let rocks = db_path.join("storage").join(storage::keyspace::KeyspaceSet::name(&keyspace));
    let rocks = rocksdb::DB::open_for_read_only(&rocksdb::Options::default(), rocks, false).unwrap();
    let mut versions = Vec::new();
    for entry in rocks.iterator(rocksdb::IteratorMode::Start) {
        let (key, value) = entry.unwrap();
        if !key.starts_with(&prefix) {
            continue;
        }
        let (vertex, suffix) = key.split_at(key.len() - 9);
        let sequence_number = !u64::from_be_bytes(suffix[..8].try_into().unwrap());
        let operation = if suffix[8] == 0 { "Insert" } else { "Delete" };
        println!("rocksdb  {vertex:02x?} @{sequence_number} {operation} value={value:02x?}");
        versions.push((u64::from_be_bytes(vertex[4..].try_into().unwrap()), operation, value.len()));
    }
    assert_eq!(versions, vec![(key_1, "Delete", 0), (key_1, "Insert", 0), (key_2, "Insert", 0)]);
}
