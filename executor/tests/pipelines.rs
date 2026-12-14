/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{collections::HashMap, iter, sync::Arc};

use compiler::VariablePosition;
use concept::{thing::thing_manager::ThingManager, type_::type_manager::TypeManager};
use encoding::{
    graph::definition::definition_key_generator::DefinitionKeyGenerator,
    value::{label::Label, value::Value},
};
use executor::{
    ExecutionInterrupt,
    batch::Batch,
    pipeline::{
        PipelineExecutionError,
        stage::{ExecutionContext, StageIterator},
    },
    row::MaybeOwnedRow,
};
use function::function_manager::FunctionManager;
use itertools::Either;
use lending_iterator::LendingIterator;
use query::{given_rows::GivenRowsSimple, query_cache::QueryCache, query_manager::QueryManager};
use resource::profile::{CommitProfile, StorageCounters};
use storage::{MVCCStorage, durability_client::WALClient, snapshot::CommittableSnapshot};
use test_utils::{TempDir, assert_matches};
use test_utils_concept::{load_managers, setup_concept_storage};
use test_utils_encoding::create_core_storage;

const AGE_LABEL: Label = Label::new_static("age");
const MEMBERSHIP_LABEL: Label = Label::new_static("membership");

struct Context {
    storage: Arc<MVCCStorage<WALClient>>,
    type_manager: Arc<TypeManager>,
    thing_manager: Arc<ThingManager>,
    function_manager: Arc<FunctionManager>,
    query_manager: QueryManager,
    _tmp_dir: TempDir,
}

fn setup_common() -> Context {
    let (_tmp_dir, mut storage) = create_core_storage();
    setup_concept_storage(&mut storage);

    let (type_manager, thing_manager) = load_managers(storage.clone(), None);
    let function_manager = Arc::new(FunctionManager::new(Arc::new(DefinitionKeyGenerator::new()), None));
    let query_manager = QueryManager::new(None);
    let schema = r#"
    define
        attribute age value integer;
        attribute name value string;
        entity person owns age @card(0..), owns name @card(0..), plays membership:member;
        entity organisation plays membership:group;
        relation membership relates member, relates group;
    "#;
    let mut snapshot = storage.clone().open_snapshot_schema();
    let define = typeql::parse_query(schema).unwrap().into_structure().into_schema();
    query_manager
        .execute_schema(&mut snapshot, &type_manager, &thing_manager, &function_manager, &define, schema, None)
        .unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    // reload to obtain latest vertex generators and statistics entries
    let (type_manager, thing_manager) = load_managers(storage.clone(), None);
    let query_manager = QueryManager::new(Some(Arc::new(QueryCache::new())));
    Context { _tmp_dir, storage, type_manager, function_manager, query_manager, thing_manager }
}

fn run_read_query(
    context: &Context,
    query: &str,
) -> Result<(Vec<MaybeOwnedRow<'static>>, HashMap<String, VariablePosition>), Box<PipelineExecutionError>> {
    let snapshot = Arc::new(context.storage.clone().open_snapshot_read());
    let match_ = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_read_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &match_,
            None::<GivenRowsSimple>,
            query,
            None,
        )
        .unwrap();
    let rows_positions = pipeline.rows_positions().unwrap().clone();
    let (iterator, _) = pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();

    let result: Result<Vec<MaybeOwnedRow<'static>>, Box<PipelineExecutionError>> = iterator
        .map_static(|row| row.map(|row| row.into_owned()).map_err(|err| err.clone()))
        .into_iter()
        .flat_map(|res| match res {
            Ok(row) => {
                let multiplicity = row.multiplicity() as usize;
                Either::Left(iter::repeat_n(Ok(row), multiplicity))
            }
            Err(_) => Either::Right(iter::once(res)),
        })
        .collect();

    result.map(move |rows| (rows, rows_positions))
}

fn run_write_query(
    context: &Context,
    query: &str,
) -> Result<(Vec<MaybeOwnedRow<'static>>, HashMap<String, VariablePosition>), Box<PipelineExecutionError>> {
    let snapshot = context.storage.clone().open_snapshot_write();
    let query_as_pipeline = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &query_as_pipeline,
            None::<GivenRowsSimple>,
            query,
            None,
        )
        .unwrap();
    let rows_positions = pipeline.rows_positions().unwrap().clone();
    let (iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    let result: Result<Vec<MaybeOwnedRow<'static>>, Box<PipelineExecutionError>> =
        iterator.map_static(|row| row.map(|row| row.into_owned()).map_err(|err| err.clone())).collect();
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();
    result.map(move |rows| (rows, rows_positions))
}

fn run_write_query_unprofiled(context: &Context, query_str: &str) -> Batch {
    let snapshot = context.storage.clone().open_snapshot_write();
    let query = typeql::parse_query(query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &query,
            None::<GivenRowsSimple>,
            query_str,
            // Profiling a write stage with a nested block fails a debug assertion in `build_profiles_recursive`.
            Some(false),
        )
        .unwrap();
    let (iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    let rows = iterator.collect_owned().unwrap();
    Arc::into_inner(snapshot).unwrap().commit(&mut CommitProfile::disabled()).unwrap();
    rows
}

#[test]
fn test_insert() {
    let context = setup_common();
    let snapshot = context.storage.clone().open_snapshot_write();
    let query_str = "insert $p isa person, has age 10;";
    let query = typeql::parse_query(query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager,
            &query,
            None::<GivenRowsSimple>,
            query_str,
            None,
        )
        .unwrap();

    let (mut iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    assert_matches!(iterator.next(), Some(Ok(_)));
    assert_matches!(iterator.next(), None);
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let snapshot = context.storage.clone().open_snapshot_read();
    let age_type = context.type_manager.get_attribute_type(&snapshot, &AGE_LABEL).unwrap().unwrap();
    let attr_age_10 = context
        .thing_manager
        .get_attribute_with_value(&snapshot, age_type, Value::Integer(10), StorageCounters::DISABLED)
        .unwrap()
        .unwrap();
    assert_eq!(1, attr_age_10.get_owners(&snapshot, &context.thing_manager, StorageCounters::DISABLED).count());
}

#[test]
fn test_insert_insert() {
    let context = setup_common();
    let snapshot = context.storage.clone().open_snapshot_write();
    let query_str = r#"
    insert
        $p isa person, has age 10;
        $org isa organisation;
    insert
        (group: $org, member: $p) isa membership;
    "#;
    let query = typeql::parse_query(query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager,
            &query,
            None::<GivenRowsSimple>,
            query_str,
            None,
        )
        .unwrap();

    let (mut iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    while iterator.next().is_some() {}
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let snapshot = context.storage.clone().open_snapshot_read();
    let membership_type = context.type_manager.get_relation_type(&snapshot, &MEMBERSHIP_LABEL).unwrap().unwrap();
    assert_eq!(
        Iterator::count(context.thing_manager.get_relations_in(&snapshot, membership_type, StorageCounters::DISABLED)),
        1
    );
}

#[test]
fn test_match() {
    let context = setup_common();
    let snapshot = context.storage.clone().open_snapshot_write();
    let query_str = r#"
       insert
       $p isa person, has age 10, has name 'John';
       $q isa person, has age 20, has name 'Alice';
       $r isa person, has age 30, has name 'Harry';
   "#;
    let query = typeql::parse_query(query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &query,
            None::<GivenRowsSimple>,
            query_str,
            None,
        )
        .unwrap();
    let (iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    let _ = iterator.count();
    // must consume iterator to ensure operation completed
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let snapshot = Arc::new(context.storage.open_snapshot_read());
    let query = "match $p isa person;";
    let match_ = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_read_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &match_,
            None::<GivenRowsSimple>,
            query,
            None,
        )
        .unwrap();
    let (iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    let batch = iterator.collect_owned().unwrap();
    assert_eq!(batch.len(), 3);

    let query = "match $person isa person, has name 'John', has age $age;";
    let match_ = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_read_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &match_,
            None::<GivenRowsSimple>,
            query,
            None,
        )
        .unwrap();
    let (iterator, ExecutionContext { .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    let batch = iterator.collect_owned().unwrap();
    assert_eq!(batch.len(), 1);
}

#[test]
fn test_match_match() {
    let context = setup_common();
    let snapshot = context.storage.clone().open_snapshot_write();
    let query_str = r#"
       insert
       $p isa person, has age 10, has name 'John';
       $q isa person, has age 20, has name 'Alice';
       $r isa person, has age 30, has name 'Harry';
   "#;
    let query = typeql::parse_query(query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &query,
            None::<GivenRowsSimple>,
            query_str,
            None,
        )
        .unwrap();
    let (iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    let _ = iterator.count();
    // must consume iterator to ensure operation completed
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let snapshot = Arc::new(context.storage.open_snapshot_read());
    let query = "
        match $p isa person;
        match $p has age $a;
    ";
    let match_ = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_read_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &match_,
            None::<GivenRowsSimple>,
            query,
            None,
        )
        .unwrap();
    let (iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    let batch = iterator.collect_owned().unwrap();
    assert_eq!(batch.len(), 3);

    let query = "match $person isa person, has name 'John', has age $age;";
    let match_ = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_read_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &match_,
            None::<GivenRowsSimple>,
            query,
            None,
        )
        .unwrap();
    let (iterator, ExecutionContext { .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    let batch = iterator.collect_owned().unwrap();
    assert_eq!(batch.len(), 1);
}

#[test]
fn test_match_delete_has() {
    let context = setup_common();
    let snapshot = context.storage.clone().open_snapshot_write();
    let insert_query_str = "insert $p isa person, has age 10;";
    let insert_query = typeql::parse_query(insert_query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &insert_query,
            None::<GivenRowsSimple>,
            insert_query_str,
            None,
        )
        .unwrap();
    let (mut iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();

    assert_matches!(iterator.next(), Some(Ok(_)));
    assert_matches!(iterator.next(), None);
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    {
        let snapshot = context.storage.clone().open_snapshot_read();
        let age_type = context.type_manager.get_attribute_type(&snapshot, &AGE_LABEL).unwrap().unwrap();
        let attr_age_10 = context
            .thing_manager
            .get_attribute_with_value(&snapshot, age_type, Value::Integer(10), StorageCounters::DISABLED)
            .unwrap()
            .unwrap();
        assert_eq!(1, attr_age_10.get_owners(&snapshot, &context.thing_manager, StorageCounters::DISABLED).count());
    }

    let snapshot = context.storage.clone().open_snapshot_write();
    let delete_query_str = r#"
        match $p isa person, has age $a;
        delete has $a of $p;
    "#;

    let delete_query = typeql::parse_query(delete_query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &delete_query,
            None::<GivenRowsSimple>,
            delete_query_str,
            None,
        )
        .unwrap();

    let (mut iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    assert_matches!(iterator.next(), Some(Ok(_)));
    assert_matches!(iterator.next(), None);
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    {
        let snapshot = context.storage.clone().open_snapshot_read();
        let age_type = context.type_manager.get_attribute_type(&snapshot, &AGE_LABEL).unwrap().unwrap();
        let attr_age_10 = context
            .thing_manager
            .get_attribute_with_value(&snapshot, age_type, Value::Integer(10), StorageCounters::DISABLED)
            .unwrap()
            .unwrap();
        assert_eq!(0, attr_age_10.get_owners(&snapshot, &context.thing_manager, StorageCounters::DISABLED).count());
    }
}

#[test]
fn test_insert_match_insert() {
    let context = setup_common();
    let snapshot = context.storage.clone().open_snapshot_write();
    let query_str = r#"
       insert
       $p isa person, has age 10, has name 'John';
       $q isa person, has age 20, has name 'Alice';
       $r isa person, has age 30, has name 'Harry';
   "#;
    let query = typeql::parse_query(query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &query,
            None::<GivenRowsSimple>,
            query_str,
            None,
        )
        .unwrap();
    let (iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    let _ = iterator.count();
    // must consume iterator to ensure operation completed
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let snapshot = context.storage.clone().open_snapshot_write();
    let query_str = r#"
    insert
        $org isa organisation;
    match
        $p isa person, has age 10;
    insert
        (group: $org, member: $p) isa membership;
    "#;

    let query = typeql::parse_query(query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &query,
            None::<GivenRowsSimple>,
            query_str,
            None,
        )
        .unwrap();

    let (mut iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();
    while iterator.next().is_some() {}
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let snapshot = context.storage.clone().open_snapshot_read();
    let membership_type = context.type_manager.get_relation_type(&snapshot, &MEMBERSHIP_LABEL).unwrap().unwrap();
    assert_eq!(
        Iterator::count(context.thing_manager.get_relations_in(&snapshot, membership_type, StorageCounters::DISABLED)),
        1
    );
}

// https://github.com/typedb/typedb/issues/8102
#[test]
fn test_try_links_with_empty_optional_player() {
    let context = setup_common();
    run_write_query_unprofiled(&context, "insert $p isa person; $m isa membership, links (member: $p);");

    let cases = [
        "match try { $m isa membership; }; try { $o isa organisation; }; insert try { $m links (group: $o); };",
        "match try { $m isa membership; }; try { $o isa organisation; }; delete try { links (group: $o) of $m; };",
        "match try { $m isa membership; }; try { $o isa organisation; }; update try { $m links (group: $o); };",
    ];
    for query in cases {
        assert_eq!(run_write_query_unprofiled(&context, query).len(), 1, "{query}");
    }
    let linked = "match $m isa membership, links (group: $o);";
    assert_eq!(run_write_query_unprofiled(&context, linked).len(), 0);

    run_write_query_unprofiled(&context, "insert $o isa organisation;");
    assert_eq!(run_write_query_unprofiled(&context, cases[0]).len(), 1);
    assert_eq!(run_write_query_unprofiled(&context, linked).len(), 1);
}

#[test]
fn test_try_has_with_empty_optional_attribute() {
    let context = setup_common();
    run_write_query_unprofiled(&context, "insert $p isa person;");

    let cases = [
        "match try { $p isa person; }; try { $n isa name; }; insert try { $p has $n; };",
        "match try { $p isa person; }; try { $n isa name; }; delete try { has $n of $p; };",
    ];
    for query in cases {
        assert_eq!(run_write_query_unprofiled(&context, query).len(), 1, "{query}");
    }
}

#[test]
fn test_match_sort() {
    let context = setup_common();
    let snapshot = context.storage.clone().open_snapshot_write();
    let insert_query_str = "insert $p isa person, has age 1, has age 2, has age 3, has age 4;";
    let insert_query = typeql::parse_query(insert_query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &insert_query,
            None::<GivenRowsSimple>,
            insert_query_str,
            None,
        )
        .unwrap();
    let (mut iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();

    assert_matches!(iterator.next(), Some(Ok(_)));
    assert_matches!(iterator.next(), None);
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let snapshot = Arc::new(context.storage.open_snapshot_read());
    let query = "match $age isa age; sort $age desc;";
    let match_ = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_read_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &match_,
            None::<GivenRowsSimple>,
            query,
            None,
        )
        .unwrap();
    let named_outputs = pipeline.rows_positions().unwrap().clone();
    let (iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();

    let batch = iterator.collect_owned().unwrap();
    assert_eq!(batch.len(), 4);
    let pos = named_outputs["age"];
    let batch_iter = batch.into_iterator_mut();
    let values = batch_iter
        .map_static(move |res| {
            res.get(pos)
                .as_thing()
                .as_attribute()
                .get_value(&*snapshot, &context.thing_manager, StorageCounters::DISABLED)
                .clone()
                .unwrap()
                .unwrap_integer()
        })
        .collect::<Vec<_>>();
    assert_eq!([4, 3, 2, 1], values.as_slice());
}

#[test]
fn test_select() {
    let context = setup_common();
    let snapshot = context.storage.clone().open_snapshot_write();
    let insert_query_str = r#"insert
        $p1 isa person, has name "Alice", has age 1;
        $p2 isa person, has name "Bob", has age 2;"#;
    let insert_query = typeql::parse_query(insert_query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &insert_query,
            None::<GivenRowsSimple>,
            insert_query_str,
            None,
        )
        .unwrap();
    let (mut iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();

    assert_matches!(iterator.next(), Some(Ok(_)));
    assert_matches!(iterator.next(), None);
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    {
        let snapshot = Arc::new(context.storage.clone().open_snapshot_read());
        let query = "match $p isa person, has name \"Alice\", has age $age;";
        let match_ = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
        let pipeline = context
            .query_manager
            .prepare_read_pipeline(
                snapshot,
                &context.type_manager,
                context.thing_manager.clone(),
                context.function_manager.clone(),
                &match_,
                None::<GivenRowsSimple>,
                query,
                None,
            )
            .unwrap();
        let named_outputs = pipeline.rows_positions().unwrap();
        assert!(named_outputs.contains_key("age"));
        assert!(named_outputs.contains_key("p"));
    }
    {
        let snapshot = Arc::new(context.storage.clone().open_snapshot_read());
        let query = "match $p isa person, has name \"Alice\", has age $age; select $age;";
        let match_ = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
        let pipeline = context
            .query_manager
            .prepare_read_pipeline(
                snapshot,
                &context.type_manager,
                context.thing_manager.clone(),
                context.function_manager.clone(),
                &match_,
                None::<GivenRowsSimple>,
                query,
                None,
            )
            .unwrap();
        let named_outputs = pipeline.rows_positions().unwrap();
        assert!(named_outputs.contains_key("age"));
        assert!(!named_outputs.contains_key("p"));
    }
}

#[test]
fn test_require() {
    let context = setup_common();
    let snapshot = context.storage.clone().open_snapshot_write();
    let insert_query_str = r#"insert
        $p1 isa person, has name "Alice", has age 1;
        $p2 isa person, has name "Bob", has age 2;"#;
    let insert_query = typeql::parse_query(insert_query_str).unwrap().into_structure().into_pipeline();
    let pipeline = context
        .query_manager
        .prepare_write_pipeline(
            snapshot,
            &context.type_manager,
            context.thing_manager.clone(),
            context.function_manager.clone(),
            &insert_query,
            None::<GivenRowsSimple>,
            insert_query_str,
            None,
        )
        .unwrap();
    let (mut iterator, ExecutionContext { snapshot, .. }) =
        pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();

    assert_matches!(iterator.next(), Some(Ok(_)));
    assert_matches!(iterator.next(), None);
    let snapshot = Arc::into_inner(snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    {
        let snapshot = Arc::new(context.storage.clone().open_snapshot_read());
        let query = "match $p isa person, has name \"Alice\", has age $age; require $age;";
        let match_ = typeql::parse_query(query).unwrap().into_structure().into_pipeline();
        let pipeline = context
            .query_manager
            .prepare_read_pipeline(
                snapshot,
                &context.type_manager,
                context.thing_manager.clone(),
                context.function_manager.clone(),
                &match_,
                None::<GivenRowsSimple>,
                query,
                None,
            )
            .unwrap();
        let named_outputs = pipeline.rows_positions().unwrap();
        assert!(named_outputs.contains_key("age"));
        assert!(named_outputs.contains_key("p"));
    }
}

#[test]
fn distinct_after_disjunction() {
    // Regression against #8062
    let context = setup_common();
    run_write_query(&context, r#"insert $p isa person, has name "Alice", has age 1;"#).unwrap();

    let query = r#"
        match
            $p isa person;
            { $p has name $x; } or { $p has age $x; };
        select $p;
    "#;
    let (rows, _positions) = run_read_query(&context, query).unwrap();
    assert_eq!(rows.len(), 2);

    let query = format!("{query} distinct;");
    let (rows, _positions) = run_read_query(&context, &query).unwrap();
    assert_eq!(rows.len(), 1);
}
