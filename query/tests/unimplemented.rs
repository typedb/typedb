/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{collections::HashMap, sync::Arc};

use compiler::VariablePosition;
use concept::{error::ConceptReadError, thing::thing_manager::ThingManager, type_::type_manager::TypeManager};
use encoding::graph::definition::definition_key_generator::DefinitionKeyGenerator;
use error::{TypeDBError, UnimplementedFeature};
use executor::{
    ExecutionInterrupt,
    pipeline::{PipelineExecutionError, stage::ExecutionContext},
    row::MaybeOwnedRow,
};
use function::function_manager::FunctionManager;
use ir::RepresentationError;
use itertools::Either;
use lending_iterator::LendingIterator;
use query::{error::QueryError, given_rows::GivenRowsSimple, query_cache::QueryCache, query_manager::QueryManager};
use resource::profile::CommitProfile;
use storage::{MVCCStorage, durability_client::WALClient, snapshot::CommittableSnapshot};
use test_utils::TempDir;
use test_utils_concept::{load_managers, setup_concept_storage};
use test_utils_encoding::create_core_storage;

struct Context {
    storage: Arc<MVCCStorage<WALClient>>,
    type_manager: Arc<TypeManager>,
    thing_manager: Arc<ThingManager>,
    function_manager: Arc<FunctionManager>,
    query_manager: QueryManager,
    _tmp_dir: TempDir,
}

fn setup_common(schema: &str) -> Context {
    let (_tmp_dir, mut storage) = create_core_storage();
    setup_concept_storage(&mut storage);

    let (type_manager, thing_manager) = load_managers(storage.clone(), None);
    let function_manager = Arc::new(FunctionManager::new(Arc::new(DefinitionKeyGenerator::new()), None));
    let query_manager = QueryManager::new(None);

    let mut snapshot = storage.clone().open_snapshot_schema();
    let define = typeql::parse_query(schema).unwrap().into_structure().into_schema();
    query_manager
        .execute_schema(&mut snapshot, &type_manager, &thing_manager, &function_manager, &define, schema, None)
        .unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let query_manager = QueryManager::new(Some(Arc::new(QueryCache::new())));
    // reload to obtain latest vertex generators and statistics entries
    let (type_manager, thing_manager) = load_managers(storage.clone(), None);
    Context { _tmp_dir, storage, type_manager, function_manager, query_manager, thing_manager }
}

fn run_read_query(
    context: &Context,
    query: &str,
) -> Result<
    (Vec<MaybeOwnedRow<'static>>, HashMap<String, VariablePosition>),
    Either<Box<QueryError>, Box<PipelineExecutionError>>,
> {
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
        .map_err(|query_error| Either::Left(query_error))?;
    let rows_positions = pipeline.rows_positions().unwrap().clone();
    let (iterator, _) = pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()).unwrap();

    let result: Result<Vec<MaybeOwnedRow<'static>>, Box<PipelineExecutionError>> =
        iterator.map_static(|row| row.map(|row| row.into_owned()).map_err(|err| err.clone())).collect();

    result.map(move |rows| (rows, rows_positions)).map_err(|exec_err| Either::Right(exec_err))
}

#[test]
fn attribute_comparison_rejects_incompatible_literal_type() {
    let context = setup_common("define attribute isbn-13 value string; entity book owns isbn-13;");
    run_write_query(&context, r#"insert $book isa book, has isbn-13 "9780679425601";"#).unwrap();
    let (rows, _) = run_read_query(&context, r#"match $book isa book, has isbn-13 "9780679425601";"#).unwrap();
    assert_eq!(rows.len(), 1);
    let query = "match $book isa book, has isbn-13 9780679425601;";
    match run_read_query(&context, query) {
        Err(Either::Left(error)) => {
            let diagnostic = error.stack_trace().join("\n");
            assert!(diagnostic.contains("[INF11]"), "{diagnostic}");
            assert!(diagnostic.contains("isbn-13 (string)") && diagnostic.contains("[integer]"), "{diagnostic}");
        }
        Err(Either::Right(error)) => panic!("expected a type-inference error, got {error:?}"),
        Ok(_) => panic!("expected a type-inference error, but the query succeeded"),
    }
}

#[test]
fn comparisons_prune_attribute_types_before_compiling_expressions() {
    let context = setup_common(
        "define attribute price value integer; attribute name value string; entity book owns price, owns name;",
    );
    run_write_query(&context, r#"insert $book isa book, has price 1, has name "book";"#).unwrap();
    let query = "match $book isa book, has $attribute; let $one = 1; $attribute == $one; let $sum = $attribute + 1;";
    let (rows, _) = run_read_query(&context, query).unwrap();
    assert_eq!(rows.len(), 1);
}

#[test]
fn comparison_rejects_incompatible_computed_values() {
    let context = setup_common("define entity book;");
    let query = r#"match let $number = 1; let $text = "book"; $number == $text;"#;
    let Err(Either::Left(error)) = run_read_query(&context, query) else {
        panic!("expected a type-inference error");
    };
    let diagnostic = error.stack_trace().join("\n");
    assert!(diagnostic.contains("[INF6]"), "{diagnostic}");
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
    let snapshot = Arc::into_inner(snapshot).unwrap();
    let result: Result<Vec<MaybeOwnedRow<'static>>, Box<PipelineExecutionError>> =
        iterator.map_static(|row| row.map(|row| row.into_owned()).map_err(|err| err.clone())).collect();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();
    result.map(move |rows| (rows, rows_positions))
}

#[test]
fn illegal_stages_in_function() {
    let custom_schema = r#"define
        entity person;
    "#;
    let context = setup_common(custom_schema);

    {
        let query = r#"
        with
        fun with_require() -> { integer }:
        match
          let $x = 1;
          let $y = $x + 1;
        require $y;
        return {$y};

        match
            let $two in with_require();
        "#;
        let Either::Right(err) = run_read_query(&context, query).unwrap_err() else { unreachable!() };
        match &err.as_ref() {
            PipelineExecutionError::InitialisingMatchIterator { typedb_source: source } => {
                assert!(matches!(
                    source.as_ref(),
                    ConceptReadError::UnimplementedFunctionality {
                        functionality: error::UnimplementedFeature::PipelineStageInFunction(_)
                    }
                ))
            }
            _ => Err(err).unwrap(),
        }
    }
}

#[test]
fn structs_lists_optionals() {
    let custom_schema = r#"define
        entity person;
        relation friendship, relates persons[], relates person;
        person plays friendship:person,
            plays friendship:persons;
    "#;
    let context = setup_common(custom_schema);

    {
        let query = r#"
        match
            let $z = [1, 2, 3];
        "#;
        run_read_query(&context, query).unwrap_err();
    }

    {
        let query = r#"
        match
            $f isa friendship(persons[]: $pl);
        "#;
        let Either::Left(err) = run_read_query(&context, query).unwrap_err() else { unreachable!() };
        check_unimplemented_language_feature(&err, &error::UnimplementedFeature::Lists);
    }
}

fn check_unimplemented_language_feature(err: &QueryError, expected: &UnimplementedFeature) {
    match &err {
        QueryError::Representation { typedb_source, .. } => match typedb_source.as_ref() {
            RepresentationError::UnimplementedLanguageFeature { feature: actual, .. } => assert_eq!(expected, actual),
            _ => Err(err).unwrap(),
        },
        _ => Err(err).unwrap(),
    };
}
