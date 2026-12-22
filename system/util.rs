/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

pub mod transaction_util {
    use std::sync::Arc;

    use concept::{thing::thing_manager::ThingManager, type_::type_manager::TypeManager};
    use database::{
        Database,
        transaction::{
            CommitIntent, DataCommitError, SchemaCommitError, SchemaCommitIntent, TransactionRead, TransactionSchema,
            TransactionWrite,
        },
    };
    use function::function_manager::FunctionManager;
    use options::TransactionOptions;
    use primitive::either::Either;
    use query::query_manager::QueryManager;
    use resource::profile::TransactionProfile;
    use storage::{
        durability_client::WALClient,
        snapshot::{ReadSnapshot, SchemaSnapshot, WriteSnapshot},
    };

    pub struct TransactionManagers {
        pub type_manager: Arc<TypeManager>,
        pub thing_manager: Arc<ThingManager>,
        pub function_manager: Arc<FunctionManager>,
        pub query_manager: Arc<QueryManager>,
    }

    #[derive(Debug)]
    pub struct TransactionUtil {
        database: Arc<Database<WALClient>>,
    }

    impl TransactionUtil {
        pub fn new(database: Arc<Database<WALClient>>) -> Self {
            TransactionUtil { database }
        }

        pub fn schema_transaction<T>(
            &self,
            fn_: impl Fn(&mut SchemaSnapshot<WALClient>, &TypeManager, &ThingManager, &FunctionManager, &QueryManager) -> T,
        ) -> (TransactionProfile, Result<SchemaCommitIntent<WALClient>, SchemaCommitError>) {
            let TransactionSchema {
                snapshot,
                type_manager,
                thing_manager,
                function_manager,
                query_manager,
                database,
                transaction_options,
                profile,
            } = TransactionSchema::open(self.database.clone(), TransactionOptions::default()).unwrap(); // TODO
            let mut snapshot: SchemaSnapshot<WALClient> =
                Arc::try_unwrap(snapshot).unwrap_or_else(|_| panic!("Expected unique ownership of snapshot"));
            let _result = fn_(&mut snapshot, &type_manager, &thing_manager, &function_manager, &query_manager);
            let tx = TransactionSchema::from_parts(
                Arc::new(snapshot),
                type_manager,
                thing_manager,
                function_manager,
                query_manager,
                database,
                transaction_options,
                profile,
            );
            let (profile, result) = tx.finalise();
            (profile, result)
        }

        pub fn read_transaction<T>(
            &self,
            fn_: impl FnOnce(Arc<ReadSnapshot<WALClient>>, TransactionManagers) -> T,
        ) -> T {
            let TransactionRead {
                snapshot,
                type_manager,
                thing_manager,
                function_manager,
                query_manager,
                database: _database_guard, // Keep the database alive for the duration of the read.
                ..
            } = TransactionRead::open(self.database.clone(), TransactionOptions::default()).unwrap(); // TODO
            fn_(snapshot, TransactionManagers { type_manager, thing_manager, function_manager, query_manager })
        }

        pub fn write_transaction<T, E>(
            &self,
            fn_: impl FnOnce(WriteSnapshot<WALClient>, TransactionManagers) -> (Result<T, E>, WriteSnapshot<WALClient>),
        ) -> Result<T, Either<E, DataCommitError>> {
            let TransactionWrite {
                snapshot,
                type_manager,
                thing_manager,
                function_manager,
                query_manager,
                database,
                transaction_options,
                profile,
            } = TransactionWrite::open(self.database.clone(), TransactionOptions::default()).unwrap();
            let txn_managers = TransactionManagers {
                type_manager: type_manager.clone(),
                thing_manager: thing_manager.clone(),
                function_manager: function_manager.clone(),
                query_manager: query_manager.clone(),
            };
            let snapshot =
                Arc::try_unwrap(snapshot).unwrap_or_else(|_| panic!("Expected unique ownership of snapshot"));
            let (result, snapshot) = fn_(snapshot, txn_managers);
            let fn_return = result.map_err(Either::First)?;

            let tx = TransactionWrite::from_parts(
                Arc::new(snapshot),
                type_manager,
                thing_manager,
                function_manager,
                query_manager,
                database,
                transaction_options,
                profile,
            );
            let (mut profile, finalise_result) = tx.finalise();
            let commit_result = finalise_result.and_then(|intent| intent.commit(profile.commit_profile()));
            profile.commit_profile().end();
            commit_result.map_err(Either::Second)?;
            Ok(fn_return)
        }
    }
}

pub mod query_util {
    use std::{collections::HashMap, sync::Arc};

    use answer::variable_value::VariableValue;
    use executor::{
        ExecutionInterrupt,
        pipeline::stage::{ExecutionContext, StageIterator},
    };
    use query::{error::QueryError, given_rows::GivenRowsSimple};
    use storage::{
        durability_client::WALClient,
        snapshot::{ReadSnapshot, WriteSnapshot},
    };
    use typeql::query::Pipeline;

    use crate::util::{answer_util::collect_answer, transaction_util::TransactionManagers};

    pub fn execute_read_pipeline(
        snapshot: Arc<ReadSnapshot<WALClient>>,
        txn_managers: &TransactionManagers,
        pipeline: Pipeline,
        source_query: &str,
    ) -> Result<Vec<HashMap<String, VariableValue<'static>>>, Box<QueryError>> {
        execute_read_pipeline_with_given(snapshot, txn_managers, pipeline, source_query, None)
    }

    pub fn execute_write_pipeline(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TransactionManagers,
        pipeline: Pipeline,
        source_query: &str,
    ) -> (Result<Vec<HashMap<String, VariableValue<'static>>>, Box<QueryError>>, WriteSnapshot<WALClient>) {
        execute_write_pipeline_with_given(snapshot, txn_managers, pipeline, source_query, None)
    }

    pub fn execute_read_pipeline_with_given(
        snapshot: Arc<ReadSnapshot<WALClient>>,
        txn_managers: &TransactionManagers,
        pipeline: Pipeline,
        source_query: &str,
        given_rows: Option<GivenRowsSimple>,
    ) -> Result<Vec<HashMap<String, VariableValue<'static>>>, Box<QueryError>> {
        let prepared_pipeline = txn_managers.query_manager.prepare_read_pipeline(
            snapshot,
            &txn_managers.type_manager,
            txn_managers.thing_manager.clone(),
            txn_managers.function_manager.clone(),
            &pipeline,
            given_rows,
            source_query,
            None,
        )?;
        let named_outputs = prepared_pipeline.rows_positions().unwrap().clone();
        let to_error = |typedb_source| {
            Box::new(QueryError::ReadPipelineExecution { source_query: source_query.to_string(), typedb_source })
        };
        let batch = match prepared_pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()) {
            Ok((iterator, _)) => iterator.collect_owned().map_err(to_error)?,
            Err((typedb_source, _)) => return Err(to_error(typedb_source)),
        };
        Ok(collect_answer(batch, named_outputs))
    }

    fn unwrap_snapshot(snapshot: Arc<WriteSnapshot<WALClient>>) -> WriteSnapshot<WALClient> {
        Arc::try_unwrap(snapshot).unwrap_or_else(|_| panic!("Expected unique ownership of snapshot"))
    }

    pub fn execute_write_pipeline_with_given(
        snapshot: WriteSnapshot<WALClient>,
        txn_managers: &TransactionManagers,
        pipeline: Pipeline,
        source_query: &str,
        given_rows: Option<GivenRowsSimple>,
    ) -> (Result<Vec<HashMap<String, VariableValue<'static>>>, Box<QueryError>>, WriteSnapshot<WALClient>) {
        let prepared_pipeline = match txn_managers.query_manager.prepare_write_pipeline(
            snapshot,
            &txn_managers.type_manager,
            txn_managers.thing_manager.clone(),
            txn_managers.function_manager.clone(),
            &pipeline,
            given_rows,
            source_query,
            None,
        ) {
            Ok(pipeline) => pipeline,
            Err((snapshot, err)) => return (Err(err), snapshot),
        };

        let named_outputs = prepared_pipeline.rows_positions().unwrap().clone();

        let (result_as_batch, snapshot) =
            match prepared_pipeline.into_rows_iterator(ExecutionInterrupt::new_uninterruptible()) {
                Ok((iterator, ExecutionContext { snapshot, .. })) => (iterator.collect_owned(), snapshot),
                Err((typedb_source, ExecutionContext { snapshot, .. })) => {
                    return (
                        Err(Box::new(QueryError::WritePipelineExecution {
                            source_query: source_query.to_string(),
                            typedb_source,
                        })),
                        unwrap_snapshot(snapshot),
                    );
                }
            };

        let snapshot = unwrap_snapshot(snapshot);
        match result_as_batch {
            Ok(batch) => (Ok(collect_answer(batch, named_outputs)), snapshot),
            Err(typedb_source) => (
                Err(Box::new(QueryError::WritePipelineExecution {
                    source_query: source_query.to_string(),
                    typedb_source,
                })),
                snapshot,
            ),
        }
    }
}

pub mod answer_util {
    use std::collections::HashMap;

    use answer::variable_value::VariableValue;
    use compiler::VariablePosition;
    use encoding::value::value::Value;
    use executor::batch::Batch;
    use lending_iterator::LendingIterator;
    use resource::profile::StorageCounters;
    use storage::{durability_client::WALClient, snapshot::ReadSnapshot};

    use crate::util::transaction_util::TransactionManagers;

    pub fn collect_answer(
        batch: Batch,
        selected_outputs: HashMap<String, VariablePosition>,
    ) -> Vec<HashMap<String, VariableValue<'static>>> {
        batch
            .into_iterator_mut()
            .map_static(move |row| {
                let answer_map: HashMap<String, VariableValue<'static>> = selected_outputs
                    .iter()
                    .map(|(v, p)| (v.clone().to_owned(), row.get(*p).clone().into_owned()))
                    .collect::<HashMap<_, _>>();
                answer_map
            })
            .collect::<Vec<HashMap<String, VariableValue<'static>>>>()
    }

    pub fn get_value<'a>(
        snapshot: &ReadSnapshot<WALClient>,
        txn_managers: &TransactionManagers,
        row: &'a HashMap<String, VariableValue>,
        var: &str,
    ) -> Value<'a> {
        let var_ = row.get(var).unwrap();
        let attr = var_.as_thing().as_attribute();
        attr.get_value(snapshot, &txn_managers.thing_manager, StorageCounters::DISABLED).unwrap()
    }

    pub fn get_string(
        snapshot: &ReadSnapshot<WALClient>,
        txn_managers: &TransactionManagers,
        row: &HashMap<String, VariableValue>,
        var: &str,
    ) -> String {
        get_value(snapshot, txn_managers, row, var).unwrap_string().to_string()
    }
}
