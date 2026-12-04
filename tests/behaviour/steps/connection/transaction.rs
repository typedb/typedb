/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use std::sync::Arc;

use cucumber::gherkin::Step;
use database::{
    Database,
    transaction::{CommitIntent, DataCommitError, SchemaCommitError, TransactionRead, TransactionSchema},
};
use error::TypeDBError;
use futures::{FutureExt, future::join_all};
use itertools::Either;
use macro_rules_attribute::apply;
use options::TransactionOptions;
use params::{self, MayError, check_boolean};
use server::{
    authentication::{Accessor, SystemAccessorProfile},
    error::ArcServerStateError,
    service::TransactionType,
    state::ServerState,
    transaction::Transaction,
};
use storage::durability_client::WALClient;
use test_utils::assert_matches;
use tokio::sync::mpsc::channel;

use crate::{
    ActiveTransaction, Context,
    connection::{BehaviourConnectionTestExecutionError, admin_accessor},
    generic_step, util,
};

async fn server_open_transaction_for_database(
    state: &'_ ServerState,
    accessor: &Accessor,
    tx_name: String,
    database_name: &'_ str,
) -> Result<ActiveTransaction, ArcServerStateError> {
    let (close_sender, _close_receiver) = channel(1);
    let tx_type = match tx_name.as_str() {
        "read" => TransactionType::Read,
        "write" => TransactionType::Write,
        "schema" => TransactionType::Schema,
        _ => unreachable!("Unrecognised transaction type"),
    };

    let db_accessor = state.users().as_database_accessor(accessor, database_name).await?;
    let tx = state
        .transactions()
        .open(&db_accessor, database_name, tx_type, TransactionOptions::default(), close_sender)
        .await?;
    Ok(match tx {
        Transaction::Read(tx) => ActiveTransaction::Read(tx),
        Transaction::Write(tx) => ActiveTransaction::Write(tx),
        Transaction::Schema(tx) => ActiveTransaction::Schema(tx),
    })
}

fn assert_transaction_type_matches(tx: &ActiveTransaction, tx_type: &str) {
    match tx_type {
        "read" => assert_matches!(tx, ActiveTransaction::Read(_)),
        "write" => assert_matches!(tx, ActiveTransaction::Write(_)),
        "schema" => assert_matches!(tx, ActiveTransaction::Schema(_)),
        _ => unreachable!("Unrecognised transaction type"),
    };
}

#[apply(generic_step)]
#[step(expr = "connection open {word} transaction for database: {word}{may_error}")]
pub async fn connection_open_transaction(
    context: &mut Context,
    tx_type: String,
    database_name: String,
    may_error: MayError,
) {
    assert!(context.transaction().is_none(), "Existing transaction must be closed first");
    let accessor = context.active_connection().unwrap();
    let tx_result =
        server_open_transaction_for_database(&context.server_state(), accessor, tx_type, &database_name).await;
    if let Either::Left(tx) = may_error.check(tx_result) {
        context.set_transaction(tx);
    }
}

#[cucumber::when(expr = "connection open transaction(s) for database: {word}, of type:")]
pub async fn connection_open_transactions(context: &mut Context, database_name: String, step: &Step) {
    let state = context.server_state();
    let accessor = context.active_connection().unwrap();
    let mut transactions = vec![];
    for tx_type in util::iter_table(step) {
        transactions.push(
            server_open_transaction_for_database(&state, accessor, tx_type.into(), &database_name).await.unwrap(),
        );
    }
    context.set_concurrent_transactions(transactions);
}

#[cucumber::when(expr = "connection open transaction(s) in parallel for database: {word}, of type:")]
pub async fn connection_open_transactions_in_parallel(context: &mut Context, database_name: String, step: &Step) {
    let state = context.server_state();
    let accessor = context.active_connection().unwrap();
    let transactions: Vec<_> = join_all(util::iter_table(step).map(|tx_type| {
        server_open_transaction_for_database(&state, accessor, tx_type.into(), &database_name)
            .map(|result| result.unwrap())
    }))
    .await;
    context.set_concurrent_transactions(transactions);
}

#[cucumber::then(expr = "transaction is open: {boolean}")]
pub async fn transaction_is_open(context: &mut Context, is_open: params::Boolean) {
    check_boolean!(is_open, context.transaction().is_some());
}

#[cucumber::then(expr = "transactions( in parallel) are open: {boolean}")]
pub async fn transactions_in_parallel_are_open(context: &mut Context, are_open: params::Boolean) {
    check_boolean!(are_open, !context.get_concurrent_transactions().is_empty());
}

#[cucumber::then(expr = "transaction has type: {word}")]
pub async fn transaction_has_type(context: &mut Context, tx_type: String) {
    assert_transaction_type_matches(context.transaction().expect("Expected an active transaction"), &tx_type)
}

#[cucumber::then(expr = "transactions( in parallel) have type:")]
pub async fn transactions_in_parallel_have_type(context: &mut Context, step: &Step) {
    let mut active_transaction_iter = context.get_concurrent_transactions().iter();
    for tx_type in util::iter_table(step) {
        assert_transaction_type_matches(active_transaction_iter.next().unwrap(), tx_type)
    }
    assert!(active_transaction_iter.next().is_none(), "Opened more transactions than tested!")
}

#[apply(generic_step)]
#[step(expr = "transaction commits{may_error}")]
pub async fn transaction_commits(context: &mut Context, may_error: params::MayError) {
    match context.take_transaction() {
        ActiveTransaction::Read(_) => {
            may_error.check::<(), BehaviourConnectionTestExecutionError>(Err(
                BehaviourConnectionTestExecutionError::CannotCommitReadTransaction,
            ));
        }
        ActiveTransaction::Write(tx) => {
            let (mut profile, result) = tx.finalise();
            let result = result.and_then(|intent| intent.commit(profile.commit_profile()));
            if let Either::Right(error) = may_error.check(result) {
                match error {
                    DataCommitError::ConceptWriteErrors { write_errors: errors, .. } => {
                        for error in errors {
                            may_error.check_concept_write_without_read_errors::<()>(&Err(Box::new(error)));
                        }
                    }
                    DataCommitError::ConceptWriteErrorsFirst { typedb_source } => {
                        may_error.check_concept_write_without_read_errors::<()>(&Err(typedb_source));
                    }
                    DataCommitError::SnapshotInUse { .. }
                    | DataCommitError::SnapshotError { .. }
                    | DataCommitError::DurabilityError { .. } => {
                        panic!("Unexpected write commit error: {:?}", error);
                    }
                }
            }
        }
        ActiveTransaction::Schema(tx) => {
            let types_syntax = tx.type_manager.get_types_syntax(tx.snapshot.as_ref()).unwrap();
            let (mut profile, result) = tx.finalise();
            let result = result.and_then(|intent| intent.commit(profile.commit_profile()));
            if let Either::Right(error) = may_error.check(result) {
                match error {
                    SchemaCommitError::ConceptWriteErrors { write_errors: errors, .. } => {
                        for error in errors {
                            may_error.check_concept_write_without_read_errors::<()>(&Err(Box::new(error)));
                        }
                    }
                    SchemaCommitError::ConceptWriteErrorsFirst { typedb_source } => {
                        may_error.check_concept_write_without_read_errors::<()>(&Err(typedb_source));
                    }
                    SchemaCommitError::FunctionError { .. } => {}
                    SchemaCommitError::TypeCacheUpdateError { .. }
                    | SchemaCommitError::StatisticsError { .. }
                    | SchemaCommitError::SnapshotError { .. }
                    | SchemaCommitError::DurabilityError { .. } => {
                        panic!("Unexpected schema commit error: {:?}", error);
                    }
                }
            } else {
                // after each successful schema trasaction, we re-test the schema export/import
                test_schema_export(context, &types_syntax).await;
            }
        }
    }
}

async fn test_schema_export(context: &mut Context, types_syntax: &str) {
    // export, re-import, and export schema and verify that's equal!
    let state = context.server_state();
    if !types_syntax.trim().is_empty() {
        const REIMPORT_DB: &str = "schema_reimport_from_test_tmp";
        state.databases().create(&SystemAccessorProfile::Default, REIMPORT_DB).await.unwrap();
        let reimport = state.databases().get(REIMPORT_DB).await.unwrap().unwrap();
        match execute_schema_transaction(reimport.clone(), types_syntax) {
            Ok(_) => {
                let re_exported_syntax = get_types_syntax(reimport.clone());
                assert_eq!(re_exported_syntax, types_syntax);
                drop(reimport);
                state.databases().delete(&SystemAccessorProfile::Default, REIMPORT_DB).await.unwrap();
            }
            Err(err) => {
                drop(reimport);
                state.databases().delete(&SystemAccessorProfile::Default, REIMPORT_DB).await.unwrap();
                panic!("Failed to execute schema re-import: {}", err);
            }
        }
    }
}

fn execute_schema_transaction(
    reimport: Arc<Database<WALClient>>,
    types_syntax: &str,
) -> Result<(), Box<dyn TypeDBError>> {
    let mut transaction = TransactionSchema::open(reimport, TransactionOptions::default())
        .map_err(|err| Box::new(err) as Box<dyn TypeDBError>)?;
    let schema_define = format!("define\n{}", types_syntax);
    transaction
        .query_manager
        .execute_schema(
            Arc::get_mut(&mut transaction.snapshot).unwrap(),
            &transaction.type_manager,
            &transaction.thing_manager,
            &transaction.function_manager,
            &transaction.rbac_manager,
            &typeql::parse_query(&schema_define)
                .map_err(|err| Box::new(err) as Box<dyn TypeDBError>)?
                .into_structure()
                .into_schema(),
            &schema_define,
            None,
        )
        .map_err(|err| Box::new(err) as Box<dyn TypeDBError>)?;
    let (mut profile, result) = transaction.finalise();
    result
        .and_then(|intent| intent.commit(profile.commit_profile()))
        .map_err(|err| Box::new(err) as Box<dyn TypeDBError>)?;
    Ok(())
}

fn get_types_syntax(database: Arc<Database<WALClient>>) -> String {
    let transaction = TransactionRead::open(database, TransactionOptions::default()).unwrap();
    transaction.type_manager.get_types_syntax(transaction.snapshot()).unwrap()
}

#[apply(generic_step)]
#[step(expr = "transaction rollbacks{may_error}")]
pub async fn transaction_rollbacks(context: &mut Context, may_error: params::MayError) {
    match context.take_transaction() {
        ActiveTransaction::Read(_) => {
            may_error.check::<(), BehaviourConnectionTestExecutionError>(Err(
                BehaviourConnectionTestExecutionError::CannotRollbackReadTransaction,
            ));
        }
        ActiveTransaction::Write(mut tx) => {
            tx.rollback();
            context.set_transaction(ActiveTransaction::Write(tx))
        }
        ActiveTransaction::Schema(mut tx) => {
            tx.rollback();
            context.set_transaction(ActiveTransaction::Schema(tx))
        }
    }
}

#[apply(generic_step)]
#[step("transaction closes")]
pub async fn transaction_closes(context: &mut Context) {
    context.close_active_transaction()
}
