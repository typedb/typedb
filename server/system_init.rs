/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use std::sync::Arc;

use database::{
    Database,
    transaction::{CommitIntent, SchemaCommitIntent},
};
use error::TypeDBError;
use resource::{
    constants::server::{DEFAULT_USER_NAME, DEFAULT_USER_PASSWORD, SYSTEM_SCHEMA_VERSION_MARKER},
    internal_database_prefix,
    profile::TransactionProfile,
};
use storage::durability_client::WALClient;
use system::{
    concepts::{Credential, PasswordHash, User},
    repositories::SCHEMA,
    util::{query_util::execute_read_pipeline, transaction_util::TransactionUtil},
};

use crate::{
    authentication::SystemAccessorProfile,
    error::{ArcServerStateError, LocalServerStateError},
    state::ServerState,
};

pub const SYSTEM_DB: &str = concat!(internal_database_prefix!(), "system");

pub async fn initialise_system_database(server_state: &ServerState) -> Result<(), ArcServerStateError> {
    if server_state.databases().get_unrestricted(SYSTEM_DB).await?.is_some() {
        return Ok(());
    }
    server_state.databases().create_unrestricted(SYSTEM_DB).await?;
    Ok(())
}

pub async fn initialise_system_database_schema(server_state: &ServerState) -> Result<(), ArcServerStateError> {
    let db = server_state
        .databases()
        .get_unrestricted(SYSTEM_DB)
        .await?
        .expect("Critical: system database must exist before schema initialisation");
    if is_schema_upto_date(db.clone()) {
        return Ok(());
    }
    let (mut transaction_profile, commit_intent_opt) = get_system_database_schema_commit_intent(db.clone())?;
    if let Some(commit_intent) = commit_intent_opt {
        let commit_profile = transaction_profile.take_commit_profile();
        let (commit_profile, result) = server_state.databases().schema_commit(commit_intent, commit_profile).await;
        transaction_profile.set_commit_profile(commit_profile);
        result?;
    }
    debug_assert!(is_schema_upto_date(db));
    Ok(())
}

pub async fn initialise_default_user(server_state: &ServerState) -> Result<(), ArcServerStateError> {
    let accessor = SystemAccessorProfile::Default;
    let exists = server_state.users().contains(&accessor, DEFAULT_USER_NAME).await?;
    if !exists {
        server_state
            .users()
            .create(
                &accessor,
                User::new(DEFAULT_USER_NAME.to_string()),
                Credential::PasswordType { password_hash: PasswordHash::from_password(DEFAULT_USER_PASSWORD) },
                None,
                None,
            )
            .await?;
    }
    Ok(())
}

pub fn is_schema_upto_date(db: Arc<Database<WALClient>>) -> bool {
    let tx_util = TransactionUtil::new(db);
    tx_util.read_transaction(|tx| {
        let unexpected_error_msg = "An unexpected error occurred when establishing schema version";
        let query_str = format!("match $t label {SYSTEM_SCHEMA_VERSION_MARKER};");
        let query = typeql::parse_query(query_str.as_str()).expect(unexpected_error_msg);
        let (_tx, result) = execute_read_pipeline(tx, query.into_structure().into_pipeline(), query_str.as_str());
        match result {
            Ok(rows) => {
                debug_assert!(rows.len() <= 1);
                rows.len() >= 1
            }
            Err(query_error) => {
                use compiler::annotation::AnnotationError;
                use query::error::QueryError;
                if let QueryError::Annotation { typedb_source: annotation_err, .. } = &*query_error {
                    if let AnnotationError::TypeInference { .. } = annotation_err {
                        return false;
                    }
                }
                // Panic because this is totally unexpected
                panic!("{unexpected_error_msg}: {}", query_error.format_description());
            }
        }
    })
}

fn get_system_database_schema_commit_intent(
    db: Arc<Database<WALClient>>,
) -> Result<(TransactionProfile, Option<SchemaCommitIntent<WALClient>>), ArcServerStateError> {
    let tx_util = TransactionUtil::new(db);
    let (transaction_profile, finalise_result) =
        tx_util.schema_transaction(|snapshot, type_mgr, thing_mgr, fn_mgr, rbac_mgr, query_mgr| {
            let query = typeql::parse_query(SCHEMA)
                .unwrap_or_else(|error| {
                    panic!("Unexpected error occurred when parsing the schema for the {SYSTEM_DB} database: {error:?}")
                })
                .into_structure()
                .into_schema();
            query_mgr
                .execute_schema(snapshot, type_mgr, thing_mgr, fn_mgr, rbac_mgr, &query, SCHEMA, None)
                .unwrap_or_else(|error| {
                    panic!("Unexpected error occurred when defining the schema for the {SYSTEM_DB} database: {error:?}")
                });
        });
    let commit_intent =
        finalise_result.map_err(|error| LocalServerStateError::DatabaseSchemaCommitFailed { typedb_source: error })?;
    let commit_intent_opt = if commit_intent.has_changes() { Some(commit_intent) } else { None };
    Ok((transaction_profile, commit_intent_opt))
}
