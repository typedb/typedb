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
use encoding::value::label::Label;
use resource::{
    constants::server::{DEFAULT_USER_NAME, DEFAULT_USER_PASSWORD, SYSTEM_SCHEMA_VERSION_MARKER},
    internal_database_prefix,
    profile::TransactionProfile,
};
use storage::durability_client::WALClient;
use system::{
    concepts::{Credential, PasswordHash, User, UserAdminLevel},
    repositories::SCHEMA,
    util::{
        query_util::execute_write_pipeline,
        transaction_util::{TransactionManagers, TransactionUtil},
    },
};

use crate::{
    authentication::AccessorServerPermissions,
    error::{ArcServerStateError, LocalServerStateError, arc_server_state_err},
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
    if is_schema_up_to_date(db.clone())? {
        // No need to do it twice.
        return Ok(());
    }
    let (mut transaction_profile, commit_intent_opt) = get_system_database_schema_commit_intent(db.clone())?;
    if let Some(commit_intent) = commit_intent_opt {
        let commit_profile = transaction_profile.take_commit_profile();
        let (commit_profile, result) = server_state.databases().schema_commit(commit_intent, commit_profile).await;
        transaction_profile.set_commit_profile(commit_profile);
        result?;
    }
    debug_assert!(is_schema_up_to_date(db).unwrap_or(false) == true);
    Ok(())
}

pub async fn initialise_default_user(server_state: &ServerState) -> Result<(), ArcServerStateError> {
    let accessor = AccessorServerPermissions::System;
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
    server_state.users().modify_administratorship(&accessor, DEFAULT_USER_NAME, UserAdminLevel::SuperAdmin).await

}

pub fn is_schema_up_to_date(db: Arc<Database<WALClient>>) -> Result<bool, ArcServerStateError> {
    let tx_util = TransactionUtil::new(db);
    tx_util.read_transaction(|snapshot, txn_managers| {
        let marker_label = Label::build(SYSTEM_SCHEMA_VERSION_MARKER, None);
        let marker_entity_opt =
            txn_managers.type_manager.get_entity_type(&*snapshot, &marker_label).map_err(|typedb_source| {
                arc_server_state_err(LocalServerStateError::ErrorCheckingSchemaVersion { typedb_source })
            })?;
        Ok(marker_entity_opt.is_some())
    })
}

fn get_system_database_schema_commit_intent(
    db: Arc<Database<WALClient>>,
) -> Result<(TransactionProfile, Option<SchemaCommitIntent<WALClient>>), ArcServerStateError> {
    let tx_util = TransactionUtil::new(db);
    let (transaction_profile, finalise_result) = tx_util.schema_transaction(|mut snapshot, txn_managers| {
        let query = typeql::parse_query(SCHEMA)
            .unwrap_or_else(|error| {
                panic!("Unexpected error occurred when parsing the schema for the {SYSTEM_DB} database: {error:?}")
            })
            .into_structure()
            .into_schema();
        let TransactionManagers { type_manager, thing_manager, function_manager, query_manager } = &txn_managers;
        query_manager
            .execute_schema(&mut snapshot, type_manager, thing_manager, function_manager, &query, SCHEMA, None)
            .unwrap_or_else(|error| {
                panic!("Unexpected error occurred when defining the schema for the {SYSTEM_DB} database: {error:?}")
            });
        let existing_user_migration_query = r#"
                match $u isa user; not { $_ isa administratorship, links (admin: $u); };
                put $_ isa ce-administratorship, links (admin: $u);
            "#;
        let (existing_user_migration_result, snapshot) =
            execute_write_pipeline(snapshot, &txn_managers, existing_user_migration_query, None);
        existing_user_migration_result.unwrap_or_else(|error| {
            panic!("Unexpected error when updating existing users for the new schema: {SYSTEM_DB} database: {error:?}")
        });
        ((), snapshot)
    });
    let commit_intent =
        finalise_result.map_err(|error| LocalServerStateError::DatabaseSchemaCommitFailed { typedb_source: error })?;
    let commit_intent_opt = if commit_intent.has_changes() { Some(commit_intent) } else { None };
    Ok((transaction_profile, commit_intent_opt))
}
