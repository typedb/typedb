/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use std::{collections::HashSet, sync::Arc};

use database::{Database, database::DatabaseId, transaction::DataCommitError};
use storage::durability_client::WALClient;
use system::{
    concepts::{DatabasePermission, DatabaseRBACRole, Grantee, SystemPermission},
    repositories::{SystemDBError, WrittenRowCount, rbac_repository},
    util::transaction_util::TransactionUtil,
};

use crate::errors::PermissionManagementError;

#[derive(Debug)]
pub struct PermissionManager {
    transaction_util: TransactionUtil,
}

impl PermissionManager {
    pub fn new(system_db: Arc<Database<WALClient>>) -> Self {
        Self { transaction_util: TransactionUtil::new(system_db.clone()) }
    }

    fn validate_grantee_exists(&self, grantee: &Grantee) -> Result<(), PermissionManagementError> {
        let exists = self
            .transaction_util
            .read_transaction(|tx| rbac_repository::grantee_exists(tx, grantee))
            .map_err(|typedb_source| PermissionManagementError::UnexpectedSystemDB { typedb_source })?;
        match exists {
            true => Ok(()),
            false => Err(PermissionManagementError::GranteeNotFound { grantee: grantee.clone() }),
        }
    }

    pub fn list_system_permissions(
        &self,
        grantee: &Grantee,
    ) -> Result<HashSet<SystemPermission>, PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        self.transaction_util
            .read_transaction(move |tx| rbac_repository::list_system_permissions(tx, grantee))
            .map_err(|typedb_source| PermissionManagementError::UnexpectedSystemDB { typedb_source })
    }

    pub fn list_database_permissions(
        &self,
        grantee: &Grantee,
        database_id: &DatabaseId,
    ) -> Result<HashSet<DatabasePermission>, PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        self.transaction_util
            .read_transaction(move |tx| rbac_repository::list_database_permissions(tx, grantee, database_id))
            .map_err(|typedb_source| PermissionManagementError::UnexpectedSystemDB { typedb_source })
    }

    pub fn list_database_roles(
        &self,
        grantee: &Grantee,
        database: &DatabaseId,
    ) -> Result<HashSet<DatabaseRBACRole>, PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        self.transaction_util
            .read_transaction(move |tx| rbac_repository::list_database_roles(tx, grantee, database))
            .map_err(|typedb_source| PermissionManagementError::UnexpectedSystemDB { typedb_source })
    }

    pub fn grant_system_permission(
        &self,
        grantee: &Grantee,
        granted_permission: &SystemPermission,
    ) -> Result<(), PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        let grant_result = self
            .transaction_util
            .write_transaction(move |snapshot, txn_managers| {
                rbac_repository::grant_system_permission(snapshot, &txn_managers, grantee, granted_permission)
            })
            .1;
        map_write_error_diagnose_if_empty(grant_result, || PermissionManagementError::UnexpectedNoRowsUpdated {})
    }

    pub fn grant_database_permission(
        &self,
        grantee: &Grantee,
        database: &DatabaseId,
        granted_permission: &DatabasePermission,
    ) -> Result<(), PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        let grant_result = self
            .transaction_util
            .write_transaction(move |snapshot, txn_managers| {
                rbac_repository::grant_database_permission(
                    snapshot,
                    &txn_managers,
                    grantee,
                    database,
                    granted_permission,
                )
            })
            .1;
        map_write_error_diagnose_if_empty(grant_result, || PermissionManagementError::UnexpectedNoRowsUpdated {})
    }

    pub fn grant_role(
        &self,
        grantee: &Grantee,
        granted_role: &DatabaseRBACRole,
    ) -> Result<(), PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        let grant_result = self
            .transaction_util
            .write_transaction(move |snapshot, txn_managers| {
                rbac_repository::grant_role(snapshot, &txn_managers, grantee, granted_role)
            })
            .1;
        map_write_error_diagnose_if_empty(grant_result, || PermissionManagementError::UnexpectedNoRowsUpdated {})
    }

    pub fn revoke_system_permission(
        &self,
        grantee: &Grantee,
        permission: &SystemPermission,
    ) -> Result<(), PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        let revoke_result = self
            .transaction_util
            .write_transaction(move |snapshot, txn_managers| {
                rbac_repository::revoke_system_permission(snapshot, &txn_managers, grantee, permission)
            })
            .1;
        map_write_error_diagnose_if_empty(revoke_result, || {
            PermissionManagementError::GranteeDidNotHaveRevokedSystemPermission {
                grantee: grantee.clone(),
                permission: permission.clone(),
            }
        })
    }

    pub fn revoke_database_permission(
        &self,
        grantee: &Grantee,
        database: &DatabaseId,
        permission: &DatabasePermission,
    ) -> Result<(), PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        let revoke_result = self
            .transaction_util
            .write_transaction(move |snapshot, txn_managers| {
                rbac_repository::revoke_database_permission(snapshot, &txn_managers, grantee, database, permission)
            })
            .1;
        map_write_error_diagnose_if_empty(revoke_result, || {
            PermissionManagementError::GranteeDidNotHaveRevokedDatabasePermission {
                grantee: grantee.clone(),
                permission: permission.clone(),
            }
        })
    }

    pub fn revoke_role(&self, grantee: &Grantee, role: &DatabaseRBACRole) -> Result<(), PermissionManagementError> {
        let revoke_result = self
            .transaction_util
            .write_transaction(move |snapshot, txn_managers| {
                rbac_repository::revoke_role(snapshot, &txn_managers, grantee, role)
            })
            .1;
        map_write_error_diagnose_if_empty(revoke_result, || PermissionManagementError::GranteeDidNotHaveRevokedRole {
            grantee: grantee.clone(),
            role: role.clone(),
        })
    }
}

fn map_write_error_diagnose_if_empty(
    write_result: Result<Result<WrittenRowCount, SystemDBError>, DataCommitError>,
    zero_count_err: impl Fn() -> PermissionManagementError,
) -> Result<(), PermissionManagementError> {
    match write_result {
        Ok(Ok(row_count)) if *row_count >= 1 => Ok(()),
        Ok(Ok(row_count)) => {
            debug_assert!(*row_count == 0);
            Err(zero_count_err())
        }
        Ok(Err(typedb_source)) => Err(PermissionManagementError::UnexpectedSystemDB { typedb_source }),
        Err(typedb_source) => Err(PermissionManagementError::UnexpectedDataCommit { typedb_source }),
    }
}
