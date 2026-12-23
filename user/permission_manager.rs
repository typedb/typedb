/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use std::{collections::HashSet, sync::Arc};

use database::{Database, database::DatabaseId};
use primitive::either::Either;
use storage::{
    durability_client::WALClient,
    snapshot::{ReadSnapshot, WriteSnapshot},
};
use system::{
    concepts::{DatabasePermission, DatabaseRBACRole, Grantee, ResolvedGrantee, ServerPermission},
    repositories::{SystemDBError, WrittenRowCount, rbac_repository},
    util::transaction_util::{TransactionManagers, TransactionUtil},
};

use crate::errors::PermissionManagementError;

#[derive(Debug)]
pub struct PermissionManager {
    transaction_util: TransactionUtil,
}

impl PermissionManager {
    pub fn new(system_db: Arc<Database<WALClient>>) -> Self {
        Self { transaction_util: TransactionUtil::new(system_db) }
    }

    fn resolve_grantee_and_read<T>(
        &self,
        grantee: &Grantee,
        operation: impl FnOnce(
            Arc<ReadSnapshot<WALClient>>,
            &TransactionManagers,
            &ResolvedGrantee,
        ) -> Result<T, SystemDBError>,
    ) -> Result<T, PermissionManagementError> {
        self.transaction_util.read_transaction(|snapshot, txn_managers| {
            match rbac_repository::resolve_grantee(snapshot.clone(), &txn_managers, grantee) {
                Ok(Some(resolved)) => operation(snapshot, &txn_managers, &resolved)
                    .map_err(|typedb_source| PermissionManagementError::UnexpectedSystemDB { typedb_source }),
                Ok(None) => Err(PermissionManagementError::GranteeNotFound { grantee: grantee.clone() }),
                Err(typedb_source) => Err(PermissionManagementError::UnexpectedSystemDB { typedb_source }),
            }
        })
    }

    fn resolve_grantee_and_write(
        &self,
        grantee: &Grantee,
        operation: impl FnOnce(
            WriteSnapshot<WALClient>,
            &TransactionManagers,
            &ResolvedGrantee,
        ) -> (Result<WrittenRowCount, SystemDBError>, WriteSnapshot<WALClient>),
    ) -> Result<WrittenRowCount, PermissionManagementError> {
        self.transaction_util
            .write_transaction(|snapshot, txn_managers| {
                let (resolved, snapshot) = rbac_repository::resolve_grantee_in_write(snapshot, &txn_managers, grantee);
                match resolved {
                    Ok(Some(resolved)) => {
                        let (result, snapshot) = operation(snapshot, &txn_managers, &resolved);
                        let result = result
                            .map_err(|typedb_source| PermissionManagementError::UnexpectedSystemDB { typedb_source });
                        (result, snapshot)
                    }
                    Ok(None) => {
                        (Err(PermissionManagementError::GranteeNotFound { grantee: grantee.clone() }), snapshot)
                    }
                    Err(typedb_source) => {
                        (Err(PermissionManagementError::UnexpectedSystemDB { typedb_source }), snapshot)
                    }
                }
            })
            .map_err(|err| match err {
                Either::First(err) => err,
                Either::Second(typedb_source) => PermissionManagementError::UnexpectedDataCommit { typedb_source },
            })
    }

    pub fn list_server_permissions(
        &self,
        grantee: &Grantee,
    ) -> Result<HashSet<ServerPermission>, PermissionManagementError> {
        self.resolve_grantee_and_read(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::list_server_permissions(snapshot, txn_managers, resolved)
        })
    }

    pub fn list_database_permissions(
        &self,
        grantee: &Grantee,
        database_id: &DatabaseId,
    ) -> Result<HashSet<DatabasePermission>, PermissionManagementError> {
        self.resolve_grantee_and_read(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::list_database_permissions(snapshot, txn_managers, resolved, database_id)
        })
    }

    pub fn list_all_database_permissions(
        &self,
        grantee: &Grantee,
    ) -> Result<Vec<(DatabaseId, DatabasePermission)>, PermissionManagementError> {
        self.resolve_grantee_and_read(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::list_all_database_permissions(snapshot, txn_managers, resolved)
        })
    }

    pub fn list_database_roles(
        &self,
        grantee: &Grantee,
        database: &DatabaseId,
    ) -> Result<HashSet<DatabaseRBACRole>, PermissionManagementError> {
        self.resolve_grantee_and_read(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::list_database_roles(snapshot, txn_managers, resolved, database)
        })
    }

    pub fn grant_server_permission(
        &self,
        grantee: &Grantee,
        granted_permission: &ServerPermission,
    ) -> Result<(), PermissionManagementError> {
        let grant_result = self.resolve_grantee_and_write(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::grant_server_permission(snapshot, txn_managers, resolved, granted_permission)
        });
        map_write_error_diagnose_if_empty(grant_result, || PermissionManagementError::UnexpectedNoRowsUpdated {})
    }

    pub fn grant_database_permission(
        &self,
        grantee: &Grantee,
        database: &DatabaseId,
        granted_permission: &DatabasePermission,
    ) -> Result<(), PermissionManagementError> {
        let grant_result = self.resolve_grantee_and_write(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::grant_database_permission(snapshot, txn_managers, resolved, database, granted_permission)
        });
        map_write_error_diagnose_if_empty(grant_result, || PermissionManagementError::UnexpectedNoRowsUpdated {})
    }

    pub fn grant_role(
        &self,
        grantee: &Grantee,
        granted_role: &DatabaseRBACRole,
    ) -> Result<(), PermissionManagementError> {
        let grant_result = self.resolve_grantee_and_write(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::grant_role(snapshot, txn_managers, resolved, granted_role)
        });
        map_write_error_diagnose_if_empty(grant_result, || PermissionManagementError::UnexpectedNoRowsUpdated {})
    }

    pub fn revoke_server_permission(
        &self,
        grantee: &Grantee,
        permission: &ServerPermission,
    ) -> Result<(), PermissionManagementError> {
        let revoke_result = self.resolve_grantee_and_write(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::revoke_server_permission(snapshot, txn_managers, resolved, permission)
        });
        map_write_error_diagnose_if_empty(revoke_result, || {
            PermissionManagementError::GranteeDidNotHaveRevokedServerPermission {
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
        let revoke_result = self.resolve_grantee_and_write(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::revoke_database_permission(snapshot, txn_managers, resolved, database, permission)
        });
        map_write_error_diagnose_if_empty(revoke_result, || {
            PermissionManagementError::GranteeDidNotHaveRevokedDatabasePermission {
                grantee: grantee.clone(),
                permission: permission.clone(),
            }
        })
    }

    pub fn revoke_role(&self, grantee: &Grantee, role: &DatabaseRBACRole) -> Result<(), PermissionManagementError> {
        let revoke_result = self.resolve_grantee_and_write(grantee, move |snapshot, txn_managers, resolved| {
            rbac_repository::revoke_role(snapshot, txn_managers, resolved, role)
        });
        map_write_error_diagnose_if_empty(revoke_result, || PermissionManagementError::GranteeDidNotHaveRevokedRole {
            grantee: grantee.clone(),
            role: role.clone(),
        })
    }

    /// Removes all permissions & role-assignments on the (deleted) database.
    /// Since database IDs are derived from the name, a recreated database would otherwise inherit them.
    pub fn delete_all_database_permissions(&self, database: &DatabaseId) -> Result<(), PermissionManagementError> {
        let delete_result = self.transaction_util.write_transaction(move |snapshot, txn_managers| {
            rbac_repository::delete_all_database_relations(snapshot, &txn_managers, database)
        });
        match delete_result {
            Ok(_) => Ok(()),
            Err(Either::First(typedb_source)) => Err(PermissionManagementError::UnexpectedSystemDB { typedb_source }),
            Err(Either::Second(typedb_source)) => {
                Err(PermissionManagementError::UnexpectedDataCommit { typedb_source })
            }
        }
    }
}

fn map_write_error_diagnose_if_empty(
    write_result: Result<WrittenRowCount, PermissionManagementError>,
    zero_count_err: impl Fn() -> PermissionManagementError,
) -> Result<(), PermissionManagementError> {
    match write_result? {
        row_count if *row_count >= 1 => Ok(()),
        _ => Err(zero_count_err()),
    }
}
