/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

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
    server_staleness: Arc<PermissionStalenessChecker>,
    database_staleness: RwLock<HashMap<DatabaseId, Arc<PermissionStalenessChecker>>>,
}

impl PermissionManager {
    pub fn new(system_db: Arc<Database<WALClient>>) -> Self {
        let transaction_util = TransactionUtil::new(system_db.clone());
        let server_staleness = Arc::new(PermissionStalenessChecker::new());
        let database_staleness = RwLock::new(HashMap::new());
        Self { transaction_util, server_staleness, database_staleness }
    }

    pub fn server_permissions_staleness_checker(&self) -> Arc<PermissionStalenessChecker> {
        self.server_staleness.clone()
    }

    pub fn database_permissions_staleness_checker(&self, database: &DatabaseId) -> Arc<PermissionStalenessChecker> {
        let read_guard = self.database_staleness.read().expect("Database staleness checker lock was poisoned");
        if let Some(staleness_checker) = read_guard.get(database) {
            return staleness_checker.clone();
        }
        drop(read_guard);

        let mut write_guard = self.database_staleness.write().expect("Database staleness checker lock was poisoned");
        // Re-check for races. It's important everyone has the same checker.
        write_guard.entry(*database).or_insert_with(|| Arc::new(PermissionStalenessChecker::new())).clone()
    }

    fn invalidate_server_permissions(&self) {
        self.server_staleness.record_new_version();
    }

    fn invalidate_database_permissions(&self, database: &DatabaseId) {
        // If no checker exists yet, nothing can have cached permissions for this database.
        let read_guard = self.database_staleness.read().expect("Database staleness checker lock was poisoned");
        if let Some(staleness_checker) = read_guard.get(database) {
            staleness_checker.record_new_version();
        }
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
        self.invalidate_server_permissions();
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
        self.invalidate_database_permissions(database);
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
        self.invalidate_database_permissions(&granted_role.database);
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
        self.invalidate_server_permissions();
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
        self.invalidate_database_permissions(database);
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
        self.invalidate_database_permissions(&role.database);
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
        self.invalidate_database_permissions(database);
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

#[derive(Debug)]
pub struct PermissionStalenessChecker {
    version: AtomicU64,
}

impl PermissionStalenessChecker {
    fn new() -> Self {
        Self { version: AtomicU64::new(0) }
    }

    // Callers must read the version *before* reading permissions from the system DB,
    // so a concurrent grant/revoke committed in between makes the cached entry stale rather than lost.
    pub fn current_version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    fn record_new_version(&self) {
        self.version.fetch_add(1, Ordering::Release);
    }

    pub fn is_not_stale(&self, cache_version: u64) -> bool {
        let current = self.current_version();
        debug_assert!(cache_version <= current);
        cache_version == current
    }
}
