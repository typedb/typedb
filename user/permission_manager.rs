/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock, RwLock},
};

use database::{
    Database,
    database::DatabaseUid,
    transaction::{DataCommitError, TransactionRead},
};
use storage::durability_client::WALClient;
use system::{
    concepts::{DatabasePermission, Grantee, SchemaDefinedRole, SystemPermission, User},
    repositories::{SystemDBError, WrittenRowCount, rbac_repository},
    util::transaction_util::TransactionUtil,
};

use crate::errors::{PermissionCheckError, PermissionManagementError};

#[derive(Debug)]
pub(crate) struct UserPermissionCache {
    system_permissions: OnceLock<HashSet<SystemPermission>>,
    database_permissions: RwLock<HashMap<DatabaseUid, HashSet<DatabasePermission>>>,
    database_roles: RwLock<HashMap<DatabaseUid, Arc<HashSet<SchemaDefinedRole>>>>,
}

impl UserPermissionCache {
    fn new() -> Self {
        Self {
            system_permissions: OnceLock::new(),
            database_permissions: RwLock::new(HashMap::new()),
            database_roles: RwLock::new(HashMap::new()),
        }
    }
}

#[derive(Debug)]
pub struct UserSession {
    username: String,
    permission_cache: UserPermissionCache,
}

impl UserSession {
    pub fn new(username: String) -> UserSession {
        Self { username, permission_cache: UserPermissionCache::new() }
    }

    pub fn username(&self) -> &str {
        self.username.as_str()
    }

    fn grantee(&self) -> Grantee {
        Grantee::User(User::new(self.username.clone()))
    }

    pub fn has_system_permission(
        &self,
        permission_manager: &PermissionManager,
        permission: &SystemPermission,
    ) -> Result<bool, PermissionCheckError> {
        if let Some(cached_permissions) = self.permission_cache.system_permissions.get() {
            return Ok(cached_permissions.contains(permission));
        }
        let system_permissions = permission_manager
            .list_system_permissions(&self.grantee())
            .map_err(|typedb_source| PermissionCheckError::PermissionManagement { typedb_source })?;
        let answer = system_permissions.contains(permission);
        // Not a big deal. Another thread won the initialisation race.
        let _ = self.permission_cache.system_permissions.set(system_permissions);
        Ok(answer)
    }

    pub fn has_database_permission(
        &self,
        permission_manager: &PermissionManager,
        database: &DatabaseUid,
        permission: &DatabasePermission,
    ) -> Result<bool, PermissionCheckError> {
        let read_guard =
            self.permission_cache.database_permissions.read().expect("DatabasePermissions lock was poisoned");
        if let Some(cached_permissions) = read_guard.get(database) {
            return Ok(cached_permissions.contains(permission));
        }
        drop(read_guard);

        let database_permissions = permission_manager
            .list_database_permissions(&self.grantee(), database)
            .map_err(|typedb_source| PermissionCheckError::PermissionManagement { typedb_source })?;
        let answer = database_permissions.contains(permission);
        self.permission_cache
            .database_permissions
            .write()
            .expect("DatabasePermissions lock was poisoned")
            .insert(database.clone(), database_permissions);
        Ok(answer)
    }

    pub(crate) fn get_roles(
        &self,
        permission_manager: &PermissionManager,
        database: &DatabaseUid,
    ) -> Result<Arc<HashSet<SchemaDefinedRole>>, PermissionCheckError> {
        let read_guard = self.permission_cache.database_roles.read().expect("DatabasePermissions lock was poisoned");
        if let Some(cached_roles) = read_guard.get(database) {
            return Ok(cached_roles.clone());
        }
        drop(read_guard);

        let database_roles = Arc::new(
            permission_manager
                .list_database_roles(&self.grantee(), database)
                .map_err(|typedb_source| PermissionCheckError::PermissionManagement { typedb_source })?,
        );
        let answer = database_roles.clone();
        self.permission_cache
            .database_roles
            .write()
            .expect("DatabasePermissions lock was poisoned")
            .insert(database.clone(), database_roles);
        Ok(answer)
    }
}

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
        database_id: &DatabaseUid,
    ) -> Result<HashSet<DatabasePermission>, PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        self.transaction_util
            .read_transaction(move |tx| rbac_repository::list_database_permissions(tx, grantee, database_id))
            .map_err(|typedb_source| PermissionManagementError::UnexpectedSystemDB { typedb_source })
    }

    pub fn list_database_roles(
        &self,
        grantee: &Grantee,
        database: &DatabaseUid,
    ) -> Result<HashSet<SchemaDefinedRole>, PermissionManagementError> {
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
            .write_transaction(move |snapshot, tx_managers| {
                rbac_repository::grant_system_permission(snapshot, &tx_managers, grantee, granted_permission)
            })
            .1;
        map_write_error_diagnose_if_empty(grant_result, || PermissionManagementError::UnexpectedNoRowsUpdated {})
    }

    pub fn grant_database_permission(
        &self,
        grantee: &Grantee,
        database: &DatabaseUid,
        granted_permission: &DatabasePermission,
    ) -> Result<(), PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        let grant_result = self
            .transaction_util
            .write_transaction(move |snapshot, tx_managers| {
                rbac_repository::grant_database_permission(
                    snapshot,
                    &tx_managers,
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
        granted_role: &SchemaDefinedRole,
    ) -> Result<(), PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        let grant_result = self
            .transaction_util
            .write_transaction(move |snapshot, tx_managers| {
                rbac_repository::grant_role(snapshot, &tx_managers, grantee, granted_role)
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
            .write_transaction(move |snapshot, tx_managers| {
                rbac_repository::revoke_system_permission(snapshot, &tx_managers, grantee, permission)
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
        database: &DatabaseUid,
        permission: &DatabasePermission,
    ) -> Result<(), PermissionManagementError> {
        self.validate_grantee_exists(grantee)?;
        let revoke_result = self
            .transaction_util
            .write_transaction(move |snapshot, tx_managers| {
                rbac_repository::revoke_database_permission(snapshot, &tx_managers, grantee, database, permission)
            })
            .1;
        map_write_error_diagnose_if_empty(revoke_result, || {
            PermissionManagementError::GranteeDidNotHaveRevokedDatabasePermission {
                grantee: grantee.clone(),
                permission: permission.clone(),
            }
        })
    }

    pub fn revoke_role(&self, grantee: &Grantee, role: &SchemaDefinedRole) -> Result<(), PermissionManagementError> {
        let revoke_result = self
            .transaction_util
            .write_transaction(move |snapshot, tx_managers| {
                rbac_repository::revoke_role(snapshot, &tx_managers, grantee, role)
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
