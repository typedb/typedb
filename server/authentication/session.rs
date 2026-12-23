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

use database::database::DatabaseId;
use system::concepts::{DatabasePermission, DatabaseRBACRole, ServerPermission};

use crate::error::ArcServerStateError;

#[derive(Debug)]
pub struct UserServerPermissions {
    pub(crate) cached_at_version: u64,
    pub(crate) permissions: HashSet<ServerPermission>,
}

#[derive(Debug)]
pub struct UserDatabasePermissions {
    pub(crate) cached_at_version: u64,
    pub(crate) permissions: HashSet<DatabasePermission>,
    pub(crate) roles: HashSet<DatabaseRBACRole>,
}

#[derive(Debug)]
pub struct UserPermissionCache {
    server_permissions: RwLock<Option<Arc<UserServerPermissions>>>,
    database_permissions: RwLock<HashMap<DatabaseId, Arc<UserDatabasePermissions>>>,
}

impl UserPermissionCache {
    pub fn new() -> Self {
        Self { server_permissions: RwLock::new(None), database_permissions: RwLock::new(HashMap::new()) }
    }

    pub(crate) fn get_server_permissions(
        &self,
        current_version: u64,
        or_else: impl FnOnce() -> Result<UserServerPermissions, ArcServerStateError>,
    ) -> Result<Arc<UserServerPermissions>, ArcServerStateError> {
        let read_guard = self.server_permissions.read().expect("ServerPermissions lock was poisoned");
        if let Some(cached_permissions) = &*read_guard {
            if cached_permissions.cached_at_version == current_version {
                return Ok(cached_permissions.clone());
            }
        }
        drop(read_guard);
        let arced_permissions = Arc::new(or_else()?);
        let _ = self
            .server_permissions
            .write()
            .expect("ServerPermissions lock was poisoned")
            .insert(arced_permissions.clone());
        Ok(arced_permissions)
    }

    pub(crate) fn get_database_permissions(
        &self,
        database: &DatabaseId,
        current_version: u64,
        or_else: impl FnOnce() -> Result<UserDatabasePermissions, ArcServerStateError>,
    ) -> Result<Arc<UserDatabasePermissions>, ArcServerStateError> {
        let read_guard = self.database_permissions.read().expect("DatabasePermissions lock was poisoned");
        if let Some(cached_permissions) = read_guard.get(database) {
            if cached_permissions.cached_at_version == current_version {
                return Ok(cached_permissions.clone());
            }
        }
        drop(read_guard);

        let arced_permissions = Arc::new(or_else()?);
        self.database_permissions
            .write()
            .expect("DatabasePermissions lock was poisoned")
            .insert(database.clone(), arced_permissions.clone());
        Ok(arced_permissions)
    }
}

#[derive(Debug)]
pub struct PermissionStalenessChecker {
    version: AtomicU64,
}

impl PermissionStalenessChecker {
    pub(crate) fn new() -> Self {
        Self { version: AtomicU64::new(0) }
    }

    // Callers must read the version *before* reading permissions from the system DB,
    // so a concurrent grant/revoke committed in between makes the cached entry stale rather than lost.
    pub(crate) fn current_version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    pub(crate) fn record_new_version(&self) {
        self.version.fetch_add(1, Ordering::Release);
    }
}
