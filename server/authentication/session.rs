/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock, RwLock},
};

use database::database::DatabaseId;
use system::concepts::{DatabasePermission, DatabaseRBACRole, SystemPermission};

use crate::error::ArcServerStateError;

#[derive(Debug)]
pub(crate) struct UserSystemPermissions {
    pub(crate) permissions: HashSet<SystemPermission>,
}

#[derive(Debug)]
pub(crate) struct UserDatabasePermissions {
    pub(crate) permissions: HashSet<DatabasePermission>,
    pub(crate) roles: HashSet<DatabaseRBACRole>,
}

#[derive(Debug)]
pub(crate) struct UserPermissionCache {
    server_permissions: OnceLock<Arc<UserSystemPermissions>>,
    database_permissions: RwLock<HashMap<DatabaseId, Arc<UserDatabasePermissions>>>,
}

impl UserPermissionCache {
    fn new() -> Self {
        Self { server_permissions: OnceLock::new(), database_permissions: RwLock::new(HashMap::new()) }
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

    pub(crate) fn get_server_permissions(
        &self,
        or_else: impl FnOnce() -> Result<UserSystemPermissions, ArcServerStateError>,
    ) -> Result<Arc<UserSystemPermissions>, ArcServerStateError> {
        if let Some(cached_permissions) = self.permission_cache.server_permissions.get() {
            Ok(cached_permissions.clone())
        } else {
            let arced_permissions = Arc::new(or_else()?);
            // Not a big deal. Another thread won the initialisation race.
            let _ = self.permission_cache.server_permissions.set(arced_permissions.clone());
            Ok(arced_permissions)
        }
    }

    pub(crate) fn get_database_permissions(
        &self,
        database: &DatabaseId,
        or_else: impl FnOnce() -> Result<UserDatabasePermissions, ArcServerStateError>,
    ) -> Result<Arc<UserDatabasePermissions>, ArcServerStateError> {
        let read_guard = self.permission_cache.database_permissions.read().expect("DatabasePermissions lock was poisoned");
        if let Some(cached_permissions) = read_guard.get(database) {
            return Ok(cached_permissions.clone());
        }
        drop(read_guard);

        let arced_permissions = Arc::new(or_else()?);
        self.permission_cache
            .database_permissions
            .write()
            .expect("DatabasePermissions lock was poisoned")
            .insert(database.clone(), arced_permissions.clone());
        Ok(arced_permissions)
    }
}
