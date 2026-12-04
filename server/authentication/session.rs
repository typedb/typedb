/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock, RwLock},
};

use database::database::DatabaseUid;
use system::concepts::{DatabasePermission, Grantee, SchemaDefinedRole, SystemPermission, User};

use crate::error::ArcServerStateError;

#[derive(Debug)]
pub(crate) struct UserSystemPermissions {
    pub(crate) permissions: HashSet<SystemPermission>,
}

#[derive(Debug)]
pub(crate) struct UserDatabasePermissions {
    pub(crate) permissions: HashSet<DatabasePermission>,
    pub(crate) roles: HashSet<SchemaDefinedRole>,
}

#[derive(Debug)]
pub(crate) struct UserPermissionCache {
    system_profile: OnceLock<Arc<UserSystemPermissions>>,
    database_profile: RwLock<HashMap<DatabaseUid, Arc<UserDatabasePermissions>>>,
}

impl UserPermissionCache {
    fn new() -> Self {
        Self { system_profile: OnceLock::new(), database_profile: RwLock::new(HashMap::new()) }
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

    fn as_grantee(&self) -> Grantee {
        Grantee::User(User::new(self.username.clone()))
    }

    pub(crate) fn get_system_permissions(
        &self,
        or_else: impl Fn() -> Result<UserSystemPermissions, ArcServerStateError>,
    ) -> Result<Arc<UserSystemPermissions>, ArcServerStateError> {
        if let Some(cached_permissions) = self.permission_cache.system_profile.get() {
            Ok(cached_permissions.clone())
        } else {
            let arced_permissions = Arc::new(or_else()?);
            // Not a big deal. Another thread won the initialisation race.
            let _ = self.permission_cache.system_profile.set(arced_permissions.clone());
            Ok(arced_permissions)
        }
    }

    pub(crate) fn get_database_permissions(
        &self,
        database: &DatabaseUid,
        or_else: impl Fn() -> Result<UserDatabasePermissions, ArcServerStateError>,
    ) -> Result<Arc<UserDatabasePermissions>, ArcServerStateError> {
        let read_guard = self.permission_cache.database_profile.read().expect("DatabasePermissions lock was poisoned");
        if let Some(cached_permissions) = read_guard.get(database) {
            return Ok(cached_permissions.clone());
        }
        drop(read_guard);

        let arced_permissions = Arc::new(or_else()?);
        self.permission_cache
            .database_profile
            .write()
            .expect("DatabasePermissions lock was poisoned")
            .insert(database.clone(), arced_permissions.clone());
        Ok(arced_permissions)
    }
}
