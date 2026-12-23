/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::{HashMap, HashSet},
    fmt::Debug,
    sync::{Arc, OnceLock, RwLock},
};

use async_trait::async_trait;
use database::{database::DatabaseId, database_manager::DatabaseManager};
use resource::constants::server::DEFAULT_USER_NAME;
use system::concepts::{
    Credential, DatabasePermission, DatabaseRBACRole, Grantee, ServerPermission, User, UserAdminLevel, UserGroup,
};
use tracing::{Level, event};
use user::{
    errors::UserUpdateError, permission_manager::PermissionManager, user_group_manager::UserGroupManager,
    user_manager::UserManager,
};
use uuid::Uuid;

use super::TransactionOperator;
use crate::{
    authentication::{
        Accessor, AccessorDatabasePermissions, AccessorServerPermissions,
        credential_verifier::CredentialVerifier,
        session::{
            PermissionStalenessVersion, UserDatabasePermissions, UserPermissionCache, UserServerPermissions,
            UserSession,
        },
        token_manager::TokenManager,
    },
    error::{ArcServerStateError, LocalServerStateError, PermissionRequirement, arc_server_state_err},
    system_init,
    system_init::SYSTEM_DB,
};

#[async_trait]
pub trait UserOperator: Debug + Send + Sync {
    fn is_initialised(&self) -> bool;

    async fn all(&self, accessor: &AccessorServerPermissions) -> Result<Vec<User>, ArcServerStateError>;

    async fn contains(&self, accessor: &AccessorServerPermissions, name: &str) -> Result<bool, ArcServerStateError>;

    async fn get(&self, accessor: &AccessorServerPermissions, name: &str) -> Result<User, ArcServerStateError>;

    async fn create(
        &self,
        accessor: &AccessorServerPermissions,
        user: User,
        credential: Credential,
        user_uuid: Option<Uuid>,
        credential_uuid: Option<Uuid>,
    ) -> Result<(), ArcServerStateError>;

    async fn update(
        &self,
        accessor: &AccessorServerPermissions,
        username: &str,
        user_update: Option<User>,
        credential_update: Option<Credential>,
    ) -> Result<(), ArcServerStateError>;

    async fn delete(&self, accessor: &AccessorServerPermissions, username: &str) -> Result<(), ArcServerStateError>;

    /// Only a super admin (including the System accessor) may change a user's admin level.
    async fn modify_administratorship(
        &self,
        accessor: &AccessorServerPermissions,
        username: &str,
        level: UserAdminLevel,
    ) -> Result<(), ArcServerStateError>;

    async fn revoke_administratorship(
        &self,
        accessor: &AccessorServerPermissions,
        username: &str,
        level: UserAdminLevel,
    ) -> Result<(), ArcServerStateError>;

    async fn verify_password(&self, username: &str, password: &str) -> Result<UserAdminLevel, ArcServerStateError>;

    async fn token_create(&self, username: String, password: String) -> Result<String, ArcServerStateError>;

    async fn token_get_accessor(&self, token: &str) -> Option<Accessor>;

    async fn accessor_server_permissions(
        &self,
        accessor: &Accessor,
    ) -> Result<AccessorServerPermissions, ArcServerStateError>;

    async fn accessor_database_permissions(
        &self,
        accessor: &Accessor,
        database: &str,
    ) -> Result<AccessorDatabasePermissions, ArcServerStateError>;

    async fn list_server_permissions(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
    ) -> Result<HashSet<ServerPermission>, ArcServerStateError>;

    /// User groups are always regular.
    async fn get_admin_level(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
    ) -> Result<UserAdminLevel, ArcServerStateError>;

    async fn grant_server_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        permission: ServerPermission,
    ) -> Result<(), ArcServerStateError>;

    async fn revoke_server_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        permission: ServerPermission,
    ) -> Result<(), ArcServerStateError>;

    async fn list_database_permissions(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabasePermission>, ArcServerStateError>;

    /// Database permissions of the grantee on every existing database, as (database name, permission).
    async fn list_all_database_permissions(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
    ) -> Result<Vec<(String, DatabasePermission)>, ArcServerStateError>;

    async fn grant_database_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError>;

    async fn revoke_database_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError>;

    /// Best-effort removal of all permissions & roles on a deleted database. Failures are logged, not returned.
    async fn clean_up_database_permissions(&self, database_id: DatabaseId);

    async fn list_database_roles_for(
        &self,
        accessor: &AccessorDatabasePermissions,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabaseRBACRole>, ArcServerStateError>;

    async fn grant_role(
        &self,
        accessor: &AccessorDatabasePermissions,
        grantee: Grantee,
        database: &str,
        role: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn revoke_role(
        &self,
        accessor: &AccessorDatabasePermissions,
        grantee: Grantee,
        database: &str,
        role: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn list_database_role_names_for(
        &self,
        accessor: &AccessorDatabasePermissions,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<String>, ArcServerStateError>;

    fn list_server_permissions_unrestricted(
        &self,
        grantee: &Grantee,
    ) -> Result<HashSet<ServerPermission>, ArcServerStateError>;

    fn list_database_permissions_unrestricted(
        &self,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabasePermission>, ArcServerStateError>;

    fn list_database_roles_unrestricted(
        &self,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabaseRBACRole>, ArcServerStateError>;

    async fn all_groups(&self, accessor: &AccessorServerPermissions) -> Result<Vec<UserGroup>, ArcServerStateError>;

    async fn create_group(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn delete_group(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn add_group_member(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn remove_group_member(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn list_group_members(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
    ) -> Result<Vec<User>, ArcServerStateError>;

    async fn list_group_membership(
        &self,
        accessor: &AccessorServerPermissions,
        username: &str,
    ) -> Result<Vec<UserGroup>, ArcServerStateError>;
}

#[derive(Debug)]
struct LateInitSystemManagers {
    user_manager: Arc<UserManager>,
    user_group_manager: Arc<UserGroupManager>,
    permission_manager: Arc<PermissionManager>,
    credential_verifier: Arc<CredentialVerifier>,
}

#[derive(Debug)]
pub struct LocalUserOperator {
    database_manager: Arc<DatabaseManager>,
    token_manager: Arc<TokenManager>,
    system_managers: OnceLock<LateInitSystemManagers>,
    transaction_operator: Arc<dyn TransactionOperator>,
    server_staleness: PermissionStalenessVersion,
    database_staleness: RwLock<HashMap<DatabaseId, PermissionStalenessVersion>>,
}

impl LocalUserOperator {
    pub fn new(
        database_manager: Arc<DatabaseManager>,
        token_manager: Arc<TokenManager>,
        transaction_operator: Arc<dyn TransactionOperator>,
    ) -> Self {
        Self {
            database_manager,
            token_manager,
            system_managers: OnceLock::new(),
            transaction_operator,
            server_staleness: PermissionStalenessVersion::new(),
            database_staleness: RwLock::new(HashMap::new()),
        }
    }

    fn system_managers(&self) -> Result<&LateInitSystemManagers, LocalServerStateError> {
        if let Some(managers) = self.system_managers.get() {
            return Ok(managers);
        }
        let system_db =
            self.database_manager.database_unrestricted(SYSTEM_DB).ok_or(LocalServerStateError::NotInitialised {})?;
        if !system_init::is_schema_up_to_date(system_db.clone()).unwrap_or(false) {
            return Err(LocalServerStateError::NotInitialised {});
        }

        Ok(self.system_managers.get_or_init(|| {
            let user_manager = Arc::new(UserManager::new(system_db.clone()));
            LateInitSystemManagers {
                credential_verifier: Arc::new(CredentialVerifier::new(user_manager.clone())),
                permission_manager: Arc::new(PermissionManager::new(system_db.clone())),
                user_group_manager: Arc::new(UserGroupManager::new(system_db)),
                user_manager,
            }
        }))
    }

    fn get_user_group_manager(&self) -> Result<Arc<UserGroupManager>, LocalServerStateError> {
        self.system_managers().map(|managers| managers.user_group_manager.clone())
    }

    fn get_user_manager(&self) -> Result<Arc<UserManager>, LocalServerStateError> {
        self.system_managers().map(|managers| managers.user_manager.clone())
    }

    fn get_credential_verifier(&self) -> Result<Arc<CredentialVerifier>, LocalServerStateError> {
        self.system_managers().map(|managers| managers.credential_verifier.clone())
    }

    fn get_permission_manager(&self) -> Result<Arc<PermissionManager>, LocalServerStateError> {
        self.system_managers().map(|managers| managers.permission_manager.clone())
    }

    async fn update_administratorship(
        &self,
        accessor: &AccessorServerPermissions,
        username: &str,
        update: impl FnOnce(&UserManager) -> Result<(), UserUpdateError>,
    ) -> Result<(), ArcServerStateError> {
        if !accessor.is_super_admin() {
            return Err(arc_server_state_err(LocalServerStateError::PermissionDenied {
                accessor: accessor.username().to_owned(),
                permission: PermissionRequirement::SuperAdmin,
            }));
        }
        let user_manager = self.get_user_manager().map_err(arc_server_state_err)?;
        update(&user_manager).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserCannotBeUpdated { typedb_source })
        })?;
        // The admin level is fixed into the Accessor at token creation, so existing sessions must go.
        self.token_manager.invalidate_user(username).await;
        self.transaction_operator.close_by_owner(username).await;
        Ok(())
    }

    fn server_permissions_version(&self) -> u64 {
        self.server_staleness.current_version()
    }

    fn database_permissions_version(&self, database: &DatabaseId) -> u64 {
        let read_guard = self.database_staleness.read().expect("Database staleness checker lock was poisoned");
        if let Some(staleness_checker) = read_guard.get(database) {
            return staleness_checker.current_version();
        }
        drop(read_guard);

        let mut write_guard = self.database_staleness.write().expect("Database staleness checker lock was poisoned");
        // Re-check for races. It's important everyone has the same checker.
        write_guard.entry(*database).or_insert_with(PermissionStalenessVersion::new).current_version()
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

    fn resolve_database_for_permissions(&self, database: &str) -> Result<DatabaseId, ArcServerStateError> {
        if let Some(db) = self.database_manager.database(database) {
            Ok(db.database_id())
        } else {
            Err(arc_server_state_err(LocalServerStateError::DatabaseNotFound { name: database.to_owned() }))
        }
    }
}

#[async_trait]
impl UserOperator for LocalUserOperator {
    fn is_initialised(&self) -> bool {
        let Some(system_db) = self.database_manager.database_unrestricted(SYSTEM_DB) else {
            return false;
        };
        system_init::is_schema_up_to_date(system_db.clone()).unwrap_or(false)
            && UserManager::new(system_db).contains(DEFAULT_USER_NAME).unwrap_or(false)
    }

    async fn all(&self, accessor: &AccessorServerPermissions) -> Result<Vec<User>, ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManageUsers)?;
        match self.get_user_manager() {
            Ok(user_manager) => Ok(user_manager.all()),
            Err(err) => Err(Arc::new(err)),
        }
    }

    async fn contains(&self, accessor: &AccessorServerPermissions, name: &str) -> Result<bool, ArcServerStateError> {
        let target_as_grantee = Grantee::User(User::new(name.to_owned()));
        accessor.validate_self_or_has_permission(&target_as_grantee, &ServerPermission::ManageUsers)?;

        match self.get_user_manager() {
            Ok(user_manager) => match user_manager.contains(name) {
                Ok(bool) => Ok(bool),
                Err(typedb_source) => Err(Arc::new(LocalServerStateError::UserCannotBeRetrieved { typedb_source })),
            },
            Err(err) => Err(Arc::new(err)),
        }
    }

    async fn get(&self, accessor: &AccessorServerPermissions, name: &str) -> Result<User, ArcServerStateError> {
        let target_as_grantee = Grantee::User(User::new(name.to_owned()));
        accessor.validate_self_or_has_permission(&target_as_grantee, &ServerPermission::ManageUsers)?;

        match self.get_user_manager() {
            Ok(user_manager) => match user_manager.get(name) {
                Ok(get) => match get {
                    Some((user, _, _)) => Ok(user),
                    None => Err(Arc::new(LocalServerStateError::UserNotFound {})),
                },
                Err(typedb_source) => Err(Arc::new(LocalServerStateError::UserCannotBeRetrieved { typedb_source })),
            },
            Err(err) => Err(Arc::new(err)),
        }
    }

    async fn create(
        &self,
        accessor: &AccessorServerPermissions,
        user: User,
        credential: Credential,
        user_uuid: Option<Uuid>,
        credential_uuid: Option<Uuid>,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManageUsers)?;

        let user_manager = self.get_user_manager().map_err(arc_server_state_err)?;
        let user_uuid = user_uuid.unwrap_or_else(Uuid::new_v4);
        let credential_uuid = credential_uuid.unwrap_or_else(Uuid::new_v4);
        user_manager
            .create(&user, &credential, user_uuid, credential_uuid)
            .map_err(|typedb_source| arc_server_state_err(LocalServerStateError::UserCannotBeCreated { typedb_source }))
    }

    async fn update(
        &self,
        accessor: &AccessorServerPermissions,
        username: &str,
        user_update: Option<User>,
        credential_update: Option<Credential>,
    ) -> Result<(), ArcServerStateError> {
        let target_as_grantee = Grantee::User(User::new(username.to_owned()));
        accessor.validate_self_or_super(&target_as_grantee)?;

        let user_manager = self.get_user_manager().map_err(arc_server_state_err)?;
        user_manager.update(username, &user_update, &credential_update).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserCannotBeUpdated { typedb_source })
        })?;

        self.token_manager.invalidate_user(username).await;
        self.transaction_operator.close_by_owner(username).await;
        Ok(())
    }

    async fn modify_administratorship(
        &self,
        accessor: &AccessorServerPermissions,
        username: &str,
        level: UserAdminLevel,
    ) -> Result<(), ArcServerStateError> {
        self.update_administratorship(accessor, username, |user_manager| {
            user_manager.modify_administratorship(username, level)
        })
        .await
    }

    async fn revoke_administratorship(
        &self,
        accessor: &AccessorServerPermissions,
        username: &str,
        level: UserAdminLevel,
    ) -> Result<(), ArcServerStateError> {
        self.update_administratorship(accessor, username, |user_manager| {
            if user_manager.admin_level(username)? != level {
                return Err(UserUpdateError::UserDoesNotHaveRevokedAdminLevel {});
            }
            user_manager.modify_administratorship(username, UserAdminLevel::Regular)
        })
        .await
    }

    async fn delete(&self, accessor: &AccessorServerPermissions, username: &str) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManageUsers)?;

        let user_manager = self.get_user_manager().map_err(arc_server_state_err)?;
        user_manager.delete(username).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserCannotBeDeleted { typedb_source })
        })?;

        self.token_manager.invalidate_user(username).await;
        self.transaction_operator.close_by_owner(username).await;
        Ok(())
    }

    async fn verify_password(&self, username: &str, password: &str) -> Result<UserAdminLevel, ArcServerStateError> {
        match self.get_credential_verifier() {
            Ok(credential_verifier) => match credential_verifier.verify_password(username, password) {
                Ok(admin_level) => Ok(admin_level),
                Err(typedb_source) => Err(Arc::new(LocalServerStateError::AuthenticationError { typedb_source })),
            },
            Err(err) => Err(Arc::new(err)),
        }
    }

    async fn token_create(&self, username: String, password: String) -> Result<String, ArcServerStateError> {
        let admin_level = self.verify_password(&username, &password).await?;
        let accessor = match admin_level {
            UserAdminLevel::SuperAdmin => Accessor::SuperAdmin { username },
            UserAdminLevel::CeAdmin => Accessor::CeAdmin { username },
            UserAdminLevel::Regular => {
                Accessor::Permissioned { username, permissions: Arc::new(UserPermissionCache::new()) }
            }
        };
        Ok(self.token_manager.new_token(UserSession::new(accessor)).await)
    }

    async fn token_get_accessor(&self, token: &str) -> Option<Accessor> {
        self.token_manager.get_valid_token_session(token).await.map(|session| session.accessor().clone())
    }

    async fn accessor_server_permissions(
        &self,
        accessor: &Accessor,
    ) -> Result<AccessorServerPermissions, ArcServerStateError> {
        match accessor {
            Accessor::System => Ok(AccessorServerPermissions::System),
            Accessor::SuperAdmin { username } => {
                Ok(AccessorServerPermissions::SuperAdmin { username: username.clone() })
            }
            Accessor::CeAdmin { username } => Ok(AccessorServerPermissions::CeAdmin { username: username.clone() }),
            Accessor::Permissioned { username, permissions } => {
                let username = username.clone();
                // Read the version *before* reading permissions, so a concurrent grant/revoke makes the entry stale.
                let cached_at_version = self.server_permissions_version();
                let permissions = permissions.get_server_permissions(cached_at_version, || {
                    let grantee = Grantee::User(User::new(accessor.username().to_owned()));
                    let permissions = self.list_server_permissions_unrestricted(&grantee)?;
                    Ok(UserServerPermissions { cached_at_version, permissions })
                })?;
                Ok(AccessorServerPermissions::Permissioned { username, permissions })
            }
        }
    }

    async fn accessor_database_permissions(
        &self,
        accessor: &Accessor,
        database: &str,
    ) -> Result<AccessorDatabasePermissions, ArcServerStateError> {
        match accessor {
            Accessor::System => Ok(AccessorDatabasePermissions::System),
            Accessor::SuperAdmin { username } => {
                Ok(AccessorDatabasePermissions::SuperAdmin { username: username.clone() })
            }
            Accessor::CeAdmin { username } => Ok(AccessorDatabasePermissions::CeAdmin { username: username.clone() }),
            Accessor::Permissioned { username, permissions } => {
                let username = username.clone();
                let database_id = self.resolve_database_for_permissions(database)?;
                // Read the version *before* reading permissions, so a concurrent grant/revoke makes the entry stale.
                let cached_at_version = self.database_permissions_version(&database_id);
                let permissions = permissions.get_database_permissions(&database_id, cached_at_version, || {
                    let grantee = Grantee::User(User::new(accessor.username().to_owned()));
                    let permissions = self.list_database_permissions_unrestricted(&grantee, database)?;
                    let roles = self.list_database_roles_unrestricted(&grantee, database)?;
                    Ok(UserDatabasePermissions { cached_at_version, permissions, roles })
                })?;
                Ok(AccessorDatabasePermissions::Permissioned { username, permissions })
            }
        }
    }

    async fn list_server_permissions(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
    ) -> Result<HashSet<ServerPermission>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &ServerPermission::ManagePermissions)?;
        self.list_server_permissions_unrestricted(grantee)
    }

    async fn get_admin_level(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
    ) -> Result<UserAdminLevel, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &ServerPermission::ManagePermissions)?;
        let Grantee::User(user) = grantee else {
            return Ok(UserAdminLevel::Regular);
        };
        let user_manager = self.get_user_manager().map_err(arc_server_state_err)?;
        match user_manager.get(&user.name) {
            Ok(Some((_, _, admin_level))) => Ok(admin_level),
            Ok(None) => Err(arc_server_state_err(LocalServerStateError::UserNotFound {})),
            Err(typedb_source) => {
                Err(arc_server_state_err(LocalServerStateError::UserCannotBeRetrieved { typedb_source }))
            }
        }
    }

    async fn grant_server_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        permission: ServerPermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        let result = permission_manager.grant_server_permission(&grantee, &permission).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::ServerPermissionCannotBeGranted {
                typedb_source,
                grantee,
                permission,
            })
        });
        self.invalidate_server_permissions();
        result
    }

    async fn revoke_server_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        permission: ServerPermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        let result = permission_manager.revoke_server_permission(&grantee, &permission).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::ServerPermissionCannotBeRevoked {
                typedb_source,
                grantee,
                permission,
            })
        });
        self.invalidate_server_permissions();
        result
    }

    async fn list_database_permissions(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabasePermission>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &ServerPermission::ManagePermissions)?;
        self.list_database_permissions_unrestricted(&grantee, &database)
    }

    async fn list_all_database_permissions(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
    ) -> Result<Vec<(String, DatabasePermission)>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &ServerPermission::ManagePermissions)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        let permissions = permission_manager.list_all_database_permissions(grantee).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::AllDatabasePermissionsCannotBeListed {
                typedb_source,
                grantee: grantee.clone(),
            })
        })?;
        // Permissions on databases that no longer exist (e.g. a failed cleanup) are skipped.
        let database_names: HashMap<DatabaseId, String> = self
            .database_manager
            .database_names()
            .into_iter()
            .filter_map(|name| self.database_manager.database(&name).map(|db| (db.database_id(), name)))
            .collect();
        Ok(permissions
            .into_iter()
            .filter_map(|(database_id, permission)| {
                database_names.get(&database_id).map(|name| (name.clone(), permission))
            })
            .collect())
    }

    async fn grant_database_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        let database_id = self.resolve_database_for_permissions(database)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        let result = permission_manager.grant_database_permission(&grantee, &database_id, &permission).map_err(
            |typedb_source| {
                arc_server_state_err(LocalServerStateError::DatabasePermissionCannotBeGranted {
                    typedb_source,
                    grantee,
                    database: database.to_owned(),
                    permission,
                })
            },
        );
        self.invalidate_database_permissions(&database_id);
        result
    }

    async fn revoke_database_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        let database_id = self.resolve_database_for_permissions(database)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        let result = permission_manager.revoke_database_permission(&grantee, &database_id, &permission).map_err(
            |typedb_source| {
                arc_server_state_err(LocalServerStateError::DatabasePermissionCannotBeRevoked {
                    typedb_source,
                    grantee,
                    database: database.to_owned(),
                    permission,
                })
            },
        );
        self.invalidate_database_permissions(&database_id);
        result
    }

    async fn clean_up_database_permissions(&self, database_id: DatabaseId) {
        let result = match self.get_permission_manager() {
            Ok(permission_manager) => {
                permission_manager.delete_all_database_permissions(&database_id).map_err(|e| format!("{e:?}"))
            }
            Err(e) => Err(format!("{e:?}")),
        };
        self.invalidate_database_permissions(&database_id);
        if let Err(err) = result {
            event!(Level::WARN, "Failed to clean up permissions for deleted database {database_id:?}: {err}");
        }
    }

    async fn list_database_roles_for(
        &self,
        _accessor: &AccessorDatabasePermissions,
        _grantee: &Grantee,
        _database: &str,
    ) -> Result<HashSet<DatabaseRBACRole>, ArcServerStateError> {
        Err(err_rbac_unsupported_in_ce())
    }

    async fn grant_role(
        &self,
        _accessor: &AccessorDatabasePermissions,
        _grantee: Grantee,
        _database: &str,
        _role: &str,
    ) -> Result<(), ArcServerStateError> {
        Err(err_rbac_unsupported_in_ce())
    }

    async fn revoke_role(
        &self,
        _accessor: &AccessorDatabasePermissions,
        _grantee: Grantee,
        _database: &str,
        _role: &str,
    ) -> Result<(), ArcServerStateError> {
        Err(err_rbac_unsupported_in_ce())
    }

    async fn list_database_role_names_for(
        &self,
        _accessor: &AccessorDatabasePermissions,
        _grantee: &Grantee,
        _database: &str,
    ) -> Result<HashSet<String>, ArcServerStateError> {
        Err(err_rbac_unsupported_in_ce())
    }

    fn list_server_permissions_unrestricted(
        &self,
        grantee: &Grantee,
    ) -> Result<HashSet<ServerPermission>, ArcServerStateError> {
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.list_server_permissions(&grantee).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::ServerPermissionsCannotBeListed {
                typedb_source,
                grantee: grantee.clone(),
            })
        })
    }

    fn list_database_permissions_unrestricted(
        &self,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabasePermission>, ArcServerStateError> {
        let database_id = self.resolve_database_for_permissions(database)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.list_database_permissions(&grantee, &database_id).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::DatabasePermissionsCannotBeListed {
                typedb_source,
                grantee: grantee.clone(),
                database: database.to_owned(),
            })
        })
    }

    fn list_database_roles_unrestricted(
        &self,
        _grantee: &Grantee,
        _database: &str,
    ) -> Result<HashSet<DatabaseRBACRole>, ArcServerStateError> {
        // Since this is an internal call, we return an empty hashset for internal machinery to keep working.
        Ok(HashSet::new())
    }

    async fn all_groups(&self, accessor: &AccessorServerPermissions) -> Result<Vec<UserGroup>, ArcServerStateError> {
        // UserGroups is under ManagePermissions to avoid privilege escalation.
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        Ok(self.get_user_group_manager().map_err(arc_server_state_err)?.all())
    }

    async fn create_group(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
    ) -> Result<(), ArcServerStateError> {
        // UserGroups is under ManagePermissions to avoid privilege escalation.
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.create(group_name).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserGroupCannotBeCreated {
                typedb_source,
                group_name: group_name.to_owned(),
            })
        })
    }

    async fn delete_group(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        let members = self.list_group_members(accessor, group_name).await?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.delete(group_name).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserGroupCannotBeDeleted {
                typedb_source,
                group_name: group_name.to_owned(),
            })
        })?;
        for member in members {
            self.token_manager.invalidate_user_session_caches(member.name.as_str()).await;
        }
        Ok(())
    }

    async fn add_group_member(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.add_member(group_name, username).map_err(
            |typedb_source| {
                arc_server_state_err(LocalServerStateError::UserGroupMemberCannotBeAdded {
                    typedb_source,
                    group_name: group_name.to_owned(),
                    member: username.to_owned(),
                })
            },
        )?;
        self.token_manager.invalidate_user_session_caches(username).await;
        Ok(())
    }

    async fn remove_group_member(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.remove_member(group_name, username).map_err(
            |typedb_source| {
                arc_server_state_err(LocalServerStateError::UserGroupMemberCannotBeRemoved {
                    typedb_source,
                    group_name: group_name.to_owned(),
                    member: username.to_owned(),
                })
            },
        )?;
        self.token_manager.invalidate_user_session_caches(username).await;
        Ok(())
    }

    async fn list_group_members(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
    ) -> Result<Vec<User>, ArcServerStateError> {
        accessor.validate_has_permission(&ServerPermission::ManagePermissions)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.list_members(group_name).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserGroupMembersCannotBeListed {
                typedb_source,
                group_name: group_name.to_owned(),
            })
        })
    }

    async fn list_group_membership(
        &self,
        accessor: &AccessorServerPermissions,
        username: &str,
    ) -> Result<Vec<UserGroup>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(
            &Grantee::User(User::new(username.to_owned())),
            &ServerPermission::ManagePermissions,
        )?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.list_membership(username).map_err(
            |typedb_source| {
                arc_server_state_err(LocalServerStateError::UserGroupMembershipCannotBeListed {
                    typedb_source,
                    username: username.to_owned(),
                })
            },
        )
    }
}

fn err_rbac_unsupported_in_ce() -> ArcServerStateError {
    let description = "Schema-defined RBAC roles are a TypeDB enterprise feature".to_owned();
    arc_server_state_err(LocalServerStateError::NotSupportedByDistribution { description })
}

/// Super admin is a property of a user, so it can't be granted to or revoked from a group.
pub fn super_admin_username(grantee: Grantee) -> Result<String, ArcServerStateError> {
    match grantee {
        Grantee::User(user) => Ok(user.name),
        Grantee::UserGroup(_) => {
            Err(arc_server_state_err(LocalServerStateError::SuperAdminRequiresUserGrantee { grantee }))
        }
    }
}
