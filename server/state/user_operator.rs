/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::HashSet,
    fmt::Debug,
    sync::{Arc, RwLock as StdRwLock},
};

use async_trait::async_trait;
use database::{database::DatabaseId, database_manager::DatabaseManager};
use resource::constants::server::DEFAULT_USER_NAME;
use system::concepts::{Credential, DatabasePermission, DatabaseRBACRole, Grantee, SystemPermission, User, UserGroup};
use tracing::{Level, event};
use user::{permission_manager::PermissionManager, user_group_manager::UserGroupManager, user_manager::UserManager};
use uuid::Uuid;

use super::TransactionOperator;
use crate::{
    authentication::{
        Accessor, AccessorDatabasePermissions, AccessorServerPermissions,
        credential_verifier::CredentialVerifier,
        session::{UserDatabasePermissions, UserPermissionCache, UserServerPermissions},
        token_manager::TokenManager,
    },
    error::{ArcServerStateError, LocalServerStateError, arc_server_state_err},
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

    async fn verify_password(&self, username: &str, password: &str) -> Result<(), ArcServerStateError>;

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
    ) -> Result<HashSet<SystemPermission>, ArcServerStateError>;

    async fn grant_server_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        permission: SystemPermission,
    ) -> Result<(), ArcServerStateError>;

    async fn revoke_server_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        permission: SystemPermission,
    ) -> Result<(), ArcServerStateError>;

    async fn list_database_permissions(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabasePermission>, ArcServerStateError>;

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
    ) -> Result<HashSet<SystemPermission>, ArcServerStateError>;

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
pub struct LocalUserOperator {
    database_manager: Arc<DatabaseManager>,
    token_manager: Arc<TokenManager>,
    user_manager: StdRwLock<Option<Arc<UserManager>>>,
    credential_verifier: StdRwLock<Option<Arc<CredentialVerifier>>>,
    permission_manager: StdRwLock<Option<Arc<PermissionManager>>>,
    user_group_manager: StdRwLock<Option<Arc<UserGroupManager>>>,
    transaction_operator: Arc<dyn TransactionOperator>,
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
            user_manager: StdRwLock::new(None),
            credential_verifier: StdRwLock::new(None),
            permission_manager: StdRwLock::new(None),
            user_group_manager: StdRwLock::new(None),
            transaction_operator,
        }
    }

    fn try_load_system_managers(&self) {
        if let Some(system_db) = self.database_manager.database_unrestricted(SYSTEM_DB) {
            let user_manager = Arc::new(UserManager::new(system_db.clone()));
            let credential_verifier = Arc::new(CredentialVerifier::new(user_manager.clone()));
            let permission_manager = Arc::new(PermissionManager::new(system_db.clone()));
            let user_group_manager = Arc::new(UserGroupManager::new(system_db));
            *self.user_manager.write().unwrap() = Some(user_manager);
            *self.credential_verifier.write().unwrap() = Some(credential_verifier);
            *self.permission_manager.write().unwrap() = Some(permission_manager);
            *self.user_group_manager.write().unwrap() = Some(user_group_manager);
        }
    }

    fn get_user_group_manager(&self) -> Result<Arc<UserGroupManager>, LocalServerStateError> {
        if let Some(gm) = self.user_group_manager.read().unwrap().clone() {
            return Ok(gm);
        }
        self.try_load_system_managers();
        self.user_group_manager.read().unwrap().clone().ok_or(LocalServerStateError::NotInitialised {})
    }

    fn get_user_manager(&self) -> Result<Arc<UserManager>, LocalServerStateError> {
        if let Some(um) = self.user_manager.read().unwrap().clone() {
            return Ok(um);
        }
        self.try_load_system_managers();
        self.user_manager.read().unwrap().clone().ok_or(LocalServerStateError::NotInitialised {})
    }

    fn get_credential_verifier(&self) -> Result<Arc<CredentialVerifier>, LocalServerStateError> {
        if let Some(cv) = self.credential_verifier.read().unwrap().clone() {
            return Ok(cv);
        }
        self.try_load_system_managers();
        self.credential_verifier.read().unwrap().clone().ok_or(LocalServerStateError::NotInitialised {})
    }

    fn get_permission_manager(&self) -> Result<Arc<PermissionManager>, LocalServerStateError> {
        if let Some(pm) = self.permission_manager.read().unwrap().clone() {
            return Ok(pm);
        }
        self.try_load_system_managers();
        self.permission_manager.read().unwrap().clone().ok_or(LocalServerStateError::NotInitialised {})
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
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;
        match self.get_user_manager() {
            Ok(user_manager) => Ok(user_manager.all()),
            Err(err) => Err(Arc::new(err)),
        }
    }

    async fn contains(&self, accessor: &AccessorServerPermissions, name: &str) -> Result<bool, ArcServerStateError> {
        let target_as_grantee = Grantee::User(User::new(name.to_owned()));
        accessor.validate_self_or_has_permission(&target_as_grantee, &SystemPermission::ManageUsers)?;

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
        accessor.validate_self_or_has_permission(&target_as_grantee, &SystemPermission::ManageUsers)?;

        match self.get_user_manager() {
            Ok(user_manager) => match user_manager.get(name) {
                Ok(get) => match get {
                    Some((user, _)) => Ok(user),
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
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;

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

    async fn delete(&self, accessor: &AccessorServerPermissions, username: &str) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;

        let user_manager = self.get_user_manager().map_err(arc_server_state_err)?;
        user_manager.delete(username).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserCannotBeDeleted { typedb_source })
        })?;

        self.token_manager.invalidate_user(username).await;
        self.transaction_operator.close_by_owner(username).await;
        Ok(())
    }

    async fn verify_password(&self, username: &str, password: &str) -> Result<(), ArcServerStateError> {
        if !self.is_initialised() {
            return Err(Arc::new(LocalServerStateError::NotInitialised {}));
        }
        match self.get_credential_verifier() {
            Ok(credential_verifier) => match credential_verifier.verify_password(username, password) {
                Ok(()) => Ok(()),
                Err(typedb_source) => Err(Arc::new(LocalServerStateError::AuthenticationError { typedb_source })),
            },
            Err(err) => Err(Arc::new(err)),
        }
    }

    async fn token_create(&self, username: String, password: String) -> Result<String, ArcServerStateError> {
        self.verify_password(&username, &password).await?;
        let accessor = if username == DEFAULT_USER_NAME {
            Accessor::SuperAdmin { username }
        } else {
            Accessor::Permissioned { username, permissions: Arc::new(UserPermissionCache::new()) }
        };
        Ok(self.token_manager.new_token(accessor).await)
    }

    async fn token_get_accessor(&self, token: &str) -> Option<Accessor> {
        self.token_manager.get_valid_token_accessor(token).await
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
            Accessor::Permissioned { username, permissions } => {
                let username = username.clone();
                let permissions = permissions.get_server_permissions(|| {
                    let grantee = Grantee::User(User::new(accessor.username().to_owned()));
                    let staleness_checker = self
                        .get_permission_manager()
                        .map_err(arc_server_state_err)?
                        .server_permissions_staleness_checker();
                    let cached_at_version = staleness_checker.current_version();
                    let permissions = self.list_server_permissions_unrestricted(&grantee)?;
                    Ok(UserServerPermissions { cached_at_version, staleness_checker, permissions })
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
            Accessor::Permissioned { username, permissions } => {
                let username = username.clone();
                let database_id = self.resolve_database_for_permissions(database)?;
                let permissions = permissions.get_database_permissions(&database_id, || {
                    let grantee = Grantee::User(User::new(accessor.username().to_owned()));
                    let staleness_checker = self
                        .get_permission_manager()
                        .map_err(arc_server_state_err)?
                        .database_permissions_staleness_checker(&database_id);
                    let cached_at_version = staleness_checker.current_version();
                    let permissions = self.list_database_permissions_unrestricted(&grantee, database)?;
                    let roles = self.list_database_roles_unrestricted(&grantee, database)?;
                    Ok(UserDatabasePermissions { cached_at_version, staleness_checker, permissions, roles })
                })?;
                Ok(AccessorDatabasePermissions::Permissioned { username, permissions })
            }
        }
    }

    async fn list_server_permissions(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
    ) -> Result<HashSet<SystemPermission>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &SystemPermission::ManagePermissions)?;
        self.list_server_permissions_unrestricted(grantee)
    }

    async fn grant_server_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        permission: SystemPermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.grant_server_permission(&grantee, &permission).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::SystemPermissionCannotBeGranted {
                typedb_source,
                grantee,
                permission,
            })
        })
    }

    async fn revoke_server_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        permission: SystemPermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.revoke_server_permission(&grantee, &permission).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::SystemPermissionCannotBeRevoked {
                typedb_source,
                grantee,
                permission,
            })
        })
    }

    async fn list_database_permissions(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabasePermission>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &SystemPermission::ManagePermissions)?;
        self.list_database_permissions_unrestricted(&grantee, &database)
    }

    async fn grant_database_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        let database_id = self.resolve_database_for_permissions(database)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.grant_database_permission(&grantee, &database_id, &permission).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::DatabasePermissionCannotBeGranted {
                typedb_source,
                grantee,
                database: database.to_owned(),
                permission,
            })
        })
    }

    async fn revoke_database_permission(
        &self,
        accessor: &AccessorServerPermissions,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        let database_id = self.resolve_database_for_permissions(database)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.revoke_database_permission(&grantee, &database_id, &permission).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::DatabasePermissionCannotBeRevoked {
                typedb_source,
                grantee,
                database: database.to_owned(),
                permission,
            })
        })
    }

    async fn clean_up_database_permissions(&self, database_id: DatabaseId) {
        let result = match self.get_permission_manager() {
            Ok(permission_manager) => {
                permission_manager.delete_all_database_permissions(&database_id).map_err(|e| format!("{e:?}"))
            }
            Err(e) => Err(format!("{e:?}")),
        };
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
    ) -> Result<HashSet<SystemPermission>, ArcServerStateError> {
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
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        Ok(self.get_user_group_manager().map_err(arc_server_state_err)?.all())
    }

    async fn create_group(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
    ) -> Result<(), ArcServerStateError> {
        // UserGroups is under ManagePermissions to avoid privilege escalation.
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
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
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        let members = self.list_group_members(accessor, group_name).await?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.delete(group_name).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserGroupCannotBeDeleted {
                typedb_source,
                group_name: group_name.to_owned(),
            })
        })?;
        for member in members {
            self.token_manager.invalidate_user_permission_cache(member.name.as_str()).await;
        }
        Ok(())
    }

    async fn add_group_member(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.add_member(group_name, username).map_err(
            |typedb_source| {
                arc_server_state_err(LocalServerStateError::UserGroupMemberCannotBeAdded {
                    typedb_source,
                    group_name: group_name.to_owned(),
                    member: username.to_owned(),
                })
            },
        )?;
        self.token_manager.invalidate_user_permission_cache(username).await;
        Ok(())
    }

    async fn remove_group_member(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.remove_member(group_name, username).map_err(
            |typedb_source| {
                arc_server_state_err(LocalServerStateError::UserGroupMemberCannotBeRemoved {
                    typedb_source,
                    group_name: group_name.to_owned(),
                    member: username.to_owned(),
                })
            },
        )?;
        self.token_manager.invalidate_user_permission_cache(username).await;
        Ok(())
    }

    async fn list_group_members(
        &self,
        accessor: &AccessorServerPermissions,
        group_name: &str,
    ) -> Result<Vec<User>, ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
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
            &SystemPermission::ManagePermissions,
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
