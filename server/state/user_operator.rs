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
use concept::rbac::RBACRole;
use database::{database::DatabaseUid, database_manager::DatabaseManager};
use encoding::graph::rbac::RBACRoleVertex;
use resource::constants::server::DEFAULT_USER_NAME;
use system::concepts::{Credential, DatabasePermission, Grantee, SchemaDefinedRole, SystemPermission, User, UserGroup};
use user::{
    errors::{PermissionManagementError, UserGroupCreateError, UserGroupDeleteError, UserGroupMemberError},
    permission_manager::PermissionManager,
    user_group_manager::UserGroupManager,
    user_manager::UserManager,
};
use uuid::Uuid;

use super::TransactionOperator;
use crate::{
    authentication::{
        Accessor, DatabaseAccessorProfile, SystemAccessorProfile,
        credential_verifier::CredentialVerifier,
        session::{UserDatabasePermissions, UserSession, UserSystemPermissions},
        token_manager::TokenManager,
    },
    error::{ArcServerStateError, LocalServerStateError, arc_server_state_err},
    system_init,
    system_init::SYSTEM_DB,
};

#[async_trait]
pub trait UserOperator: Debug + Send + Sync {
    fn is_initialised(&self) -> bool;

    async fn all(&self, accessor: &SystemAccessorProfile) -> Result<Vec<User>, ArcServerStateError>;

    async fn contains(&self, accessor: &SystemAccessorProfile, name: &str) -> Result<bool, ArcServerStateError>;

    async fn get(&self, accessor: &SystemAccessorProfile, name: &str) -> Result<User, ArcServerStateError>;

    async fn create(
        &self,
        accessor: &SystemAccessorProfile,
        user: User,
        credential: Credential,
        user_uuid: Option<Uuid>,
        credential_uuid: Option<Uuid>,
    ) -> Result<(), ArcServerStateError>;

    async fn update(
        &self,
        accessor: &SystemAccessorProfile,
        username: &str,
        user_update: Option<User>,
        credential_update: Option<Credential>,
    ) -> Result<(), ArcServerStateError>;

    async fn delete(&self, accessor: &SystemAccessorProfile, username: &str) -> Result<(), ArcServerStateError>;

    async fn verify_password(&self, username: &str, password: &str) -> Result<(), ArcServerStateError>;

    async fn token_create(&self, username: String, password: String) -> Result<String, ArcServerStateError>;

    async fn token_get_accessor(&self, token: &str) -> Option<Accessor>;

    async fn as_system_accessor(&self, accessor: &Accessor) -> Result<SystemAccessorProfile, ArcServerStateError>;

    async fn as_database_accessor(
        &self,
        accessor: &Accessor,
        database: &str,
    ) -> Result<DatabaseAccessorProfile, ArcServerStateError>;

    async fn list_system_permissions(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: &Grantee,
    ) -> Result<HashSet<SystemPermission>, ArcServerStateError>;

    async fn grant_system_permission(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: Grantee,
        permission: SystemPermission,
    ) -> Result<(), ArcServerStateError>;

    async fn revoke_system_permission(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: Grantee,
        permission: SystemPermission,
    ) -> Result<(), ArcServerStateError>;

    async fn list_database_permissions(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabasePermission>, ArcServerStateError>;

    async fn grant_database_permission(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError>;

    async fn revoke_database_permission(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError>;

    async fn list_database_roles_for(
        &self,
        accessor: &DatabaseAccessorProfile,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<SchemaDefinedRole>, ArcServerStateError>;

    async fn grant_role(
        &self,
        accessor: &DatabaseAccessorProfile,
        grantee: Grantee,
        database: &str,
        role: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn revoke_role(
        &self,
        accessor: &DatabaseAccessorProfile,
        grantee: Grantee,
        database: &str,
        role: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn list_database_role_names_for(
        &self,
        accessor: &DatabaseAccessorProfile,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<String>, ArcServerStateError>;

    fn list_system_permissions_unrestricted(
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
    ) -> Result<HashSet<SchemaDefinedRole>, ArcServerStateError>;

    async fn all_groups(&self, accessor: &SystemAccessorProfile) -> Result<Vec<UserGroup>, ArcServerStateError>;

    async fn create_group(&self, accessor: &SystemAccessorProfile, group_name: &str)
    -> Result<(), ArcServerStateError>;

    async fn delete_group(&self, accessor: &SystemAccessorProfile, group_name: &str)
    -> Result<(), ArcServerStateError>;

    async fn add_group_member(
        &self,
        accessor: &SystemAccessorProfile,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn remove_group_member(
        &self,
        accessor: &SystemAccessorProfile,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError>;

    async fn list_group_members(
        &self,
        accessor: &SystemAccessorProfile,
        group_name: &str,
    ) -> Result<Vec<User>, ArcServerStateError>;

    async fn list_group_membership(
        &self,
        accessor: &SystemAccessorProfile,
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

    fn resolve_database_for_permissions(&self, database: &str) -> Result<DatabaseUid, PermissionManagementError> {
        if let Some(db) = self.database_manager.database(database) {
            Ok(db.database_id())
        } else {
            Err(PermissionManagementError::DatabaseNotFound { database: database.to_owned() })
        }
    }

    fn resolve_role(&self, database: &str, role_name: &str) -> Result<SchemaDefinedRole, PermissionManagementError> {
        let Some(db) = self.database_manager.database(database) else {
            return Err(PermissionManagementError::DatabaseNotFound { database: database.to_owned() });
        };
        if let Some(role) = db.rbac_cache().get_rbac_role(role_name) {
            Ok(SchemaDefinedRole { database: db.database_id(), role_id: role.vertex().role_id() })
        } else {
            Err(PermissionManagementError::RoleNotFound { database: database.to_owned(), role: role_name.to_owned() })
        }
    }
}

#[async_trait]
impl UserOperator for LocalUserOperator {
    fn is_initialised(&self) -> bool {
        let Some(system_db) = self.database_manager.database_unrestricted(SYSTEM_DB) else {
            return false;
        };
        system_init::is_schema_upto_date(system_db.clone())
            && UserManager::new(system_db).contains(DEFAULT_USER_NAME).unwrap_or(false)
    }

    async fn all(&self, accessor: &SystemAccessorProfile) -> Result<Vec<User>, ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;
        match self.get_user_manager() {
            Ok(user_manager) => Ok(user_manager.all()),
            Err(err) => Err(Arc::new(err)),
        }
    }

    async fn contains(&self, accessor: &SystemAccessorProfile, name: &str) -> Result<bool, ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;

        match self.get_user_manager() {
            Ok(user_manager) => match user_manager.contains(name) {
                Ok(bool) => Ok(bool),
                Err(typedb_source) => Err(Arc::new(LocalServerStateError::UserCannotBeRetrieved { typedb_source })),
            },
            Err(err) => Err(Arc::new(err)),
        }
    }

    async fn get(&self, accessor: &SystemAccessorProfile, name: &str) -> Result<User, ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;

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
        accessor: &SystemAccessorProfile,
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
        accessor: &SystemAccessorProfile,
        username: &str,
        user_update: Option<User>,
        credential_update: Option<Credential>,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;

        let user_manager = self.get_user_manager().map_err(arc_server_state_err)?;
        user_manager.update(username, &user_update, &credential_update).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserCannotBeUpdated { typedb_source })
        })?;

        self.token_manager.invalidate_user(username).await;
        self.transaction_operator.close_by_owner(username).await;
        Ok(())
    }

    async fn delete(&self, accessor: &SystemAccessorProfile, username: &str) -> Result<(), ArcServerStateError> {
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
            Accessor::Default
        } else {
            Accessor::Session(Arc::new(UserSession::new(username)))
        };
        Ok(self.token_manager.new_token(accessor).await)
    }

    async fn token_get_accessor(&self, token: &str) -> Option<Accessor> {
        self.token_manager.get_valid_token_accessor(token).await
    }

    async fn as_system_accessor(&self, accessor: &Accessor) -> Result<SystemAccessorProfile, ArcServerStateError> {
        match accessor {
            Accessor::Default => Ok(SystemAccessorProfile::Default),
            Accessor::Session(session) => {
                let username = session.username().to_owned();
                let permissions = session.get_system_permissions(|| {
                    let grantee = Grantee::User(User::new(accessor.username().to_owned()));
                    let permissions = self.list_system_permissions_unrestricted(&grantee)?;
                    Ok(UserSystemPermissions { permissions })
                })?;
                Ok(SystemAccessorProfile::Session { username, permissions })
            }
        }
    }

    async fn as_database_accessor(
        &self,
        accessor: &Accessor,
        database: &str,
    ) -> Result<DatabaseAccessorProfile, ArcServerStateError> {
        match accessor {
            Accessor::Default => Ok(DatabaseAccessorProfile::Default),
            Accessor::Session(session) => {
                let username = session.username().to_owned();
                let database_id = self.resolve_database_for_permissions(database).map_err(|typedb_source| {
                    arc_server_state_err(LocalServerStateError::PermissionReadError { typedb_source })
                })?;
                let permissions = session.get_database_permissions(&database_id, || {
                    let grantee = Grantee::User(User::new(accessor.username().to_owned()));
                    let permissions = self.list_database_permissions_unrestricted(&grantee, database)?;
                    let roles = self.list_database_roles_unrestricted(&grantee, database)?;
                    Ok(UserDatabasePermissions { permissions, roles })
                })?;
                Ok(DatabaseAccessorProfile::Session { username, permissions })
            }
        }
    }

    async fn list_system_permissions(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: &Grantee,
    ) -> Result<HashSet<SystemPermission>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &SystemPermission::ManagePermissions)?;
        self.list_system_permissions_unrestricted(grantee)
    }

    async fn grant_system_permission(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: Grantee,
        permission: SystemPermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.grant_system_permission(&grantee, &permission).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::SystemPermissionCannotBeGranted {
                typedb_source,
                grantee,
                permission,
            })
        })
    }

    async fn revoke_system_permission(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: Grantee,
        permission: SystemPermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.revoke_system_permission(&grantee, &permission).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::SystemPermissionCannotBeRevoked {
                typedb_source,
                grantee,
                permission,
            })
        })
    }

    async fn list_database_permissions(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabasePermission>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &SystemPermission::ManagePermissions)?;
        self.list_database_permissions_unrestricted(&grantee, &database)
    }

    async fn grant_database_permission(
        &self,
        accessor: &SystemAccessorProfile,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        let database_id = self.resolve_database_for_permissions(database).map_err(|typedb_source| {
            LocalServerStateError::DatabasePermissionCannotBeGranted {
                typedb_source,
                grantee: grantee.clone(),
                database: database.to_owned(),
                permission: permission.clone(),
            }
        })?;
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
        accessor: &SystemAccessorProfile,
        grantee: Grantee,
        database: &str,
        permission: DatabasePermission,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManagePermissions)?;
        let database_id = self.resolve_database_for_permissions(database).map_err(|typedb_source| {
            LocalServerStateError::DatabasePermissionCannotBeRevoked {
                typedb_source,
                grantee: grantee.clone(),
                database: database.to_owned(),
                permission: permission.clone(),
            }
        })?;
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

    async fn list_database_roles_for(
        &self,
        accessor: &DatabaseAccessorProfile,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<SchemaDefinedRole>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &DatabasePermission::ManageRoles)?;
        self.list_database_roles_unrestricted(grantee, database)
    }

    async fn grant_role(
        &self,
        accessor: &DatabaseAccessorProfile,
        grantee: Grantee,
        database: &str,
        role: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&DatabasePermission::ManageRoles)?;
        let map_err = |typedb_source| {
            arc_server_state_err(LocalServerStateError::RoleCannotBeGranted {
                typedb_source,
                grantee: grantee.clone(),
                database: database.to_owned(),
                role: role.to_owned(),
            })
        };
        let resolved_role = self.resolve_role(database, role).map_err(map_err)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.grant_role(&grantee, &resolved_role).map_err(map_err)?;
        Ok(())
    }

    async fn revoke_role(
        &self,
        accessor: &DatabaseAccessorProfile,
        grantee: Grantee,
        database: &str,
        role: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&DatabasePermission::ManageRoles)?;
        let map_err = |typedb_source| {
            arc_server_state_err(LocalServerStateError::RoleCannotBeRevoked {
                typedb_source,
                grantee: grantee.clone(),
                database: database.to_owned(),
                role: role.to_owned(),
            })
        };
        let resolved_role = self.resolve_role(database, role).map_err(map_err)?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager.revoke_role(&grantee, &resolved_role).map_err(map_err)?;
        Ok(())
    }

    async fn list_database_role_names_for(
        &self,
        accessor: &DatabaseAccessorProfile,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<String>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(grantee, &DatabasePermission::ManageRoles)?;
        let roles = self.list_database_roles_unrestricted(grantee, &database)?;
        let Some(db) = self.database_manager.database(database) else {
            return Err(arc_server_state_err(LocalServerStateError::RolesCannotBeListed {
                typedb_source: PermissionManagementError::DatabaseNotFound { database: database.to_owned() },
                grantee: grantee.clone(),
                database: database.to_owned(),
            }));
        };
        let rbac_cache = db.rbac_cache();
        let role_names = roles
            .into_iter()
            .map(|sdr| RBACRole::new(RBACRoleVertex::new(sdr.role_id)))
            .filter_map(|role| {
                // Dangling role-assignments can be None.
                rbac_cache.get_role_name(&role).map(|name| name.to_owned())
            })
            .collect();

        Ok(role_names)
    }

    fn list_system_permissions_unrestricted(
        &self,
        grantee: &Grantee,
    ) -> Result<HashSet<SystemPermission>, ArcServerStateError> {
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager
            .list_system_permissions(&grantee)
            .map_err(|typedb_source| {
                arc_server_state_err(LocalServerStateError::SystemPermissionsCannotBeListed {
                    typedb_source,
                    grantee: grantee.clone(),
                })
            })
            .map(|perms| perms.into_iter().map(SystemPermission::from).collect())
    }

    fn list_database_permissions_unrestricted(
        &self,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<DatabasePermission>, ArcServerStateError> {
        let database_id = self.resolve_database_for_permissions(database).map_err(|typedb_source| {
            LocalServerStateError::DatabasePermissionsCannotBeListed {
                typedb_source,
                grantee: grantee.clone(),
                database: database.to_owned(),
            }
        })?;
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        permission_manager
            .list_database_permissions(&grantee, &database_id)
            .map_err(|typedb_source| {
                arc_server_state_err(LocalServerStateError::DatabasePermissionsCannotBeListed {
                    typedb_source,
                    grantee: grantee.clone(),
                    database: database.to_owned(),
                })
            })
            .map(|perms| perms.into_iter().map(DatabasePermission::from).collect())
    }

    fn list_database_roles_unrestricted(
        &self,
        grantee: &Grantee,
        database: &str,
    ) -> Result<HashSet<SchemaDefinedRole>, ArcServerStateError> {
        let Some(db) = self.database_manager.database(database) else {
            return Err(arc_server_state_err(LocalServerStateError::RolesCannotBeListed {
                typedb_source: PermissionManagementError::DatabaseNotFound { database: database.to_owned() },
                grantee: grantee.clone(),
                database: database.to_owned(),
            }));
        };
        let database_id = db.database_id();
        let permission_manager = self.get_permission_manager().map_err(arc_server_state_err)?;
        let mut roles = permission_manager.list_database_roles(&grantee, &database_id).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::RolesCannotBeListed {
                typedb_source,
                grantee: grantee.clone(),
                database: database.to_owned(),
            })
        })?;
        let rbac_cache = db.rbac_cache();
        roles.retain(|sdr| rbac_cache.get_role_name(&RBACRole::new(RBACRoleVertex::new(sdr.role_id))).is_some());
        Ok(roles)
    }

    async fn all_groups(&self, accessor: &SystemAccessorProfile) -> Result<Vec<UserGroup>, ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;
        Ok(self.get_user_group_manager().map_err(arc_server_state_err)?.all())
    }

    async fn create_group(
        &self,
        accessor: &SystemAccessorProfile,
        group_name: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.create(group_name).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserGroupCannotBeCreated {
                typedb_source,
                group_name: group_name.to_owned(),
            })
        })
    }

    async fn delete_group(
        &self,
        accessor: &SystemAccessorProfile,
        group_name: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.delete(group_name).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserGroupCannotBeDeleted {
                typedb_source,
                group_name: group_name.to_owned(),
            })
        })
    }

    async fn add_group_member(
        &self,
        accessor: &SystemAccessorProfile,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.add_member(group_name, username).map_err(
            |typedb_source| {
                arc_server_state_err(LocalServerStateError::UserGroupMemberCannotBeAdded {
                    typedb_source,
                    group_name: group_name.to_owned(),
                    member: username.to_owned(),
                })
            },
        )
    }

    async fn remove_group_member(
        &self,
        accessor: &SystemAccessorProfile,
        group_name: &str,
        username: &str,
    ) -> Result<(), ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.remove_member(group_name, username).map_err(
            |typedb_source| {
                arc_server_state_err(LocalServerStateError::UserGroupMemberCannotBeRemoved {
                    typedb_source,
                    group_name: group_name.to_owned(),
                    member: username.to_owned(),
                })
            },
        )
    }

    async fn list_group_members(
        &self,
        accessor: &SystemAccessorProfile,
        group_name: &str,
    ) -> Result<Vec<User>, ArcServerStateError> {
        accessor.validate_has_permission(&SystemPermission::ManageUsers)?;
        self.get_user_group_manager().map_err(arc_server_state_err)?.list_members(group_name).map_err(|typedb_source| {
            arc_server_state_err(LocalServerStateError::UserGroupMembersCannotBeListed {
                typedb_source,
                group_name: group_name.to_owned(),
            })
        })
    }

    async fn list_group_membership(
        &self,
        accessor: &SystemAccessorProfile,
        username: &str,
    ) -> Result<Vec<UserGroup>, ArcServerStateError> {
        accessor.validate_self_or_has_permission(
            &Grantee::User(User::new(username.to_owned())),
            &SystemPermission::ManageUsers,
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
