/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use std::sync::Arc;

use axum::RequestPartsExt;
use axum_extra::{
    TypedHeader,
    headers::{Authorization, authorization::Bearer},
};
use error::typedb_error;
use http::Extensions;
use system::concepts::{DatabasePermission, Grantee, ServerPermission};
use tonic::metadata::MetadataMap;

use crate::{
    authentication::session::{UserDatabasePermissions, UserPermissionCache, UserServerPermissions},
    error::{ArcServerStateError, LocalServerStateError, PermissionRequirement, arc_server_state_err},
    state::ServerState,
};

pub(crate) mod credential_verifier;
pub mod session;
pub(crate) mod token_manager;

pub const HTTP_AUTHORIZATION_FIELD: &str = "authorization";
pub const HTTP_BEARER_PREFIX: &str = "Bearer ";

pub(crate) async fn extract_parts_authorization_token(mut parts: http::request::Parts) -> Option<String> {
    parts
        .extract::<TypedHeader<Authorization<Bearer>>>()
        .await
        .map(|header| {
            let TypedHeader(Authorization(bearer)) = header;
            bearer.token().to_string()
        })
        .ok()
}

pub(crate) fn extract_metadata_authorization_token(metadata: &MetadataMap) -> Option<String> {
    let Some(Ok(authorization)) = metadata.get(HTTP_AUTHORIZATION_FIELD).map(|value| value.to_str()) else {
        return None;
    };
    authorization.strip_prefix(HTTP_BEARER_PREFIX).map(|token| token.to_string())
}

pub(crate) fn extract_metadata_accessor(metadata: &MetadataMap) -> Option<String> {
    let Some(Ok(authorization)) = metadata.get(HTTP_AUTHORIZATION_FIELD).map(|value| value.to_str()) else {
        return None;
    };
    authorization.strip_prefix(HTTP_BEARER_PREFIX).map(|token| token.to_string())
}

pub(crate) async fn authenticate<T>(
    server_state: Arc<ServerState>,
    request: http::Request<T>,
) -> Result<http::Request<T>, AuthenticationError> {
    let (mut parts, body) = request.into_parts();

    match extract_parts_authorization_token(parts.clone()).await {
        Some(token) => {
            let accessor =
                server_state.users().token_get_accessor(&token).await.ok_or(AuthenticationError::InvalidToken {})?;
            parts.extensions.insert(accessor);
            Ok(http::Request::from_parts(parts, body))
        }
        None => Err(AuthenticationError::MissingToken {}),
    }
}

const SYSTEM_ACCESSOR_NAME: &str = "_SYSTEM_ACCESSOR";
#[derive(Debug)]
pub enum AccessorPermissions<P> {
    System,
    SuperAdmin {
        username: String,
    },
    /// Every permission except ManagePermissions, and never super admin.
    CeAdmin {
        username: String,
    },
    Permissioned {
        username: String,
        permissions: Arc<P>,
    },
}

pub type Accessor = AccessorPermissions<UserPermissionCache>;
pub type AccessorServerPermissions = AccessorPermissions<UserServerPermissions>;
pub type AccessorDatabasePermissions = AccessorPermissions<UserDatabasePermissions>;

// Manual impl: derive would needlessly require P: Clone.
impl<P> Clone for AccessorPermissions<P> {
    fn clone(&self) -> Self {
        match self {
            Self::System => Self::System,
            Self::SuperAdmin { username } => Self::SuperAdmin { username: username.clone() },
            Self::CeAdmin { username } => Self::CeAdmin { username: username.clone() },
            Self::Permissioned { username, permissions } => {
                Self::Permissioned { username: username.clone(), permissions: permissions.clone() }
            }
        }
    }
}

impl<P> AccessorPermissions<P> {
    pub fn username(&self) -> &str {
        match self {
            Self::System => SYSTEM_ACCESSOR_NAME,
            Self::SuperAdmin { username } | Self::CeAdmin { username } => username.as_str(),
            Self::Permissioned { username, .. } => username.as_str(),
        }
    }
}

/// What the token manager holds for each token: it only needs to know whose session it is,
/// and how to drop whatever the session has cached.
#[derive(Debug, Clone)]
pub struct UserSession(Accessor);

impl UserSession {
    pub fn new(accessor: Accessor) -> Self {
        Self(accessor)
    }

    pub fn accessor(&self) -> &Accessor {
        &self.0
    }

    pub fn username(&self) -> &str {
        self.0.username()
    }

    pub(crate) fn invalidate_caches(&mut self) {
        match &mut self.0 {
            Accessor::Permissioned { permissions, .. } => *permissions = Arc::new(UserPermissionCache::new()),
            Accessor::System | Accessor::SuperAdmin { .. } | Accessor::CeAdmin { .. } => (),
        }
    }
}

impl Accessor {
    pub fn from_extensions(extensions: &Extensions) -> Result<Self, AuthenticationError> {
        extensions.get::<Self>().cloned().ok_or_else(|| AuthenticationError::CorruptedAccessor {})
    }
}

// CAREFUL: Do not reorder these errors as we depend on errors codes in drivers.
typedb_error! {
    pub AuthenticationError(component = "Authentication", prefix = "AUT") {
        InvalidCredential(1, "Invalid credential supplied."),
        MissingToken(2, "Missing token (expected as the authorization bearer)."),
        InvalidToken(3, "Invalid token supplied."),
        CorruptedAccessor(4, "Could not identify the mandatory request's accessor. This might be an authentication bug."),
    }
}

impl AccessorServerPermissions {
    fn is_self(&self, grantee: &Grantee) -> bool {
        match grantee {
            Grantee::User(user) => self.username() == user.name.as_str(),
            Grantee::UserGroup(_) => false,
        }
    }

    pub(crate) fn is_super_admin(&self) -> bool {
        match self {
            Self::System => true,
            Self::SuperAdmin { .. } => true,
            Self::CeAdmin { .. } | Self::Permissioned { .. } => false,
        }
    }

    pub(crate) fn validate_self_or_super(&self, grantee: &Grantee) -> Result<(), ArcServerStateError> {
        if self.is_self(grantee) || self.is_super_admin() {
            Ok(())
        } else {
            Err(arc_server_state_err(LocalServerStateError::PermissionDenied {
                accessor: self.username().to_owned(),
                permission: PermissionRequirement::SuperAdmin,
            }))
        }
    }

    pub fn validate_self_or_has_permission(
        &self,
        grantee: &Grantee,
        permission: &ServerPermission,
    ) -> Result<(), ArcServerStateError> {
        match grantee {
            Grantee::User(user) if self.username() == user.name.as_str() => Ok(()),
            Grantee::User(_) | Grantee::UserGroup(_) => self.validate_has_permission(permission),
        }
    }

    pub fn validate_has_permission(&self, permission: &ServerPermission) -> Result<(), ArcServerStateError> {
        let has_permission = match self {
            Self::System => true,
            Self::SuperAdmin { .. } => true,
            Self::CeAdmin { .. } => *permission != ServerPermission::ManagePermissions,
            Self::Permissioned { permissions, .. } => permissions.permissions.contains(&permission),
        };
        if has_permission {
            Ok(())
        } else {
            Err(arc_server_state_err(LocalServerStateError::PermissionDenied {
                accessor: self.username().to_owned(),
                permission: PermissionRequirement::Server(permission.clone()),
            }))
        }
    }
}

impl AccessorDatabasePermissions {
    pub fn validate_has_permission(&self, permission: &DatabasePermission) -> Result<(), ArcServerStateError> {
        let has_permission = match self {
            Self::System => true,
            Self::SuperAdmin { .. } | Self::CeAdmin { .. } => true,
            Self::Permissioned { permissions, .. } => match permission {
                DatabasePermission::TransactionRead => {
                    permissions.permissions.contains(&DatabasePermission::TransactionRead)
                        || permissions.permissions.contains(&DatabasePermission::TransactionWrite)
                        || permissions.permissions.contains(&DatabasePermission::TransactionSchema)
                }
                DatabasePermission::TransactionWrite => {
                    permissions.permissions.contains(&DatabasePermission::TransactionWrite)
                        || permissions.permissions.contains(&DatabasePermission::TransactionSchema)
                }
                DatabasePermission::TransactionSchema => {
                    permissions.permissions.contains(&DatabasePermission::TransactionSchema)
                }
                DatabasePermission::ManageRoles => permissions.permissions.contains(&permission),
            },
        };
        if has_permission {
            Ok(())
        } else {
            Err(arc_server_state_err(LocalServerStateError::PermissionDenied {
                accessor: self.username().to_owned(),
                permission: PermissionRequirement::Database(permission.clone()),
            }))
        }
    }
}
