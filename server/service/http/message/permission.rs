/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use serde::{Deserialize, Serialize};
use system::concepts::{DatabasePermission, ServerPermission};

use crate::service::http::message::from_request_parts_impl;

#[derive(Debug)]
pub(crate) struct UserGroupPath {
    pub(crate) group_name: String,
}

from_request_parts_impl!(UserGroupPath { group_name: String });

/// JSON form of a permission, mirroring the `typedb_protocol::permissions::Permission` oneof.
///
/// Examples:
///   `{ "type": "superAdmin" }`
///   `{ "type": "ceAdmin" }`
///   `{ "type": "manageUsers" }`
///   `{ "type": "txRead", "database": "social" }`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum PermissionPayload {
    SuperAdmin,
    CeAdmin,
    ManageUsers,
    ManageDatabases,
    ManagePermissions,
    TxRead { database: String },
    TxWrite { database: String },
    TxSchema { database: String },
    ManageRoles { database: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionsResponse {
    pub permissions: Vec<PermissionPayload>,
}

pub(crate) fn encode_server_permission(permission: ServerPermission) -> PermissionPayload {
    match permission {
        ServerPermission::ManageUsers => PermissionPayload::ManageUsers,
        ServerPermission::ManageDatabases => PermissionPayload::ManageDatabases,
        ServerPermission::ManagePermissions => PermissionPayload::ManagePermissions,
    }
}

pub(crate) fn encode_database_permission(permission: DatabasePermission, database: String) -> PermissionPayload {
    match permission {
        DatabasePermission::TransactionRead => PermissionPayload::TxRead { database },
        DatabasePermission::TransactionWrite => PermissionPayload::TxWrite { database },
        DatabasePermission::TransactionSchema => PermissionPayload::TxSchema { database },
        DatabasePermission::ManageRoles => PermissionPayload::ManageRoles { database },
    }
}

pub(crate) fn encode_permissions(permissions: Vec<PermissionPayload>) -> PermissionsResponse {
    PermissionsResponse { permissions }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RolePayload {
    pub database: String,
    pub role: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RolesResponse {
    pub roles: Vec<RolePayload>,
}

pub(crate) fn encode_role_entry(role: String, database: String) -> RolePayload {
    RolePayload { database, role }
}

pub(crate) fn encode_roles(roles: Vec<RolePayload>) -> RolesResponse {
    RolesResponse { roles }
}
