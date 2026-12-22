/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::fmt;

use concept::thing::entity::Entity;
use database::database::DatabaseId;
use encoding::graph::rbac::RBACRoleId;
use pwhash::bcrypt;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct User {
    pub name: String,
}

impl User {
    pub fn new(name: String) -> Self {
        Self { name }
    }
}

#[derive(Clone, Debug)]
pub enum Credential {
    PasswordType { password_hash: PasswordHash },
}

impl Credential {
    pub fn new_password(password: &str) -> Self {
        Self::PasswordType { password_hash: PasswordHash::from_password(password) }
    }
}

#[derive(Debug, Eq, PartialEq, Clone)]
pub struct PasswordHash {
    pub value: String,
}

impl PasswordHash {
    pub fn new(hash: String) -> Self {
        Self { value: hash }
    }

    pub fn from_password(password: &str) -> Self {
        Self { value: bcrypt::hash(password).unwrap() }
    }

    pub fn matches(&self, password: &str) -> bool {
        bcrypt::verify(password, self.value.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UserAdminLevel {
    Regular,
    CeAdmin,
    SuperAdmin,
}

impl UserAdminLevel {
    pub(crate) fn from_typeql_label(label: Option<&str>) -> Self {
        match label {
            None => Self::Regular,
            Some("super-administratorship") => Self::SuperAdmin,
            Some("ce-administratorship") => Self::CeAdmin,
            Some(other) => {
                tracing::warn!("Unrecognised label for administratorship: {other}");
                Self::Regular
            }
        }
    }

    pub(crate) fn type_to_typeql_value_string(&self) -> Option<&str> {
        match self {
            Self::Regular => None,
            Self::SuperAdmin => Some("super-administratorship"),
            Self::CeAdmin => Some("ce-administratorship"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UserGroup {
    pub name: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Grantee {
    User(User),
    UserGroup(UserGroup),
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum ServerPermission {
    ManageDatabases,
    ManageUsers,
    ManagePermissions,
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum DatabasePermission {
    TransactionRead,
    TransactionWrite,
    TransactionSchema,
    ManageRoles,
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct DatabaseRBACRole {
    pub database: DatabaseId,
    pub role_id: RBACRoleId,
}

impl Grantee {
    pub(crate) fn type_to_typeql_value_string(&self) -> &str {
        match self {
            Grantee::User(_) => "user",
            Grantee::UserGroup(_) => "user-group",
        }
    }

    pub(crate) fn name_to_typeql_value_string(&self) -> String {
        match self {
            Grantee::User(user) => user.name.to_string(),
            Grantee::UserGroup(group) => group.name.to_string(),
        }
    }
}

impl fmt::Display for Grantee {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Grantee::User(user) => write!(f, "user:{}", user.name),
            Grantee::UserGroup(group) => write!(f, "user-group:{}", group.name),
        }
    }
}

impl fmt::Display for ServerPermission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.to_typeql_label())
    }
}

impl ServerPermission {
    pub fn try_from_typeql_label(label: &str) -> Option<ServerPermission> {
        match label {
            "manage-databases" => Some(ServerPermission::ManageDatabases),
            "manage-users" => Some(ServerPermission::ManageUsers),
            "manage-permissions" => Some(ServerPermission::ManagePermissions),
            other => {
                tracing::warn!("Unrecognised label for server-permission: {other}");
                None
            }
        }
    }

    pub(crate) fn to_typeql_label(&self) -> &str {
        match self {
            ServerPermission::ManageDatabases => "manage-databases",
            ServerPermission::ManageUsers => "manage-users",
            ServerPermission::ManagePermissions => "manage-permissions",
        }
    }
}

impl fmt::Display for DatabasePermission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.to_typeql_label())
    }
}

impl DatabasePermission {
    pub fn try_from_typeql_label(label: &str) -> Option<DatabasePermission> {
        match label {
            "transaction-read" => Some(DatabasePermission::TransactionRead),
            "transaction-write" => Some(DatabasePermission::TransactionWrite),
            "transaction-schema" => Some(DatabasePermission::TransactionSchema),
            "manage-roles" => Some(DatabasePermission::ManageRoles),
            other => {
                tracing::warn!("Unrecognised label for database-permission: {other}");
                None
            }
        }
    }

    pub(crate) fn to_typeql_label(&self) -> &str {
        match self {
            DatabasePermission::TransactionRead => "transaction-read",
            DatabasePermission::TransactionWrite => "transaction-write",
            DatabasePermission::TransactionSchema => "transaction-schema",
            DatabasePermission::ManageRoles => "manage-roles",
        }
    }
}

/// A grantee that has been looked up in the system database, so queries can use its instance directly.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResolvedGrantee {
    User(Entity),
    Group(Entity),
}

impl ResolvedGrantee {
    pub(crate) fn type_to_typeql_value_string(&self) -> &'static str {
        match self {
            Self::User(_) => "user",
            Self::Group(_) => "user-group",
        }
    }
}
