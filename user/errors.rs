/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use database::transaction::DataCommitError;
use error::typedb_error;
use system::{
    concepts::{DatabasePermission, DatabaseRBACRole, Grantee, ServerPermission},
    repositories::SystemDBError,
};

typedb_error! {
    pub UserGetError(component = "User get", prefix = "USG") {
        IllegalUsername(1, "Invalid credential supplied."),
        Unexpected(2, "An unexpected error has occurred in the process of getting a user."),
    }
}

typedb_error! {
    pub UserCreateError(component = "User create", prefix = "USC") {
        IllegalUsername(1, "Invalid credential supplied."),
        UserAlreadyExist(2, "User already exists."),
        IncompleteUserDetail(3, "Incomplete user detail."),
        Unexpected(4, "An unexpected error has occurred in the process of creating a new user."),
        GetFailed(5, "Failed to check user existence.", typedb_source: UserGetError),
    }
}

typedb_error! {
    pub UserUpdateError(component = "User update", prefix = "USU") {
        UserDetailNotProvided(1, "User detail not provided."),
        IllegalUsername(2, "Invalid credential supplied,"),
        Unexpected(3, "An unexpected error has occurred in the process of updating a user."),
        UserNotFound(4, "User not found."),
        GetFailed(5, "Failed to check user existence.", typedb_source: UserGetError),
        DefaultUserMustRemainSuperAdmin(6, "The default user must remain a super admin."),
        SuperAdminCannotBeGrantedCeAdmin(7, "A super admin cannot be granted ce-admin. Revoke super admin first."),
        UserDoesNotHaveRevokedAdminLevel(8, "The user does not have the admin level being revoked."),
    }
}

typedb_error! {
    pub UserDeleteError(component = "User delete", prefix = "USD") {
        DefaultUserCannotBeDeleted(1, "Default user cannot be deleted."),
        IllegalUsername(2, "Invalid credential supplied."),
        UserNotFound(3, "User not found."),
        Unexpected(4, "An unexpected error has occurred in the process of deleting a user."),
        GetFailed(5, "Failed to check user existence.", typedb_source: UserGetError),
    }
}

typedb_error! {
    pub UserGroupGetError(component = "User group get", prefix = "UGG") {
        IllegalName(1, "Invalid group name supplied."),
        Unexpected(2, "An unexpected error has occurred in the process of getting a user group."),
    }
}

typedb_error! {
    pub UserGroupCreateError(component = "User group create", prefix = "UGC") {
        IllegalName(1, "Invalid group name supplied."),
        GroupAlreadyExists(2, "User group already exists."),
        Unexpected(3, "An unexpected error has occurred in the process of creating a user group."),
        GetFailed(4, "Failed to check user group existence.", typedb_source: UserGroupGetError),
    }
}

typedb_error! {
    pub UserGroupDeleteError(component = "User group delete", prefix = "UGD") {
        IllegalName(1, "Invalid group name supplied."),
        GroupNotFound(2, "User group not found."),
        Unexpected(3, "An unexpected error has occurred in the process of deleting a user group."),
        GetFailed(4, "Failed to check user group existence.", typedb_source: UserGroupGetError),
    }
}

typedb_error! {
    pub UserGroupMemberError(component = "User group member", prefix = "UGM") {
        IllegalName(1, "Invalid name supplied."),
        GroupNotFound(2, "User group not found."),
        UserNotFound(3, "User not found."),
        Unexpected(4, "An unexpected error has occurred in a user group member operation."),
        NotAMember(5, "User is not a member of the group."),
    }
}

typedb_error! {
    pub PermissionManagementError(component = "Permission management", prefix = "UPM") {
        UnexpectedSystemDB(1, "An unexpected error occurred during permission management.", typedb_source: SystemDBError),
        UnexpectedDataCommit(2, "An unexpected error occurred during permission management.", typedb_source: DataCommitError),
        UnexpectedNoRowsUpdated(3, "Unexpected: the write-query modified no rows."),

        // We keep RoleNotFound for future/enterprise use.
        RoleNotFound(5, "The referenced role '{role}' was not found in the database '{database}'.", database: String, role: String),
        GranteeNotFound(6, "The grantee '{grantee}' was not found.", grantee: Grantee),

        GranteeDidNotHaveRevokedServerPermission(7, "Grantee did not have the revoked server permission.", grantee: Grantee, permission: ServerPermission),
        GranteeDidNotHaveRevokedDatabasePermission(8, "Grantee did not have the revoked database permission.", grantee: Grantee, permission: DatabasePermission),
        GranteeDidNotHaveRevokedRole(9, "Grantee did not have the revoked role.", grantee: Grantee, role: DatabaseRBACRole),
    }
}

impl From<UserGetError> for UserCreateError {
    fn from(err: UserGetError) -> Self {
        match err {
            UserGetError::IllegalUsername { .. } => UserCreateError::IllegalUsername {},
            UserGetError::Unexpected { .. } => UserCreateError::GetFailed { typedb_source: err },
        }
    }
}

impl From<UserGetError> for UserUpdateError {
    fn from(err: UserGetError) -> Self {
        match err {
            UserGetError::IllegalUsername { .. } => UserUpdateError::IllegalUsername {},
            UserGetError::Unexpected { .. } => UserUpdateError::GetFailed { typedb_source: err },
        }
    }
}

impl From<UserGetError> for UserDeleteError {
    fn from(err: UserGetError) -> Self {
        match err {
            UserGetError::IllegalUsername { .. } => UserDeleteError::IllegalUsername {},
            UserGetError::Unexpected { .. } => UserDeleteError::GetFailed { typedb_source: err },
        }
    }
}
