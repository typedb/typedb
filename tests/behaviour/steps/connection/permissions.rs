/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use cucumber::gherkin::Step;
use macro_rules_attribute::apply;
use params::{BDDPermission, DatabaseRBACRoleParam, HasOrDoesnt, MayError};
use server::authentication::AccessorServerPermissions;
use system::concepts::{Grantee, User, UserGroup};

use crate::{Context, generic_step};

#[apply(generic_step)]
#[step(expr = "user {string} {has_or_doesnt} permission: {permission}")]
async fn user_has_permission(
    context: &mut Context,
    username: String,
    has_or_doesnt: HasOrDoesnt,
    permission: BDDPermission,
) {
    let grantee = Grantee::User(User::new(username));
    match &permission {
        BDDPermission::System(expected) => {
            let permissions = context
                .server_state()
                .users()
                .list_system_permissions(&AccessorServerPermissions::Default, &grantee)
                .await
                .expect("Failed to list system permissions");
            has_or_doesnt.check_contains(&permissions, expected);
        }
        BDDPermission::Database { database, permission: expected } => {
            let permissions = context
                .server_state()
                .users()
                .list_database_permissions(&AccessorServerPermissions::Default, &grantee, database)
                .await
                .expect("Failed to list database permissions");
            has_or_doesnt.check_contains(&permissions, expected);
        }
    }
}

#[apply(generic_step)]
#[step(expr = "grant user {string} permission: {permission}{may_error}")]
async fn grant_user_permission(
    context: &mut Context,
    username: String,
    permission: BDDPermission,
    may_error: MayError,
) {
    let accessor = context.active_connection().cloned().expect("Expected active connection");
    let grantee = Grantee::User(User::new(username));
    let server_state = context.server_state();
    let system_accessor =
        server_state.users().accessor_server_permissions(&accessor).await.expect("Failed to get system accessor");
    let result = match permission {
        BDDPermission::System(perm) => {
            server_state.users().grant_system_permission(&system_accessor, grantee, perm).await
        }
        BDDPermission::Database { database, permission: perm } => {
            server_state.users().grant_database_permission(&system_accessor, grantee, &database, perm).await
        }
    };
    may_error.check(result);
}

#[apply(generic_step)]
#[step(expr = "ungrant user {string} permission: {permission}{may_error}")]
async fn ungrant_user_permission(
    context: &mut Context,
    username: String,
    permission: BDDPermission,
    may_error: MayError,
) {
    let accessor = context.active_connection().cloned().expect("Expected active connection");
    let grantee = Grantee::User(User::new(username));
    let server_state = context.server_state();
    let system_accessor =
        server_state.users().accessor_server_permissions(&accessor).await.expect("Failed to get system accessor");
    let result = match permission {
        BDDPermission::System(perm) => {
            server_state.users().revoke_system_permission(&system_accessor, grantee, perm).await
        }
        BDDPermission::Database { database, permission: perm } => {
            server_state.users().revoke_database_permission(&system_accessor, grantee, &database, perm).await
        }
    };
    may_error.check(result);
}

#[apply(generic_step)]
#[step(expr = "list rbac declared access for role: {word}")]
async fn rbac_role_has_direct_grants(_context: &mut Context, _role_name: String, step: &Step) {
    unreachable!("No RBAC roles in core")
}

#[apply(generic_step)]
#[step(expr = "rbac role '{word}' has {word} access on type '{word}': {boolean}")]
async fn rbac_role_has_access_on_type(
    _context: &mut Context,
    _role_name: String,
    _access: String,
    _type_name: String,
    _expected_has_access: params::Boolean,
) {
    unreachable!("No RBAC roles in core")
}

#[apply(generic_step)]
#[step(expr = "user {string} {has_or_doesnt} database role: {database_rbac_role}")]
async fn user_has_database_role(
    _context: &mut Context,
    _username: String,
    _has_or_doesnt: HasOrDoesnt,
    _role: DatabaseRBACRoleParam,
) {
    unreachable!("No RBAC roles in core")
}

#[apply(generic_step)]
#[step(expr = "rbac role '{word}' exists: {boolean}")]
async fn rbac_role_exists(_context: &mut Context, _role_name: String, _expected_exists: params::Boolean) {
    unreachable!("No RBAC roles in core")
}

#[apply(generic_step)]
#[step(expr = "grant user {string} database role: {database_rbac_role}{may_error}")]
async fn grant_user_database_role(
    _context: &mut Context,
    _username: String,
    _role: DatabaseRBACRoleParam,
    _may_error: MayError,
) {
    unreachable!("No RBAC roles in core")
}

#[apply(generic_step)]
#[step(expr = "ungrant user {string} database role: {database_rbac_role}{may_error}")]
async fn ungrant_user_database_role(
    _context: &mut Context,
    _username: String,
    _role: DatabaseRBACRoleParam,
    _may_error: MayError,
) {
    unreachable!("No RBAC roles in core")
}

// --- User group steps ---

#[apply(generic_step)]
#[step(expr = "create user group: {word}{may_error}")]
async fn create_user_group(context: &mut Context, group_name: String, may_error: MayError) {
    let accessor = context.active_connection().cloned().expect("Expected active connection");
    let server_state = context.server_state();
    let system_accessor =
        server_state.users().accessor_server_permissions(&accessor).await.expect("Failed to get system accessor");
    may_error.check(server_state.users().create_group(&system_accessor, &group_name).await);
}

#[apply(generic_step)]
#[step(expr = "delete user group: {word}{may_error}")]
async fn delete_user_group(context: &mut Context, group_name: String, may_error: MayError) {
    let accessor = context.active_connection().cloned().expect("Expected active connection");
    let server_state = context.server_state();
    let system_accessor =
        server_state.users().accessor_server_permissions(&accessor).await.expect("Failed to get system accessor");
    may_error.check(server_state.users().delete_group(&system_accessor, &group_name).await);
}

#[apply(generic_step)]
#[step(expr = "get all user groups contains: {word}")]
async fn all_user_groups_contains(context: &mut Context, group_name: String) {
    let groups = context
        .server_state()
        .users()
        .all_groups(&AccessorServerPermissions::Default)
        .await
        .expect("Failed to list groups");
    assert!(
        groups.iter().any(|g| g.name == group_name),
        "Expected groups to contain '{group_name}', but got {groups:?}"
    );
}

#[apply(generic_step)]
#[step(expr = "get all user groups does not contain: {word}")]
async fn all_user_groups_does_not_contain(context: &mut Context, group_name: String) {
    let groups = context
        .server_state()
        .users()
        .all_groups(&AccessorServerPermissions::Default)
        .await
        .expect("Failed to list groups");
    assert!(
        !groups.iter().any(|g| g.name == group_name),
        "Expected groups to not contain '{group_name}', but got {groups:?}"
    );
}

#[apply(generic_step)]
#[step(expr = "add user '{word}' to user group '{word}'{may_error}")]
async fn add_user_to_group(context: &mut Context, username: String, group_name: String, may_error: MayError) {
    let accessor = context.active_connection().cloned().expect("Expected active connection");
    let server_state = context.server_state();
    let system_accessor =
        server_state.users().accessor_server_permissions(&accessor).await.expect("Failed to get system accessor");
    may_error.check(server_state.users().add_group_member(&system_accessor, &group_name, &username).await);
}

#[apply(generic_step)]
#[step(expr = "remove user '{word}' from user group '{word}'{may_error}")]
async fn remove_user_from_group(context: &mut Context, username: String, group_name: String, may_error: MayError) {
    let accessor = context.active_connection().cloned().expect("Expected active connection");
    let server_state = context.server_state();
    let system_accessor =
        server_state.users().accessor_server_permissions(&accessor).await.expect("Failed to get system accessor");
    may_error.check(server_state.users().remove_group_member(&system_accessor, &group_name, &username).await);
}

#[apply(generic_step)]
#[step(expr = "get members of user group '{word}' contains: {word}")]
async fn group_members_contains(context: &mut Context, group_name: String, username: String) {
    let members = context
        .server_state()
        .users()
        .list_group_members(&AccessorServerPermissions::Default, &group_name)
        .await
        .expect("Failed to list group members");
    assert!(
        members.iter().any(|u| u.name == username),
        "Expected members of '{group_name}' to contain '{username}', but got {members:?}"
    );
}

#[apply(generic_step)]
#[step(expr = "get members of user group '{word}' does not contain: {word}")]
async fn group_members_does_not_contain(context: &mut Context, group_name: String, username: String) {
    let members = context
        .server_state()
        .users()
        .list_group_members(&AccessorServerPermissions::Default, &group_name)
        .await
        .expect("Failed to list group members");
    assert!(
        !members.iter().any(|u| u.name == username),
        "Expected members of '{group_name}' to not contain '{username}', but got {members:?}"
    );
}

#[apply(generic_step)]
#[step(expr = "get user groups of user '{word}' contains: {word}")]
async fn user_groups_contains(context: &mut Context, username: String, group_name: String) {
    let groups = context
        .server_state()
        .users()
        .list_group_membership(&AccessorServerPermissions::Default, &username)
        .await
        .expect("Failed to list group membership");
    assert!(
        groups.iter().any(|g| g.name == group_name),
        "Expected groups of '{username}' to contain '{group_name}', but got {groups:?}"
    );
}

#[apply(generic_step)]
#[step(expr = "get user groups of user '{word}' does not contain: {word}")]
async fn user_groups_does_not_contain(context: &mut Context, username: String, group_name: String) {
    let groups = context
        .server_state()
        .users()
        .list_group_membership(&AccessorServerPermissions::Default, &username)
        .await
        .expect("Failed to list group membership");
    assert!(
        !groups.iter().any(|g| g.name == group_name),
        "Expected groups of '{username}' to not contain '{group_name}', but got {groups:?}"
    );
}

#[apply(generic_step)]
#[step(expr = "grant user group '{word}' permission: {permission}{may_error}")]
async fn grant_user_group_permission(
    context: &mut Context,
    group_name: String,
    permission: BDDPermission,
    may_error: MayError,
) {
    let accessor = context.active_connection().cloned().expect("Expected active connection");
    let grantee = Grantee::UserGroup(UserGroup { name: group_name });
    let server_state = context.server_state();
    let system_accessor =
        server_state.users().accessor_server_permissions(&accessor).await.expect("Failed to get system accessor");
    let result = match permission {
        BDDPermission::System(perm) => {
            server_state.users().grant_system_permission(&system_accessor, grantee, perm).await
        }
        BDDPermission::Database { database, permission: perm } => {
            server_state.users().grant_database_permission(&system_accessor, grantee, &database, perm).await
        }
    };
    may_error.check(result);
}
