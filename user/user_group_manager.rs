/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::sync::Arc;

use database::Database;
use storage::{durability_client::WALClient, snapshot::WriteSnapshot};
use system::{
    concepts::{Grantee, ResolvedGrantee, User, UserGroup},
    repositories::{SystemDBError, WrittenRowCount, rbac_repository, user_group_repository},
    util::transaction_util::{TransactionManagers, TransactionUtil},
};

use crate::errors::{UserGroupCreateError, UserGroupDeleteError, UserGroupGetError, UserGroupMemberError};

#[derive(Debug)]
pub struct UserGroupManager {
    transaction_util: TransactionUtil,
}

impl UserGroupManager {
    pub fn new(system_db: Arc<Database<WALClient>>) -> Self {
        UserGroupManager { transaction_util: TransactionUtil::new(system_db) }
    }

    pub fn all(&self) -> Vec<UserGroup> {
        self.transaction_util
            .read_transaction(|snapshot, txn_managers| user_group_repository::list(snapshot, &txn_managers))
    }

    pub fn get(&self, group_name: &str) -> Result<Option<UserGroup>, UserGroupGetError> {
        self.transaction_util.read_transaction(|snapshot, txn_managers| {
            user_group_repository::get(snapshot, &txn_managers, group_name).map_err(|query_error| match query_error {
                SystemDBError::IllegalQueryInput { .. } => UserGroupGetError::IllegalName {},
                SystemDBError::EmptyUpdate { .. } | SystemDBError::QueryFailed { .. } => {
                    UserGroupGetError::Unexpected {}
                }
            })
        })
    }

    pub fn contains(&self, group_name: &str) -> Result<bool, UserGroupGetError> {
        self.get(group_name).map(|opt| opt.is_some())
    }

    pub fn create(&self, group_name: &str) -> Result<(), UserGroupCreateError> {
        if self.contains(group_name).map_err(|e| UserGroupCreateError::GetFailed { typedb_source: e })? {
            return Err(UserGroupCreateError::GroupAlreadyExists {});
        }
        let result = self
            .transaction_util
            .write_transaction(|snapshot, txn_managers| {
                user_group_repository::create(snapshot, &txn_managers, group_name)
            })
            .1;
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(SystemDBError::IllegalQueryInput { .. })) => Err(UserGroupCreateError::IllegalName {}),
            Ok(Err(_)) | Err(_) => Err(UserGroupCreateError::Unexpected {}),
        }
    }

    pub fn delete(&self, group_name: &str) -> Result<(), UserGroupDeleteError> {
        if !self.contains(group_name).map_err(|e| UserGroupDeleteError::GetFailed { typedb_source: e })? {
            return Err(UserGroupDeleteError::GroupNotFound {});
        }
        let group_result = self
            .transaction_util
            .write_transaction(|snapshot, txn_managers| {
                let (result, snapshot) =
                    user_group_repository::delete_all_group_relations(snapshot, &txn_managers, group_name);
                if let Err(err) = result {
                    return (Err(err), snapshot);
                }
                user_group_repository::delete_group(snapshot, &txn_managers, group_name)
            })
            .1;
        match group_result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(SystemDBError::IllegalQueryInput { .. })) => Err(UserGroupDeleteError::IllegalName {}),
            Ok(Err(_)) | Err(_) => Err(UserGroupDeleteError::Unexpected {}),
        }
    }

    pub fn add_member(&self, group_name: &str, username: &str) -> Result<(), UserGroupMemberError> {
        match self.resolve_and_write_membership(group_name, username, user_group_repository::add_member)? {
            count if *count == 0 => Err(UserGroupMemberError::Unexpected {}),
            _ => Ok(()),
        }
    }

    pub fn remove_member(&self, group_name: &str, username: &str) -> Result<(), UserGroupMemberError> {
        match self.resolve_and_write_membership(group_name, username, user_group_repository::remove_member)? {
            count if *count == 0 => Err(UserGroupMemberError::NotAMember {}),
            _ => Ok(()),
        }
    }

    fn resolve_and_write_membership(
        &self,
        group_name: &str,
        username: &str,
        operation: impl FnOnce(
            WriteSnapshot<WALClient>,
            &TransactionManagers,
            &ResolvedGrantee,
            &ResolvedGrantee,
        ) -> (Result<WrittenRowCount, SystemDBError>, WriteSnapshot<WALClient>),
    ) -> Result<WrittenRowCount, UserGroupMemberError> {
        let group = Grantee::UserGroup(UserGroup { name: group_name.to_owned() });
        let user = Grantee::User(User::new(username.to_owned()));
        self.transaction_util
            .write_transaction(|snapshot, txn_managers| {
                let (resolved_group, snapshot) =
                    rbac_repository::resolve_grantee_in_write(snapshot, &txn_managers, &group);
                let resolved_group = match resolved_group {
                    Ok(Some(resolved)) => resolved,
                    Ok(None) => return (Err(UserGroupMemberError::GroupNotFound {}), snapshot),
                    Err(err) => return (Err(map_system_db_error(err)), snapshot),
                };
                let (resolved_user, snapshot) =
                    rbac_repository::resolve_grantee_in_write(snapshot, &txn_managers, &user);
                let resolved_user = match resolved_user {
                    Ok(Some(resolved)) => resolved,
                    Ok(None) => return (Err(UserGroupMemberError::UserNotFound {}), snapshot),
                    Err(err) => return (Err(map_system_db_error(err)), snapshot),
                };
                let (result, snapshot) = operation(snapshot, &txn_managers, &resolved_group, &resolved_user);
                (result.map_err(map_system_db_error), snapshot)
            })
            .1
            .map_err(|_| UserGroupMemberError::Unexpected {})?
    }

    pub fn list_members(&self, group_name: &str) -> Result<Vec<User>, UserGroupMemberError> {
        self.transaction_util.read_transaction(|snapshot, txn_managers| {
            user_group_repository::list_members(snapshot, &txn_managers, group_name).map_err(|query_error| {
                match query_error {
                    SystemDBError::IllegalQueryInput { .. } => UserGroupMemberError::IllegalName {},
                    _ => UserGroupMemberError::Unexpected {},
                }
            })
        })
    }

    pub fn list_membership(&self, username: &str) -> Result<Vec<UserGroup>, UserGroupMemberError> {
        self.transaction_util.read_transaction(|snapshot, txn_managers| {
            user_group_repository::list_membership(snapshot, &txn_managers, username).map_err(|query_error| {
                match query_error {
                    SystemDBError::IllegalQueryInput { .. } => UserGroupMemberError::IllegalName {},
                    _ => UserGroupMemberError::Unexpected {},
                }
            })
        })
    }
}

fn map_system_db_error(err: SystemDBError) -> UserGroupMemberError {
    match err {
        SystemDBError::IllegalQueryInput { .. } => UserGroupMemberError::IllegalName {},
        SystemDBError::EmptyUpdate { .. } | SystemDBError::QueryFailed { .. } => UserGroupMemberError::Unexpected {},
    }
}
