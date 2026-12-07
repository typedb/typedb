/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::sync::Arc;

use database::Database;
use storage::durability_client::WALClient;
use system::{
    concepts::{User, UserGroup},
    repositories::{SystemDBError, user_group_repository, user_repository},
    util::transaction_util::TransactionUtil,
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
        self.transaction_util.read_transaction(user_group_repository::list)
    }

    pub fn get(&self, group_name: &str) -> Result<Option<UserGroup>, UserGroupGetError> {
        self.transaction_util.read_transaction(|tx| {
            user_group_repository::get(tx, group_name).map_err(|query_error| match query_error {
                SystemDBError::IllegalQueryInput { .. } => UserGroupGetError::IllegalName {},
                SystemDBError::EmptyUpdate { .. }
                | SystemDBError::QueryFailed { .. }
                | SystemDBError::UnexpectedParseFailed { .. } => UserGroupGetError::Unexpected {},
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
        // Delete all memberships first (there may be 0, which is fine).
        let memberships_result = self
            .transaction_util
            .write_transaction(|snapshot, txn_managers| {
                user_group_repository::delete_memberships(snapshot, &txn_managers, group_name)
            })
            .1;
        match memberships_result {
            Ok(Ok(_)) => {}
            Ok(Err(SystemDBError::IllegalQueryInput { .. })) => return Err(UserGroupDeleteError::IllegalName {}),
            Ok(Err(_)) | Err(_) => return Err(UserGroupDeleteError::Unexpected {}),
        }
        // TODO: Clean up group permissions & role-assignments

        // Then delete the group entity.
        let group_result = self
            .transaction_util
            .write_transaction(|snapshot, txn_managers| {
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
        let result = self
            .transaction_util
            .write_transaction(|snapshot, txn_managers| {
                user_group_repository::add_member(snapshot, &txn_managers, group_name, username)
            })
            .1;
        match result {
            Ok(Ok(count)) if *count == 0 => {
                // The put matched nothing — diagnose which entity is missing.
                if !self.contains(group_name).map_err(|_| UserGroupMemberError::Unexpected {})? {
                    return Err(UserGroupMemberError::GroupNotFound {});
                }
                let user_exists = self
                    .transaction_util
                    .read_transaction(|tx| user_repository::exists(tx, username))
                    .map_err(|_| UserGroupMemberError::Unexpected {})?;
                if !user_exists {
                    return Err(UserGroupMemberError::UserNotFound {});
                }
                Ok(())
            }
            Ok(Ok(_)) => Ok(()),
            Ok(Err(SystemDBError::IllegalQueryInput { .. })) => Err(UserGroupMemberError::IllegalName {}),
            Ok(Err(_)) | Err(_) => Err(UserGroupMemberError::Unexpected {}),
        }
    }

    pub fn remove_member(&self, group_name: &str, username: &str) -> Result<(), UserGroupMemberError> {
        let result = self
            .transaction_util
            .write_transaction(|snapshot, txn_managers| {
                user_group_repository::remove_member(snapshot, &txn_managers, group_name, username)
            })
            .1;
        match result {
            Ok(Ok(count)) if *count == 0 => Err(UserGroupMemberError::NotAMember {}),
            Ok(Ok(_)) => Ok(()),
            Ok(Err(SystemDBError::IllegalQueryInput { .. })) => Err(UserGroupMemberError::IllegalName {}),
            Ok(Err(_)) | Err(_) => Err(UserGroupMemberError::Unexpected {}),
        }
    }

    pub fn list_members(&self, group_name: &str) -> Result<Vec<User>, UserGroupMemberError> {
        self.transaction_util.read_transaction(|tx| {
            user_group_repository::list_members(tx, group_name).map_err(|query_error| match query_error {
                SystemDBError::IllegalQueryInput { .. } => UserGroupMemberError::IllegalName {},
                _ => UserGroupMemberError::Unexpected {},
            })
        })
    }

    pub fn list_membership(&self, username: &str) -> Result<Vec<UserGroup>, UserGroupMemberError> {
        self.transaction_util.read_transaction(|tx| {
            user_group_repository::list_membership(tx, username).map_err(|query_error| match query_error {
                SystemDBError::IllegalQueryInput { .. } => UserGroupMemberError::IllegalName {},
                _ => UserGroupMemberError::Unexpected {},
            })
        })
    }
}
