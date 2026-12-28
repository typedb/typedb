/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
use std::sync::Arc;

use database::Database;
use primitive::either::Either;
use resource::constants::server::DEFAULT_USER_NAME;
use storage::durability_client::WALClient;
use system::{
    concepts::{Credential, User, UserAdminLevel},
    repositories::{SystemDBError, user_repository},
    util::transaction_util::TransactionUtil,
};
use uuid::Uuid;

use crate::errors::{UserCreateError, UserDeleteError, UserGetError, UserUpdateError};

#[derive(Debug)]
pub struct UserManager {
    transaction_util: TransactionUtil,
}

impl UserManager {
    pub fn new(system_db: Arc<Database<WALClient>>) -> Self {
        UserManager { transaction_util: TransactionUtil::new(system_db.clone()) }
    }

    pub fn all(&self) -> Vec<User> {
        self.transaction_util.read_transaction(|snapshot, txn_managers| user_repository::list(snapshot, &txn_managers))
    }

    pub fn get(&self, username: &str) -> Result<Option<(User, Credential, UserAdminLevel)>, UserGetError> {
        self.transaction_util.read_transaction(|snapshot, txn_managers| {
            user_repository::get(snapshot, &txn_managers, username).map_err(|query_error| match query_error {
                SystemDBError::IllegalQueryInput { .. } => UserGetError::IllegalUsername {},
                SystemDBError::EmptyUpdate { .. } | SystemDBError::QueryFailed { .. } => UserGetError::Unexpected {},
            })
        })
    }

    pub fn contains(&self, username: &str) -> Result<bool, UserGetError> {
        self.get(username).map(|opt| opt.is_some())
    }

    pub fn create(
        &self,
        user: &User,
        credential: &Credential,
        user_uuid: Uuid,
        credential_uuid: Uuid,
    ) -> Result<(), UserCreateError> {
        if self.contains(&user.name)? {
            return Err(UserCreateError::UserAlreadyExist {});
        }
        let create_result = self.transaction_util.write_transaction(|snapshot, txn_managers| {
            user_repository::create(snapshot, &txn_managers, user, credential, user_uuid, credential_uuid)
        });
        match create_result {
            Ok(()) => Ok(()),
            Err(Either::First(SystemDBError::IllegalQueryInput { .. })) => Err(UserCreateError::IllegalUsername {}),
            Err(Either::First(_) | Either::Second(_)) => Err(UserCreateError::Unexpected {}),
        }
    }

    pub fn update(
        &self,
        username: &str,
        user: &Option<User>,
        credential: &Option<Credential>,
    ) -> Result<(), UserUpdateError> {
        if !self.contains(username)? {
            return Err(UserUpdateError::UserNotFound {});
        }

        let update_result = self.transaction_util.write_transaction(|snapshot, txn_managers| {
            user_repository::update(snapshot, &txn_managers, username, user, credential)
        });
        match update_result {
            Ok(()) => Ok(()),
            Err(Either::First(SystemDBError::IllegalQueryInput { .. })) => Err(UserUpdateError::IllegalUsername {}),
            Err(Either::First(_) | Either::Second(_)) => Err(UserUpdateError::Unexpected {}),
        }
    }

    pub fn modify_administratorship(&self, username: &str, level: UserAdminLevel) -> Result<(), UserUpdateError> {
        if username == DEFAULT_USER_NAME && level != UserAdminLevel::SuperAdmin {
            return Err(UserUpdateError::DefaultUserMustRemainSuperAdmin {});
        }
        let current_level = self.admin_level(username)?;
        if level == UserAdminLevel::CeAdmin && current_level == UserAdminLevel::SuperAdmin {
            return Err(UserUpdateError::SuperAdminCannotBeGrantedCeAdmin {});
        }
        let modify_result = self.transaction_util.write_transaction(|snapshot, txn_managers| {
            user_repository::modify_administratorship(snapshot, &txn_managers, username, level)
        });
        match modify_result {
            Ok(()) => Ok(()),
            Err(Either::First(SystemDBError::IllegalQueryInput { .. })) => Err(UserUpdateError::IllegalUsername {}),
            Err(Either::First(_) | Either::Second(_)) => Err(UserUpdateError::Unexpected {}),
        }
    }

    pub fn admin_level(&self, username: &str) -> Result<UserAdminLevel, UserUpdateError> {
        match self.get(username)? {
            Some((_, _, admin_level)) => Ok(admin_level),
            None => Err(UserUpdateError::UserNotFound {}),
        }
    }

    pub fn delete(&self, username: &str) -> Result<(), UserDeleteError> {
        if username == DEFAULT_USER_NAME {
            return Err(UserDeleteError::DefaultUserCannotBeDeleted {});
        }
        if !self.contains(username)? {
            return Err(UserDeleteError::UserNotFound {});
        }
        let delete_result = self.transaction_util.write_transaction(|snapshot, txn_managers| {
            let (result, snapshot) = user_repository::delete_all_user_relations(snapshot, &txn_managers, username);
            if let Err(err) = result {
                return (Err(err), snapshot);
            }
            user_repository::delete(snapshot, &txn_managers, username)
        });
        match delete_result {
            Ok(()) => Ok(()),
            Err(Either::First(SystemDBError::IllegalQueryInput { .. })) => Err(UserDeleteError::IllegalUsername {}),
            Err(Either::First(_) | Either::Second(_)) => Err(UserDeleteError::Unexpected {}),
        }
    }
}
