/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use itertools::Itertools;
use serde::{Deserialize, Serialize};
use system::concepts::{User, UserGroup};

use crate::service::http::message::from_request_parts_impl;

#[derive(Debug)]
pub(crate) struct UserPath {
    pub(crate) username: String,
}

from_request_parts_impl!(UserPath { username: String });

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateUserPayload {
    pub password: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateUserPayload {
    pub password: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsersResponse {
    pub users: Vec<UserResponse>,
}

pub(crate) fn encode_users(users: Vec<User>) -> UsersResponse {
    UsersResponse { users: users.into_iter().map(|user| encode_user(&user)).collect_vec() }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserResponse {
    pub username: String,
}

pub(crate) fn encode_user(user: &User) -> UserResponse {
    UserResponse { username: user.name.clone() }
}

#[derive(Debug)]
pub(crate) struct UserGroupMemberPath {
    pub(crate) group_name: String,
    pub(crate) username: String,
}

from_request_parts_impl!(UserGroupMemberPath { group_name: String, username: String });

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserGroupsResponse {
    pub user_groups: Vec<UserGroupResponse>,
}

pub(crate) fn encode_user_groups(groups: Vec<UserGroup>) -> UserGroupsResponse {
    UserGroupsResponse { user_groups: groups.into_iter().map(|g| encode_user_group(&g)).collect_vec() }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserGroupResponse {
    pub name: String,
}

pub(crate) fn encode_user_group(group: &UserGroup) -> UserGroupResponse {
    UserGroupResponse { name: group.name.clone() }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserGroupMembersResponse {
    pub members: Vec<UserResponse>,
}

pub(crate) fn encode_user_group_members(users: Vec<User>) -> UserGroupMembersResponse {
    UserGroupMembersResponse { members: users.into_iter().map(|u| encode_user(&u)).collect_vec() }
}
