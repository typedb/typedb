/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use system::concepts::{Credential, Grantee, User, UserGroup};
use tonic::Request;
use user::errors::{UserCreateError, UserUpdateError};

use crate::service::grpc::error::ProtocolError;

pub fn parse_grantee(proto: typedb_protocol::permissions::Grantee) -> Result<Grantee, ProtocolError> {
    match proto.grantee {
        Some(typedb_protocol::permissions::grantee::Grantee::User(user)) => Ok(Grantee::User(User::new(user.name))),
        Some(typedb_protocol::permissions::grantee::Grantee::UserGroup(ug)) => {
            Ok(Grantee::UserGroup(UserGroup { name: ug.name }))
        }
        None => Err(ProtocolError::MissingField {
            name: "grantee",
            description: "Permission request must specify a grantee.",
        }),
    }
}

pub fn users_create_req(
    request: Request<typedb_protocol::user_manager::create::Req>,
) -> Result<(User, Credential), UserCreateError> {
    let message = request.into_inner();
    match message.user {
        Some(typedb_protocol::User { name: username, password: Some(password) }) => {
            let user = User::new(username);
            let credential = Credential::new_password(password.as_str());
            Ok((user, credential))
        }
        _ => Err(UserCreateError::IncompleteUserDetail {}),
    }
}

pub fn users_update_req(
    request: Request<typedb_protocol::user::update::Req>,
) -> Result<(String, Option<User>, Option<Credential>), UserUpdateError> {
    let message = request.into_inner();
    match message.user {
        Some(typedb_protocol::User { name: username, password }) => {
            Ok((message.name, Some(User::new(username)), password.map(|p| Credential::new_password(p.as_str()))))
        }
        None => Err(UserUpdateError::UserDetailNotProvided {}),
    }
}
