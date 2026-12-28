/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{pin::Pin, sync::Arc, time::Instant};

use diagnostics::metrics::ActionKind;
use system::concepts::{DatabasePermission, ServerPermission, UserAdminLevel};
use tokio::sync::mpsc::channel;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{Level, event};
use typedb_protocol::{
    self,
    database::export::Server as DatabaseExportServerProto,
    database_manager::import::Server as DatabasesImportServerProto,
    transaction::{Client as TransactionClientProto, Server as TransactionServerProto},
};
use uuid::Uuid;

use crate::{
    authentication::{Accessor, AuthenticationError},
    error::LocalServerStateError,
    service::{
        action::{Action, ActionOrigin},
        grpc::{
            ConnectionID, GrpcProtocolVersion,
            error::{GrpcServiceError, IntoGrpcStatus, IntoProtocolErrorMessage, ProtocolError},
            migration::{
                export_service::{DATABASE_EXPORT_REQUEST_BUFFER_SIZE, DatabaseExportService},
                import_service::{DatabaseImportService, IMPORT_RESPONSE_BUFFER_SIZE},
            },
            request_parser::{parse_grantee, users_create_req, users_update_req},
            response_builders::{
                authentication::token_create_res,
                connection::connection_open_res,
                database::{database_delete_res, database_schema_res, database_type_schema_res},
                database_manager::{database_all_res, database_contains_res, database_create_res, database_get_res},
                permissions::{
                    ce_admin_to_proto, database_permission_to_proto, list_permissions_res, list_roles_res,
                    manage_permissions_res, manage_roles_res, server_permission_to_proto, super_admin_to_proto,
                },
                server::server_version_res,
                server_manager::{servers_all_res, servers_get_res},
                user_group_manager::{
                    list_user_group_members_res, list_user_group_membership_res, list_user_groups_res,
                    manage_user_group_members_res, manage_user_groups_res,
                },
                user_manager::{
                    user_create_res, user_update_res, users_all_res, users_contains_res, users_delete_res,
                    users_get_res,
                },
            },
            transaction_service::TransactionService,
        },
        transaction_service::TRANSACTION_REQUEST_BUFFER_SIZE,
    },
    state::{ServerState, user_operator::super_admin_username},
};

#[derive(Debug)]
pub(crate) struct GRPCTypeDBService {
    server_state: Arc<ServerState>,
}

impl GRPCTypeDBService {
    pub(crate) fn new(server_state: Arc<ServerState>) -> Self {
        Self { server_state }
    }

    fn new_action(&self, kind: ActionKind, origin: ActionOrigin) -> Action {
        Action::new(self.server_state.clone(), kind, origin)
    }

    fn new_sign_in_action(
        &self,
        kind: ActionKind,
        origin: ActionOrigin,
        credentials: Option<&typedb_protocol::authentication::token::create::req::Credentials>,
    ) -> Action {
        let action = self.new_action(kind, origin);
        match credentials {
            Some(typedb_protocol::authentication::token::create::req::Credentials::Password(password)) => {
                action.with_target_username(password.username.as_str())
            }
            None => action,
        }
    }

    async fn servers_statuses(&self) -> Result<Vec<typedb_protocol::Server>, Status> {
        let statuses = self.server_state.servers().statuses().await.map_err(|err| err.into_status())?;
        Ok(statuses.into_iter().map(|status| status.to_proto()).collect())
    }
}

#[tonic::async_trait]
impl typedb_protocol::type_db_server::TypeDb for GRPCTypeDBService {
    // Update AUTHENTICATION_FREE_METHODS if this method is renamed
    async fn connection_open(
        &self,
        request: Request<typedb_protocol::connection::open::Req>,
    ) -> Result<Response<typedb_protocol::connection::open::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let credentials = request.get_ref().authentication.as_ref().and_then(|req| req.credentials.as_ref());
        self.new_sign_in_action(ActionKind::ConnectionOpen, origin, credentials)
            .run(|| async {
                let receive_time = Instant::now();
                let message = request.into_inner();
                let versions_compatible = message.version == typedb_protocol::Version::Version as i32
                    && message.extension_version <= typedb_protocol::ExtensionVersion::Extension as i32;
                if !versions_compatible {
                    let err = ProtocolError::IncompatibleProtocolVersion {
                        server_protocol_version: GrpcProtocolVersion::new(
                            typedb_protocol::Version::Version as i32,
                            typedb_protocol::ExtensionVersion::Extension as i32,
                        ),
                        driver_protocol_version: GrpcProtocolVersion::new(message.version, message.extension_version),
                        driver_lang: message.driver_lang.clone(),
                        driver_version: message.driver_version.clone(),
                    };
                    event!(Level::TRACE, "Rejected connection_open: {:?}", &err);
                    return Err(err.into_status());
                }
                let Some(authentication) = message.authentication else {
                    return Err(ProtocolError::MissingField {
                        name: "authentication",
                        description: "Connection message must contain authentication information.",
                    }
                    .into_status());
                };
                let Some(typedb_protocol::authentication::token::create::req::Credentials::Password(
                    password_credentials,
                )) = authentication.credentials
                else {
                    return Err(LocalServerStateError::AuthenticationError {
                        typedb_source: AuthenticationError::InvalidCredential {},
                    }
                    .into_status());
                };
                let token = self
                    .server_state
                    .users()
                    .token_create(password_credentials.username, password_credentials.password)
                    .await
                    .map_err(|err| err.into_status())?;

                event!(
                    Level::TRACE,
                    "Successful connection_open from '{}' version '{}'",
                    &message.driver_lang,
                    &message.driver_version
                );

                Ok(Response::new(connection_open_res(
                    generate_connection_id(),
                    receive_time,
                    servers_all_res(self.servers_statuses().await?),
                    token_create_res(token),
                )))
            })
            .await
    }

    // Update AUTHENTICATION_FREE_METHODS if this method is renamed
    async fn authentication_token_create(
        &self,
        request: Request<typedb_protocol::authentication::token::create::Req>,
    ) -> Result<Response<typedb_protocol::authentication::token::create::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_sign_in_action(ActionKind::SignIn, origin, request.get_ref().credentials.as_ref())
            .run(|| async {
                let request = request.into_inner();
                let Some(typedb_protocol::authentication::token::create::req::Credentials::Password(
                    password_credentials,
                )) = request.credentials
                else {
                    return Err(LocalServerStateError::AuthenticationError {
                        typedb_source: AuthenticationError::InvalidCredential {},
                    }
                    .into_status());
                };

                self.server_state
                    .users()
                    .token_create(password_credentials.username, password_credentials.password)
                    .await
                    .map(|result| Response::new(token_create_res(result)))
                    .map_err(|err| err.into_status())
            })
            .await
    }

    async fn servers_all(
        &self,
        request: Request<typedb_protocol::server_manager::all::Req>,
    ) -> Result<Response<typedb_protocol::server_manager::all::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ServersAll, origin)
            .run(|| async { Ok(Response::new(servers_all_res(self.servers_statuses().await?))) })
            .await
    }

    async fn servers_get(
        &self,
        request: Request<typedb_protocol::server_manager::get::Req>,
    ) -> Result<Response<typedb_protocol::server_manager::get::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ServersGet, origin)
            .run(|| async {
                let status = self.server_state.servers().status().await.map_err(|err| err.into_status())?;
                Ok(Response::new(servers_get_res(status.to_proto())))
            })
            .await
    }

    async fn server_version(
        &self,
        request: Request<typedb_protocol::server::version::Req>,
    ) -> Result<Response<typedb_protocol::server::version::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ServerVersion, origin)
            .run(|| async { Ok(Response::new(server_version_res(self.server_state.distribution_info()))) })
            .await
    }

    async fn users_get(
        &self,
        request: Request<typedb_protocol::user_manager::get::Req>,
    ) -> Result<Response<typedb_protocol::user_manager::get::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::UsersGet, origin)
            .with_target_username(request.get_ref().name.as_str())
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let name = request.into_inner().name;
                self.server_state
                    .users()
                    .get(&server_accessor, &name)
                    .await
                    .map(|user| Ok(Response::new(users_get_res(user))))
                    .map_err(|err| err.into_status())?
            })
            .await
    }

    async fn users_all(
        &self,
        request: Request<typedb_protocol::user_manager::all::Req>,
    ) -> Result<Response<typedb_protocol::user_manager::all::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::UsersAll, origin)
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                self.server_state
                    .users()
                    .all(&server_accessor)
                    .await
                    .map(|users| Ok(Response::new(users_all_res(users))))
                    .map_err(|err| err.into_status())?
            })
            .await
    }

    async fn users_contains(
        &self,
        request: Request<typedb_protocol::user_manager::contains::Req>,
    ) -> Result<Response<typedb_protocol::user_manager::contains::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::UsersContains, origin)
            .with_target_username(request.get_ref().name.as_str())
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let name = request.into_inner().name;
                self.server_state
                    .users()
                    .contains(&server_accessor, name.as_str())
                    .await
                    .map(|contains| Response::new(users_contains_res(contains)))
                    .map_err(|err| err.into_status())
            })
            .await
    }

    async fn users_create(
        &self,
        request: Request<typedb_protocol::user_manager::create::Req>,
    ) -> Result<Response<typedb_protocol::user_manager::create::Res>, Status> {
        let action = self.new_action(ActionKind::UsersCreate, ActionOrigin::grpc(request.extensions()));
        let action = match &request.get_ref().user {
            Some(user) => action.with_target_username(user.name.as_str()),
            None => action,
        };
        action
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let (user, credential) = users_create_req(request).map_err(|typedb_source| {
                    LocalServerStateError::UserCannotBeCreated { typedb_source }.into_status()
                })?;

                self.server_state
                    .users()
                    .create(&server_accessor, user, credential, None, None)
                    .await
                    .map(|_| Response::new(user_create_res()))
                    .map_err(|err| err.into_status())
            })
            .await
    }

    async fn users_update(
        &self,
        request: Request<typedb_protocol::user::update::Req>,
    ) -> Result<Response<typedb_protocol::user::update::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::UsersUpdate, origin)
            .with_target_username(request.get_ref().name.as_str())
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let (username, user_update, credential_update) =
                    users_update_req(request).map_err(|typedb_source| {
                        LocalServerStateError::UserCannotBeUpdated { typedb_source }.into_status()
                    })?;

                self.server_state
                    .users()
                    .update(&server_accessor, &username, user_update, credential_update)
                    .await
                    .map(|_| Response::new(user_update_res()))
                    .map_err(|err| err.into_status())
            })
            .await
    }

    async fn users_delete(
        &self,
        request: Request<typedb_protocol::user::delete::Req>,
    ) -> Result<Response<typedb_protocol::user::delete::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::UsersDelete, origin)
            .with_target_username(request.get_ref().name.as_str())
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let name = request.into_inner().name;

                self.server_state
                    .users()
                    .delete(&server_accessor, &name)
                    .await
                    .map(|_| Response::new(users_delete_res()))
                    .map_err(|err| err.into_status())
            })
            .await
    }

    async fn grant_permission(
        &self,
        request: Request<typedb_protocol::permissions::manage_permissions::Req>,
    ) -> Result<Response<typedb_protocol::permissions::manage_permissions::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let message = request.into_inner();
        self.new_action(ActionKind::ManagePermissions, origin)
            .run(|| async {
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let grantee_proto = message.grantee.ok_or_else(|| {
                    ProtocolError::MissingField {
                        name: "grantee",
                        description: "Grant request must specify a grantee.",
                    }
                    .into_status()
                })?;
                let grantee = parse_grantee(grantee_proto).map_err(|e| e.into_status())?;

                let permission_proto = message.permission.ok_or_else(|| {
                    ProtocolError::MissingField {
                        name: "permission",
                        description: "Grant request must specify a permission.",
                    }
                    .into_status()
                })?;

                use typedb_protocol::permissions::permission::Permission::*;
                let missing_database = || {
                    ProtocolError::MissingField {
                        name: "database",
                        description: "Database permission must specify a database.",
                    }
                    .into_status()
                };
                match permission_proto.permission {
                    Some(SuperAdmin(_)) => {
                        let username = super_admin_username(grantee).map_err(|e| e.into_status())?;
                        self.server_state
                            .users()
                            .modify_administratorship(&server_accessor, &username, UserAdminLevel::SuperAdmin)
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(CeAdmin(_)) => {
                        let username = super_admin_username(grantee).map_err(|e| e.into_status())?;
                        self.server_state
                            .users()
                            .modify_administratorship(&server_accessor, &username, UserAdminLevel::CeAdmin)
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(ManageUsers(_)) => self
                        .server_state
                        .users()
                        .grant_server_permission(&server_accessor, grantee, ServerPermission::ManageUsers)
                        .await
                        .map_err(|e| e.into_status()),
                    Some(ManageDatabases(_)) => self
                        .server_state
                        .users()
                        .grant_server_permission(&server_accessor, grantee, ServerPermission::ManageDatabases)
                        .await
                        .map_err(|e| e.into_status()),
                    Some(ManagePermissions(_)) => self
                        .server_state
                        .users()
                        .grant_server_permission(&server_accessor, grantee, ServerPermission::ManagePermissions)
                        .await
                        .map_err(|e| e.into_status()),
                    Some(TxRead(p)) => {
                        let db_name = p.database.ok_or_else(missing_database)?.name;
                        self.server_state
                            .users()
                            .grant_database_permission(
                                &server_accessor,
                                grantee,
                                &db_name,
                                DatabasePermission::TransactionRead,
                            )
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(TxWrite(p)) => {
                        let db_name = p.database.ok_or_else(missing_database)?.name;
                        self.server_state
                            .users()
                            .grant_database_permission(
                                &server_accessor,
                                grantee,
                                &db_name,
                                DatabasePermission::TransactionWrite,
                            )
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(TxSchema(p)) => {
                        let db_name = p.database.ok_or_else(missing_database)?.name;
                        self.server_state
                            .users()
                            .grant_database_permission(
                                &server_accessor,
                                grantee,
                                &db_name,
                                DatabasePermission::TransactionSchema,
                            )
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(ManageRoles(p)) => {
                        let db_name = p.database.ok_or_else(missing_database)?.name;
                        self.server_state
                            .users()
                            .grant_database_permission(
                                &server_accessor,
                                grantee,
                                &db_name,
                                DatabasePermission::ManageRoles,
                            )
                            .await
                            .map_err(|e| e.into_status())
                    }
                    None => Err(ProtocolError::MissingField {
                        name: "permission",
                        description: "Grant request must specify a permission type.",
                    }
                    .into_status()),
                }
                .map(|_| Response::new(manage_permissions_res()))
            })
            .await
    }

    async fn revoke_permission(
        &self,
        request: Request<typedb_protocol::permissions::manage_permissions::Req>,
    ) -> Result<Response<typedb_protocol::permissions::manage_permissions::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let message = request.into_inner();
        self.new_action(ActionKind::ManagePermissions, origin)
            .run(|| async {
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let grantee_proto = message.grantee.ok_or_else(|| {
                    ProtocolError::MissingField {
                        name: "grantee",
                        description: "Revoke request must specify a grantee.",
                    }
                    .into_status()
                })?;
                let grantee = parse_grantee(grantee_proto).map_err(|e| e.into_status())?;

                let permission_proto = message.permission.ok_or_else(|| {
                    ProtocolError::MissingField {
                        name: "permission",
                        description: "Revoke request must specify a permission.",
                    }
                    .into_status()
                })?;

                use typedb_protocol::permissions::permission::Permission::*;
                let missing_database = || {
                    ProtocolError::MissingField {
                        name: "database",
                        description: "Database permission must specify a database.",
                    }
                    .into_status()
                };
                match permission_proto.permission {
                    Some(SuperAdmin(_)) => {
                        let username = super_admin_username(grantee).map_err(|e| e.into_status())?;
                        self.server_state
                            .users()
                            .revoke_administratorship(&server_accessor, &username, UserAdminLevel::SuperAdmin)
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(CeAdmin(_)) => {
                        let username = super_admin_username(grantee).map_err(|e| e.into_status())?;
                        self.server_state
                            .users()
                            .revoke_administratorship(&server_accessor, &username, UserAdminLevel::CeAdmin)
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(ManageUsers(_)) => self
                        .server_state
                        .users()
                        .revoke_server_permission(&server_accessor, grantee, ServerPermission::ManageUsers)
                        .await
                        .map_err(|e| e.into_status()),
                    Some(ManageDatabases(_)) => self
                        .server_state
                        .users()
                        .revoke_server_permission(&server_accessor, grantee, ServerPermission::ManageDatabases)
                        .await
                        .map_err(|e| e.into_status()),
                    Some(ManagePermissions(_)) => self
                        .server_state
                        .users()
                        .revoke_server_permission(&server_accessor, grantee, ServerPermission::ManagePermissions)
                        .await
                        .map_err(|e| e.into_status()),
                    Some(TxRead(p)) => {
                        let db_name = p.database.ok_or_else(missing_database)?.name;
                        self.server_state
                            .users()
                            .revoke_database_permission(
                                &server_accessor,
                                grantee,
                                &db_name,
                                DatabasePermission::TransactionRead,
                            )
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(TxWrite(p)) => {
                        let db_name = p.database.ok_or_else(missing_database)?.name;
                        self.server_state
                            .users()
                            .revoke_database_permission(
                                &server_accessor,
                                grantee,
                                &db_name,
                                DatabasePermission::TransactionWrite,
                            )
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(TxSchema(p)) => {
                        let db_name = p.database.ok_or_else(missing_database)?.name;
                        self.server_state
                            .users()
                            .revoke_database_permission(
                                &server_accessor,
                                grantee,
                                &db_name,
                                DatabasePermission::TransactionSchema,
                            )
                            .await
                            .map_err(|e| e.into_status())
                    }
                    Some(ManageRoles(p)) => {
                        let db_name = p.database.ok_or_else(missing_database)?.name;
                        self.server_state
                            .users()
                            .revoke_database_permission(
                                &server_accessor,
                                grantee,
                                &db_name,
                                DatabasePermission::ManageRoles,
                            )
                            .await
                            .map_err(|e| e.into_status())
                    }
                    None => Err(ProtocolError::MissingField {
                        name: "permission",
                        description: "Revoke request must specify a permission type.",
                    }
                    .into_status()),
                }
                .map(|_| Response::new(manage_permissions_res()))
            })
            .await
    }

    async fn list_permissions(
        &self,
        request: Request<typedb_protocol::permissions::list_permissions::Req>,
    ) -> Result<Response<typedb_protocol::permissions::list_permissions::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let message = request.into_inner();
        self.new_action(ActionKind::ListPermissions, origin)
            .run(|| async {
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let grantee_proto = message.grantee.ok_or_else(|| {
                    ProtocolError::MissingField {
                        name: "grantee",
                        description: "List permissions request must specify a grantee.",
                    }
                    .into_status()
                })?;
                let grantee = parse_grantee(grantee_proto).map_err(|e| e.into_status())?;

                let mut granted = Vec::new();

                let admin_level = self
                    .server_state
                    .users()
                    .get_admin_level(&server_accessor, &grantee)
                    .await
                    .map_err(|e| e.into_status())?;
                match admin_level {
                    UserAdminLevel::SuperAdmin => granted.push(super_admin_to_proto()),
                    UserAdminLevel::CeAdmin => granted.push(ce_admin_to_proto()),
                    UserAdminLevel::Regular => (),
                }

                let sys_perms = self
                    .server_state
                    .users()
                    .list_server_permissions(&server_accessor, &grantee)
                    .await
                    .map_err(|e| e.into_status())?;
                granted.extend(sys_perms.into_iter().map(server_permission_to_proto));

                let db_perms = self
                    .server_state
                    .users()
                    .list_all_database_permissions(&server_accessor, &grantee)
                    .await
                    .map_err(|e| e.into_status())?;
                granted.extend(db_perms.into_iter().map(|(db_name, p)| database_permission_to_proto(p, db_name)));

                Ok(Response::new(list_permissions_res(granted)))
            })
            .await
    }

    async fn grant_role(
        &self,
        request: Request<typedb_protocol::permissions::manage_roles::Req>,
    ) -> Result<Response<typedb_protocol::permissions::manage_roles::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let message = request.into_inner();
        self.new_action(ActionKind::ManageRoles, origin)
            .run(|| async {
                let grantee = parse_grantee(message.grantee.ok_or_else(|| {
                    ProtocolError::MissingField {
                        name: "grantee",
                        description: "Grant role request must specify a grantee.",
                    }
                    .into_status()
                })?)
                .map_err(|e| e.into_status())?;
                let db_name = message
                    .database
                    .ok_or_else(|| {
                        ProtocolError::MissingField {
                            name: "database",
                            description: "Grant role request must specify a database.",
                        }
                        .into_status()
                    })?
                    .name;
                let role_name = message
                    .role
                    .ok_or_else(|| {
                        ProtocolError::MissingField {
                            name: "role",
                            description: "Grant role request must specify a role.",
                        }
                        .into_status()
                    })?
                    .name;
                let db_accessor = self
                    .server_state
                    .users()
                    .accessor_database_permissions(&accessor, &db_name)
                    .await
                    .map_err(|e| e.into_status())?;
                self.server_state
                    .users()
                    .grant_role(&db_accessor, grantee, &db_name, &role_name)
                    .await
                    .map(|_| Response::new(manage_roles_res()))
                    .map_err(|e| e.into_status())
            })
            .await
    }

    async fn revoke_role(
        &self,
        request: Request<typedb_protocol::permissions::manage_roles::Req>,
    ) -> Result<Response<typedb_protocol::permissions::manage_roles::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let message = request.into_inner();
        self.new_action(ActionKind::ManageRoles, origin)
            .run(|| async {
                let grantee = parse_grantee(message.grantee.ok_or_else(|| {
                    ProtocolError::MissingField {
                        name: "grantee",
                        description: "Revoke role request must specify a grantee.",
                    }
                    .into_status()
                })?)
                .map_err(|e| e.into_status())?;
                let db_name = message
                    .database
                    .ok_or_else(|| {
                        ProtocolError::MissingField {
                            name: "database",
                            description: "Revoke role request must specify a database.",
                        }
                        .into_status()
                    })?
                    .name;
                let role_name = message
                    .role
                    .ok_or_else(|| {
                        ProtocolError::MissingField {
                            name: "role",
                            description: "Revoke role request must specify a role.",
                        }
                        .into_status()
                    })?
                    .name;
                let db_accessor = self
                    .server_state
                    .users()
                    .accessor_database_permissions(&accessor, &db_name)
                    .await
                    .map_err(|e| e.into_status())?;
                self.server_state
                    .users()
                    .revoke_role(&db_accessor, grantee, &db_name, &role_name)
                    .await
                    .map(|_| Response::new(manage_roles_res()))
                    .map_err(|e| e.into_status())
            })
            .await
    }

    async fn list_roles(
        &self,
        request: Request<typedb_protocol::permissions::list_roles::Req>,
    ) -> Result<Response<typedb_protocol::permissions::list_roles::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let message = request.into_inner();
        self.new_action(ActionKind::ListRoles, origin)
            .run(|| async {
                let grantee = parse_grantee(message.grantee.ok_or_else(|| {
                    ProtocolError::MissingField {
                        name: "grantee",
                        description: "List roles request must specify a grantee.",
                    }
                    .into_status()
                })?)
                .map_err(|e| e.into_status())?;
                let db_name = message
                    .database
                    .ok_or_else(|| {
                        ProtocolError::MissingField {
                            name: "database",
                            description: "List roles request must specify a database.",
                        }
                        .into_status()
                    })?
                    .name;
                let db_accessor = self
                    .server_state
                    .users()
                    .accessor_database_permissions(&accessor, &db_name)
                    .await
                    .map_err(|e| e.into_status())?;
                let role_names = self
                    .server_state
                    .users()
                    .list_database_role_names_for(&db_accessor, &grantee, &db_name)
                    .await
                    .map_err(|e| e.into_status())?;
                let roles = role_names.into_iter().map(|name| typedb_protocol::permissions::Role { name }).collect();
                Ok(Response::new(list_roles_res(roles)))
            })
            .await
    }

    async fn create_user_group(
        &self,
        request: Request<typedb_protocol::user_group::manage_user_groups::Req>,
    ) -> Result<Response<typedb_protocol::user_group::manage_user_groups::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ManageUserGroups, origin)
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let group_name = request
                    .into_inner()
                    .group
                    .ok_or_else(|| {
                        ProtocolError::MissingField { name: "group", description: "group is required" }.into_status()
                    })?
                    .name;
                self.server_state
                    .users()
                    .create_group(&server_accessor, &group_name)
                    .await
                    .map(|_| Response::new(manage_user_groups_res()))
                    .map_err(|e| e.into_status())
            })
            .await
    }

    async fn delete_user_group(
        &self,
        request: Request<typedb_protocol::user_group::manage_user_groups::Req>,
    ) -> Result<Response<typedb_protocol::user_group::manage_user_groups::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ManageUserGroups, origin)
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let group_name = request
                    .into_inner()
                    .group
                    .ok_or_else(|| {
                        ProtocolError::MissingField { name: "group", description: "group is required" }.into_status()
                    })?
                    .name;
                self.server_state
                    .users()
                    .delete_group(&server_accessor, &group_name)
                    .await
                    .map(|_| Response::new(manage_user_groups_res()))
                    .map_err(|e| e.into_status())
            })
            .await
    }

    async fn add_user_group_member(
        &self,
        request: Request<typedb_protocol::user_group::manage_user_group_members::Req>,
    ) -> Result<Response<typedb_protocol::user_group::manage_user_group_members::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ManageUserGroups, origin)
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let req = request.into_inner();
                let group_name = req
                    .group
                    .ok_or_else(|| {
                        ProtocolError::MissingField { name: "group", description: "group is required" }.into_status()
                    })?
                    .name;
                let username = req
                    .member
                    .ok_or_else(|| {
                        ProtocolError::MissingField { name: "member", description: "member is required" }.into_status()
                    })?
                    .name;
                self.server_state
                    .users()
                    .add_group_member(&server_accessor, &group_name, &username)
                    .await
                    .map(|_| Response::new(manage_user_group_members_res()))
                    .map_err(|e| e.into_status())
            })
            .await
    }

    async fn remove_user_group_member(
        &self,
        request: Request<typedb_protocol::user_group::manage_user_group_members::Req>,
    ) -> Result<Response<typedb_protocol::user_group::manage_user_group_members::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ManageUserGroups, origin)
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let req = request.into_inner();
                let group_name = req
                    .group
                    .ok_or_else(|| {
                        ProtocolError::MissingField { name: "group", description: "group is required" }.into_status()
                    })?
                    .name;
                let username = req
                    .member
                    .ok_or_else(|| {
                        ProtocolError::MissingField { name: "member", description: "member is required" }.into_status()
                    })?
                    .name;
                self.server_state
                    .users()
                    .remove_group_member(&server_accessor, &group_name, &username)
                    .await
                    .map(|_| Response::new(manage_user_group_members_res()))
                    .map_err(|e| e.into_status())
            })
            .await
    }

    async fn list_user_groups(
        &self,
        request: Request<typedb_protocol::user_group::list_user_groups::Req>,
    ) -> Result<Response<typedb_protocol::user_group::list_user_groups::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ListUserGroups, origin)
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                self.server_state
                    .users()
                    .all_groups(&server_accessor)
                    .await
                    .map(|groups| Response::new(list_user_groups_res(groups)))
                    .map_err(|e| e.into_status())
            })
            .await
    }

    async fn list_user_group_membership(
        &self,
        request: Request<typedb_protocol::user_group::list_user_group_membership::Req>,
    ) -> Result<Response<typedb_protocol::user_group::list_user_group_membership::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ListUserGroups, origin)
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let username = request
                    .into_inner()
                    .user
                    .ok_or_else(|| {
                        ProtocolError::MissingField { name: "user", description: "user is required" }.into_status()
                    })?
                    .name;
                self.server_state
                    .users()
                    .list_group_membership(&server_accessor, &username)
                    .await
                    .map(|groups| Response::new(list_user_group_membership_res(groups)))
                    .map_err(|e| e.into_status())
            })
            .await
    }

    async fn list_user_group_members(
        &self,
        request: Request<typedb_protocol::user_group::list_user_group_members::Req>,
    ) -> Result<Response<typedb_protocol::user_group::list_user_group_members::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::ListUserGroups, origin)
            .run(|| async {
                let accessor = Accessor::from_extensions(&request.extensions()).map_err(|typedb_source| {
                    LocalServerStateError::AuthenticationError { typedb_source }.into_status()
                })?;
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                let group_name = request
                    .into_inner()
                    .user_group
                    .ok_or_else(|| {
                        ProtocolError::MissingField { name: "user_group", description: "user_group is required" }
                            .into_status()
                    })?
                    .name;
                self.server_state
                    .users()
                    .list_group_members(&server_accessor, &group_name)
                    .await
                    .map(|users| Response::new(list_user_group_members_res(users)))
                    .map_err(|e| e.into_status())
            })
            .await
    }

    async fn databases_get(
        &self,
        request: Request<typedb_protocol::database_manager::get::Req>,
    ) -> Result<Response<typedb_protocol::database_manager::get::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let name = request.into_inner().name;
        self.new_action(ActionKind::DatabasesGet, origin)
            .with_database(name.clone())
            .run(|| async {
                match self.server_state.databases().get(&name).await {
                    Ok(Some(db)) => Ok(Response::new(database_get_res(db.name().to_string()))),
                    Ok(None) => Err(LocalServerStateError::DatabaseNotFound { name }.into_status()),
                    Err(err) => Err(err.into_status()),
                }
            })
            .await
    }

    async fn databases_all(
        &self,
        request: Request<typedb_protocol::database_manager::all::Req>,
    ) -> Result<Response<typedb_protocol::database_manager::all::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        self.new_action(ActionKind::DatabasesAll, origin)
            .run(|| async {
                self.server_state
                    .databases()
                    .all()
                    .await
                    .map(|dbs| Response::new(database_all_res(dbs)))
                    .map_err(|err| err.into_status())
            })
            .await
    }

    async fn databases_contains(
        &self,
        request: Request<typedb_protocol::database_manager::contains::Req>,
    ) -> Result<Response<typedb_protocol::database_manager::contains::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let name = request.into_inner().name;
        self.new_action(ActionKind::DatabasesContains, origin)
            .with_database(name.clone())
            .run(|| async {
                let contains = self.server_state.databases().contains(&name).await.map_err(|err| err.into_status())?;
                Ok(Response::new(database_contains_res(contains)))
            })
            .await
    }

    async fn databases_create(
        &self,
        request: Request<typedb_protocol::database_manager::create::Req>,
    ) -> Result<Response<typedb_protocol::database_manager::create::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let name = request.into_inner().name;
        self.new_action(ActionKind::DatabasesCreate, origin)
            .with_database(name.clone())
            .run(|| async {
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                self.server_state
                    .databases()
                    .create(&server_accessor, &name)
                    .await
                    .map(|_| Response::new(database_create_res(name)))
                    .map_err(|err| err.into_status())
            })
            .await
    }

    type databases_importStream = Pin<Box<ReceiverStream<Result<DatabasesImportServerProto, Status>>>>;

    async fn databases_import(
        &self,
        request: Request<Streaming<typedb_protocol::database_manager::import::Client>>,
    ) -> Result<Response<Self::databases_importStream>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let server_accessor =
            self.server_state.users().accessor_server_permissions(&accessor).await.map_err(|err| err.into_status())?;
        let request_stream = request.into_inner();
        let (response_sender, response_receiver) = channel(IMPORT_RESPONSE_BUFFER_SIZE);
        let service = DatabaseImportService::new(
            self.server_state.clone(),
            origin.clone(),
            request_stream,
            response_sender,
            self.server_state.shutdown_receiver(),
        );

        if let Err(err) = self.server_state.databases().spawn_import_service(&server_accessor, service).await {
            let status = err.into_status();
            self.new_action(ActionKind::DatabasesImport, origin).fail(&status);
            return Err(status);
        }

        let stream: ReceiverStream<Result<DatabasesImportServerProto, Status>> = ReceiverStream::new(response_receiver);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn database_schema(
        &self,
        request: Request<typedb_protocol::database::schema::Req>,
    ) -> Result<Response<typedb_protocol::database::schema::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let name = request.into_inner().name;
        self.new_action(ActionKind::DatabaseSchema, origin)
            .with_database(name.clone())
            .run(|| async {
                let database_accessor = self
                    .server_state
                    .users()
                    .accessor_database_permissions(&accessor, &name)
                    .await
                    .map_err(|e| e.into_status())?;
                match self.server_state.databases().schema(&database_accessor, &name).await {
                    Ok(schema) => Ok(Response::new(database_schema_res(schema))),
                    Err(err) => Err(err.into_status()),
                }
            })
            .await
    }

    async fn database_type_schema(
        &self,
        request: Request<typedb_protocol::database::type_schema::Req>,
    ) -> Result<Response<typedb_protocol::database::type_schema::Res>, Status> {
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let origin = ActionOrigin::grpc(request.extensions());
        let name = request.into_inner().name;

        self.new_action(ActionKind::DatabaseTypeSchema, origin)
            .with_database(name.clone())
            .run(|| async {
                let db_accessor = self
                    .server_state
                    .users()
                    .accessor_database_permissions(&accessor, &name)
                    .await
                    .map_err(|e| e.into_status())?;
                match self.server_state.databases().type_schema(&db_accessor, &name).await {
                    Ok(schema) => Ok(Response::new(database_type_schema_res(schema))),
                    Err(err) => Err(err.into_status()),
                }
            })
            .await
    }

    async fn database_delete(
        &self,
        request: Request<typedb_protocol::database::delete::Req>,
    ) -> Result<Response<typedb_protocol::database::delete::Res>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let name = request.into_inner().name;
        self.new_action(ActionKind::DatabaseDelete, origin)
            .with_database(name.clone())
            .run(|| async {
                let server_accessor = self
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|e| e.into_status())?;
                self.server_state
                    .databases()
                    .delete(&server_accessor, &name, self.server_state.users())
                    .await
                    .map(|_| Response::new(database_delete_res()))
                    .map_err(|err| err.into_status())
            })
            .await
    }

    type database_exportStream = Pin<Box<ReceiverStream<Result<DatabaseExportServerProto, Status>>>>;

    async fn database_export(
        &self,
        request: Request<typedb_protocol::database::export::Req>,
    ) -> Result<Response<Self::database_exportStream>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let database_name = request
            .into_inner()
            .req
            .ok_or_else(|| {
                GrpcServiceError::UnexpectedMissingField { field: "req".to_string() }
                    .into_proto_error_message()
                    .into_status()
            })?
            .name;
        let action = self.new_action(ActionKind::DatabaseExport, origin).with_database(database_name.as_str());
        let (response_sender, response_receiver) = channel(DATABASE_EXPORT_REQUEST_BUFFER_SIZE);
        let service = DatabaseExportService::new(
            self.server_state.distribution_info(),
            self.server_state.clone(),
            database_name,
            accessor,
            response_sender,
            self.server_state.shutdown_receiver(),
        );
        tokio::spawn(async move { service.export(action).await });
        let stream: ReceiverStream<Result<DatabaseExportServerProto, Status>> = ReceiverStream::new(response_receiver);
        Ok(Response::new(Box::pin(stream)))
    }

    type transactionStream = Pin<Box<ReceiverStream<Result<TransactionServerProto, Status>>>>;

    async fn transaction(
        &self,
        request: Request<Streaming<TransactionClientProto>>,
    ) -> Result<Response<Self::transactionStream>, Status> {
        let origin = ActionOrigin::grpc(request.extensions());
        let accessor = Accessor::from_extensions(&request.extensions())
            .map_err(|typedb_source| LocalServerStateError::AuthenticationError { typedb_source }.into_status())?;
        let request_stream = request.into_inner();
        let (response_sender, response_receiver) = channel(TRANSACTION_REQUEST_BUFFER_SIZE);
        let mut service =
            TransactionService::new(self.server_state.clone(), accessor, origin, request_stream, response_sender);
        tokio::spawn(async move { service.listen().await });
        let stream: ReceiverStream<Result<TransactionServerProto, Status>> = ReceiverStream::new(response_receiver);
        Ok(Response::new(Box::pin(stream)))
    }
}

fn generate_connection_id() -> ConnectionID {
    Uuid::new_v4().into_bytes()
}
