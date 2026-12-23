/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::{
    Router,
    extract::State,
    response::{IntoResponse, Redirect},
    routing::{delete, get, post, put},
};
use concurrency::{IntervalTaskParameters, TokioTaskSpawner};
use diagnostics::metrics::ActionKind;
use http::StatusCode;
use options::{QueryOptions, TransactionOptions};
use resource::constants::common::SECONDS_IN_MINUTE;
use system::concepts::{Credential, DatabasePermission, Grantee, ServerPermission, User, UserAdminLevel, UserGroup};
use tokio::{
    sync::{
        RwLock,
        mpsc::{Sender, channel},
        oneshot,
    },
    time::timeout,
};
use tower_http::cors::CorsLayer;
use uuid::Uuid;

use crate::{
    authentication::Accessor,
    service::{
        QueryType,
        action::{Action, ActionOrigin, ActionStartHandle},
        http::{
            error::HttpServiceError,
            message::{
                analyze::{AnalysedQueryResponse, TransactionAnalyzePayload},
                authentication::{SigninPayload, encode_token},
                body::{JsonBody, PlainTextBody},
                database::{DatabasePath, encode_database, encode_databases},
                permission::{
                    PermissionPayload, PermissionsResponse, RolePayload, RolesResponse, UserGroupPath,
                    encode_database_permission, encode_permissions, encode_role_entry, encode_roles,
                    encode_server_permission,
                },
                query::{GivenRowsHttp, QueryOptionsPayload, QueryPayload, TransactionQueryPayload},
                server::encode_servers,
                transaction::{TransactionOpenPayload, TransactionPath, encode_transaction},
                user::{
                    CreateUserPayload, UpdateUserPayload, UserGroupMemberPath, UserPath, encode_user,
                    encode_user_group_members, encode_user_groups, encode_users,
                },
                version::{PROTOCOL_VERSION_LATEST, ProtocolVersion, encode_server_version},
            },
            transaction_service::{
                QueryAnswer, TransactionOpener, TransactionRequest, TransactionResponder, TransactionService,
                TransactionServiceResponse,
            },
        },
        transaction_service::{TRANSACTION_REQUEST_BUFFER_SIZE, TransactionServiceError},
    },
    state::{ServerState, user_operator::super_admin_username},
};

type TransactionRequestSender = Sender<(TransactionRequest, TransactionResponder)>;

#[derive(Clone, Debug)]
struct TransactionInfo {
    pub owner: String,
    pub database_name: Arc<str>,
    pub request_sender: TransactionRequestSender,
    pub transaction_timeout_millis: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct HTTPTypeDBService {
    server_state: Arc<ServerState>,
    transaction_services: Arc<RwLock<HashMap<Uuid, TransactionInfo>>>,
}

impl HTTPTypeDBService {
    const TRANSACTION_CHECK_INTERVAL: Duration = Duration::from_secs(5 * SECONDS_IN_MINUTE);
    const QUERY_ENDPOINT_COMMIT_DEFAULT: bool = true;

    pub(crate) fn new(server_state: Arc<ServerState>, background_tasks: TokioTaskSpawner) -> Self {
        let transaction_services = Arc::new(RwLock::new(HashMap::new()));
        let controlled_transactions = transaction_services.clone();
        background_tasks.spawn_interval(
            move || {
                let transactions = controlled_transactions.clone();
                async move {
                    Self::cleanup_closed_transactions(transactions).await;
                }
            },
            IntervalTaskParameters::new_with_delay(
                Self::TRANSACTION_CHECK_INTERVAL,
                Self::TRANSACTION_CHECK_INTERVAL,
                false,
            ),
        );

        Self { server_state, transaction_services }
    }

    fn new_action(&self, kind: ActionKind, origin: ActionOrigin) -> Action {
        Action::new(self.server_state.clone(), kind, origin)
    }

    async fn run_transaction_action(
        &self,
        action: Action,
        accessor: Accessor,
        uuid: Uuid,
        request: TransactionRequest,
    ) -> Result<TransactionServiceResponse, HttpServiceError> {
        let (action, transaction) = self.get_owned_transaction(action, accessor.username(), uuid).await?;
        action
            .run(|| async {
                Self::transaction_request(&transaction, request, true).await.and_then(Self::try_get_response)
            })
            .await
    }

    async fn get_owned_transaction(
        &self,
        action: Action,
        accessor: &str,
        uuid: Uuid,
    ) -> Result<(Action, TransactionInfo), HttpServiceError> {
        let action = action.with_transaction_id(uuid);
        let Some(transaction) = self.get_transaction(&uuid).await else {
            let error = HttpServiceError::no_open_transaction();
            action.fail(&error);
            return Err(error);
        };
        let action = action.with_database(transaction.database_name.clone());
        if accessor != transaction.owner {
            let error = HttpServiceError::operation_not_permitted();
            action.fail(&error);
            return Err(error);
        }
        Ok((action, transaction))
    }

    async fn get_transaction(&self, uuid: &Uuid) -> Option<TransactionInfo> {
        let transactions = self.transaction_services.read().await;
        transactions.get(uuid).filter(|transaction| !transaction.request_sender.is_closed()).cloned()
    }

    async fn cleanup_closed_transactions(transactions: Arc<RwLock<HashMap<Uuid, TransactionInfo>>>) {
        let mut transactions = transactions.write().await;
        transactions.retain(|_, info| !info.request_sender.is_closed());
    }

    async fn transaction_new(
        service: &HTTPTypeDBService,
        accessor: &Accessor,
        payload: TransactionOpenPayload,
        opener: Option<TransactionOpener>,
    ) -> Result<(TransactionInfo, u64), HttpServiceError> {
        let (request_sender, request_stream) = channel(TRANSACTION_REQUEST_BUFFER_SIZE);
        let options =
            payload.transaction_options.map(|options| options.into()).unwrap_or_else(|| TransactionOptions::default());
        let transaction_timeout_millis = options.transaction_timeout_millis;
        let mut transaction_service = TransactionService::new(service.server_state.clone(), request_stream, opener);

        let database_name = Arc::<str>::from(payload.database_name);
        let owner = accessor.username().to_owned();
        let db_accessor = service
            .server_state
            .users()
            .accessor_database_permissions(accessor, &database_name)
            .await
            .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;

        let processing_time = transaction_service
            .open(payload.transaction_type, &db_accessor, Arc::clone(&database_name), options)
            .await
            .map_err(|typedb_source| HttpServiceError::Transaction { typedb_source })?;

        tokio::spawn(async move { transaction_service.listen().await });
        Ok((TransactionInfo { owner, database_name, request_sender, transaction_timeout_millis }, processing_time))
    }

    async fn transaction_request(
        transaction: &TransactionInfo,
        request: TransactionRequest,
        error_if_closed: bool,
    ) -> Result<TransactionServiceResponse, HttpServiceError> {
        let is_commit = matches!(request, TransactionRequest::Commit);
        let (result_sender, result_receiver) = oneshot::channel();
        if let Err(_) = transaction.request_sender.send((request, TransactionResponder(result_sender))).await {
            return match error_if_closed {
                false => Ok(TransactionServiceResponse::Ok),
                true => Err(HttpServiceError::no_open_transaction()),
            };
        }

        let response = match is_commit {
            true => result_receiver.await,
            false => timeout(Duration::from_millis(transaction.transaction_timeout_millis), result_receiver)
                .await
                .map_err(|_| HttpServiceError::transaction_timeout())?,
        };
        match response {
            Ok(response) => Ok(response),
            Err(_) => match error_if_closed {
                false => Ok(TransactionServiceResponse::Ok),
                true => Err(HttpServiceError::no_open_transaction()),
            },
        }
    }

    fn build_query_request(
        query_options_payload: Option<QueryOptionsPayload>,
        given_rows: Option<GivenRowsHttp>,
        query: String,
        start: Option<ActionStartHandle>,
    ) -> TransactionRequest {
        let query_options =
            query_options_payload.map(|options| options.into()).unwrap_or_else(|| QueryOptions::default_http());
        TransactionRequest::Query(query_options, given_rows, query, start)
    }

    fn try_get_response(
        transaction_response: TransactionServiceResponse,
    ) -> Result<TransactionServiceResponse, HttpServiceError> {
        match transaction_response {
            TransactionServiceResponse::Err(typedb_source) => Err(HttpServiceError::Transaction { typedb_source }),
            TransactionServiceResponse::Ok
            | TransactionServiceResponse::Query(_)
            | TransactionServiceResponse::QueryAnalyse(_)
            | TransactionServiceResponse::WriteQueryAnswersInterrupted(_) => Ok(transaction_response),
        }
    }

    fn try_get_query_response(
        transaction_response: TransactionServiceResponse,
    ) -> Result<QueryAnswer, HttpServiceError> {
        match transaction_response {
            TransactionServiceResponse::Query(query_response) => Ok(query_response),
            TransactionServiceResponse::Err(typedb_source) => Err(HttpServiceError::Transaction { typedb_source }),
            TransactionServiceResponse::WriteQueryAnswersInterrupted(interrupt) => Err(HttpServiceError::Transaction {
                typedb_source: TransactionServiceError::WriteQueryAnswersInterrupted { interrupt },
            }),
            TransactionServiceResponse::QueryAnalyse(_) | TransactionServiceResponse::Ok => {
                Err(HttpServiceError::Internal { details: "unexpected transaction response".to_string() })
            }
        }
    }

    fn try_get_query_analyse_response(
        transaction_response: TransactionServiceResponse,
    ) -> Result<AnalysedQueryResponse, HttpServiceError> {
        match transaction_response {
            TransactionServiceResponse::QueryAnalyse(query_response) => Ok(query_response),
            TransactionServiceResponse::Err(typedb_source) => Err(HttpServiceError::Transaction { typedb_source }),
            TransactionServiceResponse::Query(_)
            | TransactionServiceResponse::WriteQueryAnswersInterrupted(_)
            | TransactionServiceResponse::Ok => {
                Err(HttpServiceError::Internal { details: "unexpected transaction response".to_string() })
            }
        }
    }

    pub(crate) fn create_protected_router<T>(service: Arc<HTTPTypeDBService>) -> Router<T> {
        Router::new()
            .route("/:version/servers", get(Self::servers))
            .route("/:version/databases", get(Self::databases))
            .route("/:version/databases/:database-name", get(Self::databases_get))
            .route("/:version/databases/:database-name", post(Self::databases_create))
            .route("/:version/databases/:database-name", delete(Self::databases_delete))
            .route("/:version/databases/:database-name/schema", get(Self::databases_schema))
            .route("/:version/databases/:database-name/type-schema", get(Self::databases_type_schema))
            .route("/:version/users", get(Self::users))
            .route("/:version/users/:username", get(Self::users_get))
            .route("/:version/users/:username", post(Self::users_create))
            .route("/:version/users/:username", put(Self::users_update))
            .route("/:version/users/:username", delete(Self::users_delete))
            .route("/:version/users/:username/permissions", get(Self::users_permissions))
            .route("/:version/users/:username/permissions", post(Self::users_grant))
            .route("/:version/users/:username/permissions", delete(Self::users_revoke))
            .route("/:version/users/:username/databases/:database-name/roles", get(Self::users_list_roles))
            .route("/:version/users/:username/roles", post(Self::users_grant_role))
            .route("/:version/users/:username/roles", delete(Self::users_revoke_role))
            .route("/:version/users/:username/memberships", get(Self::users_list_group_membership))
            .route("/:version/user-groups", get(Self::user_groups_all))
            .route("/:version/user-groups/:group-name", post(Self::user_groups_create))
            .route("/:version/user-groups/:group-name", delete(Self::user_groups_delete))
            .route("/:version/user-groups/:group-name/members", get(Self::user_groups_list_members))
            .route("/:version/user-groups/:group-name/members/:username", post(Self::user_groups_add_member))
            .route("/:version/user-groups/:group-name/members/:username", delete(Self::user_groups_remove_member))
            .route("/:version/user-groups/:group-name/permissions", get(Self::user_groups_permissions))
            .route("/:version/user-groups/:group-name/permissions", post(Self::user_groups_grant))
            .route("/:version/user-groups/:group-name/permissions", delete(Self::user_groups_revoke))
            .route(
                "/:version/user-groups/:group-name/databases/:database-name/roles",
                get(Self::user_groups_list_roles),
            )
            .route("/:version/user-groups/:group-name/roles", post(Self::user_groups_grant_role))
            .route("/:version/user-groups/:group-name/roles", delete(Self::user_groups_revoke_role))
            .route("/:version/transactions/open", post(Self::transaction_open))
            .route("/:version/transactions/:transaction-id/commit", post(Self::transactions_commit))
            .route("/:version/transactions/:transaction-id/close", post(Self::transactions_close))
            .route("/:version/transactions/:transaction-id/rollback", post(Self::transactions_rollback))
            .route("/:version/transactions/:transaction-id/analyze", post(Self::transactions_analyse))
            .route("/:version/transactions/:transaction-id/query", post(Self::transactions_query))
            .route("/:version/query", post(Self::query))
            .with_state(service)
    }

    pub(crate) fn create_unprotected_router<T>(service: Arc<HTTPTypeDBService>) -> Router<T> {
        Router::new()
            .route("/", get(Self::redirect_to_latest_version))
            .route("/:version", get(Self::redirect_to_version))
            .route("/health", get(Self::health))
            .route("/:version/health", get(Self::health))
            .route("/:version/version", get(Self::version))
            .route("/:version/signin", post(Self::signin))
            .with_state(service)
    }

    pub(crate) fn create_cors_layer() -> CorsLayer {
        CorsLayer::permissive()
    }

    async fn health() -> impl IntoResponse {
        StatusCode::NO_CONTENT
    }

    async fn version(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::ServerVersion, origin)
            .run(|| async {
                let info = service.server_state.distribution_info();
                Ok::<_, HttpServiceError>(JsonBody(encode_server_version(
                    info.distribution.to_string(),
                    info.version.to_string(),
                )))
            })
            .await
    }

    async fn redirect_to_version(version: ProtocolVersion) -> impl IntoResponse {
        Redirect::temporary(&format!("/{}/version", version))
    }

    async fn redirect_to_latest_version() -> impl IntoResponse {
        Self::redirect_to_version(PROTOCOL_VERSION_LATEST).await
    }

    async fn signin(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        JsonBody(payload): JsonBody<SigninPayload>,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::SignIn, origin)
            .with_target_username(payload.username.as_str())
            .run(|| async {
                service
                    .server_state
                    .users()
                    .token_create(payload.username, payload.password)
                    .await
                    .map(|token| JsonBody(encode_token(token)))
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn servers(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::ServersAll, origin)
            .run(|| async {
                service
                    .server_state
                    .servers()
                    .statuses()
                    .await
                    .map(|servers| JsonBody(encode_servers(servers)))
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn databases(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::DatabasesAll, origin)
            .run(|| async {
                service
                    .server_state
                    .databases()
                    .all()
                    .await
                    .map(|dbs| JsonBody(encode_databases(dbs)))
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn databases_get(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        database_path: DatabasePath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::DatabasesGet, origin)
            .with_database(database_path.database_name.as_str())
            .run(|| async {
                let database_name = service
                    .server_state
                    .databases()
                    .get(&database_path.database_name)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?
                    .ok_or(HttpServiceError::NotFound {})?
                    .name()
                    .to_string();
                Ok::<_, HttpServiceError>(JsonBody(encode_database(database_name)))
            })
            .await
    }

    async fn databases_create(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        database_path: DatabasePath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::DatabasesCreate, origin)
            .with_database(database_path.database_name.as_str())
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .databases()
                    .create(&server_accessor, &database_path.database_name)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn databases_delete(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        database_path: DatabasePath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::DatabaseDelete, origin)
            .with_database(database_path.database_name.as_str())
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .databases()
                    .delete(&server_accessor, &database_path.database_name, service.server_state.users())
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn databases_schema(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        database_path: DatabasePath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::DatabaseSchema, origin)
            .with_database(database_path.database_name.as_str())
            .run(|| async {
                let db_accessor = service
                    .server_state
                    .users()
                    .accessor_database_permissions(&accessor, &database_path.database_name)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .databases()
                    .schema(&db_accessor, &database_path.database_name)
                    .await
                    .map(|schema| PlainTextBody(schema))
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn databases_type_schema(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        database_path: DatabasePath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::DatabaseTypeSchema, origin)
            .with_database(database_path.database_name.as_str())
            .run(|| async {
                let db_accessor = service
                    .server_state
                    .users()
                    .accessor_database_permissions(&accessor, &database_path.database_name)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .databases()
                    .type_schema(&db_accessor, &database_path.database_name)
                    .await
                    .map(|schema| PlainTextBody(schema))
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn users(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::UsersAll, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .all(&server_accessor)
                    .await
                    .map(|users| JsonBody(encode_users(users)))
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn users_get(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::UsersGet, origin)
            .with_target_username(user_path.username.as_str())
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .get(&server_accessor, &user_path.username)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
                    .map(|user| JsonBody(encode_user(&user)))
            })
            .await
    }

    async fn users_create(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
        JsonBody(payload): JsonBody<CreateUserPayload>,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::UsersCreate, origin)
            .with_target_username(user_path.username.as_str())
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                let user = User { name: user_path.username };
                let credential = Credential::new_password(payload.password.as_str());

                service
                    .server_state
                    .users()
                    .create(&server_accessor, user, credential, None, None)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn users_update(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
        JsonBody(payload): JsonBody<UpdateUserPayload>,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::UsersUpdate, origin)
            .with_target_username(user_path.username.as_str())
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                let user_update = None; // updating username is not supported now
                let credential_update = Some(Credential::new_password(&payload.password));
                let username = user_path.username.as_str();

                service
                    .server_state
                    .users()
                    .update(&server_accessor, username, user_update, credential_update)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn users_delete(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::UsersDelete, origin)
            .with_target_username(user_path.username.as_str())
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                let username = user_path.username.as_str();

                service
                    .server_state
                    .users()
                    .delete(&server_accessor, username)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn users_list_group_membership(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::ListUserGroups, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .list_group_membership(&server_accessor, &user_path.username)
                    .await
                    .map(|groups| JsonBody(encode_user_groups(groups)))
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn user_groups_all(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::ListUserGroups, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .all_groups(&server_accessor)
                    .await
                    .map(|groups| JsonBody(encode_user_groups(groups)))
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn user_groups_create(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        group_path: UserGroupPath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::ManageUserGroups, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .create_group(&server_accessor, &group_path.group_name)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn user_groups_delete(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        group_path: UserGroupPath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::ManageUserGroups, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .delete_group(&server_accessor, &group_path.group_name)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn user_groups_list_members(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        group_path: UserGroupPath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::ListUserGroups, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .list_group_members(&server_accessor, &group_path.group_name)
                    .await
                    .map(|users| JsonBody(encode_user_group_members(users)))
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn user_groups_add_member(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        member_path: UserGroupMemberPath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::ManageUserGroups, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .add_group_member(&server_accessor, &member_path.group_name, &member_path.username)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn user_groups_remove_member(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        member_path: UserGroupMemberPath,
    ) -> impl IntoResponse {
        service
            .new_action(ActionKind::ManageUserGroups, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(&accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .remove_group_member(&server_accessor, &member_path.group_name, &member_path.username)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn users_permissions(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
    ) -> impl IntoResponse {
        let grantee = Grantee::User(User::new(user_path.username));
        Self::list_permissions(&service, origin, &accessor, grantee).await
    }

    async fn users_grant(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
        JsonBody(payload): JsonBody<PermissionPayload>,
    ) -> impl IntoResponse {
        let grantee = Grantee::User(User::new(user_path.username));
        Self::grant(&service, origin, &accessor, grantee, payload).await
    }

    async fn user_groups_permissions(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        group_path: UserGroupPath,
    ) -> impl IntoResponse {
        let grantee = Grantee::UserGroup(UserGroup { name: group_path.group_name });
        Self::list_permissions(&service, origin, &accessor, grantee).await
    }

    async fn user_groups_grant(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        group_path: UserGroupPath,
        JsonBody(payload): JsonBody<PermissionPayload>,
    ) -> impl IntoResponse {
        let grantee = Grantee::UserGroup(UserGroup { name: group_path.group_name });
        Self::grant(&service, origin, &accessor, grantee, payload).await
    }

    async fn users_revoke(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
        JsonBody(payload): JsonBody<PermissionPayload>,
    ) -> impl IntoResponse {
        let grantee = Grantee::User(User::new(user_path.username));
        Self::revoke(&service, origin, &accessor, grantee, payload).await
    }

    async fn users_list_roles(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
        database_path: DatabasePath,
    ) -> impl IntoResponse {
        let grantee = Grantee::User(User::new(user_path.username));
        Self::list_roles(&service, origin, &accessor, grantee, database_path.database_name).await
    }

    async fn users_grant_role(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
        JsonBody(payload): JsonBody<RolePayload>,
    ) -> impl IntoResponse {
        let grantee = Grantee::User(User::new(user_path.username));
        Self::grant_role(&service, origin, &accessor, grantee, payload).await
    }

    async fn users_revoke_role(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        user_path: UserPath,
        JsonBody(payload): JsonBody<RolePayload>,
    ) -> impl IntoResponse {
        let grantee = Grantee::User(User::new(user_path.username));
        Self::revoke_role(&service, origin, &accessor, grantee, payload).await
    }

    async fn user_groups_revoke(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        group_path: UserGroupPath,
        JsonBody(payload): JsonBody<PermissionPayload>,
    ) -> impl IntoResponse {
        let grantee = Grantee::UserGroup(UserGroup { name: group_path.group_name });
        Self::revoke(&service, origin, &accessor, grantee, payload).await
    }

    async fn user_groups_list_roles(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        group_path: UserGroupPath,
        database_path: DatabasePath,
    ) -> impl IntoResponse {
        let grantee = Grantee::UserGroup(UserGroup { name: group_path.group_name });
        Self::list_roles(&service, origin, &accessor, grantee, database_path.database_name).await
    }

    async fn user_groups_grant_role(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        group_path: UserGroupPath,
        JsonBody(payload): JsonBody<RolePayload>,
    ) -> impl IntoResponse {
        let grantee = Grantee::UserGroup(UserGroup { name: group_path.group_name });
        Self::grant_role(&service, origin, &accessor, grantee, payload).await
    }

    async fn user_groups_revoke_role(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        group_path: UserGroupPath,
        JsonBody(payload): JsonBody<RolePayload>,
    ) -> impl IntoResponse {
        let grantee = Grantee::UserGroup(UserGroup { name: group_path.group_name });
        Self::revoke_role(&service, origin, &accessor, grantee, payload).await
    }

    async fn grant(
        service: &HTTPTypeDBService,
        origin: ActionOrigin,
        accessor: &Accessor,
        grantee: Grantee,
        payload: PermissionPayload,
    ) -> Result<(), HttpServiceError> {
        service
            .new_action(ActionKind::ManagePermissions, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                let user_manager = service.server_state.users();
                match payload {
                    PermissionPayload::SuperAdmin => match super_admin_username(grantee) {
                        Ok(username) => {
                            user_manager
                                .modify_administratorship(&server_accessor, &username, UserAdminLevel::SuperAdmin)
                                .await
                        }
                        Err(err) => Err(err),
                    },
                    PermissionPayload::CeAdmin => match super_admin_username(grantee) {
                        Ok(username) => {
                            user_manager
                                .modify_administratorship(&server_accessor, &username, UserAdminLevel::CeAdmin)
                                .await
                        }
                        Err(err) => Err(err),
                    },
                    PermissionPayload::ManageUsers => {
                        user_manager
                            .grant_server_permission(&server_accessor, grantee, ServerPermission::ManageUsers)
                            .await
                    }
                    PermissionPayload::ManageDatabases => {
                        user_manager
                            .grant_server_permission(&server_accessor, grantee, ServerPermission::ManageDatabases)
                            .await
                    }
                    PermissionPayload::ManagePermissions => {
                        user_manager
                            .grant_server_permission(&server_accessor, grantee, ServerPermission::ManagePermissions)
                            .await
                    }
                    PermissionPayload::TxRead { database } => {
                        user_manager
                            .grant_database_permission(
                                &server_accessor,
                                grantee,
                                &database,
                                DatabasePermission::TransactionRead,
                            )
                            .await
                    }
                    PermissionPayload::TxWrite { database } => {
                        user_manager
                            .grant_database_permission(
                                &server_accessor,
                                grantee,
                                &database,
                                DatabasePermission::TransactionWrite,
                            )
                            .await
                    }
                    PermissionPayload::TxSchema { database } => {
                        user_manager
                            .grant_database_permission(
                                &server_accessor,
                                grantee,
                                &database,
                                DatabasePermission::TransactionSchema,
                            )
                            .await
                    }
                    PermissionPayload::ManageRoles { database } => {
                        user_manager
                            .grant_database_permission(
                                &server_accessor,
                                grantee,
                                &database,
                                DatabasePermission::ManageRoles,
                            )
                            .await
                    }
                }
                .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn list_permissions(
        service: &HTTPTypeDBService,
        origin: ActionOrigin,
        accessor: &Accessor,
        grantee: Grantee,
    ) -> Result<JsonBody<PermissionsResponse>, HttpServiceError> {
        service
            .new_action(ActionKind::ListPermissions, origin)
            .run(|| async {
                let to_http_error = |typedb_source| HttpServiceError::State { typedb_source };
                let server_accessor =
                    service.server_state.users().accessor_server_permissions(accessor).await.map_err(to_http_error)?;
                let user_manager = service.server_state.users();
                let mut granted = Vec::new();

                match user_manager.get_admin_level(&server_accessor, &grantee).await.map_err(to_http_error)? {
                    UserAdminLevel::SuperAdmin => granted.push(PermissionPayload::SuperAdmin),
                    UserAdminLevel::CeAdmin => granted.push(PermissionPayload::CeAdmin),
                    UserAdminLevel::Regular => (),
                }

                let server_permissions =
                    user_manager.list_server_permissions(&server_accessor, &grantee).await.map_err(to_http_error)?;
                granted.extend(server_permissions.into_iter().map(encode_server_permission));

                let database_permissions = user_manager
                    .list_all_database_permissions(&server_accessor, &grantee)
                    .await
                    .map_err(to_http_error)?;
                granted.extend(
                    database_permissions
                        .into_iter()
                        .map(|(database_name, permission)| encode_database_permission(permission, database_name)),
                );

                Ok(JsonBody(encode_permissions(granted)))
            })
            .await
    }

    async fn revoke(
        service: &HTTPTypeDBService,
        origin: ActionOrigin,
        accessor: &Accessor,
        grantee: Grantee,
        payload: PermissionPayload,
    ) -> Result<(), HttpServiceError> {
        service
            .new_action(ActionKind::ManagePermissions, origin)
            .run(|| async {
                let server_accessor = service
                    .server_state
                    .users()
                    .accessor_server_permissions(accessor)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                let user_manager = service.server_state.users();
                match payload {
                    PermissionPayload::SuperAdmin => match super_admin_username(grantee) {
                        Ok(username) => {
                            user_manager
                                .revoke_administratorship(&server_accessor, &username, UserAdminLevel::SuperAdmin)
                                .await
                        }
                        Err(err) => Err(err),
                    },
                    PermissionPayload::CeAdmin => match super_admin_username(grantee) {
                        Ok(username) => {
                            user_manager
                                .revoke_administratorship(&server_accessor, &username, UserAdminLevel::CeAdmin)
                                .await
                        }
                        Err(err) => Err(err),
                    },
                    PermissionPayload::ManageUsers => {
                        user_manager
                            .revoke_server_permission(&server_accessor, grantee, ServerPermission::ManageUsers)
                            .await
                    }
                    PermissionPayload::ManageDatabases => {
                        user_manager
                            .revoke_server_permission(&server_accessor, grantee, ServerPermission::ManageDatabases)
                            .await
                    }
                    PermissionPayload::ManagePermissions => {
                        user_manager
                            .revoke_server_permission(&server_accessor, grantee, ServerPermission::ManagePermissions)
                            .await
                    }
                    PermissionPayload::TxRead { database } => {
                        user_manager
                            .revoke_database_permission(
                                &server_accessor,
                                grantee,
                                &database,
                                DatabasePermission::TransactionRead,
                            )
                            .await
                    }
                    PermissionPayload::TxWrite { database } => {
                        user_manager
                            .revoke_database_permission(
                                &server_accessor,
                                grantee,
                                &database,
                                DatabasePermission::TransactionWrite,
                            )
                            .await
                    }
                    PermissionPayload::TxSchema { database } => {
                        user_manager
                            .revoke_database_permission(
                                &server_accessor,
                                grantee,
                                &database,
                                DatabasePermission::TransactionSchema,
                            )
                            .await
                    }
                    PermissionPayload::ManageRoles { database } => {
                        user_manager
                            .revoke_database_permission(
                                &server_accessor,
                                grantee,
                                &database,
                                DatabasePermission::ManageRoles,
                            )
                            .await
                    }
                }
                .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn grant_role(
        service: &HTTPTypeDBService,
        origin: ActionOrigin,
        accessor: &Accessor,
        grantee: Grantee,
        payload: RolePayload,
    ) -> Result<(), HttpServiceError> {
        service
            .new_action(ActionKind::ManageRoles, origin)
            .run(|| async {
                let db_accessor = service
                    .server_state
                    .users()
                    .accessor_database_permissions(accessor, &payload.database)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .grant_role(&db_accessor, grantee, &payload.database, &payload.role)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn revoke_role(
        service: &HTTPTypeDBService,
        origin: ActionOrigin,
        accessor: &Accessor,
        grantee: Grantee,
        payload: RolePayload,
    ) -> Result<(), HttpServiceError> {
        service
            .new_action(ActionKind::ManageRoles, origin)
            .run(|| async {
                let db_accessor = service
                    .server_state
                    .users()
                    .accessor_database_permissions(accessor, &payload.database)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })?;
                service
                    .server_state
                    .users()
                    .revoke_role(&db_accessor, grantee, &payload.database, &payload.role)
                    .await
                    .map_err(|typedb_source| HttpServiceError::State { typedb_source })
            })
            .await
    }

    async fn list_roles(
        service: &HTTPTypeDBService,
        origin: ActionOrigin,
        accessor: &Accessor,
        grantee: Grantee,
        database_name: String,
    ) -> Result<JsonBody<RolesResponse>, HttpServiceError> {
        service
            .new_action(ActionKind::ListRoles, origin)
            .with_database(database_name.clone())
            .run(|| async {
                let to_http_error = |typedb_source| HttpServiceError::State { typedb_source };
                let user_manager = service.server_state.users();
                let db_accessor = user_manager
                    .accessor_database_permissions(accessor, &database_name)
                    .await
                    .map_err(to_http_error)?;
                let role_names = user_manager
                    .list_database_role_names_for(&db_accessor, &grantee, &database_name)
                    .await
                    .map_err(to_http_error)?;
                let roles = role_names.into_iter().map(|role| encode_role_entry(role, database_name.clone())).collect();
                Ok(JsonBody(encode_roles(roles)))
            })
            .await
    }

    async fn transaction_open(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        JsonBody(payload): JsonBody<TransactionOpenPayload>,
    ) -> impl IntoResponse {
        let uuid = Uuid::new_v4();
        service
            .new_action(ActionKind::TransactionOpen, origin.clone())
            .with_database(payload.database_name.as_str())
            .with_transaction_id(uuid)
            .run(|| async {
                let (transaction_info, _processing_time) = Self::transaction_new(
                    &service,
                    &accessor,
                    payload,
                    Some(TransactionOpener { origin, transaction_id: uuid }),
                )
                .await?;
                service.transaction_services.write().await.insert(uuid, transaction_info);
                Ok::<_, HttpServiceError>(JsonBody(encode_transaction(uuid)))
            })
            .await
    }

    async fn transactions_commit(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        path: TransactionPath,
    ) -> impl IntoResponse {
        let action = service.new_action(ActionKind::TransactionCommit, origin);
        service.run_transaction_action(action, accessor, path.transaction_id, TransactionRequest::Commit).await
    }

    async fn transactions_close(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        path: TransactionPath,
    ) -> impl IntoResponse {
        let uuid = path.transaction_id;
        let Some(transaction) = service.get_transaction(&uuid).await else {
            return Ok(TransactionServiceResponse::Ok);
        };

        service
            .new_action(ActionKind::TransactionClose, origin)
            .with_database(transaction.database_name.clone())
            .with_transaction_id(uuid)
            .run(|| async {
                if accessor.username() != transaction.owner {
                    return Err(HttpServiceError::operation_not_permitted());
                }
                Self::transaction_request(&transaction, TransactionRequest::Close, false).await
            })
            .await
    }

    async fn transactions_rollback(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        path: TransactionPath,
    ) -> impl IntoResponse {
        let action = service.new_action(ActionKind::TransactionRollback, origin);
        service.run_transaction_action(action, accessor, path.transaction_id, TransactionRequest::Rollback).await
    }

    async fn transactions_analyse(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        path: TransactionPath,
        JsonBody(payload): JsonBody<TransactionAnalyzePayload>,
    ) -> impl IntoResponse {
        let action = service.new_action(ActionKind::TransactionAnalyse, origin).with_query(&payload.query);
        let request = TransactionRequest::AnalyseQuery(payload.query);
        service.run_transaction_action(action, accessor, path.transaction_id, request).await
    }

    async fn transactions_query(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        path: TransactionPath,
        JsonBody(payload): JsonBody<TransactionQueryPayload>,
    ) -> impl IntoResponse {
        let action = service.new_action(ActionKind::TransactionQuery, origin).with_query(&payload.query);
        let (action, transaction) =
            service.get_owned_transaction(action, accessor.username(), path.transaction_id).await?;
        action
            .run_delegating_start(|start| async {
                let given_rows = payload.given_rows.map(Into::into);
                let request = Self::build_query_request(payload.query_options, given_rows, payload.query, start);
                Self::transaction_request(&transaction, request, true).await.and_then(Self::try_get_response)
            })
            .await
    }

    async fn query(
        _version: ProtocolVersion,
        State(service): State<Arc<HTTPTypeDBService>>,
        origin: ActionOrigin,
        accessor: Accessor,
        JsonBody(payload): JsonBody<QueryPayload>,
    ) -> impl IntoResponse {
        let action = service
            .new_action(ActionKind::OneshotQuery, origin)
            .with_database(payload.transaction_open_payload.database_name.as_str())
            .with_query(&payload.query);
        action
            .run_delegating_start(|start| Self::run_oneshot_query(&service, &accessor, payload, start))
            .await
            .map(TransactionServiceResponse::Query)
    }

    async fn run_oneshot_query(
        service: &HTTPTypeDBService,
        accessor: &Accessor,
        payload: QueryPayload,
        start: Option<ActionStartHandle>,
    ) -> Result<QueryAnswer, HttpServiceError> {
        let (transaction_info, _processing_time) =
            Self::transaction_new(service, accessor, payload.transaction_open_payload, None).await?;

        let transaction_response = Self::transaction_request(
            &transaction_info,
            Self::build_query_request(payload.query_options, payload.given_rows.map(Into::into), payload.query, start),
            true,
        )
        .await?;
        let query_response = Self::try_get_query_response(transaction_response)?;

        let commit = match query_response.query_type() {
            QueryType::Read => false,
            QueryType::Write | QueryType::Schema => payload.commit.unwrap_or(Self::QUERY_ENDPOINT_COMMIT_DEFAULT),
        };

        let close_response = match commit {
            true => Self::transaction_request(&transaction_info, TransactionRequest::Commit, true),
            false => Self::transaction_request(&transaction_info, TransactionRequest::Close, true),
        }
        .await?;
        if let TransactionServiceResponse::Err(typedb_source) = close_response {
            return match commit {
                true => Err(HttpServiceError::QueryCommit { typedb_source }),
                false => Err(HttpServiceError::QueryClose { typedb_source }),
            };
        }

        Ok(query_response)
    }
}
