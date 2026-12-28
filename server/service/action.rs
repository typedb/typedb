/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    future::Future,
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Instant,
};

use axum::extract::ConnectInfo;
use diagnostics::{
    diagnostics_manager::is_diagnostics_needed,
    metrics::{ActionKind, ClientEndpoint},
};
use error::TypeDBError;
use http::Extensions;
use query::error::QueryError;
use system::repositories::user_repository::MAX_USERNAME_LENGTH;
use tonic::{
    Status,
    transport::server::{TcpConnectInfo, TlsConnectInfo},
};
use tonic_types::StatusExt;
use uuid::Uuid;

use crate::{
    authentication::Accessor,
    event_logging::{
        EventAdmission, EventEndpoint, EventFailure, EventOutcome, EventStage, ForcedActionReason, LoggedEvent,
    },
    service::{QueryType, http::error::HttpServiceError},
    state::ServerState,
};

#[derive(Debug, Clone)]
pub(crate) struct ActionOrigin {
    endpoint: EventEndpoint,
    peer_address: Option<SocketAddr>,
    accessor: Option<Arc<str>>,
}

impl ActionOrigin {
    pub(crate) fn grpc(extensions: &Extensions) -> Self {
        let peer_address = match extensions.get::<TcpConnectInfo>() {
            Some(connect_info) => connect_info.remote_addr(),
            None => extensions
                .get::<TlsConnectInfo<TcpConnectInfo>>()
                .and_then(|connect_info| connect_info.get_ref().remote_addr()),
        };
        Self { endpoint: EventEndpoint::Grpc, peer_address, accessor: Self::accessor(extensions) }
    }

    pub(crate) fn http(extensions: &Extensions) -> Self {
        let peer_address = extensions.get::<ConnectInfo<SocketAddr>>().map(|ConnectInfo(address)| *address);
        Self { endpoint: EventEndpoint::Http, peer_address, accessor: Self::accessor(extensions) }
    }

    pub(crate) fn admin() -> Self {
        Self { endpoint: EventEndpoint::Admin, peer_address: None, accessor: None }
    }

    fn accessor(extensions: &Extensions) -> Option<Arc<str>> {
        extensions.get::<Accessor>().map(|accessor| Arc::from(accessor.username()))
    }

    fn client_endpoint(&self) -> Option<ClientEndpoint> {
        match self.endpoint {
            EventEndpoint::Grpc => Some(ClientEndpoint::Grpc),
            EventEndpoint::Http => Some(ClientEndpoint::Http),
            EventEndpoint::Admin => None,
        }
    }
}

pub(crate) trait ActionFailure {
    fn code(&self) -> Option<String>;

    fn message(&self) -> String;
}

impl ActionFailure for Status {
    fn code(&self) -> Option<String> {
        let details = self.check_error_details().ok()?;
        details.error_info().map(|info| info.reason.clone())
    }

    fn message(&self) -> String {
        let details = self.check_error_details().ok();
        match details.as_ref().and_then(|details| details.debug_info()) {
            Some(debug_info) if !debug_info.stack_entries.is_empty() => debug_info.stack_entries.join("\n"),
            Some(_) | None => Status::message(self).to_owned(),
        }
    }
}

impl ActionFailure for typedb_protocol::Error {
    fn code(&self) -> Option<String> {
        Some(self.error_code.clone())
    }

    fn message(&self) -> String {
        self.stack_trace.join("\n")
    }
}

impl ActionFailure for HttpServiceError {
    fn code(&self) -> Option<String> {
        Some(self.root_source_typedb_error().code().to_owned())
    }

    fn message(&self) -> String {
        self.stack_trace().join("\n")
    }
}

impl ActionFailure for QueryError {
    fn code(&self) -> Option<String> {
        Some(self.root_source_typedb_error().code().to_owned())
    }

    fn message(&self) -> String {
        self.stack_trace().join("\n")
    }
}

#[derive(Debug)]
pub(crate) struct Action {
    server_state: Arc<ServerState>,
    details: ActionDetails,
    started_at: Instant,
    start: ActionStart,
    is_ended: bool,
}

#[derive(Debug)]
pub(crate) struct StartedAction {
    action: Action,
}

#[derive(Debug)]
pub(crate) struct ActionStartHandle {
    server_state: Arc<ServerState>,
    details: ActionDetails,
    start: Arc<OnceLock<DelegatedStart>>,
}

#[derive(Debug)]
enum ActionStart {
    NotStarted,
    Started,
    Delegated(Arc<OnceLock<DelegatedStart>>),
}

#[derive(Debug, Clone, Copy)]
enum DelegatedStart {
    Started { query_type: QueryType },
    ActionEnded,
}

#[derive(Debug, Clone)]
struct ActionDetails {
    kind: ActionKind,
    origin: ActionOrigin,
    operation_id: Uuid,
    target_username: Option<String>,
    database_name: Option<Arc<str>>,
    transaction_id: Option<Uuid>,
    query: Option<Arc<str>>,
    query_type: Option<QueryType>,
    forced_by: Option<ForcedActionReason>,
}

enum ActionOutcome<'a> {
    Success,
    Failure(&'a dyn ActionFailure),
    Abandoned,
}

impl Action {
    pub(crate) fn new(server_state: Arc<ServerState>, kind: ActionKind, origin: ActionOrigin) -> Self {
        let details = ActionDetails {
            kind,
            origin,
            operation_id: Uuid::new_v4(),
            target_username: None,
            database_name: None,
            transaction_id: None,
            query: None,
            query_type: None,
            forced_by: None,
        };
        Self { server_state, details, started_at: Instant::now(), start: ActionStart::NotStarted, is_ended: false }
    }

    pub(crate) fn with_target_username(mut self, username: &str) -> Self {
        self.details.target_username = (username.len() <= MAX_USERNAME_LENGTH).then(|| username.to_owned());
        self
    }

    pub(crate) fn with_database(mut self, database_name: impl Into<Arc<str>>) -> Self {
        self.details.database_name = Some(database_name.into());
        self
    }

    pub(crate) fn with_transaction_id(mut self, transaction_id: Uuid) -> Self {
        self.details.transaction_id = Some(transaction_id);
        self
    }

    pub(crate) fn forced_by(mut self, reason: ForcedActionReason) -> Self {
        self.details.forced_by = Some(reason);
        self
    }

    pub(crate) fn with_query(mut self, query: &str) -> Self {
        if self.server_state.event_logger().is_enabled() {
            self.details.query = Some(Arc::from(query));
        }
        self
    }

    pub(crate) fn with_query_type(mut self, query_type: QueryType) -> Self {
        self.details.query_type = Some(query_type);
        self
    }

    pub(crate) async fn start(mut self) -> StartedAction {
        let query_type = self.details.query_type;
        let admission = self.details.record_start(&self.server_state, query_type);
        self.start = ActionStart::Started;
        admission.wait().await;
        StartedAction { action: self }
    }

    pub(crate) async fn run<F, Fut, T, E>(self, f: F) -> Result<T, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: ActionFailure,
    {
        let action = self.start().await;
        let result = f().await;
        action.finish(&result);
        result
    }

    pub(crate) async fn run_delegating_start<F, Fut, T, E>(mut self, f: F) -> Result<T, E>
    where
        F: FnOnce(Option<ActionStartHandle>) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: ActionFailure,
    {
        let start = self.server_state.event_logger().is_enabled().then(|| {
            let start = Arc::new(OnceLock::new());
            self.start = ActionStart::Delegated(start.clone());
            ActionStartHandle { server_state: self.server_state.clone(), details: self.details.clone(), start }
        });
        let result = f(start).await;
        self.finish(&result);
        result
    }

    pub(crate) fn fail(mut self, error: &impl ActionFailure) {
        self.end(ActionOutcome::Failure(error));
    }
}

impl StartedAction {
    pub(crate) fn finish<T, E: ActionFailure>(mut self, result: &Result<T, E>) {
        self.action.finish(result);
    }

    pub(crate) fn succeed(mut self) {
        self.action.end(ActionOutcome::Success);
    }

    pub(crate) fn fail(mut self, error: &impl ActionFailure) {
        self.action.end(ActionOutcome::Failure(error));
    }
}

impl ActionStartHandle {
    pub(crate) async fn start_query_unless_ended(self, query_type: QueryType) -> bool {
        let mut admission = EventAdmission::immediate();
        let start = *self.start.get_or_init(|| {
            admission = self.details.record_start(&self.server_state, Some(query_type));
            DelegatedStart::Started { query_type }
        });
        admission.wait().await;
        matches!(start, DelegatedStart::Started { .. })
    }
}

impl Action {
    fn finish<T, E: ActionFailure>(&mut self, result: &Result<T, E>) {
        match result {
            Ok(_) => self.end(ActionOutcome::Success),
            Err(error) => self.end(ActionOutcome::Failure(error)),
        }
    }

    fn end(&mut self, outcome: ActionOutcome<'_>) {
        self.is_ended = true;
        self.submit_diagnostics(&outcome);
        self.submit_event(&outcome);
    }

    fn submit_diagnostics(&self, outcome: &ActionOutcome<'_>) {
        let Some(client) = self.details.origin.client_endpoint() else {
            return;
        };
        let database_name = self.details.database_name.as_deref();
        if self.details.forced_by.is_some() || !is_diagnostics_needed(database_name) {
            return;
        }

        let diagnostics_manager = self.server_state.diagnostics_manager();
        let kind = self.details.kind;
        match outcome {
            ActionOutcome::Success => diagnostics_manager.submit_action_success(client, database_name, kind),
            ActionOutcome::Failure(error) => {
                diagnostics_manager.submit_action_fail(client, database_name, kind);
                if let Some(code) = error.code() {
                    diagnostics_manager.submit_error(client, database_name, code);
                }
            }
            ActionOutcome::Abandoned => diagnostics_manager.submit_action_fail(client, database_name, kind),
        }
    }

    fn submit_event(&self, outcome: &ActionOutcome<'_>) {
        let event_logger = self.server_state.event_logger();
        if !event_logger.is_enabled() {
            return;
        }
        let (is_started, query_type) = match &self.start {
            ActionStart::NotStarted => (false, self.details.query_type),
            ActionStart::Started => (true, self.details.query_type),
            ActionStart::Delegated(start) => match *start.get_or_init(|| DelegatedStart::ActionEnded) {
                DelegatedStart::Started { query_type } => (true, Some(query_type)),
                DelegatedStart::ActionEnded => (false, None),
            },
        };
        let (code, message);
        let outcome = match outcome {
            ActionOutcome::Success => EventOutcome::Success,
            ActionOutcome::Failure(error) => {
                (code, message) = (error.code(), error.message());
                EventOutcome::Failure(EventFailure { code: code.as_deref(), message: &message })
            }
            ActionOutcome::Abandoned => EventOutcome::Abandoned,
        };
        let duration = self.started_at.elapsed();
        let unreported_query = match is_started {
            true => None,
            false => self.details.query.as_deref(),
        };
        let stage = EventStage::Ended { duration, outcome, unreported_query };
        event_logger.record(self.details.logged_event(query_type, stage));
    }
}

impl Drop for Action {
    fn drop(&mut self) {
        if !self.is_ended {
            self.end(ActionOutcome::Abandoned);
        }
    }
}

impl ActionDetails {
    fn record_start(&self, server_state: &ServerState, query_type: Option<QueryType>) -> EventAdmission {
        let event_logger = server_state.event_logger();
        match event_logger.is_enabled() {
            true => {
                let stage = EventStage::Started { query: self.query.as_deref() };
                event_logger.record(self.logged_event(query_type, stage))
            }
            false => EventAdmission::immediate(),
        }
    }

    fn logged_event<'a>(&'a self, query_type: Option<QueryType>, stage: EventStage<'a>) -> LoggedEvent<'a> {
        LoggedEvent {
            action_kind: self.kind,
            endpoint: self.origin.endpoint,
            peer_address: self.origin.peer_address,
            accessor: self.origin.accessor.as_deref(),
            target_username: self.target_username.as_deref(),
            database_name: self.database_name.as_deref(),
            transaction_id: self.transaction_id,
            operation_id: self.operation_id,
            query_type,
            forced_by: self.forced_by,
            stage,
        }
    }
}
