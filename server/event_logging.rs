/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{fmt::Debug, future::Future, net::SocketAddr, pin::Pin, time::Duration};

use diagnostics::metrics::ActionKind;
use serde::Serialize;
use uuid::Uuid;

use crate::service::QueryType;

pub trait EventLogger: Debug + Send + Sync {
    fn is_enabled(&self) -> bool;

    fn description(&self) -> Option<String>;

    /// The admission is awaited only for `EventStage::Started`: the end of an operation is never held back.
    fn record(&self, event: LoggedEvent<'_>) -> EventAdmission;
}

pub struct EventAdmission(Option<Pin<Box<dyn Future<Output = ()> + Send>>>);

impl EventAdmission {
    pub fn immediate() -> Self {
        Self(None)
    }

    pub fn after(wait: impl Future<Output = ()> + Send + 'static) -> Self {
        Self(Some(Box::pin(wait)))
    }

    pub async fn wait(self) {
        if let Some(wait) = self.0 {
            wait.await;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum EventEndpoint {
    Grpc,
    Http,
    Admin,
}

#[derive(Debug, Clone)]
pub struct LoggedEvent<'a> {
    pub action_kind: ActionKind,
    pub endpoint: EventEndpoint,
    pub peer_address: Option<SocketAddr>,
    pub accessor: Option<&'a str>,
    pub target_username: Option<&'a str>,
    pub database_name: Option<&'a str>,
    pub transaction_id: Option<Uuid>,
    pub operation_id: Uuid,
    pub query_type: Option<QueryType>,
    pub forced_by: Option<ForcedActionReason>,
    pub stage: EventStage<'a>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ForcedActionReason {
    ConnectionEnd,
    RequestFailure,
    Timeout,
    Shutdown,
    ServerStateChange,
}

#[derive(Debug, Clone, Copy)]
pub enum EventStage<'a> {
    Started { query: Option<&'a str> },
    Ended { duration: Duration, outcome: EventOutcome<'a>, unreported_query: Option<&'a str> },
}

#[derive(Debug, Clone, Copy)]
pub enum EventOutcome<'a> {
    Success,
    Failure(EventFailure<'a>),
    Abandoned,
}

#[derive(Debug, Clone, Copy)]
pub struct EventFailure<'a> {
    pub code: Option<&'a str>,
    pub message: &'a str,
}

#[derive(Debug)]
pub struct NoopEventLogger;

impl EventLogger for NoopEventLogger {
    fn is_enabled(&self) -> bool {
        false
    }

    fn description(&self) -> Option<String> {
        None
    }

    fn record(&self, _event: LoggedEvent<'_>) -> EventAdmission {
        EventAdmission::immediate()
    }
}
