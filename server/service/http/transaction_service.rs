/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::VecDeque,
    fmt::{self, Debug},
    ops::{
        ControlFlow,
        ControlFlow::{Break, Continue},
    },
    sync::{Arc, Weak},
};

use compiler::query_structure::PipelineStructure;
use concept::{thing::thing_manager::ThingManager, type_::type_manager::TypeManager};
use database::query::{
    StreamQueryOutputDescriptor, WriteQueryAnswer, WriteQueryResult, execute_schema_query,
    execute_write_query_in_schema, execute_write_query_in_write,
};
use diagnostics::metrics::{
    ActionKind, ClientEndpoint, ReadQueryMetrics, SchemaQueryMetrics, TransactionMetrics, WriteQueryMetrics,
};
use executor::{
    ExecutionInterrupt, InterruptType,
    batch::Batch,
    document::ConceptDocument,
    pipeline::{PipelineExecutionError, pipeline::Pipeline, stage::ReadPipelineStage},
};
use http::StatusCode;
use ir::pipeline::ParameterRegistry;
use itertools::{Either, Itertools};
use lending_iterator::LendingIterator;
use options::{QueryOptions, TransactionOptions};
use query::{error::QueryError, query_cache::ParsedQuery, query_manager::QueryManager};
use resource::profile::StorageCounters;
use storage::snapshot::ReadableSnapshot;
use tokio::{
    spawn,
    sync::{
        broadcast,
        mpsc::{Receiver, Sender},
        oneshot,
    },
    task::{JoinHandle, JoinSet, spawn_blocking},
    time::Instant,
};
use tracing::{Level, event};
use typeql::query::{Pipeline as TypeQLPipeline, SchemaQuery};
use uuid::Uuid;

use crate::{
    event_logging::ForcedActionReason,
    service::{
        QueryType, TransactionType,
        action::{Action, ActionOrigin, ActionStartHandle},
        http::message::{
            analyze::{
                AnalysedQueryResponse, encode_analyzed_query,
                structure::{AnalyzedPipelineResponse, encode_analyzed_pipeline_for_studio},
            },
            query::{GivenRowsHttp, document::encode_document, row::encode_row},
        },
        may_encode_pipeline_structure,
        transaction_service::{
            Transaction, TransactionServiceError, check_vector_definitions_enabled, commit_schema_transaction,
            commit_write_transaction, init_transaction_timeout, is_write_pipeline, pipeline_query_type,
            with_readable_transaction,
        },
    },
    state::ServerState,
};

macro_rules! respond_error_and_return_break {
    ($responder:ident, $error:expr) => {{
        let _ = respond_transaction_response($responder, TransactionServiceResponse::Err($error));
        return Break(());
    }};
}

macro_rules! respond_else_return_break {
    ($responder:ident, $response:expr) => {{
        match respond_transaction_response($responder, $response) {
            Ok(()) => {}
            Err(_) => return Break(()),
        }
    }};
}

macro_rules! check_interrupt_else_respond_error_and_return_break {
    ($interrupt:ident, $responder:ident) => {{
        if let Some(interrupt) = $interrupt.check() {
            respond_error_and_return_break!($responder, TransactionServiceError::QueryInterrupted { interrupt });
        }
    }};
}

macro_rules! check_interrupt_else_respond_write_answers_interrupted_and_return_break {
    ($interrupt:ident, $responder:ident) => {{
        if let Some(interrupt) = $interrupt.check() {
            let _ = respond_transaction_response(
                $responder,
                TransactionServiceResponse::WriteQueryAnswersInterrupted(interrupt),
            );
            return Break(());
        }
    }};
}

macro_rules! check_timeout_else_respond_error_and_return_break {
    ($timeout_at:ident, $responder:ident) => {{
        if Instant::now() >= $timeout_at {
            respond_error_and_return_break!($responder, TransactionServiceError::TransactionTimeout {});
        }
    }};
}

macro_rules! unwrap_or_execute_else_respond_error_and_return_break {
    ($expr:expr, $responder:ident, |$err:pat_param| $err_mapper: block) => {{
        match $expr {
            Ok(result) => result,
            Err($err) => respond_error_and_return_break!($responder, $err_mapper),
        }
    }};
}

#[derive(Debug)]
pub(crate) enum TransactionRequest {
    Query(QueryOptions, Option<GivenRowsHttp>, String, Option<ActionStartHandle>),
    AnalyseQuery(String),
    Commit,
    Rollback,
    Close,
}

pub(crate) struct TransactionResponder(pub(crate) oneshot::Sender<TransactionServiceResponse>);

impl TransactionResponder {
    fn is_request_ended(&self) -> bool {
        self.0.is_closed()
    }
}

impl Debug for TransactionResponder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TransactionResponder(..)")
    }
}

fn respond_query_response(
    responder: TransactionResponder,
    response: QueryAnswer,
) -> Result<(), TransactionServiceResponse> {
    respond_transaction_response(responder, TransactionServiceResponse::Query(response))
}

fn respond_transaction_response(
    responder: TransactionResponder,
    response: TransactionServiceResponse,
) -> Result<(), TransactionServiceResponse> {
    let TransactionResponder(sender) = responder;
    match sender.send(response) {
        Ok(()) => Ok(()),
        Err(response) => Err(response),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TransactionOpener {
    pub(crate) origin: ActionOrigin,
    pub(crate) transaction_id: Uuid,
}

#[derive(Debug)]
pub(crate) struct TransactionService {
    server_state: Arc<ServerState>,
    opener: Option<TransactionOpener>,
    database_name: Option<Arc<str>>,

    request_stream: Receiver<(TransactionRequest, TransactionResponder)>,
    query_interrupt_sender: broadcast::Sender<InterruptType>,
    query_interrupt_receiver: ExecutionInterrupt,

    timeout_at: Instant,

    is_open: bool,
    transaction: Option<Transaction>,
    query_manager: Weak<QueryManager>,
    query_queue: VecDeque<QueuedQuery>,
    running_write_query: Option<(TransactionResponder, JoinHandle<(Transaction, WriteQueryResult)>)>,
    running_read_queries: JoinSet<ControlFlow<(), ()>>,

    close_sender: Sender<()>,
    close_receiver: Receiver<()>,

    txn_metrics: Option<TransactionMetrics>,
    write_query_metrics: Option<WriteQueryMetrics>,
}

#[derive(Debug)]
pub(crate) enum TransactionServiceResponse {
    Ok,
    Query(QueryAnswer),
    QueryAnalyse(AnalysedQueryResponse),
    WriteQueryAnswersInterrupted(InterruptType),
    Err(TransactionServiceError),
}

#[derive(Debug)]
pub(crate) enum QueryAnswer {
    ResOk(QueryType),
    ResRows((QueryType, Vec<serde_json::Value>, Option<AnalyzedPipelineResponse>, Option<QueryAnswerWarning>)),
    ResDocuments((QueryType, Vec<serde_json::Value>, Option<QueryAnswerWarning>)),
}

impl QueryAnswer {
    pub(crate) fn query_type(&self) -> QueryType {
        match self {
            QueryAnswer::ResOk(query_type) => *query_type,
            QueryAnswer::ResRows((query_type, _, _, _)) => *query_type,
            QueryAnswer::ResDocuments((query_type, _, _)) => *query_type,
        }
    }

    pub(crate) fn status_code(&self) -> StatusCode {
        match self {
            QueryAnswer::ResOk(_) => StatusCode::OK,
            QueryAnswer::ResRows((_, _, _, warning)) => match warning {
                None => StatusCode::OK,
                Some(warning) => warning.status_code(),
            },
            QueryAnswer::ResDocuments((_, _, warning)) => match warning {
                None => StatusCode::OK,
                Some(warning) => warning.status_code(),
            },
        }
    }
}

#[derive(Debug)]
pub(crate) enum QueryAnswerWarning {
    ReadResultsLimitExceeded { limit: usize },
    WriteResultsLimitExceeded { limit: usize },
}

impl QueryAnswerWarning {
    pub(crate) fn status_code(&self) -> StatusCode {
        match self {
            QueryAnswerWarning::ReadResultsLimitExceeded { .. } => StatusCode::PARTIAL_CONTENT,
            QueryAnswerWarning::WriteResultsLimitExceeded { .. } => StatusCode::PARTIAL_CONTENT,
        }
    }
}

impl fmt::Display for QueryAnswerWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueryAnswerWarning::ReadResultsLimitExceeded { limit } => {
                write!(f, "Read query results limit ({limit}) exceeded. Not all answers are returned.")
            }
            QueryAnswerWarning::WriteResultsLimitExceeded { limit } => write!(
                f,
                "Write query results limit ({limit}) exceeded. Not all answers are returned, but all the requested writes are completed."
            ),
        }
    }
}

impl TransactionService {
    pub(crate) fn new(
        server_state: Arc<ServerState>,
        request_stream: Receiver<(TransactionRequest, TransactionResponder)>,
        opener: Option<TransactionOpener>,
    ) -> Self {
        let (query_interrupt_sender, query_interrupt_receiver) = broadcast::channel(1);
        let (close_sender, close_receiver) = tokio::sync::mpsc::channel(1);
        Self {
            server_state,
            opener,
            database_name: None,

            request_stream,
            query_interrupt_sender,
            query_interrupt_receiver: ExecutionInterrupt::new(query_interrupt_receiver),

            timeout_at: init_transaction_timeout(None),

            is_open: false,
            transaction: None,
            query_manager: Weak::new(),
            query_queue: VecDeque::with_capacity(20),
            running_write_query: None,
            running_read_queries: JoinSet::new(),

            close_sender,
            close_receiver,

            txn_metrics: None,
            write_query_metrics: None,
        }
    }

    pub(crate) async fn open(
        &mut self,
        type_: TransactionType,
        owner: String,
        database_name: Arc<str>,
        options: TransactionOptions,
    ) -> Result<u64, TransactionServiceError> {
        let receive_time = Instant::now();
        let transaction_timeout_millis = options.transaction_timeout_millis;

        let transaction = self
            .server_state
            .transactions()
            .open(&database_name, owner, type_, options, self.close_sender.clone())
            .await
            .map_err(|typedb_source| TransactionServiceError::CannotOpen { typedb_source })?;

        self.txn_metrics = Some(TransactionMetrics::new(
            self.server_state.diagnostics_manager(),
            database_name.clone(),
            transaction.load_kind(),
            ClientEndpoint::Http,
        ));
        self.query_manager = with_readable_transaction!(&transaction, |txn| { Arc::downgrade(&txn.query_manager) });
        self.database_name = Some(database_name);
        self.transaction = Some(transaction);
        self.timeout_at = init_transaction_timeout(Some(transaction_timeout_millis));
        self.is_open = true;

        let processing_time_millis = Instant::now().duration_since(receive_time).as_millis() as u64;
        Ok(processing_time_millis)
    }

    pub(crate) async fn listen(&mut self) {
        let mut global_shutdown_receiver = self.server_state.shutdown_receiver();
        loop {
            let control = if let Some((_, write_query_worker)) = &mut self.running_write_query {
                tokio::select! { biased;
                    _ = global_shutdown_receiver.changed() => {
                        event!(Level::TRACE, "Shutdown signal received, closing transaction service.");
                        self.force_close(ForcedActionReason::Shutdown).await;
                        return;
                    }
                    recv_message = self.close_receiver.recv() => {
                        event!(Level::TRACE, "{}", match recv_message {
                            Some(()) => "Transaction close signal received, closing transaction service.",
                            None => "Close channel dropped; no more control possible. Closing transaction service.",
                        });
                        self.force_close(ForcedActionReason::ServerStateChange).await;
                        return;
                    }
                    _ = tokio::time::sleep_until(self.timeout_at) => {
                        event!(Level::TRACE, "Transaction timeout met, closing transaction service.");
                        self.force_close(ForcedActionReason::Timeout).await;
                        return;
                    }
                    write_query_result = write_query_worker => {
                        let (responder, _) = self.running_write_query.take().expect("Expected running write query");
                        self.write_query_metrics.take();
                        let (transaction, result) = write_query_result.expect("Expected write query result");
                        self.transaction = Some(transaction);
                        match self.transmit_write_results(responder, result).await {
                            Continue(()) => self.may_accept_from_queue().await,
                            Break(()) => Break(())
                        }
                    }
                    next = self.request_stream.recv() => {
                        self.handle_next(next).await
                    }
                }
            } else {
                tokio::select! { biased;
                    _ = global_shutdown_receiver.changed() => {
                        event!(Level::TRACE, "Shutdown signal received, closing transaction service.");
                        self.force_close(ForcedActionReason::Shutdown).await;
                        return;
                    }
                    recv_message = self.close_receiver.recv() => {
                        event!(Level::TRACE, "{}", match recv_message {
                            Some(()) => "Transaction close signal received, closing transaction service.",
                            None => "Close channel dropped; no more control possible. Closing transaction service.",
                        });
                        self.force_close(ForcedActionReason::ServerStateChange).await;
                        return;
                    }
                    _ = tokio::time::sleep_until(self.timeout_at) => {
                        event!(Level::TRACE, "Transaction timeout met, closing transaction service.");
                        self.force_close(ForcedActionReason::Timeout).await;
                        return;
                    }
                    Some(read_query_result) = self.running_read_queries.join_next(), if !self.running_read_queries.is_empty() => {
                        read_query_result.expect("Expected read query completion")
                    }
                    next = self.request_stream.recv() => {
                        self.handle_next(next).await
                    }
                }
            };

            match control {
                Continue(()) => (),
                Break(()) => {
                    event!(Level::TRACE, "Stream ended, closing transaction service.");
                    let reason = match Instant::now() >= self.timeout_at {
                        true => ForcedActionReason::Timeout,
                        false => ForcedActionReason::RequestFailure,
                    };
                    self.force_close(reason).await;
                    return;
                }
            }
        }
    }

    // TODO: any method using `Result<ControlFlow<(), ()>, Status>` should really be `ControlFlow<Result<(), Status>, ()>`
    async fn handle_next(&mut self, next: Option<(TransactionRequest, TransactionResponder)>) -> ControlFlow<(), ()> {
        match next {
            None => Break(()),
            Some((request, response_sender)) => match request {
                TransactionRequest::Query(..) | TransactionRequest::AnalyseQuery(_)
                    if response_sender.is_request_ended() =>
                {
                    Continue(())
                }
                TransactionRequest::Query(query_options, given_rows, query, start) => {
                    self.handle_query(query_options, given_rows, query, start, response_sender).await
                }
                TransactionRequest::AnalyseQuery(query) => self.handle_analyse_query(query, response_sender).await,
                TransactionRequest::Commit => self.handle_commit(response_sender).await,
                TransactionRequest::Rollback => self.handle_rollback(response_sender).await,
                TransactionRequest::Close => self.handle_close(response_sender).await,
            },
        }
    }

    async fn handle_commit(&mut self, responder: TransactionResponder) -> ControlFlow<(), ()> {
        // finish any running write query, interrupt running reads, clear queued reads, finish all queued writes
        //   note: if any write query errors, the whole transaction errors
        // finish any active write query
        if let Break(()) = self.finish_running_write_query_no_transmit(InterruptType::TransactionCommitted).await {
            return Break(());
        }

        // interrupt active queries
        if let Break(()) = self.interrupt_running_queries(InterruptType::TransactionCommitted).await {
            return Break(());
        }
        self.cancel_queued_read_queries(InterruptType::TransactionCommitted);

        // finish executing any remaining writes so they make it into the commit
        if let Break(()) = self.finish_queued_write_queries(InterruptType::TransactionCommitted).await {
            respond_error_and_return_break!(responder, TransactionServiceError::QueueCleanupFailed {});
        }

        let server_state = self.server_state.clone();
        match self.transaction.take().expect("Expected existing transaction") {
            Transaction::Read(transaction) => {
                self.transaction = Some(Transaction::Read(transaction));
                respond_error_and_return_break!(responder, TransactionServiceError::CannotCommitReadTransaction {});
            }
            Transaction::Write(transaction) => {
                let commit_result = spawn(async move { commit_write_transaction(server_state, transaction).await.1 })
                    .await
                    .expect("Expected write transaction commit completion");
                self.finish_commit(
                    responder,
                    commit_result.map_err(|typedb_source| TransactionServiceError::DataCommitFailed { typedb_source }),
                )
            }
            Transaction::Schema(transaction) => {
                let commit_result = spawn(async move { commit_schema_transaction(server_state, transaction).await.1 })
                    .await
                    .expect("Expected schema transaction commit completion");
                self.finish_commit(
                    responder,
                    commit_result
                        .map_err(|typedb_source| TransactionServiceError::SchemaCommitFailed { typedb_source }),
                )
            }
        }
    }

    fn finish_commit(
        &mut self,
        responder: TransactionResponder,
        commit_result: Result<(), TransactionServiceError>,
    ) -> ControlFlow<(), ()> {
        if let Err(error) = commit_result {
            respond_error_and_return_break!(responder, error);
        }
        self.is_open = false;
        if let Some(mut m) = self.txn_metrics.take() {
            m.mark_committed();
        }
        respond_else_return_break!(responder, TransactionServiceResponse::Ok);
        Break(())
    }

    async fn handle_rollback(&mut self, responder: TransactionResponder) -> ControlFlow<(), ()> {
        // interrupt and finish running queries, cancel queued reads and writes, then rollback
        if let Break(()) = self.interrupt_running_queries(InterruptType::TransactionRolledback).await {
            return Break(());
        }
        self.cancel_queued_read_queries(InterruptType::TransactionRolledback);
        self.cancel_queued_write_queries(InterruptType::TransactionRolledback);

        match self.transaction.take().expect("Expected existing transaction") {
            Transaction::Read(transaction) => {
                self.transaction = Some(Transaction::Read(transaction));
                respond_error_and_return_break!(responder, TransactionServiceError::CannotRollbackReadTransaction {});
            }
            Transaction::Write(mut transaction) => {
                transaction.rollback();
                self.transaction = Some(Transaction::Write(transaction));
                if let Some(m) = self.txn_metrics.as_ref() {
                    m.record_rolled_back();
                }
                respond_else_return_break!(responder, TransactionServiceResponse::Ok);
                Continue(())
            }
            Transaction::Schema(mut transaction) => {
                transaction.rollback();
                self.transaction = Some(Transaction::Schema(transaction));
                if let Some(m) = self.txn_metrics.as_ref() {
                    m.record_rolled_back();
                }
                respond_else_return_break!(responder, TransactionServiceResponse::Ok);
                Continue(())
            }
        }
    }

    async fn handle_close(&mut self, responder: TransactionResponder) -> ControlFlow<(), ()> {
        self.close_transaction().await;
        respond_else_return_break!(responder, TransactionServiceResponse::Ok);
        Break(())
    }

    async fn force_close(&mut self, reason: ForcedActionReason) {
        if !self.is_open {
            return;
        }
        let Some(action) = self.new_close_action(reason) else {
            self.close_transaction().await;
            return;
        };
        let action = action.start().await;
        self.close_transaction().await;
        action.succeed();
    }

    fn new_close_action(&self, reason: ForcedActionReason) -> Option<Action> {
        let opener = self.opener.clone()?;
        let action = Action::new(self.server_state.clone(), ActionKind::TransactionClose, opener.origin)
            .with_transaction_id(opener.transaction_id)
            .forced_by(reason);
        Some(match &self.database_name {
            Some(database_name) => action.with_database(database_name.clone()),
            None => action,
        })
    }

    async fn close_transaction(&mut self) {
        let _ = self.interrupt_running_queries(InterruptType::TransactionClosed).await;
        self.cancel_queued_read_queries(InterruptType::TransactionClosed);
        self.cancel_queued_write_queries(InterruptType::TransactionClosed);

        match self.transaction.take() {
            None => (),
            Some(Transaction::Read(transaction)) => transaction.close(),
            Some(Transaction::Write(transaction)) => transaction.close(),
            Some(Transaction::Schema(transaction)) => transaction.close(),
        }
        self.txn_metrics.take(); // drop -> submit
        self.is_open = false;
    }

    async fn interrupt_running_queries(&mut self, interrupt: InterruptType) -> ControlFlow<(), ()> {
        self.interrupt(interrupt).await;
        let reads = self.finish_running_read_queries().await;
        let write = self.finish_running_write_query_no_transmit(interrupt).await;
        if reads.is_break() { reads } else { write }
    }

    async fn finish_running_read_queries(&mut self) -> ControlFlow<(), ()> {
        let mut control = Continue(());
        while let Some(result) = self.running_read_queries.join_next().await {
            if let Break(()) = result.expect("Expected read query completion") {
                control = Break(());
            }
        }
        control
    }

    async fn interrupt(&mut self, interrupt: InterruptType) {
        self.query_interrupt_sender.send(interrupt).expect("Expected query interrupt to be sent");
    }

    fn cancel_queued_read_queries(&mut self, interrupt: InterruptType) {
        let mut write_queries = VecDeque::with_capacity(self.query_queue.len());
        for query in self.query_queue.drain(0..self.query_queue.len()) {
            if query.is_write() {
                write_queries.push_back(query);
            } else {
                let _ = respond_transaction_response(
                    query.responder,
                    TransactionServiceResponse::Err(TransactionServiceError::QueryInterrupted { interrupt }),
                );
            }
        }

        self.query_queue = write_queries;
    }

    async fn finish_running_write_query_no_transmit(&mut self, interrupt: InterruptType) -> ControlFlow<(), ()> {
        if let Some((responder, worker)) = self.running_write_query.take() {
            let (transaction, result) = worker.await.expect("Expected current write query to finish");
            self.write_query_metrics.take(); // drop -> submit
            self.transaction = Some(transaction);

            if let Err(typedb_source) = result {
                respond_error_and_return_break!(responder, TransactionServiceError::QueryFailed { typedb_source });
            }

            // transmission of interrupt signal is ok if it fails
            let _ = respond_transaction_response(
                responder,
                TransactionServiceResponse::WriteQueryAnswersInterrupted(interrupt),
            );
        }
        Continue(())
    }

    async fn transmit_write_results(
        &mut self,
        responder: TransactionResponder,
        result: WriteQueryResult,
    ) -> ControlFlow<(), ()> {
        match result {
            Ok(answer) => self.activate_write_transmitter(responder, answer).await,
            Err(typedb_source) => {
                respond_error_and_return_break!(responder, TransactionServiceError::QueryFailed { typedb_source });
            }
        }
    }

    fn cancel_queued_write_queries(&mut self, interrupt: InterruptType) {
        let mut read_queries = VecDeque::with_capacity(self.query_queue.len());
        for query in self.query_queue.drain(0..self.query_queue.len()) {
            if query.is_write() {
                let _ = respond_transaction_response(
                    query.responder,
                    TransactionServiceResponse::Err(TransactionServiceError::QueryInterrupted { interrupt }),
                );
            } else {
                read_queries.push_back(query);
            }
        }
        self.query_queue = read_queries;
    }

    async fn finish_queued_write_queries(&mut self, interrupt: InterruptType) -> ControlFlow<(), ()> {
        self.finish_running_write_query_no_transmit(interrupt).await?;
        self.drop_queries_of_ended_requests();
        for _ in 0..self.query_queue.len() {
            let query = self.query_queue.pop_front().expect("Expected a queued query");
            match query.options {
                QueueOptions::Query(query_options) if is_write_pipeline(&query.pipeline) => {
                    self.run_write_query(
                        query.responder,
                        query_options,
                        query.pipeline,
                        query.given_rows,
                        query.source_query,
                    )
                    .await?;
                    self.finish_running_write_query_no_transmit(interrupt).await?;
                }
                _ => self.query_queue.push_back(query),
            }
        }
        Continue(())
    }

    async fn may_accept_from_queue(&mut self) -> ControlFlow<(), ()> {
        debug_assert!(self.running_write_query.is_none());

        self.drop_queries_of_ended_requests();
        // unblock requests until the first write request, which we begin executing if it exists
        while let Some(QueuedQuery { responder, options: queue_options, pipeline, given_rows, source_query }) =
            self.query_queue.pop_front()
        {
            let is_write = is_write_pipeline(&pipeline);
            match (queue_options, is_write) {
                (QueueOptions::Analyze, _) => {
                    debug_assert!(given_rows.is_none());
                    if let Break(()) = self.run_analyse_query(responder, pipeline, source_query).await {
                        return Break(());
                    }
                }
                (QueueOptions::Query(query_options), true) => {
                    return self.run_write_query(responder, query_options, pipeline, given_rows, source_query).await;
                }
                (QueueOptions::Query(query_options), false) => {
                    self.spawn_read_query(responder, query_options, pipeline, given_rows, source_query);
                }
            }
        }
        Continue(())
    }

    fn drop_queries_of_ended_requests(&mut self) {
        self.query_queue.retain(|query| !query.responder.is_request_ended());
    }

    async fn handle_query(
        &mut self,
        query_options: QueryOptions,
        given_rows: Option<GivenRowsHttp>,
        query: String,
        start: Option<ActionStartHandle>,
        responder: TransactionResponder,
    ) -> ControlFlow<(), ()> {
        if let Some(m) = self.txn_metrics.as_mut() {
            m.record_query();
        }

        // Step 1 (parse) needs no transaction, so this is safe even while a write holds it.
        let pipeline = match self.query_manager.upgrade().expect("transaction is open").parse(&query) {
            Ok(ParsedQuery::Pipeline(pipeline)) => pipeline,
            Ok(ParsedQuery::Schema(schema_query)) => {
                if let Err(error) =
                    check_vector_definitions_enabled(&schema_query, self.server_state.is_vector_search_enabled())
                {
                    let _ = respond_transaction_response(responder, TransactionServiceResponse::Err(error));
                    return Continue(());
                }
                if !Self::start_query_unless_request_ended(start, QueryType::Schema, &responder).await {
                    return Continue(());
                }
                // schema queries are handled immediately so there is a query response or a fatal error
                return match self.handle_query_schema(schema_query, query).await {
                    Ok(response) => {
                        respond_else_return_break!(responder, response);
                        Continue(())
                    }
                    Err(err) => respond_error_and_return_break!(responder, err),
                };
            }
            Err(typedb_source) => {
                let _ = respond_transaction_response(
                    responder,
                    TransactionServiceResponse::Err(TransactionServiceError::QueryFailed { typedb_source }),
                );
                return Continue(());
            }
        };
        if !Self::start_query_unless_request_ended(start, pipeline_query_type(&pipeline), &responder).await {
            return Continue(());
        }

        if !self.query_queue.is_empty() || self.running_write_query.is_some() {
            self.query_queue.push_back(QueuedQuery {
                responder,
                options: QueueOptions::Query(query_options),
                pipeline,
                given_rows,
                source_query: query,
            });
            // queued queries are not handled yet so there will be no query response yet
            Continue(())
        } else if is_write_pipeline(&pipeline) {
            self.run_write_query(responder, query_options, pipeline, given_rows, query).await
        } else {
            self.spawn_read_query(responder, query_options, pipeline, given_rows, query);
            Continue(())
        }
    }

    async fn start_query_unless_request_ended(
        start: Option<ActionStartHandle>,
        query_type: QueryType,
        responder: &TransactionResponder,
    ) -> bool {
        let is_started = match start {
            Some(start) => start.start_query_unless_ended(query_type).await,
            None => true,
        };
        is_started && !responder.is_request_ended()
    }

    fn spawn_read_query(
        &mut self,
        responder: TransactionResponder,
        query_options: QueryOptions,
        pipeline: Arc<TypeQLPipeline>,
        given_rows: Option<GivenRowsHttp>,
        source_query: String,
    ) {
        let worker = self.blocking_read_query_worker(
            responder,
            query_options,
            pipeline,
            given_rows,
            source_query,
            StorageCounters::DISABLED,
        );
        self.running_read_queries.spawn(async move {
            worker.await.map(|_| Continue(())).unwrap_or_else(|err| {
                event!(Level::ERROR, "Read query worker failed: {:?}", err);
                Break(())
            })
        });
    }

    async fn handle_query_schema(
        &mut self,
        query: SchemaQuery,
        source_query: String,
    ) -> Result<TransactionServiceResponse, TransactionServiceError> {
        if let Break(()) = self.interrupt_running_queries(InterruptType::SchemaQueryExecution).await {
            return Err(TransactionServiceError::QueueCleanupFailed {});
        }
        self.cancel_queued_read_queries(InterruptType::SchemaQueryExecution);
        if let Break(()) = self.finish_queued_write_queries(InterruptType::SchemaQueryExecution).await {
            return Err(TransactionServiceError::QueueCleanupFailed {});
        }

        if let Some(transaction) = self.transaction.take() {
            match transaction {
                Transaction::Schema(schema_transaction) => {
                    let schema_metrics = SchemaQueryMetrics::new(
                        self.server_state.diagnostics_manager(),
                        schema_transaction.database.name_arc(),
                    );
                    let (transaction, result) =
                        spawn_blocking(move || execute_schema_query(schema_transaction, query, source_query))
                            .await
                            .expect("Expected schema query execution finishing");
                    schema_metrics.observe_finished();
                    self.transaction = Some(Transaction::Schema(transaction));
                    match result {
                        Ok(_) => return Ok(TransactionServiceResponse::Query(QueryAnswer::ResOk(QueryType::Schema))),
                        Err(typedb_source) => {
                            return Err(TransactionServiceError::SchemaQueryFailedAbortingTransaction {
                                typedb_source,
                            });
                        }
                    }
                }
                transaction => self.transaction = Some(transaction),
            }
        }

        Ok(TransactionServiceResponse::Err(TransactionServiceError::SchemaQueryRequiresSchemaTransaction {}))
    }

    async fn run_write_query(
        &mut self,
        responder: TransactionResponder,
        query_options: QueryOptions,
        pipeline: Arc<TypeQLPipeline>,
        given_rows: Option<GivenRowsHttp>,
        source_query: String,
    ) -> ControlFlow<(), ()> {
        debug_assert!(self.running_write_query.is_none());
        self.interrupt_running_queries(InterruptType::WriteQueryExecution).await?;
        match self.spawn_blocking_execute_write_query(query_options, pipeline, given_rows, source_query) {
            Ok(handle) => {
                // running write queries have no valid response yet (until they finish) and will respond asynchronously
                self.running_write_query = Some((responder, tokio::spawn(async move { handle.await.unwrap() })));
                if let Some(m) = self.txn_metrics.as_ref() {
                    self.write_query_metrics = Some(WriteQueryMetrics::new(m.diagnostics_manager(), m.database_name()));
                }
            }
            Err(err) => {
                // non-fatal errors we will respond immediately
                respond_else_return_break!(responder, TransactionServiceResponse::Err(err));
            }
        };
        Continue(())
    }

    async fn activate_write_transmitter(
        &mut self,
        responder: TransactionResponder,
        answer: WriteQueryAnswer,
    ) -> ControlFlow<(), ()> {
        // Write query is already executed, but for simplicity, we convert it to something that conform to the same API as the read path
        with_readable_transaction!(self.transaction.as_ref().unwrap(), |transaction| {
            let snapshot = transaction.snapshot.clone();
            let type_manager = transaction.type_manager.clone();
            let thing_manager = transaction.thing_manager.clone();
            let timeout_at = self.timeout_at;
            let interrupt = self.query_interrupt_receiver.clone();
            tokio::spawn(async move {
                match answer.answer {
                    Either::Left((output_descriptor, batch, pipeline_structure)) => {
                        Self::submit_write_query_batch_answer(
                            snapshot,
                            type_manager,
                            thing_manager,
                            answer.query_options,
                            output_descriptor,
                            pipeline_structure,
                            batch,
                            responder,
                            timeout_at,
                            interrupt,
                            StorageCounters::DISABLED,
                        )
                        .await
                    }
                    Either::Right((parameters, documents)) => {
                        Self::submit_write_query_documents_answer(
                            snapshot,
                            type_manager,
                            thing_manager,
                            answer.query_options,
                            parameters,
                            documents,
                            responder,
                            timeout_at,
                            interrupt,
                            StorageCounters::DISABLED,
                        )
                        .await
                    }
                }
            })
            .await
            .expect("Expected write finish")
        })
    }

    fn spawn_blocking_execute_write_query(
        &mut self,
        query_options: QueryOptions,
        pipeline: Arc<TypeQLPipeline>,
        given_rows: Option<GivenRowsHttp>,
        source_query: String,
    ) -> Result<JoinHandle<(Transaction, WriteQueryResult)>, TransactionServiceError> {
        debug_assert!(self.running_write_query.is_none());
        debug_assert!(self.transaction.is_some());
        let interrupt = self.query_interrupt_receiver.clone();
        match self.transaction.take() {
            Some(Transaction::Schema(schema_transaction)) => Ok(spawn_blocking(move || {
                let (transaction, result) = execute_write_query_in_schema(
                    schema_transaction,
                    query_options,
                    pipeline,
                    given_rows,
                    source_query,
                    interrupt,
                );
                (Transaction::Schema(transaction), result)
            })),
            Some(Transaction::Write(write_transaction)) => Ok(spawn_blocking(move || {
                let (transaction, result) = execute_write_query_in_write(
                    write_transaction,
                    query_options,
                    pipeline,
                    given_rows,
                    source_query,
                    interrupt,
                );
                (Transaction::Write(transaction), result)
            })),
            Some(Transaction::Read(transaction)) => {
                self.transaction = Some(Transaction::Read(transaction));
                Err(TransactionServiceError::WriteQueryRequiresSchemaOrWriteTransaction {})
            }
            None => Err(TransactionServiceError::NoOpenTransaction {}),
        }
    }

    async fn submit_write_query_batch_answer(
        snapshot: Arc<impl ReadableSnapshot>,
        type_manager: Arc<TypeManager>,
        thing_manager: Arc<ThingManager>,
        query_options: QueryOptions,
        output_descriptor: StreamQueryOutputDescriptor,
        pipeline_structure: Option<PipelineStructure>,
        batch: Batch,
        responder: TransactionResponder,
        timeout_at: Instant,
        mut interrupt: ExecutionInterrupt,
        storage_counters: StorageCounters,
    ) -> ControlFlow<(), ()> {
        let mut result = vec![];
        let mut batch_iterator = batch.into_iterator();
        let mut warning = None;
        let may_encode_result =
            may_encode_pipeline_structure(&query_options, pipeline_structure.as_ref(), |structure| {
                encode_analyzed_pipeline_for_studio(snapshot.as_ref(), &type_manager, structure)
            });
        let (encoded_structure, include_involved_blocks) =
            unwrap_or_execute_else_respond_error_and_return_break!(may_encode_result, responder, |typedb_source| {
                TransactionServiceError::PipelineExecution {
                    typedb_source: PipelineExecutionError::ConceptRead { typedb_source },
                }
            });

        while let Some(row) = batch_iterator.next() {
            check_timeout_else_respond_error_and_return_break!(timeout_at, responder);
            check_interrupt_else_respond_write_answers_interrupted_and_return_break!(interrupt, responder);
            // TODO: Consider multiplicity?
            if let Some(limit) = query_options.answer_count_limit {
                if result.len() >= limit {
                    warning = Some(QueryAnswerWarning::WriteResultsLimitExceeded { limit });
                    break;
                }
            }

            let encoded_row = encode_row(
                row,
                &output_descriptor,
                snapshot.as_ref(),
                &type_manager,
                &thing_manager,
                query_options.include_instance_types,
                &include_involved_blocks,
                storage_counters.clone(),
            );
            match encoded_row {
                Ok(encoded_row) => result.push(encoded_row),
                Err(typedb_source) => {
                    respond_error_and_return_break!(
                        responder,
                        TransactionServiceError::PipelineExecution {
                            typedb_source: PipelineExecutionError::ConceptRead { typedb_source }
                        }
                    );
                }
            }
        }
        match respond_query_response(
            responder,
            QueryAnswer::ResRows((QueryType::Write, result, encoded_structure, warning)),
        ) {
            Ok(_) => Continue(()),
            Err(_) => Break(()),
        }
    }

    async fn submit_write_query_documents_answer(
        snapshot: Arc<impl ReadableSnapshot>,
        type_manager: Arc<TypeManager>,
        thing_manager: Arc<ThingManager>,
        query_options: QueryOptions,
        parameters: Arc<ParameterRegistry>,
        documents: Vec<ConceptDocument>,
        responder: TransactionResponder,
        timeout_at: Instant,
        mut interrupt: ExecutionInterrupt,
        storage_counters: StorageCounters,
    ) -> ControlFlow<(), ()> {
        let mut result = Vec::with_capacity(documents.len());
        let mut warning = None;
        for document in documents {
            check_timeout_else_respond_error_and_return_break!(timeout_at, responder);
            check_interrupt_else_respond_write_answers_interrupted_and_return_break!(interrupt, responder);
            // TODO: Consider multiplicity?
            if let Some(limit) = query_options.answer_count_limit {
                if result.len() >= limit {
                    warning = Some(QueryAnswerWarning::WriteResultsLimitExceeded { limit });
                    break;
                }
            }

            let encoded_document = encode_document(
                document,
                snapshot.as_ref(),
                &type_manager,
                &thing_manager,
                &parameters,
                storage_counters.clone(),
            );
            match encoded_document {
                Ok(encoded_document) => result.push(encoded_document),
                Err(typedb_source) => {
                    respond_error_and_return_break!(
                        responder,
                        TransactionServiceError::PipelineExecution {
                            typedb_source: PipelineExecutionError::ConceptRead { typedb_source }
                        }
                    );
                }
            }
        }
        match respond_query_response(responder, QueryAnswer::ResDocuments((QueryType::Write, result, warning))) {
            Ok(_) => Continue(()),
            Err(_) => Break(()),
        }
    }

    fn blocking_read_query_worker(
        &self,
        responder: TransactionResponder,
        query_options: QueryOptions,
        pipeline: Arc<TypeQLPipeline>,
        given_rows: Option<GivenRowsHttp>,
        source_query: String,
        storage_counters: StorageCounters,
    ) -> JoinHandle<ControlFlow<(), ()>> {
        debug_assert!(self.running_write_query.is_none() && self.transaction.is_some());
        let timeout_at = self.timeout_at;
        let interrupt = self.query_interrupt_receiver.clone();
        let diagnostics_manager = self.server_state.diagnostics_manager();
        let database_name = self.transaction.as_ref().unwrap().database_name();
        with_readable_transaction!(self.transaction.as_ref().unwrap(), |transaction| {
            let snapshot = transaction.snapshot.clone();
            let type_manager = transaction.type_manager.clone();
            let thing_manager = transaction.thing_manager.clone();
            let function_manager = transaction.function_manager.clone();
            let query_manager = transaction.query_manager.clone();
            spawn_blocking(move || {
                let mut read_metrics = ReadQueryMetrics::new(diagnostics_manager, database_name);
                let pipeline_result = query_manager.prepare_read_pipeline(
                    snapshot.clone(),
                    &type_manager,
                    thing_manager.clone(),
                    function_manager.clone(),
                    &pipeline,
                    given_rows,
                    &source_query,
                    None,
                );
                let pipeline = match pipeline_result {
                    Ok(pipeline) => pipeline,
                    Err(typedb_source) => {
                        respond_else_return_break!(
                            responder,
                            TransactionServiceResponse::Err(TransactionServiceError::QueryFailed { typedb_source })
                        );
                        return Continue(());
                    }
                };
                Self::respond_read_query_sync(
                    query_options,
                    pipeline,
                    &source_query,
                    timeout_at,
                    interrupt,
                    responder,
                    snapshot,
                    &type_manager,
                    thing_manager,
                    storage_counters,
                    &mut read_metrics,
                )
            })
        })
    }

    fn respond_read_query_sync<Snapshot: ReadableSnapshot>(
        query_options: QueryOptions,
        pipeline: Pipeline<Snapshot, ReadPipelineStage<Snapshot>>,
        source_query: &str,
        timeout_at: Instant,
        mut interrupt: ExecutionInterrupt,
        responder: TransactionResponder,
        snapshot: Arc<Snapshot>,
        type_manager: &TypeManager,
        thing_manager: Arc<ThingManager>,
        storage_counters: StorageCounters,
        read_metrics: &mut ReadQueryMetrics,
    ) -> ControlFlow<(), ()> {
        let query_profile = if pipeline.has_fetch() {
            let (iterator, context) = unwrap_or_execute_else_respond_error_and_return_break!(
                pipeline.into_documents_iterator(interrupt.clone()),
                responder,
                |(err, _)| {
                    TransactionServiceError::QueryFailed {
                        typedb_source: Box::new(QueryError::ReadPipelineExecution {
                            source_query: source_query.to_string(),
                            typedb_source: err,
                        }),
                    }
                }
            );

            let parameters = context.parameters;
            let mut result = vec![];
            let mut warning = None;
            for next in iterator {
                if let Some(limit) = query_options.answer_count_limit {
                    if result.len() >= limit {
                        warning = Some(QueryAnswerWarning::ReadResultsLimitExceeded { limit });
                        break;
                    }
                }

                check_timeout_else_respond_error_and_return_break!(timeout_at, responder);
                check_interrupt_else_respond_error_and_return_break!(interrupt, responder);

                let document =
                    unwrap_or_execute_else_respond_error_and_return_break!(next, responder, |typedb_source| {
                        TransactionServiceError::PipelineExecution { typedb_source: *typedb_source }
                    });

                let encoded_document = encode_document(
                    document,
                    snapshot.as_ref(),
                    type_manager,
                    &thing_manager,
                    &parameters,
                    storage_counters.clone(),
                );
                match encoded_document {
                    Ok(encoded_document) => result.push(encoded_document),
                    Err(typedb_source) => {
                        respond_error_and_return_break!(
                            responder,
                            TransactionServiceError::PipelineExecution {
                                typedb_source: PipelineExecutionError::ConceptRead { typedb_source }
                            }
                        );
                    }
                }
            }
            read_metrics.observe_first_response();
            respond_else_return_break!(
                responder,
                TransactionServiceResponse::Query(QueryAnswer::ResDocuments((QueryType::Read, result, warning)))
            );
            context.profile
        } else {
            let named_outputs = pipeline.rows_positions().unwrap();
            let descriptor: StreamQueryOutputDescriptor = named_outputs.clone().into_iter().sorted().collect();
            let may_encode_result =
                may_encode_pipeline_structure(&query_options, pipeline.pipeline_structure(), |structure| {
                    encode_analyzed_pipeline_for_studio(snapshot.as_ref(), &type_manager, structure)
                });
            let (encoded_structure, include_involved_blocks) =
                unwrap_or_execute_else_respond_error_and_return_break!(may_encode_result, responder, |typedb_source| {
                    TransactionServiceError::PipelineExecution {
                        typedb_source: PipelineExecutionError::ConceptRead { typedb_source },
                    }
                });
            let (mut iterator, context) = unwrap_or_execute_else_respond_error_and_return_break!(
                pipeline.into_rows_iterator(interrupt.clone()),
                responder,
                |(err, _)| {
                    TransactionServiceError::QueryFailed {
                        typedb_source: Box::new(QueryError::ReadPipelineExecution {
                            source_query: source_query.to_string(),
                            typedb_source: err,
                        }),
                    }
                }
            );

            let mut result = vec![];
            let mut warning = None;
            while let Some(next) = iterator.next() {
                if let Some(limit) = query_options.answer_count_limit {
                    if result.len() >= limit {
                        warning = Some(QueryAnswerWarning::ReadResultsLimitExceeded { limit });
                        break;
                    }
                }

                check_timeout_else_respond_error_and_return_break!(timeout_at, responder);
                check_interrupt_else_respond_error_and_return_break!(interrupt, responder);

                let row = unwrap_or_execute_else_respond_error_and_return_break!(next, responder, |typedb_source| {
                    TransactionServiceError::PipelineExecution { typedb_source: *typedb_source }
                });

                let encoded_row = encode_row(
                    row,
                    &descriptor,
                    snapshot.as_ref(),
                    type_manager,
                    &thing_manager,
                    query_options.include_instance_types,
                    &include_involved_blocks,
                    storage_counters.clone(),
                );
                match encoded_row {
                    Ok(encoded_row) => result.push(encoded_row),
                    Err(typedb_source) => {
                        respond_error_and_return_break!(
                            responder,
                            TransactionServiceError::PipelineExecution {
                                typedb_source: PipelineExecutionError::ConceptRead { typedb_source }
                            }
                        );
                    }
                }
            }
            read_metrics.observe_first_response();
            respond_else_return_break!(
                responder,
                TransactionServiceResponse::Query(QueryAnswer::ResRows((
                    QueryType::Read,
                    result,
                    encoded_structure,
                    warning
                )))
            );
            context.profile
        };
        if query_profile.is_enabled() {
            event!(Level::INFO, "Read query done (including network request time).\n{}", query_profile);
        }
        Continue(())
    }

    async fn handle_analyse_query(&mut self, query: String, responder: TransactionResponder) -> ControlFlow<(), ()> {
        // Step 1 (parse) needs no transaction, so this is safe even while a write holds it.
        let pipeline = match self.query_manager.upgrade().expect("transaction is open").parse(&query) {
            Ok(ParsedQuery::Pipeline(pipeline)) => pipeline,
            Ok(ParsedQuery::Schema(_)) => {
                respond_error_and_return_break!(responder, TransactionServiceError::AnalyseQueryExpectsPipeline {});
            }
            Err(typedb_source) => {
                let _ = respond_transaction_response(
                    responder,
                    TransactionServiceResponse::Err(TransactionServiceError::QueryFailed { typedb_source }),
                );
                return Continue(());
            }
        };
        if !self.query_queue.is_empty() || self.running_write_query.is_some() {
            // queued queries are not handled yet so there will be no query response yet
            self.query_queue.push_back(QueuedQuery {
                responder,
                options: QueueOptions::Analyze,
                pipeline,
                given_rows: None,
                source_query: query,
            });
            Continue(())
        } else {
            self.run_analyse_query(responder, pipeline, query).await
        }
    }

    async fn run_analyse_query(
        &mut self,
        responder: TransactionResponder,
        pipeline: Arc<TypeQLPipeline>,
        source_query: String,
    ) -> ControlFlow<(), ()> {
        debug_assert!(self.running_write_query.is_none() && self.transaction.is_some());
        let _ = with_readable_transaction!(self.transaction.as_ref().unwrap(), |transaction| {
            let snapshot = transaction.snapshot.clone();
            let type_manager = transaction.type_manager.clone();
            let thing_manager = transaction.thing_manager.clone();
            let function_manager = transaction.function_manager.clone();
            let query_manager = transaction.query_manager.clone();
            spawn_blocking(move || {
                let analyse_result = query_manager.analyse(
                    snapshot.clone(),
                    &type_manager,
                    &function_manager,
                    &thing_manager,
                    &pipeline,
                    &source_query,
                    None,
                );
                let analysed = unwrap_or_execute_else_respond_error_and_return_break!(
                    analyse_result,
                    responder,
                    |typedb_source| { TransactionServiceError::AnalyseQueryFailed { typedb_source: *typedb_source } }
                );
                let encoded_analysed = unwrap_or_execute_else_respond_error_and_return_break!(
                    encode_analyzed_query(snapshot.as_ref(), &type_manager, analysed),
                    responder,
                    |typedb_source| {
                        TransactionServiceError::AnalyseQueryFailed {
                            typedb_source: QueryError::QueryAnalysisFailed { source_query, typedb_source },
                        }
                    }
                );
                respond_else_return_break!(responder, TransactionServiceResponse::QueryAnalyse(encoded_analysed));
                Continue(())
            })
        })
        .await
        .expect("Expected read query completion");
        Continue(())
    }
}

#[derive(Debug)]
struct QueuedQuery {
    responder: TransactionResponder,
    options: QueueOptions,
    pipeline: Arc<TypeQLPipeline>,
    given_rows: Option<GivenRowsHttp>,
    source_query: String,
}

impl QueuedQuery {
    fn is_write(&self) -> bool {
        self.options.is_query() && is_write_pipeline(&self.pipeline)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum QueueOptions {
    Query(QueryOptions),
    Analyze,
}

impl QueueOptions {
    fn is_query(&self) -> bool {
        matches!(self, QueueOptions::Query(_))
    }
}
