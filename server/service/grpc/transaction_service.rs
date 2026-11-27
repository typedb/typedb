/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::{HashMap, VecDeque},
    fmt::Formatter,
    ops::{
        ControlFlow,
        ControlFlow::{Break, Continue},
    },
    sync::{Arc, Weak},
    time::Duration,
};

use answer::Thing;
use bytes::util::HexBytesFormatter;
use compiler::{annotation::function::FunctionParameterAnnotation, query_structure::PipelineStructure};
use concept::{
    error::ConceptDecodeError,
    thing::{ThingAPI, attribute::Attribute, entity::Entity, relation::Relation, thing_manager::ThingManager},
    type_::type_manager::TypeManager,
};
use database::query::{
    StreamQueryOutputDescriptor, WriteQueryAnswer, WriteQueryResult, execute_schema_query,
    execute_write_query_in_schema, execute_write_query_in_write,
};
use diagnostics::metrics::{
    ActionKind, ClientEndpoint, ReadQueryMetrics, SchemaQueryMetrics, TransactionMetrics, WriteQueryMetrics,
};
use encoding::graph::thing::{ThingVertex, vertex_attribute::AttributeVertex, vertex_object::ObjectVertex};
use executor::{
    ExecutionInterrupt, InterruptType,
    batch::Batch,
    document::ConceptDocument,
    pipeline::{PipelineExecutionError, pipeline::Pipeline, stage::ReadPipelineStage},
};
use ir::pipeline::ParameterRegistry;
use itertools::{Either, Itertools};
use lending_iterator::LendingIterator;
use options::QueryOptions;
use query::{
    error::QueryError,
    given_rows::{GivenRowDecodeError, GivenRowEntry, GivenRows},
    query_cache::ParsedQuery,
    query_manager::QueryManager,
};
use resource::profile::{EncodingProfile, QueryProfile, StorageCounters};
use storage::snapshot::ReadableSnapshot;
use tokio::{
    spawn,
    sync::{
        broadcast,
        mpsc::{Receiver, Sender, channel},
    },
    task::{JoinHandle, spawn_blocking},
    time::{Instant, timeout},
};
use tokio_stream::StreamExt;
use tonic::{Status, Streaming};
use tracing::{Level, event};
use typedb_protocol::{
    query::Type::{Read, Write},
    transaction::{Server as ProtocolServer, stream_signal::Req},
};
use typeql::query::{Pipeline as TypeQLPipeline, SchemaQuery};
use uuid::Uuid;

use crate::{
    event_logging::ForcedActionReason,
    service::{
        QueryType, TransactionType,
        action::{Action, ActionOrigin, StartedAction},
        grpc::{
            analyze::{encode_analyzed_pipeline_for_query, encode_analyzed_query},
            concept::decode_value,
            document::encode_document,
            error::{IntoGrpcStatus, IntoProtocolErrorMessage, ProtocolError},
            options::{query_options_from_proto, transaction_options_from_proto},
            response_builders::transaction::{
                query_initial_res_from_error, query_initial_res_from_query_res_ok,
                query_initial_res_ok_from_query_res_ok_ok, query_res_ok_concept_document_stream,
                query_res_ok_concept_row_stream, query_res_ok_done, query_res_part_from_concept_documents,
                query_res_part_from_concept_rows, transaction_open_res, transaction_server_res_analyze_res,
                transaction_server_res_commit_res, transaction_server_res_part_stream_signal_continue,
                transaction_server_res_part_stream_signal_done, transaction_server_res_part_stream_signal_error,
                transaction_server_res_parts_query_part, transaction_server_res_query_res,
                transaction_server_res_rollback_res,
            },
            row::encode_row,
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

macro_rules! unwrap_or_execute_and_return {
    ($match_: expr, |$err:pat_param| $err_mapper: block) => {{
        match $match_ {
            Ok(inner) => inner,
            Err($err) => {
                $err_mapper
                return;
            }
        }
    }};
}

macro_rules! send_ok_message {
    ($response_sender: expr, $message: expr) => {{
        if let Err(err) = $response_sender.send(Ok($message)).await {
            event!(Level::TRACE, "Submit message failed: {:?}", err);
        }
    }};

    ($response_sender: expr, $message: expr, else $expr: expr) => {{
        if let Err(err) = $response_sender.send(Ok($message)).await {
            event!(Level::TRACE, "Submit message failed: {:?}", err);
            $expr;
        }
    }};
}

macro_rules! send_ok_message_else_return_break {
    ($response_sender: expr, $message: expr) => {{
        send_ok_message!($response_sender, $message, else return Break(()))
    }};
}

#[derive(Debug)]
pub(crate) struct TransactionService {
    server_state: Arc<ServerState>,
    owner: String,
    origin: ActionOrigin,
    transaction_id: Uuid,
    database_name: Option<Arc<str>>,

    request_stream: Streaming<typedb_protocol::transaction::Client>,
    response_sender: Sender<Result<ProtocolServer, Status>>,
    query_interrupt_sender: broadcast::Sender<InterruptType>,
    query_interrupt_receiver: ExecutionInterrupt,

    timeout_at: Instant,
    network_latency_millis: Option<u64>,

    is_open: bool,
    transaction: Option<Transaction>,
    query_manager: Weak<QueryManager>,
    query_queue: VecDeque<QueuedQuery>,
    query_responders: HashMap<Uuid, (JoinHandle<()>, QueryStreamTransmitter)>,
    running_write_query: Option<(Uuid, JoinHandle<(Transaction, WriteQueryResult)>, StartedAction)>,

    close_sender: Sender<()>,
    close_receiver: Receiver<()>,

    txn_metrics: Option<TransactionMetrics>,
    write_query_metrics: Option<WriteQueryMetrics>,
}

impl TransactionService {
    pub(crate) fn new(
        server_state: Arc<ServerState>,
        owner: String,
        origin: ActionOrigin,
        request_stream: Streaming<typedb_protocol::transaction::Client>,
        response_sender: Sender<Result<ProtocolServer, Status>>,
    ) -> Self {
        let (query_interrupt_sender, query_interrupt_receiver) = broadcast::channel(1);
        let (close_sender, close_receiver) = channel(1);

        Self {
            server_state,
            owner,
            origin,
            transaction_id: Uuid::new_v4(),
            database_name: None,

            request_stream,
            response_sender,
            query_interrupt_sender,
            query_interrupt_receiver: ExecutionInterrupt::new(query_interrupt_receiver),

            timeout_at: init_transaction_timeout(None),
            network_latency_millis: None,

            is_open: false,
            transaction: None,
            query_manager: Weak::new(),
            query_queue: VecDeque::with_capacity(20),
            query_responders: HashMap::new(),
            running_write_query: None,

            close_sender,
            close_receiver,

            txn_metrics: None,
            write_query_metrics: None,
        }
    }

    pub(crate) async fn listen(&mut self) {
        let mut global_shutdown_receiver = self.server_state.shutdown_receiver();
        loop {
            let result = if let Some((_, write_query_worker, _)) = &mut self.running_write_query {
                tokio::select! { biased;
                    _ = global_shutdown_receiver.changed() => {
                        event!(Level::TRACE, "Shutdown signal received, closing transaction service.");
                        self.force_close(ForcedActionReason::Shutdown).await;
                        self.drain_request_stream().await;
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
                        self.drain_request_stream().await;
                        return;
                    }
                    write_query_result = write_query_worker => {
                        let (req_id, _, action) = self.running_write_query.take().expect("Expected a running write query");
                        self.write_query_metrics.take(); // drop finishes observation
                        let (transaction, result) = write_query_result.expect("Expected write query result");
                        self.transaction = Some(transaction);
                        Self::finish_write_query_action(action, &result);
                        if let Err(status) = self.transmit_write_results(req_id, result) {
                            Err(status)
                        } else {
                            self.may_accept_from_queue().await;
                            Ok(Continue(()))
                        }
                    }
                    next = self.request_stream.next() => {
                        self.handle_next(next).await
                    }
                }
            } else {
                tokio::select! { biased;
                    _ = global_shutdown_receiver.changed() => {
                        event!(Level::TRACE, "Shutdown signal received, closing transaction service.");
                        self.force_close(ForcedActionReason::Shutdown).await;
                        self.drain_request_stream().await;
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
                        self.drain_request_stream().await;
                        return;
                    }
                    next = self.request_stream.next() => {
                        self.handle_next(next).await
                    }
                }
            };

            match result {
                Ok(Continue(())) => (),
                Ok(Break(())) => {
                    event!(Level::TRACE, "Stream ended, closing transaction service.");
                    self.force_close(ForcedActionReason::ConnectionEnd).await;
                    self.drain_request_stream().await;
                    return;
                }
                Err(status) => {
                    event!(Level::TRACE, "Stream ended with error, closing transaction service.");
                    let result = self.response_sender.send(Err(status)).await;
                    if let Err(send_error) = result {
                        event!(Level::DEBUG, ?send_error, "Failed to send error to client");
                    }
                    self.force_close(ForcedActionReason::RequestFailure).await;
                    self.drain_request_stream().await;
                    return;
                }
            }
        }
    }

    async fn drain_request_stream(&mut self) {
        const DRAIN_TIMEOUT: Duration = Duration::from_millis(500);
        let _ = timeout(DRAIN_TIMEOUT, async { while self.request_stream.next().await.is_some() {} }).await;
    }

    // TODO: any method using `Result<ControlFlow<(), ()>, Status>` should really be `ControlFlow<Result<(), Status>, ()>`
    async fn handle_next(
        &mut self,
        next: Option<Result<typedb_protocol::transaction::Client, Status>>,
    ) -> Result<ControlFlow<(), ()>, Status> {
        match next {
            None => {
                self.requested_close().await;
                Ok(Break(()))
            }
            Some(Err(error)) => {
                event!(Level::DEBUG, ?error, "GRPC error");
                self.force_close(ForcedActionReason::ConnectionEnd).await;
                Ok(Break(()))
            }
            Some(Ok(message)) => {
                for request in message.reqs {
                    let request_id = Uuid::from_slice(&request.req_id).unwrap();
                    let _metadata = request.metadata;
                    match request.req {
                        None => {
                            return Err(ProtocolError::MissingField {
                                name: "req",
                                description: "Transaction message must contain a request.",
                            }
                            .into_status());
                        }
                        Some(req) => match self.handle_request(request_id, req).await {
                            Err(err) => return Err(err),
                            Ok(Break(())) => return Ok(Break(())),
                            Ok(Continue(())) => {}
                        },
                    }
                }
                Ok(Continue(()))
            }
        }
    }

    async fn handle_request(
        &mut self,
        request_id: Uuid,
        req: typedb_protocol::transaction::req::Req,
    ) -> Result<ControlFlow<(), ()>, Status> {
        match (self.is_open, req) {
            (false, typedb_protocol::transaction::req::Req::OpenReq(open_req)) => {
                self.new_action(ActionKind::TransactionOpen)
                    .with_database(open_req.database.as_str())
                    .run(|| async {
                        let result = self.handle_open(request_id, open_req).await;
                        match &result {
                            Ok(Continue(_)) => event!(Level::TRACE, "Transaction opened successfully."),
                            Ok(Break(_)) => event!(Level::TRACE, "Transaction open aborted."),
                            Err(status) => event!(Level::TRACE, "Error opening transaction: {}", status),
                        }
                        result
                    })
                    .await
            }
            (true, typedb_protocol::transaction::req::Req::OpenReq(open_req)) => {
                let status = ProtocolError::TransactionAlreadyOpen {}.into_status();
                self.new_action(ActionKind::TransactionOpen).with_database(open_req.database.as_str()).fail(&status);
                Err(status)
            }
            (true, typedb_protocol::transaction::req::Req::QueryReq(query_req)) => {
                let action = self.new_action(ActionKind::TransactionQuery).with_query(&query_req.query);
                self.handle_query(request_id, query_req, action).await
            }
            (true, typedb_protocol::transaction::req::Req::AnalyzeReq(analyze_req)) => {
                let action = self.new_action(ActionKind::TransactionAnalyse).with_query(&analyze_req.query);
                self.handle_analyse_query(request_id, analyze_req, action).await
            }
            (true, typedb_protocol::transaction::req::Req::StreamReq(stream_req)) => {
                match self.handle_stream_continue(request_id, stream_req).await {
                    None => Ok(Continue(())),
                    Some(query_response) => {
                        Ok(Self::respond_query_response(&self.response_sender, request_id, query_response).await)
                    }
                }
            }
            (true, typedb_protocol::transaction::req::Req::CommitReq(commit_req)) => {
                self.new_action(ActionKind::TransactionCommit)
                    .run(|| async {
                        // Eagerly executed in main loop
                        self.handle_commit(request_id, commit_req).await?;
                        Ok(Break(()))
                    })
                    .await
            }
            (true, typedb_protocol::transaction::req::Req::RollbackReq(rollback_req)) => {
                self.new_action(ActionKind::TransactionRollback)
                    .run(|| async { self.handle_rollback(request_id, rollback_req).await })
                    .await
            }
            (true, typedb_protocol::transaction::req::Req::CloseReq(_)) => {
                self.requested_close().await;
                Ok(Break(()))
            }
            (false, req) => {
                let status = ProtocolError::TransactionClosed {}.into_status();
                if let Some(action) = self.new_action_without_transaction(&req) {
                    action.fail(&status);
                }
                Err(status)
            }
        }
    }

    fn new_action_without_transaction(&self, req: &typedb_protocol::transaction::req::Req) -> Option<Action> {
        use typedb_protocol::transaction::req::Req;
        match req {
            Req::QueryReq(query_req) => {
                Some(self.new_action(ActionKind::TransactionQuery).with_query(&query_req.query))
            }
            Req::AnalyzeReq(analyze_req) => {
                Some(self.new_action(ActionKind::TransactionAnalyse).with_query(&analyze_req.query))
            }
            Req::CommitReq(_) => Some(self.new_action(ActionKind::TransactionCommit)),
            Req::RollbackReq(_) => Some(self.new_action(ActionKind::TransactionRollback)),
            Req::OpenReq(_) | Req::StreamReq(_) | Req::CloseReq(_) => None,
        }
    }

    fn new_action(&self, kind: ActionKind) -> Action {
        let action =
            Action::new(self.server_state.clone(), kind, self.origin.clone()).with_transaction_id(self.transaction_id);
        match &self.database_name {
            Some(database_name) => action.with_database(database_name.clone()),
            None => action,
        }
    }

    fn finish_write_query_action(action: StartedAction, result: &WriteQueryResult) {
        match result {
            Ok(_) => action.succeed(),
            Err(err) => action.fail(err.as_ref()),
        }
    }

    async fn finish_and_respond_query_response(
        response_sender: &Sender<Result<ProtocolServer, Status>>,
        req_id: Uuid,
        immediate_query_response: ImmediateQueryResponse,
        action: StartedAction,
    ) -> ControlFlow<(), ()> {
        match &immediate_query_response {
            ImmediateQueryResponse::NonFatalErr(err) => action.fail(err),
            ImmediateQueryResponse::ResOk(_) => action.succeed(),
        }
        Self::respond_query_response(response_sender, req_id, immediate_query_response).await
    }

    async fn refuse_and_respond_query(
        response_sender: &Sender<Result<ProtocolServer, Status>>,
        req_id: Uuid,
        error: impl IntoProtocolErrorMessage,
        action: Action,
    ) -> ControlFlow<(), ()> {
        let error = error.into_proto_error_message();
        action.fail(&error);
        Self::respond_query_response(response_sender, req_id, ImmediateQueryResponse::NonFatalErr(error)).await
    }

    async fn finish_and_respond_analyze_response(
        response_sender: &Sender<Result<ProtocolServer, Status>>,
        req_id: Uuid,
        immediate_analyze_response: ImmediateAnalyzeResponse,
        action: StartedAction,
    ) -> ControlFlow<(), ()> {
        match &immediate_analyze_response {
            ImmediateAnalyzeResponse::NonFatalErr(err) => action.fail(err),
            ImmediateAnalyzeResponse::ResAnalyse(_) => action.succeed(),
        }
        Self::respond_analyze_response(response_sender, req_id, immediate_analyze_response).await
    }

    async fn respond_query_response(
        response_sender: &Sender<Result<ProtocolServer, Status>>,
        req_id: Uuid,
        immediate_query_response: ImmediateQueryResponse,
    ) -> ControlFlow<(), ()> {
        match immediate_query_response {
            ImmediateQueryResponse::NonFatalErr(err) => {
                send_ok_message_else_return_break!(
                    response_sender,
                    transaction_server_res_query_res(req_id, query_initial_res_from_error(err))
                );
                Continue(())
            }
            ImmediateQueryResponse::ResOk(res) => {
                send_ok_message_else_return_break!(
                    response_sender,
                    transaction_server_res_query_res(req_id, query_initial_res_from_query_res_ok(res))
                );
                Continue(())
            }
        }
    }

    async fn respond_analyze_response(
        response_sender: &Sender<Result<ProtocolServer, Status>>,
        req_id: Uuid,
        immediate_analyze_response: ImmediateAnalyzeResponse,
    ) -> ControlFlow<(), ()> {
        let result = match immediate_analyze_response {
            ImmediateAnalyzeResponse::NonFatalErr(err) => typedb_protocol::analyze::res::Result::Err(err),
            ImmediateAnalyzeResponse::ResAnalyse(analyzed) => typedb_protocol::analyze::res::Result::Ok(analyzed),
        };
        let res = typedb_protocol::analyze::Res { result: Some(result) };
        send_ok_message_else_return_break!(response_sender, transaction_server_res_analyze_res(req_id, res));
        Continue(())
    }

    async fn handle_open(
        &mut self,
        req_id: Uuid,
        open_req: typedb_protocol::transaction::open::Req,
    ) -> Result<ControlFlow<(), ()>, Status> {
        let receive_time = Instant::now();
        self.network_latency_millis = Some(open_req.network_latency_millis);
        let transaction_options = transaction_options_from_proto(open_req.options);
        let transaction_timeout_millis = transaction_options.transaction_timeout_millis;

        let transaction_type =
            decode_transaction_type(typedb_protocol::transaction::Type::try_from(open_req.r#type).map_err(|_| {
                ProtocolError::UnrecognisedTransactionType { enum_variant: open_req.r#type }.into_status()
            })?);

        let database_name = open_req.database;
        let transaction = self
            .server_state
            .transactions()
            .open(&database_name, self.owner.clone(), transaction_type, transaction_options, self.close_sender.clone())
            .await
            .map_err(|err| err.into_status())?;

        self.txn_metrics = Some(TransactionMetrics::new(
            self.server_state.diagnostics_manager(),
            transaction.database_name(),
            transaction.load_kind(),
            ClientEndpoint::Grpc,
        ));
        self.query_manager = Arc::downgrade(&transaction.query_manager());
        self.database_name = Some(transaction.database_name());
        self.transaction = Some(transaction);
        self.timeout_at = init_transaction_timeout(Some(transaction_timeout_millis));
        self.is_open = true;

        let processing_time_millis = Instant::now().duration_since(receive_time).as_millis() as u64;
        send_ok_message!(
            self.response_sender,
            transaction_open_res(req_id, processing_time_millis),
            else return Ok(Break(()))
        );
        Ok(Continue(()))
    }

    async fn handle_commit(
        &mut self,
        req_id: Uuid,
        _commit_req: typedb_protocol::transaction::commit::Req,
    ) -> Result<(), Status> {
        // finish any running write query, interrupt running queries, clear all running/queued reads, finish all writes
        //   note: if any write query errors, the whole transaction errors
        // finish any active write query
        self.finish_running_write_query_no_transmit(InterruptType::TransactionCommitted).await?;

        // interrupt active queries and close write transmitters
        self.interrupt_and_close_responders(InterruptType::TransactionCommitted).await;
        if let Break(()) = self.cancel_queued_read_queries(InterruptType::TransactionCommitted).await {
            return Err(TransactionServiceError::QueueCleanupFailed {}.into_proto_error_message().into_status());
        }

        // finish executing any remaining writes so they make it into the commit
        self.finish_queued_write_queries(InterruptType::TransactionCommitted).await?;

        let transaction = self.transaction.take().expect("Expected existing transaction");
        if let Transaction::Read(read_transaction) = transaction {
            self.transaction = Some(Transaction::Read(read_transaction));
            return Err(TransactionServiceError::CannotCommitReadTransaction {}
                .into_proto_error_message()
                .into_status());
        }

        let server_state = self.server_state.clone();
        let commit_result = match transaction {
            Transaction::Write(transaction) => spawn(async move {
                let (_profile, commit_result) = commit_write_transaction(server_state, transaction).await;
                commit_result.map_err(|typedb_source| {
                    TransactionServiceError::DataCommitFailed { typedb_source }.into_proto_error_message().into_status()
                })
            })
            .await
            .expect("Expected write transaction commit completion"),
            Transaction::Schema(transaction) => spawn(async move {
                let (_profile, commit_result) = commit_schema_transaction(server_state, transaction).await;
                commit_result.map_err(|typedb_source| {
                    TransactionServiceError::SchemaCommitFailed { typedb_source }
                        .into_proto_error_message()
                        .into_status()
                })
            })
            .await
            .expect("Expected schema transaction commit completion"),
            Transaction::Read(_) => unreachable!("Read transaction handled above"),
        };

        // Ok → mark Committed; Err → leave terminal_outcome=None so Drop fires Closed.
        if let Some(mut m) = self.txn_metrics.take() {
            if commit_result.is_ok() {
                m.mark_committed();
            }
        }
        commit_result?;
        self.is_open = false;

        send_ok_message!(
            self.response_sender,
            transaction_server_res_commit_res(req_id, typedb_protocol::transaction::commit::Res {})
        );
        Ok(())
    }

    async fn handle_rollback(
        &mut self,
        req_id: Uuid,
        _rollback_req: typedb_protocol::transaction::rollback::Req,
    ) -> Result<ControlFlow<(), ()>, Status> {
        // interrupt all queries, cancel writes, then rollback
        self.interrupt_and_close_responders(InterruptType::TransactionRolledback).await;
        if let Break(_) = self.cancel_queued_read_queries(InterruptType::TransactionRolledback).await {
            return Ok(Break(()));
        }

        self.finish_running_write_query_no_transmit(InterruptType::TransactionRolledback).await?;
        if let Break(()) = self.cancel_queued_write_queries(InterruptType::TransactionRolledback).await {
            return Ok(Break(()));
        }

        match self.transaction.take().expect("Expected existing transaction") {
            Transaction::Read(transaction) => {
                self.transaction = Some(Transaction::Read(transaction));
                return Err(TransactionServiceError::CannotRollbackReadTransaction {}
                    .into_proto_error_message()
                    .into_status());
            }
            Transaction::Write(mut transaction) => {
                transaction.rollback();
                self.transaction = Some(Transaction::Write(transaction));
            }
            Transaction::Schema(mut transaction) => {
                transaction.rollback();
                self.transaction = Some(Transaction::Schema(transaction));
            }
        };

        if let Some(m) = self.txn_metrics.as_ref() {
            m.record_rolled_back();
        }

        send_ok_message!(
            self.response_sender,
            transaction_server_res_rollback_res(req_id, typedb_protocol::transaction::rollback::Res {}),
            else return Ok(Break(()))
        );
        Ok(Continue(()))
    }

    async fn requested_close(&mut self) {
        self.close(None).await
    }

    async fn force_close(&mut self, reason: ForcedActionReason) {
        self.close(Some(reason)).await
    }

    async fn close(&mut self, forced_by: Option<ForcedActionReason>) {
        if !self.is_open {
            return;
        }
        let mut action = self.new_action(ActionKind::TransactionClose);
        if let Some(reason) = forced_by {
            action = action.forced_by(reason);
        }
        let action = action.start().await;
        self.close_transaction().await;
        action.succeed();
    }

    async fn close_transaction(&mut self) {
        self.interrupt_and_close_responders(InterruptType::TransactionClosed).await;
        let _ = self.cancel_queued_read_queries(InterruptType::TransactionClosed).await;
        let _ = self.finish_running_write_query_no_transmit(InterruptType::TransactionClosed).await;
        let _ = self.cancel_queued_write_queries(InterruptType::TransactionClosed).await;

        match self.transaction.take() {
            None => (),
            Some(Transaction::Read(transaction)) => transaction.close(),
            Some(Transaction::Write(transaction)) => transaction.close(),
            Some(Transaction::Schema(transaction)) => transaction.close(),
        };

        self.txn_metrics.take(); // drop -> decrement_load_count + submits terminal metrics
        self.is_open = false;
    }

    async fn interrupt_and_close_responders(&mut self, interrupt: InterruptType) {
        self.query_interrupt_sender.send(interrupt).expect("Expected query interrupt to be sent");
        for (_, (worker, mut transmitter)) in self.query_responders.drain() {
            // WARNING: we cannot await the worker to finish first - it's a blocking task that could catch the interrupt
            // or be waiting for the queue to unblock as the transmitter task is done. So, we should first drain some answers from the transmitter
            // then wait for the worker to catch the interrupt signal
            transmitter.check_finished_else_queue_continue().await;
            if let Err(err) = worker.await {
                event!(Level::DEBUG, "Awaiting query worker returned error: {:?}", err);
            }
            transmitter.finish_current().await;
        }
    }

    async fn cancel_queued_read_queries(&mut self, interrupt: InterruptType) -> ControlFlow<(), ()> {
        self.cancel_queued_queries(interrupt, |query| !query.is_write()).await
    }

    async fn finish_running_write_query_no_transmit(&mut self, interrupt: InterruptType) -> Result<(), Status> {
        if let Some((req_id, worker, action)) = self.running_write_query.take() {
            let (transaction, result) = worker.await.expect("Expected current write query to finish");
            self.write_query_metrics.take(); // drops -> records
            self.transaction = Some(transaction);
            Self::finish_write_query_action(action, &result);

            if let Err(err) = result {
                return Err(err.into_proto_error_message().into_status());
            }

            // transmission of interrupt signal is ok if it fails
            match Self::respond_query_response(
                &self.response_sender,
                req_id,
                ImmediateQueryResponse::NonFatalErr(
                    TransactionServiceError::WriteQueryAnswersInterrupted { interrupt }.into_proto_error_message(),
                ),
            )
            .await
            {
                Continue(_) => Ok(()),
                Break(_) => Err(ProtocolError::FailedQueryResponse {}.into_status()),
            }
        } else {
            Ok(())
        }
    }

    fn transmit_write_results(&mut self, req_id: Uuid, result: WriteQueryResult) -> Result<(), Status> {
        match result {
            Ok(answer) => {
                self.activate_write_transmitter(req_id, answer);
                Ok(())
            }
            Err(err) => {
                // we promote write errors to fatal status errors
                Err(err.into_proto_error_message().into_status())
            }
        }
    }

    async fn cancel_queued_write_queries(&mut self, interrupt: InterruptType) -> ControlFlow<(), ()> {
        self.cancel_queued_queries(interrupt, QueuedQuery::is_write).await
    }

    async fn cancel_queued_queries(
        &mut self,
        interrupt: InterruptType,
        is_cancelled: impl Fn(&QueuedQuery) -> bool,
    ) -> ControlFlow<(), ()> {
        let mut control_flow = Continue(());
        let (cancelled, kept): (VecDeque<_>, VecDeque<_>) = self.query_queue.drain(..).partition(is_cancelled);
        self.query_queue = kept;
        for query in cancelled {
            let response = ImmediateQueryResponse::NonFatalErr(
                TransactionServiceError::QueryInterrupted { interrupt }.into_proto_error_message(),
            );
            let responded =
                Self::finish_and_respond_query_response(&self.response_sender, query.req_id, response, query.action);
            if let Break(()) = responded.await {
                control_flow = Break(());
            }
        }
        control_flow
    }

    async fn finish_queued_write_queries(&mut self, interrupt: InterruptType) -> Result<(), Status> {
        self.finish_running_write_query_no_transmit(interrupt).await?;
        for _ in 0..self.query_queue.len() {
            let query = self.query_queue.pop_front().expect("Expected a queued query");
            match query.options {
                QueueOptions::Query(query_options) if is_write_pipeline(&query.pipeline) => {
                    self.run_write_query(
                        query.req_id,
                        query_options,
                        query.pipeline,
                        query.given_rows,
                        query.source_query,
                        query.action,
                    )
                    .await;
                    self.finish_running_write_query_no_transmit(interrupt).await?;
                }
                _ => self.query_queue.push_back(query),
            }
        }
        Ok(())
    }

    async fn may_accept_from_queue(&mut self) {
        debug_assert!(self.running_write_query.is_none());
        // unblock requests until the first write request, which we begin executing if it exists
        while let Some(QueuedQuery { req_id, options, pipeline, given_rows, source_query, action }) =
            self.query_queue.pop_front()
        {
            match (options, is_write_pipeline(&pipeline)) {
                (QueueOptions::Analyze, _) => {
                    debug_assert!(given_rows.is_none());
                    self.run_analyse_query(req_id, pipeline, source_query, action).await;
                }
                (QueueOptions::Query(query_options), true) => {
                    self.run_write_query(req_id, query_options, pipeline, given_rows, source_query, action).await;
                    return;
                }
                (QueueOptions::Query(query_options), false) => {
                    self.run_and_activate_read_transmitter(
                        req_id,
                        query_options,
                        pipeline,
                        given_rows,
                        source_query,
                        action,
                    );
                }
            }
        }
    }

    async fn handle_analyse_query(
        &mut self,
        req_id: Uuid,
        analyse_req: typedb_protocol::analyze::Req,
        action: Action,
    ) -> Result<ControlFlow<(), ()>, Status> {
        let query = analyse_req.query;
        let action = action.start().await;
        let pipeline = match self.query_manager.upgrade().expect("transaction is open").parse(&query) {
            Ok(ParsedQuery::Pipeline(pipeline)) => pipeline,
            Ok(ParsedQuery::Schema(_)) => {
                let response =
                    ImmediateAnalyzeResponse::non_fatal_err(TransactionServiceError::AnalyseQueryExpectsPipeline {});
                return Ok(
                    Self::finish_and_respond_analyze_response(&self.response_sender, req_id, response, action).await
                );
            }
            Err(typedb_source) => {
                let response =
                    ImmediateAnalyzeResponse::non_fatal_err(TransactionServiceError::QueryFailed { typedb_source });
                return Ok(
                    Self::finish_and_respond_analyze_response(&self.response_sender, req_id, response, action).await
                );
            }
        };
        if !self.query_queue.is_empty() || self.running_write_query.is_some() {
            self.query_queue.push_back(QueuedQuery {
                req_id,
                options: QueueOptions::Analyze,
                pipeline,
                given_rows: None,
                source_query: query,
                action,
            });
            // queued queries are not handled yet so there will be no query response yet
            Ok(Continue(()))
        } else {
            self.run_analyse_query(req_id, pipeline, query, action).await;
            // running read queries have no response on the main loop and will respond asynchronously
            Ok(Continue(()))
        }
    }

    async fn handle_query(
        &mut self,
        req_id: Uuid,
        query_req: typedb_protocol::query::Req,
        action: Action,
    ) -> Result<ControlFlow<(), ()>, Status> {
        let query_options = query_options_from_proto(query_req.options);
        if query_options.prefetch_size < 1 {
            let error = TransactionServiceError::InvalidPrefetchSize { value: query_options.prefetch_size };
            return Ok(Self::refuse_and_respond_query(&self.response_sender, req_id, error, action).await);
        }

        if let Some(m) = self.txn_metrics.as_mut() {
            // NOTE: if we ever handle multiple queries per query_req, we'll want to update this
            m.record_query();
        }

        let query = query_req.query;
        let given_rows = query_req.given.map(GivenRowsGrpc);
        let pipeline = match self.query_manager.upgrade().expect("transaction is open").parse(&query) {
            Ok(ParsedQuery::Pipeline(pipeline)) => pipeline,
            Ok(ParsedQuery::Schema(schema_query)) => {
                if let Err(error) =
                    check_vector_definitions_enabled(&schema_query, self.server_state.is_vector_search_enabled())
                {
                    let response = ImmediateQueryResponse::non_fatal_err(error);
                    return Ok(Self::respond_query_response(&self.response_sender, req_id, response).await);
                }
                // schema queries are handled immediately so there is a query response or a fatal Status
                let action = action.with_query_type(QueryType::Schema).start().await;
                let response = match self.handle_query_schema(schema_query, query).await {
                    Ok(response) => response,
                    Err(status) => {
                        action.fail(&status);
                        return Err(status);
                    }
                };
                return Ok(
                    Self::finish_and_respond_query_response(&self.response_sender, req_id, response, action).await
                );
            }
            Err(typedb_source) => {
                let error = TransactionServiceError::QueryFailed { typedb_source };
                return Ok(Self::refuse_and_respond_query(&self.response_sender, req_id, error, action).await);
            }
        };
        let action = action.with_query_type(pipeline_query_type(&pipeline)).start().await;
        if !self.query_queue.is_empty() || self.running_write_query.is_some() {
            self.query_queue.push_back(QueuedQuery {
                req_id,
                options: QueueOptions::Query(query_options),
                pipeline,
                given_rows,
                source_query: query,
                action,
            });
            // queued queries are not handled yet so there will be no query response yet
            Ok(Continue(()))
        } else if is_write_pipeline(&pipeline) {
            self.run_write_query(req_id, query_options, pipeline, given_rows, query, action).await;
            Ok(Continue(()))
        } else {
            self.run_and_activate_read_transmitter(req_id, query_options, pipeline, given_rows, query, action);
            // running read queries have no response on the main loop and will respond asynchronously
            Ok(Continue(()))
        }
    }

    async fn handle_query_schema(
        &mut self,
        query: SchemaQuery,
        source_query: String,
    ) -> Result<ImmediateQueryResponse, Status> {
        self.interrupt_and_close_responders(InterruptType::SchemaQueryExecution).await;
        let _ = self.cancel_queued_read_queries(InterruptType::SchemaQueryExecution).await;
        self.finish_queued_write_queries(InterruptType::SchemaQueryExecution).await?;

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
                    let message_ok_done =
                        result.map(|_| query_res_ok_done(typedb_protocol::query::Type::Schema)).map_err(|err| {
                            TransactionServiceError::SchemaQueryFailedAbortingTransaction { typedb_source: err }
                                .into_proto_error_message()
                                .into_status()
                        })?;
                    return Ok(ImmediateQueryResponse::ok(message_ok_done));
                }
                transaction => self.transaction = Some(transaction),
            }
        }

        Ok(ImmediateQueryResponse::non_fatal_err(TransactionServiceError::SchemaQueryRequiresSchemaTransaction {}))
    }

    async fn run_analyse_query(
        &mut self,
        req_id: Uuid,
        pipeline: Arc<TypeQLPipeline>,
        source_query: String,
        action: StartedAction,
    ) {
        with_readable_transaction!(self.transaction.as_ref().unwrap(), |transaction| {
            let snapshot = transaction.snapshot.clone();
            let type_manager = transaction.type_manager.clone();
            let thing_manager = transaction.thing_manager.clone();
            let function_manager = transaction.function_manager.clone();
            let query_manager = transaction.query_manager.clone();

            let result = spawn_blocking(move || {
                query_manager.analyse(
                    snapshot,
                    &type_manager,
                    &function_manager,
                    &thing_manager,
                    &pipeline,
                    &source_query,
                    None,
                )
            })
            .await
            .expect("Expected analyse query execution finishing");
            let resp = match result {
                Ok(analyzed) => {
                    match encode_analyzed_query(&*transaction.snapshot, &*transaction.type_manager, analyzed) {
                        Ok(encoded) => ImmediateAnalyzeResponse::analyzed_query(encoded),
                        Err(err) => ImmediateAnalyzeResponse::non_fatal_err(err),
                    }
                }
                Err(err) => ImmediateAnalyzeResponse::non_fatal_err(err),
            };
            let _ = Self::finish_and_respond_analyze_response(&self.response_sender, req_id, resp, action).await;
        });
    }

    async fn run_write_query(
        &mut self,
        req_id: Uuid,
        query_options: QueryOptions,
        pipeline: Arc<TypeQLPipeline>,
        given_rows: Option<GivenRowsGrpc>,
        source_query: String,
        action: StartedAction,
    ) {
        debug_assert!(self.running_write_query.is_none());
        self.interrupt_and_close_responders(InterruptType::WriteQueryExecution).await;
        let handle = match self.spawn_blocking_execute_write_query(query_options, pipeline, given_rows, source_query) {
            Ok(handle) => {
                // running write queries have no valid response yet (until they finish) and will respond asynchronously
                handle
            }
            Err(err) => {
                // non-fatal errors we will respond immediately
                let _ = Self::finish_and_respond_query_response(
                    &self.response_sender,
                    req_id,
                    ImmediateQueryResponse::non_fatal_err(err),
                    action,
                )
                .await;
                return;
            }
        };
        self.running_write_query = Some((req_id, tokio::spawn(async move { handle.await.unwrap() }), action));
        if let Some(m) = self.txn_metrics.as_ref() {
            self.write_query_metrics = Some(WriteQueryMetrics::new(m.diagnostics_manager(), m.database_name()));
        }
    }

    fn activate_write_transmitter(&mut self, req_id: Uuid, answer: WriteQueryAnswer) {
        let prefetch_size = answer.query_options.prefetch_size;
        let (sender, receiver) = channel(prefetch_size);
        let answer_reader = self.write_query_answer_reader(answer, sender);
        let stream_transmitter = QueryStreamTransmitter::start_new(
            self.response_sender.clone(),
            receiver,
            req_id,
            prefetch_size,
            self.network_latency_millis.unwrap() as usize,
        );
        self.query_responders.insert(req_id, (answer_reader, stream_transmitter));
    }

    fn run_and_activate_read_transmitter(
        &mut self,
        req_id: Uuid,
        query_options: QueryOptions,
        pipeline: Arc<TypeQLPipeline>,
        given_rows: Option<GivenRowsGrpc>,
        source_query: String,
        action: StartedAction,
    ) {
        let prefetch_size = query_options.prefetch_size;
        let (sender, receiver) = channel(prefetch_size);
        let worker_handle =
            self.blocking_read_query_worker(sender, query_options, pipeline, given_rows, source_query, action);
        let stream_transmitter = QueryStreamTransmitter::start_new(
            self.response_sender.clone(),
            receiver,
            req_id,
            prefetch_size,
            self.network_latency_millis.unwrap() as usize,
        );
        self.query_responders.insert(req_id, (worker_handle, stream_transmitter));
    }

    fn spawn_blocking_execute_write_query(
        &mut self,
        query_options: QueryOptions,
        pipeline: Arc<TypeQLPipeline>,
        given_rows: Option<GivenRowsGrpc>,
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

    // Write query is already executed, but for simplicity, we convert it to something that conform to the same API as the read path
    fn write_query_answer_reader(
        &self,
        answer: WriteQueryAnswer,
        sender: Sender<StreamQueryResponse>,
    ) -> JoinHandle<()> {
        with_readable_transaction!(self.transaction.as_ref().unwrap(), |transaction| {
            let snapshot = transaction.snapshot.clone();
            let type_manager = transaction.type_manager.clone();
            let thing_manager = transaction.thing_manager.clone();
            let timeout_at = self.timeout_at;
            let interrupt = self.query_interrupt_receiver.clone();
            tokio::spawn(async move {
                let encoding_profile = EncodingProfile::new(tracing::enabled!(Level::TRACE));
                match answer.answer {
                    Either::Left((output_descriptor, batch, pipeline_structure)) => {
                        Self::submit_write_query_batch_answer(
                            snapshot,
                            type_manager,
                            thing_manager,
                            output_descriptor,
                            answer.query_options,
                            batch,
                            pipeline_structure.as_ref(),
                            sender,
                            timeout_at,
                            interrupt,
                            encoding_profile.storage_counters(),
                        )
                        .await
                    }
                    Either::Right((parameters, documents)) => {
                        Self::submit_write_query_documents_answer(
                            snapshot,
                            type_manager,
                            thing_manager,
                            parameters,
                            documents,
                            sender,
                            timeout_at,
                            interrupt,
                            encoding_profile.storage_counters(),
                        )
                        .await
                    }
                }
            })
        })
    }

    async fn submit_write_query_batch_answer(
        snapshot: Arc<impl ReadableSnapshot>,
        type_manager: Arc<TypeManager>,
        thing_manager: Arc<ThingManager>,
        output_descriptor: StreamQueryOutputDescriptor,
        query_options: QueryOptions,
        batch: Batch,
        pipeline_structure: Option<&PipelineStructure>,
        sender: Sender<StreamQueryResponse>,
        timeout_at: Instant,
        mut interrupt: ExecutionInterrupt,
        storage_counters: StorageCounters,
    ) {
        let may_encode_result = may_encode_pipeline_structure(&query_options, pipeline_structure, |structure| {
            encode_analyzed_pipeline_for_query(snapshot.as_ref(), &type_manager, structure)
        });
        let (encoded_structure, include_involved_blocks) = unwrap_or_execute_and_return!(may_encode_result, |err| {
            Self::submit_response_sync(
                &sender,
                StreamQueryResponse::init_err(PipelineExecutionError::ConceptRead { typedb_source: err }),
            );
        });
        Self::submit_response_async(
            &sender,
            StreamQueryResponse::init_ok_rows(&output_descriptor, Write, encoded_structure),
        )
        .await;
        let mut batch_iterator = batch.into_iterator();

        while let Some(row) = batch_iterator.next() {
            if let Some(interrupt) = interrupt.check() {
                Self::submit_response_async(
                    &sender,
                    StreamQueryResponse::done_err(TransactionServiceError::WriteQueryAnswersInterrupted { interrupt }),
                )
                .await;
                return;
            }
            if Instant::now() >= timeout_at {
                Self::submit_response_async(
                    &sender,
                    StreamQueryResponse::done_err(TransactionServiceError::TransactionTimeout {}),
                )
                .await;
                return;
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
                Ok(encoded_row) => {
                    Self::submit_response_async(&sender, StreamQueryResponse::next_row(encoded_row)).await;
                }
                Err(typedb_source) => {
                    Self::submit_response_async(
                        &sender,
                        StreamQueryResponse::done_err(PipelineExecutionError::ConceptRead { typedb_source }),
                    )
                    .await;
                    return;
                }
            }
        }
        Self::submit_response_async(&sender, StreamQueryResponse::done_ok()).await
    }

    async fn submit_write_query_documents_answer(
        snapshot: Arc<impl ReadableSnapshot>,
        type_manager: Arc<TypeManager>,
        thing_manager: Arc<ThingManager>,
        parameters: Arc<ParameterRegistry>,
        documents: Vec<ConceptDocument>,
        sender: Sender<StreamQueryResponse>,
        timeout_at: Instant,
        mut interrupt: ExecutionInterrupt,
        storage_counters: StorageCounters,
    ) {
        Self::submit_response_async(&sender, StreamQueryResponse::init_ok_documents(Write)).await;

        for document in documents {
            if let Some(interrupt) = interrupt.check() {
                Self::submit_response_async(
                    &sender,
                    StreamQueryResponse::done_err(TransactionServiceError::WriteQueryAnswersInterrupted { interrupt }),
                )
                .await;
                return;
            }
            if Instant::now() >= timeout_at {
                Self::submit_response_async(
                    &sender,
                    StreamQueryResponse::done_err(TransactionServiceError::TransactionTimeout {}),
                )
                .await;
                return;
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
                Ok(encoded_document) => {
                    Self::submit_response_async(&sender, StreamQueryResponse::next_document(encoded_document)).await;
                }
                Err(typedb_source) => {
                    Self::submit_response_async(
                        &sender,
                        StreamQueryResponse::done_err(PipelineExecutionError::ConceptRead { typedb_source }),
                    )
                    .await;
                    return;
                }
            }
        }
        Self::submit_response_async(&sender, StreamQueryResponse::done_ok()).await
    }

    fn blocking_read_query_worker(
        &self,
        sender: Sender<StreamQueryResponse>,
        query_options: QueryOptions,
        pipeline: Arc<TypeQLPipeline>,
        given_rows: Option<GivenRowsGrpc>,
        source_query: String,
        action: StartedAction,
    ) -> JoinHandle<()> {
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
                let start_time = Instant::now();
                let mut read_observer =
                    ReadQueryObserver::new(ReadQueryMetrics::new(diagnostics_manager, database_name), action);
                let pipeline = query_manager.prepare_read_pipeline(
                    snapshot.clone(),
                    &type_manager,
                    thing_manager.clone(),
                    function_manager.clone(),
                    &pipeline,
                    given_rows,
                    &source_query,
                    None,
                );
                let pipeline = unwrap_or_execute_and_return!(pipeline, |err| {
                    Self::submit_read_response_with_metrics(
                        &sender,
                        StreamQueryResponse::done_err(err),
                        &mut read_observer,
                    );
                });
                Self::respond_read_query_sync(
                    query_options,
                    pipeline,
                    &source_query,
                    timeout_at,
                    interrupt,
                    &sender,
                    snapshot,
                    &type_manager,
                    thing_manager,
                    start_time,
                    &mut read_observer,
                );
            })
        })
    }

    fn respond_read_query_sync<Snapshot: ReadableSnapshot>(
        query_options: QueryOptions,
        pipeline: Pipeline<Snapshot, ReadPipelineStage<Snapshot>>,
        source_query: &str,
        timeout_at: Instant,
        mut interrupt: ExecutionInterrupt,
        sender: &Sender<StreamQueryResponse>,
        snapshot: Arc<Snapshot>,
        type_manager: &TypeManager,
        thing_manager: Arc<ThingManager>,
        start_time: Instant,
        read_observer: &mut ReadQueryObserver,
    ) {
        let query_profile: Arc<QueryProfile>;
        let encoding_profile: EncodingProfile;

        if pipeline.has_fetch() {
            let initial_response = StreamQueryResponse::init_ok_documents(Read);
            Self::submit_response_sync(sender, initial_response);
            let (iterator, context) =
                unwrap_or_execute_and_return!(pipeline.into_documents_iterator(interrupt.clone()), |(err, _)| {
                    Self::submit_read_response_with_metrics(
                        sender,
                        StreamQueryResponse::done_err(QueryError::ReadPipelineExecution {
                            source_query: source_query.to_string(),
                            typedb_source: err,
                        }),
                        read_observer,
                    );
                });
            query_profile = context.profile;
            encoding_profile = EncodingProfile::new(query_profile.is_enabled());

            let parameters = context.parameters;
            for next in iterator {
                if let Some(interrupt) = interrupt.check() {
                    Self::submit_read_response_with_metrics(
                        sender,
                        StreamQueryResponse::done_err(TransactionServiceError::QueryInterrupted { interrupt }),
                        read_observer,
                    );
                    return;
                }
                if Instant::now() >= timeout_at {
                    Self::submit_read_response_with_metrics(
                        sender,
                        StreamQueryResponse::done_err(TransactionServiceError::TransactionTimeout {}),
                        read_observer,
                    );
                    return;
                }

                let document = unwrap_or_execute_and_return!(next, |err| {
                    Self::submit_read_response_with_metrics(sender, StreamQueryResponse::done_err(err), read_observer);
                });

                let encoded_document = encode_document(
                    document,
                    snapshot.as_ref(),
                    type_manager,
                    &thing_manager,
                    &parameters,
                    encoding_profile.storage_counters(),
                );
                match encoded_document {
                    Ok(encoded_document) => Self::submit_read_response_with_metrics(
                        sender,
                        StreamQueryResponse::next_document(encoded_document),
                        read_observer,
                    ),
                    Err(typedb_source) => {
                        Self::submit_read_response_with_metrics(
                            sender,
                            StreamQueryResponse::done_err(PipelineExecutionError::ConceptRead { typedb_source }),
                            read_observer,
                        );
                        return;
                    }
                }
            }
        } else {
            let named_outputs = pipeline.rows_positions().unwrap();
            let descriptor: StreamQueryOutputDescriptor = named_outputs.clone().into_iter().sorted().collect();
            let may_encode_result =
                may_encode_pipeline_structure(&query_options, pipeline.pipeline_structure(), |structure| {
                    encode_analyzed_pipeline_for_query(snapshot.as_ref(), type_manager, structure)
                });
            let (encoded_structure, include_involved_blocks) =
                unwrap_or_execute_and_return!(may_encode_result, |err| {
                    Self::submit_read_response_with_metrics(
                        &sender,
                        StreamQueryResponse::init_err(PipelineExecutionError::ConceptRead { typedb_source: err }),
                        read_observer,
                    )
                });

            let initial_response = StreamQueryResponse::init_ok_rows(&descriptor, Read, encoded_structure);
            Self::submit_response_sync(sender, initial_response);
            let (mut iterator, context) =
                unwrap_or_execute_and_return!(pipeline.into_rows_iterator(interrupt.clone()), |(err, _)| {
                    Self::submit_read_response_with_metrics(
                        sender,
                        StreamQueryResponse::done_err(QueryError::ReadPipelineExecution {
                            source_query: source_query.to_string(),
                            typedb_source: err,
                        }),
                        read_observer,
                    );
                });
            query_profile = context.profile;
            encoding_profile = EncodingProfile::new(query_profile.is_enabled());

            while let Some(next) = iterator.next() {
                if let Some(interrupt) = interrupt.check() {
                    Self::submit_read_response_with_metrics(
                        sender,
                        StreamQueryResponse::done_err(TransactionServiceError::QueryInterrupted { interrupt }),
                        read_observer,
                    );
                    return;
                }
                if Instant::now() >= timeout_at {
                    Self::submit_read_response_with_metrics(
                        sender,
                        StreamQueryResponse::done_err(TransactionServiceError::TransactionTimeout {}),
                        read_observer,
                    );
                    return;
                }

                let row = unwrap_or_execute_and_return!(next, |err| {
                    Self::submit_read_response_with_metrics(sender, StreamQueryResponse::done_err(err), read_observer);
                });

                let encoded_row = encode_row(
                    row,
                    &descriptor,
                    snapshot.as_ref(),
                    type_manager,
                    &thing_manager,
                    query_options.include_instance_types,
                    &include_involved_blocks,
                    encoding_profile.storage_counters(),
                );
                match encoded_row {
                    Ok(encoded_row) => Self::submit_read_response_with_metrics(
                        sender,
                        StreamQueryResponse::next_row(encoded_row),
                        read_observer,
                    ),
                    Err(typedb_source) => {
                        Self::submit_read_response_with_metrics(
                            sender,
                            StreamQueryResponse::done_err(PipelineExecutionError::ConceptRead { typedb_source }),
                            read_observer,
                        );
                        return;
                    }
                }
            }
        }

        if query_profile.is_enabled() {
            let micros = Instant::now().duration_since(start_time).as_micros();
            event!(
                Level::INFO,
                "Read query done (including network request time) in {} micros.\n{}\n{}",
                micros,
                query_profile,
                encoding_profile
            );
        }
        Self::submit_read_response_with_metrics(sender, StreamQueryResponse::done_ok(), read_observer)
    }

    fn submit_response_sync(sender: &Sender<StreamQueryResponse>, response: StreamQueryResponse) {
        if let Err(err) = sender.blocking_send(response) {
            event!(Level::DEBUG, "Failed to send error message: {:?}", err)
        }
    }

    fn submit_read_response_with_metrics(
        sender: &Sender<StreamQueryResponse>,
        response: StreamQueryResponse,
        observer: &mut ReadQueryObserver,
    ) {
        observer.observe(&response);
        Self::submit_response_sync(sender, response);
    }

    async fn submit_response_async(sender: &Sender<StreamQueryResponse>, response: StreamQueryResponse) {
        if let Err(err) = sender.send(response).await {
            event!(Level::DEBUG, "Failed to send error message: {:?}", err)
        }
    }

    async fn handle_stream_continue(&mut self, request_id: Uuid, _stream_req: Req) -> Option<ImmediateQueryResponse> {
        let responder = self.query_responders.get_mut(&request_id);
        if let Some((worker_handle, stream_transmitter)) = responder {
            if stream_transmitter.check_finished_else_queue_continue().await {
                const ALLOWED_CLEANUP_TIME: Duration = Duration::from_secs(60);
                if timeout(ALLOWED_CLEANUP_TIME, worker_handle).await.is_err() {
                    panic!(
                        "Query stream {request_id:?} ended but has not responded in over {ALLOWED_CLEANUP_TIME:?}, aborting. (This is a bug!)"
                    );
                }
                self.query_responders.remove(&request_id);
            }
            // valid query stream responses and control are reported by the transmitter directly, so no response here
            None
        } else {
            // This could be a valid state - if the driver requests Continuing a stream that has already been
            //       finished & removed, or the user committed/rolled back/closed and we cleaned up streams eagerly
            Some(ImmediateQueryResponse::NonFatalErr(
                TransactionServiceError::QueryStreamNotFound { query_request_id: request_id }
                    .into_proto_error_message(),
            ))
        }
    }
}

fn decode_transaction_type(transaction_type: typedb_protocol::transaction::Type) -> TransactionType {
    match transaction_type {
        typedb_protocol::transaction::Type::Read => TransactionType::Read,
        typedb_protocol::transaction::Type::Write => TransactionType::Write,
        typedb_protocol::transaction::Type::Schema => TransactionType::Schema,
    }
}

enum ImmediateAnalyzeResponse {
    NonFatalErr(typedb_protocol::Error),
    ResAnalyse(typedb_protocol::analyze::res::AnalyzedQuery),
}

impl ImmediateAnalyzeResponse {
    fn non_fatal_err(error: impl IntoProtocolErrorMessage) -> Self {
        Self::NonFatalErr(error.into_proto_error_message())
    }

    fn analyzed_query(analyzed: typedb_protocol::analyze::res::AnalyzedQuery) -> Self {
        Self::ResAnalyse(analyzed)
    }
}

struct ReadQueryObserver {
    metrics: ReadQueryMetrics,
    action: Option<StartedAction>,
}

impl ReadQueryObserver {
    fn new(metrics: ReadQueryMetrics, action: StartedAction) -> Self {
        Self { metrics, action: Some(action) }
    }

    fn observe(&mut self, response: &StreamQueryResponse) {
        self.metrics.observe_first_response();
        match response {
            StreamQueryResponse::StreamDoneOk() => {
                if let Some(action) = self.action.take() {
                    action.succeed();
                }
            }
            StreamQueryResponse::InitErr(err) | StreamQueryResponse::StreamDoneErr(err) => {
                if let Some(action) = self.action.take() {
                    action.fail(err);
                }
            }
            StreamQueryResponse::InitOk(_)
            | StreamQueryResponse::StreamNextRow(_)
            | StreamQueryResponse::StreamNextDocument(_) => {}
        }
    }
}

enum ImmediateQueryResponse {
    NonFatalErr(typedb_protocol::Error),
    ResOk(typedb_protocol::query::initial_res::Ok),
}

impl ImmediateQueryResponse {
    fn non_fatal_err(error: impl IntoProtocolErrorMessage) -> Self {
        Self::NonFatalErr(error.into_proto_error_message())
    }

    fn ok(ok_message: typedb_protocol::query::initial_res::ok::Ok) -> Self {
        ImmediateQueryResponse::ResOk(typedb_protocol::query::initial_res::Ok { ok: Some(ok_message) })
    }
}

enum StreamQueryResponse {
    // initial open response
    InitOk(typedb_protocol::query::initial_res::Ok),
    InitErr(typedb_protocol::Error),
    // stream responses
    StreamNextRow(typedb_protocol::ConceptRow),
    StreamNextDocument(typedb_protocol::ConceptDocument),
    StreamDoneOk(),
    StreamDoneErr(typedb_protocol::Error),
}

impl StreamQueryResponse {
    fn init_ok_rows(
        columns: &StreamQueryOutputDescriptor,
        query_type: typedb_protocol::query::Type,
        query_structure: Option<typedb_protocol::analyze::res::analyzed_query::Pipeline>,
    ) -> Self {
        let columns = columns.iter().map(|(name, _)| name.to_string()).collect();
        let message = query_res_ok_concept_row_stream(columns, query_type, query_structure);
        Self::InitOk(query_initial_res_ok_from_query_res_ok_ok(message))
    }

    fn init_ok_documents(query_type: typedb_protocol::query::Type) -> Self {
        let message = query_res_ok_concept_document_stream(query_type);
        Self::InitOk(query_initial_res_ok_from_query_res_ok_ok(message))
    }

    fn init_err(error: impl IntoProtocolErrorMessage) -> Self {
        Self::InitErr(error.into_proto_error_message())
    }

    fn next_row(row: typedb_protocol::ConceptRow) -> Self {
        Self::StreamNextRow(row)
    }

    fn next_document(document: typedb_protocol::ConceptDocument) -> Self {
        Self::StreamNextDocument(document)
    }

    fn done_ok() -> Self {
        Self::StreamDoneOk()
    }

    fn done_err(error: impl IntoProtocolErrorMessage) -> Self {
        Self::StreamDoneErr(error.into_proto_error_message())
    }
}

enum StreamingCondition {
    Count(usize),
    Duration(Instant, usize),
}

impl StreamingCondition {
    fn continue_(&self, iteration: usize) -> bool {
        match self {
            StreamingCondition::Count(count) => iteration < *count,
            StreamingCondition::Duration(start_time, limit_millis) => {
                (Instant::now().duration_since(*start_time).as_millis() as usize) < *limit_millis
            }
        }
    }
}

#[derive(Debug)]
struct QueryStreamTransmitter {
    response_sender: Sender<Result<ProtocolServer, Status>>,
    req_id: Uuid,
    prefetch_size: usize,
    network_latency_millis: usize,

    transmitter_task: Option<JoinHandle<ControlFlow<(), Receiver<StreamQueryResponse>>>>,
}

impl QueryStreamTransmitter {
    fn start_new(
        response_sender: Sender<Result<ProtocolServer, Status>>,
        query_response_receiver: Receiver<StreamQueryResponse>,
        req_id: Uuid,
        prefetch_size: usize,
        network_latency_millis: usize,
    ) -> Self {
        let transmitter_task = tokio::spawn(Self::respond_stream_parts(
            response_sender.clone(),
            prefetch_size,
            network_latency_millis,
            req_id,
            query_response_receiver,
        ));
        Self {
            response_sender,
            req_id,
            prefetch_size,
            network_latency_millis,
            transmitter_task: Some(transmitter_task),
        }
    }

    async fn check_finished_else_queue_continue(&mut self) -> bool {
        let task = self.transmitter_task.take().unwrap();
        if task.is_finished() {
            // Should be immediate and safe to unwrap: cancelled or panicked are the only cases
            let control = task.await.unwrap();
            match control {
                Continue(query_response_receiver) => {
                    self.transmitter_task = Some(tokio::spawn(Self::respond_stream_parts(
                        self.response_sender.clone(),
                        self.prefetch_size,
                        self.network_latency_millis,
                        self.req_id,
                        query_response_receiver,
                    )));
                    false
                }
                Break(_) => true,
            }
        } else {
            let sender = self.response_sender.clone();
            let prefetch = self.prefetch_size;
            let latency = self.network_latency_millis;
            let req_id = self.req_id;
            // append another parts responding operation to run once the existing one has finished
            self.transmitter_task = Some(tokio::spawn(async move {
                let control = task.await.unwrap();
                match control {
                    Continue(query_response_receiver) => {
                        Self::respond_stream_parts(sender, prefetch, latency, req_id, query_response_receiver).await
                    }
                    Break(()) => Break(()),
                }
            }));
            false
        }
    }

    async fn finish_current(self) {
        if let Some(task) = self.transmitter_task {
            let _result = task.await.unwrap();
        }
    }

    async fn respond_stream_parts(
        response_sender: Sender<Result<ProtocolServer, Status>>,
        prefetch_size: usize,
        network_latency_millis: usize,
        req_id: Uuid,
        query_response_receiver: Receiver<StreamQueryResponse>,
    ) -> ControlFlow<(), Receiver<StreamQueryResponse>> {
        // stream PREFETCH answers in one big message (increases message throughput. Note: tested in Java impl)
        let query_response_receiver = Self::respond_stream_while_or_finish(
            &response_sender,
            req_id,
            query_response_receiver,
            StreamingCondition::Count(prefetch_size),
        )
        .await?;
        send_ok_message_else_return_break!(response_sender, transaction_server_res_part_stream_signal_continue(req_id));

        // stream LATENCY number of answers
        let query_response_receiver = Self::respond_stream_while_or_finish(
            &response_sender,
            req_id,
            query_response_receiver,
            StreamingCondition::Duration(Instant::now(), network_latency_millis),
        )
        .await?;
        Continue(query_response_receiver)
    }

    async fn respond_stream_while_or_finish(
        response_sender: &Sender<Result<ProtocolServer, Status>>,
        req_id: Uuid,
        mut query_response_receiver: Receiver<StreamQueryResponse>,
        streaming_condition: StreamingCondition,
    ) -> ControlFlow<(), Receiver<StreamQueryResponse>> {
        let mut rows: Vec<typedb_protocol::ConceptRow> = Vec::new();
        let mut documents: Vec<typedb_protocol::ConceptDocument> = Vec::new();
        let mut iteration = 0;
        while streaming_condition.continue_(iteration) {
            match query_response_receiver.recv().await {
                None => {
                    send_ok_message_else_return_break!(
                        response_sender,
                        transaction_server_res_part_stream_signal_error(
                            req_id,
                            QueryError::QueryExecutionClosedEarly {}.into_proto_error_message()
                        )
                    );
                    return Break(());
                }
                Some(response) => match response {
                    StreamQueryResponse::InitOk(res) => {
                        // header ok
                        send_ok_message_else_return_break!(
                            response_sender,
                            transaction_server_res_query_res(req_id, query_initial_res_from_query_res_ok(res))
                        );
                    }
                    StreamQueryResponse::InitErr(res_error) => {
                        // header error
                        send_ok_message_else_return_break!(
                            response_sender,
                            transaction_server_res_query_res(req_id, query_initial_res_from_error(res_error))
                        );
                        return Break(());
                    }
                    StreamQueryResponse::StreamDoneOk() => {
                        if let Break(()) = Self::send_on_stream_done(response_sender, req_id, rows, documents).await {
                            return Break(());
                        }
                        send_ok_message_else_return_break!(
                            response_sender,
                            transaction_server_res_part_stream_signal_done(req_id)
                        );
                        return Break(());
                    }
                    StreamQueryResponse::StreamDoneErr(res_error) => {
                        if let Break(()) = Self::send_on_stream_done(response_sender, req_id, rows, documents).await {
                            return Break(());
                        }
                        send_ok_message_else_return_break!(
                            response_sender,
                            transaction_server_res_part_stream_signal_error(req_id, res_error)
                        );
                        return Break(());
                    }
                    StreamQueryResponse::StreamNextRow(concept_row) => rows.push(concept_row),
                    StreamQueryResponse::StreamNextDocument(concept_document) => documents.push(concept_document),
                },
            }
            iteration += 1;
        }

        debug_assert!(rows.is_empty() || documents.is_empty());
        if !rows.is_empty() {
            match Self::send_rows(response_sender, req_id, rows).await {
                Continue(_) => Continue(query_response_receiver),
                Break(_) => Break(()),
            }
        } else if !documents.is_empty() {
            match Self::send_documents(response_sender, req_id, documents).await {
                Continue(_) => Continue(query_response_receiver),
                Break(_) => Break(()),
            }
        } else {
            Continue(query_response_receiver)
        }
    }

    async fn send_on_stream_done(
        response_sender: &Sender<Result<ProtocolServer, Status>>,
        req_id: Uuid,
        rows: Vec<typedb_protocol::ConceptRow>,
        documents: Vec<typedb_protocol::ConceptDocument>,
    ) -> ControlFlow<(), ()> {
        debug_assert!(rows.is_empty() || documents.is_empty());
        if !rows.is_empty() {
            Self::send_rows(response_sender, req_id, rows).await
        } else if !documents.is_empty() {
            Self::send_documents(response_sender, req_id, documents).await
        } else {
            Continue(())
        }
    }

    async fn send_rows(
        response_sender: &Sender<Result<ProtocolServer, Status>>,
        req_id: Uuid,
        rows: Vec<typedb_protocol::ConceptRow>,
    ) -> ControlFlow<(), ()> {
        debug_assert!(!rows.is_empty());
        send_ok_message_else_return_break!(
            response_sender,
            transaction_server_res_parts_query_part(req_id, query_res_part_from_concept_rows(rows))
        );
        Continue(())
    }

    async fn send_documents(
        response_sender: &Sender<Result<ProtocolServer, Status>>,
        req_id: Uuid,
        documents: Vec<typedb_protocol::ConceptDocument>,
    ) -> ControlFlow<(), ()> {
        debug_assert!(!documents.is_empty());
        send_ok_message_else_return_break!(
            response_sender,
            transaction_server_res_parts_query_part(req_id, query_res_part_from_concept_documents(documents))
        );
        Continue(())
    }
}

#[derive(Debug)]
struct QueuedQuery {
    req_id: Uuid,
    options: QueueOptions,
    pipeline: Arc<TypeQLPipeline>,
    given_rows: Option<GivenRowsGrpc>,
    source_query: String,
    action: StartedAction,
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

macro_rules! concept_decode_error {
    ($variant:ident, $iid:expr) => {
        GivenRowDecodeError::ConceptDecode {
            typedb_source: Box::new(ConceptDecodeError::$variant {
                iid: HexBytesFormatter::borrowed($iid.as_ref()).into_owned(),
            }),
        }
    };
}

pub struct GivenRowsGrpc(typedb_protocol::query::req::GivenRows);
impl GivenRows for GivenRowsGrpc {
    type Item = typedb_protocol::query::req::GivenEntry;
    type Row = typedb_protocol::query::req::GivenRow;

    fn variables(&self) -> &[String] {
        self.0.variables.as_slice()
    }

    fn row_count(&self) -> usize {
        self.0.rows.len()
    }

    fn rows(self) -> impl Iterator<Item = Self::Row> {
        self.0.rows.into_iter()
    }

    fn iter_row(row: Self::Row) -> impl Iterator<Item = Self::Item> {
        row.entries.into_iter()
    }

    fn decode(
        item: Self::Item,
        expected_type: &FunctionParameterAnnotation,
    ) -> Result<GivenRowEntry, GivenRowDecodeError> {
        use typedb_protocol::{query::req::given_entry::Entry as EntryProto, thing::Thing as ThingProto};
        match item.entry.expect("Missing proto field") {
            EntryProto::Empty(_) => Ok(GivenRowEntry::None),
            EntryProto::Value(value) => {
                let decoded_value = decode_value(value.value.expect("Missing proto field"))
                    .map_err(|typedb_source| GivenRowDecodeError::ConceptDecode { typedb_source })?;
                GivenRowEntry::try_cast_value_to(decoded_value, expected_type)
            }
            EntryProto::Thing(thing) => match thing.thing.expect("Missing proto field") {
                ThingProto::Entity(entity) => {
                    let vertex = ObjectVertex::try_decode(entity.iid.as_slice())
                        .ok_or_else(|| concept_decode_error!(CouldNotDecodeIIDAsEntity, entity.iid))?;
                    Ok(GivenRowEntry::Thing(Thing::Entity(Entity::new(vertex))))
                }
                ThingProto::Relation(relation) => {
                    let vertex = ObjectVertex::try_decode(relation.iid.as_slice())
                        .ok_or_else(|| concept_decode_error!(CouldNotDecodeIIDAsRelation, relation.iid))?;
                    Ok(GivenRowEntry::Thing(Thing::Relation(Relation::new(vertex))))
                }
                ThingProto::Attribute(attribute) => {
                    let vertex = AttributeVertex::try_decode(attribute.iid.as_slice())
                        .ok_or_else(|| concept_decode_error!(CouldNotDecodeIIDAsAttribute, attribute.iid))?;
                    Ok(GivenRowEntry::Thing(Thing::Attribute(Attribute::new(vertex))))
                }
            },
        }
    }
}

impl std::fmt::Debug for GivenRowsGrpc {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "GivenRowsGrpc[omitted]")
    }
}
