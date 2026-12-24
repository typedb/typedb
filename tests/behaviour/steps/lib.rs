/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#![deny(unused_must_use)]
#![deny(elided_lifetimes_in_paths)]

use std::{
    collections::HashMap,
    error::Error,
    fmt, iter, mem,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Once},
};

use ::concept::thing::{attribute::Attribute, object::Object};
use ::query::{error::QueryError, given_rows::GivenRowsSimple};
use cucumber::{StatsWriter, World, gherkin::Feature};
use database::Database;
use futures::{
    future::Either,
    stream::{self, StreamExt},
};
use itertools::Itertools;
use resource::distribution_info::DistributionInfo;
use server::{
    Server, ServerBuilder,
    authentication::Accessor,
    parameters::config::{ConfigBuilder, DiagnosticsConfig},
    service::http::message::analyze::AnalysedQueryResponse,
    state::ServerState,
};
use storage::durability_client::WALClient;
use test_utils::{TempDir, create_tmp_storage_dir};
use thing_util::ObjectWithKey;
use transaction_context::ActiveTransaction;

use crate::query_answer_context::QueryAnswer;

mod concept;
mod connection;
mod json;
mod query;
mod query_answer_context;
mod transaction_context;
pub(crate) mod util;

mod thing_util {
    use concept::thing::{attribute::Attribute, object::Object};

    #[derive(Debug)]
    pub struct ObjectWithKey {
        pub object: Object,
        pub key: Option<Attribute>,
    }

    impl ObjectWithKey {
        pub fn new_with_key(object: Object, key: Attribute) -> Self {
            Self { object, key: Some(key) }
        }

        pub fn new(object: Object) -> Self {
            Self { object, key: None }
        }
    }
}

#[derive(Debug, Default)]
struct SingletonParser {
    basic: cucumber::parser::Basic,
}

impl<I: AsRef<Path>> cucumber::Parser<I> for SingletonParser {
    type Cli = <cucumber::parser::Basic as cucumber::Parser<I>>::Cli;
    type Output = stream::FlatMap<
        stream::Iter<std::vec::IntoIter<Result<Feature, cucumber::parser::Error>>>,
        Either<
            stream::Iter<std::vec::IntoIter<Result<Feature, cucumber::parser::Error>>>,
            stream::Iter<iter::Once<Result<Feature, cucumber::parser::Error>>>,
        >,
        fn(
            Result<Feature, cucumber::parser::Error>,
        ) -> Either<
            stream::Iter<std::vec::IntoIter<Result<Feature, cucumber::parser::Error>>>,
            stream::Iter<iter::Once<Result<Feature, cucumber::parser::Error>>>,
        >,
    >;

    fn parse(self, input: I, cli: Self::Cli) -> Self::Output {
        self.basic.parse(input, cli).flat_map(|res| match res {
            Ok(mut feature) => {
                let scenarios = mem::take(&mut feature.scenarios);
                let singleton_features = scenarios
                    .into_iter()
                    .map(|scenario| {
                        Ok(Feature {
                            name: feature.name.clone() + " :: " + &scenario.name,
                            scenarios: vec![scenario],
                            ..feature.clone()
                        })
                    })
                    .collect_vec();
                Either::Left(stream::iter(singleton_features))
            }
            Err(err) => Either::Right(stream::iter(iter::once(Err(err)))),
        })
    }
}

#[derive(Debug)]
struct ServerInstance {
    pub(crate) server: Arc<Mutex<Server>>,
    _server_dir: TempDir,
}

impl ServerInstance {
    const ADDRESS: &str = "0.0.0.0:1729";
    const DISTRIBUTION_INFO: DistributionInfo =
        DistributionInfo { logo: "logo", distribution: "TypeDB CE TEST", version: "0.0.0" };

    fn config_path() -> PathBuf {
        return std::env::current_dir().unwrap().join("server/config.yml");
    }

    async fn new() -> Self {
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(());
        let shutdown_sender_clone = shutdown_sender.clone();
        let server_dir = create_tmp_storage_dir();
        let config = ConfigBuilder::from_file(Self::config_path())
            .expect("Failed to load config file")
            .server_listen_address(Self::ADDRESS)
            .admin_enabled(false)
            .data_directory(server_dir.as_ref())
            .development_mode(true)
            .diagnostics(DiagnosticsConfig::disabled())
            .build()
            .unwrap();
        let server = ServerBuilder::new()
            .distribution_info(Self::DISTRIBUTION_INFO)
            .shutdown_channel((shutdown_sender_clone, shutdown_receiver))
            .build(config)
            .await
            .expect("Failed to start TypeDB server");
        Self { _server_dir: server_dir, server: Arc::new(Mutex::new(server)) }
    }
}

#[derive(Debug, Default, World)]
pub struct Context {
    server_instance: Option<Arc<Mutex<Server>>>, // Instantiation of server which may not be "started"

    server: Option<Arc<Mutex<Server>>>, // Some if server is started
    active_connection: Option<Accessor>,

    active_transaction: Option<ActiveTransaction>,
    active_concurrent_transactions: Vec<ActiveTransaction>,

    query_answer: Option<QueryAnswer>,
    objects: HashMap<String, Option<ObjectWithKey>>,
    object_lists: HashMap<String, Vec<Object>>,
    attributes: HashMap<String, Option<Attribute>>,
    attribute_lists: HashMap<String, Vec<Attribute>>,

    given_rows: Option<GivenRowsSimple>,
    analyzed: Option<AnalysedQueryResponse>,
}

static CONTEXT_INIT: Once = Once::new();
impl Context {
    pub async fn test<I: AsRef<Path>>(glob: I, clean_databases_after: bool) -> bool {
        CONTEXT_INIT.call_once(|| {
            let relative_log_dir: PathBuf = "typedb-logs".into();
            logger::initialise_logging_global(&std::env::current_dir().unwrap().join(relative_log_dir));
        });

        let server_instance = ServerInstance::new().await;

        !Self::cucumber::<I>()
            .with_parser(SingletonParser::default())
            .repeat_failed()
            .fail_on_skipped()
            .with_default_cli()
            .max_concurrent_scenarios(Some(1))
            .before(move |_, _, _, context| {
                context.server_instance = Some(server_instance.server.clone());
                // cucumber removes the default hook before each scenario and restores it after!
                std::panic::set_hook(Box::new(move |info| println!("{}", info)));
                Box::pin(async move {})
            })
            .after(move |_, _, _, _, context| {
                Box::pin(async move {
                    context.unwrap().after_scenario(clean_databases_after).await.unwrap();
                })
            })
            .filter_run(glob, |_, _, sc| {
                sc.name.contains(std::env::var("SCENARIO_FILTER").as_deref().unwrap_or(""))
                    && !sc.tags.iter().any(|tag| is_ignore(tag))
            })
            .await
            .execution_has_failed()
    }

    fn close_active_concurrent_transactions(&mut self) {
        while let Some(tx) = self.active_concurrent_transactions.pop() {
            Self::close_transaction(tx);
        }
    }

    async fn after_scenario(&mut self, clean_databases: bool) -> Result<(), ()> {
        if self.active_transaction.is_some() {
            self.close_active_transaction();
        }
        self.close_active_concurrent_transactions();

        if clean_databases {
            let state = self.server_state();
            for database_name in state.databases().all().await.unwrap() {
                state
                    .databases()
                    .delete(&server::authentication::AccessorServerPermissions::System, &database_name, state.users())
                    .await
                    .unwrap();
            }
            // Clean system database
        }

        Ok(())
    }

    pub fn active_connection(&self) -> Option<&Accessor> {
        self.active_connection.as_ref()
    }

    pub fn close_active_transaction(&mut self) {
        Self::close_transaction(self.take_transaction())
    }

    pub fn close_transaction(tx: ActiveTransaction) {
        match tx {
            ActiveTransaction::Read(tx) => tx.close(),
            ActiveTransaction::Write(tx) => tx.close(),
            ActiveTransaction::Schema(tx) => tx.close(),
        }
    }

    pub fn server(&self) -> Option<&Mutex<Server>> {
        self.server.as_deref()
    }

    pub fn server_state(&self) -> Arc<ServerState> {
        self.server().unwrap().lock().unwrap().server_state()
    }

    pub async fn database(&self, name: &str) -> Arc<Database<WALClient>> {
        self.server_state().databases().get(name).await.unwrap().unwrap()
    }

    pub fn set_transaction(&mut self, tx: ActiveTransaction) {
        self.active_transaction = Some(tx);
    }

    pub fn set_concurrent_transactions(&mut self, txs: Vec<ActiveTransaction>) {
        self.close_active_concurrent_transactions();
        self.active_concurrent_transactions = txs;
    }

    pub fn get_concurrent_transactions(&self) -> &[ActiveTransaction] {
        &self.active_concurrent_transactions
    }

    pub fn transaction(&mut self) -> Option<&mut ActiveTransaction> {
        self.active_transaction.as_mut()
    }

    pub fn take_transaction(&mut self) -> ActiveTransaction {
        self.active_transaction.take().expect("Expected an active transaction")
    }

    pub fn take_given_rows(&mut self) -> Option<GivenRowsSimple> {
        self.given_rows.take()
    }
}

fn is_ignore(tag: &str) -> bool {
    if tag == "ignore-optional-transition" {
        error::needs_update_when_feature_is_implemented!(error::UnimplementedFeature::ErrorsOnImplicitUnwrap);
        return true;
    }
    tag == "ignore" || tag == "ignore-typedb"
}

#[derive(Debug, Clone)]
pub enum BehaviourTestExecutionError {
    UseInvalidTransactionAsWrite,
    UseInvalidTransactionAsSchema,
    Query(QueryError),
}

impl fmt::Display for BehaviourTestExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl Error for BehaviourTestExecutionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::UseInvalidTransactionAsWrite => None,
            Self::UseInvalidTransactionAsSchema => None,
            Self::Query(_) => None,
        }
    }
}

#[macro_export]
macro_rules! generic_step {
    {$(#[step($pattern:expr)])+ $vis:vis $async:ident fn $fn_name:ident $args:tt $(-> $res:ty)? $body:block} => {
        #[allow(unused)]
        $vis $async fn $fn_name $args $(-> $res)? $body

        const _: () = {
            $(
            #[::cucumber::given($pattern)]
            #[::cucumber::when($pattern)]
            #[::cucumber::then($pattern)]
            )+
            $vis $async fn step $args $(-> $res)? $body
        };
    };
}

#[macro_export]
macro_rules! given_when {
    {$(#[step($pattern:expr)])+ $vis:vis $async:ident fn $fn_name:ident $args:tt $(-> $res:ty)? $body:block} => {
        #[allow(unused)]
        $vis $async fn $fn_name $args $(-> $res)? $body

        const _: () = {
            $(
            #[::cucumber::given($pattern)]
            #[::cucumber::when($pattern)]
            )+
            $vis $async fn step $args $(-> $res)? $body
        };
    };
}

#[macro_export]
macro_rules! when_then {
    {$(#[step($pattern:expr)])+ $vis:vis $async:ident fn $fn_name:ident $args:tt $(-> $res:ty)? $body:block} => {
        #[allow(unused)]
        $vis $async fn $fn_name $args $(-> $res)? $body

        const _: () = {
            $(
            #[::cucumber::when($pattern)]
            #[::cucumber::then($pattern)]
            )+
            $vis $async fn step $args $(-> $res)? $body
        };
    };
}

// Keep it compiled, but don't add the cucumber bloat.
#[macro_export]
macro_rules! unused_step {
    {$(#[step($pattern:expr)])+ $vis:vis $async:ident fn $fn_name:ident $args:tt $(-> $res:ty)? $body:block} => {
        $vis $async fn $fn_name $args $(-> $res)? $body
    };
}
