/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#![allow(unexpected_cfgs)]

use std::{fs, path::PathBuf};

use tracing::{self, Level, dispatcher::DefaultGuard, metadata::LevelFilter};
pub use tracing::{debug, error, info, trace, warn};
use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::{
    EnvFilter,
    fmt::{SubscriberBuilder, writer::Tee},
};

pub use crate::stdio::print_async_timeout;
use crate::{log_panic::log_panic, stdio::safe_stderr};

mod log_panic;
pub mod result;
mod stdio;

pub fn initialise_logging_global(logdir: &PathBuf) {
    debug_assert!(logdir.is_absolute());
    let filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy()
        // .add_directive("database=trace".parse().unwrap())
        // .add_directive("server=trace".parse().unwrap())
        // .add_directive("storage=trace".parse().unwrap())
        // .add_directive("executor=trace".parse().unwrap())
        // .add_directive("query=trace".parse().unwrap())
        // .add_directive("compiler=trace".parse().unwrap())
        // useful for debugging what tonic is doing:
        // .add_directive("tonic=trace".parse().unwrap());
    ;

    fs::create_dir_all(logdir.clone()).expect("Failed to create log dir");
    // TODO: as in 2.x, also rotate by size and delete old files by age and total size; only hourly rotation is done now
    let file_appender = RollingFileAppender::new(Rotation::HOURLY, logdir, "typedb.log");
    let subscriber = SubscriberBuilder::default()
        .with_max_level(Level::TRACE)
        .with_env_filter(filter)
        .with_writer(Tee::new(safe_stderr, file_appender))
        .with_ansi(false) // Disable ANSI colors in file output
        .with_thread_ids(true)
        .with_target(false)
        .with_file(true)
        .with_line_number(true)
        .finish();

    let result = tracing::subscriber::set_global_default(subscriber).unwrap();
    let old_panic_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic_info| {
        log_panic(panic_info);
        old_panic_hook(panic_info)
    }));
    result
}

pub fn initialise_logging() -> DefaultGuard {
    let subscriber = SubscriberBuilder::default().with_max_level(Level::TRACE).finish();
    tracing::subscriber::set_default(subscriber)
}
