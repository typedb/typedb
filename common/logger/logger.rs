/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#![allow(unexpected_cfgs)]

use std::{env, fs, path::PathBuf};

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

const DEFAULT_LEVEL: LevelFilter = LevelFilter::INFO;

pub fn initialise_logging_global(logdir: &PathBuf) {
    debug_assert!(logdir.is_absolute());
    let filter = env_filter(&env::var(EnvFilter::DEFAULT_ENV).unwrap_or_default())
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

fn env_filter(directives: &str) -> EnvFilter {
    let mut filter = EnvFilter::default().add_directive(DEFAULT_LEVEL.into());
    for directive in directives.split(',').filter(|directive| !directive.is_empty()) {
        match directive.parse() {
            Ok(directive) => filter = filter.add_directive(directive),
            Err(err) => safe_eprintln!("Ignoring log directive '{directive}': {err}"),
        }
    }
    filter
}

pub fn initialise_logging() -> DefaultGuard {
    let subscriber = SubscriberBuilder::default().with_max_level(Level::TRACE).finish();
    tracing::subscriber::set_default(subscriber)
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        sync::{Arc, Mutex},
    };

    use tracing::{debug, error, info};

    use super::env_filter;

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Buffer {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn logged(directives: &str) -> Vec<String> {
        let buffer = Buffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(env_filter(directives))
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            debug!(target: "storage", "debug");
            info!(target: "storage", "info");
            debug!(target: "server", "debug");
            info!(target: "server", "info");
            error!(target: "server", "error");
        });
        let logs = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        logs.lines().map(|line| line.trim().to_owned()).collect()
    }

    #[test]
    fn no_directives_log_at_default_level() {
        assert_eq!(logged(""), ["INFO storage: info", "INFO server: info", "ERROR server: error"]);
    }

    #[test]
    fn target_directive_keeps_default_level_for_other_targets() {
        assert_eq!(
            logged("storage=debug"),
            ["DEBUG storage: debug", "INFO storage: info", "INFO server: info", "ERROR server: error"]
        );
    }

    #[test]
    fn level_directive_replaces_default_level() {
        assert_eq!(logged("error"), ["ERROR server: error"]);
        assert_eq!(
            logged("storage=debug,error"),
            ["DEBUG storage: debug", "INFO storage: info", "ERROR server: error"]
        );
        assert_eq!(logged("off"), [] as [&str; 0]);
    }

    #[test]
    fn invalid_directive_is_ignored() {
        assert_eq!(logged("storage=invalid,,server=error"), ["INFO storage: info", "ERROR server: error"]);
    }
}
