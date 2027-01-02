/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

// `PausedDatabase` needs named pipes.
#![cfg(unix)]

use std::{
    future::Future,
    sync::{Arc, mpsc},
    time::Duration,
};

use concurrency::TokioTaskTracker;
use server::state::{DatabaseOperator, LocalDatabaseOperator};
use test_utils::{create_tmp_dir, init_logging};
use test_utils_database::{PausedDatabase, manager};
use tokio::{
    runtime::{Builder, Runtime},
    sync::{mpsc::channel, watch},
};

/// Runs the future on a worker of the runtime. `None` if no worker was free to finish it.
fn run_on_worker<T: Send + 'static>(runtime: &Runtime, future: impl Future<Output = T> + Send + 'static) -> Option<T> {
    let (sender, receiver) = mpsc::channel();
    runtime.spawn(async move { sender.send(future.await) });
    // Waited out only when the test fails.
    receiver.recv_timeout(Duration::from_secs(10)).ok()
}

#[test]
fn server_answers_while_a_database_is_being_created() {
    init_logging();
    let data_dir = create_tmp_dir("create_slow");
    let scratch_dir = create_tmp_dir("create_slow_scratch");
    // One worker, so a single request that blocks its thread stops all others.
    let runtime = Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    let (_shutdown_sender, shutdown_receiver) = watch::channel(());
    let spawner = runtime.block_on(async { TokioTaskTracker::new(shutdown_receiver).get_spawner() });
    let operator = Arc::new(LocalDatabaseOperator::new(manager(&data_dir), spawner));
    for name in ["ready", "unused"] {
        runtime.block_on(operator.create(name)).unwrap();
    }

    let paused = PausedDatabase::place(&data_dir, &scratch_dir, "slow");
    let create = runtime.spawn({
        let operator = operator.clone();
        async move { operator.create("slow").await }
    });
    let opening = paused.wait_until_opening();

    let lookup = || {
        let operator = operator.clone();
        async move {
            let names = operator.all().await.unwrap();
            (operator.get("ready").await.unwrap().is_some(), names.contains(&"slow".to_owned()))
        }
    };
    let during_create = run_on_worker(&runtime, lookup());

    // These wait for the creation to end, and must not hold the worker while they do.
    let (close_sender, _close_receiver) = channel(1);
    let waiting = [
        runtime.spawn({
            let operator = operator.clone();
            async move { operator.delete("unused").await }
        }),
        runtime.spawn({
            let operator = operator.clone();
            async move { operator.import_prepare("imported", close_sender).await.map(drop) }
        }),
        runtime.spawn({
            let operator = operator.clone();
            async move { operator.import_discard("not-imported").await }
        }),
    ];
    let during_waiting = run_on_worker(&runtime, lookup());

    // Before any assertion: the runtime cannot shut down while the creation is paused.
    opening.resume();
    runtime.block_on(create).unwrap().unwrap();
    for request in waiting {
        runtime.block_on(request).unwrap().unwrap();
    }

    assert_eq!(during_create, Some((true, false)), "a request during the creation");
    assert_eq!(during_waiting, Some((true, false)), "a request while others wait for the creation");
    assert_eq!(run_on_worker(&runtime, lookup()), Some((true, true)), "a request after the creation");
}
