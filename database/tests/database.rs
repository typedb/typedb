/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::sync::Arc;
#[cfg(unix)]
use std::{fs, sync::mpsc, thread, time::Duration};

use database::Database;
#[cfg(unix)]
use database::database::DatabaseCreateError;
use diagnostics::diagnostics_manager::DiagnosticsManager;
use options::MvccCleanupStrategy;
use storage::durability_client::WALClient;
use test_utils::{create_tmp_dir, create_tmp_storage_dir, init_logging};
#[cfg(unix)]
use test_utils_database::PausedDatabase;
use test_utils_database::manager;
use test_utils_storage::create_rocks_resources;

#[test]
fn create_delete_database() {
    init_logging();
    let database_path = create_tmp_storage_dir();
    let diagnostics_manager = Arc::new(DiagnosticsManager::new_disabled());
    let resources = create_rocks_resources();
    let db_result = Database::<WALClient>::open(
        &database_path.join("create_delete"),
        &diagnostics_manager,
        &resources,
        MvccCleanupStrategy::Disabled,
    );
    assert!(db_result.is_ok(), "{:?}", db_result.unwrap_err());
    let db = db_result.unwrap();
    let delete_result = db.delete();
    assert!(delete_result.is_ok());
}

#[test]
fn prepare_for_writes_iterates_every_loaded_database() {
    init_logging();
    let data_dir = create_tmp_dir("prepare_for_writes");
    let dbm = manager(&data_dir);
    for name in ["alpha", "beta", "gamma"] {
        dbm.put_database_unrestricted(name).expect("put_database");
    }

    dbm.prepare_for_writes().expect("prepare_for_writes on freshly created databases must succeed");

    for name in ["alpha", "beta", "gamma"] {
        let db = dbm.database_unrestricted(name).expect("database still resolvable");
        assert_eq!(db.name(), name);
    }
}

#[cfg(unix)]
#[test]
fn other_databases_are_readable_while_one_is_being_created() {
    init_logging();
    let data_dir = create_tmp_dir("create_beside_reads");
    let scratch_dir = create_tmp_dir("create_beside_reads_scratch");
    let dbm = manager(&data_dir);
    dbm.put_database("ready").unwrap();

    let paused = PausedDatabase::place(&data_dir, &scratch_dir, "slow");
    thread::scope(|scope| {
        let create = scope.spawn(|| dbm.put_database("slow"));
        let opening = paused.wait_until_opening();
        let (sender, receiver) = mpsc::channel();
        let reader = dbm.clone();
        scope.spawn(move || {
            sender.send((
                reader.database("ready").is_some(),
                reader.database("slow").is_some(),
                reader.database_names(),
            ))
        });
        // Waited out only when the test fails.
        let seen = receiver.recv_timeout(Duration::from_secs(10));
        opening.resume();
        create.join().unwrap().unwrap();
        assert_eq!(seen, Ok((true, false, vec!["ready".to_owned()])));
    });
    assert!(dbm.database("slow").is_some());
}

#[cfg(unix)]
#[test]
fn requests_for_a_name_being_created_see_the_created_database() {
    init_logging();
    let data_dir = create_tmp_dir("create_same_name");
    let scratch_dir = create_tmp_dir("create_same_name_scratch");
    let dbm = manager(&data_dir);

    let paused = PausedDatabase::place(&data_dir, &scratch_dir, "slow");
    thread::scope(|scope| {
        let create = scope.spawn(|| dbm.put_database("slow"));
        let opening = paused.wait_until_opening();
        let create_again = scope.spawn(|| dbm.put_database("slow"));
        let import = scope.spawn(|| dbm.prepare_imported_database("slow".to_owned()).map(drop));
        opening.resume();
        create.join().unwrap().unwrap();
        create_again.join().unwrap().unwrap();
        assert!(matches!(*import.join().unwrap().unwrap_err(), DatabaseCreateError::AlreadyExists { .. }));
    });

    let paused = PausedDatabase::place(&data_dir, &scratch_dir, "deleted");
    thread::scope(|scope| {
        let create = scope.spawn(|| dbm.put_database("deleted"));
        let opening = paused.wait_until_opening();
        let delete = scope.spawn(|| dbm.delete_database("deleted"));
        opening.resume();
        create.join().unwrap().unwrap();
        delete.join().unwrap().unwrap();
    });
    assert!(dbm.database("deleted").is_none());
    assert!(!data_dir.join("deleted").exists());
}

#[cfg(unix)]
#[test]
fn failed_create_leaves_the_name_free() {
    init_logging();
    let data_dir = create_tmp_dir("create_failed");
    let scratch_dir = create_tmp_dir("create_failed_scratch");
    let dbm = manager(&data_dir);

    let paused = PausedDatabase::place(&data_dir, &scratch_dir, "broken");
    thread::scope(|scope| {
        let create = scope.spawn(|| dbm.put_database("broken"));
        paused.wait_until_opening().fail();
        create.join().unwrap().unwrap_err();
    });
    assert!(dbm.database("broken").is_none());

    fs::remove_dir_all(data_dir.join("broken")).unwrap();
    dbm.put_database("broken").expect("create after the failed one");
    assert!(dbm.database("broken").is_some());
}
