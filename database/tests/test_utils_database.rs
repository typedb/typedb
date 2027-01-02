/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#[cfg(unix)]
use std::{
    fs::{self, File},
    io::Write,
    path::PathBuf,
    process::Command,
};
use std::{path::Path, sync::Arc};

use database::{
    Database,
    database_manager::{DatabaseManager, ImportOwnership},
};
use diagnostics::diagnostics_manager::DiagnosticsManager;
use options::{MvccCleanupStrategy, byte_size::ByteSize};
use storage::durability_client::WALClient;

pub fn manager_with_import_ownership(storage_dir: &Path, import_ownership: ImportOwnership) -> Arc<DatabaseManager> {
    DatabaseManager::new(
        storage_dir,
        Arc::new(DiagnosticsManager::new_disabled()),
        ByteSize::mb(64),
        ByteSize::mb(64),
        import_ownership,
        MvccCleanupStrategy::Disabled,
    )
    .unwrap()
}

pub fn manager(storage_dir: &Path) -> Arc<DatabaseManager> {
    manager_with_import_ownership(storage_dir, ImportOwnership::Exclusive)
}

pub fn create_db(storage_dir: &Path, db_name: &str) -> (Arc<DatabaseManager>, Arc<Database<WALClient>>) {
    let dbm = manager(storage_dir);
    dbm.put_database(db_name).unwrap();
    let database = dbm.database(db_name).unwrap();
    (dbm, database)
}

pub fn open_db(storage_dir: &Path, db_name: &str) -> (Arc<DatabaseManager>, Arc<Database<WALClient>>) {
    let dbm = manager(storage_dir);
    let database = dbm.database(db_name).unwrap();
    (dbm, database)
}

/// A database directory that `put_database` adopts, but cannot finish opening until `resume`: its
/// properties file is a named pipe, so reading it waits for the test to write to it.
#[cfg(unix)]
pub struct PausedDatabase {
    properties_path: PathBuf,
    properties: Vec<u8>,
}

#[cfg(unix)]
impl PausedDatabase {
    /// Call after the manager of `data_dir` has started, or the manager opens the database itself.
    pub fn place(data_dir: &Path, scratch_dir: &Path, name: &str) -> Self {
        drop(create_db(scratch_dir, name));
        let path = data_dir.join(name);
        fs::rename(scratch_dir.join(name), &path).unwrap();
        let properties_path = path.join("properties.yml");
        let properties = fs::read(&properties_path).unwrap();
        fs::remove_file(&properties_path).unwrap();
        assert!(Command::new("mkfifo").arg(&properties_path).status().unwrap().success());
        Self { properties_path, properties }
    }

    /// Returns once the database is being opened: a pipe opens for writing only when it has a reader.
    pub fn wait_until_opening(self) -> OpeningDatabase {
        let pipe = File::options().write(true).open(&self.properties_path).unwrap();
        OpeningDatabase { pipe, properties: self.properties }
    }
}

#[cfg(unix)]
pub struct OpeningDatabase {
    pipe: File,
    properties: Vec<u8>,
}

#[cfg(unix)]
impl OpeningDatabase {
    pub fn resume(mut self) {
        self.pipe.write_all(&self.properties).unwrap();
    }

    pub fn fail(mut self) {
        self.pipe.write_all(b"not properties").unwrap();
    }
}
