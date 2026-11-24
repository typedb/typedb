/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#![deny(unused_must_use)]
#![deny(elided_lifetimes_in_paths)]
#![allow(clippy::module_inception)]
#![allow(clippy::collapsible_if, reason = "usually false positives that would hurt readability")]

use std::{
    collections::BTreeMap,
    convert::identity,
    error::Error,
    fs, io,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread::sleep,
    time::Duration,
};

use ::error::{TypeDBError, typedb_error};
use bytes::{Bytes, byte_array::ByteArray};
use durability::DurabilitySequenceNumber;
use fail_point::{
    COMMIT_APPLIED_WITHOUT_PERSISTING_STATUS, COMMIT_DATA_UNSYNC_IN_WAL, COMMIT_REJECTED_WITHOUT_PERSISTING_STATUS,
    STORAGE_DELETED_KEYSPACES_BUT_NOT_WAL, STORAGE_EMPTY_STORAGE_DIR, STORAGE_MISSING_STORAGE_DIR, fail_point,
};
use isolation_manager::IsolationConflict;
use iterator::MVCCReadError;
use keyspace::KeyspaceDeleteError;
use lending_iterator::{LendingIterator, Peekable, higher_order::Hkt};
use logger::result::ResultExt;
use resource::{
    constants::{
        snapshot::{BUFFER_KEY_INLINE, BUFFER_VALUE_INLINE},
        storage::WATERMARK_WAIT_INTERVAL_MICROSECONDS,
    },
    profile::{CommitProfile, StorageCounters},
};
use rocksdb::WriteBatch;
use tracing::{debug, error, trace};
use versioning::ExtendableVersion;

use crate::{
    durability_client::{DurabilityClient, DurabilityClientError},
    error::{MVCCStorageError, MVCCStorageErrorKind},
    isolation_manager::{IsolationManager, ValidatedCommit},
    iterator::{MVCCResolvedRangeIterator, MVCCVisibleRangeIterator},
    key_range::KeyRange,
    key_value::{StorageKey, StorageKeyArray, StorageKeyReference},
    keyspace::{
        IteratorPool, Keyspace, KeyspaceError, KeyspaceId, KeyspaceOpenError, KeyspaceSet, Keyspaces,
        iterator::KeyspaceRangeIterator, rocks_resources::RocksResources,
    },
    record::{CommitRecord, LegacyCommitRecordV1, StatusRecord},
    recovery::{
        checkpoint::{CheckpointCreateError, CheckpointLoadError, CheckpointReader, CheckpointWriter, StorageMetadata},
        commit_recovery::{StorageRecoveryError, apply_recovered, load_commit_data_from},
    },
    sequence_number::SequenceNumber,
    snapshot::{
        CommittableSnapshot, DurablyPersistedCommit, ReadSnapshot, SchemaSnapshot, WriteSnapshot,
        snapshot_id::SnapshotId,
        write::{KnownToExist, PutAction, Write},
    },
};

pub mod durability_client;
pub mod error;
pub mod isolation_manager;
pub mod iterator;
pub mod key_range;
pub mod key_value;
pub mod keyspace;
pub mod properties;
pub mod record;
pub mod recovery;
pub mod sequence_number;
pub mod snapshot;
mod write_batches;

#[derive(Debug)]
pub struct MVCCStorage<Durability> {
    name: Arc<str>,
    path: PathBuf,
    keyspaces: Keyspaces,
    durability_client: Durability,
    isolation_manager: IsolationManager,
    highest_committed_snapshot: AtomicU64,
    earliest_uncleaned: AtomicU64,
}

impl<Durability> MVCCStorage<Durability> {
    pub const STORAGE_DIR_NAME: &'static str = "storage";

    pub fn create<KS: KeyspaceSet>(
        name: impl AsRef<str>,
        path: &Path,
        mut durability_client: Durability,
        rocks_resources: &RocksResources,
    ) -> Result<Self, StorageOpenError>
    where
        Durability: DurabilityClient,
    {
        let storage_dir = path.join(Self::STORAGE_DIR_NAME);

        if storage_dir.exists() {
            return Err(StorageOpenError::StorageDirectoryExists { name: name.as_ref().to_owned(), path: storage_dir });
        }
        fs::create_dir_all(&storage_dir).map_err(|error| StorageOpenError::StorageDirectoryCreate {
            name: name.as_ref().to_owned(),
            source: Arc::new(error),
        })?;
        fail_point!(STORAGE_EMPTY_STORAGE_DIR);
        Self::register_durability_record_types(&mut durability_client);
        let keyspaces = Self::create_keyspaces::<KS>(name.as_ref(), &storage_dir, rocks_resources)?;

        let next_sequence_number = durability_client.current();
        let isolation_manager = IsolationManager::new(next_sequence_number);
        Ok(Self {
            name: Arc::<str>::from(name.as_ref()),
            path: storage_dir,
            durability_client,
            keyspaces,
            isolation_manager,
            highest_committed_snapshot: AtomicU64::new(next_sequence_number.number() - 1),
            earliest_uncleaned: AtomicU64::new(0),
        })
    }

    fn create_keyspaces<KS: KeyspaceSet>(
        name: impl AsRef<str>,
        storage_dir: &Path,
        rocks_resources: &RocksResources,
    ) -> Result<Keyspaces, StorageOpenError> {
        let keyspaces = Keyspaces::open::<KS>(&storage_dir, rocks_resources)
            .map_err(|err| StorageOpenError::KeyspaceOpen { name: name.as_ref().to_owned(), source: err })?;
        Ok(keyspaces)
    }

    pub fn load<KS: KeyspaceSet>(
        name: impl AsRef<str>,
        path: &Path,
        mut durability_client: Durability,
        checkpoint: &Option<CheckpointReader>,
        rocks_resources: &RocksResources,
    ) -> Result<Self, StorageOpenError>
    where
        Durability: DurabilityClient,
    {
        use StorageOpenError::{RecoverFromCheckpoint, RecoverFromDurability, StorageDirectoryRecreate};

        let name = name.as_ref();
        let storage_dir = path.join(Self::STORAGE_DIR_NAME);

        Self::register_durability_record_types(&mut durability_client);
        let (keyspaces, next_sequence_number, earliest_uncleaned) = if let Some(checkpoint) = checkpoint {
            checkpoint
                .recover_storage::<KS, _>(name, &storage_dir, &durability_client, rocks_resources)
                .map_err(|error| RecoverFromCheckpoint { name: name.to_owned(), typedb_source: error })?
        } else {
            if let Err(err) = fs::remove_dir_all(&storage_dir)
                && err.kind() != io::ErrorKind::NotFound
            {
                return Err(StorageDirectoryRecreate { name: name.to_owned(), source: Arc::new(err) });
            }
            fail_point!(STORAGE_MISSING_STORAGE_DIR);
            fs::create_dir_all(&storage_dir)
                .map_err(|err| StorageDirectoryRecreate { name: name.to_owned(), source: Arc::new(err) })?;
            fail_point!(STORAGE_EMPTY_STORAGE_DIR);
            let keyspaces = Self::create_keyspaces::<KS>(name, &storage_dir, rocks_resources)?;
            trace!("No checkpoint found, loading from WAL");
            let commits = load_commit_data_from(SequenceNumber::MIN.next(), &durability_client)
                .map_err(|err| RecoverFromDurability { name: name.to_owned(), typedb_source: err })?;
            let next_sequence_number = commits.keys().max().cloned().unwrap_or(SequenceNumber::MIN).next();
            apply_recovered(name, commits, &durability_client, &keyspaces)
                .map_err(|err| RecoverFromDurability { name: name.to_owned(), typedb_source: err })?;
            trace!("Finished applying commits from WAL.");
            (keyspaces, next_sequence_number, SequenceNumber::MIN)
        };

        let isolation_manager = IsolationManager::new(next_sequence_number);
        Ok(Self {
            name: Arc::<str>::from(name),
            path: storage_dir,
            durability_client,
            keyspaces,
            isolation_manager,
            highest_committed_snapshot: AtomicU64::new(next_sequence_number.number() - 1),
            earliest_uncleaned: AtomicU64::new(earliest_uncleaned.number()),
        })
    }

    fn register_durability_record_types(durability_client: &mut impl DurabilityClient) {
        durability_client.register_record_type::<LegacyCommitRecordV1>();
        durability_client.register_record_type::<CommitRecord>();
        durability_client.register_record_type::<StatusRecord>();
    }

    fn name(&self) -> Arc<str> {
        self.name.clone()
    }

    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    pub fn durability(&self) -> &Durability {
        &self.durability_client
    }

    pub fn durability_mut(&mut self) -> &mut Durability {
        &mut self.durability_client
    }

    pub fn open_snapshot_write(self: Arc<Self>) -> WriteSnapshot<Durability> {
        // guarantee external consistency: we always await the latest snapshots to finish
        let possible_sequence_number = self.highest_committed_snapshot();
        let open_sequence_number = self.wait_for_watermark(possible_sequence_number);
        WriteSnapshot::new_with_open_sequence_number(self, open_sequence_number)
    }

    pub fn open_snapshot_write_at(self: Arc<Self>, sequence_number: SequenceNumber) -> WriteSnapshot<Durability> {
        let current_watermark = self.snapshot_watermark();
        if sequence_number < current_watermark {
            // Opening a committable snapshot at a historical position is not supported.
            // The commit idempotency check (commit_record_exists) relies
            // on SnapshotIds to be unique for an open seqnum. With the current nature of
            // SnapshotIds, opening a write snapshot in the past can lead to SnapshotId collisions.
            todo!("Opening committable snapshots at historical positions is not supported");
        }
        // guarantee external consistency: await this sequence number to be behind the watermark
        self.wait_for_watermark(sequence_number);
        WriteSnapshot::new_with_open_sequence_number(self, sequence_number)
    }

    pub fn open_snapshot_read(self: Arc<Self>) -> ReadSnapshot<Durability> {
        // guarantee external consistency: we always await the latest snapshots to finish
        let possible_sequence_number = self.highest_committed_snapshot();
        let open_sequence_number = self.wait_for_watermark(possible_sequence_number);
        ReadSnapshot::new(self, open_sequence_number)
    }

    pub fn open_snapshot_read_at(self: Arc<Self>, sequence_number: SequenceNumber) -> ReadSnapshot<Durability> {
        self.wait_for_watermark(sequence_number);
        ReadSnapshot::new(self, sequence_number)
    }

    pub fn open_snapshot_schema(self: Arc<Self>) -> SchemaSnapshot<Durability> {
        // guarantee external consistency: we always await the latest snapshots to finish
        let possible_sequence_number = self.highest_committed_snapshot();
        let open_sequence_number = self.wait_for_watermark(possible_sequence_number);
        SchemaSnapshot::new_with_open_sequence_number(self, open_sequence_number)
    }

    fn wait_for_watermark(&self, target: SequenceNumber) -> SequenceNumber {
        // We can alternatively also block commits from returning until the watermark rises
        // See detailed analysis at https://github.com/typedb/typedb/pull/7254/
        let mut watermark = self.snapshot_watermark();
        while watermark < target {
            sleep(Duration::from_micros(WATERMARK_WAIT_INTERVAL_MICROSECONDS));
            watermark = self.snapshot_watermark();
        }
        watermark
    }

    pub(crate) fn snapshot_commit(
        &self,
        commit: DurablyPersistedCommit,
        commit_profile: &mut CommitProfile,
    ) -> Result<CommitData, StorageCommitError>
    where
        Durability: DurabilityClient,
    {
        use StorageCommitError::{Durability, Internal, Keyspace};

        let DurablyPersistedCommit { record, sequence_number, reader_guard } = commit;

        fail_point!(COMMIT_DATA_UNSYNC_IN_WAL);

        let sync_notifier = self.durability_client.request_sync();
        let validate_result = self.isolation_manager.validate_commit(sequence_number, record, &self.durability_client);
        drop(reader_guard);
        commit_profile.snapshot_isolation_validated();

        let result = match validate_result {
            Ok(ValidatedCommit::Write(write_batches, commit_record)) => {
                sync_notifier.recv().unwrap(); // Ensure WAL is persisted before inserting to the KV store
                // Write to the k-v store
                commit_profile.snapshot_durable_write_data_confirmed();

                self.keyspaces
                    .write(write_batches)
                    .map_err(|error| Keyspace { name: self.name.clone(), source: Arc::new(error) })?;
                commit_profile.snapshot_storage_written();

                fail_point!(COMMIT_APPLIED_WITHOUT_PERSISTING_STATUS);

                // Inform the isolation manager and increment the watermark
                self.isolation_manager
                    .applied(sequence_number)
                    .map_err(|error| Internal { name: self.name.clone(), source: Arc::new(error) })?;
                commit_profile.snapshot_isolation_manager_notified();

                Self::persist_commit_status(true, sequence_number, &self.durability_client)
                    .map_err(|error| Durability { name: self.name.clone(), typedb_source: error })?;
                commit_profile.snapshot_durable_write_commit_status_submitted();
                Ok(CommitData { sequence_number, record: commit_record })
            }
            Ok(ValidatedCommit::Conflict(conflict)) => {
                sync_notifier.recv().unwrap();
                commit_profile.snapshot_durable_write_data_confirmed();

                fail_point!(COMMIT_REJECTED_WITHOUT_PERSISTING_STATUS);

                Self::persist_commit_status(false, sequence_number, &self.durability_client)
                    .map_err(|error| Durability { name: self.name.clone(), typedb_source: error })?;
                commit_profile.snapshot_durable_write_commit_status_submitted();
                Err(StorageCommitError::Isolation { name: self.name.clone(), conflict })
            }
            Err(error) => {
                sync_notifier.recv().unwrap();
                commit_profile.snapshot_durable_write_data_confirmed();
                Err(Durability { name: self.name.clone(), typedb_source: error })
            }
        };

        self.update_highest_committed_snapshot(sequence_number);
        result
    }

    pub(crate) fn persist_commit_record(
        &self,
        snapshot: impl CommittableSnapshot<Durability>,
        commit_profile: &mut CommitProfile,
    ) -> Result<DurablyPersistedCommit, StorageCommitError>
    where
        Durability: DurabilityClient,
    {
        use StorageCommitError::{Durability, MVCCRead};

        self.set_initial_put_status(&snapshot, commit_profile.storage_counters())
            .map_err(|error| MVCCRead { name: self.name.clone(), source: error })?;
        commit_profile.snapshot_put_statuses_checked();

        let (reader_guard, record) = snapshot.into_commit_record();
        commit_profile.snapshot_commit_record_created();
        commit_profile.commit_size(record.operations().len());

        let sequence_number = self
            .durability_client
            .sequenced_write(&record)
            .map_err(|error| Durability { name: self.name.clone(), typedb_source: error })?;
        commit_profile.snapshot_durable_write_data_submitted();

        Ok(DurablyPersistedCommit { reader_guard, record, sequence_number })
    }

    fn set_initial_put_status(
        &self,
        snapshot: &impl CommittableSnapshot<Durability>,
        storage_counters: StorageCounters,
    ) -> Result<(), MVCCReadError>
    where
        Durability: DurabilityClient,
    {
        for buffer in snapshot.operations() {
            let writes = buffer.writes();
            let puts = writes.iter().filter_map(|(key, write)| match write {
                Write::Put { value, action, known_to_exist } => Some((key, value, action, *known_to_exist)),
                _ => None,
            });
            for (key, value, action, known_to_exist) in puts {
                let wrapped = StorageKeyReference::new_raw(buffer.keyspace_id, key);
                match known_to_exist {
                    KnownToExist::Exists => {
                        debug_assert!(
                            self.get::<BUFFER_VALUE_INLINE>(
                                snapshot.iterator_pool(),
                                wrapped,
                                snapshot.open_sequence_number(),
                                storage_counters.clone()
                            )
                            .is_ok_and(|opt| opt.is_some_and(|bytes| &bytes == value))
                        );
                        action.store(PutAction::Nop, Ordering::Release);
                    }
                    KnownToExist::Unknown => {
                        let byte_array = self.get::<BUFFER_VALUE_INLINE>(
                            snapshot.iterator_pool(),
                            wrapped,
                            snapshot.open_sequence_number(),
                            storage_counters.clone(),
                        )?;
                        let operation = match byte_array {
                            Some(stored) if &stored == value => PutAction::Nop,
                            Some(_) => PutAction::Overwrite,
                            None => PutAction::Insert,
                        };
                        action.store(operation, Ordering::Release);
                    }
                    KnownToExist::NonExistent => {
                        action.store(PutAction::Insert, Ordering::Release);
                    }
                }
            }
        }
        Ok(())
    }

    // WARNING: this method scans the whole WAL starting from the snapshot_id's sequence number.
    // WARNING: this method checks only the WAL, and records removed from the WAL will be missing.
    pub fn commit_record_exists(
        &self,
        open_sequence_number: DurabilitySequenceNumber,
        snapshot_id: SnapshotId,
    ) -> Result<bool, DurabilityClientError>
    where
        Durability: DurabilityClient,
    {
        for entry in self.durability_client.iter_sequenced_type_from::<CommitRecord>(open_sequence_number)? {
            let (_, iter_record) = entry?;
            if iter_record.snapshot_id() == snapshot_id && iter_record.open_sequence_number() == open_sequence_number {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn persist_commit_status(
        did_apply: bool,
        commit_sequence_number: SequenceNumber,
        durability_client: &Durability,
    ) -> Result<(), DurabilityClientError>
    where
        Durability: DurabilityClient,
    {
        durability_client.unsequenced_write(&StatusRecord::new(commit_sequence_number, did_apply))?;
        Ok(())
    }

    fn get_keyspace(&self, keyspace_id: KeyspaceId) -> &Keyspace {
        self.keyspaces.get(keyspace_id)
    }

    pub fn metadata(&self) -> StorageMetadata {
        StorageMetadata::new(
            self.snapshot_watermark(),
            SequenceNumber::new(self.earliest_uncleaned.load(Ordering::Relaxed)),
        )
    }

    pub fn checkpoint(&self, checkpoint: &CheckpointWriter) -> Result<(), CheckpointCreateError> {
        checkpoint.add_storage(&self.keyspaces, self.metadata())
    }

    pub fn delete_storage(self) -> Result<(), StorageDeleteError>
    where
        Durability: DurabilityClient,
    {
        use StorageDeleteError::{DirectoryDelete, DurabilityDelete, KeyspaceDelete};

        self.keyspaces.delete().map_err(|errs| KeyspaceDelete { name: self.name.clone(), errors: errs })?;

        fail_point!(STORAGE_DELETED_KEYSPACES_BUT_NOT_WAL);

        self.durability_client
            .delete_durability()
            .map_err(|err| DurabilityDelete { name: self.name.clone(), typedb_source: err })?;

        fail_point!(STORAGE_EMPTY_STORAGE_DIR);

        if self.path.exists() {
            std::fs::remove_dir_all(&self.path).map_err(|error| {
                error!("Failed to delete storage {}, received error: {}", self.name, error);
                DirectoryDelete { name: self.name.clone(), source: Arc::new(error) }
            })?;
        }

        Ok(())
    }

    pub fn get<'a, const INLINE_BYTES: usize>(
        &self,
        iterator_pool: &IteratorPool,
        key: impl Into<StorageKeyReference<'a>>,
        open_sequence_number: SequenceNumber,
        storage_counters: StorageCounters,
    ) -> Result<Option<ByteArray<INLINE_BYTES>>, MVCCReadError> {
        self.get_mapped(
            iterator_pool,
            key,
            open_sequence_number,
            |byte_ref| ByteArray::from(byte_ref),
            storage_counters,
        )
    }

    pub fn get_mapped<'a, 'pool, Mapper, V>(
        &self,
        iterator_pool: &IteratorPool,
        key: impl Into<StorageKeyReference<'a>>,
        open_sequence_number: SequenceNumber,
        mapper: Mapper,
        storage_counters: StorageCounters,
    ) -> Result<Option<V>, MVCCReadError>
    where
        Mapper: Fn(&[u8]) -> V,
    {
        let key = key.into();
        let mut iterator = self.iterate_range_visible(
            iterator_pool,
            &KeyRange::new_within(StorageKey::<0>::Reference(key), false),
            open_sequence_number,
            storage_counters,
        );
        loop {
            match iterator.next().transpose()? {
                None => return Ok(None),
                Some((k, v)) if k.bytes() == key.bytes() => return Ok(Some(mapper(v))),
                Some(_) => (),
            }
        }
    }

    pub fn iterate_all(
        self: Arc<Self>,
        open_sequence_number: SequenceNumber,
        storage_counters: StorageCounters,
    ) -> StorageIterator {
        StorageIterator::new(self, open_sequence_number, storage_counters)
    }

    pub(crate) fn iterate_range_visible<'this, const PS: usize>(
        &'this self,
        iterpool: &IteratorPool,
        range: &KeyRange<StorageKey<'this, PS>>,
        open_sequence_number: SequenceNumber,
        storage_counters: StorageCounters,
    ) -> MVCCVisibleRangeIterator {
        MVCCVisibleRangeIterator::new(self, iterpool, range, open_sequence_number, storage_counters)
    }

    fn highest_committed_snapshot(&self) -> SequenceNumber {
        SequenceNumber::new(self.highest_committed_snapshot.load(Ordering::SeqCst))
    }

    fn update_highest_committed_snapshot(&self, sequence_number: SequenceNumber) {
        self.highest_committed_snapshot.fetch_max(sequence_number.number(), Ordering::SeqCst);
    }

    pub fn snapshot_watermark(&self) -> SequenceNumber {
        self.isolation_manager.watermark()
    }

    // --- direct access to storage, bypassing MVCC and returning raw key/value pairs ---

    #[cfg(debug_assertions)] // put_raw is only used in tests, this will make typedb fail to compile in release if it's used anywhere in the binary
    pub fn put_raw(&self, key: StorageKeyReference<'_>, value: &Bytes<'_, BUFFER_VALUE_INLINE>) {
        // TODO: writes should always have to go through a transaction? Otherwise we have to WAL right here in a different path
        self.keyspaces
            .get(key.keyspace_id())
            .put(key.bytes(), value)
            .map_err(|e| MVCCStorageError {
                storage_name: self.name(),
                kind: MVCCStorageErrorKind::KeyspaceError {
                    source: Arc::new(e),
                    keyspace_name: self.keyspaces.get(key.keyspace_id()).name(),
                },
            })
            .unwrap_or_log()
    }

    pub fn get_raw_mapped<M, V>(&self, key: StorageKeyReference<'_>, mut mapper: M) -> Option<V>
    where
        M: FnMut(&[u8]) -> V,
    {
        self.keyspaces
            .get(key.keyspace_id())
            .get(key.bytes(), |value| mapper(value))
            .map_err(|e| MVCCStorageError {
                storage_name: self.name(),
                kind: MVCCStorageErrorKind::KeyspaceError {
                    source: Arc::new(e),
                    keyspace_name: self.keyspaces.get(key.keyspace_id()).name(),
                },
            })
            .unwrap_or_log() // TODO: unwrap_or_log may be incorrect: this could trigger if the DB is deleted for example?
    }

    pub fn get_prev_raw<M, T>(&self, key: StorageKeyReference<'_>, mut key_value_mapper: M) -> Option<T>
    where
        M: FnMut(&MVCCKey<'_>, &[u8]) -> T,
    {
        self.keyspaces
            .get(key.keyspace_id())
            .get_prev(key.bytes(), |raw_key, v| key_value_mapper(&MVCCKey::wrap_slice(raw_key), v))
    }

    pub fn iterate_keyspace_range<'this, const PREFIX_INLINE: usize>(
        &'this self,
        iterator_pool: &IteratorPool,
        range: KeyRange<StorageKey<'this, PREFIX_INLINE>>,
        storage_counters: StorageCounters,
    ) -> KeyspaceRangeIterator {
        self.keyspaces.get(range.start().get_value().keyspace_id()).iterate_range(
            iterator_pool,
            &range.map(|k| k.as_bytes(), |fixed| fixed),
            storage_counters,
        )
    }

    pub fn reset(&mut self) -> Result<(), StorageResetError>
    where
        Durability: DurabilityClient,
    {
        self.isolation_manager.reset();
        self.keyspaces
            .reset()
            .map_err(|err| StorageResetError::KeyspaceError { name: self.name.clone(), source: err })?;
        self.durability_client
            .reset()
            .map_err(|err| StorageResetError::Durability { name: self.name.clone(), typedb_source: err })?;
        Ok(())
    }

    pub fn earliest_possible_reader(&self) -> SequenceNumber {
        let watermark = self.isolation_manager.watermark();
        if let Some(earliest_reader) = self.isolation_manager.earliest_reader() {
            SequenceNumber::min(watermark, earliest_reader)
        } else {
            watermark
        }
    }

    pub fn earliest_uncleaned(&self) -> SequenceNumber {
        SequenceNumber::new(self.earliest_uncleaned.load(Ordering::Relaxed))
    }

    pub fn mvcc_cleanup(
        &self,
        cleanup_until: SequenceNumber,
        ranges: impl IntoIterator<
            Item = (StorageKey<'static, BUFFER_KEY_INLINE>, KeyRange<StorageKey<'static, BUFFER_KEY_INLINE>>),
        >,
    ) -> Result<(), StorageCleanupError> {
        let cleanup_until = SequenceNumber::min(cleanup_until, self.earliest_possible_reader());

        if self.earliest_uncleaned.load(Ordering::Relaxed) >= cleanup_until.number() {
            return Ok(());
        }

        let mut batches =
            BTreeMap::from_iter(self.keyspaces.iter().map(|keyspace| (keyspace.id(), WriteBatch::default())));

        let mut deleted_range_count = 0;
        let mut deleted_key_count = 0;

        for (prefix, range) in ranges {
            let keyspace_id = prefix.keyspace_id();
            let batch = batches.get_mut(&keyspace_id).unwrap_or_else(|| {
                panic!("Keyspace ID {keyspace_id} not found in write batches during cleanup! Keyspace mismatch?")
            });

            let mut it = self.get_keyspace(keyspace_id).iterate_range(
                &IteratorPool::new(),
                &range.map(StorageKey::as_bytes, identity),
                StorageCounters::DISABLED,
            );

            let mut delete_range_start: Option<MvccKeyByteArray> = None;
            let mut last_seen = None;
            while let Some(raw) = it.next() {
                let (k, _) =
                    raw.map_err(|err| StorageCleanupError::Keyspace { name: self.name.clone(), source: err })?;
                let mvcc_key = MVCCKey::wrap_slice(k);

                let overwritten =
                    mvcc_key.sequence_number() < cleanup_until && last_seen.as_deref() == Some(mvcc_key.key());
                let deleted = mvcc_key.sequence_number() <= cleanup_until && mvcc_key.operation().is_delete();

                if overwritten || deleted {
                    deleted_key_count += 1;
                    if delete_range_start.is_none() {
                        delete_range_start = Some(MvccKeyByteArray::copy(k));
                    }
                } else {
                    if let Some(start) = delete_range_start.take() {
                        deleted_range_count += 1;
                        batch.delete_range(&*start, k);
                    }
                }

                match &mut last_seen {
                    None => last_seen = Some(MvccKeyByteArray::copy(mvcc_key.key())),
                    Some(last_seen) => last_seen.set(mvcc_key.key()),
                }
            }

            if let Some(start) = delete_range_start.take() {
                deleted_range_count += 1;
                let mut end = match last_seen {
                    Some(last) => last,
                    None => {
                        debug_assert!(false, "in a delete range without having seen any keys!");
                        start.clone()
                    }
                };
                end.increment().ok();
                batch.delete_range(start, end);
            }
        }

        debug!("Deleted {deleted_key_count} keys across {deleted_range_count} ranges.");

        for (keyspace_id, batch) in batches {
            self.get_keyspace(keyspace_id)
                .write(batch)
                .map_err(|err| StorageCleanupError::Keyspace { name: self.name.clone(), source: err })?;
        }

        self.earliest_uncleaned.store(cleanup_until.number(), Ordering::Relaxed);
        Ok(())
    }

    pub fn estimate_size_in_bytes(&self) -> Result<u64, StorageOpenError> {
        self.keyspaces.estimate_size_in_bytes().map_err(|source| StorageOpenError::Keyspace { source })
    }

    pub fn estimate_key_count(&self) -> Result<u64, StorageOpenError> {
        self.keyspaces.estimate_key_count().map_err(|source| StorageOpenError::Keyspace { source })
    }

    #[cfg(not(debug_assertions))]
    pub fn benchmark_only_flush(&self) {
        self.keyspaces.iter().for_each(|ks| ks.benchmark_only_flush())
    }
}

pub struct StorageIterator {
    iterators: Vec<Peekable<MVCCResolvedRangeIterator>>,
    current_keyspace: usize,
}

impl StorageIterator {
    pub fn new<D>(
        storage: Arc<MVCCStorage<D>>,
        open_sequence_number: SequenceNumber,
        storage_counters: StorageCounters,
    ) -> Self {
        let iterators = storage
            .keyspaces
            .iter()
            .map(|ks| {
                Peekable::new(MVCCResolvedRangeIterator::new(
                    &storage,
                    &IteratorPool::new(),
                    &KeyRange::new_within(
                        StorageKey::Array(StorageKeyArray::new_raw(ks.id(), ByteArray::<0>::zeros(0))),
                        false,
                    ),
                    open_sequence_number,
                    storage_counters.clone(),
                ))
            })
            .collect();
        Self { iterators, current_keyspace: 0 }
    }
}

impl LendingIterator for StorageIterator {
    type Item<'a> = <MVCCResolvedRangeIterator as LendingIterator>::Item<'a>;

    fn next(&mut self) -> Option<Self::Item<'_>> {
        while self.iterators.get_mut(self.current_keyspace)?.peek().is_none() {
            self.current_keyspace += 1;
        }
        self.iterators.get_mut(self.current_keyspace)?.next()
    }
}

typedb_error! {
    pub StorageOpenError(component = "Storage open", prefix = "STO") {
        StorageDirectoryExists(1, "Failed to open database '{name}' in directory '{path:?}'", name: String, path: PathBuf),
        StorageDirectoryCreate(2, "Failed to create database '{name}'.", name: String, source: Arc<io::Error>),
        StorageDirectoryRecreate(3, "Failed to recreate database '{name}'.", name: String, source: Arc<io::Error>),

        DurabilityClientOpen(4, "Failed to open durability client for database '{name}'.", name: String, source: Arc<io::Error>),
        DurabilityClientRead(5, "Failed to read from durability client for database '{name}'.", name: String, typedb_source: DurabilityClientError),
        DurabilityClientWrite(6, "Failed to write to durability client for database '{name}'.", name: String, typedb_source: DurabilityClientError),

        KeyspaceOpen(7, "Failed to open keyspace '{name}'.", name: String, source: KeyspaceOpenError),
        Keyspace(8, "Failed to operate with keyspaces.", source: KeyspaceError),

        CheckpointCreate(9, "Failed to create checkpoint for database '{name}'.", name: String, source: CheckpointCreateError),

        RecoverFromCheckpoint(10, "Failed to recover from checkpoint for database '{name}'.", name: String, typedb_source: CheckpointLoadError),
        RecoverFromDurability(11, "Failed to recover from durability logs for database '{name}'.", name: String, typedb_source: StorageRecoveryError),

        StorageVersionTooOldForServer(12, "The database uses an older storage version ({database_version}) than the server supports ({server_version}).", server_version: ExtendableVersion, database_version: ExtendableVersion),
        StorageVersionTooNewForServer(13, "The database uses a newer storage version ({database_version}) than the server supports ({server_version}).", server_version: ExtendableVersion, database_version: ExtendableVersion),
    }
}

typedb_error! {
    pub StorageCommitError(component = "Storage commit", prefix = "STC") {
        Internal(1, "Commit in database '{name}' failed with internal error.", name: Arc<str>, source: Arc<dyn Error + Send + Sync + 'static>),
        Isolation(2, "Commit in database '{name}' failed with isolation conflict: {conflict}", name: Arc<str>, conflict: IsolationConflict),
        IO(3, "Commit in database '{name}' failed with I/O error'.", name: Arc<str>, source: Arc<io::Error>),
        MVCCRead(4, "Commit in database '{name}' failed due to failed read from MVCC storage layer.", name: Arc<str>, source: MVCCReadError),
        Keyspace(5, "Commit in database '{name}' failed due to a storage keyspace error.", name: Arc<str>, source: Arc<KeyspaceError>),
        Durability(6, "Commit in database '{name}' failed due to error in durability client.", name: Arc<str>, typedb_source: DurabilityClientError),
    }
}

impl StorageCommitError {
    pub fn is_isolation_conflict(error: &(dyn TypeDBError + Sync)) -> bool {
        let isolation = Self::Isolation { name: Arc::from(""), conflict: IsolationConflict::ExclusiveLock };
        let mut source = Some(error);
        while let Some(error) = source {
            if error.code() == isolation.code() {
                return true;
            }
            source = error.source_typedb_error();
        }
        false
    }
}

typedb_error! {
    pub StorageCleanupError(component = "Storage cleanup", prefix = "STP") {
        Internal(1, "Cleanup in database '{name}' failed with internal error.", name: Arc<str>, source: Arc<dyn Error + Send + Sync + 'static>),
        Keyspace(2, "Cleanup in database '{name}' failed due to a storage keyspace error.", name: Arc<str>, source: KeyspaceError),
    }
}

typedb_error! {
    pub StorageDeleteError(component = "Storage delete", prefix = "STD") {
        DurabilityDelete(1, "Deleting storage of database '{name}' failed partway while deleting durability records.", name: Arc<str>, typedb_source: DurabilityClientError),
        KeyspaceDelete(2, "Deleting storage of database '{name}' failed partway while deleting keyspaces: {errors:?}", name: Arc<str>, errors: Vec<KeyspaceDeleteError>),
        DirectoryDelete(3, "Deleting storage of database '{name}' failed partway while deleting directory.", name: Arc<str>, source: Arc<io::Error>),
    }
}

typedb_error! {
    pub StorageResetError(component = "Storage reset", prefix = "STR") {
        KeyspaceError(1, "Resetting storage of database '{name}' failed partway while resetting keyspace.", name: Arc<str>, source: KeyspaceError),
        Durability(2, "Resetting storage of database '{name}' failed partway while resetting durability records.", name: Arc<str>, typedb_source: DurabilityClientError),
    }
}

// byte array inline size can be adjusted to avoid allocation since these key are often short-lived
const MVCC_KEY_INLINE_SIZE: usize = 128;
type MvccKeyBytes<'a> = Bytes<'a, MVCC_KEY_INLINE_SIZE>;
type MvccKeyByteArray = ByteArray<MVCC_KEY_INLINE_SIZE>;

pub struct MVCCKeyArray {
    bytes: MvccKeyByteArray,
}

impl MVCCKeyArray {
    fn build(key: &[u8], sequence_number: SequenceNumber, storage_operation: StorageOperation) -> Self {
        let length = key.len() + SequenceNumber::serialised_len() + StorageOperation::serialised_len();
        let mut byte_array = ByteArray::zeros(length);
        let bytes = &mut *byte_array;

        let key_end = key.len();
        let sequence_number_end = key_end + SequenceNumber::serialised_len();
        let operation_end = sequence_number_end + StorageOperation::serialised_len();

        bytes[0..key_end].copy_from_slice(key);
        sequence_number.invert().serialise_be_into(&mut bytes[key_end..sequence_number_end]);
        bytes[sequence_number_end..operation_end].copy_from_slice(storage_operation.bytes());

        Self { bytes: byte_array }
    }

    fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// MVCC keys are made of three parts: the [KEY][SEQ][OP]
#[derive(Clone, Copy)]
pub struct MVCCKey<'bytes> {
    bytes: &'bytes [u8],
}

impl<'bytes> MVCCKey<'bytes> {
    const OPERATION_START_NEGATIVE_OFFSET: usize = StorageOperation::serialised_len();
    const SEQUENCE_NUMBER_START_NEGATIVE_OFFSET: usize =
        Self::OPERATION_START_NEGATIVE_OFFSET + SequenceNumber::serialised_len();

    /// Splits raw MVCC key bytes into their [KEY], [SEQ], and [OP] parts, borrowing the key from the bytes.
    #[inline]
    fn split(self) -> (&'bytes [u8], SequenceNumber, StorageOperation) {
        let (key, suffix) = self.bytes.split_at(self.bytes.len() - Self::SEQUENCE_NUMBER_START_NEGATIVE_OFFSET);
        let (inverse_sequence_number_bytes, operation_bytes) = suffix.split_at(SequenceNumber::serialised_len());
        let sequence_number = SequenceNumber::from_be_bytes(inverse_sequence_number_bytes).invert();
        (key, sequence_number, StorageOperation::from(operation_bytes))
    }

    fn wrap_slice(bytes: &'bytes [u8]) -> Self {
        Self { bytes }
    }

    // TODO: the only reason this is `pub` is the leak in ThingVertexGenerator::sync_from_storage.
    // It seems to be the only reason MVCCKey is `pub` at all.
    pub fn key(self) -> &'bytes [u8] {
        self.split().0
    }

    fn sequence_number(self) -> SequenceNumber {
        self.split().1
    }

    fn operation(self) -> StorageOperation {
        self.split().2
    }
}

enum StorageOperation {
    Insert,
    Delete,
}

impl StorageOperation {
    const BYTES: usize = 1;

    const fn bytes(&self) -> &[u8; Self::BYTES] {
        match self {
            Self::Insert => &[0x0],
            Self::Delete => &[0x1],
        }
    }

    const fn from(bytes: &[u8]) -> Self {
        match bytes {
            [0x0] => Self::Insert,
            [0x1] => Self::Delete,
            _ => panic!("Unrecognised storage operation bytes."),
        }
    }

    const fn serialised_len() -> usize {
        Self::BYTES
    }

    /// Returns `true` if the storage operation is [`Delete`].
    ///
    /// [`Delete`]: StorageOperation::Delete
    #[must_use]
    fn is_delete(&self) -> bool {
        matches!(self, Self::Delete)
    }
}

/// Resolved visibility of the MVCC key-value pair with explanation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MVCCVisibility {
    Future,
    Shadowed,
    Visible,
    Deleted,
}

/// MVCC-resolved key and value for the opening sequence number of the producing iterator.
pub struct MVCCResolvedKeyValue<'a> {
    key: StorageKeyReference<'a>,
    value: &'a [u8],
    visibility: MVCCVisibility,
}

impl Hkt for MVCCResolvedKeyValue<'static> {
    type HktSelf<'a> = MVCCResolvedKeyValue<'a>;
}

impl<'a> MVCCResolvedKeyValue<'a> {
    fn future(key: StorageKeyReference<'a>, value: &'a [u8]) -> Self {
        Self { key, value, visibility: MVCCVisibility::Future }
    }

    fn shadowed(key: StorageKeyReference<'a>, value: &'a [u8]) -> Self {
        Self { key, value, visibility: MVCCVisibility::Shadowed }
    }

    fn visible(key: StorageKeyReference<'a>, value: &'a [u8]) -> Self {
        Self { key, value, visibility: MVCCVisibility::Visible }
    }

    fn deleted(key: StorageKeyReference<'a>, value: &'a [u8]) -> Self {
        Self { key, value, visibility: MVCCVisibility::Deleted }
    }

    fn is_visible(&self) -> bool {
        self.visibility == MVCCVisibility::Visible
    }

    pub fn key(&self) -> StorageKeyReference<'a> {
        self.key
    }

    pub fn value(&self) -> &'a [u8] {
        self.value
    }

    pub fn visibility(&self) -> MVCCVisibility {
        self.visibility
    }
}

#[derive(Debug)]
pub struct CommitData {
    pub sequence_number: SequenceNumber,
    pub record: Arc<CommitRecord>,
}

#[cfg(test)]
mod tests {
    use bytes::byte_array::ByteArray;
    use diagnostics::metrics::FsyncMetrics;
    use durability::wal::WAL;
    use options::byte_size::ByteSize;
    use resource::profile::{CommitProfile, StorageCounters};
    use test_utils::{create_tmp_storage_dir, init_logging};

    use crate::{
        Arc, MVCCStorage, SnapshotId,
        durability_client::{DurabilityClient, WALClient},
        key_value::StorageKeyArray,
        keyspace::{IteratorPool, KeyspaceId, KeyspaceSet, Keyspaces, rocks_resources::RocksResources},
        record::{CommitRecord, CommitType, LegacyCommitRecordV1, StatusRecord},
        sequence_number::SequenceNumber,
        snapshot::{CommittableSnapshot, WriteSnapshot, buffer::OperationsBuffer},
        write_batches::WriteBatches,
    };

    fn create_rocks_resources() -> RocksResources {
        // Small but non-zero limits sufficient for unit tests.
        RocksResources::new(ByteSize::mb(64), ByteSize::mb(64))
    }

    macro_rules! test_keyspace_set {
        {$($variant:ident => $id:literal : $name: literal),* $(,)?} => {
            #[derive(Clone, Copy)]
            enum TestKeyspaceSet { $($variant),* }
            impl KeyspaceSet for TestKeyspaceSet {
                fn iter() -> impl Iterator<Item = Self> { [$(Self::$variant),*].into_iter() }
                fn id(&self) -> KeyspaceId {
                    match *self { $(Self::$variant => KeyspaceId($id)),* }
                }
                fn name(&self) -> &'static str {
                    match *self { $(Self::$variant => $name),* }
                }
                fn prefix_length(&self) -> Option<usize> {
                    None
                }
            }
        };
    }

    #[test]
    fn test_storage_recovery_from_partial_write() {
        test_keyspace_set! {
            PersistedKeyspace => 0: "write",
            FailedKeyspace => 1: "failed",
        }

        init_logging();
        let storage_path = create_tmp_storage_dir();
        let key_1 = StorageKeyArray::from((TestKeyspaceSet::PersistedKeyspace, b"hello"));
        let key_2 = StorageKeyArray::from((TestKeyspaceSet::FailedKeyspace, b"world"));

        let seq = {
            let mut full_operations = OperationsBuffer::new();
            full_operations.writes_in_mut(key_1.keyspace_id()).insert(key_1.byte_array().clone(), ByteArray::empty());
            full_operations.writes_in_mut(key_2.keyspace_id()).insert(key_2.byte_array().clone(), ByteArray::empty());

            let mut partial_operations = OperationsBuffer::new();
            partial_operations
                .writes_in_mut(key_1.keyspace_id())
                .insert(key_1.byte_array().clone(), ByteArray::empty());

            let mut durability_client =
                WALClient::new(WAL::create(storage_path.join(WAL::WAL_DIR_NAME), FsyncMetrics::disabled()).unwrap());
            durability_client.register_record_type::<LegacyCommitRecordV1>();
            durability_client.register_record_type::<CommitRecord>();
            let seq = durability_client
                .sequenced_write(&CommitRecord::new(
                    full_operations,
                    durability_client.previous(),
                    CommitType::Data,
                    SnapshotId::new(),
                ))
                .unwrap();

            let partial_commit = WriteBatches::from_operations(seq, &partial_operations);
            let resources = create_rocks_resources();
            let keyspaces = Keyspaces::open::<TestKeyspaceSet>(
                storage_path.join(MVCCStorage::<WALClient>::STORAGE_DIR_NAME),
                &resources,
            )
            .unwrap();
            keyspaces.write(partial_commit).unwrap();

            /* CRASH */

            seq
        };

        let mut durability_client =
            WALClient::new(WAL::load(storage_path.join(WAL::WAL_DIR_NAME), FsyncMetrics::disabled()).unwrap());
        durability_client.register_record_type::<LegacyCommitRecordV1>();
        durability_client.register_record_type::<CommitRecord>();
        let resources = create_rocks_resources();
        let storage = MVCCStorage::<WALClient>::load::<TestKeyspaceSet>(
            "storage",
            &storage_path,
            durability_client,
            &None,
            &resources,
        )
        .unwrap();
        assert_eq!(
            storage.get::<0>(&IteratorPool::new(), &key_2, seq, StorageCounters::DISABLED).unwrap().unwrap(),
            ByteArray::empty()
        );
    }

    #[test]
    fn test_storage_snapshot_id_search() {
        test_keyspace_set! {
            PersistedKeyspace => 0: "write",
            FailedKeyspace => 1: "failed",
        }

        init_logging();
        let mut profile = CommitProfile::disabled();

        let storage_path = create_tmp_storage_dir();
        let mut durability_client =
            WALClient::new(WAL::create(storage_path.join(WAL::WAL_DIR_NAME), FsyncMetrics::disabled()).unwrap());
        durability_client.register_record_type::<LegacyCommitRecordV1>();
        durability_client.register_record_type::<CommitRecord>();
        let resources = create_rocks_resources();
        let storage = Arc::new(
            MVCCStorage::<WALClient>::create::<TestKeyspaceSet>(
                "storage",
                &storage_path,
                durability_client,
                &resources,
            )
            .unwrap(),
        );

        // Parallel snapshot commits with the same open seqnum

        let key_1 = StorageKeyArray::from((TestKeyspaceSet::PersistedKeyspace, b"hello"));
        let mut snapshot1_operations = OperationsBuffer::new();
        snapshot1_operations.writes_in_mut(key_1.keyspace_id()).insert(key_1.byte_array().clone(), ByteArray::empty());
        let commit_record1 = CommitRecord::new(
            snapshot1_operations,
            storage.durability_client.previous(),
            CommitType::Data,
            SnapshotId::new(),
        );
        let snapshot_id1 = commit_record1.snapshot_id();
        let seqnum1 = commit_record1.open_sequence_number();

        let key_2 = StorageKeyArray::from((TestKeyspaceSet::PersistedKeyspace, b"world"));
        let mut snapshot2_operations = OperationsBuffer::new();
        snapshot2_operations.writes_in_mut(key_2.keyspace_id()).insert(key_2.byte_array().clone(), ByteArray::empty());
        let commit_record2 = CommitRecord::new(
            snapshot2_operations,
            storage.durability_client.previous(),
            CommitType::Data,
            SnapshotId::new(),
        );
        let snapshot_id2 = commit_record2.snapshot_id();
        let seqnum2 = commit_record2.open_sequence_number();

        assert!(!storage.commit_record_exists(seqnum1, snapshot_id1).unwrap());
        assert!(!storage.commit_record_exists(seqnum2, snapshot_id2).unwrap());
        WriteSnapshot::new_with_commit_record(storage.clone(), commit_record1).commit(&mut profile).unwrap();
        assert!(storage.commit_record_exists(seqnum1, snapshot_id1).unwrap());
        assert!(!storage.commit_record_exists(seqnum2, snapshot_id2).unwrap());

        WriteSnapshot::new_with_commit_record(storage.clone(), commit_record2).commit(&mut profile).unwrap();
        assert_eq!(seqnum1, seqnum2);
        assert!(storage.commit_record_exists(seqnum1, snapshot_id1).unwrap());
        assert!(storage.commit_record_exists(seqnum2, snapshot_id2).unwrap());

        // New seqnum, new Snapshot id

        let key_3 = StorageKeyArray::from((TestKeyspaceSet::PersistedKeyspace, b"!"));
        let mut snapshot3_operations = OperationsBuffer::new();
        snapshot3_operations.writes_in_mut(key_3.keyspace_id()).insert(key_3.byte_array().clone(), ByteArray::empty());
        let commit_record3 = CommitRecord::new(
            snapshot3_operations,
            storage.durability_client.previous(),
            CommitType::Schema,
            SnapshotId::new(),
        );
        let snapshot_id3 = commit_record3.snapshot_id();
        let seqnum3 = commit_record3.open_sequence_number();

        assert!(storage.commit_record_exists(seqnum1, snapshot_id1).unwrap());
        assert!(storage.commit_record_exists(seqnum2, snapshot_id2).unwrap());
        assert!(!storage.commit_record_exists(seqnum3, snapshot_id3).unwrap());

        WriteSnapshot::new_with_commit_record(storage.clone(), commit_record3).commit(&mut profile).unwrap();
        assert!(storage.commit_record_exists(seqnum1, snapshot_id1).unwrap());
        assert!(storage.commit_record_exists(seqnum2, snapshot_id2).unwrap());
        assert!(storage.commit_record_exists(seqnum3, snapshot_id3).unwrap());

        // New seqnum, duplicated Snapshot id

        let key_4 = StorageKeyArray::from((TestKeyspaceSet::PersistedKeyspace, b"!!"));
        let mut snapshot4_operations = OperationsBuffer::new();
        snapshot4_operations.writes_in_mut(key_4.keyspace_id()).insert(key_4.byte_array().clone(), ByteArray::empty());
        let commit_record4 = CommitRecord::new(
            snapshot4_operations,
            storage.durability_client.previous(),
            CommitType::Schema,
            snapshot_id2,
        );
        let snapshot_id4 = commit_record4.snapshot_id();
        let seqnum4 = commit_record4.open_sequence_number();

        assert_eq!(snapshot_id2, snapshot_id4);
        assert!(storage.commit_record_exists(seqnum1, snapshot_id1).unwrap());
        assert!(storage.commit_record_exists(seqnum2, snapshot_id2).unwrap());
        assert!(storage.commit_record_exists(seqnum3, snapshot_id3).unwrap());
        assert!(!storage.commit_record_exists(seqnum4, snapshot_id4).unwrap());

        WriteSnapshot::new_with_commit_record(storage.clone(), commit_record4).commit(&mut profile).unwrap();
        assert!(storage.commit_record_exists(seqnum1, snapshot_id1).unwrap());
        assert!(storage.commit_record_exists(seqnum2, snapshot_id2).unwrap());
        assert!(storage.commit_record_exists(seqnum3, snapshot_id3).unwrap());
        assert!(storage.commit_record_exists(seqnum4, snapshot_id4).unwrap());
    }

    #[test]
    fn test_mixed_legacy_and_current_commit_records() {
        test_keyspace_set! {
            TestKeyspace => 0: "test",
        }

        init_logging();
        let storage_path = create_tmp_storage_dir();

        let mut wal_client =
            WALClient::new(WAL::create(storage_path.join(WAL::WAL_DIR_NAME), FsyncMetrics::disabled()).unwrap());
        wal_client.register_record_type::<LegacyCommitRecordV1>();
        wal_client.register_record_type::<CommitRecord>();
        wal_client.register_record_type::<StatusRecord>();

        // Write legacy records (RECORD_TYPE=0) directly to WAL
        let key_legacy = StorageKeyArray::from((TestKeyspaceSet::TestKeyspace, b"legacy"));
        let mut legacy_ops = OperationsBuffer::new();
        legacy_ops.writes_in_mut(key_legacy.keyspace_id()).insert(key_legacy.byte_array().clone(), ByteArray::empty());
        let legacy_record = LegacyCommitRecordV1::new(legacy_ops, wal_client.previous(), CommitType::Data);
        let legacy_seqnum = wal_client.sequenced_write(&legacy_record).unwrap();

        // Load WAL back
        drop(wal_client);
        let mut wal_client =
            WALClient::new(WAL::load(storage_path.join(WAL::WAL_DIR_NAME), FsyncMetrics::disabled()).unwrap());
        wal_client.register_record_type::<LegacyCommitRecordV1>();
        wal_client.register_record_type::<CommitRecord>();
        wal_client.register_record_type::<StatusRecord>();

        // Write a new-format record
        let key_new = StorageKeyArray::from((TestKeyspaceSet::TestKeyspace, b"new"));
        let mut new_ops = OperationsBuffer::new();
        new_ops.writes_in_mut(key_new.keyspace_id()).insert(key_new.byte_array().clone(), ByteArray::empty());
        let new_snapshot_id = SnapshotId::new();
        let new_record = CommitRecord::new(new_ops, wal_client.previous(), CommitType::Data, new_snapshot_id);
        let new_seqnum = wal_client.sequenced_write(&new_record).unwrap();

        assert_ne!(legacy_seqnum, new_seqnum);

        // Read both record types back from WAL
        // Legacy records are read as LegacyCommitRecordV1 and can be converted
        let legacy_records: Vec<_> = wal_client
            .iter_sequenced_type_from::<LegacyCommitRecordV1>(SequenceNumber::MIN)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(legacy_records.len(), 1, "Expected exactly one legacy record");

        // New records are read as CommitRecord
        let new_records: Vec<_> = wal_client
            .iter_sequenced_type_from::<CommitRecord>(SequenceNumber::MIN)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(new_records.len(), 1, "Expected exactly one new-format record");
        assert_eq!(new_records[0].1.snapshot_id(), new_snapshot_id);

        // Legacy records convert to CommitRecord with UNSET snapshot_id
        let converted = CommitRecord::from(legacy_records.into_iter().next().unwrap().1);
        assert_eq!(converted.snapshot_id(), SnapshotId::UNSET);
    }
}
