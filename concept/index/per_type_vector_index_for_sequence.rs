/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    fs,
    fs::File,
    io,
    path::PathBuf,
    slice,
    sync::{
        RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

use encoding::value::value_type::{VectorPrecision, VectorTypeParameters};
use usearch::{Index, IndexOptions, MetricKind, ScalarKind};

use super::vector_index::{VectorIndexError, cosine_distance};

/// Replaces the built-in float32 cosine, which overflows on a large norm, with `cosine_distance`.
/// The index file does not store a custom metric, so every index object needs this.
fn with_float64_cosine(mut index: Index) -> Index {
    let dimensions = index.dimensions();
    index.change_metric::<f32>(Box::new(move |a, b| {
        // SAFETY: usearch calls the metric with two vectors of the index's dimensions.
        let (a, b) = unsafe { (slice::from_raw_parts(a, dimensions), slice::from_raw_parts(b, dimensions)) };
        cosine_distance(a, b) as f32
    }));
    index
}

pub(super) struct PerTypeVectorIndexForSequence {
    hot_shard: RwLock<Index>,
    directory: PathBuf,
    dirty: AtomicBool,
    parameters: VectorTypeParameters,
}

impl PerTypeVectorIndexForSequence {
    pub(super) fn create(
        parameters: VectorTypeParameters,
        initial_capacity: usize,
        directory: PathBuf,
    ) -> Result<Self, VectorIndexError> {
        let dimensions = parameters.length as usize;
        let options = IndexOptions {
            dimensions,
            metric: MetricKind::Cos,
            quantization: match parameters.precision {
                VectorPrecision::Float32 => ScalarKind::F32,
            },
            connectivity: 0,
            expansion_add: 0,
            expansion_search: 0,
            multi: false,
        };
        let index = usearch::new_index(&options)
            .map(with_float64_cosine)
            .map_err(|err| VectorIndexError::IndexCreate { dimensions, reason: err.to_string() })?;
        index.reserve(initial_capacity).map_err(|err| VectorIndexError::IndexGrow { reason: err.to_string() })?;
        Ok(Self { hot_shard: RwLock::new(index), directory, dirty: AtomicBool::new(true), parameters })
    }

    pub(super) fn load(directory: PathBuf) -> io::Result<Self> {
        let path = directory.join(HOT_SHARD_FILE_NAME);
        let index = Index::restore(path.to_str().unwrap()).map(with_float64_cosine).map_err(|err| {
            io::Error::new(io::ErrorKind::InvalidData, format!("failed to load vector index {path:?}: {err}"))
        })?;
        let parameters = VectorTypeParameters::new(index.dimensions() as u16, VectorPrecision::Float32);
        Ok(Self { hot_shard: RwLock::new(index), directory, dirty: AtomicBool::new(false), parameters })
    }

    pub(super) fn get_parameters(&self) -> VectorTypeParameters {
        self.parameters
    }

    pub(super) fn insert_all(&self, vectors: &[(u64, Vec<f32>)]) -> Result<(), VectorIndexError> {
        let index = self.hot_shard.write().unwrap();
        for (key, vector) in vectors {
            self.insert(&index, *key, vector)?;
        }
        Ok(())
    }

    fn insert(&self, index: &Index, key: u64, vector: &[f32]) -> Result<(), VectorIndexError> {
        if index.contains(key) {
            return Ok(());
        }
        if index.size() >= index.capacity() {
            index
                .reserve((index.capacity() * 2).max(1024))
                .map_err(|err| VectorIndexError::IndexGrow { reason: err.to_string() })?;
        }
        index.add(key, vector).map_err(|err| VectorIndexError::IndexInsert { reason: err.to_string() })?;
        self.dirty.store(true, Ordering::Release);
        Ok(())
    }

    pub(super) fn search_by_approximate_nearest_neighbour(
        &self,
        reference_point: &[f32],
        count: usize,
    ) -> Result<Vec<(u64, f32)>, VectorIndexError> {
        let matches = self.hot_shard.read().unwrap().search(reference_point, count);
        let matches = matches.or_else(|_| self.hot_shard.write().unwrap().search(reference_point, count));
        let matches = matches.map_err(|err| VectorIndexError::IndexSearch { reason: err.to_string() })?;
        Ok(matches.keys.into_iter().zip(matches.distances).collect())
    }

    pub(super) fn get_value(&self, key: u64) -> Option<Vec<f32>> {
        let index = self.hot_shard.read().unwrap();
        let mut buffer = vec![0.0f32; index.dimensions()];
        let found = index.get(key, &mut buffer).unwrap_or_else(|err| panic!("failed to read vector from index: {err}"));
        (found > 0).then_some(buffer)
    }

    pub(super) fn get_count(&self) -> usize {
        self.hot_shard.read().unwrap().size()
    }

    pub(super) fn save(&self) -> io::Result<()> {
        if !self.dirty.swap(false, Ordering::Acquire) {
            return Ok(());
        }
        self.write_file().inspect_err(|_| self.dirty.store(true, Ordering::Release))
    }

    fn write_file(&self) -> io::Result<()> {
        fs::create_dir_all(&self.directory)?;
        let target = self.directory.join(HOT_SHARD_FILE_NAME);
        let staging = target.with_extension("tmp");
        let index = self.hot_shard.read().unwrap();
        index
            .save(staging.to_str().unwrap())
            .map_err(|err| io::Error::other(format!("failed to save vector index {target:?}: {err}")))?;
        File::options().write(true).open(&staging)?.sync_all()?;
        fs::rename(&staging, &target)?;
        durability::sync_directory(&self.directory)
    }
}

pub(super) const HOT_SHARD_FILE_NAME: &str = "hot.usearch";

#[cfg(test)]
mod test {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    const LENGTH: u16 = 2;
    const INITIAL_CAPACITY: usize = 16;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!("vector_index_for_sequence_{}_{id}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            Self(dir)
        }

        fn hot_file(&self) -> PathBuf {
            self.0.join(HOT_SHARD_FILE_NAME)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn parameters() -> VectorTypeParameters {
        VectorTypeParameters::new(LENGTH, VectorPrecision::Float32)
    }

    fn create(dir: &TempDir) -> PerTypeVectorIndexForSequence {
        PerTypeVectorIndexForSequence::create(parameters(), INITIAL_CAPACITY, dir.0.clone()).unwrap()
    }

    fn load(dir: &TempDir) -> PerTypeVectorIndexForSequence {
        PerTypeVectorIndexForSequence::load(dir.0.clone()).unwrap()
    }

    fn save(index: &PerTypeVectorIndexForSequence) {
        index.save().unwrap()
    }

    fn add(index: &PerTypeVectorIndexForSequence, instances: &[(u64, Vec<f32>)]) {
        index.insert_all(instances).unwrap()
    }

    fn find(index: &PerTypeVectorIndexForSequence, reference_point: &[f32], count: usize) -> Vec<u64> {
        let results = index.search_by_approximate_nearest_neighbour(reference_point, count).unwrap();
        results.into_iter().map(|(key, _)| key).collect()
    }

    // construction

    #[test]
    fn creating_new_has_no_instances() {
        let dir = TempDir::new();

        let index = create(&dir);

        assert_eq!(index.get_count(), 0);
        assert_eq!(index.get_value(1), None);
        assert!(find(&index, &[1.0, 0.0], 1).is_empty());
    }

    #[test]
    fn created_saved_and_reloaded_still_has_no_instances() {
        let dir = TempDir::new();
        save(&create(&dir));

        let loaded = load(&dir);

        assert_eq!(loaded.get_count(), 0);
    }

    #[test]
    fn instances_added_before_saving_are_there_after_reloading() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0]), (2, vec![0.0, 1.0])]);
        save(&index);

        let loaded = load(&dir);

        assert_eq!(loaded.get_count(), 2);
        assert_eq!(loaded.get_value(1), Some(vec![1.0, 0.0]));
        assert_eq!(loaded.get_value(2), Some(vec![0.0, 1.0]));
    }

    #[test]
    fn parameters_are_the_same_after_reloading() {
        let dir = TempDir::new();
        let index = create(&dir);
        save(&index);

        let loaded = load(&dir);

        assert_eq!(loaded.get_parameters(), index.get_parameters());
    }

    #[test]
    fn reloaded_index_accepts_more_instances_and_returns_them() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0])]);
        save(&index);
        let loaded = load(&dir);

        add(&loaded, &[(2, vec![0.0, 1.0])]);

        assert_eq!(loaded.get_count(), 2);
        assert_eq!(loaded.get_value(2), Some(vec![0.0, 1.0]));
        assert_eq!(find(&loaded, &[0.0, 1.0], 1), vec![2]);
    }

    #[test]
    fn instances_added_between_two_saves_are_there_after_reloading() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0])]);
        save(&index);
        add(&index, &[(2, vec![0.0, 1.0])]);
        save(&index);

        let loaded = load(&dir);

        assert_eq!(loaded.get_count(), 2);
        assert_eq!(loaded.get_value(1), Some(vec![1.0, 0.0]));
        assert_eq!(loaded.get_value(2), Some(vec![0.0, 1.0]));
    }

    #[test]
    fn saving_without_changes_since_the_last_save_writes_nothing() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0])]);
        save(&index);
        fs::remove_file(dir.hot_file()).unwrap();

        save(&index);

        assert!(!dir.hot_file().exists());
    }

    #[test]
    fn saving_after_a_change_since_the_last_save_writes_again() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0])]);
        save(&index);
        fs::remove_file(dir.hot_file()).unwrap();
        add(&index, &[(2, vec![0.0, 1.0])]);

        save(&index);

        assert_eq!(load(&dir).get_count(), 2);
    }

    // types

    #[test]
    fn get_parameters_returns_what_the_index_was_created_with() {
        let dir = TempDir::new();
        let index = create(&dir);

        let parameters = index.get_parameters();

        assert_eq!(parameters, VectorTypeParameters::new(LENGTH, VectorPrecision::Float32));
    }

    // adding instances

    #[test]
    fn adding_one_instance() {
        let dir = TempDir::new();
        let index = create(&dir);

        add(&index, &[(1, vec![1.0, 0.0])]);

        assert_eq!(index.get_count(), 1);
        assert_eq!(index.get_value(1), Some(vec![1.0, 0.0]));
    }

    #[test]
    fn adding_an_instance_of_the_wrong_length_is_rejected() {
        let dir = TempDir::new();
        let index = create(&dir);

        let result = index.insert_all(&[(1, vec![1.0, 0.0, 0.0])]);

        assert!(result.is_err());
        assert_eq!(index.get_count(), 0);
        assert_eq!(index.get_value(1), None);
    }

    #[test]
    fn adding_a_few_instances() {
        let dir = TempDir::new();
        let index = create(&dir);

        add(&index, &[(1, vec![1.0, 0.0]), (2, vec![0.0, 1.0]), (3, vec![1.0, 1.0])]);

        assert_eq!(index.get_count(), 3);
        assert_eq!(index.get_value(1), Some(vec![1.0, 0.0]));
        assert_eq!(index.get_value(2), Some(vec![0.0, 1.0]));
        assert_eq!(index.get_value(3), Some(vec![1.0, 1.0]));
    }

    #[test]
    fn adding_an_instance_that_is_already_there_changes_nothing() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0])]);

        add(&index, &[(1, vec![0.0, 1.0])]);

        assert_eq!(index.get_count(), 1);
        assert_eq!(index.get_value(1), Some(vec![1.0, 0.0]));
    }

    #[test]
    fn adding_more_instances_than_the_initial_capacity() {
        let dir = TempDir::new();
        let index = PerTypeVectorIndexForSequence::create(parameters(), 2, dir.0.clone()).unwrap();
        let instances: Vec<_> = (1..=10).map(|key| (key, vec![key as f32, 1.0])).collect();

        add(&index, &instances);

        assert_eq!(index.get_count(), 10);
        assert_eq!(index.get_value(10), Some(vec![10.0, 1.0]));
    }

    #[test]
    fn adding_a_batch_where_one_instance_is_incorrect_keeps_only_those_before_it() {
        let dir = TempDir::new();
        let index = create(&dir);

        let result = index.insert_all(&[(1, vec![1.0, 0.0]), (2, vec![1.0, 0.0, 0.0]), (3, vec![0.0, 1.0])]);

        assert!(result.is_err());
        assert_eq!(index.get_value(1), Some(vec![1.0, 0.0]));
        assert_eq!(index.get_value(2), None);
        assert_eq!(index.get_value(3), None);
    }

    // retrieving instances

    #[test]
    fn getting_an_instance() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0]), (2, vec![0.0, 1.0])]);

        let value = index.get_value(2);

        assert_eq!(value, Some(vec![0.0, 1.0]));
    }

    #[test]
    fn getting_an_instance_with_an_unknown_id_finds_nothing() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0])]);

        let value = index.get_value(2);

        assert_eq!(value, None);
    }

    #[test]
    fn finding_an_instance_with_ann() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0]), (2, vec![0.0, 1.0])]);

        let found = find(&index, &[0.9, 0.1], 1);

        assert_eq!(found, vec![1]);
    }

    #[test]
    fn finding_with_ann_when_there_are_no_instances_finds_nothing() {
        let dir = TempDir::new();
        let index = create(&dir);

        let found = find(&index, &[1.0, 0.0], 3);

        assert!(found.is_empty());
    }

    #[test]
    fn finding_with_ann_asking_for_fewer_instances_than_exist() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0]), (2, vec![1.0, 1.0]), (3, vec![0.0, 1.0])]);

        let found = find(&index, &[1.0, 0.1], 2);

        assert_eq!(found, vec![1, 2]);
    }

    #[test]
    fn finding_with_ann_asking_for_more_instances_than_exist() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0]), (2, vec![0.0, 1.0])]);

        let found = find(&index, &[1.0, 0.1], 10);

        assert_eq!(found, vec![1, 2]);
    }

    #[test]
    fn finding_with_ann_returns_the_nearest_first() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![0.0, 1.0]), (2, vec![1.0, 0.0]), (3, vec![1.0, 1.0])]);

        let results = index.search_by_approximate_nearest_neighbour(&[1.0, 0.1], 3).unwrap();

        assert_eq!(results.iter().map(|(key, _)| *key).collect::<Vec<_>>(), vec![2, 3, 1]);
        assert!(results.is_sorted_by(|(_, nearer), (_, farther)| nearer <= farther));
    }

    #[test]
    fn finding_with_ann_with_a_query_of_the_wrong_length_is_rejected() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0])]);

        let result = index.search_by_approximate_nearest_neighbour(&[1.0, 0.0, 0.0], 1);

        assert!(result.is_err());
    }

    #[test]
    fn counting_the_number_of_instances() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0]), (2, vec![0.0, 1.0]), (3, vec![1.0, 1.0])]);

        let count = index.get_count();

        assert_eq!(count, 3);
    }

    #[test]
    fn counting_when_there_are_no_instances() {
        let dir = TempDir::new();
        let index = create(&dir);

        let count = index.get_count();

        assert_eq!(count, 0);
    }

    #[test]
    fn counting_after_the_same_instance_is_added_twice() {
        let dir = TempDir::new();
        let index = create(&dir);
        add(&index, &[(1, vec![1.0, 0.0])]);
        add(&index, &[(1, vec![1.0, 0.0])]);

        let count = index.get_count();

        assert_eq!(count, 1);
    }

    // concurrency

    #[test]
    fn adding_and_finding_instances_at_the_same_time() {
        const ADDED_BEFORE: u64 = 500;
        const ADDED_PER_THREAD: u64 = 50;
        let dir = TempDir::new();
        let index = create(&dir);
        let vector_for = |key: u64| vec![(key as f32).sin(), (key as f32).cos()];
        let before: Vec<_> = (0..ADDED_BEFORE).map(|key| (key, vector_for(key))).collect();
        add(&index, &before);
        let threads = 8 * std::thread::available_parallelism().unwrap().get() as u64;
        let start = std::sync::Barrier::new(threads as usize);

        std::thread::scope(|scope| {
            for thread in 0..threads {
                let (index, start) = (&index, &start);
                scope.spawn(move || {
                    start.wait();
                    for i in 0..ADDED_PER_THREAD {
                        let key = ADDED_BEFORE + thread * ADDED_PER_THREAD + i;
                        assert_eq!(find(index, &vector_for(key + 7), 10).len(), 10);
                        add(index, &[(key, vector_for(key))]);
                    }
                });
            }
        });

        assert_eq!(index.get_count() as u64, ADDED_BEFORE + threads * ADDED_PER_THREAD);
    }
}
