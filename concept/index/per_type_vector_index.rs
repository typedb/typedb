/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{collections::BTreeMap, fmt, fs, io, path::Path, sync::Arc};

use encoding::value::value_type::VectorTypeParameters;
use storage::sequence_number::SequenceNumber;

use super::{per_type_vector_index_for_sequence::PerTypeVectorIndexForSequence, vector_index::VectorIndexError};

#[derive(Clone)]
pub(super) struct PerTypeVectorIndex {
    directory: Arc<Path>,
    indices: Arc<BTreeMap<SequenceNumber, Arc<PerTypeVectorIndexForSequence>>>,
}

impl PerTypeVectorIndex {
    pub(super) fn create(directory: &Path) -> Self {
        Self { directory: directory.into(), indices: Arc::default() }
    }

    pub(super) fn load(directory: &Path) -> io::Result<Self> {
        let mut indices = BTreeMap::new();
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let Some(start) = entry.file_name().to_str().and_then(|name| name.parse::<u64>().ok()) else { continue };
            indices.insert(SequenceNumber::new(start), Arc::new(PerTypeVectorIndexForSequence::load(entry.path())?));
        }
        Ok(Self { directory: directory.into(), indices: Arc::new(indices) })
    }

    /// Recovery replays commits that a checkpoint already holds, so the index of a replayed commit is kept as it is.
    pub(super) fn new_at_sequence_if_not_exists(
        &mut self,
        parameters: VectorTypeParameters,
        sequence_number: SequenceNumber,
    ) -> Result<(), VectorIndexError> {
        if !self.indices.contains_key(&sequence_number) {
            let directory = self.directory.join(sequence_number.number().to_string());
            let index = PerTypeVectorIndexForSequence::create(parameters, INITIAL_CAPACITY, directory)?;
            Arc::make_mut(&mut self.indices).insert(sequence_number, Arc::new(index));
        }
        Ok(())
    }

    /// The index that started at `sequence_number`, or else the last one that started before it.
    pub(super) fn get(&self, sequence_number: SequenceNumber) -> Option<&PerTypeVectorIndexForSequence> {
        self.indices.range(..=sequence_number).next_back().map(|(_, index)| &**index)
    }

    pub(super) fn save(&self) -> io::Result<()> {
        self.indices.values().try_for_each(|index| index.save())
    }
}

const INITIAL_CAPACITY: usize = 1024;

impl fmt::Debug for PerTypeVectorIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.indices.iter().map(|(start, index)| (start, index.get_count()))).finish()
    }
}

#[cfg(test)]
mod test {
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use encoding::value::value_type::VectorPrecision;

    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!("per_type_vector_index_{}_{id}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn parameters(length: u16) -> VectorTypeParameters {
        VectorTypeParameters::new(length, VectorPrecision::Float32)
    }

    fn at(sequence_number: u64) -> SequenceNumber {
        SequenceNumber::new(sequence_number)
    }

    fn create(dir: &TempDir) -> PerTypeVectorIndex {
        PerTypeVectorIndex::create(&dir.0)
    }

    fn add_sequence(index: &mut PerTypeVectorIndex, length: u16, sequence_number: u64) {
        index.new_at_sequence_if_not_exists(parameters(length), at(sequence_number)).unwrap()
    }

    fn add_instance(index: &PerTypeVectorIndex, sequence_number: u64, key: u64, vector: Vec<f32>) {
        index.get(at(sequence_number)).unwrap().insert_batch(&[(key, vector)]).unwrap()
    }

    fn save_and_load(index: &PerTypeVectorIndex, dir: &TempDir) -> PerTypeVectorIndex {
        index.save().unwrap();
        PerTypeVectorIndex::load(&dir.0).unwrap()
    }

    /// Tells the sequences of a test apart, as each is given a vector length of its own.
    fn length_at(index: &PerTypeVectorIndex, sequence_number: u64) -> Option<u16> {
        index.get(at(sequence_number)).map(|sequence| sequence.get_type_parameters().length)
    }

    /// One sequence of length 2 that starts at 10, and one of length 3 that starts at 50.
    fn create_with_two_sequences(dir: &TempDir) -> PerTypeVectorIndex {
        let mut index = create(dir);
        add_sequence(&mut index, 2, 10);
        add_sequence(&mut index, 3, 50);
        index
    }

    // construction

    #[test]
    fn creating_new_has_no_sequence_at_any_sequence_number() {
        let dir = TempDir::new();

        let index = create(&dir);

        assert!(index.get(at(0)).is_none());
        assert!(index.get(SequenceNumber::MAX).is_none());
    }

    #[test]
    fn a_sequence_added_before_saving_is_there_after_reloading_with_the_same_parameters() {
        let dir = TempDir::new();
        let mut index = create(&dir);
        add_sequence(&mut index, 3, 10);

        let loaded = save_and_load(&index, &dir);

        assert_eq!(loaded.get(at(10)).map(|sequence| sequence.get_type_parameters()), Some(parameters(3)));
    }

    #[test]
    fn two_sequences_added_before_saving_are_each_at_their_own_sequence_number_after_reloading() {
        let dir = TempDir::new();
        let index = create_with_two_sequences(&dir);

        let loaded = save_and_load(&index, &dir);

        assert_eq!(length_at(&loaded, 9), None);
        assert_eq!(length_at(&loaded, 10), Some(2));
        assert_eq!(length_at(&loaded, 49), Some(2));
        assert_eq!(length_at(&loaded, 50), Some(3));
    }

    #[test]
    fn instances_added_to_a_sequence_before_saving_are_there_after_reloading() {
        let dir = TempDir::new();
        let mut index = create(&dir);
        add_sequence(&mut index, 2, 10);
        add_instance(&index, 10, 1, vec![1.0, 0.0]);
        add_instance(&index, 12, 2, vec![0.0, 1.0]);

        let loaded = save_and_load(&index, &dir);

        let sequence = loaded.get(at(10)).unwrap();
        assert_eq!(sequence.get_count(), 2);
        assert_eq!(sequence.get_value(1), Some(vec![1.0, 0.0]));
        assert_eq!(sequence.get_value(2), Some(vec![0.0, 1.0]));
    }

    #[test]
    fn a_sequence_added_after_reloading_is_there_next_to_the_old_one() {
        let dir = TempDir::new();
        let mut index = create(&dir);
        add_sequence(&mut index, 2, 10);
        let mut loaded = save_and_load(&index, &dir);

        add_sequence(&mut loaded, 3, 50);

        assert_eq!(length_at(&loaded, 49), Some(2));
        assert_eq!(length_at(&loaded, 50), Some(3));
    }

    // sequence management

    #[test]
    fn adding_a_sequence_makes_get_at_its_sequence_number_return_it_with_the_given_parameters() {
        let dir = TempDir::new();
        let mut index = create(&dir);

        add_sequence(&mut index, 3, 10);

        assert_eq!(index.get(at(10)).map(|sequence| sequence.get_type_parameters()), Some(parameters(3)));
    }

    #[test]
    fn get_before_the_first_sequence_returns_none() {
        let dir = TempDir::new();
        let index = create_with_two_sequences(&dir);

        let found = length_at(&index, 9);

        assert_eq!(found, None);
    }

    #[test]
    fn get_exactly_at_the_start_of_a_sequence_returns_that_one() {
        let dir = TempDir::new();
        let index = create_with_two_sequences(&dir);

        let (first, second) = (length_at(&index, 10), length_at(&index, 50));

        assert_eq!(first, Some(2));
        assert_eq!(second, Some(3));
    }

    #[test]
    fn get_between_two_starts_returns_the_earlier_one() {
        let dir = TempDir::new();
        let index = create_with_two_sequences(&dir);

        let (just_after_the_first, just_before_the_second) = (length_at(&index, 11), length_at(&index, 49));

        assert_eq!(just_after_the_first, Some(2));
        assert_eq!(just_before_the_second, Some(2));
    }

    #[test]
    fn get_after_the_last_start_returns_the_last_one() {
        let dir = TempDir::new();
        let index = create_with_two_sequences(&dir);

        let found = index.get(SequenceNumber::MAX).map(|sequence| sequence.get_type_parameters().length);

        assert_eq!(found, Some(3));
    }

    #[test]
    fn two_sequences_with_different_parameters_each_return_their_own() {
        let dir = TempDir::new();
        let index = create_with_two_sequences(&dir);

        let first = index.get(at(10)).unwrap().get_type_parameters();
        let second = index.get(at(50)).unwrap().get_type_parameters();

        assert_eq!(first, parameters(2));
        assert_eq!(second, parameters(3));
    }

    #[test]
    fn instances_added_to_one_sequence_are_not_found_in_the_other() {
        let dir = TempDir::new();
        let mut index = create(&dir);
        add_sequence(&mut index, 2, 10);
        add_sequence(&mut index, 2, 50);

        add_instance(&index, 10, 1, vec![1.0, 0.0]);
        add_instance(&index, 50, 2, vec![0.0, 1.0]);

        let (first, second) = (index.get(at(10)).unwrap(), index.get(at(50)).unwrap());
        assert_eq!(first.get_value(1), Some(vec![1.0, 0.0]));
        assert_eq!(first.get_value(2), None);
        assert_eq!(second.get_value(2), Some(vec![0.0, 1.0]));
        assert_eq!(second.get_value(1), None);
    }

    #[test]
    fn adding_a_sequence_that_already_exists_changes_nothing() {
        let dir = TempDir::new();
        let mut index = create(&dir);
        add_sequence(&mut index, 2, 10);
        add_instance(&index, 10, 1, vec![1.0, 0.0]);

        add_sequence(&mut index, 2, 10);

        let sequence = index.get(at(10)).unwrap();
        assert_eq!(sequence.get_count(), 1);
        assert_eq!(sequence.get_value(1), Some(vec![1.0, 0.0]));
    }

    // concurrency

    #[test]
    fn adding_and_finding_instances_through_get_at_the_same_time() {
        const ADDED_BEFORE: u64 = 500;
        const ADDED_PER_THREAD: u64 = 50;
        let dir = TempDir::new();
        let mut index = create(&dir);
        add_sequence(&mut index, 2, 10);
        let vector_for = |key: u64| vec![(key as f32).sin(), (key as f32).cos()];
        for key in 0..ADDED_BEFORE {
            add_instance(&index, 10, key, vector_for(key));
        }
        let threads = 8 * std::thread::available_parallelism().unwrap().get() as u64;
        let start = std::sync::Barrier::new(threads as usize);

        std::thread::scope(|scope| {
            for thread in 0..threads {
                let (index, start) = (&index, &start);
                scope.spawn(move || {
                    start.wait();
                    for i in 0..ADDED_PER_THREAD {
                        let key = ADDED_BEFORE + thread * ADDED_PER_THREAD + i;
                        let sequence = index.get(at(10 + key)).unwrap();
                        let found = sequence.search_by_approximate_nearest_neighbour(&vector_for(key + 7), 10);
                        assert_eq!(found.unwrap().len(), 10);
                        add_instance(index, 10 + key, key, vector_for(key));
                    }
                });
            }
        });

        assert_eq!(index.get(at(10)).unwrap().get_count() as u64, ADDED_BEFORE + threads * ADDED_PER_THREAD);
    }
}
