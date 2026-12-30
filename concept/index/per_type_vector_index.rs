/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::BTreeMap,
    fmt, fs, io,
    path::{Path, PathBuf},
    sync::Arc,
};

use encoding::{graph::type_::vertex::TypeID, value::value_type::VectorTypeParameters};
use storage::sequence_number::SequenceNumber;

use super::{per_type_vector_index_for_sequence::PerTypeVectorIndexForSequence, vector_index::VectorIndexError};

#[derive(Clone)]
pub(super) struct PerTypeVectorIndex {
    type_id: TypeID,
    directory: Arc<Path>,
    indices: Arc<BTreeMap<SequenceNumber, Arc<PerTypeVectorIndexForSequence>>>,
}

impl PerTypeVectorIndex {
    pub(super) fn new(type_id: TypeID, directory: &Path) -> Self {
        Self { type_id, directory: directory.into(), indices: Arc::default() }
    }

    pub(super) fn load(type_id: TypeID, directory: &Path) -> io::Result<Self> {
        let mut indices = BTreeMap::new();
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let Some(start) = entry.file_name().to_str().and_then(|name| name.parse::<u64>().ok()) else { continue };
            indices.insert(SequenceNumber::new(start), Arc::new(PerTypeVectorIndexForSequence::load(entry.path())?));
        }
        Ok(Self { type_id, directory: directory.into(), indices: Arc::new(indices) })
    }

    fn index_directory(&self, start: SequenceNumber) -> PathBuf {
        self.directory.join(start.number().to_string())
    }

    fn get(&self, sequence_number: SequenceNumber) -> Option<&PerTypeVectorIndexForSequence> {
        self.indices.range(..=sequence_number).next_back().map(|(_, index)| &**index)
    }

    fn get_for_insert(
        &self,
        sequence_number: SequenceNumber,
    ) -> Result<&PerTypeVectorIndexForSequence, VectorIndexError> {
        self.get(sequence_number)
            .ok_or_else(|| VectorIndexError::IndexMissing { type_id: format!("{:?}", self.type_id) })
    }

    pub(super) fn get_parameters(&self, opened_at: SequenceNumber) -> Option<VectorTypeParameters> {
        self.get(opened_at).map(PerTypeVectorIndexForSequence::get_type_parameters)
    }

    pub(super) fn get_parameters_for_insert(
        &self,
        sequence_number: SequenceNumber,
    ) -> Result<VectorTypeParameters, VectorIndexError> {
        Ok(self.get_for_insert(sequence_number)?.get_type_parameters())
    }

    pub(super) fn get_count(&self, opened_at: SequenceNumber) -> usize {
        self.get(opened_at).map_or(0, PerTypeVectorIndexForSequence::get_count)
    }

    pub(super) fn get_value(&self, key: u64, opened_at: SequenceNumber) -> Option<Vec<f32>> {
        self.get(opened_at)?.get_value(key)
    }

    pub(super) fn search_by_approximate_nearest_neighbour(
        &self,
        reference_point: &[f32],
        count: usize,
        opened_at: SequenceNumber,
    ) -> Result<Vec<(u64, f32)>, VectorIndexError> {
        match self.get(opened_at) {
            Some(index) => index.search_by_approximate_nearest_neighbour(reference_point, count),
            None => Ok(Vec::new()),
        }
    }

    pub(super) fn start(
        &mut self,
        start: SequenceNumber,
        parameters: VectorTypeParameters,
    ) -> Result<(), VectorIndexError> {
        if !self.indices.contains_key(&start) {
            let index =
                PerTypeVectorIndexForSequence::create(parameters, INITIAL_CAPACITY, self.index_directory(start))?;
            Arc::make_mut(&mut self.indices).insert(start, Arc::new(index));
        }
        Ok(())
    }

    pub(super) fn insert_all(
        &self,
        sequence_number: SequenceNumber,
        vectors: &[(u64, Vec<f32>)],
    ) -> Result<(), VectorIndexError> {
        self.get_for_insert(sequence_number)?.insert_batch(vectors)
    }

    pub(super) fn checkpoint_to(&self, checkpoint_dir: &Path) -> io::Result<()> {
        for (start, index) in self.indices.iter() {
            index.save()?;
            let index_dir = self.index_directory(*start);
            link_directory(&index_dir, &checkpoint_dir.join(index_dir.file_name().unwrap()))?;
        }
        durability::sync_directory(checkpoint_dir)
    }
}

/// Makes `target` hold the files of `source`, as hard links where the file system allows it and as copies otherwise.
pub(super) fn link_directory(source: &Path, target: &Path) -> io::Result<()> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let from = entry?.path();
        let to = target.join(from.file_name().unwrap());
        if from.is_dir() {
            link_directory(&from, &to)?;
        } else {
            fs::hard_link(&from, &to).or_else(|_| fs::copy(&from, &to).map(|_| ()))?;
        }
    }
    durability::sync_directory(target)
}

const INITIAL_CAPACITY: usize = 1024;

impl fmt::Debug for PerTypeVectorIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.indices.iter().map(|(start, index)| (start, index.get_count()))).finish()
    }
}
