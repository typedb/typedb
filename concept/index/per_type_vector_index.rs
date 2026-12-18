/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{collections::BTreeMap, fmt, fs, io, path::Path, sync::Arc};

use encoding::{graph::type_::vertex::TypeID, value::value_type::VectorTypeParameters};
use storage::sequence_number::SequenceNumber;

use super::{per_type_vector_index_for_sequence::PerTypeVectorIndexForSequence, vector_index::VectorIndexError};

/// The indices of one type, by the sequence number of the commit that started them. A type starts a new index when it
/// is created or its shape changes, and a transaction uses the last one started at or before its own sequence number.
/// A clone is cheap, and later starts don't change it.
#[derive(Clone)]
pub(super) struct PerTypeVectorIndex {
    type_id: TypeID,
    indices: Arc<BTreeMap<SequenceNumber, Arc<PerTypeVectorIndexForSequence>>>,
}

impl PerTypeVectorIndex {
    pub(super) fn new(type_id: TypeID) -> Self {
        Self { type_id, indices: Arc::default() }
    }

    /// Loads the indices in `type_dir`, one per directory named after its start.
    pub(super) fn load(type_id: TypeID, type_dir: &Path) -> io::Result<Self> {
        let mut indices = BTreeMap::new();
        for entry in fs::read_dir(type_dir)? {
            let entry = entry?;
            let Some(start) = entry.file_name().to_str().and_then(|name| name.parse::<u64>().ok()) else { continue };
            indices.insert(SequenceNumber::new(start), Arc::new(PerTypeVectorIndexForSequence::load(&entry.path())?));
        }
        Ok(Self { type_id, indices: Arc::new(indices) })
    }

    fn get(&self, sequence_number: SequenceNumber) -> Option<&PerTypeVectorIndexForSequence> {
        self.indices.range(..=sequence_number).next_back().map(|(_, index)| &**index)
    }

    /// The index that a commit at `sequence_number` inserts into.
    fn get_for_insert(
        &self,
        sequence_number: SequenceNumber,
    ) -> Result<&PerTypeVectorIndexForSequence, VectorIndexError> {
        self.get(sequence_number)
            .ok_or_else(|| VectorIndexError::IndexMissing { type_id: format!("{:?}", self.type_id) })
    }

    pub(super) fn get_shape(&self, opened_at: SequenceNumber) -> Option<VectorTypeParameters> {
        self.get(opened_at).map(PerTypeVectorIndexForSequence::get_shape)
    }

    pub(super) fn get_shape_for_insert(
        &self,
        sequence_number: SequenceNumber,
    ) -> Result<VectorTypeParameters, VectorIndexError> {
        Ok(self.get_for_insert(sequence_number)?.get_shape())
    }

    pub(super) fn check_dimensions(shape: VectorTypeParameters, dimensions: usize) -> Result<(), VectorIndexError> {
        PerTypeVectorIndexForSequence::check_dimensions(shape, dimensions)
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
    ) -> Vec<(u64, f32)> {
        self.get(opened_at)
            .map_or_else(Vec::new, |index| index.search_by_approximate_nearest_neighbour(reference_point, count))
    }

    pub(super) fn start(&mut self, start: SequenceNumber, shape: VectorTypeParameters) -> Result<(), VectorIndexError> {
        // Recovery replays commits that the checkpoint may already contain.
        if !self.indices.contains_key(&start) {
            Arc::make_mut(&mut self.indices).insert(start, Arc::new(PerTypeVectorIndexForSequence::create(shape)?));
        }
        Ok(())
    }

    pub(super) fn reserve(&self, sequence_number: SequenceNumber, additional: usize) -> Result<(), VectorIndexError> {
        self.get_for_insert(sequence_number)?.reserve(additional)
    }

    pub(super) fn insert_all(
        &self,
        sequence_number: SequenceNumber,
        vectors: &[(u64, Vec<f32>)],
    ) -> Result<(), VectorIndexError> {
        self.get_for_insert(sequence_number)?.insert_all(vectors)
    }

    /// Saves every index to `checkpoint_dir`, in a directory named after its start.
    pub(super) fn checkpoint_to(&self, directory: Option<&Path>, checkpoint_dir: &Path) -> io::Result<()> {
        for (start, index) in self.indices.iter() {
            let start_dir = start.number().to_string();
            let directory = directory.map(|directory| directory.join(&start_dir));
            index.checkpoint_to(directory.as_deref(), &checkpoint_dir.join(&start_dir))?;
        }
        durability::sync_directory(checkpoint_dir)
    }
}

impl fmt::Debug for PerTypeVectorIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.indices.iter().map(|(start, index)| (start, index.get_count()))).finish()
    }
}
