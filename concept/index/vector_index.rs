/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::HashMap,
    error::Error,
    fmt, fs,
    fs::File,
    io,
    io::Write,
    ops::Bound,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

use bytes::{Bytes, byte_array::ByteArray};
use encoding::{
    graph::{
        Typed,
        thing::vertex_attribute::{AttributeID, AttributeVertex, VectorAttributeID},
        type_::{
            property::{TypeVertexProperty, TypeVertexPropertyEncoding},
            vertex::TypeID,
        },
    },
    value::{
        value_type::{ValueTypeCategory, VectorIndexStart, VectorTypeParameters},
        vector_bytes::VectorBytes,
    },
};
use error::{TypeDBError, typedb_error};
use resource::constants::snapshot::BUFFER_VALUE_INLINE;
use storage::{
    SecondaryStore,
    keyspace::{KeyspaceId, KeyspaceSet},
    recovery::checkpoint::{CheckpointAdditionalData, CheckpointLoadError, CheckpointReader},
    sequence_number::SequenceNumber,
    snapshot::{buffer::OperationsBuffer, write::Write as StorageWrite},
};

use super::per_type_vector_index::PerTypeVectorIndex;
use crate::thing::{ThingAPI, attribute::Attribute};

pub struct VectorIndex {
    directory: PathBuf,
    indices: RwLock<HashMap<TypeID, PerTypeVectorIndex>>,
}

impl VectorIndex {
    pub fn create(directory: PathBuf) -> Self {
        Self { directory, indices: RwLock::default() }
    }

    /// Replaces the content of `directory` with the checkpoint's vector indices, then loads them from there.
    pub fn load(checkpoint: Option<&CheckpointReader>, directory: PathBuf) -> Result<Self, CheckpointLoadError> {
        use CheckpointLoadError::{AdditionalDataDeserialise, AdditionalDataIO};

        match fs::remove_dir_all(&directory) {
            Err(err) if err.kind() != io::ErrorKind::NotFound => {
                return Err(AdditionalDataIO { name: Self::NAME.to_owned(), source: Arc::new(err) });
            }
            _ => (),
        }
        let checkpoint_dir = checkpoint.map(|reader| reader.directory.join(Self::NAME)).filter(|dir| dir.exists());
        let Some(checkpoint_dir) = checkpoint_dir else { return Ok(Self::create(directory)) };
        link_directory(&checkpoint_dir, &directory)
            .map_err(|err| AdditionalDataIO { name: Self::NAME.to_owned(), source: Arc::new(err) })?;
        Self::load_from_path(&directory)
            .map_err(|err| AdditionalDataDeserialise { name: Self::NAME.to_owned(), source: Arc::new(err) })
    }

    /// The loaded index keeps `dir` as its own directory and saves there. Use `load` to start from a checkpoint.
    fn load_from_path(dir: &Path) -> io::Result<Self> {
        Self::check_format_version(dir)?;
        let mut indices = HashMap::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let Some(type_id) = entry.file_name().to_str().and_then(Self::parse_type_dir_name) else { continue };
            let type_id = TypeID::decode(type_id.to_be_bytes());
            indices.insert(type_id, PerTypeVectorIndex::load(&entry.path())?);
        }
        Ok(Self { directory: dir.to_owned(), indices: RwLock::new(indices) })
    }

    fn type_directory(&self, type_id: TypeID) -> PathBuf {
        self.directory.join(Self::type_dir_name(u16::from_be_bytes(type_id.to_bytes())))
    }

    fn get_index_for_type(&self, type_id: TypeID) -> PerTypeVectorIndex {
        let indices = self.indices.read().unwrap();
        indices.get(&type_id).cloned().unwrap_or_else(|| PerTypeVectorIndex::create(&self.type_directory(type_id)))
    }

    fn index_missing(type_id: TypeID) -> VectorIndexError {
        VectorIndexError::IndexMissing { type_id: format!("{type_id:?}") }
    }

    pub fn get_parameters_for_type(&self, type_id: TypeID, opened_at: SequenceNumber) -> Option<VectorTypeParameters> {
        self.get_index_for_type(type_id).get(opened_at).map(|index| index.get_type_parameters())
    }

    pub fn get_count_for_type(&self, type_id: TypeID, opened_at: SequenceNumber) -> usize {
        self.get_index_for_type(type_id).get(opened_at).map_or(0, |index| index.get_count())
    }

    pub fn search_attributes_by_approximate_nearest_neighbour(
        &self,
        type_id: TypeID,
        reference_point: &[f32],
        count: usize,
        opened_at: SequenceNumber,
    ) -> Result<Vec<(Attribute, f32)>, VectorIndexError> {
        let index = self.get_index_for_type(type_id);
        let matches = match index.get(opened_at) {
            Some(index) => index.search_by_approximate_nearest_neighbour(reference_point, count)?,
            None => Vec::new(),
        };
        Ok(matches
            .into_iter()
            .map(|(key, distance)| {
                let id = AttributeID::Vector(VectorAttributeID::from_type_vector_index_key(key));
                (Attribute::new(AttributeVertex::new(type_id, id)), distance)
            })
            .collect())
    }

    pub fn get_value_by_attr_vertex(&self, vertex: AttributeVertex, opened_at: SequenceNumber) -> Option<Vec<f32>> {
        let key = vertex.attribute_id().unwrap_vector().as_type_vector_index_key();
        self.get_value_by_key(vertex.type_id_(), key, opened_at)
    }

    pub fn get_value_by_key(&self, type_id: TypeID, key: u64, opened_at: SequenceNumber) -> Option<Vec<f32>> {
        self.get_index_for_type(type_id).get(opened_at)?.get_value(key)
    }

    fn start_index_for_type(
        &self,
        type_id: TypeID,
        start: SequenceNumber,
        parameters: VectorTypeParameters,
    ) -> Result<(), VectorIndexError> {
        let directory = self.type_directory(type_id);
        let mut indices = self.indices.write().unwrap();
        indices
            .entry(type_id)
            .or_insert_with(|| PerTypeVectorIndex::create(&directory))
            .new_at_sequence_if_not_exists(parameters, start)
    }

    pub fn clear(&self) {
        self.indices.write().unwrap().clear();
    }

    fn started_indices(operations: &OperationsBuffer) -> impl Iterator<Item = (TypeID, VectorTypeParameters)> + '_ {
        let prefix = TypeVertexProperty::build_prefix();
        let type_properties = (Bound::Included(prefix.bytes()), Bound::Unbounded);
        operations
            .writes_in(prefix.keyspace_id())
            .writes()
            .range::<[u8], _>(type_properties)
            .map_while(|(key, write)| Some((TypeVertexProperty::try_decode(key)?, write)))
            .filter(|(property, _)| property.infix() == VectorIndexStart::INFIX)
            .filter_map(|(property, write)| {
                let VectorIndexStart(parameters) =
                    VectorIndexStart::from_key_value_bytes(&[], Self::written_value(write)?);
                Some((property.type_vertex().type_id_(), parameters))
            })
    }

    fn inserted_vectors(
        operations: &OperationsBuffer,
    ) -> impl Iterator<Item = (AttributeVertex, &ByteArray<BUFFER_VALUE_INLINE>)> + '_ {
        let keyspace = AttributeVertex::keyspace_for_category(ValueTypeCategory::Vector);
        operations
            .writes_in(keyspace.id())
            .writes()
            .iter()
            .filter(move |(key, _)| AttributeVertex::is_vector_attribute_vertex(keyspace.id(), key))
            .filter_map(|(key, write)| Some((AttributeVertex::decode(key), Self::written_value(write)?)))
    }

    fn written_value(write: &StorageWrite) -> Option<&ByteArray<BUFFER_VALUE_INLINE>> {
        match write {
            StorageWrite::Insert { value } | StorageWrite::Put { value, .. } => Some(value),
            StorageWrite::Delete { .. } => None,
        }
    }

    fn type_dir_name(type_id: u16) -> String {
        format!("{type_id:#06x}")
    }

    fn parse_type_dir_name(name: &str) -> Option<u16> {
        name.strip_prefix("0x").and_then(|hex| u16::from_str_radix(hex, 16).ok())
    }

    fn write_format_version(dir: &Path) -> io::Result<()> {
        let mut file = File::create(dir.join(FORMAT_VERSION_FILE_NAME))?;
        file.write_all(format!("{FORMAT_VERSION}\n").as_bytes())?;
        file.sync_all()?;
        durability::sync_directory(dir)
    }

    fn check_format_version(dir: &Path) -> io::Result<()> {
        let version = fs::read_to_string(dir.join(FORMAT_VERSION_FILE_NAME))?;
        match version.trim().parse::<u32>() {
            Ok(FORMAT_VERSION) => Ok(()),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsupported vector index format version: '{}'", version.trim()),
            )),
        }
    }
}

impl SecondaryStore for VectorIndex {
    fn stores_value(&self, keyspace_id: KeyspaceId, key: &[u8]) -> bool {
        AttributeVertex::is_vector_attribute_vertex(keyspace_id, key)
    }

    fn validate_commit(&self, operations: &OperationsBuffer) -> Result<(), Box<dyn Error + Send + Sync>> {
        let started: HashMap<TypeID, VectorTypeParameters> = Self::started_indices(operations).collect();
        for (vertex, value) in Self::inserted_vectors(operations) {
            if value.is_empty() {
                return Err(Box::new(VectorIndexError::CommittedWithoutValue { vertex: format!("{vertex:?}") }));
            }
            let type_id = vertex.type_id_();
            let parameters = match started.get(&type_id) {
                Some(&parameters) => parameters,
                None => self
                    .get_index_for_type(type_id)
                    .get(SequenceNumber::MAX)
                    .ok_or_else(|| Self::index_missing(type_id))?
                    .get_type_parameters(),
            };
            let index_dimensions = parameters.length as usize;
            let vector_dimensions = VectorBytes::<BUFFER_VALUE_INLINE>::new(Bytes::Reference(value)).dimensions();
            if index_dimensions != vector_dimensions {
                return Err(Box::new(VectorIndexError::DimensionMismatch { index_dimensions, vector_dimensions }));
            }
        }
        Ok(())
    }

    fn apply_commit(
        &self,
        sequence_number: SequenceNumber,
        operations: &OperationsBuffer,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        for (type_id, parameters) in Self::started_indices(operations) {
            self.start_index_for_type(type_id, sequence_number, parameters)?;
        }
        let mut inserts_by_type: HashMap<TypeID, Vec<(u64, Vec<f32>)>> = HashMap::new();
        for (vertex, value) in Self::inserted_vectors(operations) {
            let key = vertex.attribute_id().unwrap_vector().as_type_vector_index_key();
            let vector = VectorBytes::new(Bytes::<BUFFER_VALUE_INLINE>::Reference(value)).as_vector();
            inserts_by_type.entry(vertex.type_id_()).or_default().push((key, vector));
        }
        for (type_id, inserts) in inserts_by_type {
            self.get_index_for_type(type_id)
                .get(sequence_number)
                .ok_or_else(|| Self::index_missing(type_id))?
                .insert_batch(&inserts)?;
        }
        Ok(())
    }
}

impl CheckpointAdditionalData for VectorIndex {
    const NAME: &'static str = "VECTOR_INDEX";

    fn save_to_path(&self, path: &Path) -> io::Result<()> {
        fs::create_dir_all(path)?;
        let indices = self.indices.read().unwrap().clone();
        for (type_id, index) in &indices {
            index.save()?;
            let type_dir = Self::type_dir_name(u16::from_be_bytes(type_id.to_bytes()));
            link_directory(&self.directory.join(&type_dir), &path.join(&type_dir))?;
        }
        Self::write_format_version(path)
    }
}

/// Makes `target` hold the files of `source`, as hard links where the file system allows it and as copies otherwise.
fn link_directory(source: &Path, target: &Path) -> io::Result<()> {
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

const FORMAT_VERSION_FILE_NAME: &str = "VERSION";

const FORMAT_VERSION: u32 = 2;

impl Error for VectorIndexError {}

impl fmt::Debug for VectorIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.indices.read().unwrap().iter()).finish()
    }
}

impl fmt::Display for VectorIndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self as &dyn TypeDBError, f)
    }
}

typedb_error! {
    pub VectorIndexError(component = "Vector index", prefix = "VEC") {
        IndexCreate(1, "Failed to create vector index with {dimensions} dimensions: {reason}", dimensions: usize, reason: String),
        IndexGrow(2, "Failed to grow vector index: {reason}", reason: String),
        IndexInsert(3, "Failed to insert vector into index: {reason}", reason: String),
        DimensionMismatch(4, "Vector dimension mismatch: index has {index_dimensions} dimensions, vector has {vector_dimensions}.", index_dimensions: usize, vector_dimensions: usize),
        IndexMissing(5, "Attribute type {type_id} has no vector index.", type_id: String),
        CommittedWithoutValue(6, "Vector attribute committed without a value: {vertex}.", vertex: String),
        IndexSearch(7, "Failed to search vector index: {reason}", reason: String),
    }
}

#[cfg(test)]
mod test {
    use encoding::value::value_type::VectorPrecision;

    use super::*;
    use crate::index::per_type_vector_index_for_sequence::HOT_SHARD_FILE_NAME;

    fn type_id(id: u16) -> TypeID {
        TypeID::decode(id.to_be_bytes())
    }

    fn parameters(dimensions: u16) -> VectorTypeParameters {
        VectorTypeParameters::new(dimensions, VectorPrecision::Float32)
    }

    fn start(store: &VectorIndex, type_id: TypeID, at: u64, dimensions: u16) {
        store.start_index_for_type(type_id, SequenceNumber::new(at), parameters(dimensions)).unwrap();
    }

    fn insert(
        store: &VectorIndex,
        type_id: TypeID,
        at: u64,
        key: u64,
        vector: Vec<f32>,
    ) -> Result<(), VectorIndexError> {
        let index = store.get_index_for_type(type_id);
        let index = index.get(SequenceNumber::new(at)).ok_or_else(|| VectorIndex::index_missing(type_id))?;
        index.insert_batch(&[(key, vector)])
    }

    const LATEST: SequenceNumber = SequenceNumber::MAX;

    fn at(sequence_number: u64) -> SequenceNumber {
        SequenceNumber::new(sequence_number)
    }

    fn search(store: &VectorIndex, type_id: TypeID, reference_point: &[f32], opened_at: SequenceNumber) -> Vec<u64> {
        store
            .search_attributes_by_approximate_nearest_neighbour(type_id, reference_point, 10, opened_at)
            .unwrap()
            .into_iter()
            .map(|(attribute, _)| attribute.vertex().attribute_id().unwrap_vector().as_type_vector_index_key())
            .collect()
    }

    fn hot_file(dir: &Path, type_id: &str, start: &str) -> PathBuf {
        dir.join(type_id).join(start).join(HOT_SHARD_FILE_NAME)
    }

    fn temp_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("vector_index_{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        root
    }

    /// For tests that never checkpoint, so nothing is written to the directory.
    fn unsaved_store() -> VectorIndex {
        VectorIndex::create(std::env::temp_dir().join("vector_index_never_saved"))
    }

    #[test]
    fn a_lookup_uses_the_last_index_started_by_the_time_the_transaction_opened() {
        let type_id = type_id(1);
        let store = unsaved_store();
        start(&store, type_id, 4, 2);
        insert(&store, type_id, 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id, 10, 3);
        insert(&store, type_id, 12, 200, vec![0.0, 1.0, 0.0]).unwrap();

        assert_eq!(store.get_parameters_for_type(type_id, at(3)), None);
        for opened_at in [4, 5, 9] {
            assert_eq!(
                store.get_parameters_for_type(type_id, at(opened_at)),
                Some(parameters(2)),
                "opened at {opened_at}"
            );
            assert_eq!(search(&store, type_id, &[1.0, 0.0], at(opened_at)), vec![100]);
            assert_eq!(store.get_value_by_key(type_id, 200, at(opened_at)), None);
        }
        for opened_at in [at(10), at(12), LATEST] {
            assert_eq!(store.get_parameters_for_type(type_id, opened_at), Some(parameters(3)));
            assert_eq!(search(&store, type_id, &[0.0, 1.0, 0.0], opened_at), vec![200]);
            assert_eq!(store.get_value_by_key(type_id, 100, opened_at), None);
        }
    }

    #[test]
    fn a_new_index_with_the_same_parameters_does_not_share_vectors_with_the_old_one() {
        let type_id = type_id(1);
        let store = unsaved_store();
        start(&store, type_id, 4, 2);
        insert(&store, type_id, 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id, 10, 2);
        insert(&store, type_id, 12, 200, vec![0.0, 1.0]).unwrap();

        assert_eq!(store.get_count_for_type(type_id, at(9)), 1);
        assert_eq!(search(&store, type_id, &[1.0, 1.0], at(12)), vec![200]);
    }

    #[test]
    fn replaying_commits_the_checkpoint_already_contains_changes_nothing() {
        let type_id = type_id(1);
        let store = unsaved_store();
        start(&store, type_id, 4, 2);
        insert(&store, type_id, 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id, 10, 3);
        insert(&store, type_id, 12, 200, vec![0.0, 1.0, 0.0]).unwrap();

        insert(&store, type_id, 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id, 10, 3);
        insert(&store, type_id, 12, 200, vec![0.0, 1.0, 0.0]).unwrap();
        assert_eq!(store.get_count_for_type(type_id, at(9)), 1);
        assert_eq!(store.get_count_for_type(type_id, LATEST), 1);
    }

    #[test]
    fn a_type_without_an_index_finds_nothing_and_rejects_inserts() {
        let store = unsaved_store();
        assert_eq!(store.get_count_for_type(type_id(1), LATEST), 0);
        assert_eq!(store.get_value_by_key(type_id(1), 100, LATEST), None);
        assert!(search(&store, type_id(1), &[1.0, 0.0], LATEST).is_empty());

        start(&store, type_id(1), 5, 2);
        assert!(insert(&store, type_id(1), 4, 100, vec![1.0, 0.0]).is_err(), "before the index started");
        assert!(insert(&store, type_id(2), 6, 100, vec![1.0, 0.0]).is_err(), "another type");
    }

    #[test]
    fn insert_with_mismatched_dimensions_is_rejected() {
        let store = unsaved_store();
        start(&store, type_id(1), 4, 3);
        insert(&store, type_id(1), 5, 100, vec![1.0, 0.0, 0.0]).unwrap();
        assert!(insert(&store, type_id(1), 6, 200, vec![1.0, 0.0]).is_err());
        assert_eq!(store.get_count_for_type(type_id(1), LATEST), 1);
        assert_eq!(store.get_value_by_key(type_id(1), 200, LATEST), None);
    }

    #[test]
    fn checkpoint_roundtrip_keeps_every_index() {
        let root = temp_root("roundtrip");
        let store = VectorIndex::create(root.join("live"));
        start(&store, type_id(1), 4, 2);
        insert(&store, type_id(1), 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id(1), 10, 3);
        start(&store, type_id(7), 11, 4);
        insert(&store, type_id(7), 12, 200, vec![0.0, 1.0, 0.0, 0.0]).unwrap();

        let dir = root.join("extension");
        store.save_to_path(&dir).unwrap();
        assert!(hot_file(&dir, "0x0001", "4").exists());
        assert!(hot_file(&dir, "0x0001", "10").exists());
        assert!(hot_file(&dir, "0x0007", "11").exists());
        assert_eq!(fs::read_to_string(dir.join(FORMAT_VERSION_FILE_NAME)).unwrap(), "2\n");

        let loaded = VectorIndex::load_from_path(&dir).unwrap();
        assert_eq!(loaded.get_value_by_key(type_id(1), 100, at(9)), Some(vec![1.0, 0.0]));
        assert_eq!(
            loaded.get_parameters_for_type(type_id(1), at(10)),
            Some(parameters(3)),
            "empty indices are kept too"
        );
        assert_eq!(loaded.get_count_for_type(type_id(1), at(10)), 0);
        assert_eq!(search(&loaded, type_id(7), &[0.0, 1.0, 0.0, 0.0], LATEST), vec![200]);

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn checkpoint_save_reuses_live_files_for_clean_indices_and_rewrites_dirty_ones() {
        let root = temp_root("dirty");
        let directory = root.join("live");
        let store = VectorIndex::create(directory.clone());
        start(&store, type_id(1), 4, 2);
        start(&store, type_id(7), 4, 2);
        insert(&store, type_id(1), 5, 100, vec![1.0, 0.0]).unwrap();
        insert(&store, type_id(7), 5, 200, vec![0.0, 1.0]).unwrap();

        let (first, second) = (root.join("first"), root.join("second"));
        store.save_to_path(&first).unwrap();
        let written = |type_id| fs::metadata(hot_file(&directory, type_id, "4")).unwrap().modified().unwrap();
        let (clean, dirty) = (written("0x0001"), written("0x0007"));

        insert(&store, type_id(7), 6, 300, vec![0.0, -1.0]).unwrap();
        store.save_to_path(&second).unwrap();
        assert_eq!(written("0x0001"), clean);
        assert_ne!(written("0x0007"), dirty);

        let loaded = VectorIndex::load_from_path(&second).unwrap();
        assert_eq!(loaded.get_value_by_key(type_id(1), 100, LATEST), Some(vec![1.0, 0.0]));
        assert_eq!(loaded.get_value_by_key(type_id(7), 200, LATEST), Some(vec![0.0, 1.0]));
        assert_eq!(loaded.get_value_by_key(type_id(7), 300, LATEST), Some(vec![0.0, -1.0]));
        assert_eq!(VectorIndex::load_from_path(&first).unwrap().get_count_for_type(type_id(7), LATEST), 1);

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn empty_store_checkpoint_roundtrip() {
        let root = temp_root("empty");
        let dir = root.join("extension");
        VectorIndex::create(root.join("live")).save_to_path(&dir).unwrap();
        assert!(VectorIndex::load_from_path(&dir).unwrap().indices.read().unwrap().is_empty());
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn load_restores_the_checkpoint_into_the_index_directory_and_leaves_the_checkpoint_alone() {
        let root = temp_root("restore");
        let checkpoint = CheckpointReader { directory: root.join("checkpoint") };
        let checkpoint_dir = checkpoint.directory.join(VectorIndex::NAME);
        let saved = VectorIndex::create(root.join("before"));
        start(&saved, type_id(1), 4, 2);
        insert(&saved, type_id(1), 5, 100, vec![1.0, 0.0]).unwrap();
        saved.save_to_path(&checkpoint_dir).unwrap();
        let directory = root.join("after");
        fs::create_dir_all(directory.join("stale")).unwrap();

        let loaded = VectorIndex::load(Some(&checkpoint), directory.clone()).unwrap();
        assert_eq!(loaded.get_value_by_key(type_id(1), 100, LATEST), Some(vec![1.0, 0.0]));
        assert!(hot_file(&directory, "0x0001", "4").exists());
        assert!(!directory.join("stale").exists());

        insert(&loaded, type_id(1), 6, 200, vec![0.0, 1.0]).unwrap();
        loaded.save_to_path(&root.join("next")).unwrap();
        let count_in = |dir: &Path| VectorIndex::load_from_path(dir).unwrap().get_count_for_type(type_id(1), LATEST);
        assert_eq!(count_in(&root.join("next")), 2);
        assert_eq!(count_in(&checkpoint_dir), 1, "the checkpoint it was loaded from is untouched");

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn load_without_a_checkpoint_starts_empty() {
        let root = temp_root("no_checkpoint");

        let loaded = VectorIndex::load(None, root.join("live")).unwrap();

        assert!(loaded.indices.read().unwrap().is_empty());
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn load_rejects_other_format_versions() {
        let root = temp_root("version");
        let dir = root.join("extension");
        VectorIndex::create(root.join("live")).save_to_path(&dir).unwrap();

        for version in [FORMAT_VERSION - 1, FORMAT_VERSION + 1] {
            fs::write(dir.join(FORMAT_VERSION_FILE_NAME), format!("{version}\n")).unwrap();
            let error = VectorIndex::load_from_path(&dir).unwrap_err();
            assert!(error.to_string().contains("unsupported vector index format version"));
        }

        fs::remove_file(dir.join(FORMAT_VERSION_FILE_NAME)).unwrap();
        assert!(VectorIndex::load_from_path(&dir).is_err());

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn concurrent_searches_and_adds_beyond_hardware_threads() {
        let type_id = type_id(1);
        let store = unsaved_store();
        let vector_for = |seed: u64| (0..64).map(|i| ((seed * 64 + i) as f32).sin()).collect::<Vec<_>>();
        start(&store, type_id, 1, 64);
        for key in 0..2000u64 {
            insert(&store, type_id, 1, key << 8, vector_for(key)).unwrap();
        }
        let threads = 8 * std::thread::available_parallelism().unwrap().get();
        let start = std::sync::Barrier::new(threads);
        std::thread::scope(|scope| {
            for thread in 0..threads {
                let (store, start) = (&store, &start);
                scope.spawn(move || {
                    start.wait();
                    for i in 0..200u64 {
                        let key = 2000 + thread as u64 * 200 + i;
                        assert_eq!(
                            store
                                .search_attributes_by_approximate_nearest_neighbour(
                                    type_id,
                                    &vector_for(key + 7),
                                    10,
                                    LATEST,
                                )
                                .unwrap()
                                .len(),
                            10
                        );
                        insert(&store, type_id, 1, key << 8, vector_for(key)).unwrap();
                    }
                });
            }
        });
        assert_eq!(store.get_count_for_type(type_id, LATEST), 2000 + threads * 200);
    }
}
