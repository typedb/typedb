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

        remove_directory(&directory)
            .map_err(|err| AdditionalDataIO { name: Self::NAME.to_owned(), source: Arc::new(err) })?;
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

    /// One flow for a new type and an existing one: the type is added to the map first if it is not there.
    fn new_sequence_for_type(
        &self,
        type_id: TypeID,
        sequence_number: SequenceNumber,
        parameters: VectorTypeParameters,
    ) -> Result<(), VectorIndexError> {
        let directory = self.type_directory(type_id);
        let mut indices = self.indices.write().unwrap();
        indices
            .entry(type_id)
            .or_insert_with(|| PerTypeVectorIndex::create(&directory))
            .new_at_sequence_if_not_exists(parameters, sequence_number)
    }

    fn insert_batch(
        &self,
        type_id: TypeID,
        sequence_number: SequenceNumber,
        instances: &[(u64, Vec<f32>)],
    ) -> Result<(), VectorIndexError> {
        self.get_index_for_type(type_id)
            .get(sequence_number)
            .ok_or_else(|| Self::index_missing(type_id))?
            .insert_batch(instances)
    }

    /// Forgets every type and deletes everything in the directory. Both happen under the write lock of the map, so
    /// no sequence is added in between. The caller keeps checkpoints from saving in between.
    pub fn clear(&self) -> io::Result<()> {
        let mut indices = self.indices.write().unwrap();
        indices.clear();
        remove_directory(&self.directory)
    }

    fn read_started_types(operations: &OperationsBuffer) -> impl Iterator<Item = (TypeID, VectorTypeParameters)> + '_ {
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

    fn read_inserted_instances(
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
        let started: HashMap<TypeID, VectorTypeParameters> = Self::read_started_types(operations).collect();
        for (vertex, value) in Self::read_inserted_instances(operations) {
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
        for (type_id, parameters) in Self::read_started_types(operations) {
            self.new_sequence_for_type(type_id, sequence_number, parameters)?;
        }
        let mut instances_by_type: HashMap<TypeID, Vec<(u64, Vec<f32>)>> = HashMap::new();
        for (vertex, value) in Self::read_inserted_instances(operations) {
            let key = vertex.attribute_id().unwrap_vector().as_type_vector_index_key();
            let vector = VectorBytes::new(Bytes::<BUFFER_VALUE_INLINE>::Reference(value)).as_vector();
            instances_by_type.entry(vertex.type_id_()).or_default().push((key, vector));
        }
        for (type_id, instances) in instances_by_type {
            self.insert_batch(type_id, sequence_number, &instances)?;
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

/// Deletes `directory` and everything in it. A directory that is not there is not an error.
fn remove_directory(directory: &Path) -> io::Result<()> {
    match fs::remove_dir_all(directory) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => Err(err),
        _ => Ok(()),
    }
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
    use std::{
        sync::{
            Barrier,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
        time::SystemTime,
    };

    use encoding::{
        Keyable,
        graph::type_::vertex::TypeVertex,
        layout::{infix::Infix, prefix::Prefix},
        value::{value::Value, value_type::VectorPrecision},
    };
    use resource::constants::snapshot::BUFFER_KEY_INLINE;
    use storage::key_value::StorageKey;

    use super::*;
    use crate::index::per_type_vector_index_for_sequence::HOT_SHARD_FILE_NAME;

    const LATEST: SequenceNumber = SequenceNumber::MAX;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!("vector_index_{}_{id}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            Self(dir)
        }

        fn path(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }

        fn checkpoint(&self, name: &str) -> CheckpointReader {
            CheckpointReader { directory: self.path(name) }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn type_id(type_: u16) -> TypeID {
        TypeID::decode(type_.to_be_bytes())
    }

    fn parameters(length: u16) -> VectorTypeParameters {
        VectorTypeParameters::new(length, VectorPrecision::Float32)
    }

    fn at(sequence_number: u64) -> SequenceNumber {
        SequenceNumber::new(sequence_number)
    }

    fn instance_vertex(type_: u16, id: u64) -> AttributeVertex {
        AttributeVertex::new(type_id(type_), AttributeID::Vector(VectorAttributeID::from_type_vector_index_key(id)))
    }

    fn instance_key(type_: u16, id: u64) -> StorageKey<'static, BUFFER_KEY_INLINE> {
        instance_vertex(type_, id).into_storage_key()
    }

    fn integer_instance_key(type_: u16, value: i64) -> StorageKey<'static, BUFFER_KEY_INLINE> {
        AttributeVertex::new(type_id(type_), AttributeID::build_inline(Value::Integer(value))).into_storage_key()
    }

    fn index_start_key(type_: u16) -> StorageKey<'static, BUFFER_KEY_INLINE> {
        let vertex = TypeVertex::new(Prefix::VertexAttributeType.prefix_id(), type_id(type_));
        TypeVertexProperty::new(vertex, Infix::PropertyVectorIndexStart).into_storage_key()
    }

    /// A commit's writes: started types, inserted instances and deleted instances.
    #[derive(Default)]
    struct Commit(OperationsBuffer);

    impl Commit {
        fn start_type(mut self, type_: u16, length: u16) -> Self {
            let value = VectorIndexStart(parameters(length)).to_value_bytes().unwrap();
            self.put(index_start_key(type_), &value);
            self
        }

        fn delete_type(mut self, type_: u16) -> Self {
            self.delete(index_start_key(type_));
            self
        }

        fn insert_instance(mut self, type_: u16, id: u64, vector: &[f32]) -> Self {
            self.put(instance_key(type_, id), VectorBytes::<BUFFER_VALUE_INLINE>::build(vector).bytes());
            self
        }

        fn insert_instance_without_value(mut self, type_: u16, id: u64) -> Self {
            self.put(instance_key(type_, id), &[]);
            self
        }

        fn delete_instance(mut self, type_: u16, id: u64) -> Self {
            self.delete(instance_key(type_, id));
            self
        }

        /// A write that is not for the index: an instance of another value type.
        fn insert_integer_instance(mut self, type_: u16, value: i64) -> Self {
            self.put(integer_instance_key(type_, value), &[]);
            self
        }

        fn put(&mut self, key: StorageKey<'static, BUFFER_KEY_INLINE>, value: &[u8]) {
            self.0.writes_in_mut(key.keyspace_id()).put(ByteArray::copy(key.bytes()), ByteArray::copy(value));
        }

        fn delete(&mut self, key: StorageKey<'static, BUFFER_KEY_INLINE>) {
            self.0.writes_in_mut(key.keyspace_id()).delete(ByteArray::copy(key.bytes()));
        }
    }

    fn create(dir: &TempDir) -> VectorIndex {
        VectorIndex::create(dir.path("live"))
    }

    fn validate(index: &VectorIndex, commit: &Commit) -> Result<(), VectorIndexError> {
        index.validate_commit(&commit.0).map_err(|error| *error.downcast().unwrap())
    }

    fn apply(index: &VectorIndex, sequence_number: u64, commit: &Commit) -> Result<(), VectorIndexError> {
        index.apply_commit(at(sequence_number), &commit.0).map_err(|error| *error.downcast().unwrap())
    }

    fn start_type(index: &VectorIndex, type_: u16, length: u16, sequence_number: u64) {
        apply(index, sequence_number, &Commit::default().start_type(type_, length)).unwrap()
    }

    fn insert_instance(index: &VectorIndex, type_: u16, id: u64, vector: &[f32], sequence_number: u64) {
        apply(index, sequence_number, &Commit::default().insert_instance(type_, id, vector)).unwrap()
    }

    fn get_parameters(index: &VectorIndex, type_: u16, opened_at: SequenceNumber) -> Option<VectorTypeParameters> {
        index.get_parameters_for_type(type_id(type_), opened_at)
    }

    fn count(index: &VectorIndex, type_: u16, opened_at: SequenceNumber) -> usize {
        index.get_count_for_type(type_id(type_), opened_at)
    }

    fn get(index: &VectorIndex, type_: u16, id: u64, opened_at: SequenceNumber) -> Option<Vec<f32>> {
        index.get_value_by_attr_vertex(instance_vertex(type_, id), opened_at)
    }

    /// The ids of the nearest instances, nearest first.
    fn find(index: &VectorIndex, type_: u16, query: &[f32], opened_at: SequenceNumber) -> Vec<u64> {
        index
            .search_attributes_by_approximate_nearest_neighbour(type_id(type_), query, 10, opened_at)
            .unwrap()
            .into_iter()
            .map(|(attribute, _)| attribute.vertex().attribute_id().unwrap_vector().as_type_vector_index_key())
            .collect()
    }

    fn save(index: &VectorIndex, checkpoint: &CheckpointReader) {
        index.save_to_path(&vector_index_dir(checkpoint)).unwrap()
    }

    fn load(checkpoint: &CheckpointReader, directory: PathBuf) -> VectorIndex {
        VectorIndex::load(Some(checkpoint), directory).unwrap()
    }

    fn vector_index_dir(checkpoint: &CheckpointReader) -> PathBuf {
        checkpoint.directory.join(VectorIndex::NAME)
    }

    /// The file of the sequence of `type_` that starts at `sequence_number`, in the index stored under `directory`.
    fn hot_file(directory: &Path, type_: u16, sequence_number: u64) -> PathBuf {
        directory.join(VectorIndex::type_dir_name(type_)).join(sequence_number.to_string()).join(HOT_SHARD_FILE_NAME)
    }

    fn modified(file: &Path) -> SystemTime {
        fs::metadata(file).unwrap().modified().unwrap()
    }

    fn is_empty(directory: &Path) -> bool {
        fs::read_dir(directory).map_or(true, |mut entries| entries.next().is_none())
    }

    fn has_no_types(index: &VectorIndex) -> bool {
        index.indices.read().unwrap().is_empty()
    }

    /// Type 1 has a sequence of length 2 from 4 with one instance, and an empty one of length 3 from 10.
    /// Type 7 has a sequence of length 4 from 11 with one instance.
    fn create_with_two_types(directory: PathBuf) -> VectorIndex {
        let index = VectorIndex::create(directory);
        start_type(&index, 1, 2, 4);
        insert_instance(&index, 1, 100, &[1.0, 0.0], 5);
        start_type(&index, 1, 3, 10);
        start_type(&index, 7, 4, 11);
        insert_instance(&index, 7, 200, &[0.0, 1.0, 0.0, 0.0], 12);
        index
    }

    fn assert_has_the_two_types(index: &VectorIndex) {
        assert_eq!(get(index, 1, 100, at(9)), Some(vec![1.0, 0.0]));
        assert_eq!(get_parameters(index, 1, at(10)), Some(parameters(3)), "an empty sequence is kept too");
        assert_eq!(count(index, 1, at(10)), 0);
        assert_eq!(find(index, 7, &[0.0, 1.0, 0.0, 0.0], LATEST), vec![200]);
    }

    /// One sequence of length 2 for type 1 from 4, with instance 100.
    fn create_with_one_instance(dir: &TempDir) -> VectorIndex {
        let index = create(dir);
        start_type(&index, 1, 2, 4);
        insert_instance(&index, 1, 100, &[1.0, 0.0], 5);
        index
    }

    fn vector_for(seed: u64) -> Vec<f32> {
        (0..64).map(|i| ((seed * 64 + i) as f32).sin()).collect()
    }

    /// One commit that inserts the instances `ids` of type 1, each with a vector of length 64.
    fn commit_of(ids: std::ops::Range<u64>) -> Commit {
        ids.fold(Commit::default(), |commit, id| commit.insert_instance(1, id << 8, &vector_for(id)))
    }

    // construction

    #[test]
    fn creating_new_has_no_parameters_and_no_instances_for_any_type() {
        let dir = TempDir::new();

        let index = create(&dir);

        assert_eq!(get_parameters(&index, 1, LATEST), None);
        assert_eq!(count(&index, 1, LATEST), 0);
    }

    #[test]
    fn loading_without_a_checkpoint_is_empty() {
        let dir = TempDir::new();

        let index = VectorIndex::load(None, dir.path("live")).unwrap();

        assert!(has_no_types(&index));
    }

    #[test]
    fn loading_from_a_checkpoint_that_has_no_vector_index_in_it_is_empty() {
        let dir = TempDir::new();
        let checkpoint = dir.checkpoint("checkpoint");
        fs::create_dir_all(&checkpoint.directory).unwrap();

        let index = load(&checkpoint, dir.path("live"));

        assert!(has_no_types(&index));
    }

    #[test]
    fn loading_from_a_checkpoint_has_every_type_sequence_and_instance_of_the_checkpoint() {
        let dir = TempDir::new();
        let checkpoint = dir.checkpoint("checkpoint");
        save(&create_with_two_types(dir.path("saved")), &checkpoint);

        let index = load(&checkpoint, dir.path("live"));

        assert_has_the_two_types(&index);
        assert!(hot_file(&dir.path("live"), 1, 4).exists());
    }

    #[test]
    fn loading_from_a_checkpoint_into_a_dir_that_already_has_files_removes_the_old_files() {
        let dir = TempDir::new();
        let checkpoint = dir.checkpoint("checkpoint");
        save(&create_with_two_types(dir.path("saved")), &checkpoint);
        fs::create_dir_all(dir.path("live").join("stale")).unwrap();

        load(&checkpoint, dir.path("live"));

        assert!(!dir.path("live").join("stale").exists());
    }

    #[test]
    fn saving_to_another_checkpoint_after_loading_from_one_leaves_the_first_unchanged() {
        let dir = TempDir::new();
        let (first, second) = (dir.checkpoint("first"), dir.checkpoint("second"));
        save(&create_with_one_instance(&dir), &first);
        let index = load(&first, dir.path("loaded"));

        insert_instance(&index, 1, 200, &[0.0, 1.0], 6);
        save(&index, &second);

        assert_eq!(count(&load(&first, dir.path("from_first")), 1, LATEST), 1);
        assert_eq!(count(&load(&second, dir.path("from_second")), 1, LATEST), 2);
    }

    #[test]
    fn loading_a_checkpoint_of_another_format_version_is_rejected() {
        let dir = TempDir::new();
        let checkpoint = dir.checkpoint("checkpoint");
        save(&create(&dir), &checkpoint);

        let results = [FORMAT_VERSION - 1, FORMAT_VERSION + 1].map(|version| {
            fs::write(vector_index_dir(&checkpoint).join(FORMAT_VERSION_FILE_NAME), format!("{version}\n")).unwrap();
            VectorIndex::load(Some(&checkpoint), dir.path("loaded"))
        });

        for result in results {
            assert!(matches!(result, Err(CheckpointLoadError::AdditionalDataDeserialise { .. })));
        }
    }

    #[test]
    fn loading_a_checkpoint_with_no_format_version_is_rejected() {
        let dir = TempDir::new();
        let checkpoint = dir.checkpoint("checkpoint");
        save(&create(&dir), &checkpoint);
        fs::remove_file(vector_index_dir(&checkpoint).join(FORMAT_VERSION_FILE_NAME)).unwrap();

        let result = VectorIndex::load(Some(&checkpoint), dir.path("loaded"));

        assert!(matches!(result, Err(CheckpointLoadError::AdditionalDataDeserialise { .. })));
    }

    // commit level: validate_commit

    #[test]
    fn validating_an_instance_of_the_right_length_is_accepted() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 4);

        let result = validate(&index, &Commit::default().insert_instance(1, 100, &[1.0, 0.0]));

        assert!(result.is_ok());
    }

    #[test]
    fn validating_an_instance_with_no_value_is_rejected() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 4);

        let result = validate(&index, &Commit::default().insert_instance_without_value(1, 100));

        assert!(matches!(result, Err(VectorIndexError::CommittedWithoutValue { .. })));
    }

    #[test]
    fn validating_an_instance_of_the_wrong_length_is_rejected() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 4);

        let result = validate(&index, &Commit::default().insert_instance(1, 100, &[1.0, 0.0, 0.0]));

        assert!(matches!(
            result,
            Err(VectorIndexError::DimensionMismatch { index_dimensions: 2, vector_dimensions: 3, .. })
        ));
    }

    #[test]
    fn validating_an_instance_of_a_type_that_has_no_sequence_is_rejected() {
        let dir = TempDir::new();
        let index = create(&dir);

        let result = validate(&index, &Commit::default().insert_instance(1, 100, &[1.0, 0.0]));

        assert!(matches!(result, Err(VectorIndexError::IndexMissing { .. })));
    }

    #[test]
    fn validating_a_commit_that_starts_a_type_and_inserts_into_it_checks_against_the_parameters_in_the_commit() {
        let dir = TempDir::new();
        let index = create(&dir);
        let starting_with = |vector: &[f32]| Commit::default().start_type(1, 3).insert_instance(1, 100, vector);

        let right_length = validate(&index, &starting_with(&[1.0, 0.0, 0.0]));
        let wrong_length = validate(&index, &starting_with(&[1.0, 0.0]));

        assert!(right_length.is_ok());
        assert!(matches!(wrong_length, Err(VectorIndexError::DimensionMismatch { .. })));
    }

    #[test]
    fn validating_a_commit_that_gives_a_type_new_parameters_and_inserts_an_instance_of_the_old_length_is_rejected() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 4);

        let result = validate(&index, &Commit::default().start_type(1, 3).insert_instance(1, 100, &[1.0, 0.0]));

        assert!(matches!(
            result,
            Err(VectorIndexError::DimensionMismatch { index_dimensions: 3, vector_dimensions: 2, .. })
        ));
    }

    #[test]
    fn validating_a_commit_that_only_deletes_instances_is_accepted() {
        let dir = TempDir::new();
        let index = create(&dir);

        let result = validate(&index, &Commit::default().delete_instance(1, 100));

        assert!(result.is_ok(), "a delete is not checked, so it passes even for a type that has no sequence");
    }

    #[test]
    fn validating_a_commit_with_nothing_for_the_index_is_accepted() {
        let dir = TempDir::new();
        let index = create(&dir);

        let no_writes = validate(&index, &Commit::default());
        let another_value_type = validate(&index, &Commit::default().insert_integer_instance(1, 5));

        assert!(no_writes.is_ok());
        assert!(another_value_type.is_ok());
    }

    #[test]
    fn validating_changes_nothing_in_the_index() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 4);

        validate(&index, &Commit::default().start_type(1, 3).insert_instance(1, 100, &[1.0, 0.0, 0.0])).unwrap();

        assert_eq!(get_parameters(&index, 1, LATEST), Some(parameters(2)));
        assert_eq!(count(&index, 1, LATEST), 0);
    }

    // commit level: apply_commit

    #[test]
    fn applying_a_commit_that_starts_a_type_returns_its_parameters_from_that_sequence_number_on() {
        let dir = TempDir::new();
        let index = create(&dir);

        apply(&index, 5, &Commit::default().start_type(1, 2)).unwrap();

        assert_eq!(get_parameters(&index, 1, at(4)), None);
        assert_eq!(get_parameters(&index, 1, at(5)), Some(parameters(2)));
        assert_eq!(get_parameters(&index, 1, LATEST), Some(parameters(2)));
    }

    #[test]
    fn applying_a_commit_that_inserts_instances_makes_them_found_from_that_sequence_number_on() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 4);
        let commit = Commit::default().insert_instance(1, 100, &[1.0, 0.0]).insert_instance(1, 200, &[0.0, 1.0]);

        apply(&index, 6, &commit).unwrap();

        for opened_at in [at(6), LATEST] {
            assert_eq!(count(&index, 1, opened_at), 2);
            assert_eq!(get(&index, 1, 200, opened_at), Some(vec![0.0, 1.0]));
            assert_eq!(find(&index, 1, &[1.0, 0.1], opened_at), vec![100, 200]);
        }
    }

    #[test]
    fn applying_a_commit_that_starts_a_type_and_inserts_instances_puts_them_in_the_new_sequence() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        apply(&index, 10, &Commit::default().start_type(1, 3).insert_instance(1, 200, &[0.0, 1.0, 0.0])).unwrap();

        assert_eq!(find(&index, 1, &[0.0, 1.0, 0.0], at(10)), vec![200]);
        assert_eq!(find(&index, 1, &[1.0, 0.0], at(9)), vec![100]);
    }

    #[test]
    fn applying_a_commit_that_starts_a_type_which_has_a_sequence_gives_a_new_one_without_the_old_instances() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        apply(&index, 10, &Commit::default().start_type(1, 2)).unwrap();

        assert_eq!(count(&index, 1, at(10)), 0);
        assert_eq!(count(&index, 1, at(9)), 1);
    }

    #[test]
    fn applying_a_commit_with_instances_of_two_types_gives_each_type_its_own() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 4);
        start_type(&index, 7, 2, 4);
        let commit = Commit::default().insert_instance(1, 100, &[1.0, 0.0]).insert_instance(7, 200, &[0.0, 1.0]);

        apply(&index, 5, &commit).unwrap();

        assert_eq!(find(&index, 1, &[1.0, 1.0], LATEST), vec![100]);
        assert_eq!(find(&index, 7, &[1.0, 1.0], LATEST), vec![200]);
    }

    #[test]
    fn applying_a_commit_that_inserts_an_instance_of_a_type_that_has_no_sequence_is_rejected() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 5);

        let never_started = apply(&index, 6, &Commit::default().insert_instance(7, 100, &[1.0, 0.0]));
        let before_the_first_sequence = apply(&index, 4, &Commit::default().insert_instance(1, 100, &[1.0, 0.0]));

        assert!(matches!(never_started, Err(VectorIndexError::IndexMissing { .. })));
        assert!(matches!(before_the_first_sequence, Err(VectorIndexError::IndexMissing { .. })));
    }

    #[test]
    fn applying_the_same_commit_twice_changes_nothing() {
        let dir = TempDir::new();
        let index = create(&dir);
        let commit = Commit::default().start_type(1, 2).insert_instance(1, 100, &[1.0, 0.0]);
        apply(&index, 5, &commit).unwrap();
        insert_instance(&index, 1, 200, &[0.0, 1.0], 6);

        apply(&index, 5, &commit).unwrap();

        assert_eq!(count(&index, 1, LATEST), 2, "the sequence is kept, with what was inserted after the first time");
        assert_eq!(get(&index, 1, 100, LATEST), Some(vec![1.0, 0.0]));
    }

    #[test]
    fn applying_a_commit_that_deletes_an_instance_or_a_type_changes_nothing_in_the_index() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        apply(&index, 6, &Commit::default().delete_instance(1, 100).delete_type(1)).unwrap();

        assert_eq!(get_parameters(&index, 1, LATEST), Some(parameters(2)));
        assert_eq!(get(&index, 1, 100, LATEST), Some(vec![1.0, 0.0]));
    }

    #[test]
    fn applying_a_commit_with_nothing_for_the_index_changes_nothing() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        apply(&index, 6, &Commit::default()).unwrap();
        apply(&index, 7, &Commit::default().insert_integer_instance(1, 5)).unwrap();

        assert_eq!(get_parameters(&index, 1, LATEST), Some(parameters(2)));
        assert_eq!(count(&index, 1, LATEST), 1);
    }

    // commit level: stores value

    #[test]
    fn stores_the_value_of_the_key_of_a_vector_instance() {
        let dir = TempDir::new();
        let index = create(&dir);
        let key = instance_key(1, 100);

        let stores = index.stores_value(key.keyspace_id(), key.bytes());

        assert!(stores);
    }

    #[test]
    fn does_not_store_the_value_of_any_other_key() {
        let dir = TempDir::new();
        let index = create(&dir);
        let (vector, integer, type_) = (instance_key(1, 100), integer_instance_key(1, 5), index_start_key(1));
        let another_keyspace = AttributeVertex::keyspace_for_long_encoding().id();
        assert_ne!(another_keyspace, vector.keyspace_id());

        let of_another_value_type = index.stores_value(integer.keyspace_id(), integer.bytes());
        let of_a_type = index.stores_value(type_.keyspace_id(), type_.bytes());
        let in_another_keyspace = index.stores_value(another_keyspace, vector.bytes());

        assert!(!of_another_value_type);
        assert!(!of_a_type);
        assert!(!in_another_keyspace);
    }

    // type read

    #[test]
    fn get_parameters_of_a_type_that_was_never_started_is_none() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        let found = get_parameters(&index, 7, LATEST);

        assert_eq!(found, None);
    }

    #[test]
    fn get_parameters_before_the_first_sequence_of_a_type_is_none() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        let found = get_parameters(&index, 1, at(3));

        assert_eq!(found, None);
    }

    #[test]
    fn get_parameters_of_a_type_with_two_sequences_returns_those_of_the_sequence_at_each_sequence_number() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 4);
        start_type(&index, 1, 3, 10);

        let found = [at(4), at(9), at(10), LATEST].map(|opened_at| get_parameters(&index, 1, opened_at));

        assert_eq!(found, [Some(parameters(2)), Some(parameters(2)), Some(parameters(3)), Some(parameters(3))]);
    }

    #[test]
    fn get_parameters_of_two_types_returns_each_its_own() {
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 4);
        start_type(&index, 7, 3, 4);

        let found = [1, 7].map(|type_| get_parameters(&index, type_, LATEST));

        assert_eq!(found, [Some(parameters(2)), Some(parameters(3))]);
    }

    // instance read

    #[test]
    fn a_type_that_was_never_started_has_no_instances() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        let counted = count(&index, 7, LATEST);
        let got = get(&index, 7, 100, LATEST);
        let found = find(&index, 7, &[1.0, 0.0], LATEST);

        assert_eq!(counted, 0);
        assert_eq!(got, None);
        assert!(found.is_empty());
    }

    #[test]
    fn a_type_has_no_instances_before_its_first_sequence() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        let counted = count(&index, 1, at(3));
        let got = get(&index, 1, 100, at(3));
        let found = find(&index, 1, &[1.0, 0.0], at(3));

        assert_eq!(counted, 0);
        assert_eq!(got, None);
        assert!(found.is_empty());
    }

    #[test]
    fn a_type_with_two_sequences_reads_only_the_instances_of_the_sequence_at_each_sequence_number() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);
        start_type(&index, 1, 3, 10);
        insert_instance(&index, 1, 200, &[0.0, 1.0, 0.0], 12);

        for opened_at in [at(4), at(5), at(9)] {
            assert_eq!(count(&index, 1, opened_at), 1);
            assert_eq!(get(&index, 1, 100, opened_at), Some(vec![1.0, 0.0]));
            assert_eq!(get(&index, 1, 200, opened_at), None);
            assert_eq!(find(&index, 1, &[1.0, 0.0], opened_at), vec![100]);
        }
        for opened_at in [at(10), at(12), LATEST] {
            assert_eq!(count(&index, 1, opened_at), 1);
            assert_eq!(get(&index, 1, 200, opened_at), Some(vec![0.0, 1.0, 0.0]));
            assert_eq!(get(&index, 1, 100, opened_at), None);
            assert_eq!(find(&index, 1, &[0.0, 1.0, 0.0], opened_at), vec![200]);
        }
    }

    #[test]
    fn the_instances_of_one_type_are_not_read_through_another() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);
        start_type(&index, 7, 2, 4);

        let counted = count(&index, 7, LATEST);
        let got = get(&index, 7, 100, LATEST);
        let found = find(&index, 7, &[1.0, 0.0], LATEST);

        assert_eq!(counted, 0);
        assert_eq!(got, None);
        assert!(found.is_empty());
    }

    #[test]
    fn find_by_ann_returns_attributes_of_the_asked_type_each_with_its_distance() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);
        insert_instance(&index, 1, 200, &[0.0, 1.0], 6);

        let found =
            index.search_attributes_by_approximate_nearest_neighbour(type_id(1), &[1.0, 0.0], 10, LATEST).unwrap();

        let (attributes, distances): (Vec<_>, Vec<_>) = found.into_iter().unzip();
        let vertices = attributes.iter().map(|attribute| attribute.vertex()).collect::<Vec<_>>();
        assert_eq!(vertices, vec![instance_vertex(1, 100), instance_vertex(1, 200)]);
        assert!(distances[0].abs() < 1e-6 && (distances[1] - 1.0).abs() < 1e-6, "{distances:?}");
    }

    // concurrency

    #[test]
    fn finding_and_counting_while_commits_insert_instances_from_many_threads_at_the_same_time() {
        const ADDED_BEFORE: u64 = 2000;
        const ADDED_PER_THREAD: u64 = 200;
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 64, 1);
        apply(&index, 2, &commit_of(0..ADDED_BEFORE)).unwrap();
        let threads = 8 * thread::available_parallelism().unwrap().get() as u64;
        let start = Barrier::new(threads as usize);

        thread::scope(|scope| {
            for thread in 0..threads {
                let (index, start) = (&index, &start);
                scope.spawn(move || {
                    start.wait();
                    for i in 0..ADDED_PER_THREAD {
                        let id = ADDED_BEFORE + thread * ADDED_PER_THREAD + i;
                        assert_eq!(find(index, 1, &vector_for(id + 7), LATEST).len(), 10);
                        assert!(count(index, 1, LATEST) >= ADDED_BEFORE as usize);
                        insert_instance(index, 1, id << 8, &vector_for(id), 3 + id);
                    }
                });
            }
        });

        assert_eq!(count(&index, 1, LATEST), (ADDED_BEFORE + threads * ADDED_PER_THREAD) as usize);
    }

    #[test]
    fn reading_a_type_while_commits_start_new_sequences_for_it_sees_the_old_sequence_or_a_new_one() {
        const SEQUENCES: u64 = 200;
        const READS_PER_THREAD: usize = 20_000;
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 2, 1);
        insert_instance(&index, 1, 100, &[1.0, 0.0], 1);

        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..READS_PER_THREAD {
                        assert_eq!(count(&index, 1, at(1)), 1, "the first sequence is not changed by a new one");
                        let latest = get_parameters(&index, 1, LATEST).map(|parameters| parameters.length);
                        assert!(matches!(latest, Some(2 | 3)), "{latest:?}");
                    }
                });
            }
            for sequence_number in 2..=SEQUENCES {
                start_type(&index, 1, 2 + (sequence_number % 2) as u16, sequence_number);
            }
        });

        assert_eq!(get_parameters(&index, 1, LATEST), Some(parameters(2 + (SEQUENCES % 2) as u16)));
        assert_eq!(count(&index, 1, at(1)), 1);
    }

    #[test]
    fn saving_while_commits_are_applied_gives_checkpoints_that_load() {
        const ADDED_BEFORE: u64 = 100;
        const ADDED_DURING: u64 = 500;
        let dir = TempDir::new();
        let index = create(&dir);
        start_type(&index, 1, 64, 1);
        apply(&index, 2, &commit_of(0..ADDED_BEFORE)).unwrap();
        let checkpoints = ["first", "second", "third"].map(|name| dir.checkpoint(name));

        thread::scope(|scope| {
            scope.spawn(|| {
                for id in ADDED_BEFORE..ADDED_BEFORE + ADDED_DURING {
                    insert_instance(&index, 1, id << 8, &vector_for(id), 3 + id);
                }
            });
            checkpoints.iter().for_each(|checkpoint| save(&index, checkpoint));
        });

        for (checkpoint, name) in checkpoints.iter().zip(["from_first", "from_second", "from_third"]) {
            let loaded = count(&load(checkpoint, dir.path(name)), 1, LATEST) as u64;
            assert!((ADDED_BEFORE..=ADDED_BEFORE + ADDED_DURING).contains(&loaded), "{loaded}");
        }
    }

    // database level: save

    #[test]
    fn saving_when_empty_then_loading_is_empty() {
        let dir = TempDir::new();
        let index = create(&dir);
        let checkpoint = dir.checkpoint("checkpoint");

        save(&index, &checkpoint);

        assert!(has_no_types(&load(&checkpoint, dir.path("loaded"))));
    }

    #[test]
    fn saving_then_loading_has_every_type_sequence_and_instance() {
        let dir = TempDir::new();
        let index = create_with_two_types(dir.path("live"));
        let checkpoint = dir.checkpoint("checkpoint");

        save(&index, &checkpoint);

        for (type_, sequence_number) in [(1, 4), (1, 10), (7, 11)] {
            assert!(hot_file(&vector_index_dir(&checkpoint), type_, sequence_number).exists());
        }
        assert_has_the_two_types(&load(&checkpoint, dir.path("loaded")));
    }

    #[test]
    fn saving_writes_the_format_version() {
        let dir = TempDir::new();
        let index = create(&dir);
        let checkpoint = dir.checkpoint("checkpoint");

        save(&index, &checkpoint);

        let version = fs::read_to_string(vector_index_dir(&checkpoint).join(FORMAT_VERSION_FILE_NAME)).unwrap();
        assert_eq!(version, format!("{FORMAT_VERSION}\n"));
    }

    #[test]
    fn saving_twice_with_no_change_in_between_rewrites_no_file() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);
        save(&index, &dir.checkpoint("first"));
        let written = modified(&hot_file(&dir.path("live"), 1, 4));

        save(&index, &dir.checkpoint("second"));

        assert_eq!(modified(&hot_file(&dir.path("live"), 1, 4)), written);
        assert_eq!(count(&load(&dir.checkpoint("second"), dir.path("loaded")), 1, LATEST), 1);
    }

    #[test]
    fn saving_after_changing_one_type_rewrites_only_its_file_and_each_checkpoint_loads_with_its_own_content() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);
        start_type(&index, 7, 2, 4);
        insert_instance(&index, 7, 200, &[0.0, 1.0], 5);
        let (first, second) = (dir.checkpoint("first"), dir.checkpoint("second"));
        save(&index, &first);
        let written = [1, 7].map(|type_| modified(&hot_file(&dir.path("live"), type_, 4)));

        insert_instance(&index, 7, 300, &[0.0, -1.0], 6);
        save(&index, &second);

        let rewritten = [1, 7].map(|type_| modified(&hot_file(&dir.path("live"), type_, 4)));
        assert_eq!(rewritten[0], written[0]);
        assert_ne!(rewritten[1], written[1]);
        assert_eq!(count(&load(&first, dir.path("from_first")), 7, LATEST), 1);
        assert_eq!(count(&load(&second, dir.path("from_second")), 7, LATEST), 2);
    }

    #[test]
    fn after_saving_the_index_still_returns_what_it_had_and_accepts_more_commits() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        save(&index, &dir.checkpoint("checkpoint"));

        assert_eq!(get(&index, 1, 100, LATEST), Some(vec![1.0, 0.0]));
        insert_instance(&index, 1, 200, &[0.0, 1.0], 6);
        start_type(&index, 7, 3, 7);
        assert_eq!(count(&index, 1, LATEST), 2);
        assert_eq!(get_parameters(&index, 7, LATEST), Some(parameters(3)));
    }

    // database level: clear

    #[test]
    fn clearing_leaves_no_parameters_and_no_instances() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);

        index.clear().unwrap();

        assert_eq!(get_parameters(&index, 1, LATEST), None);
        assert_eq!(count(&index, 1, LATEST), 0);
        assert_eq!(get(&index, 1, 100, LATEST), None);
        assert!(find(&index, 1, &[1.0, 0.0], LATEST).is_empty());
    }

    #[test]
    fn clearing_empties_the_dir() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);
        save(&index, &dir.checkpoint("checkpoint"));
        assert!(!is_empty(&dir.path("live")));

        index.clear().unwrap();

        assert!(is_empty(&dir.path("live")));
    }

    #[test]
    fn clearing_when_already_empty_does_nothing() {
        let dir = TempDir::new();
        let index = create(&dir);

        let result = index.clear();

        assert!(result.is_ok());
        assert!(has_no_types(&index));
    }

    #[test]
    fn applying_commits_after_clearing_works_as_on_a_new_index() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);
        save(&index, &dir.checkpoint("checkpoint"));
        index.clear().unwrap();

        apply(&index, 2, &Commit::default().start_type(1, 3).insert_instance(1, 200, &[0.0, 1.0, 0.0])).unwrap();

        assert_eq!(get_parameters(&index, 1, LATEST), Some(parameters(3)));
        assert_eq!(find(&index, 1, &[0.0, 1.0, 0.0], LATEST), vec![200]);
        assert_eq!(get(&index, 1, 100, LATEST), None);
    }

    #[test]
    fn a_sequence_from_before_clearing_is_not_in_a_checkpoint_saved_after_it() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);
        let (before, after) = (dir.checkpoint("before"), dir.checkpoint("after"));
        save(&index, &before);

        index.clear().unwrap();
        start_type(&index, 1, 2, 20);
        save(&index, &after);

        assert!(!hot_file(&vector_index_dir(&after), 1, 4).exists());
        let loaded = load(&after, dir.path("loaded"));
        assert_eq!(get_parameters(&loaded, 1, at(19)), None);
        assert_eq!(count(&loaded, 1, LATEST), 0);
    }

    #[test]
    fn a_checkpoint_saved_before_clearing_still_loads_with_its_content() {
        let dir = TempDir::new();
        let index = create_with_one_instance(&dir);
        let checkpoint = dir.checkpoint("checkpoint");
        save(&index, &checkpoint);

        index.clear().unwrap();

        assert_eq!(get(&load(&checkpoint, dir.path("loaded")), 1, 100, LATEST), Some(vec![1.0, 0.0]));
    }
}
