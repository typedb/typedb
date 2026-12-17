/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    collections::{BTreeMap, HashMap},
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
        value_type::{ValueTypeCategory, VectorIndexStart, VectorPrecision, VectorTypeParameters},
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

use super::per_type_vector_index::{
    HOT_SHARD_FILE_NAME, PerTypeVectorIndex, invalid_data, parse_type_dir_name, type_dir_name,
};
use crate::thing::{ThingAPI, attribute::Attribute};

/// Each type's indexes, by the sequence number of the commit that started them. A type starts a new index when it is
/// created or its shape changes; both require it to have no instances, so a snapshot only ever needs one of them.
type IndexesByType = HashMap<TypeID, BTreeMap<SequenceNumber, Arc<PerTypeVectorIndex>>>;

#[derive(Default)]
pub struct VectorIndex {
    indexes: RwLock<Arc<IndexesByType>>,
    live_directory: Option<PathBuf>,
}

/// What a transaction opened at `opened_at` reads: for each type, the last index started at or before that.
#[derive(Clone)]
pub struct VectorIndexView {
    indexes: Arc<IndexesByType>,
    opened_at: SequenceNumber,
}

impl Default for VectorIndexView {
    fn default() -> Self {
        VectorIndex::new().latest_view()
    }
}

impl VectorIndexView {
    fn get_index_for_type(&self, type_id: TypeID) -> Option<&Arc<PerTypeVectorIndex>> {
        self.indexes.get(&type_id)?.range(..=self.opened_at).next_back().map(|(_, index)| index)
    }

    pub fn get_shape_for_type(&self, type_id: TypeID) -> Option<VectorTypeParameters> {
        self.get_index_for_type(type_id).map(|index| index.get_shape())
    }

    /// Counts every vector in the type's index, including deleted ones.
    pub fn get_count_for_type(&self, type_id: TypeID) -> usize {
        self.get_index_for_type(type_id).map_or(0, |index| index.get_count())
    }

    /// The results may include vectors that are deleted or too recent: the caller checks them against its snapshot.
    pub fn search_attributes_by_approximate_nearest_neighbour(
        &self,
        type_id: TypeID,
        reference_point: &[f32],
        count: usize,
    ) -> Vec<(Attribute, f32)> {
        let Some(index) = self.get_index_for_type(type_id) else { return Vec::new() };
        index
            .search_by_approximate_nearest_neighbour(reference_point, count)
            .into_iter()
            .map(|(key, distance)| {
                let id = AttributeID::Vector(VectorAttributeID::from_type_vector_index_key(key));
                (Attribute::new(AttributeVertex::new(type_id, id)), distance)
            })
            .collect()
    }

    pub fn get_value_by_attr_vertex(&self, vertex: AttributeVertex) -> Option<Vec<f32>> {
        self.get_value_by_key(vertex.type_id_(), vertex.attribute_id().unwrap_vector().as_type_vector_index_key())
    }

    pub fn get_value_by_key(&self, type_id: TypeID, key: u64) -> Option<Vec<f32>> {
        self.get_index_for_type(type_id)?.get_value(key)
    }
}

impl VectorIndex {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create(live_directory: PathBuf) -> Self {
        Self { live_directory: Some(live_directory), ..Self::new() }
    }

    pub fn load(checkpoint: Option<&CheckpointReader>, live_directory: PathBuf) -> Result<Self, CheckpointLoadError> {
        let index = match checkpoint {
            Some(reader) => match reader.get_additional_data::<Self>() {
                Ok(index) => index,
                Err(CheckpointLoadError::AdditionalDataNotFound { .. }) => Self::new(),
                Err(err) => return Err(err),
            },
            None => Self::new(),
        };
        // The next checkpoint writes every live file again, so whatever is left from before the restart is unused.
        match fs::remove_dir_all(&live_directory) {
            Err(err) if err.kind() != io::ErrorKind::NotFound => {
                return Err(CheckpointLoadError::AdditionalDataIO {
                    name: Self::NAME.to_owned(),
                    source: Arc::new(err),
                });
            }
            _ => Ok(Self { live_directory: Some(live_directory), ..index }),
        }
    }

    pub fn latest_view(&self) -> VectorIndexView {
        self.open_view(SequenceNumber::MAX)
    }

    pub fn open_view(&self, opened_at: SequenceNumber) -> VectorIndexView {
        VectorIndexView { indexes: self.indexes.read().unwrap().clone(), opened_at }
    }

    fn start_index_for_type(
        &self,
        type_id: TypeID,
        start: SequenceNumber,
        shape: VectorTypeParameters,
    ) -> Result<Arc<PerTypeVectorIndex>, VectorIndexError> {
        let mut indexes = self.indexes.write().unwrap();
        // Recovery replays commits that the checkpoint may already contain.
        if let Some(existing) = indexes.get(&type_id).and_then(|by_start| by_start.get(&start)) {
            return Ok(existing.clone());
        }
        let index = Arc::new(PerTypeVectorIndex::create(shape)?);
        Arc::make_mut(&mut indexes).entry(type_id).or_default().insert(start, index.clone());
        Ok(index)
    }

    /// The index that a commit at `sequence_number` inserts into. A type from before index starts were recorded has
    /// none, so its vectors go into an index that starts at the beginning.
    fn get_or_create_index_for_insert(
        &self,
        type_id: TypeID,
        sequence_number: SequenceNumber,
        dimensions: usize,
    ) -> Result<Arc<PerTypeVectorIndex>, VectorIndexError> {
        match self.open_view(sequence_number).get_index_for_type(type_id) {
            Some(index) => Ok(index.clone()),
            None => {
                let shape = VectorTypeParameters::new(dimensions as u16, VectorPrecision::Float32);
                self.start_index_for_type(type_id, SequenceNumber::MIN, shape)
            }
        }
    }

    pub fn clear(&self) {
        *self.indexes.write().unwrap() = Arc::default();
    }
}

impl SecondaryStore for VectorIndex {
    fn stores_value(&self, keyspace_id: KeyspaceId, key: &[u8]) -> bool {
        AttributeVertex::is_vector_attribute_vertex(keyspace_id, key)
    }

    fn validate_commit(&self, operations: &OperationsBuffer) -> Result<(), Box<dyn Error + Send + Sync>> {
        let mut pending: HashMap<TypeID, (usize, usize)> = HashMap::new();
        for (vertex, value) in inserted_vectors(operations) {
            if value.is_empty() {
                return Err(Box::new(VectorIndexError::CommittedWithoutValue { vertex: format!("{vertex:?}") }));
            }
            let dimensions = VectorBytes::<BUFFER_VALUE_INLINE>::new(Bytes::Reference(value)).dimensions();
            let (existing_dimensions, count) = pending.entry(vertex.type_id_()).or_insert((dimensions, 0));
            if *existing_dimensions != dimensions {
                return Err(Box::new(VectorIndexError::ConflictingDimensionsInCommit {
                    first: *existing_dimensions,
                    second: dimensions,
                }));
            }
            *count += 1;
        }
        let started: HashMap<TypeID, VectorTypeParameters> = started_indexes(operations).collect();
        for (type_id, (dimensions, count)) in pending {
            if !started.contains_key(&type_id) {
                self.get_or_create_index_for_insert(type_id, SequenceNumber::MAX, dimensions)?
                    .reserve(dimensions, count)?;
            }
        }
        Ok(())
    }

    fn apply_commit(
        &self,
        sequence_number: SequenceNumber,
        operations: &OperationsBuffer,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        for (type_id, shape) in started_indexes(operations) {
            self.start_index_for_type(type_id, sequence_number, shape)?;
        }
        let mut inserts_by_type: HashMap<TypeID, Vec<(u64, Vec<f32>)>> = HashMap::new();
        for (vertex, value) in inserted_vectors(operations) {
            let key = vertex.attribute_id().unwrap_vector().as_type_vector_index_key();
            let vector = VectorBytes::new(Bytes::<BUFFER_VALUE_INLINE>::Reference(value)).as_vector();
            inserts_by_type.entry(vertex.type_id_()).or_default().push((key, vector));
        }
        for (type_id, inserts) in inserts_by_type {
            let dimensions = inserts[0].1.len();
            self.get_or_create_index_for_insert(type_id, sequence_number, dimensions)?.insert_all(&inserts)?;
        }
        Ok(())
    }
}

fn started_indexes(operations: &OperationsBuffer) -> impl Iterator<Item = (TypeID, VectorTypeParameters)> + '_ {
    let prefix = TypeVertexProperty::build_prefix();
    let type_properties = (Bound::Included(prefix.bytes()), Bound::Unbounded);
    operations
        .writes_in(prefix.keyspace_id())
        .writes()
        .range::<[u8], _>(type_properties)
        .map_while(|(key, write)| Some((TypeVertexProperty::try_decode(key)?, write)))
        .filter(|(property, _)| property.infix() == VectorIndexStart::INFIX)
        .filter_map(|(property, write)| {
            let VectorIndexStart(shape) = VectorIndexStart::from_key_value_bytes(&[], written_value(write)?);
            Some((property.type_vertex().type_id_(), shape))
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
        .filter_map(|(key, write)| Some((AttributeVertex::decode(key), written_value(write)?)))
}

fn written_value(write: &StorageWrite) -> Option<&ByteArray<BUFFER_VALUE_INLINE>> {
    match write {
        StorageWrite::Insert { value } | StorageWrite::Put { value, .. } => Some(value),
        StorageWrite::Delete { .. } => None,
    }
}

impl CheckpointAdditionalData for VectorIndex {
    const NAME: &'static str = "VECTOR_INDEX";

    fn save_to_path(&self, path: &Path) -> io::Result<()> {
        fs::create_dir_all(path)?;
        for (type_id, by_start) in self.latest_view().indexes.iter() {
            let type_dir = PathBuf::from(type_dir_name(u16::from_be_bytes(type_id.to_bytes())));
            for (start, index) in by_start {
                let dir = type_dir.join(start.number().to_string());
                let live_dir = self.live_directory.as_ref().map(|live| live.join(&dir));
                index.checkpoint_to(live_dir.as_deref(), &path.join(&dir))?;
            }
            durability::sync_directory(path.join(type_dir))?;
        }
        write_format_version(path)
    }

    fn load_from_path(dir: &Path) -> io::Result<Self> {
        check_format_version(dir)?;
        let mut indexes = IndexesByType::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let Some(type_id) = entry.file_name().to_str().and_then(parse_type_dir_name) else { continue };
            let by_start = load_indexes_of_type(&entry.path())?;
            indexes.insert(TypeID::decode(type_id.to_be_bytes()), by_start);
        }
        Ok(Self { indexes: RwLock::new(Arc::new(indexes)), live_directory: None })
    }
}

fn load_indexes_of_type(type_dir: &Path) -> io::Result<BTreeMap<SequenceNumber, Arc<PerTypeVectorIndex>>> {
    // Format 1 had a single index per type, directly in the type's directory.
    if type_dir.join(HOT_SHARD_FILE_NAME).exists() {
        return Ok(BTreeMap::from([(SequenceNumber::MIN, Arc::new(PerTypeVectorIndex::load(type_dir)?))]));
    }
    let mut by_start = BTreeMap::new();
    for entry in fs::read_dir(type_dir)? {
        let entry = entry?;
        let Some(start) = entry.file_name().to_str().and_then(|name| name.parse::<u64>().ok()) else { continue };
        by_start.insert(SequenceNumber::new(start), Arc::new(PerTypeVectorIndex::load(&entry.path())?));
    }
    Ok(by_start)
}

const FORMAT_VERSION_FILE_NAME: &str = "VERSION";

/// Bumped whenever the checkpoint layout changes, so an older TypeDB refuses a newer checkpoint.
const FORMAT_VERSION: u32 = 2;

fn write_format_version(dir: &Path) -> io::Result<()> {
    let mut file = File::create(dir.join(FORMAT_VERSION_FILE_NAME))?;
    file.write_all(format!("{FORMAT_VERSION}\n").as_bytes())?;
    file.sync_all()?;
    durability::sync_directory(dir)
}

fn check_format_version(dir: &Path) -> io::Result<()> {
    let version = fs::read_to_string(dir.join(FORMAT_VERSION_FILE_NAME))?;
    match version.trim().parse::<u32>() {
        Ok(1..=FORMAT_VERSION) => Ok(()),
        _ => Err(invalid_data(format!("unsupported vector index format version: '{}'", version.trim()))),
    }
}

impl Error for VectorIndexError {}

impl fmt::Debug for VectorIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.latest_view(), f)
    }
}

impl fmt::Debug for VectorIndexView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let counts = self.indexes.keys().map(|&type_id| (type_id, self.get_count_for_type(type_id)));
        f.debug_map().entries(counts).finish()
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
        ConflictingDimensionsInCommit(5, "Conflicting vector dimensions ({first} and {second}) for one attribute type in a single commit.", first: usize, second: usize),
        CommittedWithoutValue(6, "Vector attribute committed without a value: {vertex}.", vertex: String),
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn type_id(id: u16) -> TypeID {
        TypeID::decode(id.to_be_bytes())
    }

    fn shape(dimensions: u16) -> VectorTypeParameters {
        VectorTypeParameters::new(dimensions, VectorPrecision::Float32)
    }

    fn start(store: &VectorIndex, type_id: TypeID, at: u64, dimensions: u16) {
        store.start_index_for_type(type_id, SequenceNumber::new(at), shape(dimensions)).unwrap();
    }

    fn insert(
        store: &VectorIndex,
        type_id: TypeID,
        at: u64,
        key: u64,
        vector: Vec<f32>,
    ) -> Result<(), VectorIndexError> {
        store
            .get_or_create_index_for_insert(type_id, SequenceNumber::new(at), vector.len())?
            .insert_all(&[(key, vector)])
    }

    fn view_at(store: &VectorIndex, opened_at: u64) -> VectorIndexView {
        store.open_view(SequenceNumber::new(opened_at))
    }

    fn search(view: &VectorIndexView, type_id: TypeID, reference_point: &[f32]) -> Vec<u64> {
        view.search_attributes_by_approximate_nearest_neighbour(type_id, reference_point, 10)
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

    #[test]
    fn a_view_reads_the_last_index_started_by_the_time_it_opened() {
        let type_id = type_id(1);
        let store = VectorIndex::new();
        start(&store, type_id, 4, 2);
        insert(&store, type_id, 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id, 10, 3);
        insert(&store, type_id, 12, 200, vec![0.0, 1.0, 0.0]).unwrap();

        assert_eq!(view_at(&store, 3).get_shape_for_type(type_id), None);
        for opened_at in [4, 5, 9] {
            let view = view_at(&store, opened_at);
            assert_eq!(view.get_shape_for_type(type_id), Some(shape(2)), "opened at {opened_at}");
            assert_eq!(search(&view, type_id, &[1.0, 0.0]), vec![100]);
            assert_eq!(view.get_value_by_key(type_id, 200), None);
        }
        for view in [view_at(&store, 10), view_at(&store, 12), store.latest_view()] {
            assert_eq!(view.get_shape_for_type(type_id), Some(shape(3)));
            assert_eq!(search(&view, type_id, &[0.0, 1.0, 0.0]), vec![200]);
            assert_eq!(view.get_value_by_key(type_id, 100), None);
        }
    }

    #[test]
    fn a_new_index_with_the_same_shape_does_not_share_vectors_with_the_old_one() {
        let type_id = type_id(1);
        let store = VectorIndex::new();
        start(&store, type_id, 4, 2);
        insert(&store, type_id, 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id, 10, 2);
        insert(&store, type_id, 12, 200, vec![0.0, 1.0]).unwrap();

        assert_eq!(view_at(&store, 9).get_count_for_type(type_id), 1);
        assert_eq!(search(&view_at(&store, 12), type_id, &[1.0, 1.0]), vec![200]);
    }

    #[test]
    fn replaying_commits_the_checkpoint_already_contains_changes_nothing() {
        let type_id = type_id(1);
        let store = VectorIndex::new();
        start(&store, type_id, 4, 2);
        insert(&store, type_id, 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id, 10, 3);
        insert(&store, type_id, 12, 200, vec![0.0, 1.0, 0.0]).unwrap();

        insert(&store, type_id, 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id, 10, 3);
        insert(&store, type_id, 12, 200, vec![0.0, 1.0, 0.0]).unwrap();
        assert_eq!(view_at(&store, 9).get_count_for_type(type_id), 1);
        assert_eq!(store.latest_view().get_count_for_type(type_id), 1);
    }

    #[test]
    fn a_type_without_a_recorded_start_has_one_index_from_the_beginning() {
        let store = VectorIndex::new();
        assert_eq!(store.latest_view().get_count_for_type(type_id(1)), 0);
        assert!(search(&store.latest_view(), type_id(1), &[1.0, 0.0]).is_empty());

        insert(&store, type_id(1), 13, 100, vec![1.0, 0.0]).unwrap();
        insert(&store, type_id(1), 12, 200, vec![0.0, 1.0]).unwrap();
        assert_eq!(view_at(&store, 13).get_count_for_type(type_id(1)), 2);
        assert_eq!(store.latest_view().get_value_by_key(type_id(2), 100), None, "other types are untouched");
    }

    #[test]
    fn insert_with_mismatched_dimensions_is_rejected() {
        let store = VectorIndex::new();
        insert(&store, type_id(1), 5, 100, vec![1.0, 0.0, 0.0]).unwrap();
        assert!(insert(&store, type_id(1), 6, 200, vec![1.0, 0.0]).is_err());
        assert_eq!(store.latest_view().get_count_for_type(type_id(1)), 1);
        assert_eq!(store.latest_view().get_value_by_key(type_id(1), 200), None);
    }

    #[test]
    fn checkpoint_roundtrip_keeps_every_index() {
        let store = VectorIndex::new();
        start(&store, type_id(1), 4, 2);
        insert(&store, type_id(1), 5, 100, vec![1.0, 0.0]).unwrap();
        start(&store, type_id(1), 10, 3);
        start(&store, type_id(7), 11, 4);
        insert(&store, type_id(7), 12, 200, vec![0.0, 1.0, 0.0, 0.0]).unwrap();

        let root = temp_root("roundtrip");
        let dir = root.join("extension");
        store.save_to_path(&dir).unwrap();
        assert!(hot_file(&dir, "0x0001", "4").exists());
        assert!(hot_file(&dir, "0x0001", "10").exists());
        assert!(hot_file(&dir, "0x0007", "11").exists());
        assert_eq!(fs::read_to_string(dir.join(FORMAT_VERSION_FILE_NAME)).unwrap(), "2\n");

        let loaded = VectorIndex::load_from_path(&dir).unwrap();
        assert_eq!(view_at(&loaded, 9).get_value_by_key(type_id(1), 100), Some(vec![1.0, 0.0]));
        assert_eq!(view_at(&loaded, 10).get_shape_for_type(type_id(1)), Some(shape(3)), "empty indexes are kept too");
        assert_eq!(view_at(&loaded, 10).get_count_for_type(type_id(1)), 0);
        assert_eq!(search(&loaded.latest_view(), type_id(7), &[0.0, 1.0, 0.0, 0.0]), vec![200]);

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn checkpoint_save_reuses_live_files_for_clean_indexes_and_rewrites_dirty_ones() {
        let root = temp_root("dirty");
        let live = root.join("live");
        let store = VectorIndex::create(live.clone());
        start(&store, type_id(1), 4, 2);
        start(&store, type_id(7), 4, 2);
        insert(&store, type_id(1), 5, 100, vec![1.0, 0.0]).unwrap();
        insert(&store, type_id(7), 5, 200, vec![0.0, 1.0]).unwrap();

        let (first, second) = (root.join("first"), root.join("second"));
        store.save_to_path(&first).unwrap();
        let written = |type_id| fs::metadata(hot_file(&live, type_id, "4")).unwrap().modified().unwrap();
        let (clean, dirty) = (written("0x0001"), written("0x0007"));

        insert(&store, type_id(7), 6, 300, vec![0.0, -1.0]).unwrap();
        store.save_to_path(&second).unwrap();
        assert_eq!(written("0x0001"), clean);
        assert_ne!(written("0x0007"), dirty);

        let loaded = VectorIndex::load_from_path(&second).unwrap().latest_view();
        assert_eq!(loaded.get_value_by_key(type_id(1), 100), Some(vec![1.0, 0.0]));
        assert_eq!(loaded.get_value_by_key(type_id(7), 200), Some(vec![0.0, 1.0]));
        assert_eq!(loaded.get_value_by_key(type_id(7), 300), Some(vec![0.0, -1.0]));
        assert_eq!(VectorIndex::load_from_path(&first).unwrap().latest_view().get_count_for_type(type_id(7)), 1);

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn empty_store_checkpoint_roundtrip() {
        let root = temp_root("empty");
        let dir = root.join("extension");
        VectorIndex::new().save_to_path(&dir).unwrap();
        assert!(VectorIndex::load_from_path(&dir).unwrap().latest_view().indexes.is_empty());
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn load_reads_the_single_index_per_type_of_format_1() {
        let root = temp_root("format_1");
        let index = PerTypeVectorIndex::create(shape(2)).unwrap();
        index.insert_all(&[(100, vec![1.0, 0.0])]).unwrap();
        index.checkpoint_to(None, &root.join("0x0001")).unwrap();
        fs::write(root.join(FORMAT_VERSION_FILE_NAME), "1\n").unwrap();

        let loaded = VectorIndex::load_from_path(&root).unwrap();
        assert_eq!(view_at(&loaded, 1).get_value_by_key(type_id(1), 100), Some(vec![1.0, 0.0]));

        let next = root.join("next");
        loaded.save_to_path(&next).unwrap();
        assert!(hot_file(&next, "0x0001", "0").exists());

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn load_rejects_other_format_versions() {
        let root = temp_root("version");
        let dir = root.join("extension");
        VectorIndex::new().save_to_path(&dir).unwrap();

        fs::write(dir.join(FORMAT_VERSION_FILE_NAME), format!("{}\n", FORMAT_VERSION + 1)).unwrap();
        let error = VectorIndex::load_from_path(&dir).unwrap_err();
        assert!(error.to_string().contains("unsupported vector index format version"));

        fs::remove_file(dir.join(FORMAT_VERSION_FILE_NAME)).unwrap();
        assert!(VectorIndex::load_from_path(&dir).is_err());

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn concurrent_searches_and_adds_beyond_hardware_threads() {
        let type_id = type_id(1);
        let store = VectorIndex::new();
        let vector_for = |seed: u64| (0..64).map(|i| ((seed * 64 + i) as f32).sin()).collect::<Vec<_>>();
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
                                .latest_view()
                                .search_attributes_by_approximate_nearest_neighbour(type_id, &vector_for(key + 7), 10)
                                .len(),
                            10
                        );
                        insert(&store, type_id, 1, key << 8, vector_for(key)).unwrap();
                    }
                });
            }
        });
        assert_eq!(store.latest_view().get_count_for_type(type_id), 2000 + threads * 200);
    }
}
