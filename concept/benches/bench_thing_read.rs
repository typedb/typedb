/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#![deny(unused_must_use)]

use std::{
    borrow::Cow,
    ffi::c_int,
    fs::File,
    hint::black_box,
    path::Path,
    sync::{Arc, OnceLock},
};

use concept::{
    index::vector_index::VectorIndex,
    thing::{object::ObjectAPI, statistics::Statistics, thing_manager::ThingManager},
    type_::{
        Ordering, OwnerAPI,
        type_manager::{TypeManager, type_cache::TypeCache},
    },
};
use criterion::{Criterion, SamplingMode, criterion_group, criterion_main, profiler::Profiler};
use durability::DurabilitySequenceNumber;
use encoding::{
    graph::{
        definition::definition_key_generator::DefinitionKeyGenerator, thing::vertex_generator::ThingVertexGenerator,
        type_::vertex_generator::TypeVertexGenerator,
    },
    value::{label::Label, value::Value, value_type::ValueType},
};
use pprof::ProfilerGuard;
use rand::distributions::{Alphanumeric, DistString};
use resource::profile::{CommitProfile, StorageCounters};
use storage::{MVCCStorage, durability_client::WALClient, snapshot::CommittableSnapshot};
use test_utils::init_logging;
use test_utils_concept::{load_managers, setup_concept_storage};
use test_utils_encoding::create_core_storage;

static AGE_LABEL: OnceLock<Label> = OnceLock::new();
static NAME_LABEL: OnceLock<Label> = OnceLock::new();
static PERSON_LABEL: OnceLock<Label> = OnceLock::new();

fn write_entity_attributes(
    storage: Arc<MVCCStorage<WALClient>>,
    definition_key_generator: Arc<DefinitionKeyGenerator>,
    type_vertex_generator: Arc<TypeVertexGenerator>,
    thing_vertex_generator: Arc<ThingVertexGenerator>,
    statistics: Arc<Statistics>,
    schema_cache: Arc<TypeCache>,
) {
    let mut snapshot = storage.clone().open_snapshot_write();
    {
        let type_manager = Arc::new(TypeManager::new(
            definition_key_generator.clone(),
            type_vertex_generator.clone(),
            Some(schema_cache),
        ));
        let vector_index = Arc::new(VectorIndex::create(std::env::temp_dir().join("unsaved_vector_index")));
        let thing_manager =
            ThingManager::new(thing_vertex_generator.clone(), type_manager.clone(), statistics, vector_index);

        let person_type = type_manager.get_entity_type(&snapshot, PERSON_LABEL.get().unwrap()).unwrap().unwrap();
        let age_type = type_manager.get_attribute_type(&snapshot, AGE_LABEL.get().unwrap()).unwrap().unwrap();
        let name_type = type_manager.get_attribute_type(&snapshot, NAME_LABEL.get().unwrap()).unwrap().unwrap();
        for _ in 0..1_000_000 {
            let person = thing_manager.create_entity(&mut snapshot, person_type).unwrap();

            let random_integer: i64 = rand::random();
            let length: u8 = rand::random();
            let random_string: String = Alphanumeric.sample_string(&mut rand::thread_rng(), length as usize);

            let age = thing_manager.create_attribute(&mut snapshot, age_type, Value::Integer(random_integer)).unwrap();
            let name = thing_manager
                .create_attribute(&mut snapshot, name_type, Value::String(Cow::Borrowed(&random_string)))
                .unwrap();
            person.set_has_unordered(&mut snapshot, &thing_manager, &age, StorageCounters::DISABLED).unwrap();
            person.set_has_unordered(&mut snapshot, &thing_manager, &name, StorageCounters::DISABLED).unwrap();
        }
    }

    snapshot.commit(&mut CommitProfile::disabled()).unwrap();
}

fn read_entity_attributes(
    storage: Arc<MVCCStorage<WALClient>>,
    definition_key_generator: Arc<DefinitionKeyGenerator>,
    type_vertex_generator: Arc<TypeVertexGenerator>,
    thing_vertex_generator: Arc<ThingVertexGenerator>,
    statistics: Arc<Statistics>,
    schema_cache: Arc<TypeCache>,
) {
    let snapshot = storage.clone().open_snapshot_read();
    {
        let type_manager = Arc::new(TypeManager::new(
            definition_key_generator.clone(),
            type_vertex_generator.clone(),
            Some(schema_cache),
        ));
        let vector_index = Arc::new(VectorIndex::create(std::env::temp_dir().join("unsaved_vector_index")));
        let thing_manager =
            ThingManager::new(thing_vertex_generator.clone(), type_manager.clone(), statistics, vector_index);

        let age_type = type_manager.get_attribute_type(&snapshot, AGE_LABEL.get().unwrap()).unwrap().unwrap();
        for ele in thing_manager.get_has_reverse_in(&snapshot, age_type, StorageCounters::DISABLED).unwrap() {
            black_box(ele).unwrap();
        }
    }
}

fn create_schema(storage: Arc<MVCCStorage<WALClient>>) {
    let (type_manager, thing_manager) = load_managers(storage.clone(), None);
    let mut snapshot = storage.open_snapshot_write();
    let age_type = type_manager.create_attribute_type(&mut snapshot, AGE_LABEL.get().unwrap()).unwrap();
    age_type.set_value_type(&mut snapshot, &type_manager, &thing_manager, ValueType::Integer).unwrap();
    let name_type = type_manager.create_attribute_type(&mut snapshot, NAME_LABEL.get().unwrap()).unwrap();
    name_type.set_value_type(&mut snapshot, &type_manager, &thing_manager, ValueType::String).unwrap();
    let person_type = type_manager.create_entity_type(&mut snapshot, PERSON_LABEL.get().unwrap()).unwrap();
    person_type
        .set_owns(
            &mut snapshot,
            &type_manager,
            &thing_manager,
            age_type,
            Ordering::Unordered,
            StorageCounters::DISABLED,
        )
        .unwrap();
    person_type
        .set_owns(
            &mut snapshot,
            &type_manager,
            &thing_manager,
            name_type,
            Ordering::Unordered,
            StorageCounters::DISABLED,
        )
        .unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();
}

fn criterion_benchmark(c: &mut Criterion) {
    PERSON_LABEL.set(Label::build("person", None)).unwrap();
    NAME_LABEL.set(Label::build("name", None)).unwrap();
    AGE_LABEL.set(Label::build("age", None)).unwrap();
    init_logging();

    let (_tmp_dir, mut storage) = create_core_storage();
    setup_concept_storage(&mut storage);

    create_schema(storage.clone());

    let definition_key_generator = Arc::new(DefinitionKeyGenerator::new());
    let type_vertex_generator = Arc::new(TypeVertexGenerator::new());
    let thing_vertex_generator = Arc::new(ThingVertexGenerator::new());
    let schema_cache = Arc::new(TypeCache::new(storage.clone(), storage.snapshot_watermark()).unwrap());
    let mut statistics = Statistics::new(DurabilitySequenceNumber::MIN);
    statistics.may_synchronise_from_wal(&storage).unwrap();
    let statistics = Arc::new(statistics);

    write_entity_attributes(
        storage.clone(),
        definition_key_generator.clone(),
        type_vertex_generator.clone(),
        thing_vertex_generator.clone(),
        statistics.clone(),
        schema_cache.clone(),
    );

    let mut statistics = Arc::try_unwrap(statistics).unwrap();
    statistics.may_synchronise_from_wal(&storage).unwrap();
    let statistics = Arc::new(statistics);

    let mut group = c.benchmark_group("test reads");
    group.sample_size(100);
    // group.measurement_time(Duration::from_secs(60*5));
    group.sampling_mode(SamplingMode::Linear);
    group.bench_function("thing_read", |b| {
        b.iter(|| {
            read_entity_attributes(
                storage.clone(),
                definition_key_generator.clone(),
                type_vertex_generator.clone(),
                thing_vertex_generator.clone(),
                statistics.clone(),
                schema_cache.clone(),
            )
        });
    });
}

pub struct FlamegraphProfiler<'a> {
    frequency: c_int,
    active_profiler: Option<ProfilerGuard<'a>>,
}

impl FlamegraphProfiler<'_> {
    #[allow(dead_code)]
    pub fn new(frequency: c_int) -> Self {
        Self { frequency, active_profiler: None }
    }
}

impl Profiler for FlamegraphProfiler<'_> {
    fn start_profiling(&mut self, _benchmark_id: &str, _benchmark_dir: &Path) {
        self.active_profiler = Some(ProfilerGuard::new(self.frequency).unwrap());
    }

    fn stop_profiling(&mut self, _benchmark_id: &str, benchmark_dir: &Path) {
        std::fs::create_dir_all(benchmark_dir).unwrap();
        let flamegraph_path = benchmark_dir.join("flamegraph.svg");
        let flamegraph_file = File::create(flamegraph_path).expect("File system error while creating flamegraph.svg");
        if let Some(profiler) = self.active_profiler.take() {
            profiler.report().build().unwrap().flamegraph(flamegraph_file).expect("Error writing flamegraph");
        }
    }
}

fn profiled() -> Criterion {
    Criterion::default().with_profiler(FlamegraphProfiler::new(1000))
}

criterion_group!(
    name = benches;
    config= profiled();
    targets = criterion_benchmark
);

criterion_main!(benches);

// TODO: disable profiling when running on mac, since pprof seems to crash
// criterion_group!(benches, criterion_benchmark);
// criterion_main!(benches);
