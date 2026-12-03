/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::sync::Arc;

use concept::rbac::rbac_manager::RBACManager;
use encoding::graph::{definition::definition_key_generator::DefinitionKeyGenerator, rbac::RBACVertexGenerator};
use function::function_manager::FunctionManager;
use query::query_manager::QueryManager;
use resource::profile::CommitProfile;
use storage::snapshot::CommittableSnapshot;
use test_utils_concept::{load_managers, setup_concept_storage};
use test_utils_encoding::create_core_storage;

#[test]
fn basic() {
    let (_tmp_dir, mut storage) = create_core_storage();
    setup_concept_storage(&mut storage);
    let (type_manager, thing_manager) = load_managers(storage.clone(), None);
    let mut snapshot = storage.clone().open_snapshot_schema();
    let query_manager = QueryManager::new(None);
    let function_manager = FunctionManager::new(Arc::new(DefinitionKeyGenerator::new()), None);
    let rbac_manager = RBACManager::new(Arc::new(RBACVertexGenerator::new()), None);

    let query_str = r#"
    define
    attribute name value string;
    entity person owns name;
    "#;
    let schema_query = typeql::parse_query(query_str).unwrap().into_structure().into_schema();
    query_manager
        .execute_schema(
            &mut snapshot,
            &type_manager,
            &thing_manager,
            &function_manager,
            &rbac_manager,
            &schema_query,
            query_str,
            None,
        )
        .unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();
}
