/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#![deny(unused_must_use)]

use std::sync::Arc;

use bytes::{Bytes, byte_array::ByteArray};
use diagnostics::metrics::FsyncMetrics;
use durability::wal::WAL;
use encoding::{
    EncodingKeyspace, Keyable,
    graph::{
        Typed,
        thing::{
            vertex_attribute::{AttributeID, StringAttributeID, StructAttributeID},
            vertex_generator::ThingVertexGenerator,
        },
        type_::{vertex::TypeID, vertex_generator::TypeVertexGenerator},
    },
    value::{string_bytes::StringBytes, struct_bytes::StructBytes, value::Value, vector_bytes::VectorBytes},
};
use resource::{constants::snapshot::BUFFER_KEY_INLINE, profile::CommitProfile};
use storage::{
    MVCCStorage, StorageCommitError,
    durability_client::WALClient,
    isolation_manager::IsolationConflict,
    snapshot::{CommittableSnapshot, SnapshotError, WritableSnapshot, write::KnownToExist},
};
use test_utils::{create_tmp_storage_dir, init_logging};
use test_utils_encoding::create_core_storage;
use test_utils_storage::create_rocks_resources;

#[test]
fn generate_string_attribute_vertex() {
    let (_tmp_dir, storage) = create_core_storage();

    let mut snapshot = storage.clone().open_snapshot_write();
    let type_id = TypeID::new(0);

    let thing_vertex_generator = ThingVertexGenerator::new();

    // 1: vertex for short string that is stored inline
    {
        let short_string = "Hello";
        let short_string_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(short_string);
        let vertex = thing_vertex_generator
            .create_attribute_string(type_id, short_string_bytes.as_reference(), &mut snapshot, KnownToExist::Unknown)
            .unwrap();
        let vertex_id = vertex.attribute_id().unwrap_string();
        assert!(vertex_id.is_inline());
        assert_eq!(vertex_id.get_inline_length() as usize, short_string_bytes.len());
        assert_eq!(vertex_id.get_inline_id_value().bytes(), short_string_bytes.bytes());
    }

    // 2: vertex for long string that does not exist beforehand with default hasher
    {
        let string = "Hello world, this is a long attribute string to be encoded.";
        let string_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(string);
        let vertex = thing_vertex_generator
            .create_attribute_string(type_id, string_bytes.as_reference(), &mut snapshot, KnownToExist::Unknown)
            .unwrap();
        let vertex_id = vertex.attribute_id().unwrap_string();
        assert!(!vertex_id.is_inline());
        assert_eq!(vertex_id.get_hash_prefix(), string_bytes.bytes()[0..StringAttributeID::HASHED_PREFIX_LENGTH]);
        assert_eq!(
            vertex_id.get_hash_hash(),
            seahash::hash(string_bytes.bytes()).to_be_bytes()[0..StringAttributeID::HASHED_HASH_LENGTH]
        );
        assert_eq!(vertex_id.get_hash_disambiguator(), 0u8);
    }

    // 3. use a constant hasher to force collisions
    const CONSTANT_HASH: u64 = 0;
    let thing_vertex_generator = ThingVertexGenerator::new_with_hasher(|_bytes| CONSTANT_HASH);

    {
        let string = "Hello world, this is a long attribute string to be encoded with a constant hash.";
        let string_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(string);
        let vertex = thing_vertex_generator
            .create_attribute_string(type_id, string_bytes.as_reference(), &mut snapshot, KnownToExist::Unknown)
            .unwrap();

        let vertex_id = vertex.attribute_id().unwrap_string();
        assert!(!vertex_id.is_inline());
        assert_eq!(vertex_id.get_hash_prefix(), string_bytes.bytes()[0..StringAttributeID::HASHED_PREFIX_LENGTH]);
        assert_eq!(vertex_id.get_hash_hash(), CONSTANT_HASH.to_be_bytes()[0..StringAttributeID::HASHED_HASH_LENGTH]);
        assert_eq!(vertex_id.get_hash_disambiguator(), 0u8);
        {
            let string_collide = "Hello world, this is using the same prefix and will collide.";
            let string_collide_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(string_collide);
            let collide_vertex = thing_vertex_generator
                .create_attribute_string(
                    type_id,
                    string_collide_bytes.as_reference(),
                    &mut snapshot,
                    KnownToExist::Unknown,
                )
                .unwrap();

            let collide_id = collide_vertex.attribute_id().unwrap_string();
            assert!(!collide_id.is_inline());
            assert_eq!(
                collide_id.get_hash_prefix(),
                string_collide_bytes.bytes()[0..StringAttributeID::HASHED_PREFIX_LENGTH]
            );
            assert_eq!(
                collide_id.get_hash_hash(),
                CONSTANT_HASH.to_be_bytes()[0..StringAttributeID::HASHED_HASH_LENGTH]
            );
            assert_eq!(collide_id.get_hash_disambiguator(), 1u8);
        }
        {
            let string_collide = "Hello world, this is using the same prefix and will collide AGAIN!.";
            let string_collide_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(string_collide);
            let collide_vertex = thing_vertex_generator
                .create_attribute_string(
                    type_id,
                    string_collide_bytes.as_reference(),
                    &mut snapshot,
                    KnownToExist::Unknown,
                )
                .unwrap();

            let collide_id = collide_vertex.attribute_id().unwrap_string();
            assert!(!collide_id.is_inline());
            assert_eq!(
                collide_id.get_hash_prefix(),
                string_collide_bytes.bytes()[0..StringAttributeID::HASHED_PREFIX_LENGTH]
            );
            assert_eq!(
                collide_id.get_hash_hash(),
                CONSTANT_HASH.to_be_bytes()[0..StringAttributeID::HASHED_HASH_LENGTH]
            );
            assert_eq!(collide_id.get_hash_disambiguator(), 2u8);
        }
    }
}

#[test]
fn generate_struct_attribute_vertex() {
    let (_tmp_dir, storage) = create_core_storage();

    let mut snapshot = storage.clone().open_snapshot_write();
    let type_id = TypeID::new(0);

    let thing_vertex_generator = ThingVertexGenerator::new();

    // 1. vertex for long string that does not exist beforehand with default hasher
    {
        let struct_bytes_raw: [u8; 4] = [1, 2, 3, 4];
        let struct_bytes: StructBytes<'_, BUFFER_KEY_INLINE> =
            StructBytes::new(Bytes::Array(ByteArray::copy(&struct_bytes_raw)));
        let vertex = thing_vertex_generator
            .create_attribute_struct(type_id, struct_bytes.as_reference(), &mut snapshot)
            .unwrap();
        let vertex_id = vertex.attribute_id().unwrap_struct();
        assert_eq!(
            vertex_id.get_hash_hash(),
            seahash::hash(struct_bytes.bytes()).to_be_bytes()[0..StructAttributeID::HASH_LENGTH]
        );
        assert_eq!(vertex_id.get_hash_disambiguator(), 0u8);
    }

    // 2. use a constant hasher to force collisions
    const CONSTANT_HASH: u64 = 0;
    let thing_vertex_generator = ThingVertexGenerator::new_with_hasher(|_bytes| CONSTANT_HASH);

    {
        let struct_bytes_raw: [u8; 4] = [5, 6, 7, 8];
        let struct_bytes: StructBytes<'_, BUFFER_KEY_INLINE> =
            StructBytes::new(Bytes::Array(ByteArray::copy(&struct_bytes_raw)));
        let vertex = thing_vertex_generator
            .create_attribute_struct(type_id, struct_bytes.as_reference(), &mut snapshot)
            .unwrap();
        let vertex_id = vertex.attribute_id().unwrap_struct();
        assert_eq!(vertex_id.get_hash_hash(), CONSTANT_HASH.to_be_bytes()[0..StructAttributeID::HASH_LENGTH]);
        assert_eq!(vertex_id.get_hash_disambiguator(), 0u8);
        {
            let struct_collide_raw: [u8; 4] = [9, 10, 11, 12];
            let struct_collide_bytes: StructBytes<'_, BUFFER_KEY_INLINE> =
                StructBytes::new(Bytes::Array(ByteArray::copy(&struct_collide_raw)));
            let collide_vertex = thing_vertex_generator
                .create_attribute_struct(type_id, struct_collide_bytes.as_reference(), &mut snapshot)
                .unwrap();

            let collide_id = collide_vertex.attribute_id().unwrap_struct();
            assert_eq!(collide_id.get_hash_hash(), CONSTANT_HASH.to_be_bytes()[0..StructAttributeID::HASH_LENGTH]);
            assert_eq!(collide_id.get_hash_disambiguator(), 1u8);
        }
        assert_eq!(vertex_id.get_hash_disambiguator(), 0u8);
        {
            let struct_collide_raw: [u8; 4] = [13, 14, 15, 16];
            let struct_collide_bytes: StructBytes<'_, BUFFER_KEY_INLINE> =
                StructBytes::new(Bytes::Array(ByteArray::copy(&struct_collide_raw)));
            let collide_vertex = thing_vertex_generator
                .create_attribute_struct(type_id, struct_collide_bytes.as_reference(), &mut snapshot)
                .unwrap();

            let collide_id = collide_vertex.attribute_id().unwrap_struct();
            assert_eq!(collide_id.get_hash_hash(), CONSTANT_HASH.to_be_bytes()[0..StructAttributeID::HASH_LENGTH]);
            assert_eq!(collide_id.get_hash_disambiguator(), 2u8);
        }
    }
}

#[test]
fn attribute_id_deterministic_part() {
    let (_tmp_dir, storage) = create_core_storage();
    let mut snapshot = storage.clone().open_snapshot_write();
    let type_id = TypeID::new(0);

    // Inline value types and short strings (built via the public AttributeID::build_inline):
    // deterministic_part == bytes (the entire ID identifies the value).
    {
        let inline_cases = [
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Integer(42),
            Value::Integer(-1),
            #[allow(clippy::approx_constant, reason = "false positive")]
            Value::Double(3.14),
            Value::String(std::borrow::Cow::Borrowed("hi")),
        ];
        for value in inline_cases {
            let id = AttributeID::build_inline(value.as_reference());
            assert_eq!(
                id.deterministic_part().bytes(),
                id.bytes(),
                "inline value {:?} must have deterministic_part == bytes",
                value
            );
        }
        // The short-string case must hit the inline branch of StringAttributeID.
        let short_id = AttributeID::build_inline(Value::String(std::borrow::Cow::Borrowed("hi")));
        assert!(short_id.unwrap_string().is_inline());
    }

    // Hashed strings, default hasher: deterministic_part drops the disambiguator byte.
    {
        let long = "Hello world, this is a long attribute string to be encoded.";
        let long_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(long);
        let vertex = ThingVertexGenerator::new()
            .create_attribute_string(type_id, long_bytes.as_reference(), &mut snapshot, KnownToExist::Unknown)
            .unwrap();
        let id = vertex.attribute_id().unwrap_string();
        assert!(!id.is_inline());
        assert_eq!(id.deterministic_part().bytes().len(), StringAttributeID::HASHED_HASH_RANGE.end);
        assert_eq!(id.deterministic_part().bytes(), &id.bytes_ref()[..StringAttributeID::HASHED_HASH_RANGE.end]);
        // The trailing disambiguator byte must be excluded.
        assert!(id.deterministic_part().bytes().len() < id.bytes_ref().len());
    }

    // Hashed strings, forced hash collision: deterministic_part are equal for distinct
    // values that share the prefix and (forced) hash, even though disambiguators differ.
    {
        const CONSTANT_HASH: u64 = 0;
        let generator = ThingVertexGenerator::new_with_hasher(|_bytes| CONSTANT_HASH);

        let s_a = "Hello world, this is using the same prefix - alpha branch.";
        let s_b = "Hello world, this is using the same prefix - bravo branch.";
        let s_a_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(s_a);
        let s_b_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(s_b);
        // Sanity: prefixes are equal so the hashed IDs share everything but the disambiguator.
        assert_eq!(
            s_a_bytes.bytes()[..StringAttributeID::HASHED_PREFIX_LENGTH],
            s_b_bytes.bytes()[..StringAttributeID::HASHED_PREFIX_LENGTH]
        );

        let id_a = generator
            .create_attribute_string(type_id, s_a_bytes.as_reference(), &mut snapshot, KnownToExist::Unknown)
            .unwrap()
            .attribute_id()
            .unwrap_string();
        let id_b = generator
            .create_attribute_string(type_id, s_b_bytes.as_reference(), &mut snapshot, KnownToExist::Unknown)
            .unwrap()
            .attribute_id()
            .unwrap_string();
        assert_ne!(id_a.get_hash_disambiguator(), id_b.get_hash_disambiguator());
        assert_ne!(id_a.bytes_ref(), id_b.bytes_ref());
        assert_eq!(
            id_a.deterministic_part(),
            id_b.deterministic_part(),
            "hash-collided strings with equal prefixes must produce equal deterministic_part"
        );
    }

    // Structs, forced collision: deterministic_part are equal across disambiguators.
    {
        const CONSTANT_HASH: u64 = 0;
        let generator = ThingVertexGenerator::new_with_hasher(|_bytes| CONSTANT_HASH);

        let raw_a: [u8; 4] = [1, 2, 3, 4];
        let raw_b: [u8; 4] = [9, 8, 7, 6];
        let bytes_a: StructBytes<'_, BUFFER_KEY_INLINE> = StructBytes::new(Bytes::Array(ByteArray::copy(&raw_a)));
        let bytes_b: StructBytes<'_, BUFFER_KEY_INLINE> = StructBytes::new(Bytes::Array(ByteArray::copy(&raw_b)));

        let id_a = generator
            .create_attribute_struct(type_id, bytes_a.as_reference(), &mut snapshot)
            .unwrap()
            .attribute_id()
            .unwrap_struct();
        let id_b = generator
            .create_attribute_struct(type_id, bytes_b.as_reference(), &mut snapshot)
            .unwrap()
            .attribute_id()
            .unwrap_struct();
        assert_ne!(id_a.get_hash_disambiguator(), id_b.get_hash_disambiguator());
        assert_ne!(id_a.bytes_ref(), id_b.bytes_ref());
        assert_eq!(
            id_a.deterministic_part(),
            id_b.deterministic_part(),
            "hash-collided structs must produce equal deterministic_part"
        );
        assert_eq!(id_a.deterministic_part().bytes().len(), id_a.bytes_ref().len() - 1);
    }
}

#[test]
fn same_string_in_two_concurrent_snapshots_produces_equal_deterministic_part() {
    // The unique/key commit-lock keys are derived from `AttributeID::deterministic_part()`. For
    // two concurrent transactions writing `has X "shared"` to land on the same lock, the
    // AttributeID computed independently by each snapshot for the same string value must produce
    // equal `deterministic_part`. This test pins that property at the encoding layer:
    // independently-opened snapshots, sharing only the underlying storage, must agree on the
    // deterministic prefix - both for the easy case (no prior collisions) and for the
    // forced-collision case where the disambiguator could otherwise diverge.
    let (_tmp_dir, storage) = create_core_storage();
    let type_id = TypeID::new(0);

    // Inline string: trivially equal (the entire ID is the value bytes).
    {
        let mut snapshot_a = storage.clone().open_snapshot_write();
        let mut snapshot_b = storage.clone().open_snapshot_write();
        let generator = ThingVertexGenerator::new();
        let s = "hi";
        let s_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(s);
        let id_a = generator
            .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot_a, KnownToExist::Unknown)
            .unwrap()
            .attribute_id()
            .unwrap_string();
        let id_b = generator
            .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot_b, KnownToExist::Unknown)
            .unwrap()
            .attribute_id()
            .unwrap_string();
        assert_eq!(id_a.deterministic_part(), id_b.deterministic_part());
    }

    // Hashed identical strings, default hasher should have identical prefixes and hashes,
    // However, only one can commit to prevent races in setting the disambiguator
    {
        let mut snapshot_a = storage.clone().open_snapshot_write();
        let mut snapshot_b = storage.clone().open_snapshot_write();
        let generator = ThingVertexGenerator::new();
        let s = "Hello world, this is a long attribute string to be encoded.";
        let s_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(s);
        let id_a = generator
            .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot_a, KnownToExist::Unknown)
            .unwrap()
            .attribute_id()
            .unwrap_string();
        let id_b = generator
            .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot_b, KnownToExist::Unknown)
            .unwrap()
            .attribute_id()
            .unwrap_string();
        assert!(!id_a.is_inline() && !id_b.is_inline());
        assert_eq!(id_a.deterministic_part(), id_b.deterministic_part());

        snapshot_a.commit(&mut CommitProfile::disabled()).expect("First commit should succeed");
        match snapshot_b.commit(&mut CommitProfile::disabled()) {
            Ok(_) => panic!("Expected hash collision to cause isolation error"),
            Err((_, err)) => {
                assert!(matches!(
                    err,
                    SnapshotError::Commit {
                        typedb_source: StorageCommitError::Isolation { conflict: IsolationConflict::ExclusiveLock, .. }
                    }
                ));
            }
        }
    }

    // Forced hash collision: two snapshots, each independently inserts a different long string
    // sharing the same hash prefix. Each snapshot allocates disambiguator=0 (since neither sees
    // the other's pending writes). The full IDs may differ in disambiguator across runs, but
    // `deterministic_part` strips that byte and must be equal.
    {
        const CONSTANT_HASH: u64 = 0;
        let generator = ThingVertexGenerator::new_with_hasher(|_bytes| CONSTANT_HASH);
        let mut snapshot_a = storage.clone().open_snapshot_write();
        let mut snapshot_b = storage.clone().open_snapshot_write();
        let s_a = "Hello world, this is using the same prefix - alpha branch.";
        let s_b = "Hello world, this is using the same prefix - bravo branch.";
        let s_a_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(s_a);
        let s_b_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(s_b);
        let id_a = generator
            .create_attribute_string(type_id, s_a_bytes.as_reference(), &mut snapshot_a, KnownToExist::Unknown)
            .unwrap()
            .attribute_id()
            .unwrap_string();
        let id_b = generator
            .create_attribute_string(type_id, s_b_bytes.as_reference(), &mut snapshot_b, KnownToExist::Unknown)
            .unwrap()
            .attribute_id()
            .unwrap_string();
        assert_eq!(
            id_a.deterministic_part(),
            id_b.deterministic_part(),
            "hash-collided strings encoded in independent snapshots must agree on deterministic_part"
        );

        snapshot_a.commit(&mut CommitProfile::disabled()).expect("First commit should succeed");
        match snapshot_b.commit(&mut CommitProfile::disabled()) {
            Ok(_) => panic!("Expected hash collision to cause isolation error"),
            Err((_, err)) => {
                assert!(matches!(
                    err,
                    SnapshotError::Commit {
                        typedb_source: StorageCommitError::Isolation { conflict: IsolationConflict::ExclusiveLock, .. }
                    }
                ));
            }
        }
    }
}

fn assert_commit_conflict(err: SnapshotError, expected: IsolationConflict) {
    match err {
        SnapshotError::Commit { typedb_source: StorageCommitError::Isolation { conflict, .. } } => {
            assert_eq!(conflict, expected)
        }
        other => panic!("Expected isolation conflict {expected:?}, got: {other:?}"),
    }
}

#[test]
fn existing_hashed_string_in_two_concurrent_snapshots_both_commit() {
    let (_tmp_dir, storage) = create_core_storage();
    let type_id = TypeID::new(0);
    let generator = ThingVertexGenerator::new();
    let s = "Hello world, this is a long attribute string to be encoded.";
    let s_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(s);

    let existing_vertex = {
        let mut snapshot = storage.clone().open_snapshot_write();
        let vertex = generator
            .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot, KnownToExist::Unknown)
            .unwrap();
        snapshot.commit(&mut CommitProfile::disabled()).expect("Initial creation should succeed");
        vertex
    };
    assert!(!existing_vertex.attribute_id().unwrap_string().is_inline());

    let mut snapshot_a = storage.clone().open_snapshot_write();
    let mut snapshot_b = storage.clone().open_snapshot_write();
    let vertex_a = generator
        .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot_a, KnownToExist::Unknown)
        .unwrap();
    let vertex_b = generator
        .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot_b, KnownToExist::Unknown)
        .unwrap();
    assert_eq!(vertex_a, existing_vertex);
    assert_eq!(vertex_b, existing_vertex);

    snapshot_a.commit(&mut CommitProfile::disabled()).expect("Re-putting an existing value should commit");
    snapshot_b.commit(&mut CommitProfile::disabled()).expect("Concurrently re-putting an existing value should commit");
}

#[test]
fn existing_hashed_string_conflicts_with_concurrent_delete() {
    let (_tmp_dir, storage) = create_core_storage();
    let type_id = TypeID::new(0);
    let generator = ThingVertexGenerator::new();
    let s = "Hello world, this is a long attribute string to be encoded.";
    let s_bytes: StringBytes<BUFFER_KEY_INLINE> = StringBytes::build_ref(s);

    let existing_vertex = {
        let mut snapshot = storage.clone().open_snapshot_write();
        let vertex = generator
            .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot, KnownToExist::Unknown)
            .unwrap();
        snapshot.commit(&mut CommitProfile::disabled()).expect("Initial creation should succeed");
        vertex
    };
    let vertex_key = existing_vertex.into_storage_key().into_owned_array();

    // put commits first: the later delete must fail, since the put required the key to remain
    {
        let mut snapshot_put = storage.clone().open_snapshot_write();
        let mut snapshot_delete = storage.clone().open_snapshot_write();
        let vertex = generator
            .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot_put, KnownToExist::Unknown)
            .unwrap();
        assert_eq!(vertex, existing_vertex);
        snapshot_delete.delete(vertex_key.clone());

        snapshot_put.commit(&mut CommitProfile::disabled()).expect("Re-putting an existing value should commit");
        let (_, err) = snapshot_delete.commit(&mut CommitProfile::disabled()).expect_err("Delete should conflict");
        assert_commit_conflict(err, IsolationConflict::DeletingRequiredKey);
    }

    // delete commits first: the later put must fail, since the key it required was deleted
    {
        let mut snapshot_put = storage.clone().open_snapshot_write();
        let mut snapshot_delete = storage.clone().open_snapshot_write();
        let vertex = generator
            .create_attribute_string(type_id, s_bytes.as_reference(), &mut snapshot_put, KnownToExist::Unknown)
            .unwrap();
        assert_eq!(vertex, existing_vertex);
        snapshot_delete.delete(vertex_key.clone());

        snapshot_delete.commit(&mut CommitProfile::disabled()).expect("Delete should commit");
        let (_, err) = snapshot_put.commit(&mut CommitProfile::disabled()).expect_err("Put should conflict");
        assert_commit_conflict(err, IsolationConflict::RequireDeletedKey);
    }
}

#[test]
fn hash_bucket_holes_are_reused_across_transactions() {
    const CONSTANT_HASH: u64 = 0;
    let (_tmp_dir, storage) = create_core_storage();
    let type_id = TypeID::new(0);
    let generator = ThingVertexGenerator::new_with_hasher(|_bytes| CONSTANT_HASH);
    let strings = [
        "Hello world, this is using the same prefix - alpha branch.",
        "Hello world, this is using the same prefix - bravo branch.",
        "Hello world, this is using the same prefix - charlie branch.",
        "Hello world, this is using the same prefix - delta branch.",
    ];
    let bytes = |s: &str| -> StringBytes<BUFFER_KEY_INLINE> { StringBytes::build_ref(s) };

    let mut snapshot = storage.clone().open_snapshot_write();
    let vertices: Vec<_> = strings[..3]
        .iter()
        .map(|s| {
            generator
                .create_attribute_string(type_id, bytes(s).as_reference(), &mut snapshot, KnownToExist::Unknown)
                .unwrap()
        })
        .collect();
    let tails: Vec<u8> = vertices.iter().map(|v| v.attribute_id().unwrap_string().get_hash_disambiguator()).collect();
    assert_eq!(tails, vec![0, 1, 2]);
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let mut snapshot = storage.clone().open_snapshot_write();
    snapshot.delete(vertices[0].into_storage_key().into_owned_array());
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let mut snapshot = storage.clone().open_snapshot_write();
    let delta = generator
        .create_attribute_string(type_id, bytes(strings[3]).as_reference(), &mut snapshot, KnownToExist::Unknown)
        .unwrap();
    assert_eq!(delta.attribute_id().unwrap_string().get_hash_disambiguator(), 0, "freed tail should be reused");
    let bravo = generator
        .create_attribute_string(type_id, bytes(strings[1]).as_reference(), &mut snapshot, KnownToExist::Unknown)
        .unwrap();
    assert_eq!(bravo, vertices[1], "existing values keep their tails");
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();
}

#[test]
fn hash_bucket_tail_deleted_in_transaction_is_not_reused_by_it() {
    // A transaction that deletes a hashed vertex and then allocates a colliding value must not reuse the freed tail:
    // doing so would replace its own buffered delete with a put, hiding the delete from a concurrent transaction
    // that re-put the original value and relies on that vertex remaining unmodified.
    const CONSTANT_HASH: u64 = 0;
    let (_tmp_dir, storage) = create_core_storage();
    let type_id = TypeID::new(0);
    let generator = ThingVertexGenerator::new_with_hasher(|_bytes| CONSTANT_HASH);
    let alpha: StringBytes<BUFFER_KEY_INLINE> =
        StringBytes::build_ref("Hello world, this is using the same prefix - alpha branch.");
    let bravo: StringBytes<BUFFER_KEY_INLINE> =
        StringBytes::build_ref("Hello world, this is using the same prefix - bravo branch.");

    let alpha_vertex = {
        let mut snapshot = storage.clone().open_snapshot_write();
        let vertex = generator
            .create_attribute_string(type_id, alpha.as_reference(), &mut snapshot, KnownToExist::Unknown)
            .unwrap();
        snapshot.commit(&mut CommitProfile::disabled()).unwrap();
        vertex
    };
    assert_eq!(alpha_vertex.attribute_id().unwrap_string().get_hash_disambiguator(), 0);
    let alpha_key = alpha_vertex.into_storage_key().into_owned_array();

    let delete_then_allocate = |snapshot: &mut storage::snapshot::WriteSnapshot<WALClient>| {
        snapshot.delete(alpha_key.clone());
        let bravo_vertex =
            generator.create_attribute_string(type_id, bravo.as_reference(), snapshot, KnownToExist::Unknown).unwrap();
        assert_ne!(bravo_vertex, alpha_vertex);
        assert_eq!(bravo_vertex.attribute_id().unwrap_string().get_hash_disambiguator(), 1);
        // even the same value gets a fresh tail once its vertex was deleted in this transaction
        let alpha_again =
            generator.create_attribute_string(type_id, alpha.as_reference(), snapshot, KnownToExist::Unknown).unwrap();
        assert_ne!(alpha_again, alpha_vertex);
        assert_eq!(alpha_again.attribute_id().unwrap_string().get_hash_disambiguator(), 2);
    };

    // the re-put commits first: the deleting transaction must fail
    {
        let mut snapshot_delete = storage.clone().open_snapshot_write();
        let mut snapshot_reput = storage.clone().open_snapshot_write();
        delete_then_allocate(&mut snapshot_delete);
        let reput = generator
            .create_attribute_string(type_id, alpha.as_reference(), &mut snapshot_reput, KnownToExist::Unknown)
            .unwrap();
        assert_eq!(reput, alpha_vertex);

        snapshot_reput.commit(&mut CommitProfile::disabled()).expect("Re-put of existing value should commit");
        let (_, err) = snapshot_delete.commit(&mut CommitProfile::disabled()).expect_err("Delete should conflict");
        assert_commit_conflict(err, IsolationConflict::DeletingRequiredKey);
    }

    // the deleting transaction commits first: the re-put must fail
    {
        let mut snapshot_delete = storage.clone().open_snapshot_write();
        let mut snapshot_reput = storage.clone().open_snapshot_write();
        delete_then_allocate(&mut snapshot_delete);
        let reput = generator
            .create_attribute_string(type_id, alpha.as_reference(), &mut snapshot_reput, KnownToExist::Unknown)
            .unwrap();
        assert_eq!(reput, alpha_vertex);

        snapshot_delete.commit(&mut CommitProfile::disabled()).expect("Delete and allocate should commit");
        let (_, err) = snapshot_reput.commit(&mut CommitProfile::disabled()).expect_err("Re-put should conflict");
        assert_commit_conflict(err, IsolationConflict::RequireDeletedKey);
    }
}

#[test]
fn key_of_a_deleted_vector_is_only_reused_for_the_same_vector() {
    // The vector index keeps deleted vectors by key, so a colliding vector must not take over the key.
    let (_tmp_dir, storage) = create_core_storage();
    let type_id = TypeID::new(0);
    let generator = ThingVertexGenerator::new_with_hasher(|_bytes| 0);
    let deleted = vec![1.0, 0.0];
    let index = |key: u64| (key & 0x7f == 0).then(|| deleted.clone());

    let mut snapshot = storage.clone().open_snapshot_write();
    let mut tail_of = |vector: &[f32]| {
        let bytes = VectorBytes::<BUFFER_KEY_INLINE>::build(vector);
        let vertex = generator.create_attribute_vector(type_id, bytes, &mut snapshot, &index).unwrap();
        vertex.attribute_id().unwrap_vector().get_hash_disambiguator()
    };
    assert_eq!(tail_of(&[0.0, 1.0]), 1);
    assert_eq!(tail_of(&deleted), 0);
}

#[test]
fn next_entity_and_relation_ids_are_determined_from_storage() {
    init_logging();
    let storage_path = create_tmp_storage_dir();
    let type_id = TypeID::new(0);
    {
        let wal = WAL::create(&storage_path, FsyncMetrics::disabled()).unwrap();
        let resources = create_rocks_resources();
        let storage = Arc::new(
            MVCCStorage::<WALClient>::create::<EncodingKeyspace>(
                "storage",
                &storage_path,
                WALClient::new(wal),
                &resources,
                None,
            )
            .unwrap(),
        );
        let mut snapshot = storage.clone().open_snapshot_write();
        let generator = TypeVertexGenerator::new();

        let entity_type_vertex = generator.create_entity_type(&mut snapshot).unwrap();
        debug_assert_eq!(type_id, entity_type_vertex.type_id_());

        let relation_type_vertex = generator.create_relation_type(&mut snapshot).unwrap();
        debug_assert_eq!(type_id, relation_type_vertex.type_id_());

        snapshot.commit(&mut CommitProfile::disabled()).unwrap();
    }

    for i in 0..5 {
        let wal = WAL::load(&storage_path, FsyncMetrics::disabled()).unwrap();
        let resources = create_rocks_resources();
        let storage = Arc::new(
            MVCCStorage::<WALClient>::load::<EncodingKeyspace>(
                "storage",
                &storage_path,
                WALClient::new(wal),
                &None,
                &resources,
                None,
            )
            .unwrap(),
        );
        let mut snapshot = storage.clone().open_snapshot_write();
        let generator = ThingVertexGenerator::load(storage.clone()).unwrap();
        let vertex = generator.create_entity(type_id, &mut snapshot);
        assert_eq!(type_id, vertex.type_id_());
        assert_eq!(i as u64, vertex.object_id().as_u64());
        snapshot.commit(&mut CommitProfile::disabled()).unwrap();
    }

    for i in 0..5 {
        let wal = WAL::load(&storage_path, FsyncMetrics::disabled()).unwrap();
        let resources = create_rocks_resources();
        let storage = Arc::new(
            MVCCStorage::<WALClient>::load::<EncodingKeyspace>(
                "storage",
                &storage_path,
                WALClient::new(wal),
                &None,
                &resources,
                None,
            )
            .unwrap(),
        );
        let mut snapshot = storage.clone().open_snapshot_write();
        let generator = ThingVertexGenerator::load(storage.clone()).unwrap();
        let vertex = generator.create_relation(type_id, &mut snapshot);
        assert_eq!(type_id, vertex.type_id_());
        assert_eq!(i as u64, vertex.object_id().as_u64());
        snapshot.commit(&mut CommitProfile::disabled()).unwrap();
    }
}

#[test]
fn sync_from_storage_lifts_counters_to_match_storage() {
    init_logging();
    let storage_path = create_tmp_storage_dir();
    let type_id = TypeID::new(0);

    let stale_generator = {
        let wal = WAL::create(&storage_path, FsyncMetrics::disabled()).unwrap();
        let resources = create_rocks_resources();
        let storage = Arc::new(
            MVCCStorage::<WALClient>::create::<EncodingKeyspace>(
                "storage",
                &storage_path,
                WALClient::new(wal),
                &resources,
                None,
            )
            .unwrap(),
        );
        let mut snapshot = storage.clone().open_snapshot_write();
        let type_generator = TypeVertexGenerator::new();
        type_generator.create_entity_type(&mut snapshot).unwrap();
        type_generator.create_relation_type(&mut snapshot).unwrap();
        snapshot.commit(&mut CommitProfile::disabled()).unwrap();

        let primary_generator = ThingVertexGenerator::load(storage.clone()).unwrap();
        let mut snapshot = storage.clone().open_snapshot_write();
        for _ in 0..8 {
            primary_generator.create_entity(type_id, &mut snapshot);
        }
        for _ in 0..4 {
            primary_generator.create_relation(type_id, &mut snapshot);
        }
        snapshot.commit(&mut CommitProfile::disabled()).unwrap();

        let stale_generator = ThingVertexGenerator::new();
        stale_generator.sync_from_storage(storage.clone()).unwrap();

        let mut snapshot = storage.clone().open_snapshot_write();
        for _ in 0..2 {
            primary_generator.create_entity(type_id, &mut snapshot);
        }
        for _ in 0..2 {
            primary_generator.create_relation(type_id, &mut snapshot);
        }
        snapshot.commit(&mut CommitProfile::disabled()).unwrap();

        stale_generator
    };

    let wal = WAL::load(&storage_path, FsyncMetrics::disabled()).unwrap();
    let resources = create_rocks_resources();
    let storage = Arc::new(
        MVCCStorage::<WALClient>::load::<EncodingKeyspace>(
            "storage",
            &storage_path,
            WALClient::new(wal),
            &None,
            &resources,
            None,
        )
        .unwrap(),
    );

    let mut snapshot = storage.clone().open_snapshot_write();
    let stale_entity = stale_generator.create_entity(type_id, &mut snapshot);
    assert_eq!(stale_entity.object_id().as_u64(), 8, "stale generator must refer to the partially counted set");
    let stale_relation = stale_generator.create_relation(type_id, &mut snapshot);
    assert_eq!(stale_relation.object_id().as_u64(), 4, "stale generator must refer to the partially counted sete");
    drop(snapshot);

    stale_generator.sync_from_storage(storage.clone()).unwrap();
    let stale_generator_2 = ThingVertexGenerator::new();
    stale_generator_2.sync_from_storage(storage.clone()).unwrap();

    let mut snapshot = storage.clone().open_snapshot_write();
    let next_entity = stale_generator.create_entity(type_id, &mut snapshot);
    assert_eq!(next_entity.object_id().as_u64(), 10, "next entity must skip past the 10 already in storage");
    let next_relation = stale_generator.create_relation(type_id, &mut snapshot);
    assert_eq!(next_relation.object_id().as_u64(), 6, "next relation must skip past the 6 already in storage");

    let next_entity = stale_generator_2.create_entity(type_id, &mut snapshot);
    assert_eq!(
        next_entity.object_id().as_u64(),
        10,
        "next entity must skip past the 10 already in storage for generator 2"
    );
    let next_relation = stale_generator_2.create_relation(type_id, &mut snapshot);
    assert_eq!(
        next_relation.object_id().as_u64(),
        6,
        "next relation must skip past the 6 already in storage for generator 2"
    );
}

#[test]
fn sync_from_storage_never_lowers_a_counter() {
    init_logging();
    let storage_path = create_tmp_storage_dir();
    let type_id = TypeID::new(0);

    let wal = WAL::create(&storage_path, FsyncMetrics::disabled()).unwrap();
    let resources = create_rocks_resources();
    let storage = Arc::new(
        MVCCStorage::<WALClient>::create::<EncodingKeyspace>(
            "storage",
            &storage_path,
            WALClient::new(wal),
            &resources,
            None,
        )
        .unwrap(),
    );
    let mut snapshot = storage.clone().open_snapshot_write();
    let type_generator = TypeVertexGenerator::new();
    type_generator.create_entity_type(&mut snapshot).unwrap();
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    let generator = ThingVertexGenerator::load(storage.clone()).unwrap();
    // Commit 3 entities so storage has IIDs 0, 1, 2.
    let mut snapshot = storage.clone().open_snapshot_write();
    for _ in 0..3 {
        generator.create_entity(type_id, &mut snapshot);
    }
    snapshot.commit(&mut CommitProfile::disabled()).unwrap();

    // Allocate another 5 in memory without committing — counter goes to 8.
    let mut snapshot = storage.clone().open_snapshot_write();
    for _ in 0..5 {
        generator.create_entity(type_id, &mut snapshot);
    }
    // Don't commit. The 5 extra IIDs are in-memory only; storage still holds 3.
    drop(snapshot);

    // Re-seed from storage — would set counter to 3 if it was broken
    generator.sync_from_storage(storage.clone()).unwrap();

    let mut snapshot = storage.clone().open_snapshot_write();
    let next = generator.create_entity(type_id, &mut snapshot);
    assert_eq!(next.object_id().as_u64(), 8, "counter must not be rolled back to storage's max");
}
