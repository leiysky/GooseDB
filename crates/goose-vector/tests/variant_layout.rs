// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantRef;
use goose_ir::variant::parse_json;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::decode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk;
use goose_vector::hash_vector;

fn variant_hash(v: VariantRef<'_>) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    v.hash(&mut h);
    h.finish()
}

#[test]
fn variant_layout_canonical_ordering_stacksafe_and_vector_invariants() {
    // 1. 8B trailer-rooted layout & integer/float narrowing
    let mut vb = VariantBuilder::new();
    vb.add_i64(42);
    let v_i8 = vb.finish().unwrap();
    assert_eq!(v_i8.as_bytes().len(), 8 + 1); // 1B i8 payload + 8B root trailer
    assert_eq!(v_i8.as_ref(), VariantRef::Int(42));

    let mut vb = VariantBuilder::new();
    vb.add_f64(1.5);
    let v_f32 = vb.finish().unwrap();
    assert_eq!(v_f32.as_bytes().len(), 8 + 4); // exact f32 narrowing

    // 2. Sorted deduplicated object keys (last wins) & O(1) array indexing incl. negative indices
    let mut vb = VariantBuilder::new();
    vb.begin_object();
    vb.add_string("z").unwrap();
    vb.add_i64(1);
    vb.add_string("a").unwrap();
    vb.add_string("old").unwrap();
    vb.add_string("a").unwrap();
    vb.add_string("new").unwrap();
    vb.add_string("arr").unwrap();
    vb.begin_array();
    vb.add_i64(10);
    vb.add_i64(20);
    vb.add_i64(30);
    vb.end_array().unwrap();
    vb.end_object().unwrap();
    let obj_val = vb.finish().unwrap();
    let obj_ref = obj_val.as_ref();
    assert_eq!(obj_ref.get_field("a").unwrap().as_str(), Some("new"));
    assert_eq!(obj_ref.get_field("z").unwrap(), VariantRef::Int(1));
    let arr = obj_ref.get_field("arr").unwrap();
    assert_eq!(arr.get_index(0).unwrap(), VariantRef::Int(10));
    assert_eq!(arr.get_index(-1).unwrap(), VariantRef::Int(30));
    assert!(arr.get_index(3).is_none());

    // 3. Canonical Eq/Ord/Hash across key orderings and numeric widths
    let v1 = parse_json(r#"{"b": 1, "a": 2}"#).unwrap();
    let v2 = parse_json(r#"{"a": 2.0, "b": 1.00}"#).unwrap();
    assert_eq!(v1, v2);
    assert_eq!(v1.cmp(&v2), std::cmp::Ordering::Equal);
    assert_eq!(variant_hash(v1.as_ref()), variant_hash(v2.as_ref()));

    let h_vec = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Variant(v1.clone()),
            ScalarValue::Variant(v2.clone()),
        ],
    )
    .unwrap();
    let mut hashes = [0u64; 2];
    hash_vector(&h_vec, &mut hashes, false);
    assert_eq!(hashes[0], hashes[1]);

    // 4. #[stacksafe] 2,000-deep nested JSON round-trip without stack overflow
    let depth = 2_000usize;
    let mut deep_json = String::with_capacity(depth * 2 + 2);
    for _ in 0..depth {
        deep_json.push('[');
    }
    deep_json.push('7');
    for _ in 0..depth {
        deep_json.push(']');
    }
    let deep_v = parse_json(&deep_json).unwrap();
    assert_eq!(deep_v.to_json_string(), deep_json);
    assert_eq!(deep_v, deep_v.clone());
    assert_eq!(variant_hash(deep_v.as_ref()), variant_hash(deep_v.as_ref()));

    // 5. Sparse <50% Variant arena repacking on take() + wire codec round-trip & corruption check
    let padded = parse_json(&format!(r#"{{"pad":"{}"}}"#, "p".repeat(2048))).unwrap();
    let mut b = VariantVectorBuilder::with_capacity(64);
    for _ in 0..64 {
        b.append_value(&padded);
    }
    let full_vec = Vector::Flat(b.finish());
    let taken = full_vec.take(&[0, 3]);
    let Vector::Flat(FlatVector::Variant { arena, .. }) = &taken else {
        panic!("expected FlatVector::Variant");
    };
    assert!(
        arena.len() < 8 * 1024,
        "expected sparse Variant arena to repack below 8 KiB, got {}",
        arena.len()
    );

    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, true)]));
    let batch = RowVector::new(Arc::clone(&schema), vec![Arc::new(taken)]).unwrap();
    let wire = encode_row_vector_chunk(std::slice::from_ref(&batch));
    let decoded = decode_row_vector_chunk(&wire).unwrap();
    assert_eq!(decoded, vec![batch]);

    // Flip a byte inside the Variant trailer payload and assert corruption error
    let mut corrupted = wire.clone();
    let last = corrupted.len() - 1;
    corrupted[last] ^= 0xff;
    assert!(decode_row_vector_chunk(&corrupted).is_err());

    assert_eq!(v1.to_json_string(), r#"{"a":2,"b":1}"#);
}
