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

//! Self-contained binary `Variant` representation, pure-`std` RFC 8259 JSON
//! parser/serializer, and path navigation.

pub mod builder;
pub mod entry;
pub mod json;
pub mod path;
pub mod value;

pub use builder::VariantBuilder;
pub use entry::Entry;
pub use json::parse_json;
pub use json::parse_json_into;
pub use json::write_variant_json;
pub use path::PathSegment;
pub use path::VariantPath;
pub use value::ArrayRef;
pub use value::ObjectRef;
pub use value::VariantRef;
pub use value::VariantValue;

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::Hash;
    use std::hash::Hasher;

    use super::*;

    fn hash_of(v: &VariantValue) -> u64 {
        let mut h = DefaultHasher::new();
        v.hash(&mut h);
        h.finish()
    }

    #[test]
    fn trailer_rooted_narrowing_and_container_access() {
        let i8_v = VariantValue::int(42);
        assert_eq!(i8_v.as_bytes().len(), 1 + 8);
        assert_eq!(
            Entry::from_slice(&i8_v.as_bytes()[1..]).unwrap().tag(),
            Entry::TAG_INT8
        );
        assert_eq!(i8_v.as_ref(), VariantRef::Int(42));

        let i64_v = VariantValue::int(i64::MAX);
        assert_eq!(i64_v.as_bytes().len(), 8 + 8);
        assert_eq!(
            Entry::from_slice(&i64_v.as_bytes()[8..]).unwrap().tag(),
            Entry::TAG_INT64
        );

        let f32_v = VariantValue::float(1.5);
        assert_eq!(f32_v.as_bytes().len(), 4 + 8);
        assert_eq!(
            Entry::from_slice(&f32_v.as_bytes()[4..]).unwrap().tag(),
            Entry::TAG_FLOAT32
        );

        let f64_v = VariantValue::float(0.1);
        assert_eq!(f64_v.as_bytes().len(), 8 + 8);
        assert_eq!(
            Entry::from_slice(&f64_v.as_bytes()[8..]).unwrap().tag(),
            Entry::TAG_FLOAT64
        );

        let obj = parse_json(r#"{"z": 1, "a": 2, "z": 9, "nested": [10, 20, 30]}"#).unwrap();
        let oref = obj.as_ref().as_object().unwrap();
        assert_eq!(oref.len(), 3);
        let keys: Vec<&str> = oref.iter().map(|(k, _)| k).collect();
        assert_eq!(keys, vec!["a", "nested", "z"]);
        assert_eq!(oref.get("z"), Some(VariantRef::Int(9)));
        assert_eq!(
            obj.as_ref()
                .navigate(&VariantPath::parse("$.nested[-1]").unwrap()),
            Some(VariantRef::Int(30))
        );
    }

    #[test]
    fn canonical_eq_ord_hash_across_widths_and_object_key_orders() {
        let v_int = VariantValue::int(2);
        let v_uint = VariantValue::uint(2);
        let v_f64 = VariantValue::float(2.0);
        let v_dec = VariantValue::decimal128(200, 2);
        for a in [&v_int, &v_uint, &v_f64, &v_dec] {
            for b in [&v_int, &v_uint, &v_f64, &v_dec] {
                assert_eq!(a, b);
                assert_eq!(a.cmp(b), Ordering::Equal);
                assert_eq!(hash_of(a), hash_of(b));
            }
        }

        // Exact dyadic decimal (1.5) == f64(1.5), whereas non-dyadic decimal (0.1) != f64(0.1)
        let d_15 = VariantValue::decimal128(15, 1);
        let f_15 = VariantValue::float(1.5);
        assert_eq!(d_15, f_15);
        assert_eq!(hash_of(&d_15), hash_of(&f_15));

        let d_01 = VariantValue::decimal128(1, 1);
        let f_01 = VariantValue::float(0.1);
        assert_ne!(d_01, f_01);
        assert_eq!(d_01.cmp(&f_01), Ordering::Less); // 0.1 < 0.10000000000000000555...
        assert_eq!(f_01.cmp(&d_01), Ordering::Greater);

        let o1 = parse_json(r#"{"b": 1, "a": 2}"#).unwrap();
        let o2 = parse_json(r#"{"a": 2.0, "b": 1}"#).unwrap();
        assert_eq!(o1, o2);
        assert_eq!(hash_of(&o1), hash_of(&o2));

        // Surrogate pair decoding & re-encoding
        let emoji = parse_json(r#""\uD83D\uDE80""#).unwrap();
        assert_eq!(emoji.as_ref().as_str(), Some("🚀"));
    }

    #[test]
    fn stacksafe_2000_deep_nested_json_round_trip() {
        let depth = 2000;
        let mut s = String::with_capacity(depth * 2 + 1);
        for _ in 0..depth {
            s.push('[');
        }
        s.push('7');
        for _ in 0..depth {
            s.push(']');
        }
        let v = parse_json(&s).unwrap();
        v.as_ref().validate_deep().unwrap();
        assert_eq!(v.to_json_string(), s);
        let v2 = VariantValue::from_bytes(v.as_bytes()).unwrap();
        assert_eq!(v, v2);
        assert_eq!(hash_of(&v), hash_of(&v2));
    }
}
