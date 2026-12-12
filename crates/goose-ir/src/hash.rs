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

//! XXH3 for query keys, filters, routing and process-local hash tables.
use std::hash::BuildHasher;
use std::hash::Hash;
use std::sync::LazyLock;

pub use hashcrew::xxhash::Xxh3_64;
use hashcrew::xxhash::Xxh3_64Builder;
pub use hashcrew::xxhash::xxh3_64 as hash_bytes;
pub use hashcrew::xxhash::xxh3_64_with_seed as hash_bytes_with_seed;

/// Workers encode integer keys identically regardless of host endianness.
#[inline]
pub fn hash_u64(value: u64) -> u64 {
    hash_bytes(&value.to_le_bytes())
}

/// Use the value's canonical Rust Hash implementation, including typed Variant semantics.
pub fn hash_value(value: impl Hash) -> u64 {
    let mut hasher = Xxh3_64::new();
    value.hash(&mut hasher);
    hasher.digest()
}

/// Local maps use a process-specific seed. Keep the derived secret out of each map.
#[derive(Clone, Copy, Debug, Default)]
pub struct TableHashBuilder;

impl BuildHasher for TableHashBuilder {
    type Hasher = Xxh3_64;

    fn build_hasher(&self) -> Self::Hasher {
        static BUILDER: LazyLock<Xxh3_64Builder> = LazyLock::new(|| {
            Xxh3_64Builder::with_seed(std::hash::RandomState::new().hash_one(0_u8))
        });
        BUILDER.build_hasher()
    }
}

pub type TableMap<K, V> = std::collections::HashMap<K, V, TableHashBuilder>;
pub type TableSet<K> = std::collections::HashSet<K, TableHashBuilder>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_keys_match_the_xxh3_reference_bytes() {
        assert_eq!(hash_bytes(b""), 0x2d06_8005_38d3_94c2);
        assert_eq!(hash_bytes(b"abc"), 0x78af_5f94_892f_3950);
        assert_eq!(hash_u64(42), 0xd5a6_f8c8_38df_27c8);
        assert_eq!(hash_u64(u64::MAX), 0x5111_c7e4_7d78_4413);
    }
}
