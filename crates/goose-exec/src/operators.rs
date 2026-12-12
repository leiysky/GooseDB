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

pub mod distinct;
pub mod exchange;
pub mod filter;
pub mod hash_agg;
pub mod hash_join;
pub mod limit;
pub mod project;
pub mod sort;

pub(crate) mod subquery_join;

pub mod expand;
pub mod unnest;
pub mod window;

pub(crate) mod ordering;

#[cfg(test)]
mod tests;

/// A short input sample chooses whether to combine adjacent equal keys. The
/// chosen kernel must still compare the actual key before folding a row.
pub(crate) fn has_clustered_prefix<K: Copy + Eq>(keys: impl Iterator<Item = K>) -> bool {
    let mut previous = None;
    keys.take(16)
        .filter(|&key| previous.replace(key) == Some(key))
        .nth(3)
        .is_some()
}
