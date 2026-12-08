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

//! Temporary directory for tests. Integration test crates that cannot depend on
//! `goose-test-utils` include this file with `#[path]`, so it only uses `std` and `tempfile`.

use std::ops::Deref;
use std::path::Path;

/// Uniquely named directory under the system temporary directory. Dropping it removes the
/// directory and its contents, including when a test panics.
pub struct TestDir(tempfile::TempDir);

impl TestDir {
    /// Creates `goose-{label}-XXXXXX`; the random suffix keeps concurrent tests apart.
    pub fn new(label: &str) -> Self {
        Self(
            tempfile::Builder::new()
                .prefix(&format!("goose-{label}-"))
                .tempdir()
                .unwrap(),
        )
    }

    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

impl AsRef<Path> for TestDir {
    fn as_ref(&self) -> &Path {
        self.path()
    }
}

impl Deref for TestDir {
    type Target = Path;
    fn deref(&self) -> &Path {
        self.path()
    }
}
