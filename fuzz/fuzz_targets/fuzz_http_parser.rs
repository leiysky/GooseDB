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

//! HTTP request framing and header parsing in the coordinator's HTTP server, fed from memory
//! through `goose_control::fuzzing`.

#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| goose_control::fuzzing::fuzz_once(data));
