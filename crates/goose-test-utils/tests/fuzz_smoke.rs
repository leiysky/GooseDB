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

//! Seeded smoke runs of every fuzz entry point in `goose_test_utils::fuzz`.
//!
//! Each test replays the target's seed corpus and a fixed number of deterministic mutations.
//! Set `GOOSE_FUZZ_SMOKE_SEED` to explore another mutation stream and `GOOSE_FUZZ_SMOKE_CASES`
//! to override the per-target case count; a failure prints the case number and input bytes.

use goose_ir::GlobalContext;
use goose_test_utils::fuzz;

fn setting(key: &str, default: u64) -> u64 {
    GlobalContext::global().env_var(key).map_or(default, |s| {
        s.parse()
            .unwrap_or_else(|_| panic!("{key} must be an unsigned integer"))
    })
}

fn run(target: u64, default_cases: u64, corpus: &[Vec<u8>], fuzz_once: fn(&[u8])) {
    let seed = setting("GOOSE_FUZZ_SMOKE_SEED", 0x600D_F00D) ^ target;
    let cases = setting("GOOSE_FUZZ_SMOKE_CASES", default_cases);
    fuzz::smoke(seed, cases as usize, corpus, fuzz_once);
}

#[test]
fn variant_decoding_survives_mutations() {
    run(1, 2000, &fuzz::variant::corpus(), fuzz::variant::fuzz_once);
}

#[test]
fn goose_file_decoding_survives_mutations() {
    run(
        2,
        600,
        &fuzz::goose_file::corpus(),
        fuzz::goose_file::fuzz_once,
    );
}

#[test]
fn wire_codecs_survive_mutations() {
    run(3, 1500, &fuzz::wire::corpus(), fuzz::wire::fuzz_once);
}

#[test]
fn sql_front_end_survives_mutations() {
    run(4, 1000, &fuzz::sql::corpus(), fuzz::sql::fuzz_once);
}

#[test]
fn arrow_c_import_survives_mutations() {
    run(
        5,
        2000,
        &fuzz::arrow_ffi::corpus(),
        fuzz::arrow_ffi::fuzz_once,
    );
}

/// Writes each target's seed corpus to `$GOOSE_FUZZ_CORPUS_DIR/<target>/` for `cargo fuzz`.
#[test]
#[ignore = "writes seed corpora; set GOOSE_FUZZ_CORPUS_DIR"]
fn write_seed_corpora() {
    let dir = GlobalContext::global()
        .env_var("GOOSE_FUZZ_CORPUS_DIR")
        .expect("GOOSE_FUZZ_CORPUS_DIR must name the output directory");
    for (target, corpus) in [
        ("fuzz_variant", fuzz::variant::corpus()),
        ("fuzz_goose_v2", fuzz::goose_file::corpus()),
        ("fuzz_wire_codec", fuzz::wire::corpus()),
        ("fuzz_sql_parser", fuzz::sql::corpus()),
        ("fuzz_arrow_ffi", fuzz::arrow_ffi::corpus()),
    ] {
        let target_dir = std::path::Path::new(&dir).join(target);
        std::fs::create_dir_all(&target_dir).unwrap();
        for (index, input) in corpus.iter().enumerate() {
            std::fs::write(target_dir.join(format!("seed-{index:03}")), input).unwrap();
        }
    }
}
