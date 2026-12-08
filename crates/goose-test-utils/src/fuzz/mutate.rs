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

//! Deterministic byte mutations for replaying fuzz entry points under `cargo test`.

use std::fmt::Write;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::panic::AssertUnwindSafe;

/// Largest mutated input; keeps one smoke case cheap even after repeated insertions.
const MAX_INPUT_BYTES: usize = 1 << 16;
/// Little-endian words that commonly sit on length, offset, and sign boundaries.
const BOUNDARY_WORDS: [u32; 9] = [
    0,
    1,
    0x7F,
    0x80,
    0xFF,
    0xFFFF,
    0x7FFF_FFFF,
    0x8000_0000,
    u32::MAX,
];
const BOUNDARY_BYTES: [u8; 6] = [0, 1, 0x7F, 0x80, 0xFE, 0xFF];

/// SplitMix64-driven mutator. The same seed always yields the same sequence of inputs.
pub struct Mutator {
    state: u64,
}

impl Mutator {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Returns a value in `0..n`, or `0` when `n == 0`.
    pub fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next_u64() % n as u64) as usize
        }
    }

    pub fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next_u64() as u8).collect()
    }

    /// Applies one to four structural or bit-level edits, sometimes splicing in another seed.
    pub fn mutate(&mut self, data: &mut Vec<u8>, corpus: &[Vec<u8>]) {
        for _ in 0..1 + self.below(4) {
            let len = data.len();
            match self.below(8) {
                0 if len > 0 => {
                    let at = self.below(len);
                    data[at] ^= 1 << self.below(8);
                }
                1 if len > 0 => {
                    let at = self.below(len);
                    data[at] = BOUNDARY_BYTES[self.below(BOUNDARY_BYTES.len())];
                }
                2 if len >= 4 => {
                    let at = self.below(len - 3);
                    let word = BOUNDARY_WORDS[self.below(BOUNDARY_WORDS.len())];
                    data[at..at + 4].copy_from_slice(&word.to_le_bytes());
                }
                3 if len > 0 => {
                    let at = self.below(len);
                    let count = 1 + self.below((len - at).min(16));
                    data.drain(at..at + count);
                }
                4 if len > 0 => {
                    let at = self.below(len);
                    let count = 1 + self.below((len - at).min(16));
                    let copy = data[at..at + count].to_vec();
                    let to = self.below(len + 1);
                    data.splice(to..to, copy);
                }
                5 => {
                    let keep = self.below(len + 1);
                    data.truncate(keep);
                }
                6 if !corpus.is_empty() => {
                    let other = &corpus[self.below(corpus.len())];
                    let cut = self.below(len + 1);
                    let from = self.below(other.len() + 1);
                    data.truncate(cut);
                    data.extend_from_slice(&other[from..]);
                }
                _ => {
                    let at = self.below(len + 1);
                    let count = 1 + self.below(8);
                    let bytes = self.bytes(count);
                    data.splice(at..at, bytes);
                }
            }
        }
        data.truncate(MAX_INPUT_BYTES);
    }
}

/// Runs `fuzz_once` on every corpus entry, then on `iterations` inputs mutated from the corpus
/// (or generated from scratch) with a [`Mutator`] seeded by `seed`.
///
/// A panic is re-raised with the case number and the hex-encoded input so the failure can be
/// replayed directly through the corresponding fuzz target.
pub fn smoke(seed: u64, iterations: usize, corpus: &[Vec<u8>], mut fuzz_once: impl FnMut(&[u8])) {
    let mut run = |case: usize, input: &[u8]| {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| fuzz_once(input))) {
            let mut hex = String::with_capacity(input.len() * 2);
            for byte in input {
                write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
            }
            let message = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("non-string panic payload");
            resume_unwind(Box::new(format!(
                "fuzz case {case} (seed {seed:#x}) panicked: {message}\ninput: {hex}"
            )));
        }
    };
    for (case, input) in corpus.iter().enumerate() {
        run(case, input);
    }
    let mut mutator = Mutator::new(seed);
    for case in 0..iterations {
        let mut input = if corpus.is_empty() || mutator.below(8) == 0 {
            let len = mutator.below(64);
            mutator.bytes(len)
        } else {
            corpus[mutator.below(corpus.len())].clone()
        };
        mutator.mutate(&mut input, corpus);
        run(corpus.len() + case, &input);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mutations_are_deterministic_and_bounded() {
        let corpus = vec![b"SELECT 1".to_vec(), vec![0; 32]];
        let mut first = Vec::new();
        let mut second = Vec::new();
        smoke(7, 200, &corpus, |input| first.push(input.to_vec()));
        smoke(7, 200, &corpus, |input| second.push(input.to_vec()));
        assert_eq!(first, second);
        assert_eq!(first.len(), 202);
        assert!(first.iter().all(|input| input.len() <= MAX_INPUT_BYTES));
        assert!(first.iter().skip(2).any(|input| !corpus.contains(input)));
    }

    #[test]
    fn panics_report_the_failing_input() {
        let err = catch_unwind(|| smoke(1, 0, &[vec![0xAB]], |_| panic!("boom"))).unwrap_err();
        let message = err.downcast_ref::<String>().unwrap();
        assert!(
            message.contains("boom") && message.ends_with("input: ab"),
            "{message}"
        );
    }
}
