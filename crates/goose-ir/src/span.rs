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

/// Half-open byte offsets in the original statement or script.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceSpan {
    pub start: usize,
    pub end: usize,
}

impl SourceSpan {
    pub fn offset(self, base: usize) -> Self {
        Self {
            start: base + self.start,
            end: base + self.end,
        }
    }

    /// Resolve on the error path only. Columns count Unicode scalar values.
    pub fn line_column(self, source: &str) -> Option<(usize, usize)> {
        source.get(self.start..self.end)?;
        let prefix = &source[..self.start];
        Some((
            prefix.bytes().filter(|&b| b == b'\n').count() + 1,
            prefix.rsplit('\n').next()?.chars().count() + 1,
        ))
    }
}

/// Stable diagnostic categories within the existing SQL error classes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeDiagnostic {
    NoCommonType,
    InvalidLiteral,
    DecimalPrecisionRequired,
    NoMatchingSignature,
    CommonPrecisionOverflow,
}

impl TypeDiagnostic {
    pub fn id(self) -> &'static str {
        match self {
            Self::NoCommonType => "T0101",
            Self::InvalidLiteral => "T0103",
            Self::DecimalPrecisionRequired => "T0107",
            Self::NoMatchingSignature => "T0201",
            Self::CommonPrecisionOverflow => "T0203",
        }
    }
}
