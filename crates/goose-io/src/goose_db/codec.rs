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

use exn::Result;

use crate::IoError;

/// Zstd level for `zstd` pages when the column does not request `zstd(N)`.
pub(super) const DEFAULT_ZSTD_LEVEL: i32 = 3;

/// Page codec requested by a `COMPRESSION` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ColumnCodec {
    Uncompressed,
    Lz4,
    Snappy,
    Zstd { level: i32 },
}

/// Per-column `COMPRESSION` option. `Auto` lets each page writer choose its default codec.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum CodecChoice {
    #[default]
    Auto,
    Explicit(ColumnCodec),
}

impl CodecChoice {
    pub(super) fn parse(option: Option<&str>) -> Result<Self, IoError> {
        let Some(name) = option.map(|s| s.trim().to_ascii_lowercase()) else {
            return Ok(Self::Auto);
        };
        let choice = match name.as_str() {
            "auto" => return Ok(Self::Auto),
            "uncompressed" | "none" => ColumnCodec::Uncompressed,
            "lz4" => ColumnCodec::Lz4,
            "snappy" => ColumnCodec::Snappy,
            "zstd" => ColumnCodec::Zstd {
                level: DEFAULT_ZSTD_LEVEL,
            },
            _ => {
                let level = name
                    .strip_prefix("zstd(")
                    .and_then(|s| s.strip_suffix(')'))
                    .and_then(|s| s.parse::<i32>().ok())
                    .ok_or_else(|| {
                        IoError::invalid_sql(format!("Unknown Goose compression '{name}'"))
                    })?;
                if !(1..=22).contains(&level) {
                    exn::bail!(IoError::invalid_sql(
                        "Goose Zstd level must be between 1 and 22"
                    ));
                }
                ColumnCodec::Zstd { level }
            }
        };
        Ok(Self::Explicit(choice))
    }
}
