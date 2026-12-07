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

use std::borrow::Cow;

use exn::Result;
use goose_ir::DataType;
use serde::Deserialize;
use serde::Serialize;

use crate::adaptive_encoder::EncoderProfile;
use crate::IoError;

pub(super) const PROBE_BYTES: usize = 64 << 10;
const ZSTD_LEVEL: i32 = 3;
const MAX_ZSTD_WINDOW_LOG: u32 = 22;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ColumnCodec {
    Uncompressed,
    #[default]
    Lz4,
    Snappy,
    Zstd {
        #[serde(default = "default_zstd_level")]
        level: i32,
    },
}

fn default_zstd_level() -> i32 {
    ZSTD_LEVEL
}

impl ColumnCodec {
    pub(super) fn as_u8(self) -> u8 {
        match self {
            Self::Uncompressed => 0,
            Self::Lz4 => 1,
            Self::Snappy => 2,
            Self::Zstd { .. } => 3,
        }
    }

    pub(super) fn from_u8(v: u8) -> Result<Self, IoError> {
        Ok(match v {
            0 => Self::Uncompressed,
            1 => Self::Lz4,
            2 => Self::Snappy,
            3 => Self::Zstd { level: ZSTD_LEVEL },
            _ => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose block codec tag {v}"
            ))),
        })
    }

    pub(super) fn accepts_block(self, compressed: usize, decoded: usize) -> bool {
        let max = match self {
            Self::Uncompressed => return compressed == decoded,
            Self::Lz4 => lz4_flex::block::get_maximum_output_size(decoded),
            Self::Snappy => snap::raw::max_compress_len(decoded),
            Self::Zstd { level } if (1..=22).contains(&level) => {
                zstd::zstd_safe::compress_bound(decoded)
            }
            Self::Zstd { .. } => return false,
        };
        compressed > 0 && compressed <= max
    }

    pub(super) fn compress(self, src: &[u8]) -> Result<Cow<'_, [u8]>, IoError> {
        let encoded = match self {
            Self::Uncompressed => return Ok(Cow::Borrowed(src)),
            Self::Lz4 => lz4_flex::block::compress(src),
            Self::Snappy => snap::raw::Encoder::new().compress_vec(src).map_err(|e| {
                IoError::internal(format!("Failed to encode Goose Snappy block: {e}"))
            })?,
            Self::Zstd { level } => zstd::bulk::compress(src, level).map_err(|e| {
                IoError::internal(format!("Failed to encode Goose Zstd block: {e}"))
            })?,
        };
        Ok(Cow::Owned(encoded))
    }

    pub(super) fn decompress(self, src: &[u8], dst: &mut [u8]) -> Result<(), IoError> {
        let decoded = match self {
            Self::Uncompressed if src.len() == dst.len() => {
                dst.copy_from_slice(src);
                return Ok(());
            }
            Self::Uncompressed => {
                exn::bail!(IoError::data_corruption(
                    "Invalid uncompressed Goose block length"
                ));
            }
            Self::Lz4 => lz4_flex::block::decompress_into(src, dst)
                .map_err(|e| IoError::data_corruption(format!("Invalid Goose LZ4 block: {e}")))?,
            Self::Snappy => snap::raw::Decoder::new()
                .decompress(src, dst)
                .map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose Snappy block: {e}"))
                })?,
            Self::Zstd { .. } => {
                let mut decode = || -> std::io::Result<usize> {
                    let mut decoder = zstd::bulk::Decompressor::new()?;
                    decoder.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
                        MAX_ZSTD_WINDOW_LOG,
                    ))?;
                    decoder.decompress_to_buffer(src, dst)
                };
                decode().map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose Zstd block: {e}"))
                })?
            }
        };
        if decoded != dst.len() {
            exn::bail!(IoError::data_corruption(
                "Goose decoded block length mismatch"
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum CodecChoice {
    Auto(EncoderProfile),
    Explicit(ColumnCodec),
}

impl Default for CodecChoice {
    fn default() -> Self {
        Self::Auto(EncoderProfile::default())
    }
}

impl CodecChoice {
    pub(super) fn parse(profile: EncoderProfile, option: Option<&str>) -> Result<Self, IoError> {
        let Some(name) = option.map(|s| s.trim().to_ascii_lowercase()) else {
            return Ok(Self::Auto(profile));
        };
        let choice = match name.as_str() {
            "auto" => return Ok(Self::Auto(profile)),
            "uncompressed" | "none" => ColumnCodec::Uncompressed,
            "lz4" => ColumnCodec::Lz4,
            "snappy" => ColumnCodec::Snappy,
            "zstd" => ColumnCodec::Zstd { level: ZSTD_LEVEL },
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

    pub(super) fn probe_size(self, payload: &[u8], ty: &DataType) -> Result<usize, IoError> {
        let probe = &payload[..payload.len().min(PROBE_BYTES)];
        Ok(self.choose(probe, ty)?.compress(probe)?.len())
    }

    pub(super) fn choose(self, payload: &[u8], ty: &DataType) -> Result<ColumnCodec, IoError> {
        let profile = match self {
            Self::Auto(profile) => profile,
            Self::Explicit(codec) => return Ok(codec),
        };
        let zstd = ColumnCodec::Zstd { level: ZSTD_LEVEL };
        let probe = &payload[..payload.len().min(PROBE_BYTES)];
        let lz4_len = ColumnCodec::Lz4.compress(probe)?.len();
        let lz4_incompressible = probe.len() >= 64 && lz4_len * 100 > probe.len() * 95;
        if profile == EncoderProfile::FastQuery {
            return Ok(if lz4_incompressible {
                ColumnCodec::Uncompressed
            } else {
                ColumnCodec::Lz4
            });
        }
        let zstd_len = zstd.compress(probe)?.len();
        if lz4_incompressible && zstd_len * 100 > probe.len() * 95 {
            return Ok(ColumnCodec::Uncompressed);
        }
        if profile == EncoderProfile::CompactArchive
            || matches!(ty, DataType::Utf8 | DataType::Variant)
            || (payload.len() >= 4096 && zstd_len * 100 <= lz4_len * 90)
        {
            return Ok(zstd);
        }
        Ok(ColumnCodec::Lz4)
    }
}
