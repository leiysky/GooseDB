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

use std::collections::BTreeMap;

use bytes::Bytes;

use super::CUSTOM_STAGE_SCAN;
use super::STAGE_HEADER_LEN;
use super::stage_scan_header;
use crate::HttpUrlPolicy;
use crate::error::IoError;
use crate::format_spi::validate_driver_name;

const MAX_CUSTOM_DRIVER_NAME_LEN: usize = 64;
const MAX_CUSTOM_LOCATION_LEN: usize = 16 * 1024;
const MAX_CUSTOM_OPTIONS: usize = 128;
const MAX_CUSTOM_STAGE_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
const MAX_CUSTOM_STAGE_BLOBS: usize = 1024;
const MAX_CUSTOM_STAGE_WIRE_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct CustomStageScan {
    pub(super) driver: String,
    pub(super) location: Option<String>,
    pub(super) options: BTreeMap<String, String>,
    pub(super) payload: Bytes,
}

/// Encodes a custom source for distributed execution without options or companion blobs.
pub fn encode_custom_stage_source(
    driver: &str,
    location: Option<&str>,
    payload: &[u8],
    http: HttpUrlPolicy,
) -> exn::Result<Vec<u8>, IoError> {
    encode_custom_stage_source_with_options(driver, location, &BTreeMap::new(), payload, &[], http)
}

/// Encodes a custom source, its options, and companion blobs for distributed execution.
///
/// The decoder validates all framing before a driver receives the descriptor. Drivers own
/// validation of their opaque payload and blobs. Keep credentials in the worker grant channel.
pub fn encode_custom_stage_source_with_options(
    driver: &str,
    location: Option<&str>,
    options: &BTreeMap<String, String>,
    payload: &[u8],
    blobs: &[Bytes],
    http: HttpUrlPolicy,
) -> exn::Result<Vec<u8>, IoError> {
    validate_driver_name(driver)?;
    if location.is_some_and(str::is_empty) {
        exn::bail!(IoError::invalid_sql(
            "Custom stage scan location cannot be empty when specified"
        ));
    }
    let location = location.unwrap_or_default();
    if location.len() > MAX_CUSTOM_LOCATION_LEN
        || options.len() > MAX_CUSTOM_OPTIONS
        || payload.len() > MAX_CUSTOM_STAGE_PAYLOAD_BYTES
        || blobs.len() > MAX_CUSTOM_STAGE_BLOBS
    {
        exn::bail!(IoError::overflow(
            "Custom stage scan field exceeds its wire limit"
        ));
    }
    // Five u32s delimit the three variable fields and the two lists. Every option
    // adds two u32s, and every blob adds one.
    let fixed_size = STAGE_HEADER_LEN + 5 * 4 + options.len() * 8 + blobs.len() * 4;
    let wire_size = [driver.len(), location.len(), payload.len()]
        .into_iter()
        .chain(options.iter().flat_map(|(k, v)| [k.len(), v.len()]))
        .chain(blobs.iter().map(Bytes::len))
        .try_fold(fixed_size, |size, len| {
            size.checked_add(len)
                .filter(|&end| end <= MAX_CUSTOM_STAGE_WIRE_BYTES)
        })
        .ok_or_else(|| IoError::overflow("Custom stage scan exceeds its cumulative wire limit"))?;

    let mut out = Vec::with_capacity(wire_size);
    out.extend_from_slice(&stage_scan_header(CUSTOM_STAGE_SCAN, http));
    put_bytes(&mut out, driver.as_bytes());
    put_bytes(&mut out, location.as_bytes());
    put_len(&mut out, options.len());
    for (key, value) in options {
        put_bytes(&mut out, key.as_bytes());
        put_bytes(&mut out, value.as_bytes());
    }
    put_bytes(&mut out, payload);
    put_len(&mut out, blobs.len());
    for blob in blobs {
        put_bytes(&mut out, blob);
    }
    Ok(out)
}

// Every caller has already limited the full descriptor to 32 MiB.
fn put_len(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(&(len as u32).to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

pub(super) fn decode_custom_stage_scan(
    bytes: &[u8],
) -> exn::Result<(CustomStageScan, Vec<Bytes>), IoError> {
    if bytes.len() > MAX_CUSTOM_STAGE_WIRE_BYTES - STAGE_HEADER_LEN {
        exn::bail!(IoError::data_corruption(
            "Custom stage scan exceeds its cumulative wire limit"
        ));
    }
    let mut input = CustomWireInput(bytes);
    let driver = input.text(MAX_CUSTOM_DRIVER_NAME_LEN)?;
    validate_driver_name(driver)
        .map_err(|_| IoError::data_corruption("Invalid custom stage driver name"))?;
    let location = input.text(MAX_CUSTOM_LOCATION_LEN)?;
    let option_count = input.count(MAX_CUSTOM_OPTIONS, 8)?;
    let mut options = BTreeMap::new();
    for _ in 0..option_count {
        let key = input.text(MAX_CUSTOM_STAGE_WIRE_BYTES)?;
        let value = input.text(MAX_CUSTOM_STAGE_WIRE_BYTES)?;
        if options.insert(key.to_owned(), value.to_owned()).is_some() {
            exn::bail!(IoError::data_corruption("Duplicate custom stage option"));
        }
    }
    let payload = input.bytes(MAX_CUSTOM_STAGE_PAYLOAD_BYTES)?;
    let blob_count = input.count(MAX_CUSTOM_STAGE_BLOBS, 4)?;
    let mut blobs = Vec::with_capacity(blob_count);
    for _ in 0..blob_count {
        blobs.push(Bytes::copy_from_slice(
            input.bytes(MAX_CUSTOM_STAGE_WIRE_BYTES)?,
        ));
    }
    if !input.0.is_empty() {
        exn::bail!(IoError::data_corruption(
            "Trailing bytes in custom stage scan"
        ));
    }
    Ok((
        CustomStageScan {
            driver: driver.to_owned(),
            location: (!location.is_empty()).then(|| location.to_owned()),
            options,
            payload: Bytes::copy_from_slice(payload),
        },
        blobs,
    ))
}

struct CustomWireInput<'a>(&'a [u8]);

impl<'a> CustomWireInput<'a> {
    fn take(&mut self, len: usize) -> exn::Result<&'a [u8], IoError> {
        let (value, remaining) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| IoError::data_corruption("Truncated custom stage scan"))?;
        self.0 = remaining;
        Ok(value)
    }

    fn read_len(&mut self) -> exn::Result<usize, IoError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize)
    }

    fn count(&mut self, limit: usize, min_entry_bytes: usize) -> exn::Result<usize, IoError> {
        let count = self.read_len()?;
        if count > limit || count > self.0.len() / min_entry_bytes {
            exn::bail!(IoError::data_corruption(
                "Invalid custom stage scan entry count"
            ));
        }
        Ok(count)
    }

    fn bytes(&mut self, limit: usize) -> exn::Result<&'a [u8], IoError> {
        let len = self.read_len()?;
        if len > limit {
            exn::bail!(IoError::data_corruption(
                "Custom stage scan field exceeds its wire limit"
            ));
        }
        self.take(len)
    }

    fn text(&mut self, limit: usize) -> exn::Result<&'a str, IoError> {
        std::str::from_utf8(self.bytes(limit)?).map_err(|_| {
            exn::Exn::new(IoError::data_corruption(
                "Invalid UTF-8 in custom stage scan",
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::ErrorCode;

    use super::*;

    #[test]
    fn custom_stage_codec_roundtrip_rejects_truncation_and_trailing_bytes() {
        let options = BTreeMap::from([("projection".to_owned(), "α, β".to_owned())]);
        let blobs = [Bytes::from_static(b"footer"), Bytes::new()];
        for (http, tag) in [
            (HttpUrlPolicy::BlockMetadataAndLinkLocal, 0),
            (HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback, 1),
        ] {
            let wire = encode_custom_stage_source_with_options(
                "bcol",
                Some("s3://bucket/part.bcol"),
                &options,
                b"split\0payload",
                &blobs,
                http,
            )
            .unwrap();
            assert_eq!(wire[..STAGE_HEADER_LEN], [1, CUSTOM_STAGE_SCAN, tag]);
            let (scan, decoded_blobs) =
                decode_custom_stage_scan(&wire[STAGE_HEADER_LEN..]).unwrap();
            assert_eq!(scan.driver, "bcol");
            assert_eq!(scan.location.as_deref(), Some("s3://bucket/part.bcol"));
            assert_eq!(scan.options, options);
            assert_eq!(scan.payload.as_ref(), b"split\0payload");
            assert_eq!(decoded_blobs, blobs);
            for len in STAGE_HEADER_LEN..wire.len() {
                assert_eq!(
                    decode_custom_stage_scan(&wire[STAGE_HEADER_LEN..len])
                        .unwrap_err()
                        .code,
                    ErrorCode::DataCorruption
                );
            }
            let mut trailing = wire;
            trailing.push(0);
            assert_eq!(
                decode_custom_stage_scan(&trailing[STAGE_HEADER_LEN..])
                    .unwrap_err()
                    .code,
                ErrorCode::DataCorruption
            );
        }
    }

    #[test]
    fn custom_stage_codec_rejects_untrusted_fields_and_duplicate_options() {
        let raw = encode_custom_stage_source("bcol", None, b"", HttpUrlPolicy::default()).unwrap();
        let wire = &raw[STAGE_HEADER_LEN..];
        // One u32 at each length/count field. Test that even in a short frame no
        // unbounded allocation is attempted for an oversized declaration.
        for offset in [0, 8, 12, 16, 20] {
            let mut invalid = wire.to_vec();
            invalid[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
            assert_eq!(
                decode_custom_stage_scan(&invalid).unwrap_err().code,
                ErrorCode::DataCorruption
            );
        }
        for first_byte in [b'B', b'/', 0xff] {
            let mut invalid = wire.to_vec();
            invalid[4] = first_byte;
            assert_eq!(
                decode_custom_stage_scan(&invalid).unwrap_err().code,
                ErrorCode::DataCorruption
            );
        }

        let mut duplicate = wire[..12].to_vec();
        put_len(&mut duplicate, 2);
        for value in [b"one", b"two"] {
            put_bytes(&mut duplicate, b"key");
            put_bytes(&mut duplicate, value);
        }
        duplicate.extend_from_slice(&wire[16..]);
        assert_eq!(
            decode_custom_stage_scan(&duplicate).unwrap_err().code,
            ErrorCode::DataCorruption
        );
    }

    #[test]
    fn custom_stage_codec_checks_all_encode_limits() {
        let http = HttpUrlPolicy::default();
        let options = (0..=MAX_CUSTOM_OPTIONS)
            .map(|n| (n.to_string(), String::new()))
            .collect();
        let long_location = "a".repeat(MAX_CUSTOM_LOCATION_LEN + 1);
        for location in [Some(""), Some(long_location.as_str())] {
            assert!(encode_custom_stage_source("bcol", location, &[], http).is_err());
        }
        assert!(encode_custom_stage_source("parquet", None, b"", http).is_err());
        assert!(
            encode_custom_stage_source_with_options("bcol", None, &options, &[], &[], http)
                .is_err()
        );
        let blobs = vec![Bytes::new(); MAX_CUSTOM_STAGE_BLOBS + 1];
        assert!(
            encode_custom_stage_source_with_options(
                "bcol",
                None,
                &BTreeMap::new(),
                &[],
                &blobs,
                http
            )
            .is_err()
        );
        let big = vec![0; MAX_CUSTOM_STAGE_PAYLOAD_BYTES + 1];
        assert!(encode_custom_stage_source("bcol", None, &big, http).is_err());
        let blobs = [Bytes::from(big)];
        let body = &blobs[0][..MAX_CUSTOM_STAGE_PAYLOAD_BYTES];
        assert!(
            encode_custom_stage_source_with_options(
                "bcol",
                None,
                &BTreeMap::new(),
                body,
                &blobs,
                http
            )
            .is_err()
        );
    }
}
