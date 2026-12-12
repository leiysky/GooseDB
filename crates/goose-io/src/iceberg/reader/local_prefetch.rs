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

//! Driver-local `io_uring` reads of the local Parquet and `.goose` data files of an Apache
//! Iceberg table.

use std::any::Any;

use goose_vector::LocalScanPrefetcher;
use goose_vector::MorselBatchCursor;
use goose_vector::RowVector;

use super::IcebergAdaptedMorsel;
use super::goose_file::IcebergGooseMorsel;
use super::goose_file::stream_goose_morsel_with_driver;
use crate::error::IoError;
use crate::goose_db::open_goose_morsel_cursor_with_driver;
use crate::goose_db::prefetch_goose_morsel;
use crate::local_scan::LocalUringDriver;
use crate::parquet_reader::open_parquet_morsel_cursor;
use crate::parquet_reader::prefetch_parquet_morsel;
use crate::parquet_reader::read_parquet_morsel_streaming;
use crate::table_source::IoMorsel;
use crate::table_source::TableSource;

/// A scan driver's `io_uring` reads of an Iceberg table's local data files. Parquet splits and
/// the stored split of every `.goose` split, adapted or not, read through the driver's ring.
/// Parquet splits that adapt an evolved schema read through the table source.
pub(super) struct IcebergLocalPrefetcher {
    pub(super) driver: LocalUringDriver,
}

impl LocalScanPrefetcher for IcebergLocalPrefetcher {
    fn prefetch(&mut self, morsel: &IoMorsel, budget_bytes: usize) -> Option<Box<dyn Any + Send>> {
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            return prefetch_goose_morsel(&self.driver, &goose.inner, budget_bytes);
        }
        if morsel.downcast_custom::<IcebergAdaptedMorsel>().is_some() {
            return None;
        }
        prefetch_parquet_morsel(&self.driver, morsel, budget_bytes)
    }

    /// Adapted `.goose` and Parquet splits open no cursor and leave `handle` for
    /// `read_morsel_streaming`.
    fn open_morsel_cursor(
        &mut self,
        _source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: &mut Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            if goose.adapt.is_some() {
                return Ok(None);
            }
            return open_goose_morsel_cursor_with_driver(
                &self.driver,
                &goose.inner,
                handle,
                batch_size,
                max_window_bytes,
            );
        }
        if morsel.downcast_custom::<IcebergAdaptedMorsel>().is_some() {
            return Ok(None);
        }
        open_parquet_morsel_cursor(&self.driver, morsel, handle, batch_size, max_window_bytes)
    }

    fn read_morsel_streaming(
        &mut self,
        source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let mut handle = handle;
        let result = if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            stream_goose_morsel_with_driver(
                &self.driver,
                goose,
                &mut handle,
                batch_size,
                max_window_bytes,
                on_batch,
            )
        } else if morsel.downcast_custom::<IcebergAdaptedMorsel>().is_some() {
            source.read_morsel_streaming(morsel, batch_size, max_window_bytes, on_batch)
        } else {
            read_parquet_morsel_streaming(
                &self.driver,
                morsel,
                handle.take(),
                batch_size,
                max_window_bytes,
                on_batch,
            )
        };
        // A split that reads nothing leaves its prefetched ranges unconsumed.
        if let Some(handle) = handle {
            self.driver.discard_handle(handle);
        }
        result
    }

    fn discard(&mut self, handle: Box<dyn Any + Send>) {
        self.driver.discard_handle(handle);
    }
}
