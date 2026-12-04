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

use super::ast::ColumnDef;
use super::ast::Ident;
use super::ast::Query;
use crate::SourceSpan;

#[derive(Debug)]
pub(crate) struct SqlOption {
    pub key: String,
    pub member: Option<Ident>,
    pub value: OptionValue,
    pub span: SourceSpan,
}

impl SqlOption {
    pub(crate) fn key_text(&self) -> std::borrow::Cow<'_, str> {
        match &self.member {
            Some(id) => format!("{}.{}", self.key, id.value).into(),
            None => self.key.as_str().into(),
        }
    }
}

#[derive(Debug)]
pub(crate) enum OptionValue {
    Flag,
    Scalar(OptionAtom),
    List(Vec<OptionAtom>),
}

#[derive(Debug)]
pub(crate) enum OptionAtom {
    Identifier(Ident),
    String(String),
    Number(String),
}

impl OptionAtom {
    pub(crate) fn into_text(self) -> String {
        match self {
            Self::Identifier(id) => id.value,
            Self::String(value) | Self::Number(value) => value,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ColumnSetting {
    Encoding,
    Compression,
}

#[derive(Debug)]
pub(crate) struct ColumnOverride {
    pub column: Ident,
    pub setting: ColumnSetting,
    pub value: String,
    pub span: SourceSpan,
}

#[derive(Debug)]
pub(crate) enum CopySource {
    Query(Box<Query>),
    Table(super::ast::ObjectName),
}

#[derive(Debug)]
pub(crate) struct ParsedCopy {
    pub(crate) source: CopySource,
    pub(crate) target_path: (String, SourceSpan),
    pub(crate) options: Vec<SqlOption>,
}

#[derive(Debug)]
pub(crate) struct ParsedCopyFrom {
    pub(crate) name: super::ast::ObjectName,
    pub(crate) location: (String, SourceSpan),
    pub(crate) options: Vec<SqlOption>,
}

#[derive(Debug)]
pub(crate) enum CreateSource {
    Columns(Vec<ColumnDef>),
    Query(Box<Query>, Option<Vec<ColumnDef>>),
}

#[derive(Debug)]
pub(crate) struct ParsedCreate {
    pub(crate) temporary: bool,
    pub(crate) table_name: super::ast::ObjectName,
    pub(crate) source: CreateSource,
    pub(crate) partition_columns: Vec<ColumnDef>,
    pub(crate) storage_span: Option<SourceSpan>,
    pub(crate) options: Vec<SqlOption>,
    pub(crate) iceberg: bool,
    pub(crate) column_overrides: Vec<ColumnOverride>,
    pub(crate) or_replace: bool,
    pub(crate) if_not_exists: bool,
}
