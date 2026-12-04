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

use super::ast::Expr;
use super::ast::ExprWithAlias;
use super::ast::Ident;
use super::ast::Query;
use super::ast::QueryModifiers;

#[derive(Debug)]
pub(crate) enum Exploratory {
    Summary(Box<Query>),
    Pivot {
        input: Box<Query>,
        on: Box<Expr>,
        values: Option<Vec<ExprWithAlias>>,
        aggregate: Box<Expr>,
        groups: Option<Vec<Expr>>,
    },
    Unpivot {
        input: Box<Query>,
        columns: Vec<ExprWithAlias>,
        name: Ident,
        value: Ident,
        include_nulls: bool,
    },
}

impl Exploratory {
    pub(crate) fn input(&self) -> &Query {
        match self {
            Self::Summary(query)
            | Self::Pivot { input: query, .. }
            | Self::Unpivot { input: query, .. } => query,
        }
    }
}

pub(crate) type ParsedExploratory = (Exploratory, Option<QueryModifiers>);
