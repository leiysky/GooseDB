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

#[path = "common/sql_logic.rs"]
mod sql_logic;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::register_tpch_memory;
use sql_logic::run_suite;
use sql_logic::run_suites;

#[test]
fn sqllogictest_optimizer_plans() {
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    register_tpch_memory(&mut ctx, 1000);
    let dir = TestDir::new("slt_plans");
    run_suite(&mut ctx, dir.path(), "rbo.slt");
}

#[test]
fn sqllogictest_local() {
    run_suites(ExecutionConfig::default().with_num_drivers(1), None);
}

#[test]
fn sqllogictest_parallel() {
    run_suites(ExecutionConfig::default().with_num_drivers(4), None);
}
