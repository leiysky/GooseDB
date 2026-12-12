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

use std::io;
use std::io::IsTerminal;
use std::io::Write;

use reqwest::Method;

use crate::cli::JobArgs;
use crate::cli::JobCommand;
use crate::cli::SqlOptions;
use crate::client::Remote;
use crate::config::client::ClientSettings;
use crate::error::CliError;
use crate::repl::ReplSettings;

pub(crate) async fn run(args: JobArgs) -> exn::Result<(), CliError> {
    let format = match &args.operation {
        JobCommand::Result { format, .. } => *format,
        _ => None,
    };
    let opts = SqlOptions {
        remote: args.remote,
        format,
        ..Default::default()
    };
    let client = ClientSettings::resolve(&opts, false, false)?;
    let target = client.target()?.ok_or_else(|| {
        CliError::invalid_arg(
            "Job commands require a coordinator. Select --endpoint or --connection.",
        )
    })?;
    let remote = Remote::from_target(&target)?;
    let record = match args.operation {
        JobCommand::Ls => remote.call(Method::GET, "/api/v1/jobs", None).await?,
        JobCommand::Show { id } => {
            remote
                .call(Method::GET, &format!("/api/v1/jobs/{id}"), None)
                .await?
        }
        JobCommand::Wait { id } => remote.wait(&id.into(), client.editor.color).await?,
        JobCommand::Cancel { id } => {
            remote
                .call(Method::DELETE, &format!("/api/v1/jobs/{id}"), None)
                .await?
        }
        JobCommand::Result { id, .. } => {
            let mut settings = ReplSettings::new(client.format, false, false, false);
            settings.render.terminal = io::stdout().is_terminal();
            settings.timer = client.timing;
            let mut out = io::BufWriter::new(io::stdout());
            let elapsed = remote
                .render_waited_job(&id.into(), None, &settings, &mut out)
                .await?;
            out.flush().map_err(CliError::from_output)?;
            return settings.report_time(elapsed);
        }
    };
    crate::output::stdout_line(format_args!("{record}"))
}
