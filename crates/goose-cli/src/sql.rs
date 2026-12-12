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
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_control::split_sql_statement_ranges;
use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_dataframe::Session;
use goose_io::workspace::WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;
use parking_lot::Mutex;

use crate::cli::SqlArgs;
use crate::client;
use crate::config;
use crate::config::client::ComputeConnections;
use crate::error::CliError;
use crate::output::QueryOutput;
use crate::output::render_sql_output;
use crate::platform::prepare_local_warehouse;
use crate::repl;
use crate::workspace;

pub(crate) async fn run(args: SqlArgs) -> exn::Result<(), CliError> {
    if let Some(path) = args.init_workspace {
        workspace::init(&path)?;
        return crate::output::stderr_line(format_args!("Created {}", path.display()));
    }
    if args.shorthand_directory && !io::stdin().is_terminal() {
        use std::io::BufRead;
        if io::stdin()
            .lock()
            .fill_buf()
            .map_err(repl::output_error)?
            .is_empty()
        {
            exn::bail!(CliError::invalid_arg(
                "A warehouse directory needs SQL input. Use goose sql <directory> -c 'SELECT …' or pipe SQL into goose sql <directory>."
            ));
        }
    }
    let sql_from_stdin = args
        .file
        .as_deref()
        .is_some_and(|path| goose_io::is_stdin_location(&path.to_string_lossy()));
    let source_name = args
        .file
        .as_deref()
        .filter(|_| !sql_from_stdin)
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| if sql_from_stdin { "stdin" } else { "SQL" }.into());
    let script = match args.file {
        Some(ref path) => Some(repl::read_script_input(path, sql_from_stdin)?),
        None => args.command.or(args.sql),
    };
    let interactive = script.is_none() && io::stdin().is_terminal() && io::stdout().is_terminal();
    let settings = config::client::ClientSettings::resolve(&args.options, interactive, false)?;
    let flock = crate::flock::LocalConfig::resolve(&args.sizing)?;
    if flock.is_some() {
        settings.validate_flock(&args.options)?;
    }
    if args.detach {
        let target = settings.target()?;
        let sql = match script {
            Some(sql) => sql,
            None if !io::stdin().is_terminal() => {
                repl::read_script_input(std::path::Path::new("-"), true)?
            }
            None => exn::bail!(CliError::invalid_arg(
                "--detach requires SQL, a file or piped input"
            )),
        };
        let statements = split_sql_statement_ranges(&sql);
        let [range] = statements.as_slice() else {
            exn::bail!(CliError::invalid_arg(
                "--detach requires exactly one SQL statement"
            ));
        };
        let remote = if let Some(target) = target {
            let spec = workspace::load(
                settings.workspace.as_deref(),
                WorkspacePosture::RemoteUntrusted,
            )
            .await?;
            client::Remote::from_target(&target)?.with_workspace(spec)?
        } else {
            let spec =
                workspace::load(settings.workspace.as_deref(), WorkspacePosture::TrustedHost)
                    .await?;
            let db = Database::open(
                ":memory:",
                DatabaseOptions {
                    workspace: Some(spec),
                    ..Default::default()
                },
            )
            .map_err(CliError::from_dataframe)?;
            let local = LocalSql::new(&db, settings.compute)?;
            local.remote(&sql[range.clone()])?.ok_or_else(|| {
                CliError::invalid_arg(
                    "--detach requires a coordinator. Select --endpoint or --connection, or use a remote catalog.",
                )
            })?
        };
        let reference = remote
            .submit(&sql[range.clone()])
            .await
            .map_err(|e| CliError::at_source(e, &sql, range.clone(), &source_name))?;
        return crate::output::stdout_line(format_args!("{}", reference.id));
    }
    let mut mode =
        repl::ReplSettings::new(settings.format, args.explain, args.profile, interactive);
    if let Some(path) = &args.export {
        crate::profile::export::validate_html_path(path).map_err(CliError::invalid_arg)?;
    }
    mode.render.profile_export = args.export;
    mode.render.no_sql = args.no_sql;
    mode.timer = settings.timing;
    mode.editor = settings.editor.clone();
    mode.render.color = mode.editor.color;
    if let Some(spec) = flock {
        let workspace =
            workspace::load(settings.workspace.as_deref(), WorkspacePosture::TrustedHost).await?;
        return crate::flock::run(spec, workspace, script.as_deref(), &source_name, mode).await;
    }
    if let Some(target) = settings.target()? {
        if crate::profile::capture_path().is_some()
            && script
                .as_deref()
                .is_none_or(|s| split_sql_statement_ranges(s).len() != 1)
        {
            exn::bail!(CliError::invalid_arg(
                "profiling requires one SQL statement"
            ));
        }
        if settings.connection_label == "endpoint (environment)" && !interactive {
            crate::output::stderr_line(format_args!(
                "Using the remote coordinator selected by GOOSE_ENDPOINT. Unset GOOSE_ENDPOINT to run locally."
            ))?;
        }
        return run_remote_sql(
            &target,
            workspace::load(
                settings.workspace.as_deref(),
                WorkspacePosture::RemoteUntrusted,
            )
            .await?,
            script.as_deref(),
            &source_name,
            settings.connection_label,
            mode,
        )
        .await;
    }

    run_local_sql(LocalSqlConfig {
        compute: settings.compute,
        warehouse: settings.warehouse,
        spec: workspace::load(settings.workspace.as_deref(), WorkspacePosture::TrustedHost).await?,
        script,
        sql_from_stdin,
        source_name,
        scratch: settings.scratch,
        threads: settings.threads,
        memory_limit: settings.memory_limit,
        cache: settings.cache,
        mode,
    })
    .await
}

pub(crate) async fn run_remote_sql(
    target: &config::CoordinatorTarget,
    spec: WorkspaceSpec,
    script: Option<&str>,
    source_name: &str,
    connection_label: String,
    mode: repl::ReplSettings,
) -> exn::Result<(), CliError> {
    let mut remote = client::Remote::from_target(target)?.with_workspace(spec)?;
    if let Some(script) = script {
        for range in split_sql_statement_ranges(script) {
            remote
                .query(&script[range.clone()], &mode)
                .await
                .map_err(|e| CliError::at_source(e, script, range, source_name))?;
        }
        return Ok(());
    }
    let global = goose_ir::GlobalContext::current();
    tokio::task::spawn_blocking(move || {
        let _context = global.enter();
        run_interactive_repl(Connection::remote(remote), &connection_label, mode)
    })
    .await
    .map_err(|e| CliError::internal(format!("Remote REPL failed: {e}")))?
}

struct LocalSqlConfig {
    compute: ComputeConnections,
    warehouse: Option<String>,
    spec: WorkspaceSpec,
    script: Option<String>,
    sql_from_stdin: bool,
    source_name: String,
    scratch: Option<std::path::PathBuf>,
    threads: usize,
    memory_limit: Option<usize>,
    cache: goose_io::CacheSettings,
    mode: repl::ReplSettings,
}

async fn run_local_sql(cfg: LocalSqlConfig) -> exn::Result<(), CliError> {
    let memory_limit_bytes = cfg.memory_limit;
    let scratch_dir = cfg.scratch;
    let num_threads = cfg.threads;
    prepare_local_warehouse(cfg.warehouse.as_deref(), true)?;
    let mut cache = cfg.cache;
    if cache
        .cache_dir
        .as_ref()
        .is_some_and(|dir| dir.as_os_str().is_empty())
    {
        exn::bail!(CliError::invalid_arg("cache_dir must be a directory"));
    }
    cache.cache_dir = cache.cache_dir.map(|path| path.join("sql"));
    let global = goose_ir::GlobalContext::current();
    tokio::task::spawn_blocking(move || {
        let _context = global.enter();
        let db = Database::open(
            cfg.warehouse.as_deref().unwrap_or(":memory:"),
            DatabaseOptions {
                workspace: Some(cfg.spec),
                scratch_dir,
                cache_settings: Some(cache),
                num_threads: Some(num_threads),
                memory_limit_bytes,
                ..Default::default()
            },
        )
        .map_err(CliError::from_dataframe)?;
        let local = LocalSql::new(&db, cfg.compute)?;
        local
            .session
            .set_stdin_available(cfg.script.is_some() && !cfg.sql_from_stdin);
        if let Some(script) = cfg.script {
            let stdout = io::stdout();
            let options = crate::output::RenderOptions {
                terminal: stdout.is_terminal(),
                ..cfg.mode.render.clone()
            };
            let mut out = io::BufWriter::with_capacity(64 * 1024, stdout.lock());
            let mut interrupt = repl::Interrupt::new()?;
            let statements = split_sql_statement_ranges(&script);
            let capture = crate::profile::capture_path();
            if capture.is_some() && statements.len() != 1 {
                exn::bail!(CliError::invalid_arg(
                    "profiling requires one SQL statement"
                ));
            }
            for range in statements {
                let sql = &script[range.clone()];
                if local.edit_workspace(sql, &mut out)? {
                    continue;
                }
                if let Some(mut remote) = local
                    .remote(sql)
                    .map_err(|e| CliError::at_source(e, &script, range.clone(), &cfg.source_name))?
                {
                    let elapsed = tokio::runtime::Handle::current()
                        .block_on(remote.query_timed(
                            sql,
                            &cfg.mode,
                            &mut out,
                            Some(&mut interrupt),
                        ))
                        .map_err(|e| CliError::at_source(e, &script, range, &cfg.source_name))?;
                    out.flush().map_err(repl::output_error)?;
                    cfg.mode.report_time(elapsed)?;
                    continue;
                }
                if capture.is_some() {
                    crate::profile::start().map_err(CliError::internal)?;
                }
                let result = local.execute_interruptible(sql, &cfg.mode, &mut interrupt);
                if let Some(path) = &capture {
                    crate::profile::finish(
                        path,
                        result
                            .as_ref()
                            .ok()
                            .and_then(|output| output.profile.as_ref())
                            .and_then(|root| root.shuffle.as_ref()),
                    )
                    .map_err(|error| CliError::internal(error.to_string()))?;
                }
                let result =
                    result.map_err(|e| CliError::at_source(e, &script, range, &cfg.source_name))?;
                if let Some(path) = capture
                    .as_ref()
                    .filter(|_| global.env_var("GOOSE_PROFILE_SAVE_SQL").as_deref() == Some("1"))
                {
                    std::fs::write(path.join("query.sql"), sql).map_err(repl::output_error)?;
                }
                render_sql_output(
                    &result,
                    &options,
                    cfg.mode.explain,
                    cfg.mode.profile,
                    &mut out,
                    &mut io::stderr().lock(),
                )
                .map_err(repl::output_error)?;
                options
                    .export_profile(&result, sql, cfg.mode.profile)
                    .map_err(repl::output_error)?;
                out.flush().map_err(repl::output_error)?;
                cfg.mode.report_time(Some(result.wall_ms))?;
            }
            Ok(())
        } else {
            run_interactive_repl(
                Connection::local(local, cfg.warehouse.as_deref()),
                "local",
                cfg.mode,
            )
        }
    })
    .await
    .map_err(|e| CliError::internal(format!("Query task failed: {e}")))?
}

struct LocalSql {
    compute: ComputeConnections,
    session: Session,
    baseline: WorkspaceSpec,
    layers: Mutex<goose_io::workspace::SessionSettings>,
    catalog: Mutex<Option<(fastant::Instant, repl::CatalogSnapshot)>>,
    next_query_id: AtomicU64,
}

impl LocalSql {
    fn new(db: &Arc<Database>, compute: ComputeConnections) -> exn::Result<Arc<Self>, CliError> {
        let session = db
            .session(Default::default())
            .map_err(CliError::from_dataframe)?;
        Ok(Arc::new(Self {
            compute,
            layers: Mutex::new(goose_io::workspace::SessionSettings {
                baseline: session.workspace().settings,
                ..Default::default()
            }),
            baseline: session.workspace(),
            session,
            catalog: Mutex::new(None),
            next_query_id: AtomicU64::new(1),
        }))
    }
    fn remote(&self, sql: &str) -> exn::Result<Option<client::Remote>, CliError> {
        let Some(route) = self
            .session
            .remote_route(sql)
            .map_err(CliError::from_dataframe)?
        else {
            return Ok(None);
        };
        let connection = self.compute.get(&route.compute).ok_or_else(|| {
            CliError::invalid_arg(format!(
                "Compute '{}' requires an explicit workspace (-w) and a trusted named connection in user config or --config",
                route.compute
            ))
        })?;
        let token = connection
            .token_file
            .as_deref()
            .map(config::read_token)
            .transpose()?;
        let remote = client::Remote::from_endpoint_and_token(&connection.endpoint, token)?
            .with_workspace(route.workspace)?;
        Ok(Some(remote))
    }

    fn execute(
        &self,
        sql: &str,
        explain: bool,
        interrupted: &AtomicBool,
    ) -> exn::Result<QueryOutput, CliError> {
        let _query = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Query);
        let check_interrupt = || -> exn::Result<(), CliError> {
            if interrupted.load(Ordering::Acquire) {
                exn::bail!(CliError::interrupted());
            }
            Ok(())
        };
        check_interrupt()?;
        let first_word = repl::first_sql_word(sql).unwrap_or_default();
        let plans = if explain && !first_word.eq_ignore_ascii_case("explain") {
            match self.session.query(&format!("EXPLAIN VERBOSE {sql}"), &[]) {
                Ok(plan) => plan
                    .explain_text()
                    .unwrap_or("Direct SQL statement")
                    .to_owned(),
                Err(error) if error.code == goose_ir::ErrorCode::Cancelled => {
                    exn::bail!(CliError::interrupted());
                }
                Err(_) => "Direct SQL statement".to_owned(),
            }
        } else {
            String::new()
        };
        check_interrupt()?;
        let started = fastant::Instant::now();
        let stream = self
            .session
            .query(sql, &[])
            .map_err(CliError::from_dataframe)?;
        let schema = stream.schema().clone();
        let explain_text = stream.explain_text().map(str::to_owned);
        let (batches, profile) = stream
            .collect_with_profile()
            .map_err(CliError::from_dataframe)?;
        if !["select", "show", "describe", "explain"]
            .iter()
            .any(|word| first_word.eq_ignore_ascii_case(word))
            || profile.sink_summary.is_some()
        {
            self.invalidate_catalog();
        }
        Ok(QueryOutput {
            query_id: self.next_query_id.fetch_add(1, Ordering::Relaxed),
            routing_mode: goose_control::RoutingMode::LocalScaleUp,
            wall_ms: started.elapsed().as_secs_f64() * 1000.0,
            total_rows: batches
                .iter()
                .map(goose_vector::RowVector::active_rows)
                .sum(),
            bytes_scanned: goose_control::aggregate_bytes_scanned(&profile),
            pruned_files: profile.aggregate_pruned_files(),
            pruned_row_groups: profile.aggregate_pruned_row_groups(),
            profile: goose_control::execution_profile_to_dto(&profile),
            sink_summary: profile
                .sink_summary
                .as_ref()
                .map(goose_io::SinkCommitSummary::from_commit_info),
            schema,
            batches,
            plans,
            explain_text,
        })
    }
    fn execute_interruptible(
        self: &Arc<Self>,
        sql: &str,
        mode: &repl::ReplSettings,
        interrupt: &mut repl::Interrupt,
    ) -> exn::Result<QueryOutput, CliError> {
        let local = self.clone();
        let sql = sql.to_owned();
        let interrupted = Arc::new(AtomicBool::new(false));
        let signal = interrupted.clone();
        let global = goose_ir::GlobalContext::current();
        let explain = mode.explain;
        let mut query = tokio::task::spawn_blocking(move || {
            let _scope = global.enter();
            local.execute(&sql, explain, &signal)
        });
        let mut progress = repl::ProgressLine::new(mode.editor.color);
        tokio::runtime::Handle::current().block_on(async {
            let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_millis(151), Duration::from_millis(105));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
            tokio::select! {
                biased;
                received = interrupt.recv() => {
                    interrupted.store(true, Ordering::Release);
                    loop {
                        self.session.cancel();
                        tokio::select! {
                            _ = &mut query => break,
                            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
                        }
                    }
                    received?;
                    exn::bail!(CliError::interrupted());
                }
                result = &mut query => {
                    let output = result.map_err(|err| CliError::internal(format!("Query task failed: {err}")))??;
                    if progress.enabled() { progress.finish(&self.session.progress()); }
                    return Ok(output);
                }
                    _ = tick.tick(), if progress.enabled() => progress.update(&self.session.progress()),
                }
            }
        })
    }

    fn edit_workspace(&self, text: &str, out: &mut dyn Write) -> exn::Result<bool, CliError> {
        let mut saved = self.layers.lock();
        let mut layers = saved.clone();
        let handled = workspace::edit(
            text,
            &self.session.workspace(),
            &self.baseline,
            &mut layers,
            WorkspacePosture::TrustedHost,
            out,
            |spec| {
                self.session
                    .apply_workspace(&spec)
                    .map_err(CliError::from_dataframe)?;
                self.invalidate_catalog();
                Ok(())
            },
        )?;
        *saved = layers;
        Ok(handled)
    }

    fn invalidate_catalog(&self) {
        self.catalog.lock().take();
    }

    fn catalog_snapshot(&self) -> repl::CatalogSnapshot {
        let mut cache = self.catalog.lock();
        if let Some((_, snapshot)) = cache
            .as_ref()
            .filter(|(time, _)| time.elapsed() < Duration::from_secs(30))
        {
            return snapshot.clone();
        }
        let snapshot = repl::CatalogSnapshot::local(&self.session);
        *cache = Some((fastant::Instant::now(), snapshot.clone()));
        snapshot
    }
}

enum Connection {
    Local { sql: Arc<LocalSql>, label: String },
    Remote(Box<client::RemoteCatalogCache>),
}

impl Connection {
    fn local(sql: Arc<LocalSql>, warehouse: Option<&str>) -> Self {
        let redacted = warehouse
            .filter(|v| !matches!(*v, "" | ":memory:"))
            .map(goose_io::redact_uri)
            .unwrap_or_else(|| "memory".into());
        let name = std::path::Path::new(&redacted)
            .file_name()
            .and_then(|p| p.to_str())
            .unwrap_or(&redacted);
        Self::Local {
            sql,
            label: format!("local:{name}"),
        }
    }

    fn remote(sql: client::Remote) -> Self {
        Self::Remote(Box::new(client::RemoteCatalogCache::new(
            sql,
            &tokio::runtime::Handle::current(),
        )))
    }

    fn label(&self) -> String {
        let (label, db) = match self {
            Self::Local { sql, label } => (label.clone(), sql.session.workspace().database),
            Self::Remote(cache) => (
                format!("remote:{}", cache.remote.label()),
                cache.remote.workspace().database.clone(),
            ),
        };
        format!("{label}/{}", db.as_deref().unwrap_or("default"))
            .chars()
            .filter(|c| !c.is_control())
            .collect()
    }

    fn catalog(&self) -> repl::CatalogSnapshot {
        match self {
            Self::Local { sql, .. } => sql.catalog_snapshot(),
            Self::Remote(cache) => cache.snapshot(),
        }
    }

    fn open(args: &str, interrupt: &mut repl::Interrupt) -> exn::Result<Self, CliError> {
        let words = connection_words(args)?;
        let (target, flags) = words
            .split_first()
            .ok_or_else(|| CliError::invalid_arg(".connect requires a target"))?;
        let token = match flags {
            [] => None,
            [flag, value] if flag == "--token" => Some(value.clone()),
            [flag, value] if flag == "--token-file" => {
                Some(config::read_token(&repl::expand_path(value))?)
            }
            _ => exn::bail!(CliError::invalid_arg(
                "Expected .connect <target> [--token <token> | --token-file <path>]"
            )),
        };
        if target.starts_with("http://") || target.starts_with("https://") {
            let remote = client::Remote::from_endpoint_and_token(target, token)?;
            tokio::runtime::Handle::current().block_on(async {
                tokio::select! {
                    result = remote.check_connection() => result,
                    received = interrupt.recv() => { received?; Err(CliError::interrupted().into()) }
                }
            })?;
            return Ok(Self::remote(remote));
        }
        if token.is_some()
            || (target.contains("://") && !goose_io::is_sample_uri(target))
            || target.is_empty()
        {
            exn::bail!(CliError::invalid_arg(
                "Expected a local path, :memory:, or HTTP(S) coordinator"
            ));
        }
        let path = repl::expand_path(target);
        let target = path
            .to_str()
            .ok_or_else(|| CliError::invalid_arg("Expected a UTF-8 database path"))?;
        if target != ":memory:" {
            prepare_local_warehouse(Some(target), true)?;
        }
        let db = Database::open(target, Default::default()).map_err(CliError::from_dataframe)?;
        Ok(Self::local(
            LocalSql::new(&db, Default::default())?,
            Some(target),
        ))
    }

    fn execute(
        &mut self,
        text: &str,
        mode: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: &mut repl::Interrupt,
    ) -> exn::Result<Option<f64>, CliError> {
        if let Some((_, args)) = text
            .trim()
            .trim_end_matches(';')
            .split_once(char::is_whitespace)
            .filter(|(word, _)| word.eq_ignore_ascii_case(".connect"))
        {
            *self = Self::open(args, interrupt)?;
            return Ok(None);
        }
        if text
            .trim()
            .trim_end_matches(';')
            .eq_ignore_ascii_case(".connect")
        {
            exn::bail!(CliError::invalid_arg(".connect requires a target"));
        }
        match self {
            Self::Local { sql, .. } => {
                if sql.edit_workspace(text, out)? {
                    return Ok(None);
                }
                if let Some(mut remote) = sql.remote(text)? {
                    return tokio::runtime::Handle::current().block_on(remote.query_timed(
                        text,
                        mode,
                        out,
                        Some(interrupt),
                    ));
                }
                let result = sql.execute_interruptible(text, mode, interrupt)?;
                render_sql_output(
                    &result,
                    &mode.render,
                    mode.explain,
                    mode.profile,
                    out,
                    &mut io::stderr().lock(),
                )
                .map_err(repl::output_error)?;
                mode.render
                    .export_profile(&result, text, mode.profile)
                    .map_err(repl::output_error)?;
                Ok(Some(result.wall_ms))
            }
            Self::Remote(catalog) => {
                let sql = &mut catalog.remote;
                let result = tokio::runtime::Handle::current().block_on(sql.query_timed(
                    text,
                    mode,
                    out,
                    Some(interrupt),
                ))?;
                if result.is_none()
                    || repl::first_sql_word(text).is_some_and(|w| {
                        ["CREATE", "DROP", "ALTER", "CALL"]
                            .iter()
                            .any(|verb| w.eq_ignore_ascii_case(verb))
                    })
                {
                    catalog.reset();
                }
                Ok(result)
            }
        }
    }
}

fn connection_words(input: &str) -> exn::Result<Vec<String>, CliError> {
    let mut words = Vec::new();
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch.is_whitespace() {
            continue;
        }
        let mut word = String::new();
        if matches!(ch, '\'' | '"') {
            loop {
                match chars.next() {
                    Some(c) if c == ch => break,
                    Some(c) => word.push(c),
                    None => exn::bail!(CliError::invalid_arg("Unclosed .connect argument")),
                }
            }
            if chars.peek().is_some_and(|c| !c.is_whitespace()) {
                exn::bail!(CliError::invalid_arg(
                    "Expected whitespace after quoted argument"
                ));
            }
        } else {
            word.push(ch);
            while let Some(c) = chars.next_if(|c| !c.is_whitespace()) {
                word.push(c);
            }
        }
        words.push(word);
    }
    Ok(words)
}

fn run_interactive_repl(
    connection: Connection,
    connection_label: &str,
    settings: repl::ReplSettings,
) -> exn::Result<(), CliError> {
    let stdin = io::stdin();
    let tty = stdin.is_terminal() && io::stdout().is_terminal();
    if tty {
        let workspace = match &connection {
            Connection::Local { sql, .. } => sql.session.workspace(),
            Connection::Remote(cache) => cache.remote.workspace().clone(),
        };
        let mut names = workspace
            .mounts
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        if !workspace.mounts.contains_key("sample") {
            names.push("sample");
        }
        crate::output::stderr_line(format_args!(
            "{} [{connection_label}]  catalogs: {}  .help for commands, .quit to exit",
            connection.label(),
            names.join(", ")
        ))?;
    }
    let connection = std::cell::RefCell::new(connection);
    if tty {
        repl::run_tty(
            settings,
            || connection.borrow().catalog(),
            || format!("goose ({})> ", connection.borrow().label()),
            |text, mode, out, interrupt| {
                connection.borrow_mut().execute(text, mode, out, interrupt)
            },
        )
    } else {
        let mut interrupt = repl::Interrupt::new()?;
        repl::run(stdin.lock(), io::stdout(), settings, |text, mode, out| {
            connection
                .borrow_mut()
                .execute(text, mode, out, &mut interrupt)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local(warehouse: &str) -> LocalSql {
        let db = Database::open(warehouse, DatabaseOptions::default()).unwrap();
        Arc::into_inner(LocalSql::new(&db, Default::default()).unwrap()).unwrap()
    }

    #[test]
    fn local_catalog_retains_component_names_and_invalidates_on_changes() {
        let sql = local(":memory:");
        sql.edit_workspace("use sample", &mut io::sink()).unwrap();
        let before = sql.catalog_snapshot();
        assert!(before.columns_by_table.contains_key("sample.tpch.nation"));
        assert!(!before.tables.iter().any(|name| name == "nation"));
        sql.edit_workspace(".workspace reset", &mut io::sink())
            .unwrap();
        let output = sql
            .execute(
                r#"CREATE TEMP TABLE "literal.dot" AS SELECT 42 AS n"#,
                false,
                &AtomicBool::new(false),
            )
            .unwrap();
        assert!(output.sink_summary.is_some());
        assert!(sql.catalog.lock().is_none());
        let after = sql.catalog_snapshot();
        assert_eq!(after.columns_by_table[r#""literal.dot""#], ["n"]);
        assert_eq!(after.tables.len(), before.tables.len() + 1);
        sql.execute("SELECT 1", false, &AtomicBool::new(false))
            .unwrap();
        assert!(sql.catalog.lock().is_some());
    }

    #[test]
    fn interrupted_submission_preserves_the_session_before_explain_or_execution() {
        let sql = local(":memory:");
        for explain in [true, false] {
            let result = sql.execute(
                "CREATE TEMP TABLE t AS SELECT 1",
                explain,
                &AtomicBool::new(true),
            );
            assert!(matches!(result, Err(error) if error.is_interrupted()));
            assert_eq!(sql.session.progress().phase, "idle");
        }
    }

    #[test]
    fn embedded_warehouse_kind_and_explain_display() {
        let catalog = local("https://catalog.example");
        assert_eq!(catalog.baseline.mounts["main"].kind, "iceberg_rest");
        let native = local("https://catalog.example/data.GOOSE?version=1");
        assert_eq!(native.baseline.mounts["main"].kind, "goose");
        let sql = local(":memory:");
        for mode in ["EXPLAIN", "EXPLAIN VERBOSE", "EXPLAIN ANALYZE"] {
            let query = format!("{mode} SELECT 'https://example.invalid/data?view=fixture' AS uri");
            let result = sql.execute(&query, true, &AtomicBool::new(false)).unwrap();
            assert!(result.plans.is_empty());
            let text = result.explain_text.unwrap();
            assert!(!text.contains("view=fixture"), "{text}");
        }
    }
}
