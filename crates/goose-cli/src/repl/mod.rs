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

//! Interactive editing and line-oriented SQL sessions.

mod commands;
pub(crate) use commands::expand_path;
mod helper;
mod history;
pub(crate) use history::path as history_path;
pub(crate) use history::safe_to_echo_sql;
pub(crate) const DEFAULT_HISTORY_SIZE: usize = 2_000;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct EditorSettings {
    pub hints: bool,
    pub edit_mode: crate::config::EditMode,
    pub history_file: Option<PathBuf>,
    pub history_size: usize,
    pub color: bool,
}

impl Default for EditorSettings {
    fn default() -> Self {
        Self {
            hints: true,
            edit_mode: Default::default(),
            history_file: history_path(),
            history_size: DEFAULT_HISTORY_SIZE,
            color: color_enabled(),
        }
    }
}
mod progress;
use std::fs::File;
use std::io;
use std::io::BufRead;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

pub(crate) use commands::table_matches;
use goose_control::split_sql_prefix;
use goose_control::split_sql_statement_ranges;
pub(crate) use helper::first_sql_word;
pub(crate) use helper::CatalogSnapshot;
pub(crate) use progress::ProgressLine;
use rustyline::error::ReadlineError;
use rustyline::history::History;
use rustyline::Editor;

use crate::cli::OutputFormat;
use crate::error::CliError;
use crate::output::RenderOptions;

#[derive(Clone)]
pub(crate) struct ReplSettings {
    pub(crate) render: RenderOptions,
    pub(crate) explain: bool,
    pub(crate) profile: bool,
    pub(crate) timer: bool,
    pub(crate) editor: EditorSettings,
    echo: bool,
}

impl ReplSettings {
    pub(crate) fn report_time(&self, elapsed: Option<f64>) -> exn::Result<(), CliError> {
        if let Some(ms) = elapsed.filter(|_| self.timer) {
            crate::output::stderr_line(format_args!("Time: {ms:.3} ms"))?;
        }
        Ok(())
    }

    pub(crate) fn new(format: OutputFormat, explain: bool, profile: bool, is_tty: bool) -> Self {
        let mut render = RenderOptions::new(format);
        render.max_rows = if is_tty { 40 } else { 0 };
        render.terminal = is_tty;
        Self {
            render,
            explain,
            profile,
            timer: false,
            editor: Default::default(),
            echo: false,
        }
    }
}

pub(crate) fn read_script(path: &Path) -> exn::Result<String, CliError> {
    read_script_input(path, false)
}

pub(crate) fn read_script_input(path: &Path, from_stdin: bool) -> exn::Result<String, CliError> {
    let script = if from_stdin {
        let mut script = String::new();
        io::stdin()
            .lock()
            .read_to_string(&mut script)
            .map(|_| script)
    } else {
        std::fs::read_to_string(path)
    };
    script.map_err(|error| {
        CliError::invalid_arg(format!(
            "Could not read SQL file '{}': {error}",
            path.display()
        ))
        .into()
    })
}

pub(crate) struct Interrupt {
    #[cfg(unix)]
    signal: tokio::signal::unix::Signal,
    #[cfg(windows)]
    signal: tokio::signal::windows::CtrlC,
}

impl Interrupt {
    pub(crate) fn new() -> exn::Result<Self, CliError> {
        let error = |e| CliError::transport(format!("Could not listen for Ctrl-C: {e}"));
        Ok(Self {
            #[cfg(unix)]
            signal: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
                .map_err(error)?,
            #[cfg(windows)]
            signal: tokio::signal::windows::ctrl_c().map_err(error)?,
        })
    }

    pub(crate) async fn drain(&mut self) {
        #[cfg(any(unix, windows))]
        std::future::poll_fn(|cx| {
            use std::task::Poll;
            while let Poll::Ready(Some(())) = self.signal.poll_recv(cx) {}
            Poll::Ready(())
        })
        .await;
    }

    pub(crate) async fn recv(&mut self) -> exn::Result<(), CliError> {
        #[cfg(any(unix, windows))]
        {
            self.signal.recv().await;
            Ok(())
        }
        #[cfg(not(any(unix, windows)))]
        tokio::signal::ctrl_c()
            .await
            .map_err(|e| CliError::transport(format!("Could not listen for Ctrl-C: {e}")).into())
    }
}

pub(crate) fn color_enabled() -> bool {
    goose_ir::GlobalContext::current()
        .env_var_os("NO_COLOR")
        .is_none_or(|value| value.is_empty())
}

fn input_error(error: impl std::fmt::Display) -> CliError {
    CliError::transport(format!("Could not read SQL input: {error}"))
}

pub(crate) fn output_error(error: io::Error) -> CliError {
    CliError::from_output(error)
}

pub(crate) fn run_tty(
    settings: ReplSettings,
    catalog: impl Fn() -> CatalogSnapshot,
    prompt: impl Fn() -> String,
    mut execute: impl FnMut(
        &str,
        &ReplSettings,
        &mut dyn Write,
        &mut Interrupt,
    ) -> exn::Result<Option<f64>, CliError>,
) -> exn::Result<(), CliError> {
    use std::io::IsTerminal;

    use rustyline::config::Configurer;
    let color = io::stdout().is_terminal() && settings.editor.color && color_enabled();
    let config = history::config(color, settings.editor.history_size).map_err(input_error)?;
    let repl_history = history::ReplHistory::with_config(&config);
    let mut editor = Editor::with_history(config, repl_history).map_err(input_error)?;
    editor.set_helper(Some(helper::GooseReplHelper::new(catalog, color)));
    let path = settings.editor.history_file.clone();
    let mut session = Session::new(settings, path);
    if let Some(path) = &session.history_path {
        if let Err(error) = history::load(editor.history_mut(), path) {
            crate::output::stderr_line(format_args!("warning: {}", history::error("load", error)))?;
            session.history_path = None;
        }
    }

    let mut interrupt = Interrupt::new()?;
    let runtime = tokio::runtime::Handle::current();
    let mut run = |sql: &str, mode: &ReplSettings, out: &mut dyn Write| {
        runtime.block_on(interrupt.drain());
        execute(sql, mode, out, &mut interrupt)
    };
    let mut pending = String::new();
    let mut interrupted_empty = false;
    let mut previous_editor = None;
    let result = loop {
        let prefs = &session.settings.editor;
        if previous_editor.as_ref() != Some(prefs) {
            editor.set_edit_mode(prefs.edit_mode.editor());
            editor
                .set_max_history_size(prefs.history_size)
                .map_err(input_error)?;
            let color = prefs.color && color_enabled() && io::stdout().is_terminal();
            editor.set_color_mode(if color {
                rustyline::ColorMode::Enabled
            } else {
                rustyline::ColorMode::Disabled
            });
            if let Some(helper) = editor.helper_mut() {
                helper.hints_enabled = prefs.hints;
                helper.color = color;
            }
            previous_editor = Some(prefs.clone());
        }
        let prompt = if pending.is_empty() {
            prompt()
        } else {
            "   ..> ".to_owned()
        };
        match editor.readline(&prompt) {
            Ok(line) => {
                interrupted_empty = false;
                pending.push_str(&line);
                if !helper::is_complete(&pending) {
                    pending.push('\n');
                    continue;
                }
                let line = std::mem::take(&mut pending);
                if history::should_persist_history(&line) {
                    if let Err(error) = editor.add_history_entry(line.as_str()) {
                        crate::output::stderr_line(format_args!(
                            "warning: {}",
                            history::error("add to", error)
                        ))?;
                    }
                }
                match session.submit(
                    &line,
                    &mut Destination::Stdout,
                    editor.history_mut(),
                    &mut run,
                ) {
                    Ok(true) => break Ok(()),
                    Ok(false) => {}
                    Err(error) if error.is_output_error() => break Err(error),
                    Err(error) if error.is_interrupted() => {
                        Destination::Stdout.message(format_args!("\n"))?;
                    }
                    Err(error) => crate::output::stderr_line(format_args!("error: {error}"))?,
                }
            }
            Err(ReadlineError::Interrupted) => {
                let empty = pending.is_empty() && editor.helper().is_none_or(|h| !h.editing.get());
                pending.clear();
                if empty && interrupted_empty {
                    break Ok(());
                }
                interrupted_empty = empty;
                if let Some(h) = editor.helper() {
                    h.editing.set(false);
                }
            }
            Err(ReadlineError::Eof) => break Ok(()),
            Err(error) => break Err(input_error(error).into()),
        }
    };
    if let Some(path) = &session.history_path {
        if let Err(error) = history::save(editor.history_mut(), path) {
            crate::output::stderr_line(format_args!("warning: {}", history::error("save", error)))?;
        }
    }
    result
}

pub(crate) fn run(
    mut input: impl BufRead,
    mut out: impl Write,
    settings: ReplSettings,
    mut execute: impl FnMut(&str, &ReplSettings, &mut dyn Write) -> exn::Result<Option<f64>, CliError>,
) -> exn::Result<(), CliError> {
    let mut pending = String::new();
    let mut line = String::new();
    let mut session = Session::new(settings, None);
    let config =
        history::config(false, session.settings.editor.history_size).map_err(input_error)?;
    let mut history = history::ReplHistory::with_config(&config);
    let mut first_error = None;
    let mut output = Destination::Stream(&mut out);
    loop {
        line.clear();
        let eof = input.read_line(&mut line).map_err(input_error)? == 0;
        let result = if pending.trim().is_empty() && !eof && commands::is_meta(line.trim()) {
            pending.clear();
            session.submit(line.trim(), &mut output, &mut history, &mut execute)
        } else {
            pending.push_str(&line);
            let mut statements = Vec::new();
            let mut offset = 0;
            if crate::workspace::is_declaration(&pending) {
                offset = helper::declaration_prefix(&pending, eof);
                if offset > 0 {
                    statements.push(pending[..offset].trim().to_owned());
                }
            }
            if offset > 0 || !crate::workspace::is_declaration(&pending) {
                let (sql, consumed) = split_sql_prefix(&pending[offset..], eof);
                statements.extend(sql);
                offset += consumed;
            }
            pending.drain(..offset);
            for sql in statements {
                let result =
                    session.execute_statement(&sql, 0..sql.len(), "SQL", &mut output, &mut execute);
                if let Err(error) = result {
                    if error.is_interrupted() {
                        return Err(error);
                    }
                    record_error(&mut first_error, error)?;
                }
            }
            Ok(false)
        };
        match result {
            Ok(true) => break,
            Ok(false) => {}
            Err(error) => record_error(&mut first_error, error)?,
        }
        if eof {
            break;
        }
    }
    if let Err(error) = out.flush() {
        record_error(&mut first_error, output_error(error).into())?;
    }
    first_error.map_or(Ok(()), Err)
}

fn record_error(
    first: &mut Option<exn::Exn<CliError>>,
    error: exn::Exn<CliError>,
) -> exn::Result<(), CliError> {
    if error.is_output_error() || error.is_interrupted() {
        // A reader that stops early ends the script but does not hide an earlier failure.
        if error.is_broken_pipe() {
            if let Some(reported) = first.take() {
                return Err(reported);
            }
        }
        return Err(error);
    }
    crate::output::stderr_line(format_args!("error: {error}"))?;
    first.get_or_insert_with(|| {
        let mut reported = (*error).clone();
        reported.reported = true;
        error.raise(reported)
    });
    Ok(())
}

enum Destination<'a> {
    Stdout,
    Stream(&'a mut dyn Write),
}

impl Destination<'_> {
    fn with_writer(
        &mut self,
        write: impl FnOnce(&mut dyn Write) -> exn::Result<(), CliError>,
    ) -> exn::Result<(), CliError> {
        match self {
            Self::Stdout => with_buffer(io::stdout().lock(), write),
            Self::Stream(out) => with_buffer(&mut **out, write),
        }
    }

    fn message(&mut self, args: std::fmt::Arguments<'_>) -> exn::Result<(), CliError> {
        self.with_writer(|out| out.write_fmt(args).map_err(|err| output_error(err).into()))
    }
}

fn with_buffer(
    out: impl Write,
    write: impl FnOnce(&mut dyn Write) -> exn::Result<(), CliError>,
) -> exn::Result<(), CliError> {
    let mut out = BufWriter::with_capacity(64 * 1024, out);
    let result = write(&mut out);
    out.flush().map_err(output_error)?;
    result
}

struct OutputFile {
    file: File,
    path: PathBuf,
}

impl OutputFile {
    fn open(value: &str) -> exn::Result<Self, CliError> {
        let path = commands::expand_path(value);
        let file = File::create(&path).map_err(|err| {
            CliError::invalid_arg(format!(
                "Could not open output file '{}': {err}",
                path.display()
            ))
        })?;
        Ok(Self { file, path })
    }
}

struct Session {
    settings: ReplSettings,
    history_path: Option<PathBuf>,
    output: Option<OutputFile>,
    once: Option<OutputFile>,
}

impl Session {
    fn new(settings: ReplSettings, history_path: Option<PathBuf>) -> Self {
        Self {
            settings,
            history_path,
            output: None,
            once: None,
        }
    }

    fn execute(
        &mut self,
        sql: &str,
        table_pattern: Option<&str>,
        output: &mut Destination<'_>,
        execute: &mut impl FnMut(
            &str,
            &ReplSettings,
            &mut dyn Write,
        ) -> exn::Result<Option<f64>, CliError>,
    ) -> exn::Result<(), CliError> {
        let mut once = self.once.take();
        let file = once.as_mut().or(self.output.as_mut());
        let mut mode = self.settings.clone();
        mode.render.table_pattern = table_pattern.map(str::to_owned);
        if file.is_some() {
            mode.render.terminal = false;
        }
        let write = |out: &mut dyn Write| {
            if mode.echo && history::should_persist_history(sql) {
                writeln!(out, "{sql}").map_err(output_error)?;
                out.flush().map_err(output_error)?;
            }
            let elapsed = execute(sql, &mode, out)?;
            mode.report_time(elapsed)
        };
        if let Some(file) = file {
            with_buffer(&mut file.file, write).map_err(|error| {
                if error.is_output_error() {
                    let message = format!("{error} ({})", file.path.display());
                    error.raise(CliError::transport(message))
                } else {
                    error
                }
            })
        } else {
            output.with_writer(write)
        }
    }

    fn execute_statement(
        &mut self,
        source: &str,
        range: std::ops::Range<usize>,
        name: &str,
        output: &mut Destination<'_>,
        execute: &mut impl FnMut(
            &str,
            &ReplSettings,
            &mut dyn Write,
        ) -> exn::Result<Option<f64>, CliError>,
    ) -> exn::Result<(), CliError> {
        let raw = &source[range.clone()];
        let sql = raw.trim();
        let start = range.start + raw.len() - raw.trim_start().len();
        if sql.starts_with('.') {
            exn::bail!(CliError::invalid_arg("Enter a dot command on its own line"));
        }
        self.execute(sql, None, output, execute)
            .map_err(|e| CliError::at_source(e, source, start..start + sql.len(), name))
    }

    fn submit(
        &mut self,
        text: &str,
        output: &mut Destination<'_>,
        history: &mut history::ReplHistory,
        execute: &mut impl FnMut(
            &str,
            &ReplSettings,
            &mut dyn Write,
        ) -> exn::Result<Option<f64>, CliError>,
    ) -> exn::Result<bool, CliError> {
        if !commands::is_meta(text.trim()) {
            let mut first = None;
            let offset = if crate::workspace::is_declaration(text) {
                helper::declaration_prefix(text, true)
            } else {
                0
            };
            if offset > 0 {
                self.execute(text[..offset].trim(), None, output, execute)?;
            }
            for range in split_sql_statement_ranges(&text[offset..]) {
                let range = range.start + offset..range.end + offset;
                if let Err(error) = self.execute_statement(text, range, "SQL", output, execute) {
                    if error.is_interrupted() || error.is_output_error() {
                        return Err(error);
                    }
                    if let Some(previous) = first.replace(error) {
                        crate::output::stderr_line(format_args!("error: {previous}"))?;
                    }
                }
            }
            return first.map_or(Ok(false), Err);
        }
        let (command, value) = commands::parse(text);
        let missing = || CliError::invalid_arg(format!("{command} requires an argument"));
        match command.as_str() {
            ".workspace" | ".settings" | ".connect" => self.execute(text, None, output, execute)?,
            ".quit" => return Ok(true),
            ".help" => output.message(format_args!("{}", commands::help(value)?))?,
            ".tables" => {
                let pattern = commands::unquote(value);
                self.execute("SHOW TABLES", Some(pattern), output, execute)?;
            }
            ".databases" => self.execute("SHOW DATABASES", None, output, execute)?,
            ".schema" if value.is_empty() => self.execute("SHOW TABLES", None, output, execute)?,
            ".schema" | ".describe" | ".summarize" => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                let table = commands::quote_table(value)?;
                let sql = if command == ".summarize" {
                    "SUMMARIZE"
                } else {
                    "DESCRIBE"
                };
                self.execute(&format!("{sql} {table}"), None, output, execute)?;
            }
            ".mode" if value.is_empty() => {
                output.message(format_args!("{}\n", self.settings.render.format.name()))?
            }
            ".mode" => self.settings.render.format = OutputFormat::parse(value)?,
            ".maxrows" if value.is_empty() => {
                output.message(format_args!("{}\n", self.settings.render.max_rows))?
            }
            ".maxrows" => {
                self.settings.render.max_rows = parse_limit(value, &["off", "unlimited"])?
            }
            ".width" if value.is_empty() => {
                if self.settings.render.max_width == 0 {
                    output.message(format_args!("auto\n"))?;
                } else {
                    output.message(format_args!("{}\n", self.settings.render.max_width))?;
                }
            }
            ".width" => self.settings.render.max_width = parse_limit(value, &["auto"])?,
            ".nullvalue" if value.is_empty() => {
                output.message(format_args!("{}\n", self.settings.render.human_null()))?
            }
            ".nullvalue" => {
                self.settings.render.null_value = Some(commands::unquote(value).to_owned())
            }
            ".headers" => toggle(value, &mut self.settings.render.headers, output)?,
            ".set" => {
                let (key, raw) = value.split_once(|c:char|c=='=' || c.is_whitespace())
                    .ok_or_else(|| CliError::invalid_arg("Usage: .set history_hints|edit_mode|history_file|history_size|format|timing|color VALUE"))?;
                let raw = raw.trim_start();
                let value = commands::unquote(raw.strip_prefix('=').unwrap_or(raw).trim());
                match key.trim() {
                    "format" => self.settings.render.format = OutputFormat::parse(value)?,
                    "timing" => toggle(value, &mut self.settings.timer, output)?,
                    "color" => {
                        toggle(value, &mut self.settings.editor.color, output)?;
                        self.settings.editor.color &= color_enabled();
                        self.settings.render.color = self.settings.editor.color;
                    }
                    "history_hints" => toggle(value, &mut self.settings.editor.hints, output)?,
                    "edit_mode" => {
                        self.settings.editor.edit_mode = crate::config::EditMode::parse(value)?;
                    }
                    "history_size" => {
                        let size = parse_limit(value, &[])?;
                        history.set_max_len(size).map_err(input_error)?;
                        self.settings.editor.history_size = size;
                    }
                    "history_file" if self.settings.render.terminal && !value.is_empty() => {
                        let path = std::path::absolute(commands::expand_path(value))
                            .map_err(input_error)?;
                        if self.history_path.as_ref() != Some(&path) {
                            let config = history::config(false, self.settings.editor.history_size)
                                .map_err(input_error)?;
                            let mut next = history::ReplHistory::with_config(&config);
                            history::load(&mut next, &path)
                                .map_err(|e| history::error("load", e))?;
                            if let Some(old) = &self.history_path {
                                history::save(history, old)
                                    .map_err(|e| history::error("save", e))?;
                            }
                            *history = next;
                            self.settings.editor.history_file = Some(path.clone());
                            self.history_path = Some(path);
                        }
                    }
                    "history_file" => exn::bail!(CliError::invalid_arg(
                        "history_file requires an interactive terminal and a path"
                    )),
                    _ => exn::bail!(CliError::invalid_arg(format!(
                        "Unknown REPL setting '{key}'"
                    ))),
                }
            }
            ".timer" => toggle(value, &mut self.settings.timer, output)?,
            ".profile" if value.split_whitespace().next() == Some("--export") => {
                let args = value.trim_start()["--export".len()..].trim();
                let (path, no_sql) = if args.split_whitespace().next() == Some("--no-sql") {
                    (args["--no-sql".len()..].trim_start(), true)
                } else if args.split_whitespace().last() == Some("--no-sql") {
                    (args[..args.len() - "--no-sql".len()].trim_end(), true)
                } else {
                    (args, false)
                };
                if commands::unquote(path).is_empty() {
                    exn::bail!(CliError::invalid_arg(
                        ".profile --export requires a file path"
                    ));
                }
                let path = commands::expand_path(path);
                crate::profile::export::validate_html_path(&path).map_err(CliError::invalid_arg)?;
                self.settings.render.no_sql = no_sql;
                self.settings.render.profile_export = Some(path);
                self.settings.profile = true;
            }
            ".profile" => {
                toggle(value, &mut self.settings.profile, output)?;
                if !self.settings.profile {
                    self.settings.render.profile_export = None;
                    self.settings.render.no_sql = false;
                }
            }
            ".explain" => toggle(value, &mut self.settings.explain, output)?,
            ".echo" => toggle(value, &mut self.settings.echo, output)?,
            ".output" if value.is_empty() => {
                if let Some(file) = &self.output {
                    output.message(format_args!("{}\n", file.path.display()))?;
                } else {
                    output.message(format_args!("stdout\n"))?;
                }
            }
            ".output" if value.eq_ignore_ascii_case("stdout") => self.output = None,
            ".output" => self.output = Some(OutputFile::open(value)?),
            ".once" if !value.is_empty() => self.once = Some(OutputFile::open(value)?),
            ".history" if value.eq_ignore_ascii_case("clear") => {
                history::clear(history, self.history_path.as_deref())
                    .map_err(|e| history::error("clear", e))?;
            }
            ".history" => {
                let count = if value.is_empty() {
                    20
                } else {
                    parse_limit(value, &[])?
                };
                let start = history.len().saturating_sub(count);
                output.with_writer(|out| {
                    for (index, entry) in history.iter().enumerate().skip(start) {
                        writeln!(out, "{:>4}  {entry}", index + 1).map_err(output_error)?;
                    }
                    Ok(())
                })?;
            }
            ".cd" => {
                let path = if value.is_empty() {
                    goose_ir::GlobalContext::current()
                        .home_dir()
                        .ok_or_else(|| CliError::invalid_arg("Home directory is unavailable"))?
                } else {
                    commands::expand_path(value)
                };
                std::env::set_current_dir(&path).map_err(|err| {
                    CliError::invalid_arg(format!(
                        "Could not change directory to '{}': {err}",
                        path.display()
                    ))
                })?;
            }
            ".read" if !value.is_empty() => {
                let path = commands::expand_path(value);
                let script = read_script(&path)?;
                for range in split_sql_statement_ranges(&script) {
                    self.execute_statement(
                        &script,
                        range,
                        &path.to_string_lossy(),
                        output,
                        execute,
                    )?;
                }
            }
            ".clear" => {
                if self.settings.render.terminal {
                    output.message(format_args!("\x1b[2J\x1b[H"))?;
                }
            }
            ".read" | ".once" => return Err(missing().into()),
            _ => return Err(CliError::invalid_arg(format!("Unknown command '{command}'")).into()),
        }
        Ok(false)
    }
}

fn toggle(value: &str, flag: &mut bool, output: &mut Destination<'_>) -> exn::Result<(), CliError> {
    if value.is_empty() {
        return output.message(format_args!("{}\n", if *flag { "on" } else { "off" }));
    }
    *flag = match value.to_ascii_lowercase().as_str() {
        "on" | "true" => true,
        "off" | "false" => false,
        _ => return Err(CliError::invalid_arg("Expected 'on' or 'off'").into()),
    };
    Ok(())
}

fn parse_limit(value: &str, aliases: &[&str]) -> exn::Result<usize, CliError> {
    if aliases
        .iter()
        .any(|alias| value.eq_ignore_ascii_case(alias))
    {
        return Ok(0);
    }
    value
        .parse()
        .map_err(|_| CliError::invalid_arg("Expected a nonnegative integer").into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repl_stops_on_output_errors_and_preserves_the_error_kind() {
        for kind in [
            std::io::ErrorKind::BrokenPipe,
            std::io::ErrorKind::StorageFull,
        ] {
            let mut queries = 0;
            let err = run(
                &b"SELECT 1; SELECT 2;\n"[..],
                Vec::new(),
                ReplSettings::new(OutputFormat::Table, false, false, false),
                |_, _, _| {
                    queries += 1;
                    Err(output_error(std::io::Error::from(kind)).into())
                },
            )
            .unwrap_err();
            assert_eq!(queries, 1);
            assert!(err.is_output_error());
            assert_eq!(err.is_broken_pipe(), kind == std::io::ErrorKind::BrokenPipe);
            assert!(err.message.contains("Could not write output"));
        }
    }

    #[test]
    fn file_output_failure_allows_later_statements_to_use_stdout() {
        let path = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::write(&path, b"existing").unwrap();
        let mut session = Session::new(
            ReplSettings::new(OutputFormat::Table, false, false, true),
            None,
        );
        session.once = Some(OutputFile {
            file: File::open(&path).unwrap(),
            path: path.clone(),
        });
        let mut bytes = Vec::new();
        let mut output = Destination::Stream(&mut bytes);
        let mut execute = |sql: &str, _: &ReplSettings, out: &mut dyn Write| {
            writeln!(out, "{sql}").map_err(output_error)?;
            Ok(None)
        };

        let err = session
            .execute("SELECT 1", None, &mut output, &mut execute)
            .unwrap_err();
        assert!(!err.is_output_error());
        assert!(err.message.contains(&*path.to_string_lossy()));
        session
            .execute("SELECT 2", None, &mut output, &mut execute)
            .unwrap();
        assert_eq!(bytes, b"SELECT 2\n");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn piped_repl_flushes_sql_and_supports_mode_timer_and_read() {
        let path = std::env::temp_dir().join(format!("{}.sql", goose_io::new_run_id()));
        std::fs::write(&path, "SELECT 7; SELECT 'from file'").unwrap();
        let input = format!(
            ".mode csv\n.timer on\n.read {}\nSELECT ';'; SELECT 2; /*\ncomment ; */ SELECT 3",
            path.display()
        );
        let mut out = Vec::new();
        let mut seen = Vec::new();
        run(
            input.as_bytes(),
            &mut out,
            ReplSettings::new(OutputFormat::Table, false, false, false),
            |sql, mode, _| {
                assert_eq!(mode.render.format, OutputFormat::Csv);
                seen.push(sql.to_owned());
                Ok(Some(1.25))
            },
        )
        .unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(
            seen,
            [
                "SELECT 7",
                "SELECT 'from file'",
                "SELECT ';'",
                "SELECT 2",
                "/*\ncomment ; */ SELECT 3"
            ]
        );
        assert!(out.is_empty());
    }

    #[test]
    fn piped_failure_is_kept_when_the_reader_closes_later() {
        let mut seen = Vec::new();
        let err = run(
            &b"SELECT bad;\nSELECT 2;\nSELECT 3;\n"[..],
            Vec::new(),
            ReplSettings::new(OutputFormat::Table, false, false, false),
            |sql, _, _| {
                seen.push(sql.to_owned());
                if sql == "SELECT bad" {
                    return Err(CliError::invalid_arg("bad query").into());
                }
                Err(output_error(std::io::Error::from(std::io::ErrorKind::BrokenPipe)).into())
            },
        )
        .unwrap_err();
        assert_eq!(seen, ["SELECT bad", "SELECT 2"]);
        assert!(!err.is_broken_pipe());
        assert!(err.reported);
        assert!(err.message.contains("bad query"), "{}", err.message);
    }

    #[test]
    fn piped_declarations_and_sql_on_one_line_run_separately() {
        let input = "use sample.tpch; SELECT 1; SELECT 2;\n\
                     set timezone = 'UTC'; mount m directory \"/x\" {\n\
                     read_only = true\n\
                     }; SELECT 3\n";
        let mut seen = Vec::new();
        run(
            input.as_bytes(),
            Vec::new(),
            ReplSettings::new(OutputFormat::Table, false, false, false),
            |sql, _, _| {
                seen.push(sql.to_owned());
                Ok(None)
            },
        )
        .unwrap();
        assert_eq!(
            seen,
            [
                "use sample.tpch;",
                "SELECT 1",
                "SELECT 2",
                "set timezone = 'UTC'; mount m directory \"/x\" {\nread_only = true\n};",
                "SELECT 3",
            ]
        );
        assert!(helper::is_complete("use db; SELECT 1;"));
        assert!(!helper::is_complete("use db; SELECT 1"));
        assert!(!helper::is_complete("use db; mount m directory \"/x\" {"));
        assert!(helper::is_complete("set a = \"x;y\""));
        assert_eq!(helper::declaration_prefix("use db; SELECT ';'", false), 7);
        assert_eq!(
            helper::declaration_prefix("set a = \"x;y\"; use b;", false),
            21
        );
    }

    #[test]
    fn interruption_in_a_piped_catalog_command_stops_the_script() {
        let mut seen = Vec::new();
        let error = run(
            &b".tables\nSELECT 2;"[..],
            Vec::new(),
            ReplSettings::new(OutputFormat::Table, false, false, false),
            |sql, _, _| {
                seen.push(sql.to_owned());
                Err(CliError::interrupted().into())
            },
        )
        .unwrap_err();
        assert!(error.is_interrupted());
        assert_eq!(seen, ["SHOW TABLES"]);
    }

    #[test]
    fn piped_errors_are_reported_after_reading_remaining_input() {
        let mut seen = Vec::new();
        let result = run(
            &b".unknown\nSELECT bad; SELECT ok"[..],
            Vec::new(),
            ReplSettings::new(OutputFormat::Table, false, false, false),
            |sql, _, _| {
                seen.push(sql.to_owned());
                if sql == "SELECT bad" {
                    return Err(CliError::invalid_arg("bad query").into());
                }
                Ok(None)
            },
        );
        assert!(result.is_err());
        assert_eq!(seen, ["SELECT bad", "SELECT ok"]);
    }

    #[test]
    fn workspace_input_and_help_groups() {
        let help = commands::help("").unwrap();
        let (catalog, rest) = help.split_once("\nDisplay\n").unwrap();
        let (display, session) = rest.split_once("\nSession\n").unwrap();
        assert!(
            catalog.contains(".summarize")
                && display.contains(".echo")
                && session.contains(".quit")
        );
        let dsl = r#"# initial settings
secret demo bearer {
  // a closing } in a comment
  token = "a\"b};"
}"#;
        assert!(!helper::is_complete(dsl.trim_end_matches('}')));
        assert!(helper::is_complete(dsl));
        let mut received = Vec::new();
        run(
            dsl.as_bytes(),
            Vec::new(),
            ReplSettings::new(crate::cli::OutputFormat::Table, false, false, false),
            |input, _, _| {
                received.push(input.to_owned());
                Ok(None)
            },
        )
        .unwrap();
        assert_eq!(received, [dsl]);
    }

    #[test]
    fn echo_flushes_sql_before_execution_writes_to_stderr() {
        #[derive(Clone)]
        struct SharedSink(std::sync::Arc<parking_lot::Mutex<Vec<u8>>>);
        impl Write for SharedSink {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.0.lock().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let sink = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut settings = ReplSettings::new(OutputFormat::Table, false, false, false);
        settings.echo = true;
        run(
            &b"SELECT 42;\n"[..],
            SharedSink(sink.clone()),
            settings,
            |sql, _, out| {
                let flushed = String::from_utf8(sink.lock().clone()).unwrap();
                assert_eq!(flushed, "SELECT 42\n");
                writeln!(out, "ok:{sql}").map_err(output_error)?;
                Ok(None)
            },
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(sink.lock().clone()).unwrap(),
            "SELECT 42\nok:SELECT 42\n"
        );
    }
}
