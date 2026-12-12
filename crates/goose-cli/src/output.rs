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

//! Buffered result formatting for local and remote SQL commands.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::fmt::Write as _;
use std::io;
use std::io::Write;

use goose_control::ProfileNodeDto;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::VariantRef;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;
use unicode_width::UnicodeWidthChar as _;
use unicode_width::UnicodeWidthStr as _;

use crate::cli::OutputFormat;

fn scaled_count(value: u64, base: u64, units: &[&str]) -> String {
    let mut divisor = 1;
    let mut unit = units[0];
    for next in &units[1..] {
        if value / divisor < base {
            break;
        }
        divisor *= base;
        unit = next;
    }
    if divisor == 1 {
        format!("{value}{unit}")
    } else {
        format!("{:.1}{unit}", value as f64 / divisor as f64)
    }
}

pub(crate) fn bytes(value: u64) -> String {
    scaled_count(
        value,
        1024,
        &[" B", " KiB", " MiB", " GiB", " TiB", " PiB", " EiB"],
    )
}

pub(crate) fn memory_limit(limit: Option<usize>) -> String {
    limit.map_or_else(|| "unlimited".to_owned(), |n| bytes(n as u64))
}

#[derive(Clone)]
pub(crate) struct RenderOptions {
    pub(crate) no_sql: bool,
    pub(crate) profile_export: Option<std::path::PathBuf>,
    pub(crate) format: OutputFormat,
    pub(crate) max_rows: usize,
    pub(crate) max_width: usize,
    pub(crate) headers: bool,
    pub(crate) terminal: bool,
    pub(crate) color: bool,
    pub(crate) null_value: Option<String>,
    pub(crate) table_pattern: Option<String>,
}

impl RenderOptions {
    pub(crate) fn export_profile(
        &self,
        result: &QueryOutput,
        sql: &str,
        enabled: bool,
    ) -> io::Result<()> {
        if let Some(path) = self.profile_export.as_deref().filter(|_| enabled) {
            crate::profile::export::operator_report(path, result, sql, self.no_sql)?;
        }
        Ok(())
    }

    pub(crate) fn new(format: OutputFormat) -> Self {
        Self {
            profile_export: None,
            no_sql: false,
            format,
            max_rows: 0,
            max_width: 0,
            headers: true,
            terminal: false,
            color: true,
            null_value: None,
            table_pattern: None,
        }
    }

    pub(crate) fn human_null(&self) -> &str {
        self.null_value.as_deref().unwrap_or("NULL")
    }

    pub(crate) fn delimited_null(&self) -> &str {
        self.null_value.as_deref().unwrap_or("")
    }
}

pub(crate) struct HumanRows<'a> {
    batches: &'a [RowVector],
    limit: usize,
    head: Vec<Vec<Option<String>>>,
    tail: VecDeque<Vec<Option<String>>>,
    total: usize,
}

impl<'a> HumanRows<'a> {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            batches: &[],
            limit,
            head: Vec::new(),
            tail: VecDeque::new(),
            total: 0,
        }
    }

    #[cfg(test)]
    fn push(&mut self, row: impl FnOnce() -> Vec<Option<String>>) {
        self.total += 1;
        if self.limit == 0 || self.head.len() < self.limit.div_ceil(2) {
            self.head.push(row());
        } else {
            let tail_limit = self.limit / 2;
            if tail_limit == 0 {
                return;
            }
            if self.tail.len() == tail_limit {
                self.tail.pop_front();
            }
            self.tail.push_back(row());
        }
    }

    fn from_batches(batches: &'a [RowVector], limit: usize) -> Self {
        let total = batches.iter().map(RowVector::active_rows).sum();
        Self {
            batches,
            total,
            ..Self::new(limit)
        }
    }

    fn shown(&self) -> usize {
        if self.limit == 0 {
            self.total
        } else {
            self.total.min(self.limit)
        }
    }

    fn display(&self) -> impl Iterator<Item = Option<HumanRow<'_>>> {
        let shown = self.shown();
        let elided = shown < self.total;
        let (local_head, local_tail) = if self.batches.is_empty() {
            (0, 0)
        } else if elided {
            (shown.div_ceil(2), shown / 2)
        } else {
            (shown, 0)
        };
        let local = || {
            self.batches
                .iter()
                .flat_map(|batch| rows(batch).map(move |row| Some(HumanRow::Local(batch, row))))
        };
        self.head
            .iter()
            .map(|row| Some(HumanRow::Remote(row)))
            .chain(local().take(local_head))
            .chain(elided.then_some(None))
            .chain(self.tail.iter().map(|row| Some(HumanRow::Remote(row))))
            .chain(local().skip(self.total - local_tail).take(local_tail))
    }
}

enum HumanRow<'a> {
    Local(&'a RowVector, usize),
    Remote(&'a [Option<String>]),
}

impl HumanRow<'_> {
    fn cell(&self, index: usize) -> Cell<'_> {
        match self {
            Self::Local(batch, row) => cell(&batch.columns[index], *row),
            Self::Remote(row) => row
                .get(index)
                .and_then(Option::as_deref)
                .map_or(Cell::Null, Cell::Text),
        }
    }
}

pub(crate) fn stdout_line(
    args: std::fmt::Arguments<'_>,
) -> exn::Result<(), crate::error::CliError> {
    let mut out = io::stdout().lock();
    writeln!(out, "{args}").map_err(crate::repl::output_error)?;
    out.flush().map_err(crate::repl::output_error)?;
    Ok(())
}

pub(crate) fn stderr_line(
    args: std::fmt::Arguments<'_>,
) -> exn::Result<(), crate::error::CliError> {
    let mut err = io::stderr().lock();
    writeln!(err, "{args}").map_err(crate::repl::output_error)?;
    err.flush().map_err(crate::repl::output_error)?;
    Ok(())
}

enum Cell<'a> {
    Value(ScalarValue),
    Text(&'a str),
    Variant(VariantRef<'a>),
    Null,
}

fn cell(mut vector: &Vector, mut row: usize) -> Cell<'_> {
    loop {
        match vector {
            Vector::Dictionary(dictionary) => {
                if dictionary
                    .nulls
                    .as_ref()
                    .is_some_and(|mask| !mask.is_set(row))
                {
                    return Cell::Null;
                }
                row = dictionary.indices[row] as usize;
                vector = &dictionary.values;
            }
            Vector::Constant(constant) => {
                return match &constant.value {
                    ScalarValue::Utf8(text) => Cell::Text(text),
                    ScalarValue::Variant(value) => Cell::Variant(value.as_ref()),
                    ScalarValue::Null(_) => Cell::Null,
                    value => Cell::Value(value.clone()),
                };
            }
            Vector::Flat(flat) if flat.is_null(row) => return Cell::Null,
            Vector::Flat(FlatVector::Utf8 { views, buffers, .. }) => {
                return Cell::Text(views[row].as_str(buffers));
            }
            Vector::Flat(FlatVector::Variant { slices, arena, .. }) => {
                return Cell::Variant(slices[row].as_variant(arena.as_slice()));
            }
            Vector::Flat(flat) => return Cell::Value(flat.get_scalar(row)),
        }
    }
}

fn rows(batch: &RowVector) -> impl Iterator<Item = usize> + '_ {
    (0..batch.num_rows).filter(|&row| {
        batch
            .selection
            .as_ref()
            .is_none_or(|mask| mask.is_selected(row))
    })
}

fn format_number_or_date(value: &ScalarValue, scratch: &mut String) {
    match value {
        ScalarValue::Date32(days) => {
            let (year, month, day) = goose_ir::civil_from_days(*days);
            write!(scratch, "{year:04}-{month:02}-{day:02}").expect("write to String");
        }
        ScalarValue::Decimal128(value, _, scale) => {
            if *value < 0 {
                scratch.push('-');
            }
            let n = value.unsigned_abs();
            if *scale <= 0 {
                write!(scratch, "{n}").expect("write to String");
                scratch.extend(std::iter::repeat_n('0', usize::from(scale.unsigned_abs())));
            } else {
                let scale = *scale as usize;
                let base = 10u128.pow(scale as u32);
                write!(scratch, "{}.{:0scale$}", n / base, n % base).expect("write to String");
            }
        }
        value => write!(scratch, "{value}").expect("write to String"),
    }
}

fn cell_text<'a>(value: Cell<'a>, scratch: &'a mut String, null: &'a str) -> &'a str {
    scratch.clear();
    match value {
        Cell::Text(text) => text,
        Cell::Null => null,
        Cell::Variant(value) => {
            value.write_json(scratch);
            scratch
        }
        Cell::Value(value) => {
            format_number_or_date(&value, scratch);
            scratch
        }
    }
}

fn write_csv_cell(out: &mut dyn Write, s: &str) -> io::Result<()> {
    if !s.bytes().any(|b| matches!(b, b',' | b'"' | b'\r' | b'\n')) {
        return out.write_all(s.as_bytes());
    }
    out.write_all(b"\"")?;
    for (i, part) in s.split('"').enumerate() {
        if i != 0 {
            out.write_all(b"\"\"")?;
        }
        out.write_all(part.as_bytes())?;
    }
    out.write_all(b"\"")
}

pub(crate) fn write_delimited_cell(
    out: &mut dyn Write,
    text: &str,
    format: OutputFormat,
) -> io::Result<()> {
    if format == OutputFormat::Csv {
        return write_csv_cell(out, text);
    }
    let mut start = 0;
    for (index, byte) in text.bytes().enumerate() {
        let escaped: &[u8] = match byte {
            b'\t' => b"\\t",
            b'\r' => b"\\r",
            b'\n' => b"\\n",
            b'\\' => b"\\\\",
            _ => continue,
        };
        out.write_all(&text.as_bytes()[start..index])?;
        out.write_all(escaped)?;
        start = index + 1;
    }
    out.write_all(&text.as_bytes()[start..])
}

pub(crate) fn delimiter(format: OutputFormat) -> &'static [u8] {
    if format == OutputFormat::Tsv {
        b"\t"
    } else {
        b","
    }
}

fn validate_batch_widths(schema: &Schema, batches: &[RowVector]) -> io::Result<()> {
    if batches
        .iter()
        .any(|batch| batch.columns.len() != schema.fields.len())
    {
        return Err(io::Error::other(
            "Result batch column count does not match output schema",
        ));
    }
    Ok(())
}

fn print_delimited(
    out: &mut dyn Write,
    schema: &Schema,
    batches: &[RowVector],
    options: &RenderOptions,
) -> io::Result<()> {
    if options.headers {
        for (i, field) in schema.fields.iter().enumerate() {
            if i > 0 {
                out.write_all(delimiter(options.format))?;
            }
            write_delimited_cell(out, &field.name, options.format)?;
        }
        out.write_all(b"\n")?;
    }
    let mut scratch = String::new();
    for batch in batches {
        for row in rows(batch) {
            for (i, col) in batch.columns.iter().enumerate() {
                if i > 0 {
                    out.write_all(delimiter(options.format))?;
                }
                write_delimited_cell(
                    out,
                    cell_text(cell(col, row), &mut scratch, options.delimited_null()),
                    options.format,
                )?;
            }
            out.write_all(b"\n")?;
        }
    }
    Ok(())
}

fn write_json_cell(out: &mut dyn Write, value: Cell<'_>, scratch: &mut String) -> io::Result<()> {
    fn json_float(out: &mut dyn Write, v: f64) -> io::Result<()> {
        if v.is_finite() {
            serde_json::to_writer(out, &v)?;
        } else if v.is_nan() {
            out.write_all(b"\"NaN\"")?;
        } else if v.is_sign_negative() {
            out.write_all(b"\"-Infinity\"")?;
        } else {
            out.write_all(b"\"Infinity\"")?;
        }
        Ok(())
    }
    match value {
        Cell::Text(text) => serde_json::to_writer(out, text)?,
        Cell::Variant(value) => {
            scratch.clear();
            value.write_json(scratch);
            out.write_all(scratch.as_bytes())?;
        }
        Cell::Null => out.write_all(b"null")?,
        Cell::Value(value) => match value {
            ScalarValue::Boolean(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Int32(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Int8(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Int16(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::UInt8(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::UInt16(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::UInt32(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::UInt64(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Binary(_) => serde_json::to_writer(out, &value.to_string())?,
            ScalarValue::Int64(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Float32(v) => json_float(out, f64::from(v))?,
            ScalarValue::Float64(v) => json_float(out, v)?,
            ScalarValue::Date32(_)
            | ScalarValue::TimestampMicros(_)
            | ScalarValue::Decimal128(..) => {
                scratch.clear();
                format_number_or_date(&value, scratch);
                serde_json::to_writer(out, scratch)?;
            }
            _ => unreachable!("cell borrows variable-length values"),
        },
    }
    Ok(())
}

pub(crate) fn print_jsonl(
    out: &mut dyn Write,
    schema: &Schema,
    batches: &[RowVector],
) -> io::Result<()> {
    validate_batch_widths(schema, batches)?;
    let fields: BTreeMap<_, _> = schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name.as_str(), i))
        .collect();
    let mut scratch = String::new();
    for batch in batches {
        for row in rows(batch) {
            out.write_all(b"{")?;
            for (pos, (name, &col)) in fields.iter().enumerate() {
                if pos > 0 {
                    out.write_all(b",")?;
                }
                serde_json::to_writer(&mut *out, name)?;
                out.write_all(b":")?;
                write_json_cell(out, cell(&batch.columns[col], row), &mut scratch)?;
            }
            out.write_all(b"}\n")?;
        }
    }
    Ok(())
}

pub(crate) struct OutputColumn {
    name: String,
    label: String,
    numeric: bool,
}

impl OutputColumn {
    pub(crate) fn new(name: &str, data_type: &str) -> Self {
        let label = match data_type {
            "BOOLEAN" => "bool".to_owned(),
            "UTF8" => "varchar".to_owned(),
            value => value.to_ascii_lowercase(),
        };
        let numeric = ["int", "uint", "float", "decimal"]
            .iter()
            .any(|prefix| label.starts_with(prefix));
        Self {
            name: name.to_owned(),
            label,
            numeric,
        }
    }
}

#[derive(Clone, Copy)]
struct LayoutColumn {
    source: Option<usize>,
    width: usize,
}

fn layout(widths: &[usize], limit: usize, minimum: usize) -> Vec<LayoutColumn> {
    // Every cell takes two spaces and one separator in addition to its content.
    let count = widths
        .len()
        .min((limit.saturating_sub(1) / (minimum + 3)).max(1));
    let mut columns: Vec<_> = (0..count)
        .map(|index| {
            let source = if count == widths.len() || index < count / 2 {
                Some(index)
            } else if index == count / 2 {
                None
            } else {
                Some(widths.len() - (count - index))
            };
            let width = source.map_or(minimum, |index| widths[index].max(minimum));
            LayoutColumn { source, width }
        })
        .collect();
    if count == 0 {
        return columns;
    }
    if count == 1 && columns[0].source.is_none() {
        columns[0] = LayoutColumn {
            source: Some(0),
            width: widths[0].max(minimum),
        };
    }
    let budget = limit.saturating_sub(count * 3 + 1);
    let total: usize = columns.iter().map(|column| column.width).sum();
    if total <= budget {
        return columns;
    }
    let minimum = minimum.min(budget / count).max(1);
    let surplus = budget.saturating_sub(minimum * count);
    let desired = total.saturating_sub(minimum * count);
    if desired == 0 {
        return columns;
    }
    let mut left = surplus;
    let mut remainder = 0;
    for column in &mut columns {
        let share = (column.width - minimum) as u128 * surplus as u128 + remainder;
        let extra = (share / desired as u128) as usize;
        remainder = share % desired as u128;
        column.width = minimum + extra;
        left -= extra;
    }
    debug_assert_eq!(left, 0);
    columns
}

fn terminal_width(options: &RenderOptions) -> usize {
    if options.max_width != 0 {
        return options.max_width;
    }
    if !options.terminal && options.format == OutputFormat::Table {
        // Preserve complete values in the default format for scripts and redirected output.
        return usize::MAX;
    }
    tty_columns(options.terminal, false, 120)
}

pub(crate) fn tty_columns(tty: bool, stderr: bool, fallback: usize) -> usize {
    #[cfg(not(unix))]
    let _ = (tty, stderr);
    #[cfg(unix)]
    if tty {
        let mut size = libc::winsize {
            ws_row: 0,
            ws_col: 0,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // SAFETY: TIOCGWINSZ writes a winsize to the valid, initialized pointer.
        if unsafe {
            libc::ioctl(
                if stderr {
                    libc::STDERR_FILENO
                } else {
                    libc::STDOUT_FILENO
                },
                libc::TIOCGWINSZ,
                &mut size,
            )
        } == 0
            && size.ws_col != 0
        {
            return usize::from(size.ws_col);
        }
    }
    goose_ir::GlobalContext::current()
        .env_var("COLUMNS")
        .and_then(|width| width.parse::<usize>().ok())
        .filter(|width| *width > 0)
        .unwrap_or(fallback)
}

fn display_text(text: &str, markdown: bool) -> std::borrow::Cow<'_, str> {
    if !text
        .chars()
        .any(|ch| ch.is_control() || (markdown && matches!(ch, '|' | '\\')))
    {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            ch if ch.is_control() => escaped.extend(ch.escape_default()),
            '|' | '\\' if markdown => {
                escaped.push('\\');
                escaped.push(ch);
            }
            ch => escaped.push(ch),
        }
    }
    std::borrow::Cow::Owned(escaped)
}

fn clipped(text: &str, width: usize, markdown: bool) -> (&str, &'static str, usize) {
    let length = text.width();
    if length <= width {
        return (text, "", width - length);
    }
    let mut end = if text.is_ascii() {
        width.saturating_sub(1)
    } else {
        let mut end = 0;
        let mut after_joiner = false;
        for (index, ch) in text.char_indices() {
            let continues_cell =
                after_joiner || ch.width() == Some(0) || matches!(ch, '\u{1f3fb}'..='\u{1f3ff}');
            after_joiner = ch == '\u{200d}';
            if continues_cell {
                continue;
            }
            // Measure completed prefixes so selectors and joined emoji count as rendered.
            if text[..index].width() >= width {
                break;
            }
            end = index;
        }
        end
    };
    if markdown
        && text[..end]
            .bytes()
            .rev()
            .take_while(|&b| b == b'\\')
            .count()
            % 2
            != 0
    {
        end -= 1;
    }
    let shown = &text[..end];
    (shown, "…", width.saturating_sub(shown.width() + 1))
}

fn write_grid_row<'a>(
    out: &mut dyn Write,
    layout: &[LayoutColumn],
    format: OutputFormat,
    scratch: &mut String,
    mut value: impl FnMut(Option<usize>) -> (Cell<'a>, bool, &'static str),
) -> io::Result<()> {
    let border = if format == OutputFormat::Box {
        "│"
    } else {
        "|"
    };
    for column in layout {
        let (text, right, style) = value(column.source);
        let markdown = format == OutputFormat::Markdown;
        let escaped = display_text(cell_text(text, scratch, ""), markdown);
        let (shown, ellipsis, pad) = clipped(&escaped, column.width, markdown);
        write!(out, "{border} ")?;
        if right {
            write!(out, "{:pad$}", "")?;
        }
        let reset = if style.is_empty() { "" } else { "\x1b[0m" };
        write!(out, "{style}{shown}{ellipsis}{reset}")?;
        if !right {
            write!(out, "{:pad$}", "")?;
        }
        out.write_all(b" ")?;
    }
    writeln!(out, "{border}")
}

fn grid_rule(
    out: &mut dyn Write,
    columns: &[LayoutColumn],
    (left, joint, right, rule): (&str, &str, &str, &str),
) -> io::Result<()> {
    write!(out, "{left}")?;
    for (i, column) in columns.iter().enumerate() {
        if i != 0 {
            write!(out, "{joint}")?;
        }
        for _ in 0..column.width + 2 {
            write!(out, "{rule}")?;
        }
    }
    writeln!(out, "{right}")
}

pub(crate) fn render_human(
    out: &mut dyn Write,
    columns: &[OutputColumn],
    result: &HumanRows<'_>,
    options: &RenderOptions,
    wall_ms: Option<f64>,
) -> io::Result<()> {
    let format = options.format;
    let is_box = format == OutputFormat::Box;
    let markdown = format == OutputFormat::Markdown;
    let limit = terminal_width(options);
    let color = options.terminal && options.color && !markdown && crate::repl::color_enabled();
    let bold = if color { "\x1b[1m" } else { "" };
    let dim = if color { "\x1b[2m" } else { "" };
    let null = options.human_null();
    let mut scratch = String::new();
    if format == OutputFormat::Line {
        for (index, row) in result.display().enumerate() {
            if index != 0 {
                writeln!(out)?;
            }
            let Some(row) = row else {
                writeln!(out, "·")?;
                continue;
            };
            for (i, column) in columns.iter().enumerate() {
                let label = display_text(&column.name, false);
                let value = display_text(cell_text(row.cell(i), &mut scratch, null), false);
                if options.headers {
                    writeln!(out, "{label} = {value}")?;
                } else {
                    writeln!(out, "{value}")?;
                }
            }
        }
        return Ok(());
    }

    let minimum = if markdown && options.headers { 4 } else { 1 };
    if limit < minimum + 4 {
        // There are too few columns for even one cell with its borders and padding.
        return writeln!(out, "…");
    }
    let mut widths: Vec<_> = columns
        .iter()
        .map(|column| {
            if options.headers {
                let name = display_text(&column.name, markdown).width();
                if is_box {
                    name.max(column.label.width())
                } else {
                    name
                }
            } else {
                minimum
            }
        })
        .collect();
    for row in result.display().flatten() {
        for (index, width) in widths.iter_mut().enumerate() {
            let value = cell_text(row.cell(index), &mut scratch, null);
            *width = (*width).max(display_text(value, markdown).width());
        }
    }
    let layout = layout(&widths, limit, minimum);
    let shown_columns = layout
        .iter()
        .filter(|column| column.source.is_some())
        .count();
    let ascii = ("+", "+", "+", "-");
    if is_box {
        grid_rule(out, &layout, ("┌", "┬", "┐", "─"))?;
    } else if !markdown {
        grid_rule(out, &layout, ascii)?;
    }
    if options.headers {
        write_grid_row(out, &layout, format, &mut scratch, |source| {
            (
                Cell::Text(source.map_or("…", |index| &columns[index].name)),
                false,
                if is_box { bold } else { "" },
            )
        })?;
        if is_box {
            write_grid_row(out, &layout, format, &mut scratch, |source| {
                (
                    Cell::Text(source.map_or("", |index| &columns[index].label)),
                    false,
                    dim,
                )
            })?;
            grid_rule(out, &layout, ("├", "┼", "┤", "─"))?;
        } else if markdown {
            for column in &layout {
                out.write_all(b"| ")?;
                let right = column.source.is_some_and(|index| columns[index].numeric);
                for _ in 0..column.width - usize::from(right) {
                    out.write_all(b"-")?;
                }
                if right {
                    out.write_all(b":")?;
                }
                out.write_all(b" ")?;
            }
            out.write_all(b"|\n")?;
        } else {
            grid_rule(out, &layout, ascii)?;
        }
    }
    for row in result.display() {
        write_grid_row(out, &layout, format, &mut scratch, |source| {
            let Some(row) = &row else {
                return (Cell::Text("·"), false, dim);
            };
            let Some(index) = source else {
                return (Cell::Text("…"), false, dim);
            };
            let right = columns[index].numeric;
            match row.cell(index) {
                Cell::Null => (Cell::Text(null), right, dim),
                value => (value, right, ""),
            }
        })?;
    }
    let total = result.total;
    let shown = result.shown();
    let plural = |count| if count == 1 { "" } else { "s" };
    if is_box {
        grid_rule(out, &layout, ("└", "┴", "┘", "─"))?;
        write!(out, "{total} row{}", plural(total))?;
        if shown < total {
            write!(out, " ({shown} shown)")?;
        }
        let count = columns.len();
        write!(out, " · {count} column{}", plural(count))?;
        if shown_columns < count {
            write!(out, " ({shown_columns} shown)")?;
        }
        if let Some(ms) = wall_ms {
            write!(out, " · {ms:.2} ms")?;
        }
        writeln!(out)
    } else if markdown {
        Ok(())
    } else {
        grid_rule(out, &layout, ascii)?;
        if shown < total {
            writeln!(out, "({total} rows, {shown} shown)")
        } else {
            writeln!(out, "({total} row{})", plural(total))
        }
    }
}

fn filter_tables(schema: &Schema, batches: &[RowVector], pattern: &str) -> Vec<RowVector> {
    let Some(column) = schema
        .fields
        .iter()
        .position(|field| field.name == "table_name")
    else {
        return batches.to_vec();
    };
    batches.iter().map(|batch| {
        let mut selected = goose_vector::MutableBitmap::with_capacity(batch.num_rows);
        for row in 0..batch.num_rows {
            let matches = batch.selection.as_ref().is_none_or(|mask| mask.is_selected(row))
                && matches!(cell(&batch.columns[column], row), Cell::Text(name) if crate::repl::table_matches(name, pattern));
            selected.push(matches);
        }
        batch.clone().with_selection(goose_vector::SelectivityVector::from_bitmap(selected.freeze()))
    }).collect()
}

pub(crate) struct QueryOutput {
    pub query_id: u64,
    pub wall_ms: f64,
    pub schema: Schema,
    pub batches: Vec<RowVector>,
    pub routing_mode: goose_control::RoutingMode,
    pub total_rows: usize,
    pub bytes_scanned: u64,
    pub pruned_files: u64,
    pub pruned_row_groups: u64,
    pub plans: String,
    pub profile: Option<ProfileNodeDto>,
    pub sink_summary: Option<goose_io::SinkCommitSummary>,
    pub explain_text: Option<String>,
}

impl From<goose_control::QueryExecutionResponse> for QueryOutput {
    fn from(res: goose_control::QueryExecutionResponse) -> Self {
        Self {
            plans: format!(
                "== Logical Plan ==\n{}\n== Optimized Logical Plan ==\n{}\n== Physical Plan ({:?}) ==\n{}",
                res.logical_plan, res.optimized_plan, res.routing_mode, res.physical_plan
            ),
            query_id: res.query_id,
            wall_ms: res.wall_ms,
            schema: res.schema,
            batches: res.batches,
            routing_mode: res.routing_mode,
            total_rows: res.total_rows,
            bytes_scanned: res.bytes_scanned,
            pruned_files: res.pruned_files,
            pruned_row_groups: res.pruned_row_groups,
            profile: res.profile,
            sink_summary: res.sink_summary,
            explain_text: res.explain_text,
        }
    }
}

pub(crate) fn render_sql_output(
    res: &QueryOutput,
    options: &RenderOptions,
    show_explain: bool,
    show_profile: bool,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> io::Result<()> {
    if show_explain && !res.plans.is_empty() {
        out.flush()?;
        writeln!(err, "{}", res.plans)?;
        err.flush()?;
    }

    if let Some(ref explain_txt) = res.explain_text {
        writeln!(out, "{explain_txt}")?;
        return Ok(());
    }

    validate_batch_widths(&res.schema, &res.batches)?;
    let filtered;
    let batches = if let Some(pattern) = options.table_pattern.as_deref().filter(|p| !p.is_empty())
    {
        filtered = filter_tables(&res.schema, &res.batches, pattern);
        filtered.as_slice()
    } else {
        &res.batches
    };
    let format = options.format;
    match format {
        OutputFormat::Box | OutputFormat::Table | OutputFormat::Markdown | OutputFormat::Line => {
            let result = HumanRows::from_batches(batches, options.max_rows);
            let columns: Vec<_> = res
                .schema
                .fields
                .iter()
                .map(|field| {
                    let data_type = goose_control::catalog::format_data_type(&field.data_type);
                    OutputColumn::new(&field.name, &data_type)
                })
                .collect();
            render_human(out, &columns, &result, options, Some(res.wall_ms))?;
        }
        OutputFormat::Csv | OutputFormat::Tsv => {
            print_delimited(out, &res.schema, batches, options)?
        }
        OutputFormat::Jsonl => print_jsonl(out, &res.schema, batches)?,
        OutputFormat::Json => {
            let (cols, rows, total_rows, _) =
                goose_control::batches_to_json_rows(&res.schema, batches, usize::MAX);
            let encode_report = res
                .sink_summary
                .as_ref()
                .and_then(|s| s.aggregated_encode_report(res.wall_ms));
            let mut response = json!({
                "query_id": res.query_id,
                "routing_mode": res.routing_mode,
                "wall_ms": res.wall_ms,
                "total_rows": total_rows,
                "columns": cols,
                "rows": rows,
                "sink_summary": res.sink_summary,
                "encode_report": encode_report,
                "profile": if show_profile { serde_json::to_value(&res.profile).ok() } else { None },
            });
            if let Some(id) = crate::profile::capture_id() {
                response["capture_id"] = id.into();
            }
            writeln!(out, "{}", serde_json::to_string_pretty(&response)?)?;
        }
    }

    // With no default catalog SHOW TABLES returns table kinds. A mounted default
    // returns namespaces, including when the default comes from a remote server.
    if options.terminal
        && options.table_pattern.as_deref() == Some("")
        && res.total_rows == 0
        && res.schema.fields.iter().any(|field| field.name == "kind")
    {
        out.flush()?;
        writeln!(
            err,
            "Hint: no tables in the default session; try 'SHOW TABLES FROM sample' or 'use sample.tpch'."
        )?;
    }

    if let Some(sink) = res.sink_summary.as_ref().filter(|_| {
        show_profile
            || matches!(
                format,
                OutputFormat::Csv | OutputFormat::Tsv | OutputFormat::Json | OutputFormat::Line
            )
    }) {
        let mut meta = vec![
            format!("format={:?}", sink.format),
            format!("mode={:?}", sink.write_mode),
            format!("rows={}", sink.rows_written),
            format!("files={}", sink.files_written),
            format!(
                "bytes={} ({:.2} MiB)",
                sink.bytes_written,
                sink.bytes_written as f64 / (1024.0 * 1024.0)
            ),
            format!("wall={:.2} ms", res.wall_ms),
        ];
        if let Some(v) = sink.format_version {
            meta.push(format!("iceberg=v{v}"));
        }
        if let Some(sid) = sink.snapshot_id {
            meta.push(format!("snapshot_id={sid}"));
        }
        let summary = meta.join(", ");
        out.flush()?;
        writeln!(err, "ETL Sink Commit [{summary}]")?;
    }

    if show_profile && format != OutputFormat::Json {
        out.flush()?;
        writeln!(
            err,
            "\nWhite-Box Profile [routing={:?}, wall={:.2} ms, rows={}, bytes_scanned={}, pruned_rgs={}, pruned_files={}]:",
            res.routing_mode,
            res.wall_ms,
            res.total_rows,
            res.bytes_scanned,
            res.pruned_row_groups,
            res.pruned_files
        )?;
        if let Some(ref root) = res.profile {
            print_profile_node(root, 0, err)?;
        }
        if let Some(ref rep) = res
            .sink_summary
            .as_ref()
            .and_then(|s| s.aggregated_encode_report(res.wall_ms))
        {
            print_adaptive_encode_report(rep, err)?;
        }
    }
    err.flush()
}

fn print_adaptive_encode_report(
    rep: &goose_io::ParquetEncodeReport,
    out: &mut dyn Write,
) -> io::Result<()> {
    writeln!(
        out,
        "\nParquet Encoder Report [profile={}, row_group_rows={}, compression_ratio={:.2}x, throughput={:.1} MB/s]:",
        rep.profile.as_str(),
        rep.chosen_row_group_rows,
        rep.compression_ratio,
        rep.throughput_mb_s
    )?;
    writeln!(
        out,
        "  {:<22} {:<10} {:<18} {:<18} {:<12} {:<10} reason",
        "column", "type", "encoding", "fallback", "compression", "page_sz"
    )?;
    for col in &rep.columns {
        writeln!(
            out,
            "  {:<22} {:<10} {:<18} {:<18} {:<12} {:<10} {}",
            col.column,
            col.data_type,
            col.encoding,
            col.fallback_encoding,
            col.compression,
            format!("{}K", col.data_page_size_limit / 1024),
            col.reason
        )?;
    }
    Ok(())
}

fn print_profile_node(node: &ProfileNodeDto, indent: usize, out: &mut dyn Write) -> io::Result<()> {
    let pad = "  ".repeat(indent);
    let m = &node.metrics;
    let mut extras = Vec::new();
    if let Some(timing) = &m.scan_timing {
        let cpu = timing
            .sampled_source_cpu_ms
            .map_or_else(|| "unavailable".into(), |n| format!("{n:.3}"));
        extras.push(format!("sampled_source_cpu_ms={cpu}, sampled_source_wall_ms={:.3}, cpu_samples={}/{}, unavailable_samples={}, claim_ms={:.3}, claims={}",
            timing.sampled_source_wall_ms, timing.cpu_samples, timing.read_intervals,
            timing.unavailable_samples, timing.claim_ms, timing.claim_calls));
    }
    if m.morsels_processed > 0 {
        extras.push(format!("morsels={}", m.morsels_processed));
    }
    if m.bytes_scanned > 0 {
        extras.push(format!("bytes={}", m.bytes_scanned));
    }
    if m.pruned_row_groups > 0 {
        extras.push(format!("pruned_rgs={}", m.pruned_row_groups));
    }
    if m.pruned_files > 0 {
        extras.push(format!("pruned_files={}", m.pruned_files));
    }
    let extra_str = if extras.is_empty() {
        String::new()
    } else {
        format!(", {}", extras.join(", "))
    };
    writeln!(
        out,
        "{pad}- {} [rows_in={}, rows_out={}, wall_ms={:.3}{extra_str}]",
        node.operator, m.rows_in, m.rows_out, m.wall_time_ms
    )?;
    for child in &node.children {
        print_profile_node(child, indent + 1, out)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(
        format: OutputFormat,
        columns: &[OutputColumn],
        rows: &HumanRows<'_>,
        options: impl FnOnce(&mut RenderOptions),
    ) -> String {
        let mut out = Vec::new();
        let mut settings = RenderOptions::new(format);
        options(&mut settings);
        render_human(&mut out, columns, rows, &settings, Some(1.84)).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn grids_align_unicode_numbers_and_visible_control_escapes() {
        let columns = [
            OutputColumn::new("名", "UTF8"),
            OutputColumn::new("n", "INT64"),
            OutputColumn::new("a|b", "BOOLEAN"),
        ];
        let mut rows = HumanRows::new(0);
        rows.push(|| vec![Some("漢👩‍💻\n\r\t".into()), Some("1".into()), None]);
        rows.push(|| vec![Some("山".into()), Some("12345".into()), Some("true".into())]);

        for format in [
            OutputFormat::Box,
            OutputFormat::Table,
            OutputFormat::Markdown,
        ] {
            let grid = render(format, &columns, &rows, |opts| {
                opts.null_value = Some("·空".to_owned());
                opts.max_width = 80;
            });
            assert!(grid.contains(r"漢👩‍💻\n\r\t"), "{grid}");
            assert!(grid.contains("    1 "), "{grid}");
            assert!(grid.contains("·空"), "{grid}");
            assert!(grid.contains("12345 "), "{grid}");
            let widths: Vec<_> = grid
                .lines()
                .filter(|line| line.starts_with(['┌', '│', '├', '└', '+', '|']))
                .map(|line| line.width())
                .collect();
            assert!(widths.iter().all(|width| *width == widths[0]), "{grid}");
            if format == OutputFormat::Markdown {
                assert!(grid.contains(r"a\|b"), "{grid}");
                assert!(grid.contains("----:"), "{grid}");
            }
        }
        let enabled = goose_ir::GlobalContext::isolated().build();
        let _global = enabled.enter();
        let grid = render(OutputFormat::Box, &columns, &rows, |opts| {
            opts.terminal = true;
            opts.max_width = 80;
        });
        assert!(grid.contains("\x1b[1m名\x1b[0m"));
        assert!(grid.contains("\x1b[2mvarchar\x1b[0m"));
        assert!(grid.contains("\x1b[2mNULL\x1b[0m"));
        let empty_no_color = goose_ir::GlobalContext::isolated()
            .env("NO_COLOR", "")
            .build();
        let _global = empty_no_color.enter();
        assert!(crate::repl::color_enabled());
        let no_color = goose_ir::GlobalContext::isolated()
            .env("NO_COLOR", "1")
            .build();
        let _global = no_color.enter();
        let plain = render(OutputFormat::Box, &columns, &rows, |opts| {
            opts.terminal = true
        });
        assert!(!plain.contains('\x1b'));
    }

    #[test]
    fn unicode_clipping_preserves_display_width_and_emoji_sequences() {
        assert_eq!(clipped("❤️a", 2, false), ("", "…", 1));
        assert_eq!(clipped("❤️❤️❤️", 4, false), ("❤️", "…", 1));
        assert_eq!(clipped("👩‍💻xy", 3, false), ("👩‍💻", "…", 0));
        assert_eq!(clipped("e\u{0301}xy", 2, false), ("e\u{0301}", "…", 0));

        let columns = [OutputColumn::new("emoji", "UTF8")];
        let mut rows = HumanRows::new(0);
        for value in ["❤️a", "❤️❤️❤️", "👩‍💻xy"] {
            rows.push(|| vec![Some(value.to_owned())]);
        }
        for (format, width) in [
            (OutputFormat::Box, 7),
            (OutputFormat::Table, 6),
            (OutputFormat::Markdown, 8),
        ] {
            let grid = render(format, &columns, &rows, |opts| opts.max_width = width);
            for line in grid
                .lines()
                .filter(|line| line.starts_with(['┌', '│', '├', '└', '+', '|']))
            {
                assert_eq!(line.width(), width, "{grid}");
            }
        }
    }

    #[test]
    fn human_output_elides_middle_rows_and_proportionally_shrinks_columns() {
        let columns = [
            OutputColumn::new("first", "INT64"),
            OutputColumn::new("wider", "UTF8"),
            OutputColumn::new("third", "INT64"),
            OutputColumn::new("fourth", "INT64"),
            OutputColumn::new("last", "INT64"),
        ];
        let mut rows = HumanRows::new(40);
        for i in 0..1000 {
            rows.push(|| {
                vec![
                    Some(i.to_string()),
                    Some("字👩‍💻 long cell".repeat(8)),
                    Some("middle".to_owned()),
                    Some("further".to_owned()),
                    Some(i.to_string()),
                ]
            });
        }
        let grid = render(OutputFormat::Box, &columns, &rows, |opts| {
            opts.max_width = 70
        });
        assert!(
            grid.contains("1000 rows (40 shown) · 5 columns · 1.84 ms"),
            "{grid}"
        );
        assert!(grid.contains(" 19 "), "{grid}");
        assert!(!grid.contains(" 20 "), "{grid}");
        assert!(!grid.contains(" 979 "), "{grid}");
        assert!(grid.contains(" 980 "), "{grid}");
        assert!(grid.contains(" 999 "), "{grid}");
        assert_eq!(
            grid.lines().filter(|line| line.starts_with('│')).count(),
            43
        );
        assert!(
            grid.lines()
                .any(|line| line.starts_with('│') && line.contains('·'))
        );
        assert!(
            grid.lines()
                .filter(|line| line.starts_with('│'))
                .all(|line| line.width() <= 70)
        );

        let narrow = render(OutputFormat::Box, &columns, &rows, |opts| {
            opts.max_width = 16
        });
        assert!(narrow.contains("5 columns (2 shown)"), "{narrow}");
        assert!(narrow.contains('…'));
        assert!(!narrow.contains("middle"));
        assert!(
            narrow
                .lines()
                .filter(|line| line.starts_with('│'))
                .all(|line| line.width() <= 16)
        );
    }

    #[test]
    fn grid_uses_a_placeholder_when_even_one_cell_cannot_fit() {
        let columns = [OutputColumn::new("n", "INT64")];
        let mut rows = HumanRows::new(0);
        rows.push(|| vec![Some("17".to_owned())]);
        let markdown = render(OutputFormat::Markdown, &columns, &rows, |opts| {
            opts.max_width = 5
        });
        assert_eq!(markdown, "…\n");
        let table = render(OutputFormat::Box, &columns, &rows, |opts| {
            opts.max_width = 1
        });
        assert_eq!(table, "…\n");
    }

    #[test]
    fn line_format_honors_headers_and_the_row_limit() {
        let columns = [OutputColumn::new("tag", "UTF8")];
        let mut rows = HumanRows::new(3);
        for value in [Some("first"), Some("second"), Some("skipped"), None] {
            rows.push(|| vec![value.map(str::to_owned)]);
        }
        let labeled = render(OutputFormat::Line, &columns, &rows, |_| {});
        assert_eq!(labeled, "tag = first\n\ntag = second\n\n·\n\ntag = NULL\n");
        let plain = render(OutputFormat::Line, &columns, &rows, |opts| {
            opts.headers = false;
            opts.null_value = Some("empty".to_owned());
        });
        assert_eq!(plain, "first\n\nsecond\n\n·\n\nempty\n");
    }
}
