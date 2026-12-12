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

use std::ops::Range;

use annotate_snippets::AnnotationKind;
use annotate_snippets::Group;
use annotate_snippets::Level;
use annotate_snippets::Renderer;
use annotate_snippets::Snippet;
use goose_control::error::SqlLocation;
use goose_ir::SourceSpan;

/// Kept relative to the submitted statement until the CLI knows its script origin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlDiagnostic {
    pub message: String,
    pub location: SqlLocation,
}

/// Legacy coordinator messages include statement-relative coordinates. The snippet
/// supplies their file-relative replacements, including the related expression.
pub(crate) fn remote_title(message: &str) -> &str {
    fn coordinates(text: &str, separator: &str) -> bool {
        text.split_once(separator).is_some_and(|(line, column)| {
            line.parse::<usize>().is_ok() && column.parse::<usize>().is_ok()
        })
    }

    let mut title = message;
    if let Some((prefix, tail)) = title.rsplit_once(" (related expression at line ")
        && tail
            .strip_suffix(')')
            .is_some_and(|pos| coordinates(pos, ", column "))
    {
        title = prefix;
    }
    for (start, separator) in [(" at line ", ", column "), (" at Line: ", ", Column: ")] {
        if let Some((prefix, pos)) = title.rsplit_once(start)
            && coordinates(pos, separator)
        {
            return prefix;
        }
    }
    message
}

impl SqlDiagnostic {
    pub fn render(&self, source: &str, statement: Range<usize>, name: &str) -> Option<String> {
        let text = source.get(statement.clone())?;
        let range = |span: &Range<usize>| {
            text.get(span.clone())?;
            let offset = statement.start;
            let range = offset.checked_add(span.start)?..offset.checked_add(span.end)?;
            source.get(range.clone()).map(|_| range)
        };
        let primary = range(&self.location.primary)?;
        let visible = |s: &str| {
            s.chars()
                .map(|c| if c.is_control() { '�' } else { c })
                .collect::<String>()
        };
        let title = if self.message == "SQL parse error: Expected a SQL statement" {
            "Expected a SQL statement or a command beginning with '.'".to_owned()
        } else {
            visible(&self.message)
        };
        let name = visible(name);
        if !crate::repl::safe_to_echo_sql(source) {
            let (line, col) = SourceSpan {
                start: primary.start,
                end: primary.end,
            }
            .line_column(source)?;
            return Some(format!("{title} at {name}:{line}:{col}"));
        }
        let mut annotation = AnnotationKind::Primary.span(primary.clone());
        if let Some(types) = &self.location.types {
            annotation = annotation.label(format!("has type {}", visible(&types[0])));
        } else if primary.is_empty() {
            annotation = annotation.label("expected here");
        }
        let mut snippet = Snippet::source(source)
            .path(&name)
            .fold(true)
            .annotation(annotation);
        if let Some(related) = self.location.related.as_ref().and_then(range) {
            let label = self.location.types.as_ref().map_or_else(
                || "related expression".to_owned(),
                |types| format!("has type {}", visible(&types[1])),
            );
            snippet = snippet.annotation(AnnotationKind::Context.span(related).label(label));
        }
        let excerpt = Renderer::plain().render(&[Group::with_level(Level::ERROR).element(snippet)]);
        Some(format!("{title}\n{excerpt}"))
    }
}
