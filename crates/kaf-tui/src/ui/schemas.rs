//! Schemas view: subjects → versions → highlighted schema, with a line diff
//! against the previous version and the subject's compatibility and mode.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Widget};
use similar::{ChangeTag, TextDiff};
use unicode_width::UnicodeWidthStr;

use super::lists::draw_table;
use super::table::{Column, Row, cell, highlighted};
use super::{empty_state, failure_state, json, key_line, loading, status_line};
use crate::app::{App, Hit, Item, ListId};
use crate::model::{FailureKind, SchemaVersion};
use crate::theme::Styles;

fn compat_style(s: &Styles, level: &str) -> Style {
    if level.starts_with("NONE") {
        s.warning()
    } else {
        s.text()
    }
}

/// The Schemas tab: subjects of the registry.
pub fn tab(app: &mut App, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let Some(view) = app.schemas.data.clone() else {
        match app.schemas.error.clone() {
            Some(f) => {
                let title = if f.kind == FailureKind::NotConfigured {
                    "No Schema Registry"
                } else {
                    "Couldn't reach the Schema Registry"
                };
                failure_state(buf, area, &s, title, &f, &[("r", "retry")]);
            }
            None => loading(app, "subjects", area, buf, app.schemas.since),
        }
        return;
    };
    let mut spans = vec![
        Span::styled("Context ", s.muted()),
        Span::styled(crate::fmt::truncate(&view.context, 28), s.strong()),
        Span::styled("  ·  Compatibility ", s.muted()),
    ];
    let c = view.compatibility.clone().unwrap_or_else(|| "?".into());
    spans.push(Span::styled(c.clone(), compat_style(&s, &c)));
    if let Some(m) = &view.mode {
        spans.push(Span::styled("  ·  mode ", s.muted()));
        spans.push(Span::styled(
            m.clone(),
            if m == "READWRITE" {
                s.text()
            } else {
                s.warning()
            },
        ));
    }
    spans.push(Span::styled("  ·  ", s.subtle()));
    let url_x = area.x
        + 2
        + Line::from(spans.clone())
            .width()
            .min(usize::from(area.width)) as u16;
    let remaining = area.right().saturating_sub(url_x);
    let label = if view.url.width() <= usize::from(remaining) {
        view.url.as_str()
    } else {
        "Registry"
    };
    spans.push(Span::styled(
        label,
        s.info().add_modifier(ratatui::style::Modifier::UNDERLINED),
    ));
    app.links.push((
        Rect::new(url_x, area.y, (label.width() as u16).min(remaining), 1),
        view.url.clone(),
    ));
    buf.set_line(
        area.x + 2,
        area.y,
        &Line::from(spans),
        area.width.saturating_sub(2),
    );
    let rest = Rect {
        y: area.y + 2,
        height: area.height.saturating_sub(2),
        ..area
    };
    let table_area = Rect {
        height: rest.height.saturating_sub(2),
        ..rest
    };
    let status = Rect {
        y: rest.bottom().saturating_sub(1),
        height: 1,
        ..rest
    };
    let items = app.items(ListId::Schemas);
    if items.is_empty() {
        let filter = app
            .list_ref(ListId::Schemas)
            .map(|l| l.filter.clone())
            .unwrap_or_default();
        if filter.is_empty() {
            empty_state(
                buf,
                table_area,
                &s,
                Span::styled("○", s.muted()),
                "No subjects yet",
                vec![
                    Line::styled(
                        "Subjects appear when a producer registers a schema.",
                        s.muted(),
                    ),
                    if app.read_only() {
                        key_line(&[("C", "browse contexts")], &s)
                    } else {
                        key_line(&[("a", "register a schema"), ("C", "browse contexts")], &s)
                    },
                ],
            );
        } else {
            empty_state(
                buf,
                table_area,
                &s,
                Span::styled("∅", s.muted()),
                &format!("No subjects match “{filter}”"),
                vec![key_line(&[("esc", "clear the filter")], &s)],
            );
        }
        status_line(app, ListId::Schemas, status, buf, Line::raw(""));
        return;
    }
    let columns = vec![
        Column::left("SUBJECT").flex(16),
        Column::left("KIND").priority(1),
    ];
    let rows: Vec<Row> = items
        .iter()
        .map(|Item { index, positions }| {
            let name = &view.subjects[*index];
            let kind = if name.ends_with("-key") {
                "key"
            } else if name.ends_with("-value") {
                "value"
            } else {
                ""
            };
            Row::new(vec![
                highlighted(name, positions, s.text(), s.matched()),
                cell(kind, s.muted()),
            ])
        })
        .collect();
    draw_table(app, ListId::Schemas, &columns, &rows, table_area, buf);
    let detail = app
        .selected(ListId::Schemas)
        .and_then(|i| view.subjects.get(i))
        .map(|n| {
            Line::from(vec![
                Span::styled(n.clone(), s.strong()),
                Span::styled("  ·  ", s.subtle()),
                Span::styled("enter", s.accent()),
                Span::styled(" versions and schema", s.muted()),
            ])
        })
        .unwrap_or_default();
    status_line(app, ListId::Schemas, status, buf, detail);
}

/// One subject: versions on the left, schema or diff on the right.
pub fn subject(app: &mut App, name: &str, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let loadable = app.subject.as_ref().map(|(_, l)| l.clone());
    let detail = loadable.as_ref().and_then(|l| l.data.clone());

    let left = Line::from(vec![
        Span::styled("Schemas", s.muted()),
        Span::styled(" › ", s.subtle()),
        Span::styled(name.to_string(), s.strong()),
    ]);
    buf.set_line(area.x, area.y, &left, area.width);
    app.hits.push((Rect::new(area.x, area.y, 7, 1), Hit::Back));
    if let Some(d) = &detail {
        let mut right = Vec::new();
        if let Some(v) = d.versions.last() {
            right.push(Span::styled(v.format.clone(), s.info()));
        }
        if let Some(c) = &d.compatibility {
            right.push(Span::styled(" · ", s.subtle()));
            right.push(Span::styled(c.clone(), compat_style(&s, c)));
        }
        if let Some(m) = d.mode.as_ref().filter(|m| *m != "READWRITE") {
            right.push(Span::styled(" · ", s.subtle()));
            right.push(Span::styled(m.clone(), s.warning()));
        }
        let line = Line::from(right);
        let w = line.width() as u16;
        if left.width() as u16 + w + 4 <= area.width {
            buf.set_line(area.right() - w, area.y, &line, w);
        }
    }
    let body = Rect {
        y: area.y + 2,
        height: area.height.saturating_sub(2),
        ..area
    };
    let Some(loadable) = loadable else { return };
    let Some(d) = detail else {
        match loadable.error {
            Some(f) => failure_state(
                buf,
                body,
                &s,
                &format!("Couldn't load {name}"),
                &f,
                &[("r", "retry"), ("esc", "back")],
            ),
            None => loading(app, "schema", body, buf, loadable.since),
        }
        return;
    };
    if d.versions.is_empty() {
        empty_state(
            buf,
            body,
            &s,
            Span::styled("○", s.muted()),
            "No versions",
            vec![Line::styled(
                "Every version of this subject was deleted.",
                s.muted(),
            )],
        );
        return;
    }

    let wide = body.width >= 90;
    let (list_area, pane) = if wide {
        let lw = 34.min(body.width / 3);
        (
            Rect { width: lw, ..body },
            Rect {
                x: body.x + lw + 1,
                width: body.width - lw - 1,
                ..body
            },
        )
    } else {
        let lh = (d.versions.len() as u16 + 3).min(body.height / 3).max(4);
        (
            Rect { height: lh, ..body },
            Rect {
                y: body.y + lh,
                height: body.height - lh,
                ..body
            },
        )
    };

    let table_area = Rect {
        height: list_area.height.saturating_sub(1),
        ..list_area
    };
    let items = app.items(ListId::Versions);
    let latest = d.latest;
    let columns = vec![
        Column::right("V"),
        Column::right("ID"),
        Column::left("TYPE").priority(2),
        Column::right("REFS").priority(1),
    ];
    let rows: Vec<Row> = items
        .iter()
        .map(|Item { index, .. }| {
            let v = &d.versions[*index];
            Row::new(vec![
                cell(
                    format!(
                        "v{}{}",
                        v.version,
                        if Some(v.version) == latest {
                            " ●"
                        } else {
                            ""
                        }
                    ),
                    if Some(v.version) == latest {
                        s.strong()
                    } else {
                        s.text()
                    },
                ),
                cell(v.id.to_string(), s.muted()),
                cell(v.format.clone(), s.info()),
                cell(
                    if !v.references.is_empty() {
                        v.references.len().to_string()
                    } else {
                        String::new()
                    },
                    s.muted(),
                ),
            ])
        })
        .collect();
    draw_table(app, ListId::Versions, &columns, &rows, table_area, buf);

    let sel = app
        .selected(ListId::Versions)
        .and_then(|i| d.versions.get(i));
    let diff = app.registry.diff;
    let contract = app.registry.contract;
    let title = if contract {
        "Contract"
    } else if diff {
        "Diff"
    } else {
        "Schema"
    };
    let block = Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(s.border())
        .title(Line::from(vec![
            Span::raw(" "),
            Span::styled(title, s.strong()),
            Span::styled(
                if contract {
                    "  i back"
                } else if diff {
                    "  d schema"
                } else {
                    "  d diff"
                },
                s.subtle(),
            ),
            Span::raw(" "),
        ]));
    let inner = block.inner(pane);
    block.render(pane, buf);
    let Some(v) = sel else { return };
    let prev = d.versions.iter().rev().find(|p| p.version < v.version);
    let lines = if contract {
        contract_lines(&s, v, usize::from(inner.width.saturating_sub(2)))
    } else if diff {
        diff_lines(&s, prev, v)
    } else {
        schema_lines(&s, v)
    };
    let height = usize::from(inner.height);
    if app.registry.shown_version != Some(v.version) {
        app.registry.shown_version = Some(v.version);
        app.registry.scroll = 0;
    }
    let skip = app.registry.scroll.min(lines.len().saturating_sub(height));
    app.registry.scroll = skip;
    for (i, line) in lines.iter().skip(skip).take(height).enumerate() {
        buf.set_line(
            inner.x + 1,
            inner.y + i as u16,
            line,
            inner.width.saturating_sub(2),
        );
    }
    if lines.len() > height {
        let more = format!(
            "J/K scroll · {}–{} of {}",
            skip + 1,
            skip + height,
            lines.len()
        );
        let w = more.width() as u16;
        buf.set_string(
            inner.right().saturating_sub(w + 1),
            pane.bottom() - 1,
            more,
            s.subtle(),
        );
    }
}

fn contract_lines(s: &Styles, version: &SchemaVersion, width: usize) -> Vec<Line<'static>> {
    let mut lines = vec![Line::styled(
        format!(
            "Version {} · {} · ID {}",
            version.version, version.format, version.id
        ),
        s.strong(),
    )];
    if let Some(guid) = &version.guid {
        lines.push(Line::styled(format!("GUID {guid}"), s.info()));
    }
    lines.push(Line::styled(
        format!("References ({})", version.references.len()),
        s.header(),
    ));
    lines.extend(
        version
            .references
            .iter()
            .map(|r| Line::styled(r.clone(), s.text())),
    );
    for (label, data) in [
        ("Metadata", &version.metadata),
        ("Rules (not executed)", &version.rule_set),
    ] {
        lines.push(Line::styled(label, s.header()));
        if let Some(data) = data {
            lines.extend(json::pretty(&data.to_string(), s).unwrap_or_default());
        } else {
            lines.push(Line::styled("None", s.muted()));
        }
    }
    lines
        .iter()
        .flat_map(|line| super::messages::wrap_line(line, width))
        .collect()
}

/// The schema text, highlighted: Avro and JSON Schema as JSON, Protobuf with
/// keyword colors.
pub fn schema_lines(s: &Styles, v: &SchemaVersion) -> Vec<Line<'static>> {
    if v.format.eq_ignore_ascii_case("protobuf") {
        return v.schema.lines().map(|l| proto_line(s, l)).collect();
    }
    json::pretty(&v.schema, s).unwrap_or_else(|| {
        v.schema
            .lines()
            .map(|l| Line::styled(l.to_string(), s.text()))
            .collect()
    })
}

fn plain(lines: &[Line<'_>]) -> String {
    lines
        .iter()
        .map(|l| {
            l.spans
                .iter()
                .map(|s| s.content.as_ref())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Line diff of `v` against `prev` on the pretty-printed schemas.
pub fn diff_lines(
    s: &Styles,
    prev: Option<&SchemaVersion>,
    v: &SchemaVersion,
) -> Vec<Line<'static>> {
    let Some(prev) = prev else {
        let mut out = vec![Line::styled(
            if v.version == 1 {
                "v1 is the first version: nothing to compare with".to_owned()
            } else {
                // The window can start after a deleted or unloaded version.
                format!("v{}: no earlier version loaded", v.version)
            },
            s.muted(),
        )];
        out.push(Line::raw(""));
        out.extend(schema_lines(s, v));
        return out;
    };
    let old = plain(&schema_lines(s, prev));
    let new = plain(&schema_lines(s, v));
    let diff = TextDiff::from_lines(&old, &new);
    let changes: Vec<(ChangeTag, String)> = diff
        .iter_all_changes()
        .map(|c| (c.tag(), c.value().trim_end_matches('\n').to_string()))
        .collect();
    let added = changes
        .iter()
        .filter(|(t, _)| *t == ChangeTag::Insert)
        .count();
    let removed = changes
        .iter()
        .filter(|(t, _)| *t == ChangeTag::Delete)
        .count();
    // Unchanged lines more than 3 away from a change collapse.
    const CONTEXT: usize = 3;
    let near: Vec<bool> = (0..changes.len())
        .map(|i| {
            let lo = i.saturating_sub(CONTEXT);
            let hi = (i + CONTEXT + 1).min(changes.len());
            changes[lo..hi].iter().any(|(t, _)| *t != ChangeTag::Equal)
        })
        .collect();
    let mut body = Vec::new();
    let mut skipped = 0;
    for (i, (tag, text)) in changes.iter().enumerate() {
        if !near[i] {
            skipped += 1;
            continue;
        }
        if skipped > 0 {
            body.push(Line::styled(
                format!("  ⋯ {skipped} unchanged lines"),
                s.subtle(),
            ));
            skipped = 0;
        }
        body.push(match tag {
            ChangeTag::Insert => Line::styled(format!("+ {text}"), s.success()),
            ChangeTag::Delete => Line::styled(format!("- {text}"), s.danger()),
            ChangeTag::Equal => Line::styled(format!("  {text}"), s.muted()),
        });
    }
    if skipped > 0 {
        body.push(Line::styled(
            format!("  ⋯ {skipped} unchanged lines"),
            s.subtle(),
        ));
    }
    let mut out = vec![
        Line::from(vec![
            Span::styled(format!("v{} → v{}  ", prev.version, v.version), s.strong()),
            Span::styled(format!("+{added}"), s.success()),
            Span::raw(" "),
            Span::styled(format!("−{removed}"), s.danger()),
        ]),
        Line::raw(""),
    ];
    if added == 0 && removed == 0 {
        out.push(Line::styled("No differences", s.muted()));
    }
    out.extend(body);
    out
}

const PROTO_KEYWORDS: &[&str] = &[
    "syntax", "package", "import", "option", "message", "enum", "service", "rpc", "returns",
    "repeated", "optional", "required", "oneof", "map", "reserved", "extend", "stream", "public",
];
const PROTO_TYPES: &[&str] = &[
    "double", "float", "int32", "int64", "uint32", "uint64", "sint32", "sint64", "fixed32",
    "fixed64", "sfixed32", "sfixed64", "bool", "string", "bytes",
];

/// One line of Protobuf with keywords, types, strings, numbers and comments.
pub fn proto_line(s: &Styles, line: &str) -> Line<'static> {
    let mut spans: Vec<Span<'static>> = Vec::new();
    let (code, comment) = match line.find("//") {
        Some(at) => (&line[..at], Some(&line[at..])),
        None => (line, None),
    };
    let mut word = String::new();
    let mut in_string = false;
    let mut string = String::new();
    let flush = |word: &mut String, spans: &mut Vec<Span<'static>>| {
        if word.is_empty() {
            return;
        }
        let st = if PROTO_KEYWORDS.contains(&word.as_str()) {
            s.json_bool()
        } else if PROTO_TYPES.contains(&word.as_str()) {
            s.json_key()
        } else if word.chars().all(|c| c.is_ascii_digit()) {
            s.json_number()
        } else {
            s.text()
        };
        spans.push(Span::styled(std::mem::take(word), st));
    };
    for c in code.chars() {
        if in_string {
            string.push(c);
            if c == '"' {
                spans.push(Span::styled(std::mem::take(&mut string), s.json_string()));
                in_string = false;
            }
        } else if c == '"' {
            flush(&mut word, &mut spans);
            in_string = true;
            string.push(c);
        } else if c.is_alphanumeric() || c == '_' || c == '.' {
            word.push(c);
        } else {
            flush(&mut word, &mut spans);
            spans.push(Span::styled(c.to_string(), s.json_punct()));
        }
    }
    flush(&mut word, &mut spans);
    if !string.is_empty() {
        spans.push(Span::styled(string, s.json_string()));
    }
    if let Some(c) = comment {
        spans.push(Span::styled(c.to_string(), s.subtle()));
    }
    Line::from(spans)
}

#[cfg(test)]
mod tests {
    use kaf_design::{ColorDepth, ThemeKind};

    use super::*;

    fn s() -> Styles {
        Styles::new(ThemeKind::Dark, ColorDepth::TrueColor)
    }

    fn v(n: i32, schema: &str) -> SchemaVersion {
        SchemaVersion {
            version: n,
            id: n,
            format: "avro".into(),
            schema: schema.into(),
            ..Default::default()
        }
    }

    #[test]
    fn diff_counts_changes_on_pretty_schemas() {
        let a = v(
            1,
            r#"{"type":"record","fields":[{"name":"a","type":"string"}]}"#,
        );
        let b = v(
            2,
            r#"{"type":"record","fields":[{"name":"a","type":"string"},{"name":"b","type":"int"}]}"#,
        );
        let lines = diff_lines(&s(), Some(&a), &b);
        let text = plain(&lines);
        assert!(text.starts_with("v1 → v2  +"), "{text}");
        assert!(text.contains("+ "), "{text}");
        let same = plain(&diff_lines(&s(), Some(&a), &a));
        assert!(same.contains("No differences"));
        assert!(plain(&diff_lines(&s(), None, &a)).contains("first version"));
        let oldest_loaded = v(61, &b.schema);
        assert!(
            plain(&diff_lines(&s(), None, &oldest_loaded))
                .contains("v61: no earlier version loaded")
        );
    }

    #[test]
    fn proto_highlighting_splits_tokens() {
        let l = proto_line(&s(), "  string payment_id = 1; // id");
        let kinds: Vec<&str> = l.spans.iter().map(|x| x.content.as_ref()).collect();
        assert!(
            kinds.contains(&"string") && kinds.contains(&"1") && kinds.contains(&"// id"),
            "{kinds:?}"
        );
        let st = s();
        assert_eq!(
            l.spans
                .iter()
                .find(|x| x.content == "string")
                .unwrap()
                .style,
            st.json_key()
        );
        assert_eq!(
            l.spans.iter().find(|x| x.content == "// id").unwrap().style,
            st.subtle()
        );
    }
}
