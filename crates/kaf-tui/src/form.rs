//! Forms for mutations: a small text editor, fields, validation and the
//! mapping to [`Mutation`]s. Pure: no I/O, no rendering (see `ui::form`).

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use kaf_core::client::OffsetTarget;

use crate::mutate::{ConfigEdit, CreateTopicSpec, Mutation, ProduceSpec, ResetSpec};

/// A text editor: one line, or several. Columns count characters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Editor {
    pub lines: Vec<String>,
    pub row: usize,
    pub col: usize,
    pub multiline: bool,
    /// First visible line, kept in view by the renderer.
    pub scroll: usize,
}

impl Editor {
    pub fn new(text: &str, multiline: bool) -> Self {
        let mut lines: Vec<String> = text.split('\n').map(str::to_string).collect();
        if !multiline {
            lines = vec![text.replace('\n', " ")];
        }
        let row = lines.len() - 1;
        let col = lines[row].chars().count();
        Self {
            lines,
            row,
            col,
            multiline,
            scroll: 0,
        }
    }

    pub fn text(&self) -> String {
        self.lines.join("\n")
    }

    pub fn is_empty(&self) -> bool {
        self.lines.iter().all(String::is_empty)
    }

    fn byte(&self, col: usize) -> usize {
        let l = &self.lines[self.row];
        l.char_indices().nth(col).map_or(l.len(), |(i, _)| i)
    }

    fn len(&self) -> usize {
        self.lines[self.row].chars().count()
    }

    pub fn insert(&mut self, c: char) {
        let at = self.byte(self.col);
        self.lines[self.row].insert(at, c);
        self.col += 1;
    }

    pub fn newline(&mut self) {
        if !self.multiline {
            return;
        }
        let at = self.byte(self.col);
        let rest = self.lines[self.row].split_off(at);
        self.row += 1;
        self.lines.insert(self.row, rest);
        self.col = 0;
    }

    pub fn backspace(&mut self) {
        if self.col > 0 {
            let at = self.byte(self.col - 1);
            self.lines[self.row].remove(at);
            self.col -= 1;
        } else if self.row > 0 {
            let line = self.lines.remove(self.row);
            self.row -= 1;
            self.col = self.len();
            self.lines[self.row].push_str(&line);
        }
    }

    pub fn delete(&mut self) {
        if self.col < self.len() {
            let at = self.byte(self.col);
            self.lines[self.row].remove(at);
        } else if self.row + 1 < self.lines.len() {
            let next = self.lines.remove(self.row + 1);
            self.lines[self.row].push_str(&next);
        }
    }

    /// Deletes the word before the cursor (ctrl-w).
    pub fn delete_word(&mut self) {
        let chars: Vec<char> = self.lines[self.row].chars().collect();
        let mut i = self.col;
        while i > 0 && chars[i - 1].is_whitespace() {
            i -= 1;
        }
        while i > 0 && !chars[i - 1].is_whitespace() {
            i -= 1;
        }
        let start = self.byte(i);
        let end = self.byte(self.col);
        self.lines[self.row].replace_range(start..end, "");
        self.col = i;
    }

    pub fn left(&mut self) {
        if self.col > 0 {
            self.col -= 1;
        } else if self.row > 0 {
            self.row -= 1;
            self.col = self.len();
        }
    }

    pub fn right(&mut self) {
        if self.col < self.len() {
            self.col += 1;
        } else if self.row + 1 < self.lines.len() {
            self.row += 1;
            self.col = 0;
        }
    }

    pub fn up(&mut self) {
        if self.row > 0 {
            self.row -= 1;
            self.col = self.col.min(self.len());
        }
    }

    pub fn down(&mut self) {
        if self.row + 1 < self.lines.len() {
            self.row += 1;
            self.col = self.col.min(self.len());
        }
    }

    pub fn home(&mut self) {
        self.col = 0;
    }

    pub fn end(&mut self) {
        self.col = self.len();
    }

    /// Handles an editing key; returns whether it was one.
    pub fn key(&mut self, k: KeyEvent) -> bool {
        let ctrl = k.modifiers.contains(KeyModifiers::CONTROL);
        match k.code {
            KeyCode::Char('u') if ctrl => {
                self.lines[self.row].clear();
                self.col = 0;
            }
            KeyCode::Char('w') if ctrl => self.delete_word(),
            KeyCode::Char('a') if ctrl => self.home(),
            KeyCode::Char('e') if ctrl => self.end(),
            KeyCode::Char(c) if !ctrl && !k.modifiers.contains(KeyModifiers::ALT) => self.insert(c),
            KeyCode::Enter => self.newline(),
            KeyCode::Backspace => self.backspace(),
            KeyCode::Delete => self.delete(),
            KeyCode::Left => self.left(),
            KeyCode::Right => self.right(),
            KeyCode::Up if self.multiline => self.up(),
            KeyCode::Down if self.multiline => self.down(),
            KeyCode::Home => self.home(),
            KeyCode::End => self.end(),
            _ => return false,
        }
        true
    }

    /// Pasted text (bracketed paste): inserted as typed. CRLF and a lone CR
    /// are one line break, not two (review F72).
    pub fn paste(&mut self, text: &str) {
        let mut chars = text.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\r' => {
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                    self.newline();
                }
                '\n' => self.newline(),
                c if c.is_control() => {}
                c => self.insert(c),
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldKind {
    Text(Editor),
    Check(bool),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub label: &'static str,
    /// Shown dimmed while the field is empty.
    pub hint: &'static str,
    pub kind: FieldKind,
    /// Visible lines of a multi-line field.
    pub height: u16,
}

impl Field {
    pub fn text(label: &'static str, hint: &'static str, value: &str) -> Self {
        Self {
            label,
            hint,
            kind: FieldKind::Text(Editor::new(value, false)),
            height: 1,
        }
    }

    pub fn area(label: &'static str, hint: &'static str, value: &str, height: u16) -> Self {
        // Prefilled text is read from the top, not the bottom.
        let mut e = Editor::new(value, true);
        e.row = 0;
        e.col = 0;
        Self {
            label,
            hint,
            kind: FieldKind::Text(e),
            height,
        }
    }

    pub fn check(label: &'static str, on: bool) -> Self {
        Self {
            label,
            hint: "",
            kind: FieldKind::Check(on),
            height: 1,
        }
    }

    fn value(&self) -> String {
        match &self.kind {
            FieldKind::Text(e) => e.text(),
            FieldKind::Check(b) => b.to_string(),
        }
    }

    fn checked(&self) -> bool {
        matches!(self.kind, FieldKind::Check(true))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FormKind {
    Produce,
    CreateTopic,
    DeleteTopic {
        name: String,
        partitions: Option<i32>,
    },
    EditConfig {
        topic: String,
        name: String,
    },
    ResetOffsets {
        group: String,
        all: Vec<(String, i32)>,
        topic: Option<String>,
    },
}

/// What submitting a valid form does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Submit {
    Mutate(Mutation),
    Plan(ResetSpec),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Form {
    pub kind: FormKind,
    pub title: String,
    /// A line under the title: what this does, or a warning.
    pub note: Option<String>,
    pub fields: Vec<Field>,
    pub focus: usize,
    /// Why the last submit failed (validation or the cluster's answer).
    pub error: Option<(String, Vec<String>)>,
    /// Waiting for the session's answer.
    pub busy: bool,
    /// The id of the request this form is waiting on, so only its own answer
    /// updates it (an abandoned request's late answer must not, review F32).
    pub req: Option<u64>,
    pub submit: &'static str,
    pub danger: bool,
}

pub enum FormEvent {
    None,
    Cancel,
    Submit,
}

impl Form {
    fn new(
        kind: FormKind,
        title: impl Into<String>,
        submit: &'static str,
        fields: Vec<Field>,
    ) -> Self {
        Self {
            kind,
            title: title.into(),
            note: None,
            fields,
            focus: 0,
            error: None,
            busy: false,
            req: None,
            submit,
            danger: false,
        }
    }

    pub fn produce(
        topic: &str,
        key: Option<&str>,
        value: Option<&str>,
        headers: &[(String, Option<String>)],
        note: Option<String>,
    ) -> Self {
        let header_text = headers
            .iter()
            .map(|(k, v)| match v {
                Some(v) => format!("{k}: {v}"),
                None => k.clone(),
            })
            .collect::<Vec<_>>()
            .join("\n");
        let value_text = value
            .and_then(pretty_json)
            .unwrap_or_else(|| value.unwrap_or_default().to_string());
        let mut f = Self::new(
            FormKind::Produce,
            "Produce message",
            "Produce",
            vec![
                Field::text("Topic", "topic name", topic),
                Field::text("Key", "empty = null key", key.unwrap_or_default()),
                Field::text("Partition", "empty = by key (default partitioner)", ""),
                Field::area("Headers", "name: value, one per line", &header_text, 3),
                Field::area("Value", "JSON or text", &value_text, 8),
                Field::check("Tombstone", value.is_none() && key.is_some()),
            ],
        );
        f.note = note;
        f.focus = if topic.is_empty() { 0 } else { 4 };
        f
    }

    pub fn create_topic() -> Self {
        Self::new(
            FormKind::CreateTopic,
            "Create topic",
            "Create",
            vec![
                Field::text("Name", "e.g. orders", ""),
                Field::text("Partitions", "empty = broker default", ""),
                Field::text("Replication", "empty = broker default", ""),
                Field::text(
                    "Configs",
                    "retention.ms=86400000, cleanup.policy=compact",
                    "",
                ),
            ],
        )
    }

    pub fn delete_topic(name: &str, partitions: Option<i32>) -> Self {
        let mut f = Self::new(
            FormKind::DeleteTopic {
                name: name.to_string(),
                partitions,
            },
            format!("Delete topic {name}"),
            "Delete topic",
            vec![Field::text("Confirm", "type the topic name", "")],
        );
        f.note = Some(match partitions {
            Some(p) => format!(
                "This permanently deletes {name}, its {p} partition{} and all records. It cannot be undone.",
                if p == 1 { "" } else { "s" }
            ),
            None => {
                format!("This permanently deletes {name} and all its records. It cannot be undone.")
            }
        });
        f.danger = true;
        f
    }

    pub fn edit_config(topic: &str, name: &str, value: &str, is_default: bool) -> Self {
        let mut f = Self::new(
            FormKind::EditConfig {
                topic: topic.to_string(),
                name: name.to_string(),
            },
            format!("Edit {name}"),
            "Apply",
            vec![
                Field::text("Value", "new value", value),
                Field::check("Remove override", false),
            ],
        );
        f.note = Some(if is_default {
            format!(
                "{name} on {topic} uses the default; setting it adds a topic override. Only this key changes."
            )
        } else {
            format!("Changes {name} on {topic} only (incremental). Other configs stay as they are.")
        });
        f
    }

    pub fn reset_offsets(group: &str, all: Vec<(String, i32)>, topic: Option<String>) -> Self {
        let topics = all
            .iter()
            .map(|(t, _)| t.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        let mut fields = vec![Field::text(
            "Reset to",
            "earliest · latest · 1234 · +10 · -1h · 2026-12-08T09:00:00Z",
            "",
        )];
        if let (Some(t), true) = (&topic, topics > 1) {
            fields.push(Field::check("Only this topic", true));
            fields[1].hint = "";
            let _ = t;
        }
        let mut f = Self::new(
            FormKind::ResetOffsets {
                group: group.to_string(),
                all,
                topic: topic.clone(),
            },
            format!("Reset offsets of {group}"),
            "Preview",
            fields,
        );
        f.note = Some("You will see every partition's old and new offset before anything changes. The group must have no active members.".into());
        f
    }

    // ---- input ----

    fn editing_multiline(&self) -> bool {
        matches!(&self.fields[self.focus].kind, FieldKind::Text(e) if e.multiline)
    }

    fn has_multiline(&self) -> bool {
        self.fields
            .iter()
            .any(|f| matches!(&f.kind, FieldKind::Text(e) if e.multiline))
    }

    pub fn key(&mut self, k: KeyEvent) -> FormEvent {
        if self.busy {
            return if k.code == KeyCode::Esc {
                FormEvent::Cancel
            } else {
                FormEvent::None
            };
        }
        let ctrl = k.modifiers.contains(KeyModifiers::CONTROL);
        match k.code {
            KeyCode::Esc => return FormEvent::Cancel,
            KeyCode::Char('s') if ctrl => return FormEvent::Submit,
            KeyCode::Tab | KeyCode::Down if !self.editing_multiline() || k.code == KeyCode::Tab => {
                self.focus = (self.focus + 1) % self.fields.len();
                return FormEvent::None;
            }
            KeyCode::BackTab => {
                self.focus = (self.focus + self.fields.len() - 1) % self.fields.len();
                return FormEvent::None;
            }
            KeyCode::Up if !self.editing_multiline() => {
                self.focus = (self.focus + self.fields.len() - 1) % self.fields.len();
                return FormEvent::None;
            }
            KeyCode::Enter if !self.editing_multiline() => {
                // Single-line forms submit; with a multi-line editor Enter
                // moves on so a stray Enter doesn't send a message.
                if self.has_multiline() && self.focus + 1 < self.fields.len() {
                    self.focus += 1;
                    return FormEvent::None;
                }
                return FormEvent::Submit;
            }
            _ => {}
        }
        self.error = None;
        match &mut self.fields[self.focus].kind {
            FieldKind::Text(e) => {
                e.key(k);
            }
            FieldKind::Check(b) => {
                if matches!(
                    k.code,
                    KeyCode::Char(' ') | KeyCode::Enter | KeyCode::Left | KeyCode::Right
                ) {
                    *b = !*b;
                }
            }
        }
        FormEvent::None
    }

    pub fn paste(&mut self, text: &str) {
        if let FieldKind::Text(e) = &mut self.fields[self.focus].kind {
            e.paste(text);
            self.error = None;
        }
    }

    // ---- validation ----

    fn text_of(&self, i: usize) -> String {
        self.fields[i].value()
    }

    /// Live feedback under the value editor of the produce form.
    pub fn json_status(&self) -> Option<Result<String, String>> {
        if self.kind != FormKind::Produce {
            return None;
        }
        let value = self.text_of(4);
        if self.fields[5].checked() {
            return Some(Ok("tombstone: the value is null".into()));
        }
        let t = value.trim();
        if t.is_empty() {
            return Some(Ok("empty value".into()));
        }
        Some(match json_check(t) {
            Some(Ok(())) => Ok("valid JSON".into()),
            Some(Err(e)) => Err(e),
            None => Ok("plain text".into()),
        })
    }

    pub fn validate(&self) -> Result<Submit, String> {
        match &self.kind {
            FormKind::Produce => {
                let topic = self.text_of(0).trim().to_string();
                if topic.is_empty() {
                    return Err("Enter a topic.".into());
                }
                let partition =
                    match self.text_of(2).trim() {
                        "" => None,
                        p => Some(p.parse::<i32>().ok().filter(|p| *p >= 0).ok_or_else(|| {
                            format!("Partition must be a number like 0, got {p:?}.")
                        })?),
                    };
                let headers = parse_headers(&self.text_of(3))?;
                let key = Some(self.text_of(1)).filter(|k| !k.is_empty());
                let tombstone = self.fields[5].checked();
                let value = self.text_of(4);
                if let (false, Some(Err(e))) = (tombstone, json_check(value.trim())) {
                    return Err(format!("The value looks like JSON but isn't valid: {e}"));
                }
                if tombstone && key.is_none() {
                    return Err("A tombstone needs a key (it deletes that key when the topic is compacted).".into());
                }
                Ok(Submit::Mutate(Mutation::Produce(ProduceSpec {
                    topic,
                    key,
                    value: (!tombstone).then_some(value),
                    headers,
                    partition,
                })))
            }
            FormKind::CreateTopic => {
                let name = self.text_of(0).trim().to_string();
                if name.is_empty() {
                    return Err("Enter a topic name.".into());
                }
                if let Some(c) = name
                    .chars()
                    .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
                {
                    return Err(format!(
                        "Topic names may contain letters, digits, . _ and -; found {c:?}."
                    ));
                }
                let partitions = match self.text_of(1).trim() {
                    "" => None,
                    p => Some(p.parse::<i32>().ok().filter(|p| *p > 0).ok_or_else(|| {
                        format!("Partitions must be a positive number, got {p:?}.")
                    })?),
                };
                let replication_factor = match self.text_of(2).trim() {
                    "" => None,
                    r => Some(r.parse::<i16>().ok().filter(|r| *r > 0).ok_or_else(|| {
                        format!("Replication must be a positive number, got {r:?}.")
                    })?),
                };
                let configs = match self.text_of(3).trim() {
                    "" => Vec::new(),
                    c => {
                        // "a=1, b=2": a comma starts a new pair only when
                        // a config name follows it directly.
                        let compact = c.split(',').map(str::trim).collect::<Vec<_>>().join(",");
                        kaf_core::topics::parse_set_config_args(&[compact])
                            .map_err(|e| e.to_string())?
                    }
                };
                Ok(Submit::Mutate(Mutation::CreateTopic(CreateTopicSpec {
                    name,
                    partitions,
                    replication_factor,
                    configs,
                })))
            }
            FormKind::DeleteTopic { name, .. } => {
                if self.text_of(0).trim() == name {
                    Ok(Submit::Mutate(Mutation::DeleteTopic(name.clone())))
                } else {
                    Err(format!("Type {name} exactly to confirm."))
                }
            }
            FormKind::EditConfig { topic, name } => {
                let edit = if self.fields[1].checked() {
                    ConfigEdit::Reset { name: name.clone() }
                } else {
                    let v = self.text_of(0);
                    if v.is_empty() {
                        return Err(
                            "Enter a value, or tick Remove override to use the default.".into()
                        );
                    }
                    ConfigEdit::Set {
                        name: name.clone(),
                        value: v,
                    }
                };
                Ok(Submit::Mutate(Mutation::AlterConfig {
                    topic: topic.clone(),
                    edit,
                }))
            }
            FormKind::ResetOffsets { group, all, topic } => {
                let to = self.text_of(0).trim().to_string();
                if to.is_empty() {
                    return Err(
                        "Enter where to reset to: earliest, latest, an offset, +10, -1h or a time."
                            .into(),
                    );
                }
                to.parse::<OffsetTarget>().map_err(|e| e.to_string())?;
                let only = self.fields.get(1).is_some_and(Field::checked);
                let partitions: Vec<(String, i32)> = all
                    .iter()
                    .filter(|(t, _)| !only || Some(t) == topic.as_ref())
                    .cloned()
                    .collect();
                if partitions.is_empty() {
                    return Err("This group has no partitions to reset.".into());
                }
                Ok(Submit::Plan(ResetSpec {
                    group: group.clone(),
                    to,
                    partitions,
                }))
            }
        }
    }
}

/// `Some(Ok)` / `Some(Err)` when `s` looks like JSON (starts with { [ or "),
/// `None` for plain text.
pub fn json_check(s: &str) -> Option<Result<(), String>> {
    let t = s.trim_start();
    if !(t.starts_with('{') || t.starts_with('[') || t.starts_with('"')) {
        return None;
    }
    Some(match serde_json::from_str::<serde_json::Value>(s) {
        Ok(_) => Ok(()),
        Err(e) => Err(format!(
            "line {}, column {}: {}",
            e.line(),
            e.column(),
            short_json_error(&e)
        )),
    })
}

fn short_json_error(e: &serde_json::Error) -> String {
    // serde_json appends " at line L column C"; the position is shown separately.
    let s = e.to_string();
    s.split(" at line ").next().unwrap_or(&s).to_string()
}

/// Pretty-prints JSON objects and arrays for editing; `None` otherwise.
fn pretty_json(s: &str) -> Option<String> {
    let t = s.trim_start();
    if !(t.starts_with('{') || t.starts_with('[')) {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(s).ok()?;
    serde_json::to_string_pretty(&v).ok()
}

/// `name: value` or `name=value` per line; a line with neither is a header
/// with a null value.
pub fn parse_headers(text: &str) -> Result<Vec<(String, Option<String>)>, String> {
    let mut out = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let split = line.find([':', '=']);
        let (k, v) = match split {
            Some(at) => (
                line[..at].trim(),
                Some(line[at + 1..].trim_start().to_string()),
            ),
            None => (line, None),
        };
        if k.is_empty() || k.chars().any(char::is_whitespace) {
            return Err(format!(
                "Header line {}: expected \"name: value\", got {line:?}.",
                i + 1
            ));
        }
        out.push((k.to_string(), v));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(c: KeyCode) -> KeyEvent {
        KeyEvent::new(c, KeyModifiers::NONE)
    }

    fn type_into(f: &mut Form, s: &str) {
        for c in s.chars() {
            f.key(key(KeyCode::Char(c)));
        }
    }

    #[test]
    fn pasted_crlf_and_cr_are_one_line_break() {
        // Review F72: CRLF used to insert a blank line after every line.
        let mut e = Editor::new("", true);
        e.paste("a\r\nb\rc\nd\r\n\r\ne");
        assert_eq!(e.text(), "a\nb\nc\nd\n\ne");
    }

    #[test]
    fn editor_edits_lines_and_unicode() {
        let mut e = Editor::new("héllo", true);
        e.key(key(KeyCode::Left));
        e.key(key(KeyCode::Backspace));
        assert_eq!(e.text(), "hélo");
        e.key(key(KeyCode::Enter));
        type_into_editor(&mut e, "wörld");
        assert_eq!(e.text(), "hél\nwörldo");
        e.key(key(KeyCode::Up));
        e.key(key(KeyCode::End));
        e.key(key(KeyCode::Delete));
        assert_eq!(e.text(), "hélwörldo");
        let mut w = Editor::new("one two  ", false);
        w.delete_word();
        assert_eq!(w.text(), "one ");
        assert_eq!(
            Editor::new("a\nb", false).text(),
            "a b",
            "single-line flattens"
        );
    }

    fn type_into_editor(e: &mut Editor, s: &str) {
        for c in s.chars() {
            e.key(key(KeyCode::Char(c)));
        }
    }

    #[test]
    fn json_validation_names_the_position() {
        assert_eq!(json_check("plain"), None);
        assert!(json_check("{\"a\":1}").unwrap().is_ok());
        let e = json_check("{\"a\":\n  1,}").unwrap().unwrap_err();
        assert!(e.starts_with("line 2, column"), "{e}");
    }

    #[test]
    fn produce_form_builds_a_record() {
        let mut f = Form::produce("orders", None, None, &[], None);
        f.focus = 1;
        type_into(&mut f, "cus-1");
        f.focus = 3;
        type_into(&mut f, "trace-id: abc");
        f.focus = 4;
        type_into(&mut f, "{\"a\":1}");
        assert_eq!(f.json_status(), Some(Ok("valid JSON".into())));
        let Submit::Mutate(Mutation::Produce(p)) = f.validate().unwrap() else {
            panic!()
        };
        assert_eq!(p.topic, "orders");
        assert_eq!(p.key.as_deref(), Some("cus-1"));
        assert_eq!(p.value.as_deref(), Some("{\"a\":1}"));
        assert_eq!(p.headers, vec![("trace-id".into(), Some("abc".into()))]);
        assert_eq!(p.partition, None);
        // Invalid JSON blocks the send.
        type_into(&mut f, "}");
        assert!(f.json_status().unwrap().is_err());
        assert!(f.validate().unwrap_err().contains("isn't valid"));
    }

    #[test]
    fn tombstone_needs_a_key_and_nulls_the_value() {
        let mut f = Form::produce("t", None, None, &[], None);
        f.fields[5] = Field::check("Tombstone", true);
        assert!(f.validate().unwrap_err().contains("needs a key"));
        f.focus = 1;
        type_into(&mut f, "k");
        let Submit::Mutate(Mutation::Produce(p)) = f.validate().unwrap() else {
            panic!()
        };
        assert_eq!((p.key.as_deref(), p.value), (Some("k"), None));
    }

    #[test]
    fn produce_copy_prefills_pretty_json_and_headers() {
        let f = Form::produce(
            "orders",
            Some("k"),
            Some("{\"a\":1}"),
            &[("h".into(), None)],
            None,
        );
        assert_eq!(f.text_of(4), "{\n  \"a\": 1\n}");
        assert_eq!(f.text_of(3), "h");
        assert_eq!(f.focus, 4);
    }

    #[test]
    fn delete_requires_typing_the_name() {
        let mut f = Form::delete_topic("orders", Some(12));
        assert!(f.danger);
        type_into(&mut f, "order");
        assert!(f.validate().is_err());
        type_into(&mut f, "s");
        assert_eq!(
            f.validate().unwrap(),
            Submit::Mutate(Mutation::DeleteTopic("orders".into()))
        );
        assert!(matches!(f.key(key(KeyCode::Enter)), FormEvent::Submit));
    }

    #[test]
    fn create_topic_defaults_and_validation() {
        let mut f = Form::create_topic();
        assert!(f.validate().is_err());
        type_into(&mut f, "tui.new");
        let Submit::Mutate(Mutation::CreateTopic(c)) = f.validate().unwrap() else {
            panic!()
        };
        assert_eq!(
            (c.partitions, c.replication_factor),
            (None, None),
            "broker defaults (audit T4)"
        );
        f.focus = 1;
        type_into(&mut f, "0");
        assert!(f.validate().unwrap_err().contains("positive"));
        f.fields[1] = Field::text("Partitions", "", "6");
        f.fields[3] = Field::text(
            "Configs",
            "",
            "cleanup.policy=compact,delete, retention.ms=1000",
        );
        let Submit::Mutate(Mutation::CreateTopic(c)) = f.validate().unwrap() else {
            panic!()
        };
        assert_eq!(c.partitions, Some(6));
        assert_eq!(
            c.configs,
            vec![
                ("cleanup.policy".into(), "compact,delete".into()),
                ("retention.ms".into(), "1000".into())
            ]
        );
        f.fields[0] = Field::text("Name", "", "bad name");
        assert!(f.validate().unwrap_err().contains("letters"));
    }

    #[test]
    fn edit_config_is_incremental() {
        let mut f = Form::edit_config("orders", "retention.ms", "604800000", false);
        assert_eq!(
            f.validate().unwrap(),
            Submit::Mutate(Mutation::AlterConfig {
                topic: "orders".into(),
                edit: ConfigEdit::Set {
                    name: "retention.ms".into(),
                    value: "604800000".into()
                }
            })
        );
        f.focus = 1;
        f.key(key(KeyCode::Char(' ')));
        assert!(matches!(
            f.validate().unwrap(),
            Submit::Mutate(Mutation::AlterConfig {
                edit: ConfigEdit::Reset { .. },
                ..
            })
        ));
    }

    #[test]
    fn reset_offsets_scopes_to_the_topic() {
        let all = vec![
            ("a".to_string(), 0),
            ("a".to_string(), 1),
            ("b".to_string(), 0),
        ];
        let mut f = Form::reset_offsets("g", all, Some("a".into()));
        assert!(f.validate().is_err());
        type_into(&mut f, "earliest");
        let Submit::Plan(p) = f.validate().unwrap() else {
            panic!()
        };
        assert_eq!(p.partitions.len(), 2, "scoped to topic a by default");
        f.fields[1] = Field::check("Only this topic", false);
        let Submit::Plan(p) = f.validate().unwrap() else {
            panic!()
        };
        assert_eq!(p.partitions.len(), 3);
        f.fields[0] = Field::text("Reset to", "", "someday");
        assert!(
            f.validate().is_err(),
            "unparseable targets fail before any request"
        );
    }

    #[test]
    fn enter_moves_on_in_forms_with_editors_and_tab_cycles() {
        let mut f = Form::produce("t", None, None, &[], None);
        f.focus = 0;
        assert!(matches!(f.key(key(KeyCode::Enter)), FormEvent::None));
        assert_eq!(f.focus, 1);
        f.focus = 4;
        f.key(key(KeyCode::Enter));
        assert_eq!(f.text_of(4), "\n", "newline in the value editor");
        f.key(key(KeyCode::Tab));
        assert_eq!(f.focus, 5);
        f.key(key(KeyCode::Tab));
        assert_eq!(f.focus, 0);
        assert!(matches!(
            f.key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL)),
            FormEvent::Submit
        ));
    }

    #[test]
    fn header_parsing() {
        assert_eq!(
            parse_headers("a: 1\nb=2\n\nc").unwrap(),
            vec![
                ("a".into(), Some("1".into())),
                ("b".into(), Some("2".into())),
                ("c".into(), None)
            ]
        );
        assert!(parse_headers("two words: x").is_err());
    }
}
