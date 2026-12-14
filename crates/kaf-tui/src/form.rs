//! Forms for mutations: a small text editor, fields, validation and the
//! mapping to [`Mutation`]s. Pure: no I/O, no rendering (see `ui::form`).

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use kaf_core::client::OffsetTarget;
use kaf_core::codec::wire;
use kaf_core::record::format::DecodedRecord;
use kaf_core::record_codec::{InteractiveEncoding, is_schema_header};
use kaf_core::schema_admin::{ActionKind, SchemaAction};

use crate::mutate::{ConfigEdit, CreateTopicSpec, Mutation, ProduceSpec, ResetSpec};
use crate::records;

mod manage;

// The produce editor has two panels, each with its own tab cycle.
const KEY_SCHEMA: usize = 6;
const KEY_PROTO: usize = 7;
const VALUE_SCHEMA: usize = 8;
const VALUE_PROTO: usize = 9;
const PLACEMENT: usize = 10;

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
    /// are one line break, not two.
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
    /// Shown as dots unless it is a secret reference (`env:`, `keyring:`, ...).
    pub secret: bool,
}

impl Field {
    pub fn text(label: &'static str, hint: &'static str, value: &str) -> Self {
        Self {
            label,
            hint,
            kind: FieldKind::Text(Editor::new(value, false)),
            height: 1,
            secret: false,
        }
    }

    pub fn secret(label: &'static str, hint: &'static str) -> Self {
        Self {
            secret: true,
            ..Self::text(label, hint, "")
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
            secret: false,
        }
    }

    pub fn check(label: &'static str, on: bool) -> Self {
        Self {
            label,
            hint: "",
            kind: FieldKind::Check(on),
            height: 1,
            secret: false,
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
    Schema(ActionKind),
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
    /// The credentials an import lacks (RFC 0011).
    ImportCredentials {
        provider: String,
        key: crate::manage::DiscKey,
        missing: kaf_core::provider::Missing,
    },
    AddCluster,
    EditCluster {
        name: String,
        /// The field texts as opened: only changed fields are saved.
        orig: Vec<String>,
        sasl: bool,
    },
    RenameCluster {
        name: String,
    },
    RemoveCluster {
        name: String,
    },
    AddProvider,
    EditProvider {
        name: String,
        type_id: String,
        settings: serde_yaml_ng::Mapping,
    },
    RemoveProvider {
        name: String,
    },
}

/// What submitting a valid form does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Submit {
    Mutate(Mutation),
    Plan(ResetSpec),
    /// A config change, run by the manager.
    Manage(crate::manage::Op),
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
    /// updates it (an abandoned request's late answer must not).
    pub req: Option<u64>,
    pub submit: &'static str,
    pub danger: bool,
    /// Original writer and ID headers stay out of editable fields on copy.
    original: Option<Box<InteractiveEncoding>>,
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
            original: None,
        }
    }

    pub fn schema(action: SchemaAction) -> Self {
        let kind = action.kind;
        let fields = kind
            .fields()
            .iter()
            .zip(action.values)
            .map(|(&(label, hint), value)| Field::text(label, hint, &value))
            .collect();
        let mut f = Self::new(FormKind::Schema(kind), kind.title(), kind.title(), fields);
        f.danger = matches!(kind, ActionKind::Delete | ActionKind::Purge);
        f.note = match kind {
            ActionKind::Delete => {
                Some("Soft-deleted versions disappear from active subject lists.".into())
            }
            ActionKind::Purge => {
                Some("Permanent deletion cannot be undone. Records may become unreadable.".into())
            }
            ActionKind::Export => {
                Some("Backups include sensitive properties. Choose a private directory.".into())
            }
            ActionKind::Import => Some(
                "Use Preview import first. Earlier registrations remain if a later one fails."
                    .into(),
            ),
            _ => None,
        };
        f
    }

    pub fn produce(
        topic: &str,
        key: Option<&str>,
        value: Option<&str>,
        headers: &[(String, Option<String>)],
        original: Option<Box<InteractiveEncoding>>,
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
        let selector = "auto · subject[@version] · id:N · guid:UUID";
        let proto = "optional full message name";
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
                Field::text("Key schema", selector, ""),
                Field::text("Key Protobuf", proto, ""),
                Field::text("Value schema", selector, ""),
                Field::text("Value Protobuf", proto, ""),
                Field::text("ID placement", "prefix · prefix-guid · header", ""),
            ],
        );
        f.original = original;
        f.focus = if topic.is_empty() { 0 } else { 4 };
        f
    }

    /// Copy the decoded documents, not the table's previews. Re-encoding must
    /// preserve each writer and placement (including numeric schema headers).
    pub fn produce_copy(topic: &str, d: &DecodedRecord) -> Result<Self, String> {
        let mut original = InteractiveEncoding::default();
        for (key, side, decoded, header, info) in [
            (
                true,
                "key",
                &d.key,
                wire::KEY_SCHEMA_ID_HEADER,
                &mut original.key_info,
            ),
            (
                false,
                "value",
                &d.value,
                wire::VALUE_SCHEMA_ID_HEADER,
                &mut original.value_info,
            ),
        ] {
            if records::unresolved(d, key) {
                return Err(format!(
                    "Can't copy an unresolved {side}. Check the registry and context."
                ));
            }
            if let Some(schema) = decoded.as_ref().and_then(|v| v.schema.as_ref()) {
                if !schema.encrypted.is_empty() {
                    return Err(format!(
                        "Can't copy a masked {side}. Press p for a new record."
                    ));
                }
                let mut ids = d.record.headers.iter().filter(|h| h.key == header);
                let id = ids.next();
                let valid = match schema.source.as_deref() {
                    Some("prefix-v0") => id.is_none() && schema.id.is_some(),
                    Some("prefix-v1") => id.is_none() && schema.guid.is_some(),
                    Some("header") => {
                        id.and_then(|h| h.value.as_deref())
                            .and_then(wire::parse_header_value)
                            .is_some()
                            && ids.next().is_none()
                    }
                    _ => false,
                };
                if !valid {
                    return Err(format!(
                        "Can't verify the {side} schema ID. Press p for a new record."
                    ));
                }
                *info = Some(schema.clone());
            }
        }
        original.schema_headers = d
            .record
            .headers
            .iter()
            .filter(|h| is_schema_header(&h.key))
            .cloned()
            .collect();
        let mut row = records::row(d);
        if !row.binary.is_empty() {
            return Err(
                "Can't copy binary fields into a text editor. Use kaf consume --exact -o jsonl."
                    .into(),
            );
        }
        row.headers.retain(|(key, _)| !is_schema_header(key));
        // The text editor treats an empty key as absent and a newline as a
        // header separator. Refuse copies that would change data (audit C7).
        let unsafe_text = row
            .key
            .as_deref()
            .is_some_and(|k| k.is_empty() || k.contains(char::is_control))
            || row
                .value
                .as_deref()
                .is_some_and(|v| v.chars().any(|c| c.is_control() && c != '\n'))
            || row.headers.iter().any(|(k, v)| {
                k.contains(char::is_control)
                    || v.as_deref().is_some_and(|v| v.contains(char::is_control))
            });
        let form = Self::produce(
            topic,
            row.key.as_deref(),
            row.value.as_deref(),
            &row.headers,
            Some(Box::new(original)),
        );
        if unsafe_text
            || (row.value.is_none() && row.key.is_none())
            || parse_headers(&form.text_of(3)).as_ref() != Ok(&row.headers)
        {
            return Err("Can't copy this record as text without changing it. Use kaf consume --exact -o jsonl.".into());
        }
        Ok(form)
    }

    pub fn schema_panel(&self) -> bool {
        self.kind == FormKind::Produce && self.focus >= KEY_SCHEMA
    }

    pub fn visible_fields(&self) -> std::ops::Range<usize> {
        if self.schema_panel() {
            KEY_SCHEMA..self.fields.len()
        } else if self.kind == FormKind::Produce {
            0..KEY_SCHEMA
        } else {
            0..self.fields.len()
        }
    }

    /// Empty selectors keep the original writer, including its type and ID
    /// placement. Show that choice without filling in an explicit selector.
    pub fn produce_note(&self) -> Option<String> {
        if self.kind != FormKind::Produce {
            return None;
        }
        let mut sides = Vec::new();
        let original = self.original.as_deref();
        let placement = self.text_of(PLACEMENT);
        for (side, field, info) in [
            (
                "Key",
                KEY_SCHEMA,
                original.and_then(|s| s.key_info.as_ref()),
            ),
            (
                "Value",
                VALUE_SCHEMA,
                original.and_then(|s| s.value_info.as_ref()),
            ),
        ] {
            let selector = self.text_of(field);
            let (name, source) = if !selector.trim().is_empty() {
                (selector, "default")
            } else if let Some(s) = info {
                let c = records::chip(s);
                (
                    c.subject_version().unwrap_or_else(|| c.short()),
                    s.source.as_deref().unwrap_or("prefix"),
                )
            } else {
                continue;
            };
            let source = if placement.trim().is_empty() {
                source
            } else {
                placement.trim()
            };
            sides.push(format!(
                "{side}: {} ({})",
                crate::fmt::truncate(&name, 32),
                crate::fmt::truncate(source, 12)
            ));
        }
        if self.schema_panel() {
            sides.push("Enter JSON for each side with a schema. Use :.context:subject for another context. Blank fields keep the original encoding or default to plain text.".into());
        }
        (!sides.is_empty()).then(|| sides.join("  ·  "))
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
        let fields = self.visible_fields();
        match k.code {
            KeyCode::Esc => return FormEvent::Cancel,
            KeyCode::Char('g') if ctrl && self.kind == FormKind::Produce => {
                self.focus = if self.schema_panel() { 4 } else { KEY_SCHEMA };
                return FormEvent::None;
            }
            KeyCode::Char('s') if ctrl => return FormEvent::Submit,
            KeyCode::Tab | KeyCode::Down if !self.editing_multiline() || k.code == KeyCode::Tab => {
                self.focus = fields.start + (self.focus - fields.start + 1) % fields.len();
                return FormEvent::None;
            }
            KeyCode::BackTab | KeyCode::Up
                if !self.editing_multiline() || k.code == KeyCode::BackTab =>
            {
                self.focus =
                    fields.start + (self.focus - fields.start + fields.len() - 1) % fields.len();
                return FormEvent::None;
            }
            KeyCode::Enter if !self.editing_multiline() => {
                // Single-line forms submit; with a multi-line editor Enter
                // moves on so a stray Enter doesn't send a message.
                if self.schema_panel() && self.focus == PLACEMENT {
                    self.focus = 4;
                    return FormEvent::None;
                }
                if self.has_multiline() && self.focus + 1 < fields.end {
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
        if !self.busy
            && let FieldKind::Text(e) = &mut self.fields[self.focus].kind
        {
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
        if self.kind != FormKind::Produce || self.schema_panel() {
            return None;
        }
        let value = self.text_of(4);
        if self.fields[5].checked() {
            return Some(Ok("tombstone: the value is null".into()));
        }
        let t = value.trim();
        if !self.text_of(VALUE_SCHEMA).trim().is_empty()
            || self
                .original
                .as_ref()
                .is_some_and(|o| o.value_info.is_some())
        {
            return Some(json_document(t).map(|()| "valid JSON".into()));
        }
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
            FormKind::Schema(kind) => Ok(Submit::Mutate(Mutation::Schema(SchemaAction {
                kind: *kind,
                values: self.fields.iter().map(Field::value).collect(),
            }))),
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
                if headers.iter().any(|(name, _)| is_schema_header(name)) {
                    return Err("Schema ID headers are generated automatically. Use ctrl-g to choose placement.".into());
                }
                let mut encoding = self.original.clone().unwrap_or_default();
                encoding.key_schema = self.text_of(KEY_SCHEMA);
                encoding.key_proto_type = self.text_of(KEY_PROTO);
                encoding.value_schema = self.text_of(VALUE_SCHEMA);
                encoding.value_proto_type = self.text_of(VALUE_PROTO);
                encoding.placement = self.text_of(PLACEMENT);
                let key = Some(self.text_of(1)).filter(|k| !k.is_empty());
                let tombstone = self.fields[5].checked();
                let value = self.text_of(4);
                if !encoding.key_schema.trim().is_empty() || encoding.key_info.is_some() {
                    let k = key
                        .as_deref()
                        .ok_or("Enter a JSON key or clear the key schema.")?;
                    json_document(k).map_err(|e| format!("Key must be JSON: {e}"))?;
                }
                if !tombstone {
                    if !encoding.value_schema.trim().is_empty() || encoding.value_info.is_some() {
                        json_document(&value).map_err(|e| format!("Value must be JSON: {e}"))?;
                    } else if let Some(Err(e)) = json_check(value.trim()) {
                        return Err(format!("The value looks like JSON but isn't valid: {e}"));
                    }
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
                    encoding,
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
            FormKind::ImportCredentials { .. }
            | FormKind::AddCluster
            | FormKind::EditCluster { .. }
            | FormKind::RenameCluster { .. }
            | FormKind::RemoveCluster { .. }
            | FormKind::AddProvider
            | FormKind::EditProvider { .. }
            | FormKind::RemoveProvider { .. } => self.validate_manage(),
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
    Some(json_document(s))
}

fn json_document(s: &str) -> Result<(), String> {
    serde_json::from_str::<&serde_json::value::RawValue>(s)
        .map(|_| ())
        .map_err(|e| {
            format!(
                "line {}, column {}: {}",
                e.line(),
                e.column(),
                short_json_error(&e)
            )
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
    let pretty = serde_json::to_string_pretty(&v).ok()?;
    // Never round a number or discard duplicate fields in an editable copy.
    let minify = kaf_core::record::json::minify;
    (minify(&pretty) == minify(s)).then_some(pretty)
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
        // CRLF used to insert a blank line after every line.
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
    fn unedited_copies_preserve_duplicate_fields_and_precision_sensitive_numbers() {
        let mut row = crate::demo::Demo::records_at("orders", crate::demo::T0, 1).remove(0);
        for text in [
            r#"{"n":1,"n":2}"#,
            r#"{"n":1.2345678901234567890123456789}"#,
            r#"{"n":1}"#,
        ] {
            row.value.as_mut().unwrap().json = serde_json::from_str(text).unwrap();
            let form = Form::produce_copy("orders", &row).unwrap();
            let Submit::Mutate(Mutation::Produce(p)) = form.validate().unwrap() else {
                panic!()
            };
            let expected = if text == r#"{"n":1}"# {
                "{\n  \"n\": 1\n}"
            } else {
                text
            };
            assert_eq!(form.text_of(4), expected);
            assert_eq!(p.value.as_deref(), Some(expected));
        }
    }

    #[test]
    fn schema_panel_keeps_an_independent_tab_cycle_and_validates_both_documents() {
        let mut f = Form::produce("t", Some("plain"), Some("null"), &[], None);
        let toggle = KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL);
        f.key(toggle);
        assert!(f.schema_panel());
        let values = [
            ":.store:customer@3",
            "shop.Key",
            "auto",
            "shop.Order",
            "header",
        ];
        for input in values {
            type_into(&mut f, input);
            f.key(key(KeyCode::Tab));
        }
        assert_eq!(f.focus, KEY_SCHEMA);
        f.key(toggle);
        assert_eq!(f.focus, 4);
        assert!(f.validate().unwrap_err().contains("Key must be JSON"));
        f.fields[1] = Field::text("Key", "", "{}");
        let Submit::Mutate(Mutation::Produce(p)) = f.validate().unwrap() else {
            panic!()
        };
        let enc = p.encoding;
        assert_eq!(
            [
                enc.key_schema,
                enc.key_proto_type,
                enc.value_schema,
                enc.value_proto_type,
                enc.placement
            ],
            values
        );
        assert_eq!(p.value.as_deref(), Some("null")); // a JSON document (audit P2)
        f.fields[4] = Field::area("Value", "", "bad", 8);
        assert!(f.json_status().unwrap().is_err());
        assert!(f.validate().unwrap_err().contains("Value must be JSON"));
        f.fields[5] = Field::check("Tombstone", true);
        let Submit::Mutate(Mutation::Produce(p)) = f.validate().unwrap() else {
            panic!()
        };
        assert_eq!(p.value, None);
        f.fields[3] = Field::area("Headers", "", "__key_schema_id: forged", 3);
        assert!(
            f.validate()
                .unwrap_err()
                .contains("generated automatically")
        );
    }

    #[test]
    fn schema_copy_keeps_numeric_headers_and_types_and_rejects_unsafe_data() {
        use kaf_core::record::decode::{Decoded, SchemaInfo};
        use kaf_core::record::{Bytes, Header};
        let mut d = crate::demo::Demo::records_at("orders", crate::demo::T0, 1).remove(0);
        let info = SchemaInfo {
            format: "protobuf".into(),
            id: Some(255),
            message_type: Some("acme.Invoice".into()),
            context: Some(".billing".into()),
            source: Some("header".into()),
            ..Default::default()
        };
        d.key = Some(Decoded::from_value(
            &serde_json::json!({"id":1}),
            Some(info.clone()),
        ));
        let id = Header::new(
            wire::KEY_SCHEMA_ID_HEADER,
            Some(Bytes::from_static(&[0, 0, 0, 0, 255, 0])),
        );
        d.record.headers.push(id.clone());
        let f = Form::produce_copy("orders", &d).unwrap();
        let Submit::Mutate(Mutation::Produce(p)) = f.validate().unwrap() else {
            panic!()
        };
        assert_eq!(p.encoding.key_info, Some(info));
        assert_eq!(p.encoding.value_info, d.value.as_ref().unwrap().schema);
        assert_eq!(p.encoding.schema_headers, std::slice::from_ref(&id));
        assert!(p.headers.iter().all(|(name, _)| !is_schema_header(name)));
        d.record.headers.push(id);
        assert!(Form::produce_copy("orders", &d).is_err(), "duplicate IDs");
        d.record.headers.pop();
        d.key
            .as_mut()
            .unwrap()
            .schema
            .as_mut()
            .unwrap()
            .encrypted
            .push("$.id".into());
        assert!(
            Form::produce_copy("orders", &d)
                .unwrap_err()
                .contains("masked key")
        );
        d.key = None;
        assert!(
            Form::produce_copy("orders", &d)
                .unwrap_err()
                .contains("unresolved key")
        );
        d.record.headers.pop();
        d.record
            .headers
            .push(Header::new("x", Some(Bytes::from_static(b"one\ny: two"))));
        assert!(
            Form::produce_copy("orders", &d).is_err(),
            "header injection"
        );
        d.record.headers.pop();
        d.record.key = Some(Bytes::new());
        assert!(
            Form::produce_copy("orders", &d).is_err(),
            "empty key must not turn null"
        );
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
