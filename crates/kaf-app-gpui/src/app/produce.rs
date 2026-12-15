//! Single-record editor. Only the worker gets a producer or a registry handle.

use kaf_core::client::{Bytes, Header, ProduceRecord};
use kaf_core::record_codec::{InteractiveEncoding, is_schema_header};

use super::editor::{Field, SUBMIT_KEY, row};
use super::widgets::{BtnKind, banner, button, modal, segmented};
use super::*;
use crate::store::{Chip, RecRef};

const PLACEMENTS: [&str; 4] = ["", "prefix", "prefix-guid", "header"];
const MAX_FIELD: usize = 16 * 1024;
const TOO_LARGE: &str = "Fields are limited to 16 KiB. Use kaf produce for larger records.";

fn text(bytes: &[u8]) -> Result<&str, &'static str> {
    if bytes.len() > MAX_FIELD {
        return Err(TOO_LARGE);
    }
    std::str::from_utf8(bytes)
        .map_err(|_| "Cannot copy binary data. Use kaf consume --exact -o jsonl instead.")
}

/// The draft is a logical copy, not a byte replay. Never turn masking tokens,
/// malformed frames, binary data or an abbreviated preview into editable text.
impl Produce {
    pub(crate) fn copy(topic: String, r: RecRef<'_>) -> Result<Self, &'static str> {
        let meta = r.meta;
        if meta.unresolved {
            return Err("Cannot copy a record with an unresolved schema.");
        }
        for chip in [&meta.key_chip, &meta.value_chip].into_iter().flatten() {
            if !chip.encrypted.is_empty() {
                return Err("Cannot copy masked data. Produce a new record instead.");
            }
        }
        let mut encoding = InteractiveEncoding {
            key_info: meta.key_chip.as_deref().cloned(),
            value_info: meta.value_chip.as_deref().cloned(),
            ..Default::default()
        };
        let mut headers = Vec::new();
        let mut size = 0;
        for h in meta.headers.iter().flat_map(|hs| hs.iter()) {
            size += h.key.len() + h.value.as_ref().map_or(0, Bytes::len) + 8;
            if size > MAX_FIELD {
                return Err(TOO_LARGE);
            }
            if is_schema_header(&h.key) {
                let chip = if h.key == kaf_core::codec::wire::KEY_SCHEMA_ID_HEADER {
                    &meta.key_chip
                } else {
                    &meta.value_chip
                };
                if chip.as_ref().and_then(|c| c.source.as_deref()) != Some("header")
                    || encoding.schema_headers.iter().any(|old| old.key == h.key)
                {
                    return Err("Cannot copy an ambiguous or unresolved schema header.");
                }
                encoding.schema_headers.push(h.clone());
            } else {
                h.value.as_deref().map(text).transpose()?;
                headers.push(h.clone());
            }
        }
        let side = |b: &[u8]| {
            if text(b)?.chars().any(char::is_control) {
                return Err(
                    "Cannot copy control characters into a single-line field. Use kaf consume --exact -o jsonl instead.",
                );
            }
            Ok(Bytes::copy_from_slice(b))
        };
        Ok(Self {
            topic,
            encoding,
            record: ProduceRecord {
                key: r.key.map(side).transpose()?,
                value: r.value.map(side).transpose()?,
                headers,
                partition: Some(meta.partition),
                ..Default::default()
            },
        })
    }
}

pub(super) struct Editor {
    cluster: usize,
    topic: String,
    fields: [Field; 8],
    copy: bool,
    original: InteractiveEncoding,
    placement: usize,
    tombstone: bool,
    empty_key: bool,
    busy: Option<u64>,
    focus: FocusHandle,
    pub(super) error: Option<String>,
    success: Option<String>,
}

impl Editor {
    fn new(cluster: usize, draft: Produce, cx: &mut Context<KafApp>) -> Result<Self, &'static str> {
        let Produce {
            topic,
            record,
            encoding: original,
        } = draft;
        let mut headers = Vec::new();
        for h in &record.headers {
            headers.push((&h.key, h.value.as_deref().map(text).transpose()?));
        }
        let headers = if headers.is_empty() {
            String::new()
        } else {
            serde_json::to_string(&headers).unwrap_or_default()
        };
        if headers.len() > MAX_FIELD {
            return Err(TOO_LARGE);
        }
        let selector_hint = |info: &Option<Chip>| {
            info.as_ref().map_or_else(
                || "Plain text".to_string(),
                |s| {
                    format!(
                        "Keep {} · {}",
                        s.short(),
                        s.subject_version()
                            .or_else(|| s.guid.clone())
                            .unwrap_or_default()
                    )
                },
            )
        };
        let message_hint = |info: &Option<Chip>| {
            info.as_ref()
                .and_then(|s| s.message_type.clone())
                .unwrap_or_else(|| "First message".into())
        };
        let fields = [
            Field::new(
                "Key",
                "Optional",
                text(record.key.as_deref().unwrap_or_default())?,
                cx,
            ),
            Field::new(
                "Value",
                "Empty value",
                text(record.value.as_deref().unwrap_or_default())?,
                cx,
            ),
            Field::new(
                "Partition",
                "Automatic",
                &record.partition.map(|p| p.to_string()).unwrap_or_default(),
                cx,
            ),
            Field::new(
                "Headers · JSON pairs",
                r#"[["trace", "abc"], ["flag", null]]"#,
                &headers,
                cx,
            ),
            Field::new("Key schema", selector_hint(&original.key_info), "", cx),
            Field::new("Value schema", selector_hint(&original.value_info), "", cx),
            Field::new(
                "Key Protobuf type",
                message_hint(&original.key_info),
                "",
                cx,
            ),
            Field::new(
                "Value Protobuf type",
                message_hint(&original.value_info),
                "",
                cx,
            ),
        ];
        Ok(Self {
            cluster,
            topic,
            fields,
            copy: record.partition.is_some(),
            original,
            placement: 0,
            tombstone: record.value.is_none(),
            empty_key: record.key.is_some_and(|k| k.is_empty()),
            busy: None,
            focus: cx.focus_handle(),
            error: None,
            success: None,
        })
    }

    fn editable(&self) -> bool {
        self.busy.is_none() && self.success.is_none()
    }

    fn draft(&self, cx: &App) -> Result<Produce, String> {
        if self.fields.iter().any(|f| {
            f.text_input()
                .is_some_and(|input| input.read(cx).text().len() > MAX_FIELD)
        }) {
            return Err(TOO_LARGE.into());
        }
        let [
            key,
            value,
            partition,
            headers,
            key_schema,
            value_schema,
            key_proto_type,
            value_proto_type,
        ] = self.fields.each_ref().map(|f| f.text(cx));
        // Null and empty keys differ. A typed JSON null remains data, not a
        // tombstone, unless the user explicitly selects Tombstone (audit P1/P2).
        let key = (!key.is_empty() || self.empty_key).then(|| Bytes::from(key));
        if self.tombstone && key.is_none() {
            return Err("A tombstone needs a key.".into());
        }
        let partition = if partition.trim().is_empty() {
            None
        } else {
            Some(
                partition
                    .trim()
                    .parse::<i32>()
                    .ok()
                    .filter(|n| *n >= 0)
                    .ok_or("Enter a non-negative partition number or leave it blank.")?,
            )
        };
        let pairs: Vec<(String, Option<String>)> = if headers.trim().is_empty() {
            Vec::new()
        } else {
            serde_json::from_str(&headers).map_err(
                |_| r#"Use JSON header pairs, for example [["trace", "abc"], ["flag", null]]."#,
            )?
        };
        Ok(Produce {
            topic: self.topic.clone(),
            record: ProduceRecord {
                key,
                value: (!self.tombstone).then(|| Bytes::from(value)),
                partition,
                headers: pairs
                    .into_iter()
                    .map(|(k, v)| Header::new(k, v.map(Bytes::from)))
                    .collect(),
                timestamp: None,
            },
            encoding: InteractiveEncoding {
                key_schema,
                value_schema,
                key_proto_type,
                value_proto_type,
                placement: PLACEMENTS[self.placement].into(),
                ..self.original.clone()
            },
        })
    }
}

impl KafApp {
    pub(super) fn open_produce(&mut self, copy: bool, w: &mut Window, cx: &mut Context<Self>) {
        if self.producer.is_some() || self.palette.is_some() {
            return;
        }
        let topic = match self.view {
            View::Topics if !copy => self
                .topic_view
                .get(self.topic_sel)
                .and_then(|(i, _)| self.topics.get(*i as usize)),
            View::Messages => self.msgs.as_ref().map(|m| &m.topic),
            _ => return,
        };
        let Some(topic) = topic else {
            return self.show_toast("Select a topic first.", cx);
        };
        if self.cluster_read_only() {
            return self.show_toast("This cluster is read-only. No record was sent.", cx);
        }
        let topic = topic.name.clone();
        let draft = if copy {
            self.msgs
                .as_ref()
                .and_then(|m| {
                    m.sel
                        .filter(|ix| m.store_to_visible(*ix).is_some())
                        .and_then(|ix| m.store.get(ix))
                })
                .ok_or("Select a visible record first.")
                .and_then(|r| Produce::copy(topic, r))
        } else {
            Ok(Produce {
                topic,
                record: ProduceRecord {
                    value: Some(Bytes::new()),
                    ..Default::default()
                },
                encoding: Default::default(),
            })
        };
        match draft.and_then(|draft| Editor::new(self.cluster, draft, cx)) {
            Ok(editor) => {
                editor.fields[1].focus(w, cx);
                self.producer = Some(editor);
            }
            Err(e) => self.show_toast(e, cx),
        }
    }

    fn close_produce(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if self.producer.as_ref().is_some_and(|p| p.editable()) {
            self.producer = None;
            w.focus(&self.browse_focus, cx);
            cx.notify();
        }
    }

    fn submit_produce(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if self.synthetic || self.cluster_read_only() {
            return;
        }
        let Some(p) = self
            .producer
            .as_mut()
            .filter(|p| p.cluster == self.cluster && p.editable())
        else {
            return;
        };
        match p.draft(cx) {
            Ok(draft) => {
                self.next_req += 1;
                let req = self.next_req;
                if self
                    .tx
                    .send(Cmd::Produce(self.cluster, req, Box::new(draft)))
                    .is_ok()
                {
                    p.busy = Some(req);
                    p.error = None;
                    w.focus(&p.focus, cx);
                } else {
                    p.error = Some("The backend stopped. Reopen kaf to reconnect.".into());
                }
            }
            Err(e) => p.error = Some(e),
        }
        cx.notify();
    }

    pub(super) fn on_produced(&mut self, cluster: usize, req: u64, result: Result<String, String>) {
        if cluster == self.cluster
            && let Some(p) = self
                .producer
                .as_mut()
                .filter(|p| p.cluster == cluster && p.busy == Some(req))
        {
            p.busy = None;
            match result {
                Ok(message) => p.success = Some(message),
                Err(e) => p.error = Some(e),
            }
        }
    }

    pub(super) fn finish_produce(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if let Some(p) = self.producer.as_mut() {
            if let Some(message) = p.success.take() {
                self.close_produce(w, cx);
                self.show_toast(&message, cx);
            } else if p.editable() && p.focus.is_focused(w) {
                p.fields[1].focus(w, cx);
            }
        }
    }

    fn edit_produce(&mut self, cx: &mut Context<Self>, f: impl FnOnce(&mut Editor)) {
        if let Some(p) = self.producer.as_mut().filter(|p| p.editable()) {
            f(p);
            cx.notify();
        }
    }

    pub(super) fn produce_button(
        &self,
        t: &Theme,
        copy: bool,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let label = if copy { "Produce copy" } else { "Produce" };
        let enabled = !self.cluster_read_only();
        button(
            t,
            if copy { "produce-copy" } else { "produce" },
            label,
            None,
            BtnKind::Default,
            enabled,
        )
        .role(Role::Button)
        .aria_label(label)
        .child(kbd(t, if copy { "C" } else { "P" }))
        .on_click(cx.listener(move |this, _: &ClickEvent, w, cx| this.open_produce(copy, w, cx)))
        .into_any_element()
    }

    pub(super) fn render_produce(
        &self,
        t: &Theme,
        w: &Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        let p = self.producer.as_ref()?;
        let cluster = self.clusters.get(p.cluster)?;
        let busy = !p.editable();
        let can_send = !busy && !self.synthetic && !cluster.read_only;
        let placement = segmented(
            t,
            "placement",
            &[
                (0, "Automatic", String::new()),
                (1, "Prefix", String::new()),
                (2, "GUID prefix", String::new()),
                (3, "Header", String::new()),
            ],
            p.placement,
            |v| {
                Box::new(cx.listener(move |this, _: &ClickEvent, _, cx| {
                    this.edit_produce(cx, |p| p.placement = v)
                }))
            },
        );
        let [key, value, partition, headers, ks, vs, kt, vt] =
            p.fields.each_ref().map(|f| f.render(t, w, cx, busy));
        let heading = if p.copy { "Produce copy" } else { "Produce" };
        let toggle = |label, active, key| {
            button(
                t,
                label,
                label,
                None,
                if active {
                    BtnKind::Primary
                } else {
                    BtnKind::Default
                },
                !busy,
            )
            .child(kbd(t, key))
        };
        let body = div().id("producer-fields").overflow_y_scroll().flex().flex_col().gap_3().px_5().py_4()
            .child(row().child(key).child(value.when(p.tombstone, |el| el.opacity(0.45))))
            .child(row()
                .child(toggle("Empty key", p.empty_key, "Ctrl E").on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.edit_produce(cx, |p| p.empty_key = !p.empty_key))))
                .child(div().flex_1().text_size(px(size::XS)).text_color(t.text_muted).child("when blank"))
                .child(toggle("Tombstone", p.tombstone, "Ctrl T").on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.edit_produce(cx, |p| p.tombstone = !p.tombstone))))
                .child(div().flex_1().text_size(px(size::XS)).text_color(if p.tombstone { t.warning } else { t.text_muted }).child(if p.tombstone { "Value ignored" } else { "Kafka null" })))
            .child(row().child(partition).child(headers))
            .child(row().pt_2().border_t_1().border_color(t.border).child(div().font_weight(FontWeight::SEMIBOLD).child("Schema Registry"))
                .child(kbd(t, "Ctrl G")).child(div().flex_1())
                .child(div().text_color(t.text_muted).child(if cluster.has_registry { format!("Context {}", cluster.schema_context.as_deref().unwrap_or(".")) } else { "Not configured".into() })))
            .child(div().text_color(t.text_muted).text_size(px(size::SM)).child("For JSON input, choose auto, subject@version, id:42 or guid:UUID."))
            .child(row().child(ks).child(vs))
            .child(row().child(kt).child(vt))
            .child(row().child("Schema ID").child(kbd(t, "Ctrl I")).child(div().flex_1()).child(placement))
            .when(p.original.uses_registry(), |el| el.child(div().text_color(t.text_muted).child("Leave selectors blank to reuse the original schemas. Automatic keeps their framing.")))
            .when(self.synthetic, |el| el.child("Synthetic data. Select a real cluster to send records."))
            .children(p.error.as_deref().map(|e| banner(t, t.danger, Icon::Activity, "Produce failed", Some(e))));
        let panel = div()
            .id("producer")
            .key_context("Editor")
            .track_focus(&p.focus)
            .on_action(cx.listener(|this, _: &Back, w, cx| this.close_produce(w, cx)))
            .on_action(cx.listener(|this, _: &EditorNext, w, cx| {
                if let Some(p) = this.producer.as_ref().filter(|p| p.editable()) {
                    Field::step(&p.fields, false, w, cx);
                }
            }))
            .on_action(cx.listener(|this, _: &EditorPrev, w, cx| {
                if let Some(p) = this.producer.as_ref().filter(|p| p.editable()) {
                    Field::step(&p.fields, true, w, cx);
                }
            }))
            .on_action(cx.listener(|this, _: &FocusSchemas, w, cx| {
                if let Some(p) = this.producer.as_ref().filter(|p| p.editable()) {
                    p.fields[4].focus(w, cx);
                }
            }))
            .on_action(cx.listener(|this, _: &Submit, w, cx| this.submit_produce(w, cx)))
            .on_action(cx.listener(|this, _: &ToggleEmptyKey, _, cx| {
                this.edit_produce(cx, |p| p.empty_key = !p.empty_key)
            }))
            .on_action(cx.listener(|this, _: &ToggleTombstone, _, cx| {
                this.edit_produce(cx, |p| p.tombstone = !p.tombstone)
            }))
            .on_action(cx.listener(|this, _: &CyclePlacement, _, cx| {
                this.edit_produce(cx, |p| p.placement = (p.placement + 1) % PLACEMENTS.len())
            }))
            .max_h(px(
                (w.viewport_size().height.as_f32() - 92.).clamp(230., 760.)
            ))
            .flex()
            .flex_col()
            .child(
                row()
                    .h(px(48.))
                    .px_5()
                    .border_b_1()
                    .border_color(t.border)
                    .child(
                        div()
                            .text_size(px(size::LG))
                            .font_weight(FontWeight::SEMIBOLD)
                            .child(heading),
                    )
                    .child(
                        div()
                            .text_color(if cluster.env == Env::Prod {
                                t.danger
                            } else {
                                t.text_muted
                            })
                            .child(cluster.name.clone()),
                    )
                    .child(div().truncate().child(p.topic.clone())),
            )
            .child(body.when(busy, |el| el.opacity(0.65)))
            .child(
                row()
                    .border_t_1()
                    .border_color(t.border)
                    .h(px(52.))
                    .px_5()
                    .child(kbd(t, "Tab"))
                    .child(div().text_color(t.text_muted).child("Next field"))
                    .child(div().flex_1())
                    .child(
                        button(t, "cancel-produce", "Cancel", None, BtnKind::Ghost, !busy)
                            .child(kbd(t, "Esc"))
                            .on_click(
                                cx.listener(|this, _: &ClickEvent, w, cx| {
                                    this.close_produce(w, cx)
                                }),
                            ),
                    )
                    .child(
                        button(
                            t,
                            "send-record",
                            if busy { "Sending…" } else { "Send record" },
                            Some(Icon::Enter),
                            BtnKind::Primary,
                            can_send,
                        )
                        .role(Role::Button)
                        .aria_label("Send record")
                        .child(SUBMIT_KEY)
                        .on_click(
                            cx.listener(|this, _: &ClickEvent, w, cx| this.submit_produce(w, cx)),
                        ),
                    ),
            );
        Some(modal(t, 660., panel).into_any_element())
    }
}
