//! Registry actions. The form only holds text: policy checks, file access and
//! registry operations run on the cluster worker through kaf-core.

use kaf_core::schema_admin::{ActionKind, COMPAT_LEVELS, MODES, SchemaAction};

use super::editor::{Field, SUBMIT_KEY, row};
use super::widgets::{BtnKind, banner, button, modal};
use super::*;

pub(super) struct Dialog {
    cluster: usize,
    kind: ActionKind,
    fields: Vec<Field>,
    focus: FocusHandle,
    busy: Option<u64>,
    pub(super) error: Option<String>,
    result: Option<String>,
}

impl KafApp {
    pub(super) fn open_registry_dialog(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if self.registry_dialog.is_none() && self.palette.is_none() {
            self.select_action(ActionKind::Lookup, w, cx);
        }
    }

    fn select_action(&mut self, kind: ActionKind, w: &mut Window, cx: &mut Context<Self>) {
        if self
            .registry_dialog
            .as_ref()
            .is_some_and(|d| d.busy.is_some())
        {
            return;
        }
        let subject = match self.view {
            View::Schemas => self.schemas.name_at(self.schemas.sel),
            View::Subject => self.subject.as_ref().map(|s| s.name.as_str()),
            _ => return,
        };
        let mut action = kind.form(subject, self.schemas.context.as_deref());
        if self.view == View::Subject
            && let Some(s) = &self.subject
            && let Some(v) = s.version()
        {
            if kind == ActionKind::Lookup {
                action.values[0] = format!("id:{}", v.id);
                action.values[1] = kaf_core::codec::Subject::parse(&s.name, None).context;
            } else if matches!(kind, ActionKind::Delete | ActionKind::Purge) {
                action.values[1] = v.version.to_string();
            }
        }
        self.open_action_form(action, w, cx);
    }

    pub(super) fn lookup_chip(
        &mut self,
        chip: &crate::store::Chip,
        w: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let selector = if let Some(guid) = &chip.guid {
            format!("guid:{guid}")
        } else if let Some(id) = chip.id {
            format!("id:{id}")
        } else {
            return self.show_toast("This registry did not return a schema identity.", cx);
        };
        let mut action = ActionKind::Lookup.form(None, chip.context.as_deref());
        action.values[0] = selector;
        self.show_schemas(w, cx);
        self.open_action_form(action, w, cx);
        self.submit_action(w, cx);
    }

    fn open_action_form(&mut self, action: SchemaAction, w: &mut Window, cx: &mut Context<Self>) {
        let kind = action.kind;
        let fields: Vec<_> = kind
            .fields()
            .iter()
            .zip(action.values)
            .map(|(&(label, hint), value)| match label {
                "Format" => Field::choices(
                    label,
                    "From file extension",
                    &["avro", "protobuf", "json"],
                    &value,
                    cx,
                ),
                "Normalize" | "Force" | "Deleted" => Field::dropdown(
                    match label {
                        "Force" => "Allow IMPORT on a nonempty target",
                        "Deleted" => "Include deleted versions",
                        _ => label,
                    },
                    vec![(String::new(), "No".into()), ("yes".into(), "Yes".into())],
                    &value,
                    false,
                    cx,
                ),
                "Scope" => Field::dropdown(
                    label,
                    ["subject", "context", "global"]
                        .map(|s| (s.into(), s.into()))
                        .into(),
                    &value,
                    false,
                    cx,
                ),
                "Level" | "Mode" => {
                    let mut options = if label == "Level" {
                        COMPAT_LEVELS
                    } else {
                        MODES
                    }
                    .to_vec();
                    options.push("inherit");
                    Field::choices(label, "Select…", &options, &value, cx)
                }
                _ => Field::new(label, hint, &value, cx),
            })
            .collect();
        fields[0].focus(w, cx);
        self.registry_dialog = Some(Dialog {
            cluster: self.cluster,
            kind,
            fields,
            focus: cx.focus_handle(),
            busy: None,
            error: None,
            result: None,
        });
    }

    fn step_action(&mut self, delta: isize, w: &mut Window, cx: &mut Context<Self>) {
        let Some(d) = &self.registry_dialog else {
            return;
        };
        let all = ActionKind::ALL;
        let i = all.iter().position(|k| *k == d.kind).unwrap_or_default();
        self.select_action(
            all[(i as isize + delta).rem_euclid(all.len() as isize) as usize],
            w,
            cx,
        );
    }

    fn close_registry_dialog(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if let Some(d) = self.registry_dialog.as_mut().filter(|d| d.busy.is_none()) {
            if d.result.take().is_some() {
                // A repeat of a registry write requires a fresh confirmation.
                if (d.kind.writes_registry() || d.kind == ActionKind::Export)
                    && let Some(last) = d.fields.last().and_then(Field::text_input)
                {
                    last.update(cx, |f, cx| f.set_text("", cx));
                }
                d.fields[0].focus(w, cx);
            } else {
                self.registry_dialog = None;
                w.focus(&self.browse_focus, cx);
            }
            cx.notify();
        }
    }

    fn submit_action(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        let read_only = self.cluster_read_only();
        let Some(d) = self.registry_dialog.as_mut() else {
            return;
        };
        if self.synthetic
            || d.cluster != self.cluster
            || d.busy.is_some()
            || d.result.is_some()
            || (read_only && d.kind.writes_registry())
        {
            return;
        }
        let action = SchemaAction {
            kind: d.kind,
            values: d.fields.iter().map(|f| f.text(cx)).collect(),
        };
        self.next_req += 1;
        if self
            .tx
            .send(Cmd::SchemaAction(self.cluster, self.next_req, action))
            .is_ok()
        {
            d.busy = Some(self.next_req);
            d.error = None;
            w.focus(&d.focus, cx);
        } else {
            d.error = Some("The backend stopped. Reopen kaf to reconnect.".into());
        }
        cx.notify();
    }

    pub(super) fn on_schema_result(
        &mut self,
        cluster: usize,
        req: u64,
        result: Result<String, String>,
        cx: &mut Context<Self>,
    ) {
        let Some(d) = self
            .registry_dialog
            .as_mut()
            .filter(|d| d.cluster == cluster && self.cluster == cluster && d.busy == Some(req))
        else {
            return;
        };
        d.busy = None;
        match result {
            Ok(text) => d.result = Some(text),
            Err(e) => d.error = Some(e),
        }
        if d.kind.writes_registry() {
            // An import can also leave partial results after an error.
            self.schemas.infos.clear();
            self.request_subjects();
            if self.view == View::Subject {
                self.request_subject();
            }
        }
        cx.notify();
    }

    fn copy_result(&mut self, cx: &mut Context<Self>) {
        if let Some(result) = self
            .registry_dialog
            .as_ref()
            .and_then(|d| d.result.as_ref())
        {
            cx.write_to_clipboard(ClipboardItem::new_string(result.clone()));
            self.show_toast("Result copied to clipboard", cx);
        }
    }

    pub(super) fn registry_button(&self, t: &Theme, cx: &mut Context<Self>) -> AnyElement {
        button(
            t,
            "registry-actions",
            "Actions",
            None,
            BtnKind::Default,
            true,
        )
        .role(Role::Button)
        .aria_label("Schema actions")
        .child(kbd(t, "A"))
        .on_click(cx.listener(|this, _: &ClickEvent, w, cx| this.open_registry_dialog(w, cx)))
        .into_any_element()
    }

    pub(super) fn render_registry_dialog(
        &self,
        t: &Theme,
        w: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        let d = self.registry_dialog.as_ref()?;
        let busy = d.busy.is_some();
        let result = d.result.is_some();
        let denied = self.cluster_read_only() && d.kind.writes_registry();
        let enabled = !busy && !denied && !self.synthetic;
        let nav = div()
            .id("actions")
            .w(px(224.))
            .flex_none()
            .overflow_y_scroll()
            .bg(t.surface)
            .p_3()
            .flex()
            .flex_col()
            .gap_1()
            .children(ActionKind::ALL.iter().copied().map(|kind| {
                let selected = kind == d.kind;
                div()
                    .id(kind.title())
                    .role(Role::Button)
                    .aria_label(kind.title())
                    .aria_selected(selected)
                    .flex_none()
                    .rounded(px(6.))
                    .px_2p5()
                    .py_2()
                    .text_size(px(size::SM))
                    .when(selected, |el| {
                        el.bg(t.selection)
                            .text_color(t.text)
                            .font_weight(FontWeight::SEMIBOLD)
                    })
                    .when(!selected, |el| {
                        el.text_color(t.text_muted).hover(|s| s.bg(t.hover))
                    })
                    .when(!busy, |el| {
                        el.cursor_pointer().on_click(cx.listener(
                            move |this, _: &ClickEvent, w, cx| this.select_action(kind, w, cx),
                        ))
                    })
                    .child(kind.title())
            }));
        let body = if let Some(text) = &d.result {
            div()
                .id("action-output")
                .flex_1()
                .min_w_0()
                .overflow_scroll()
                .p_4()
                .font_family(MONO_FONT)
                .text_size(px(size::SM))
                .whitespace_nowrap()
                .child(text.clone())
                .into_any_element()
        } else {
            div()
                .id("action-input")
                .flex_1()
                .min_w_0()
                .overflow_y_scroll()
                .p_4()
                .flex()
                .flex_col()
                .gap_2()
                .when(denied, |el| {
                    el.child(banner(
                        t,
                        t.warning,
                        Icon::Key,
                        "This cluster is read-only.",
                        None,
                    ))
                })
                .when(self.synthetic, |el| {
                    el.child(banner(
                        t,
                        t.warning,
                        Icon::Server,
                        "Choose a real cluster to run this action.",
                        None,
                    ))
                })
                .children(
                    d.fields
                        .iter()
                        .map(|field| row().child(field.render(t, w, cx, busy))),
                )
                .children(
                    d.error
                        .as_deref()
                        .map(|e| banner(t, t.danger, Icon::Activity, "Action failed", Some(e))),
                )
                .into_any_element()
        };
        let controls = row()
            .h(px(52.))
            .px_4()
            .border_t_1()
            .border_color(t.border)
            .child(kbd(t, "↑ ↓"))
            .child(div().text_color(t.text_muted).child("Actions"))
            .when(!result, |el| {
                el.child(kbd(t, "Tab"))
                    .child(div().text_color(t.text_muted).child("Next field"))
            })
            .child(div().flex_1())
            .child(
                button(
                    t,
                    "close-actions",
                    if result { "Back" } else { "Cancel" },
                    None,
                    BtnKind::Ghost,
                    !busy,
                )
                .child(kbd(t, "Esc"))
                .on_click(
                    cx.listener(|this, _: &ClickEvent, w, cx| this.close_registry_dialog(w, cx)),
                ),
            )
            .when(result, |el| {
                el.child(
                    button(
                        t,
                        "copy-output",
                        "Copy result",
                        Some(Icon::Copy),
                        BtnKind::Default,
                        true,
                    )
                    .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.copy_result(cx))),
                )
            })
            .when(!result, |el| {
                el.child(
                    button(
                        t,
                        "run-action",
                        if busy { "Working…" } else { d.kind.title() },
                        None,
                        if matches!(d.kind, ActionKind::Delete | ActionKind::Purge) {
                            BtnKind::Danger
                        } else {
                            BtnKind::Primary
                        },
                        enabled,
                    )
                    .child(SUBMIT_KEY)
                    .on_click(cx.listener(|this, _: &ClickEvent, w, cx| this.submit_action(w, cx))),
                )
            });
        let panel = div()
            .id("registry-dialog")
            .key_context("Editor")
            .track_focus(&d.focus)
            .when(result, |el| el.key_context("RegistryResult"))
            .on_action(cx.listener(|this, _: &Up, w, cx| this.step_action(-1, w, cx)))
            .on_action(cx.listener(|this, _: &Down, w, cx| this.step_action(1, w, cx)))
            .on_action(cx.listener(|this, _: &Back, w, cx| this.close_registry_dialog(w, cx)))
            .on_action(
                cx.listener(|this, _: &EditorNext, w, cx| this.step_registry_field(false, w, cx)),
            )
            .on_action(
                cx.listener(|this, _: &EditorPrev, w, cx| this.step_registry_field(true, w, cx)),
            )
            .on_action(cx.listener(|this, _: &Submit, w, cx| this.submit_action(w, cx)))
            .on_action(cx.listener(|this, _: &CopyResult, _, cx| this.copy_result(cx)))
            .flex()
            .flex_col()
            .h(px(
                (w.viewport_size().height.as_f32() - 92.).clamp(280., 570.)
            ))
            .child(
                row()
                    .h(px(48.))
                    .px_4()
                    .border_b_1()
                    .border_color(t.border)
                    .child(
                        div()
                            .text_size(px(size::LG))
                            .font_weight(FontWeight::SEMIBOLD)
                            .child("Schema actions"),
                    )
                    .child(
                        div()
                            .text_color(t.text_muted)
                            .child(self.clusters[d.cluster].name.clone()),
                    ),
            )
            .child(div().flex_1().min_h_0().flex().child(nav).child(body))
            .child(controls);
        Some(modal(t, 790., panel).into_any_element())
    }

    fn step_registry_field(&self, back: bool, w: &mut Window, cx: &mut Context<Self>) {
        if let Some(d) = self
            .registry_dialog
            .as_ref()
            .filter(|d| d.busy.is_none() && d.result.is_none())
        {
            Field::step(&d.fields, back, w, cx);
        }
    }
}
