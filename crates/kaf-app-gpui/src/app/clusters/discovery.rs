//! Desktop onboarding from the provider tab of the add form.
//! Testing an identity and adding the tested provider are separate actions.

use kaf_core::manage::Found;
use kaf_core::provider::{k8s, suggest::REDPANDA_CLOUD};

use super::*;

impl Manage {
    pub(in crate::app) fn discovery_type(&self) -> Option<&str> {
        match &self.sheet.as_ref()?.kind {
            SheetKind::Discover { type_id, .. } => Some(type_id),
            _ => None,
        }
    }

    pub(in crate::app) fn leave_discovery(&mut self) {
        if self.discovery_type().is_some() {
            self.sheet = None;
        }
    }
}

impl Sheet {
    pub(super) fn testing(&self) -> bool {
        self.test.as_ref().is_some_and(|t| t.result.is_none())
    }

    pub(super) fn preview(&self) -> Option<(u64, &str, &Found)> {
        let test = self.test.as_ref()?;
        match test.result.as_ref()? {
            Ok(Tested::Provider { name, found }) => Some((test.id, name, found)),
            _ => None,
        }
    }
}

pub(super) fn picker(kind: &str, choices: &[Suggestion], cx: &mut Context<KafApp>) -> Field {
    let label = match kind {
        k8s::TYPE_ID => "Kubernetes context",
        REDPANDA_CLOUD => "Organization",
        _ => "Profile",
    };
    let options = choices
        .iter()
        .map(|s| {
            let mut label = s.label.clone();
            if let Some(id) = s.settings.get("org-id").and_then(|v| v.as_str())
                && id != label
            {
                label.push_str(&format!(" · {id}"));
            }
            if s.current {
                label.push_str(" · current");
            }
            (s.name.clone(), label)
        })
        .collect();
    let selected = choices.iter().find(|s| s.current).unwrap_or(&choices[0]);
    Field::dropdown(label, options, &selected.name, false, cx)
}

impl KafApp {
    pub(super) fn open_discovery(&mut self, kind: &str, w: &mut Window, cx: &mut Context<Self>) {
        let Some(s) = self.manage.sheet.as_ref().filter(|s| s.busy.is_none()) else {
            return;
        };
        let choices: Vec<_> = s
            .suggestions
            .items
            .iter()
            .filter(|s| s.type_id == kind)
            .cloned()
            .collect();
        if choices.is_empty() {
            return;
        }
        self.open_sheet(
            SheetKind::Discover {
                type_id: kind.into(),
                choices,
            },
            Some(w),
            cx,
        );
    }

    /// Only results for the current draft may enable Add provider.
    pub(in crate::app) fn draft_changed(&mut self, id: gpui::EntityId, cx: &mut Context<Self>) {
        if let Some(s) = &mut self.manage.sheet
            && s.fields.iter().any(|f| f.id() == id)
        {
            s.test = None;
            s.error = None;
        }
        cx.notify();
    }

    pub(super) fn test_sheet(&mut self, cx: &mut Context<Self>) {
        let Some(s) = self
            .manage
            .sheet
            .as_ref()
            .filter(|s| s.busy.is_none() && !s.testing())
        else {
            return;
        };
        let op = match self.sheet_op(s, cx) {
            Ok(Some(Op::AddProvider {
                type_id,
                name,
                settings,
            })) => Op::PreviewProvider {
                type_id,
                name,
                settings,
            },
            Ok(Some(Op::AddCluster(spec))) => Op::TestCluster(spec),
            Err(e) => {
                if let Some(s) = &mut self.manage.sheet {
                    s.test = None;
                    s.error = Some((e, Vec::new()));
                }
                cx.notify();
                return;
            }
            _ => return,
        };
        if let Some(id) = self.job(op, cx)
            && let Some(s) = &mut self.manage.sheet
        {
            s.test = Some(DraftTest { id, result: None });
            s.error = None;
        }
        cx.notify();
    }

    pub(super) fn test_button(
        &self,
        t: &Theme,
        s: &Sheet,
        title: &str,
        cx: &mut Context<Self>,
    ) -> Stateful<Div> {
        let first = matches!(s.kind, SheetKind::Discover { .. }) && s.preview().is_none();
        button(
            t,
            "test",
            if s.testing() { "Testing…" } else { title },
            Some(Icon::Activity),
            if first {
                BtnKind::Primary
            } else {
                BtnKind::Default
            },
            !s.testing() && s.busy.is_none(),
        )
        .debug_selector(|| "test".into())
        .role(Role::Button)
        .aria_label(title)
        .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.test_sheet(cx)))
    }

    pub(super) fn sheet_report(&self, s: &Sheet, t: &Theme, details: bool) -> Option<AnyElement> {
        if let Some((e, hints)) = &s.error {
            let more = hints.join(" ");
            return Some(
                banner(
                    t,
                    t.danger,
                    Icon::Alert,
                    e,
                    (!more.is_empty()).then_some(more.as_str()),
                )
                .into_any_element(),
            );
        }
        let result = s.test.as_ref()?.result.as_ref()?;
        let report = match result {
            Err(e) => {
                let hint = match (&s.kind, Problem::of(&e.message)) {
                    (SheetKind::Discover { type_id, .. }, Some(Problem::Login))
                        if type_id == REDPANDA_CLOUD =>
                    {
                        Some("Run rpk cloud login for this organization, then try again.")
                    }
                    (SheetKind::Discover { type_id, .. }, Some(Problem::Forbidden))
                        if type_id == k8s::TYPE_ID =>
                    {
                        Some("Limit discovery to namespaces you can read.")
                    }
                    _ => None,
                };
                banner(t, t.danger, Icon::Alert, &e.message, hint)
            }
            Ok(Tested::Cluster(summary)) => banner(
                t,
                t.success,
                Icon::Check,
                &format!("Connected · {summary}"),
                None,
            ),
            Ok(Tested::Provider { name, found }) => {
                let summary = if found.clusters.is_empty() {
                    "No clusters found".into()
                } else {
                    plural(found.clusters.len(), "cluster found", "clusters found")
                };
                let mut report = div()
                    .flex()
                    .flex_col()
                    .gap_2()
                    .child(banner(
                        t,
                        t.success,
                        Icon::Check,
                        &format!("{name} · {summary}"),
                        None,
                    ))
                    .children(
                        found
                            .warnings
                            .iter()
                            .map(|w| banner(t, t.warning, Icon::Alert, w, None)),
                    );
                if details {
                    report = report.children(found.clusters.iter().map(|d| {
                        row()
                            .px_2()
                            .py_2()
                            .border_b_1()
                            .border_color(t.border)
                            .child(icon(Icon::Server, 15., t.text_muted))
                            .child(div().flex_1().min_w_0().child(d.path.clone()))
                            .child(
                                div()
                                    .text_size(px(size::SM))
                                    .text_color(t.text_muted)
                                    .child(format!("{} · {} · {}", d.kind, d.auth, d.state)),
                            )
                    }));
                }
                report
            }
        };
        Some(
            report
                .debug_selector(|| "test-result".into())
                .into_any_element(),
        )
    }

    pub(in crate::app) fn render_discovery(
        &self,
        t: &Theme,
        w: &Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        let kind = self.manage.discovery_type()?;
        let s = self.manage.sheet.as_ref()?;
        let saving = s.busy.is_some();
        let ready = s.preview().is_some();
        let intro = match kind {
            k8s::TYPE_ID => {
                "Choose a context from kubeconfig. Leave namespaces empty to search all namespaces."
            }
            REDPANDA_CLOUD => {
                "Choose an organization from your rpk logins. Discovery lists Serverless clusters only."
            }
            _ => "Choose a local profile to find clusters.",
        };
        let body = div()
            .max_w(px(760.))
            .flex()
            .flex_col()
            .gap_4()
            .child(
                div()
                    .text_size(px(size::XL))
                    .font_weight(FontWeight::SEMIBOLD)
                    .child("Discover clusters"),
            )
            .child(div().text_color(t.text_muted).child(intro))
            .children(
                s.fields
                    .iter()
                    .map(|f| row().child(f.render(t, w, cx, saving))),
            )
            .child(
                row()
                    .child(self.test_button(
                        t,
                        s,
                        if ready {
                            "Test again"
                        } else {
                            "Test and discover"
                        },
                        cx,
                    ))
                    .child(
                        div()
                            .text_size(px(size::SM))
                            .text_color(t.text_faint)
                            .child("Discovery does not change the kaf config."),
                    ),
            )
            .children(self.sheet_report(s, t, true));
        let controls = row().px_5().py_3().border_t_1().border_color(t.border)
            .child(div().flex_1().min_w_0().text_size(px(size::SM)).text_color(t.text_muted)
                .when(ready, |el| el.child("Add the provider for automatic refresh. Import clusters separately from the sidebar.")))
            .child(button(t, "discovery-cancel", "Cancel", None, BtnKind::Ghost, !saving)
                .debug_selector(|| "discovery-cancel".into())
                .on_click(cx.listener(|this, _: &ClickEvent, w, cx| this.close_sheet(w, cx))))
            .child(button(t, "save-provider", if saving { "Adding…" } else { "Add provider" }, None, BtnKind::Primary, ready && !saving)
                .debug_selector(|| "save-provider".into())
                .when(ready, |el| el.on_click(cx.listener(|this, _: &ClickEvent, w, cx| this.submit_sheet(w, cx)))));
        Some(
            div()
                .id("discovery")
                .debug_selector(|| "discovery".into())
                .key_context("Editor")
                .track_focus(&s.focus)
                .on_action(cx.listener(|this, _: &Back, w, cx| this.close_sheet(w, cx)))
                .on_action(cx.listener(|this, _: &Confirm, _, cx| this.test_sheet(cx)))
                .on_action(cx.listener(|this, _: &Submit, w, cx| this.submit_sheet(w, cx)))
                .on_action(
                    cx.listener(|this, _: &EditorNext, w, cx| this.step_sheet_field(false, w, cx)),
                )
                .on_action(
                    cx.listener(|this, _: &EditorPrev, w, cx| this.step_sheet_field(true, w, cx)),
                )
                .flex()
                .flex_col()
                .size_full()
                .child(
                    div()
                        .id("discovery-body")
                        .flex_1()
                        .min_h_0()
                        .overflow_y_scroll()
                        .p_6()
                        .child(body),
                )
                .child(controls)
                .into_any_element(),
        )
    }
}
