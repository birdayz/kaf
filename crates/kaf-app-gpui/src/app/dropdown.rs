//! A non-editable choice field. The popup flips above the control if the
//! space below it is too small, including inside a scrolling sheet.

use gpui::{Anchor, EventEmitter, ScrollHandle, anchored, deferred};

use super::*;

pub(super) struct Dropdown {
    label: &'static str,
    options: Vec<(String, String)>,
    pub value: String,
    multi: bool,
    pub focus: FocusHandle,
    cursor: Option<usize>,
    trigger: ScrollHandle,
    list: ScrollHandle,
}

impl EventEmitter<InputEvent> for Dropdown {}

impl Dropdown {
    pub fn new(
        label: &'static str,
        options: Vec<(String, String)>,
        initial: &str,
        multi: bool,
        cx: &mut Context<Self>,
    ) -> Self {
        Self {
            label,
            options,
            value: initial.to_string(),
            multi,
            focus: cx.focus_handle(),
            cursor: None,
            trigger: ScrollHandle::new(),
            list: ScrollHandle::new(),
        }
    }

    pub fn display(&self) -> &str {
        self.options
            .iter()
            .find(|(v, _)| v == &self.value)
            .map_or(&self.value, |(_, label)| label)
    }

    fn selected(&self, value: &str) -> bool {
        if self.multi {
            self.value.split(", ").any(|s| s == value)
        } else {
            self.value == value
        }
    }

    fn step(&mut self, delta: isize, cx: &mut Context<Self>) {
        let i = self.cursor.map_or_else(
            || {
                self.options
                    .iter()
                    .position(|(v, _)| self.selected(v))
                    .unwrap_or(0)
            },
            |i| (i as isize + delta).rem_euclid(self.options.len() as isize) as usize,
        );
        self.cursor = Some(i);
        self.list.scroll_to_item(i);
        cx.notify();
    }

    fn pick(&mut self, i: usize, cx: &mut Context<Self>) {
        let value = &self.options[i].0;
        if self.multi && !value.is_empty() {
            let mut selected = self
                .value
                .split(", ")
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>();
            if self.selected(value) {
                selected.retain(|v| v != value);
            } else {
                selected.push(value);
            }
            self.value = selected.join(", ");
            self.cursor = Some(i);
        } else {
            self.value = value.clone();
            self.cursor = None;
        }
        cx.emit(InputEvent::Changed);
        cx.notify();
    }

    fn close(&mut self, cx: &mut Context<Self>) {
        self.cursor = None;
        cx.notify();
    }

    fn popup(&self, cursor: usize, t: &Theme, cx: &mut Context<Self>) -> impl IntoElement + use<> {
        let target = self.trigger.bounds();
        let menu = div()
            .id("options")
            .role(Role::ListBox)
            .aria_label(self.label)
            .occlude()
            .w(target.size.width)
            .max_h(px(240.))
            .overflow_y_scroll()
            .track_scroll(&self.list)
            .p_1()
            .bg(t.surface_raised)
            .border_1()
            .border_color(t.border_strong)
            .rounded(px(7.))
            .shadow_md()
            .text_size(px(size::SM))
            .on_mouse_down_out(cx.listener(move |this, e: &gpui::MouseDownEvent, _, cx| {
                if !target.contains(&e.position) {
                    this.close(cx);
                }
            }))
            .on_mouse_down(MouseButton::Left, |_, w, cx| {
                w.prevent_default();
                cx.stop_propagation();
            })
            .children(self.options.iter().enumerate().map(|(i, (v, label))| {
                let selected = self.selected(v);
                let id = format!("option-{}-{i}", self.label);
                div()
                    .id(("option", i))
                    .debug_selector(move || id.clone())
                    .role(Role::ListBoxOption)
                    .aria_label(label.clone())
                    .aria_selected(selected)
                    .flex()
                    .items_center()
                    .gap_2()
                    .px_2()
                    .min_h(px(28.))
                    .py_1()
                    .rounded(px(4.))
                    .when(cursor == i, |el| el.bg(t.selection))
                    .hover(|s| s.bg(t.hover))
                    .cursor_pointer()
                    .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                        cx.stop_propagation();
                        this.pick(i, cx);
                    }))
                    .child(
                        div()
                            .w(px(14.))
                            .flex_none()
                            .children(selected.then(|| icon(Icon::Check, 13., t.accent))),
                    )
                    .child(div().flex_1().min_w_0().child(label.clone()))
            }));
        deferred(
            anchored()
                .attach(target, Anchor::BottomLeft)
                .offset(point(px(0.), px(4.)))
                .snap_to_window_with_margin(px(8.))
                .child(menu),
        )
    }
}

impl Render for Dropdown {
    fn render(&mut self, w: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let t = cx.global::<Theme>().clone();
        let focused = self.focus.is_focused(w);
        if !focused {
            self.cursor = None;
        }
        let id = format!("dropdown-{}", self.label);
        let label = self.display().to_owned();
        div()
            .flex_1()
            .min_w_0()
            .child(
                div()
                    .id("dropdown")
                    .debug_selector(move || id.clone())
                    .role(Role::ComboBox)
                    .aria_label(self.label)
                    .aria_value(label.clone())
                    .aria_expanded(self.cursor.is_some())
                    .track_focus(&self.focus)
                    .track_scroll(&self.trigger)
                    .key_context("Dropdown")
                    .h(px(32.))
                    .px_2p5()
                    .flex()
                    .gap_2()
                    .items_center()
                    .cursor_pointer()
                    .bg(t.surface)
                    .border_1()
                    .border_color(if focused { t.accent } else { t.border_strong })
                    .rounded(px(6.))
                    .text_size(px(size::SM))
                    .on_click(cx.listener(|this, _: &ClickEvent, w, cx| {
                        w.focus(&this.focus, cx);
                        if this.cursor.is_some() {
                            this.close(cx)
                        } else {
                            this.step(0, cx)
                        }
                    }))
                    .on_action(cx.listener(|this, _: &Confirm, _, cx| {
                        if let Some(i) = this.cursor {
                            this.pick(i, cx);
                        } else {
                            this.step(0, cx);
                        }
                    }))
                    .when(self.cursor.is_some(), |el| {
                        el.on_action(cx.listener(|this, _: &Back, _, cx| this.close(cx)))
                            .on_action(cx.listener(|this, _: &Up, _, cx| this.step(-1, cx)))
                            .on_action(cx.listener(|this, _: &Down, _, cx| this.step(1, cx)))
                    })
                    .child(div().flex_1().min_w_0().truncate().child(label))
                    .child(icon(Icon::ChevronDown, 14., t.text_muted)),
            )
            .children(self.cursor.map(|cursor| self.popup(cursor, &t, cx)))
    }
}
