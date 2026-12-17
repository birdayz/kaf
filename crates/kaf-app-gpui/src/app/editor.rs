//! Input rows shared by the management, record and registry editors.

use super::dropdown::Dropdown;
use super::*;

enum Control {
    Text(Entity<TextInput>),
    Choice(Entity<Dropdown>),
}

pub(super) struct Field {
    control: Control,
    label: &'static str,
    _subscription: Subscription,
}

impl Field {
    pub fn new(
        label: &'static str,
        hint: impl Into<SharedString>,
        initial: &str,
        cx: &mut Context<KafApp>,
    ) -> Self {
        Self::with(label, hint, initial, false, cx)
    }

    /// A password: shown as dots, never copied out.
    pub fn secret(
        label: &'static str,
        hint: impl Into<SharedString>,
        cx: &mut Context<KafApp>,
    ) -> Self {
        Self::with(label, hint, "", true, cx)
    }

    fn with(
        label: &'static str,
        hint: impl Into<SharedString>,
        initial: &str,
        masked: bool,
        cx: &mut Context<KafApp>,
    ) -> Self {
        let input = cx.new(|cx| {
            let mut field = TextInput::new(hint, cx);
            if masked {
                field = field.masked();
            }
            field.set_text(initial, cx);
            field
        });
        let subscription = cx.subscribe(&input, |this, input, _: &InputEvent, cx| {
            this.draft_changed(input.entity_id(), cx)
        });
        Self {
            control: Control::Text(input),
            label,
            _subscription: subscription,
        }
    }

    pub fn choices(
        label: &'static str,
        empty: &str,
        values: &[&str],
        initial: &str,
        cx: &mut Context<KafApp>,
    ) -> Self {
        let mut options = vec![(String::new(), empty.to_string())];
        options.extend(values.iter().map(|v| (v.to_string(), v.to_string())));
        Self::dropdown(label, options, initial, false, cx)
    }

    pub fn dropdown(
        label: &'static str,
        options: Vec<(String, String)>,
        initial: &str,
        multi: bool,
        cx: &mut Context<KafApp>,
    ) -> Self {
        let input = cx.new(|cx| Dropdown::new(label, options, initial, multi, cx));
        let subscription = cx.subscribe(&input, |this, input, _: &InputEvent, cx| {
            this.draft_changed(input.entity_id(), cx)
        });
        Self {
            control: Control::Choice(input),
            label,
            _subscription: subscription,
        }
    }

    pub fn text_input(&self) -> Option<&Entity<TextInput>> {
        match &self.control {
            Control::Text(input) => Some(input),
            Control::Choice(_) => None,
        }
    }

    pub fn id(&self) -> gpui::EntityId {
        match &self.control {
            Control::Text(input) => input.entity_id(),
            Control::Choice(input) => input.entity_id(),
        }
    }

    fn focus_handle(&self, cx: &App) -> FocusHandle {
        match &self.control {
            Control::Text(input) => input.read(cx).focus_handle(cx),
            Control::Choice(input) => input.read(cx).focus.clone(),
        }
    }

    pub fn focus(&self, w: &mut Window, cx: &mut Context<KafApp>) {
        w.focus(&self.focus_handle(cx), cx);
        cx.notify();
    }

    /// Focus the next field and return its index for scrolling.
    pub fn step<'a>(
        fields: impl IntoIterator<Item = &'a Self>,
        back: bool,
        w: &mut Window,
        cx: &mut Context<KafApp>,
    ) -> usize {
        let fields: Vec<_> = fields.into_iter().collect();
        if fields.is_empty() {
            return 0;
        }
        let n = fields.len();
        let i = fields.iter().position(|f| f.focus_handle(cx).is_focused(w));
        let next = i.map_or(0, |i| (i + if back { n - 1 } else { 1 }) % n);
        fields[next].focus(w, cx);
        next
    }

    pub fn text(&self, cx: &App) -> String {
        match &self.control {
            Control::Text(input) => input.read(cx).text().to_string(),
            Control::Choice(input) => input.read(cx).value.clone(),
        }
    }

    /// The text as the input shows it (dots for a password).
    fn shown(&self, cx: &App) -> String {
        match &self.control {
            Control::Text(input) => input.read(cx).shown_text(),
            Control::Choice(input) => input.read(cx).display().to_string(),
        }
    }

    pub fn render(&self, t: &Theme, w: &Window, cx: &App, busy: bool) -> Div {
        let focus = self.focus_handle(cx);
        div()
            .flex_1()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_1()
            .child(
                div()
                    .text_size(px(size::SM))
                    .text_color(t.text_muted)
                    .child(self.label),
            )
            .child(match &self.control {
                Control::Choice(input) if !busy => input.clone().into_any_element(),
                _ => div()
                    .id(self.label)
                    .aria_label(self.label)
                    .h(px(32.))
                    .px_2p5()
                    .flex()
                    .items_center()
                    .rounded(px(6.))
                    .border_1()
                    .border_color(if focus.is_focused(w) {
                        t.accent
                    } else {
                        t.border_strong
                    })
                    .bg(t.surface)
                    .font_family(MONO_FONT)
                    .text_size(px(size::SM))
                    .line_height(px(18.))
                    .when(busy, |el| el.child(div().truncate().child(self.shown(cx))))
                    .when(!busy, |el| {
                        el.on_mouse_down(MouseButton::Left, move |_, w, cx| w.focus(&focus, cx))
                            .children(self.text_input().cloned())
                    })
                    .into_any_element(),
            })
    }
}

pub(super) fn row() -> Div {
    div().flex().items_center().gap_3().flex_none()
}

pub(super) const SUBMIT_KEY: &str = if cfg!(target_os = "macos") {
    "⌘ Enter"
} else {
    "Ctrl Enter"
};
