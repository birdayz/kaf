//! Input rows shared by the record and registry editors.

use super::*;

pub(super) struct Field {
    pub input: Entity<TextInput>,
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
        let subscription = cx.subscribe(&input, |_, _, _: &InputEvent, cx| cx.notify());
        Self {
            input,
            label,
            _subscription: subscription,
        }
    }

    pub fn focus(&self, w: &mut Window, cx: &mut Context<KafApp>) {
        w.focus(&self.input.read(cx).focus_handle(cx), cx);
        cx.notify();
    }

    pub fn step(fields: &[Self], back: bool, w: &mut Window, cx: &mut Context<KafApp>) {
        if fields.is_empty() {
            return;
        }
        let n = fields.len();
        let i = fields
            .iter()
            .position(|f| f.input.read(cx).focus_handle(cx).is_focused(w));
        let next = i.map_or(0, |i| (i + if back { n - 1 } else { 1 }) % n);
        fields[next].focus(w, cx);
    }

    pub fn text(&self, cx: &App) -> String {
        self.input.read(cx).text().to_string()
    }

    /// The text as the input shows it (dots for a password).
    fn shown(&self, cx: &App) -> String {
        self.input.read(cx).shown_text()
    }

    pub fn render(&self, t: &Theme, w: &Window, cx: &App, busy: bool) -> Div {
        let focus = self.input.read(cx).focus_handle(cx);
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
            .child(
                div()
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
                            .child(self.input.clone())
                    }),
            )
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
