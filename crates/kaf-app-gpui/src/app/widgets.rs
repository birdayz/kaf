//! Small reusable pieces for the Groups and Schemas views: buttons, chips,
//! pills, segmented controls, banners, modal frame, charts.

use gpui::{
    AnyElement, App, BoxShadow, Div, ElementId, FontWeight, Hsla, PathBuilder, Stateful, Window,
    canvas, div, point, prelude::*, px,
};

use crate::assets::{Icon, icon};
use crate::theme::{DANGER_HOVER, PILL_TINT, PRIMARY_HOVER, Theme, size};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum BtnKind {
    Default,
    Primary,
    Danger,
    Ghost,
}

pub fn button(
    t: &Theme,
    id: impl Into<ElementId>,
    label: &str,
    ic: Option<Icon>,
    kind: BtnKind,
    enabled: bool,
) -> Stateful<Div> {
    let (bg, fg, border, hover_bg) = match kind {
        BtnKind::Default => (t.surface_raised, t.text, t.border_strong, t.hover),
        BtnKind::Primary => (
            t.accent,
            t.accent_text,
            t.accent,
            t.accent.opacity(PRIMARY_HOVER),
        ),
        BtnKind::Danger => (
            t.danger.opacity(0.14),
            t.danger,
            t.danger.opacity(0.45),
            t.danger.opacity(DANGER_HOVER),
        ),
        BtnKind::Ghost => (
            gpui::transparent_black(),
            t.text_muted,
            gpui::transparent_black(),
            t.hover,
        ),
    };
    let el = div()
        .id(id)
        .h(px(28.))
        .px_2p5()
        .flex()
        .flex_none()
        .items_center()
        .gap_1p5()
        .rounded(px(6.))
        .border_1()
        .border_color(border)
        .bg(bg)
        .text_color(fg)
        .text_size(px(size::SM))
        .font_weight(FontWeight::MEDIUM)
        .whitespace_nowrap();
    let el = if enabled {
        el.cursor_pointer().hover(move |s| s.bg(hover_bg))
    } else {
        el.opacity(0.42).cursor_not_allowed()
    };
    el.children(ic.map(|i| icon(i, 13., fg)))
        .child(label.to_string())
}

pub fn chip(t: &Theme, ic: Option<Icon>, label: impl Into<String>) -> Div {
    div()
        .h(px(20.))
        .px(px(7.))
        .flex()
        .flex_none()
        .items_center()
        .gap_1()
        .rounded(px(5.))
        .bg(t.surface_raised)
        .border_1()
        .border_color(t.border)
        .text_size(px(size::XS))
        .text_color(t.text_muted)
        .whitespace_nowrap()
        .children(ic.map(|i| icon(i, 11., t.text_faint)))
        .child(label.into())
}

pub fn pill(color: Hsla, label: impl Into<String>) -> Div {
    div()
        .h(px(20.))
        .px(px(8.))
        .flex()
        .flex_none()
        .items_center()
        .gap_1p5()
        .rounded_full()
        .bg(color.opacity(PILL_TINT))
        .text_size(px(size::XS))
        .font_weight(FontWeight::MEDIUM)
        .text_color(color)
        .whitespace_nowrap()
        .child(div().size(px(5.)).rounded_full().bg(color))
        .child(label.into())
}

/// Group state → semantic color.
pub fn state_color(t: &Theme, state: &str) -> Hsla {
    match state {
        "Stable" => t.success,
        "Empty" => t.text_muted,
        "Dead" => t.danger,
        "PreparingRebalance" | "CompletingRebalance" | "Assigning" | "Reconciling" => t.warning,
        _ => t.text_muted,
    }
}

pub fn state_label(state: &str) -> &str {
    match state {
        "PreparingRebalance" | "CompletingRebalance" => "Rebalancing",
        s => s,
    }
}

pub fn banner(t: &Theme, color: Hsla, ic: Icon, title: &str, body: Option<&str>) -> Div {
    div()
        .px_3()
        .py(px(8.))
        .flex()
        .items_start()
        .gap_2p5()
        .rounded(px(8.))
        .bg(color.opacity(0.10))
        .border_1()
        .border_color(color.opacity(0.30))
        .text_size(px(size::SM))
        .child(div().pt(px(1.)).child(icon(ic, 14., color)))
        .child(
            div()
                .flex_1()
                .min_w_0()
                .flex()
                .flex_col()
                .gap(px(2.))
                .child(
                    div()
                        .font_weight(FontWeight::MEDIUM)
                        .text_color(t.text)
                        .child(title.to_string()),
                )
                .children(body.map(|b| div().text_color(t.text_muted).child(b.to_string()))),
        )
}

/// A row of mutually exclusive options.
pub fn segmented<T: PartialEq + Copy + 'static>(
    t: &Theme,
    id: &'static str,
    options: &[(T, &'static str, String)],
    current: T,
    mut on_pick: impl FnMut(T) -> Box<dyn Fn(&gpui::ClickEvent, &mut Window, &mut App)>,
) -> Div {
    div()
        .flex()
        .items_center()
        .p(px(2.))
        .gap(px(2.))
        .rounded(px(7.))
        .bg(t.surface)
        .border_1()
        .border_color(t.border)
        .children(options.iter().enumerate().map(|(i, (v, label, count))| {
            let active = *v == current;
            div()
                .id((id, i))
                .h(px(22.))
                .px(px(9.))
                .flex()
                .items_center()
                .gap_1p5()
                .rounded(px(5.))
                .cursor_pointer()
                .text_size(px(size::XS))
                .font_weight(FontWeight::MEDIUM)
                .when(active, |el| el.bg(t.selection).text_color(t.text))
                .when(!active, |el| {
                    el.text_color(t.text_muted).hover(|s| s.bg(t.hover))
                })
                .on_click(on_pick(*v))
                .child(label.to_string())
                .when(!count.is_empty(), |el| {
                    el.child(div().text_color(t.text_faint).child(count.clone()))
                })
        }))
}

/// Modal frame: scrim + centered card. The caller adds content and key handling.
pub fn modal(t: &Theme, width: f32, content: impl IntoElement) -> Div {
    div()
        .absolute()
        .inset_0()
        .bg(t.overlay)
        .flex()
        .items_start()
        .justify_center()
        .pt(px(72.))
        .occlude()
        .child(
            div()
                .w(px(width))
                .max_h(px(780.))
                .flex()
                .flex_col()
                .rounded(px(12.))
                .bg(t.surface_raised)
                .border_1()
                .border_color(t.border_strong)
                .shadow(vec![
                    BoxShadow {
                        color: t.shadow,
                        offset: point(px(0.), px(28.)),
                        blur_radius: px(56.),
                        spread_radius: px(-8.),
                        inset: false,
                    },
                    BoxShadow {
                        color: t.shadow.opacity(0.5),
                        offset: point(px(0.), px(2.)),
                        blur_radius: px(6.),
                        spread_radius: px(0.),
                        inset: false,
                    },
                ])
                .overflow_hidden()
                .on_mouse_down(gpui::MouseButton::Left, |_, _, cx| cx.stop_propagation())
                .child(content),
        )
}

/// Line chart with an area fill, drawn with paths. Values are scaled to the
/// max (min 1) so an all-zero series is a flat line at the bottom.
pub fn line_chart(t: &Theme, values: &[f32], color: Hsla) -> AnyElement {
    let grid = t.border;
    let data: Vec<f32> = values.to_vec();
    canvas(
        |_, _, _| {},
        move |bounds, _, window, _cx| {
            let w = bounds.size.width.as_f32();
            let h = bounds.size.height.as_f32();
            // Grid: 4 horizontal lines.
            for i in 0..4 {
                let y = bounds.origin.y.as_f32() + h * (i as f32) / 3.0;
                let mut b = PathBuilder::stroke(px(1.));
                b.move_to(point(
                    bounds.origin.x,
                    px(y.min(bounds.origin.y.as_f32() + h - 0.5)),
                ));
                b.line_to(point(
                    bounds.origin.x + bounds.size.width,
                    px(y.min(bounds.origin.y.as_f32() + h - 0.5)),
                ));
                if let Ok(p) = b.build() {
                    window.paint_path(p, grid);
                }
            }
            if data.len() < 2 {
                return;
            }
            let max = data.iter().cloned().fold(1.0f32, f32::max) * 1.08;
            let n = data.len();
            let pt = |i: usize, v: f32| {
                point(
                    px(bounds.origin.x.as_f32() + w * i as f32 / (n - 1) as f32),
                    px(bounds.origin.y.as_f32() + h - 2.0 - (h - 4.0) * (v / max)),
                )
            };
            let mut area = PathBuilder::fill();
            area.move_to(point(
                px(bounds.origin.x.as_f32()),
                px(bounds.origin.y.as_f32() + h),
            ));
            for (i, v) in data.iter().enumerate() {
                area.line_to(pt(i, *v));
            }
            area.line_to(point(
                px(bounds.origin.x.as_f32() + w),
                px(bounds.origin.y.as_f32() + h),
            ));
            area.close();
            if let Ok(p) = area.build() {
                window.paint_path(p, color.opacity(0.16));
            }
            let mut line = PathBuilder::stroke(px(1.75));
            line.move_to(pt(0, data[0]));
            for (i, v) in data.iter().enumerate().skip(1) {
                line.line_to(pt(i, *v));
            }
            if let Ok(p) = line.build() {
                window.paint_path(p, color);
            }
        },
    )
    .size_full()
    .into_any_element()
}

/// Compact sparkline from f32 samples drawn with a path (list rows).
pub fn spark_path(values: &[f32], color: Hsla, fill: Hsla) -> AnyElement {
    let data: Vec<f32> = values.to_vec();
    canvas(
        |_, _, _| {},
        move |bounds, _, window, _cx| {
            if data.len() < 2 {
                return;
            }
            let (ox, oy) = (bounds.origin.x.as_f32(), bounds.origin.y.as_f32());
            let (w, h) = (bounds.size.width.as_f32(), bounds.size.height.as_f32());
            let max = data.iter().cloned().fold(1.0f32, f32::max);
            let n = data.len();
            let pt = |i: usize, v: f32| {
                point(
                    px(ox + w * i as f32 / (n - 1) as f32),
                    px(oy + h - 1.0 - (h - 2.0) * (v / max)),
                )
            };
            let mut area = PathBuilder::fill();
            area.move_to(point(px(ox), px(oy + h)));
            for (i, v) in data.iter().enumerate() {
                area.line_to(pt(i, *v));
            }
            area.line_to(point(px(ox + w), px(oy + h)));
            area.close();
            if let Ok(p) = area.build() {
                window.paint_path(p, fill);
            }
            let mut line = PathBuilder::stroke(px(1.25));
            line.move_to(pt(0, data[0]));
            for (i, v) in data.iter().enumerate().skip(1) {
                line.line_to(pt(i, *v));
            }
            if let Ok(p) = line.build() {
                window.paint_path(p, color);
            }
        },
    )
    .size_full()
    .into_any_element()
}
