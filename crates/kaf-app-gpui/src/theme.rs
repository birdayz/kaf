//! Color tokens of the desktop preview (RFC 0003 "Design system"). The semantic roles
//! follow the same structure as the `kaf-design` tokens, but the values are the preview's
//! own palette. The app does not depend on that crate and tests contrast separately.

use gpui::{HighlightStyle, Hsla, Rgba, rgb, rgba};

fn c(hex: u32) -> Hsla {
    rgb(hex).into()
}

fn ca(hex: u32) -> Hsla {
    let c: Rgba = rgba(hex);
    c.into()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Dark,
    Light,
}

#[derive(Clone, Debug)]
pub struct Theme {
    pub mode: Mode,
    pub bg: Hsla,
    pub surface: Hsla,
    pub surface_raised: Hsla,
    pub hover: Hsla,
    pub border: Hsla,
    pub border_strong: Hsla,
    pub text: Hsla,
    pub text_muted: Hsla,
    pub text_faint: Hsla,
    pub accent: Hsla,
    pub accent_text: Hsla,
    pub selection: Hsla,
    pub selection_border: Hsla,
    pub match_bg: Hsla,
    pub success: Hsla,
    pub warning: Hsla,
    pub danger: Hsla,
    pub info: Hsla,
    pub shadow: Hsla,
    pub overlay: Hsla,
    /// Data palette for partitions/series (Okabe–Ito based, colorblind-safe).
    pub data: [Hsla; 8],
    pub syn_key: Hsla,
    pub syn_string: Hsla,
    pub syn_number: Hsla,
    pub syn_bool: Hsla,
    pub syn_null: Hsla,
    pub syn_punct: Hsla,
}

impl Theme {
    pub fn dark() -> Self {
        Self {
            mode: Mode::Dark,
            bg: c(0x0d0e11),
            surface: c(0x131418),
            surface_raised: c(0x1a1b20),
            hover: ca(0xffffff0a),
            border: c(0x23242a),
            border_strong: c(0x30323a),
            text: c(0xe7e8ec),
            text_muted: c(0xa6a8b7),
            text_faint: c(0x9193a0),
            accent: c(0x9a9cff),
            accent_text: c(0x10111a),
            selection: ca(0x7c7ffe24),
            selection_border: ca(0x7c7ffe90),
            match_bg: ca(0xf5a52440),
            success: c(0x3dd68c),
            warning: c(0xf5a524),
            danger: c(0xff7e83),
            info: c(0x4cb3ff),
            shadow: ca(0x00000099),
            overlay: ca(0x0000008c),
            data: [
                c(0xe69f00),
                c(0x56b4e9),
                c(0x2fbf8f),
                c(0xf0e442),
                c(0x4f8fe6),
                c(0xe5733a),
                c(0xcc79a7),
                c(0xa8a8b3),
            ],
            syn_key: c(0x8fb4ff),
            syn_string: c(0x7fd8a6),
            syn_number: c(0xf5b97a),
            syn_bool: c(0xc79bf2),
            syn_null: c(0x9193a0),
            syn_punct: c(0x9193a0),
        }
    }

    pub fn light() -> Self {
        Self {
            mode: Mode::Light,
            bg: c(0xffffff),
            surface: c(0xf7f7f9),
            surface_raised: c(0xffffff),
            hover: ca(0x0f11180a),
            border: c(0xe8e8ec),
            border_strong: c(0xd9d9e0),
            text: c(0x17181c),
            text_muted: c(0x505363),
            text_faint: c(0x636672),
            accent: c(0x4b49bf),
            accent_text: c(0xffffff),
            selection: ca(0x5b5bd61c),
            selection_border: ca(0x5b5bd680),
            match_bg: ca(0xffb22466),
            success: c(0x076637),
            warning: c(0x864900),
            danger: c(0xa51327),
            info: c(0x0857af),
            shadow: ca(0x1018282e),
            overlay: ca(0x0f11182e),
            data: [
                c(0xc98700),
                c(0x2f8fd0),
                c(0x007f5c),
                c(0xb3a100),
                c(0x0067a8),
                c(0xc85200),
                c(0xb4588e),
                c(0x7d7d86),
            ],
            syn_key: c(0x274ebf),
            syn_string: c(0x147348),
            syn_number: c(0x943d00),
            syn_bool: c(0x7b39b0),
            syn_null: c(0x636672),
            syn_punct: c(0x636672),
        }
    }

    /// Set the foreground too: syntax colors can lose contrast against the hit background.
    pub fn match_highlight(&self) -> HighlightStyle {
        HighlightStyle {
            color: Some(self.text),
            background_color: Some(self.match_bg),
            ..Default::default()
        }
    }

    pub fn partition_color(&self, p: i32) -> Hsla {
        self.data[p.unsigned_abs() as usize % self.data.len()]
    }
}

pub const PILL_TINT: f32 = 0.13;
pub const PRIMARY_HOVER: f32 = 0.88;
pub const DANGER_HOVER: f32 = 0.24;

/// Type scale (5 sizes, px).
pub mod size {
    pub const XS: f32 = 11.0;
    pub const SM: f32 = 12.0;
    pub const MD: f32 = 13.0;
    pub const LG: f32 = 15.0;
    pub const XL: f32 = 20.0;
}

pub const UI_FONT: &str = "Inter";
pub const MONO_FONT: &str = "JetBrains Mono";

#[cfg(test)]
mod tests {
    use super::*;

    // WCAG 2.x relative luminance of an opaque sRGB color, after blending.
    fn luminance(color: Hsla) -> f32 {
        let lin = |c: f32| {
            if c <= 0.04045 {
                c / 12.92
            } else {
                ((c + 0.055) / 1.055).powf(2.4)
            }
        };
        let rgb = color.to_rgb();
        0.2126 * lin(rgb.r) + 0.7152 * lin(rgb.g) + 0.0722 * lin(rgb.b)
    }

    #[test]
    fn desktop_text_contrast_on_surfaces_and_selected_rows() {
        for t in [Theme::dark(), Theme::light()] {
            let check = |fg: Hsla, bg: Hsla| {
                let (a, b) = (luminance(fg), luminance(bg));
                let ratio = (a.max(b) + 0.05) / (a.min(b) + 0.05);
                assert!(
                    ratio >= 4.5,
                    "{:?}: {fg:?} on {bg:?} has contrast {ratio:.2}:1",
                    t.mode
                );
            };
            check(t.accent_text, t.accent);
            for base in [t.bg, t.surface, t.surface_raised] {
                check(t.accent_text, base.blend(t.accent.opacity(PRIMARY_HOVER)));
                check(t.danger, base.blend(t.danger.opacity(DANGER_HOVER)));
                for bg in [base, base.blend(t.selection), base.blend(t.hover)] {
                    for fg in [t.text, t.text_faint, t.syn_string, t.syn_null, t.syn_punct] {
                        check(fg, bg);
                    }
                    let hit = t.match_highlight();
                    check(
                        hit.color.expect("hit text"),
                        bg.blend(hit.background_color.expect("hit background")),
                    );
                    for fg in [
                        t.text_muted,
                        t.accent,
                        t.success,
                        t.warning,
                        t.danger,
                        t.info,
                        t.syn_key,
                        t.syn_bool,
                        t.syn_number,
                    ] {
                        check(fg, bg);
                        check(fg, bg.blend(fg.opacity(PILL_TINT)));
                    }
                }
            }
        }
    }
}
