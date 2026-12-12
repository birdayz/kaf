//! Color tokens of the desktop preview (RFC 0003 "Design system"). The semantic roles
//! follow the same structure as the `kaf-design` tokens, but the values are the preview's
//! own palette: it does not depend on `kaf-design`, no color here is taken from it, and the
//! WCAG contrast tests of `kaf-design` do not cover these values. Changing one palette does
//! not change the other. Both themes are designed, not inverted.

use gpui::{Hsla, Rgba, rgb, rgba};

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
            text_muted: c(0x9a9caa),
            text_faint: c(0x62646f),
            accent: c(0x7c7ffe),
            accent_text: c(0xffffff),
            selection: ca(0x7c7ffe24),
            selection_border: ca(0x7c7ffe90),
            match_bg: ca(0xf5a52440),
            success: c(0x3dd68c),
            warning: c(0xf5a524),
            danger: c(0xf2555a),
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
            syn_null: c(0x8a8c99),
            syn_punct: c(0x6b6d79),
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
            text_muted: c(0x60636f),
            text_faint: c(0x9a9ca8),
            accent: c(0x5b5bd6),
            accent_text: c(0xffffff),
            selection: ca(0x5b5bd61c),
            selection_border: ca(0x5b5bd680),
            match_bg: ca(0xffb22466),
            success: c(0x18a058),
            warning: c(0xc77700),
            danger: c(0xd93036),
            info: c(0x0b75d8),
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
            syn_key: c(0x2f5bd3),
            syn_string: c(0x18794e),
            syn_number: c(0xb4530a),
            syn_bool: c(0x8e4ec6),
            syn_null: c(0x7a7c88),
            syn_punct: c(0x9a9ca8),
        }
    }

    pub fn partition_color(&self, p: i32) -> Hsla {
        self.data[p.unsigned_abs() as usize % self.data.len()]
    }
}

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
