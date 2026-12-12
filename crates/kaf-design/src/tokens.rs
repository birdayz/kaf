//! Color tokens for the dark and light themes.
//!
//! Both themes are designed, not inverted: the light theme uses darker,
//! more saturated hues so text keeps WCAG AA contrast on white, and the dark
//! theme softens them so they don't glow on black.

use crate::color::{Ansi16, Token};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ThemeKind {
    Dark,
    Light,
}

impl ThemeKind {
    pub fn theme(self) -> &'static Theme {
        match self {
            Self::Dark => &DARK,
            Self::Light => &LIGHT,
        }
    }

    pub fn toggled(self) -> Self {
        match self {
            Self::Dark => Self::Light,
            Self::Light => Self::Dark,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dark => "dark",
            Self::Light => "light",
        }
    }
}

/// Semantic color roles (RFC 0003 "Color").
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Theme {
    pub kind: ThemeKind,
    /// Window background. Terminals keep their own background; the app paints it.
    pub bg: Token,
    /// Panes and cards.
    pub surface: Token,
    /// Popovers, palette, toasts (one elevation step).
    pub surface_raised: Token,
    pub border: Token,
    pub text: Token,
    /// Secondary text: column headers, labels, units.
    pub text_muted: Token,
    /// Tertiary text: placeholders, separators, disabled items, skeletons.
    pub text_subtle: Token,
    /// Interactive emphasis: focus, active tab, selection bar, matches.
    pub accent: Token,
    /// Background of the selected row.
    pub selection: Token,
    pub success: Token,
    pub warning: Token,
    pub danger: Token,
    pub info: Token,
    /// 8 distinct, colorblind-safe hues for partitions and series.
    pub data: [Token; 8],
    pub syntax: Syntax,
}

/// Syntax colors for JSON and other structured values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Syntax {
    pub key: Token,
    pub string: Token,
    pub number: Token,
    pub boolean: Token,
    pub null: Token,
    pub punctuation: Token,
}

impl Theme {
    /// Per-cluster accent (RFC 0003): a color name from the cluster config
    /// mapped to a theme token, so `color: red` looks right in both themes.
    pub fn named(&self, name: &str) -> Option<Token> {
        Some(match name.trim().to_ascii_lowercase().as_str() {
            "red" => self.danger,
            "orange" => self.data[1],
            "yellow" => self.warning,
            "green" => self.success,
            "blue" => self.info,
            "cyan" | "teal" => self.data[0],
            "purple" | "magenta" | "violet" => self.data[6],
            "gray" | "grey" => self.text_muted,
            "accent" => self.accent,
            _ => return None,
        })
    }
}

use Ansi16 as A;

pub const DARK: Theme = Theme {
    kind: ThemeKind::Dark,
    bg: Token::new(0x0f, 0x11, 0x15, A::Default),
    surface: Token::new(0x16, 0x19, 0x20, A::Default),
    surface_raised: Token::new(0x1e, 0x22, 0x2b, A::Black),
    border: Token::new(0x34, 0x3a, 0x46, A::BrightBlack),
    text: Token::new(0xdc, 0xe1, 0xea, A::Default),
    text_muted: Token::new(0x8b, 0x94, 0xa5, A::BrightBlack),
    text_subtle: Token::new(0x5a, 0x62, 0x70, A::BrightBlack),
    accent: Token::new(0x7c, 0x9c, 0xff, A::BrightBlue),
    selection: Token::new(0x23, 0x2c, 0x45, A::BrightBlack),
    success: Token::new(0x7e, 0xd4, 0x91, A::Green),
    warning: Token::new(0xe8, 0xc0, 0x6f, A::Yellow),
    danger: Token::new(0xf2, 0x72, 0x7f, A::Red),
    info: Token::new(0x67, 0xb7, 0xf7, A::Cyan),
    data: [
        Token::new(0x56, 0xb4, 0xe9, A::Cyan),
        Token::new(0xe6, 0x9f, 0x00, A::Yellow),
        Token::new(0x2b, 0xc2, 0x8f, A::Green),
        Token::new(0xf0, 0xe4, 0x42, A::BrightYellow),
        Token::new(0x4a, 0x90, 0xe2, A::Blue),
        Token::new(0xe0, 0x6c, 0x2a, A::Red),
        Token::new(0xd4, 0x8b, 0xc0, A::Magenta),
        Token::new(0xa8, 0xa8, 0xa8, A::White),
    ],
    syntax: Syntax {
        key: Token::new(0x8f, 0xaa, 0xff, A::BrightBlue),
        string: Token::new(0x9f, 0xd4, 0x8a, A::Green),
        number: Token::new(0xf5, 0xa9, 0x7f, A::Yellow),
        boolean: Token::new(0xc5, 0x9b, 0xf5, A::Magenta),
        null: Token::new(0x8b, 0x94, 0xa5, A::BrightBlack),
        punctuation: Token::new(0x6b, 0x73, 0x82, A::BrightBlack),
    },
};

pub const LIGHT: Theme = Theme {
    kind: ThemeKind::Light,
    bg: Token::new(0xff, 0xff, 0xff, A::Default),
    surface: Token::new(0xf6, 0xf7, 0xf9, A::Default),
    surface_raised: Token::new(0xee, 0xf0, 0xf4, A::White),
    border: Token::new(0xcf, 0xd4, 0xdc, A::White),
    text: Token::new(0x1f, 0x23, 0x28, A::Default),
    text_muted: Token::new(0x57, 0x60, 0x6a, A::BrightBlack),
    text_subtle: Token::new(0x8c, 0x95, 0x9f, A::BrightBlack),
    accent: Token::new(0x35, 0x56, 0xd6, A::Blue),
    selection: Token::new(0xe2, 0xe9, 0xff, A::White),
    success: Token::new(0x1a, 0x7f, 0x37, A::Green),
    warning: Token::new(0x9a, 0x67, 0x00, A::Yellow),
    danger: Token::new(0xcf, 0x22, 0x2e, A::Red),
    info: Token::new(0x09, 0x69, 0xda, A::Cyan),
    data: [
        Token::new(0x1f, 0x86, 0xc4, A::Cyan),
        Token::new(0xc7, 0x7c, 0x00, A::Yellow),
        Token::new(0x00, 0x8f, 0x63, A::Green),
        Token::new(0x9e, 0x8a, 0x00, A::BrightYellow),
        Token::new(0x00, 0x5f, 0xb0, A::Blue),
        Token::new(0xc4, 0x4e, 0x00, A::Red),
        Token::new(0xb0, 0x4f, 0x8f, A::Magenta),
        Token::new(0x6e, 0x6e, 0x6e, A::BrightBlack),
    ],
    syntax: Syntax {
        key: Token::new(0x35, 0x56, 0xd6, A::Blue),
        string: Token::new(0x1a, 0x7f, 0x37, A::Green),
        number: Token::new(0xb3, 0x50, 0x00, A::Yellow),
        boolean: Token::new(0x82, 0x50, 0xdf, A::Magenta),
        null: Token::new(0x6e, 0x77, 0x81, A::BrightBlack),
        punctuation: Token::new(0x8c, 0x95, 0x9f, A::BrightBlack),
    },
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::color::Rgb;

    /// WCAG 2.x contrast ratio.
    fn contrast(a: Rgb, b: Rgb) -> f64 {
        fn lin(c: u8) -> f64 {
            let c = f64::from(c) / 255.0;
            if c <= 0.039_28 {
                c / 12.92
            } else {
                ((c + 0.055) / 1.055).powf(2.4)
            }
        }
        let l = |c: Rgb| 0.2126 * lin(c.0) + 0.7152 * lin(c.1) + 0.0722 * lin(c.2);
        let (x, y) = (l(a), l(b));
        (x.max(y) + 0.05) / (x.min(y) + 0.05)
    }

    #[test]
    fn text_roles_meet_wcag_aa() {
        for t in [&DARK, &LIGHT] {
            for bg in [t.bg, t.surface, t.surface_raised, t.selection] {
                let c = contrast(t.text.rgb, bg.rgb);
                assert!(c >= 4.5, "{:?} text on {}: {c:.2}", t.kind, bg.rgb.hex());
            }
            for (name, fg) in [
                ("muted", t.text_muted),
                ("accent", t.accent),
                ("success", t.success),
                ("warning", t.warning),
                ("danger", t.danger),
                ("info", t.info),
            ] {
                let c = contrast(fg.rgb, t.bg.rgb);
                assert!(c >= 4.5, "{:?} {name} on bg: {c:.2}", t.kind);
            }
        }
    }

    #[test]
    fn themes_match_their_kind() {
        assert!(!DARK.bg.rgb.is_light());
        assert!(LIGHT.bg.rgb.is_light());
        assert_eq!(ThemeKind::Dark.theme().kind, ThemeKind::Dark);
        assert_eq!(ThemeKind::Dark.toggled(), ThemeKind::Light);
    }

    #[test]
    fn data_palette_is_distinct() {
        for t in [&DARK, &LIGHT] {
            for (i, a) in t.data.iter().enumerate() {
                for b in &t.data[i + 1..] {
                    assert_ne!(a.rgb, b.rgb);
                }
            }
        }
    }

    #[test]
    fn named_cluster_colors() {
        assert_eq!(DARK.named("Red"), Some(DARK.danger));
        assert_eq!(LIGHT.named("green"), Some(LIGHT.success));
        assert_eq!(DARK.named("chartreuse"), None);
    }
}
