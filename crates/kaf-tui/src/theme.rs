//! Maps design tokens (kaf-design) to ratatui styles for the detected color
//! depth. Views never use raw colors; they ask for a semantic style here.

use kaf_design::{Ansi16, ColorDepth, Theme, ThemeKind, Token};
use ratatui::style::{Color, Modifier, Style};

#[derive(Clone, Copy, Debug)]
pub struct Styles {
    pub kind: ThemeKind,
    pub depth: ColorDepth,
    t: &'static Theme,
}

impl Styles {
    pub fn new(kind: ThemeKind, depth: ColorDepth) -> Self {
        Self {
            kind,
            depth,
            t: kind.theme(),
        }
    }

    pub fn tokens(&self) -> &'static Theme {
        self.t
    }

    /// The terminal color for a token, or `None` in monochrome mode.
    pub fn color(&self, token: Token) -> Option<Color> {
        Some(match self.depth {
            ColorDepth::None => return None,
            ColorDepth::TrueColor => {
                let kaf_design::Rgb(r, g, b) = token.rgb;
                Color::Rgb(r, g, b)
            }
            ColorDepth::Ansi256 => Color::Indexed(token.rgb.to_ansi256()),
            ColorDepth::Ansi16 => ansi16(token.ansi16),
        })
    }

    fn fg(&self, token: Token, mono: Modifier) -> Style {
        match self.color(token) {
            Some(c) => Style::new().fg(c),
            None => Style::new().add_modifier(mono),
        }
    }

    fn bg(&self, token: Token) -> Style {
        match self.color(token) {
            Some(c) => Style::new().bg(c),
            None => Style::new(),
        }
    }

    pub fn text(&self) -> Style {
        self.fg(self.t.text, Modifier::empty())
    }
    pub fn strong(&self) -> Style {
        self.text().add_modifier(Modifier::BOLD)
    }
    pub fn muted(&self) -> Style {
        self.fg(self.t.text_muted, Modifier::empty())
    }
    pub fn subtle(&self) -> Style {
        self.fg(self.t.text_subtle, Modifier::DIM)
    }
    pub fn accent(&self) -> Style {
        self.fg(self.t.accent, Modifier::BOLD)
    }
    pub fn success(&self) -> Style {
        self.fg(self.t.success, Modifier::empty())
    }
    pub fn warning(&self) -> Style {
        self.fg(self.t.warning, Modifier::BOLD)
    }
    pub fn danger(&self) -> Style {
        self.fg(self.t.danger, Modifier::BOLD)
    }
    pub fn info(&self) -> Style {
        self.fg(self.t.info, Modifier::empty())
    }
    pub fn border(&self) -> Style {
        self.fg(self.t.border, Modifier::DIM)
    }
    pub fn border_focus(&self) -> Style {
        self.fg(self.t.accent, Modifier::empty())
    }
    /// Data palette entry `i` (wraps), for partitions and series.
    pub fn data(&self, i: usize) -> Style {
        self.fg(self.t.data[i % self.t.data.len()], Modifier::empty())
    }
    /// A token as foreground (e.g. a per-cluster accent).
    pub fn token(&self, token: Token) -> Style {
        self.fg(token, Modifier::BOLD)
    }

    /// Column headers: muted and bold (RFC 0009 rich tables).
    pub fn header(&self) -> Style {
        self.muted().add_modifier(Modifier::BOLD)
    }
    /// The selected row; reverse video when there is no color.
    pub fn selected(&self) -> Style {
        match self.depth {
            ColorDepth::None => Style::new().add_modifier(Modifier::REVERSED),
            _ => self.bg(self.t.selection),
        }
    }
    /// Row under the mouse pointer.
    pub fn hover(&self) -> Style {
        match self.depth {
            ColorDepth::None => Style::new().add_modifier(Modifier::UNDERLINED),
            _ => self.bg(self.t.surface_raised),
        }
    }
    /// Popovers: palette, help, toasts.
    pub fn raised(&self) -> Style {
        self.bg(self.t.surface_raised).patch(self.text())
    }
    /// Characters matched by a fuzzy filter.
    pub fn matched(&self) -> Style {
        self.accent().add_modifier(Modifier::BOLD)
    }
    pub fn skeleton(&self) -> Style {
        self.fg(self.t.surface_raised, Modifier::DIM)
    }

    pub fn json_key(&self) -> Style {
        self.fg(self.t.syntax.key, Modifier::BOLD)
    }
    pub fn json_string(&self) -> Style {
        self.fg(self.t.syntax.string, Modifier::empty())
    }
    pub fn json_number(&self) -> Style {
        self.fg(self.t.syntax.number, Modifier::empty())
    }
    pub fn json_bool(&self) -> Style {
        self.fg(self.t.syntax.boolean, Modifier::empty())
    }
    pub fn json_null(&self) -> Style {
        self.fg(self.t.syntax.null, Modifier::ITALIC)
    }
    pub fn json_punct(&self) -> Style {
        self.fg(self.t.syntax.punctuation, Modifier::DIM)
    }
}

fn ansi16(c: Ansi16) -> Color {
    match c {
        Ansi16::Default => Color::Reset,
        Ansi16::Black => Color::Black,
        Ansi16::Red => Color::Red,
        Ansi16::Green => Color::Green,
        Ansi16::Yellow => Color::Yellow,
        Ansi16::Blue => Color::Blue,
        Ansi16::Magenta => Color::Magenta,
        Ansi16::Cyan => Color::Cyan,
        Ansi16::White => Color::Gray,
        Ansi16::BrightBlack => Color::DarkGray,
        Ansi16::BrightRed => Color::LightRed,
        Ansi16::BrightGreen => Color::LightGreen,
        Ansi16::BrightYellow => Color::LightYellow,
        Ansi16::BrightBlue => Color::LightBlue,
        Ansi16::BrightMagenta => Color::LightMagenta,
        Ansi16::BrightCyan => Color::LightCyan,
        Ansi16::BrightWhite => Color::White,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn depths() {
        let accent = |d| Styles::new(ThemeKind::Dark, d).accent();
        assert_eq!(
            accent(ColorDepth::TrueColor).fg,
            Some(Color::Rgb(0x7c, 0x9c, 0xff))
        );
        assert!(matches!(accent(ColorDepth::Ansi256).fg, Some(Color::Indexed(i)) if i >= 16));
        assert_eq!(accent(ColorDepth::Ansi16).fg, Some(Color::LightBlue));
        let mono = accent(ColorDepth::None);
        assert_eq!(mono.fg, None);
        assert!(mono.add_modifier.contains(Modifier::BOLD));
        assert!(
            Styles::new(ThemeKind::Light, ColorDepth::None)
                .selected()
                .add_modifier
                .contains(Modifier::REVERSED)
        );
    }
}
