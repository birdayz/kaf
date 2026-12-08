//! Color values and terminal color mapping.

/// A 24-bit sRGB color.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Rgb(pub u8, pub u8, pub u8);

impl Rgb {
    /// Parses `#rrggbb`.
    pub fn from_hex(s: &str) -> Option<Self> {
        let s = s.strip_prefix('#')?;
        if s.len() != 6 || !s.is_ascii() {
            return None;
        }
        let c = |i: usize| u8::from_str_radix(&s[i..i + 2], 16).ok();
        Some(Self(c(0)?, c(2)?, c(4)?))
    }

    pub fn hex(self) -> String {
        format!("#{:02x}{:02x}{:02x}", self.0, self.1, self.2)
    }

    /// Perceived brightness in `0.0..=1.0` (Rec. 601 luma on gamma-encoded
    /// values), good enough to tell a dark from a light background.
    pub fn luma(self) -> f64 {
        (0.299 * f64::from(self.0) + 0.587 * f64::from(self.1) + 0.114 * f64::from(self.2)) / 255.0
    }

    pub fn is_light(self) -> bool {
        self.luma() > 0.5
    }

    /// Nearest color in the xterm 256-color palette, using only the 6×6×6 cube
    /// and the grayscale ramp (indices 16–255). Indices 0–15 are skipped
    /// because users remap them with their terminal theme.
    pub fn to_ansi256(self) -> u8 {
        const LEVELS: [u8; 6] = [0, 95, 135, 175, 215, 255];
        let nearest_level = |v: u8| -> usize {
            LEVELS
                .iter()
                .enumerate()
                .min_by_key(|(_, l)| (i32::from(**l) - i32::from(v)).abs())
                .map_or(0, |(i, _)| i)
        };
        let (r, g, b) = (
            nearest_level(self.0),
            nearest_level(self.1),
            nearest_level(self.2),
        );
        let cube = Rgb(LEVELS[r], LEVELS[g], LEVELS[b]);
        let cube_index = 16 + 36 * r + 6 * g + b;

        // Grayscale ramp: 232..=255 are 8, 18, ..., 238.
        let avg = (u32::from(self.0) + u32::from(self.1) + u32::from(self.2)) / 3;
        let step = (avg.saturating_sub(3) / 10).min(23);
        let gray_level = (8 + step * 10) as u8;
        let gray = Rgb(gray_level, gray_level, gray_level);
        let gray_index = 232 + step as usize;

        if self.distance(gray) < self.distance(cube) {
            gray_index as u8
        } else {
            cube_index as u8
        }
    }

    /// Squared distance weighted for human perception ("redmean").
    fn distance(self, o: Rgb) -> u32 {
        let rmean = (u32::from(self.0) + u32::from(o.0)) / 2;
        let dr = (i32::from(self.0) - i32::from(o.0)).unsigned_abs();
        let dg = (i32::from(self.1) - i32::from(o.1)).unsigned_abs();
        let db = (i32::from(self.2) - i32::from(o.2)).unsigned_abs();
        (((512 + rmean) * dr * dr) >> 8) + 4 * dg * dg + (((767 - rmean) * db * db) >> 8)
    }
}

/// The 16 ANSI colors, plus the terminal's own default color. These are
/// hand-picked per role because users theme them; [`Ansi16::Default`] means
/// "whatever the terminal uses for text/background".
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Ansi16 {
    Default,
    Black,
    Red,
    Green,
    Yellow,
    Blue,
    Magenta,
    Cyan,
    White,
    BrightBlack,
    BrightRed,
    BrightGreen,
    BrightYellow,
    BrightBlue,
    BrightMagenta,
    BrightCyan,
    BrightWhite,
}

/// A design token: the designed truecolor value and its hand-picked
/// 16-color fallback. The 256-color value is derived ([`Rgb::to_ansi256`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Token {
    pub rgb: Rgb,
    pub ansi16: Ansi16,
}

impl Token {
    pub const fn new(r: u8, g: u8, b: u8, ansi16: Ansi16) -> Self {
        Self {
            rgb: Rgb(r, g, b),
            ansi16,
        }
    }
}

/// What the output device can show.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ColorDepth {
    /// No color (`NO_COLOR`, `TERM=dumb`): emphasis through bold, dim,
    /// underline and reverse video only.
    None,
    Ansi16,
    Ansi256,
    TrueColor,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_round_trip() {
        let c = Rgb::from_hex("#7c9cff").unwrap();
        assert_eq!(c, Rgb(0x7c, 0x9c, 0xff));
        assert_eq!(c.hex(), "#7c9cff");
        assert_eq!(Rgb::from_hex("7c9cff"), None);
        assert_eq!(Rgb::from_hex("#7c9cf"), None);
        assert_eq!(Rgb::from_hex("#zzzzzz"), None);
    }

    #[test]
    fn ansi256_exact_cube_and_gray() {
        assert_eq!(Rgb(0, 0, 0).to_ansi256(), 16);
        assert_eq!(Rgb(255, 255, 255).to_ansi256(), 231);
        assert_eq!(Rgb(255, 0, 0).to_ansi256(), 196);
        assert_eq!(Rgb(95, 135, 175).to_ansi256(), 16 + 36 + 2 * 6 + 3);
        assert_eq!(Rgb(128, 128, 128).to_ansi256(), 244);
        assert_eq!(Rgb(18, 18, 18).to_ansi256(), 233);
    }

    #[test]
    fn ansi256_never_uses_user_themed_colors() {
        for v in (0..=255u8).step_by(17) {
            assert!(Rgb(v, 255 - v, v / 2).to_ansi256() >= 16);
        }
    }

    #[test]
    fn light_and_dark() {
        assert!(Rgb(255, 255, 255).is_light());
        assert!(Rgb(0xfd, 0xf6, 0xe3).is_light(), "solarized light");
        assert!(!Rgb(0, 0, 0).is_light());
        assert!(!Rgb(0x28, 0x2c, 0x34).is_light(), "one dark");
    }
}
