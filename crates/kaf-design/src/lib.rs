//! kaf design tokens (RFC 0003).
//!
//! The source of truth for colors, spacing and motion of `kaf ui`. The desktop preview
//! (`kaf-app-gpui`) does not depend on this crate and has its own palette in its
//! `theme.rs`; the contrast tests here do not cover it. Front ends never use raw colors: they pick a
//! semantic role from a [`Theme`] and map it to what the
//! output device can show ([`ColorDepth`]).
//!
//! - [`tokens`]: color roles for the dark and light themes, the data palette
//!   and syntax colors.
//! - [`color`]: color values and the truecolor → 256 → 16 color mapping.
//! - [`detect`]: terminal background (OSC 11) and color depth detection.
//! - [`spacing`] and [`motion`]: layout and animation constants.

pub mod color;
pub mod detect;
pub mod motion;
pub mod spacing;
pub mod tokens;

pub use color::{Ansi16, ColorDepth, Rgb, Token};
pub use tokens::{DARK, LIGHT, Syntax, Theme, ThemeKind};
