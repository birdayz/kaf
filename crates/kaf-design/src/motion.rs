//! Motion (RFC 0003 "Motion"). Durations in milliseconds.

/// Panels and toasts entering or leaving.
pub const PANEL_MS: u64 = 160;
/// Highlight on a changed value, fading out.
pub const HIGHLIGHT_MS: u64 = 1200;
/// Nothing shows a spinner before this (RFC 0003 "Perceived speed").
pub const SPINNER_DELAY_MS: u64 = 150;
/// Spinner frame interval.
pub const SPINNER_FRAME_MS: u64 = 80;
/// How long informational toasts stay; errors stay twice as long.
pub const TOAST_MS: u64 = 4000;
/// Upper bound for redraws (RFC 0003: ≤ 60 fps).
pub const MAX_FPS: u64 = 60;

/// Braille spinner frames.
pub const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
