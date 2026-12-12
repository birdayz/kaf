//! Spacing and shape (RFC 0003 "Spacing & shape").

/// App layout grid in logical pixels.
pub const GRID_PX: u16 = 4;
/// Corner radii in logical pixels: controls and cards.
pub const RADIUS_SMALL_PX: u16 = 6;
pub const RADIUS_LARGE_PX: u16 = 10;
/// App type scale in logical pixels (caption, body, body-strong, heading, title).
pub const TYPE_SCALE_PX: [u16; 5] = [11, 13, 14, 17, 22];

/// TUI: horizontal padding inside panes, in cells.
pub const TUI_PADDING_X: u16 = 1;
/// TUI: gap between table columns, in cells.
pub const TUI_COLUMN_GAP: u16 = 2;
/// TUI: smallest supported terminal; layouts must work at this size.
pub const TUI_MIN_SIZE: (u16, u16) = (80, 24);
