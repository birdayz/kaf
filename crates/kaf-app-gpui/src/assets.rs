//! Bundled fonts (Inter, JetBrains Mono; OFL) and Lucide icons (ISC).

use std::borrow::Cow;

use gpui::{App, Hsla, Svg, prelude::*, px, svg};

/// Third-party license texts for the bundled fonts and icons (Inter and
/// JetBrains Mono: SIL OFL 1.1; Lucide: ISC, portions MIT). Embedded so they
/// ship inside the binary; print them from a `--licenses` flag or About view.
pub const THIRD_PARTY_LICENSES: &[(&str, &str)] = &[
    (
        "Inter (SIL OFL 1.1)",
        include_str!("../assets/fonts/Inter-OFL.txt"),
    ),
    (
        "JetBrains Mono (SIL OFL 1.1)",
        include_str!("../assets/fonts/JetBrainsMono-OFL.txt"),
    ),
    (
        "Lucide icons (ISC, portions MIT)",
        include_str!("../assets/icons/LICENSE"),
    ),
];

/// All bundled third-party license texts as one printable document.
#[allow(dead_code)]
pub fn third_party_licenses() -> String {
    let mut out = String::new();
    for (name, text) in THIRD_PARTY_LICENSES {
        out.push_str(&format!("===== {name} =====\n\n{}\n\n", text.trim_end()));
    }
    out
}

pub fn load_fonts(cx: &App) {
    let fonts: Vec<Cow<'static, [u8]>> = vec![
        Cow::Borrowed(include_bytes!("../assets/fonts/Inter-Regular.ttf")),
        Cow::Borrowed(include_bytes!("../assets/fonts/Inter-Medium.ttf")),
        Cow::Borrowed(include_bytes!("../assets/fonts/Inter-SemiBold.ttf")),
        Cow::Borrowed(include_bytes!("../assets/fonts/JetBrainsMono-Regular.ttf")),
        Cow::Borrowed(include_bytes!("../assets/fonts/JetBrainsMono-Medium.ttf")),
    ];
    if let Err(e) = cx.text_system().add_fonts(fonts) {
        eprintln!("kaf: cannot load bundled fonts: {e:#}");
    }
}

macro_rules! icons {
    ($($name:ident => $file:literal),* $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[allow(dead_code)]
        pub enum Icon { $($name),* }
        impl Icon {
            fn bytes(self) -> &'static [u8] {
                match self {
                    $(Icon::$name => include_bytes!(concat!("../assets/icons/", $file, ".svg"))),*
                }
            }
        }
    };
}

icons! {
    Server => "server",
    Database => "database",
    Search => "search",
    List => "list",
    Radio => "radio",
    Pause => "pause",
    Play => "play",
    ChevronRight => "chevron-right",
    ChevronDown => "chevron-down",
    Sun => "sun",
    Moon => "moon",
    Command => "command",
    Layers => "layers",
    Circle => "circle",
    Copy => "copy",
    Filter => "filter",
    X => "x",
    Hash => "hash",
    Clock => "clock",
    Key => "key-round",
    Braces => "braces",
    ArrowDownToLine => "arrow-down-to-line",
    Table => "table-2",
    Users => "users",
    FileJson => "file-json",
    Activity => "activity",
    Enter => "corner-down-left",
    ArrowUp => "arrow-up",
    ArrowDown => "arrow-down",
    Minus => "minus",
    Square => "square",
}

pub fn icon(i: Icon, size: f32, color: Hsla) -> Svg {
    svg()
        .data(i.bytes())
        .size(px(size))
        .flex_none()
        .text_color(color)
}
