//! kaf logo, bundled fonts (Inter, JetBrains Mono; OFL) and Lucide icons (ISC).

use std::borrow::Cow;
use std::sync::{Arc, LazyLock};

use crate::theme::Mode;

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

/// Unlike the monochrome toolbar icons, the mark needs its original colors.
/// Rasterize each theme once, at enough resolution for high-density displays.
pub fn logo(mode: Mode) -> Arc<gpui::RenderImage> {
    fn render(bytes: &[u8]) -> Arc<gpui::RenderImage> {
        gpui::SvgRenderer::new(Arc::new(()))
            .render_single_frame(bytes, 64. / 1024.)
            .expect("bundled kaf mark")
    }
    static DARK: LazyLock<Arc<gpui::RenderImage>> =
        LazyLock::new(|| render(include_bytes!("../../../assets/brand/mark-dark.svg")));
    static LIGHT: LazyLock<Arc<gpui::RenderImage>> =
        LazyLock::new(|| render(include_bytes!("../../../assets/brand/mark-light.svg")));
    match mode {
        Mode::Dark => DARK.clone(),
        Mode::Light => LIGHT.clone(),
    }
}

/// X11 reads the window icon directly; Wayland uses the desktop entry's icon.
pub fn window_icon() -> Arc<image::RgbaImage> {
    image::load_from_memory(include_bytes!("../../../assets/brand/icon-128.png"))
        .expect("bundled kaf window icon")
        .into_rgba8()
        .into()
}

macro_rules! icons {
    ($($name:ident => $file:literal),* $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Icon { $($name),* }
        /// File stems of every bundled icon, for the test that keeps assets/icons and
        /// this list in step.
        #[cfg(test)]
        const ICON_FILES: &[&str] = &[$($file),*];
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
    Play => "play",
    ChevronRight => "chevron-right",
    ChevronDown => "chevron-down",
    Sun => "sun",
    Moon => "moon",
    Command => "command",
    Layers => "layers",
    Copy => "copy",
    Filter => "filter",
    X => "x",
    Hash => "hash",
    Key => "key-round",
    Braces => "braces",
    ArrowDownToLine => "arrow-down-to-line",
    Users => "users",
    FileJson => "file-json",
    Activity => "activity",
    Enter => "corner-down-left",
    ArrowUp => "arrow-up",
    ArrowDown => "arrow-down",
    Minus => "minus",
    Square => "square",
    Plus => "plus",
    Check => "check",
    Ellipsis => "ellipsis",
    Alert => "triangle-alert",
}

pub fn icon(i: Icon, size: f32, color: Hsla) -> Svg {
    svg()
        .data(i.bytes())
        .size(px(size))
        .flex_none()
        .text_color(color)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn branded_window_and_theme_marks() {
        let dark = logo(Mode::Dark);
        let light = logo(Mode::Light);
        assert_eq!(window_icon().dimensions(), (128, 128));
        assert!(Arc::ptr_eq(&dark, &logo(Mode::Dark)));
        assert_eq!(light.size(0), dark.size(0));
        assert_ne!(dark.as_bytes(0).unwrap(), light.as_bytes(0).unwrap());
    }

    /// An icon file nobody lists is embedded for nothing (or never shipped); a listed
    /// icon without a file does not compile. Every variant must also be used, which the
    /// compiler enforces now that the enum has no dead-code allowance.
    #[test]
    fn icon_directory_matches_the_icon_list() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("assets/icons");
        let mut on_disk: Vec<String> = std::fs::read_dir(&dir)
            .expect("assets/icons")
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter_map(|n| n.strip_suffix(".svg").map(str::to_string))
            .collect();
        on_disk.sort();
        let mut listed: Vec<String> = ICON_FILES.iter().map(|s| s.to_string()).collect();
        listed.sort();
        assert_eq!(on_disk, listed);
    }

    #[test]
    fn every_icon_is_an_svg() {
        for f in ICON_FILES {
            let bytes = std::fs::read(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("assets/icons")
                    .join(format!("{f}.svg")),
            )
            .unwrap();
            assert!(String::from_utf8_lossy(&bytes).contains("<svg"), "{f}");
        }
    }
}
