//! `kaf ui`: the terminal UI (RFC 0003), implemented in kaf-tui.

use clap::{Args, ValueEnum};

use crate::Ctx;

#[derive(Args)]
pub struct UiArgs {
    /// Show sample data instead of connecting, to preview every view
    #[arg(long)]
    demo: bool,
    /// Color theme [default: detected from the terminal background]
    #[arg(long, value_enum, default_value_t = Theme::Auto, env = "KAF_THEME")]
    theme: Theme,
    /// Icons: unicode (default), nerd (Nerd Font glyphs) or ascii [default: ui.icons in the config]
    #[arg(long, value_enum, env = "KAF_ICONS")]
    icons: Option<Icons>,
}

#[derive(Clone, Copy, ValueEnum)]
enum Icons {
    Unicode,
    Nerd,
    Ascii,
}

#[derive(Clone, Copy, ValueEnum)]
enum Theme {
    Auto,
    Dark,
    Light,
}

pub fn run(ctx: &Ctx, args: UiArgs) -> anyhow::Result<()> {
    kaf_tui::run(kaf_tui::Options {
        config: ctx.config.clone(),
        config_path: ctx.config_path.clone(),
        overrides: ctx.overrides.clone(),
        icons: args.icons.map(|i| match i {
            Icons::Unicode => kaf_tui::IconSet::Unicode,
            Icons::Nerd => kaf_tui::IconSet::Nerd,
            Icons::Ascii => kaf_tui::IconSet::Ascii,
        }),
        demo: args.demo,
        theme: match args.theme {
            Theme::Auto => kaf_tui::ThemeChoice::Auto,
            Theme::Dark => kaf_tui::ThemeChoice::Dark,
            Theme::Light => kaf_tui::ThemeChoice::Light,
        },
    })
}
