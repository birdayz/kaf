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
        overrides: ctx.overrides.clone(),
        demo: args.demo,
        theme: match args.theme {
            Theme::Auto => kaf_tui::ThemeChoice::Auto,
            Theme::Dark => kaf_tui::ThemeChoice::Dark,
            Theme::Light => kaf_tui::ThemeChoice::Light,
        },
    })
}
