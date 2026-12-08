use clap::Subcommand;

use crate::Ctx;
use crate::output::{Cell, Column, Style, Table};

#[derive(Subcommand)]
pub enum NodeCmd {
    /// List brokers
    #[command(visible_alias = "list")]
    Ls,
}

pub async fn run(ctx: &Ctx, cmd: NodeCmd) -> anyhow::Result<()> {
    match cmd {
        NodeCmd::Ls => nodes(ctx).await,
    }
}

pub async fn nodes(ctx: &Ctx) -> anyhow::Result<()> {
    let client = ctx.connect().await?;
    let cluster = client.describe_cluster().await?;
    let mut t = Table::new(vec![
        Column::right("ID"),
        Column::left("ADDRESS"),
        Column::left("CONTROLLER"),
        Column::left("RACK").priority(1),
    ]);
    for b in &cluster.brokers {
        t.row(vec![
            Cell::text(b.id.to_string()),
            Cell::text(format!("{}:{}", b.host, b.port)).style(if b.is_fenced {
                Style::Bad
            } else {
                Style::Normal
            }),
            Cell::text(b.is_controller.to_string())
                .human(if b.is_controller { "●" } else { "" })
                .style(Style::Accent),
            Cell::text(b.rack.clone().unwrap_or_default()),
        ]);
    }
    ctx.out.list(&cluster.brokers, t, |b| b.id.to_string())?;
    Ok(())
}
