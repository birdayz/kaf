use clap::Subcommand;

use crate::Ctx;
use crate::output::{Cell, Column, Style, Table};

#[derive(Subcommand)]
pub enum NodeCmd {
    /// List brokers
    #[command(visible_alias = "list")]
    Ls,
    /// Show a broker's configs
    Describe(DescribeArgs),
}

#[derive(clap::Args)]
pub struct DescribeArgs {
    /// Broker ID (see `kaf nodes`)
    id: i32,
    /// Show every config, including defaults (default: only non-default values)
    #[arg(long)]
    all_configs: bool,
}

pub async fn run(ctx: &Ctx, cmd: NodeCmd) -> anyhow::Result<()> {
    match cmd {
        NodeCmd::Ls => nodes(ctx).await,
        NodeCmd::Describe(a) => describe(ctx, a).await,
    }
}

async fn describe(ctx: &Ctx, a: DescribeArgs) -> anyhow::Result<()> {
    let client = ctx.connect().await?;
    let cluster = client.describe_cluster().await?;
    let Some(broker) = cluster.brokers.iter().find(|b| b.id == a.id) else {
        let ids: Vec<String> = cluster.brokers.iter().map(|b| b.id.to_string()).collect();
        anyhow::bail!(
            "broker {} not found; the cluster has brokers {}",
            a.id,
            ids.join(", ")
        );
    };
    let mut configs = client.broker_configs(a.id).await?;
    if !a.all_configs {
        configs.retain(|c| !c.is_default);
    }
    #[derive(serde::Serialize)]
    struct Described<'x> {
        #[serde(flatten)]
        broker: &'x kaf_core::client::BrokerInfo,
        configs: &'x [kaf_core::client::TopicConfig],
    }
    let described = Described {
        broker,
        configs: &configs,
    };
    ctx.out.object(&described, |w| {
        writeln!(
            w,
            "Broker {} · {}:{}{}{}",
            broker.id,
            broker.host,
            broker.port,
            broker
                .rack
                .as_deref()
                .map(|r| format!(" · rack {r}"))
                .unwrap_or_default(),
            if broker.is_controller {
                " · controller"
            } else {
                ""
            }
        )?;
        writeln!(w)?;
        if configs.is_empty() {
            writeln!(w, "no non-default configs (--all-configs for all)")
        } else {
            ctx.out
                .write_table(w, &super::topic::describe::config_table(&configs))
        }
    })?;
    Ok(())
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
