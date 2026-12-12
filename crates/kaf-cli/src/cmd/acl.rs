//! `kaf acls` and `kaf acl create|delete` (RFC 0011, issue #6).
//!
//! ACLs have no name of their own, so there is no `acl describe`: `kaf acls`
//! with filters is the describe, and its `-o yaml` output is a manifest for
//! `kaf apply -f`.

use std::io::IsTerminal;

use clap::{Args, Subcommand};
use kaf_core::client::{
    AclBinding, AclFilter, AclOperation, AclPatternType, AclPermissionType, AclResourceType,
};

use super::topic::ensure_writable;
use crate::Ctx;
use crate::confirm::confirm;
use crate::output::{Cell, Column, Table};

fn parse_resource_type(s: &str) -> Result<AclResourceType, String> {
    s.parse()
}
fn parse_pattern_type(s: &str) -> Result<AclPatternType, String> {
    s.parse()
}
fn parse_operation(s: &str) -> Result<AclOperation, String> {
    s.parse()
}
fn parse_permission_type(s: &str) -> Result<AclPermissionType, String> {
    s.parse()
}

#[derive(Args)]
pub struct ListArgs {
    /// Only ACLs for this topic
    #[arg(long, conflicts_with_all = ["group", "resource_name"])]
    topic: Option<String>,
    /// Only ACLs for this consumer group
    #[arg(long, conflicts_with_all = ["resource_name"])]
    group: Option<String>,
    /// Resource type (topic, group, cluster, transactional_id, delegation_token, user)
    #[arg(long, value_name = "TYPE", value_parser = parse_resource_type, conflicts_with_all = ["topic", "group"])]
    resource_type: Option<AclResourceType>,
    /// Only ACLs for this resource name
    #[arg(long, value_name = "NAME")]
    resource_name: Option<String>,
    /// Name pattern: literal or prefixed
    #[arg(long, value_name = "TYPE", value_parser = parse_pattern_type)]
    pattern_type: Option<AclPatternType>,
    /// Only ACLs for this principal, e.g. User:alice (or User:*)
    #[arg(long)]
    principal: Option<String>,
    /// Only ACLs for this host ("*" matches any)
    #[arg(long)]
    host: Option<String>,
    /// Only ACLs with this operation (read, write, describe, ...)
    #[arg(long, value_name = "OP", value_parser = parse_operation)]
    operation: Option<AclOperation>,
    /// Only ACLs with this permission (allow or deny)
    #[arg(long, value_name = "TYPE", value_parser = parse_permission_type)]
    permission: Option<AclPermissionType>,
}

impl ListArgs {
    fn filter(&self) -> anyhow::Result<AclFilter> {
        let mut f = AclFilter::all();
        f.pattern_type = self.pattern_type.unwrap_or_default();
        f.operation = self.operation.unwrap_or_default();
        f.permission_type = self.permission.unwrap_or_default();
        f.principal = self.principal.clone();
        f.host = self.host.clone();
        if let Some(topic) = &self.topic {
            f.resource_type = AclResourceType::Topic;
            f.resource_name = Some(topic.clone());
        } else if let Some(group) = &self.group {
            f.resource_type = AclResourceType::Group;
            f.resource_name = Some(group.clone());
        } else {
            f.resource_type = self.resource_type.unwrap_or_default();
            f.resource_name = self.resource_name.clone();
        }
        Ok(f)
    }
}

pub async fn list(ctx: &Ctx, args: ListArgs) -> anyhow::Result<()> {
    let filter = args.filter()?;
    let client = ctx.connect().await?;
    let bindings = client.describe_acls(&filter).await?;
    let mut t = Table::new(vec![
        Column::left("RESOURCE"),
        Column::left("NAME"),
        Column::left("PATTERN").priority(1),
        Column::left("PRINCIPAL"),
        Column::left("HOST").priority(1),
        Column::left("OPERATION"),
        Column::left("PERMISSION"),
    ]);
    for b in &bindings {
        t.row(vec![
            Cell::text(b.resource_type.as_str()),
            Cell::text(b.resource_name.clone()),
            Cell::text(b.pattern_type.as_str()),
            Cell::text(b.principal.clone()),
            Cell::text(b.host.clone()),
            Cell::text(b.operation.as_str()),
            Cell::text(b.permission_type.as_str()),
        ]);
    }
    ctx.out.list(&bindings, t, |b| b.describe())?;
    Ok(())
}

#[derive(Subcommand)]
pub enum AclCmd {
    /// Create one ACL binding
    Create(BindingArgs),
    /// Delete one ACL binding (exact match)
    Delete(BindingArgs),
}

#[derive(Args)]
pub struct BindingArgs {
    /// Principal to grant or deny, e.g. User:alice
    #[arg(long, required = true)]
    principal: String,
    /// Operation: read, write, create, delete, alter, describe, all, ...
    #[arg(long, required = true, value_name = "OP", value_parser = parse_operation)]
    operation: AclOperation,
    /// Allow or deny [default: allow]
    #[arg(long, value_name = "TYPE", value_parser = parse_permission_type)]
    permission: Option<AclPermissionType>,
    /// Host the principal connects from [default: *]
    #[arg(long, default_value = "*")]
    host: String,
    /// ACL for this topic
    #[arg(long, conflicts_with_all = ["group", "resource_name", "resource_type"])]
    topic: Option<String>,
    /// ACL for this consumer group
    #[arg(long, conflicts_with_all = ["resource_name", "resource_type"])]
    group: Option<String>,
    /// Resource type (with --resource-name)
    #[arg(long, value_name = "TYPE", value_parser = parse_resource_type)]
    resource_type: Option<AclResourceType>,
    /// Resource name (with --resource-type; default type topic)
    #[arg(long, value_name = "NAME")]
    resource_name: Option<String>,
    /// Name pattern: literal or prefixed [default: literal]
    #[arg(long, value_name = "TYPE", value_parser = parse_pattern_type)]
    pattern_type: Option<AclPatternType>,
}

impl BindingArgs {
    fn binding(&self) -> anyhow::Result<AclBinding> {
        let (resource_type, resource_name) = if let Some(topic) = &self.topic {
            (AclResourceType::Topic, topic.clone())
        } else if let Some(group) = &self.group {
            (AclResourceType::Group, group.clone())
        } else if let Some(name) = &self.resource_name {
            (
                self.resource_type.unwrap_or(AclResourceType::Topic),
                name.clone(),
            )
        } else if self.resource_type == Some(AclResourceType::Cluster) {
            (AclResourceType::Cluster, "kafka-cluster".to_string())
        } else {
            anyhow::bail!(
                "give --topic NAME, --group NAME, or --resource-name NAME (with --resource-type TYPE)"
            );
        };
        let binding = AclBinding {
            resource_type,
            resource_name,
            pattern_type: self.pattern_type.unwrap_or(AclPatternType::Literal),
            principal: self.principal.clone(),
            host: self.host.clone(),
            operation: self.operation,
            permission_type: self.permission.unwrap_or(AclPermissionType::Allow),
        };
        binding.validate()?;
        Ok(binding)
    }
}

pub async fn run(ctx: &Ctx, cmd: AclCmd) -> anyhow::Result<()> {
    match cmd {
        AclCmd::Create(a) => create(ctx, a).await,
        AclCmd::Delete(a) => delete(ctx, a).await,
    }
}

fn notice(msg: impl AsRef<str>) {
    if std::io::stderr().is_terminal() {
        eprintln!("{}", msg.as_ref());
    }
}

async fn create(ctx: &Ctx, a: BindingArgs) -> anyhow::Result<()> {
    let binding = a.binding()?;
    ensure_writable(ctx)?;
    let client = ctx.connect().await?;
    let mut outcomes = client.create_acls(std::slice::from_ref(&binding)).await?;
    let outcome = outcomes.remove(0);
    if let Some(e) = &outcome.error {
        anyhow::bail!("cannot create ACL {}: {e}", binding.describe());
    }
    notice(format!("Created ACL {}.", binding.describe()));
    ctx.out
        .object(&outcome, |w| writeln!(w, "{}", binding.describe()))?;
    Ok(())
}

async fn delete(ctx: &Ctx, a: BindingArgs) -> anyhow::Result<()> {
    let binding = a.binding()?;
    ensure_writable(ctx)?;
    let client = ctx.connect().await?;
    if !confirm(&format!("Delete ACL {}?", binding.describe()), ctx.yes)? {
        anyhow::bail!("aborted; nothing deleted");
    }
    let mut outcomes = client.delete_acls(std::slice::from_ref(&binding)).await?;
    let outcome = outcomes.remove(0);
    if let Some(e) = &outcome.error {
        anyhow::bail!("cannot delete ACL {}: {e}", binding.describe());
    }
    if outcome.deleted.is_empty() {
        anyhow::bail!(
            "no ACL matches {} exactly; list bindings with `kaf acls` (filters) to find the exact pattern, host and operation",
            binding.describe()
        );
    }
    notice(format!("Deleted ACL {}.", binding.describe()));
    ctx.out
        .object(&outcome, |w| writeln!(w, "{}", binding.describe()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_from_topic_group_and_resource_flags() {
        let a = BindingArgs {
            principal: "User:alice".into(),
            operation: AclOperation::Read,
            permission: None,
            host: "*".into(),
            topic: Some("orders".into()),
            group: None,
            resource_type: None,
            resource_name: None,
            pattern_type: None,
        };
        let b = a.binding().unwrap();
        assert_eq!(b.resource_type, AclResourceType::Topic);
        assert_eq!(b.resource_name, "orders");
        assert_eq!(b.permission_type, AclPermissionType::Allow);

        let mut a = BindingArgs {
            topic: None,
            group: Some("billing".into()),
            ..a
        };
        a.operation = AclOperation::Write;
        let b = a.binding().unwrap();
        assert_eq!(b.resource_type, AclResourceType::Group);
        assert_eq!(b.resource_name, "billing");

        let a = BindingArgs {
            topic: None,
            group: None,
            resource_name: Some("tx-1".into()),
            resource_type: Some(AclResourceType::TransactionalId),
            ..a
        };
        let b = a.binding().unwrap();
        assert_eq!(b.resource_type, AclResourceType::TransactionalId);
    }

    #[test]
    fn cli_definition_is_valid() {
        <crate::Cli as clap::CommandFactory>::command().debug_assert();
    }
}
