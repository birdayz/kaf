//! Access control lists: describe, create and delete bindings (issue #6).
//!
//! These are kaf's own types; the engine's wire types never leave this crate
//! (RFC 0001), so callers work with the string forms Kafka operators use:
//! `topic`, `read`, `allow`, `literal`, and so on.

use std::str::FromStr;

use krafka::admin::{
    AclBinding as WireBinding, AclFilter as WireFilter, AclOperation as WireOperation,
    AclPatternType as WirePatternType, AclPermissionType as WirePermissionType,
    AclResourceType as WireResourceType, CreateAclsOptions, DeleteAclsOptions, DescribeAclsOptions,
};
use serde::Serialize;

use crate::{Client, Error, Result};

/// What an ACL applies to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AclResourceType {
    Unknown,
    #[default]
    Any,
    Topic,
    Group,
    Cluster,
    TransactionalId,
    DelegationToken,
    User,
}

impl AclResourceType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Any => "any",
            Self::Topic => "topic",
            Self::Group => "group",
            Self::Cluster => "cluster",
            Self::TransactionalId => "transactional_id",
            Self::DelegationToken => "delegation_token",
            Self::User => "user",
        }
    }

    fn to_wire(self) -> WireResourceType {
        match self {
            Self::Unknown => WireResourceType::Unknown,
            Self::Any => WireResourceType::Any,
            Self::Topic => WireResourceType::Topic,
            Self::Group => WireResourceType::Group,
            Self::Cluster => WireResourceType::Cluster,
            Self::TransactionalId => WireResourceType::TransactionalId,
            Self::DelegationToken => WireResourceType::DelegationToken,
            Self::User => WireResourceType::User,
        }
    }

    fn from_wire(w: WireResourceType) -> Self {
        match w {
            WireResourceType::Topic => Self::Topic,
            WireResourceType::Group => Self::Group,
            WireResourceType::Cluster => Self::Cluster,
            WireResourceType::TransactionalId => Self::TransactionalId,
            WireResourceType::DelegationToken => Self::DelegationToken,
            WireResourceType::User => Self::User,
            WireResourceType::Any => Self::Any,
            _ => Self::Unknown,
        }
    }
}

/// How a resource name matches: one name, or a prefix of names.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AclPatternType {
    Unknown,
    #[default]
    Any,
    /// Filter-only: matches literal, prefixed and wildcard patterns.
    Match,
    Literal,
    Prefixed,
}

impl AclPatternType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Any => "any",
            Self::Match => "match",
            Self::Literal => "literal",
            Self::Prefixed => "prefixed",
        }
    }

    fn to_wire(self) -> WirePatternType {
        match self {
            Self::Unknown => WirePatternType::Unknown,
            Self::Any => WirePatternType::Any,
            Self::Match => WirePatternType::Match,
            Self::Literal => WirePatternType::Literal,
            Self::Prefixed => WirePatternType::Prefixed,
        }
    }

    fn from_wire(w: WirePatternType) -> Self {
        match w {
            WirePatternType::Match => Self::Match,
            WirePatternType::Literal => Self::Literal,
            WirePatternType::Prefixed => Self::Prefixed,
            WirePatternType::Any => Self::Any,
            _ => Self::Unknown,
        }
    }
}

/// The action an ACL grants or denies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AclOperation {
    Unknown,
    #[default]
    Any,
    All,
    Read,
    Write,
    Create,
    Delete,
    Alter,
    Describe,
    ClusterAction,
    DescribeConfigs,
    AlterConfigs,
    IdempotentWrite,
    CreateTokens,
    DescribeTokens,
    TwoPhaseCommit,
}

impl AclOperation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Any => "any",
            Self::All => "all",
            Self::Read => "read",
            Self::Write => "write",
            Self::Create => "create",
            Self::Delete => "delete",
            Self::Alter => "alter",
            Self::Describe => "describe",
            Self::ClusterAction => "cluster_action",
            Self::DescribeConfigs => "describe_configs",
            Self::AlterConfigs => "alter_configs",
            Self::IdempotentWrite => "idempotent_write",
            Self::CreateTokens => "create_tokens",
            Self::DescribeTokens => "describe_tokens",
            Self::TwoPhaseCommit => "two_phase_commit",
        }
    }

    fn to_wire(self) -> WireOperation {
        match self {
            Self::Unknown => WireOperation::Unknown,
            Self::Any => WireOperation::Any,
            Self::All => WireOperation::All,
            Self::Read => WireOperation::Read,
            Self::Write => WireOperation::Write,
            Self::Create => WireOperation::Create,
            Self::Delete => WireOperation::Delete,
            Self::Alter => WireOperation::Alter,
            Self::Describe => WireOperation::Describe,
            Self::ClusterAction => WireOperation::ClusterAction,
            Self::DescribeConfigs => WireOperation::DescribeConfigs,
            Self::AlterConfigs => WireOperation::AlterConfigs,
            Self::IdempotentWrite => WireOperation::IdempotentWrite,
            Self::CreateTokens => WireOperation::CreateTokens,
            Self::DescribeTokens => WireOperation::DescribeTokens,
            Self::TwoPhaseCommit => WireOperation::TwoPhaseCommit,
        }
    }

    fn from_wire(w: WireOperation) -> Self {
        match w {
            WireOperation::All => Self::All,
            WireOperation::Read => Self::Read,
            WireOperation::Write => Self::Write,
            WireOperation::Create => Self::Create,
            WireOperation::Delete => Self::Delete,
            WireOperation::Alter => Self::Alter,
            WireOperation::Describe => Self::Describe,
            WireOperation::ClusterAction => Self::ClusterAction,
            WireOperation::DescribeConfigs => Self::DescribeConfigs,
            WireOperation::AlterConfigs => Self::AlterConfigs,
            WireOperation::IdempotentWrite => Self::IdempotentWrite,
            WireOperation::CreateTokens => Self::CreateTokens,
            WireOperation::DescribeTokens => Self::DescribeTokens,
            WireOperation::TwoPhaseCommit => Self::TwoPhaseCommit,
            WireOperation::Any => Self::Any,
            _ => Self::Unknown,
        }
    }
}

/// Whether an ACL allows or denies the operation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AclPermissionType {
    Unknown,
    #[default]
    Any,
    Deny,
    Allow,
}

impl AclPermissionType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Any => "any",
            Self::Deny => "deny",
            Self::Allow => "allow",
        }
    }

    fn to_wire(self) -> WirePermissionType {
        match self {
            Self::Unknown => WirePermissionType::Unknown,
            Self::Any => WirePermissionType::Any,
            Self::Deny => WirePermissionType::Deny,
            Self::Allow => WirePermissionType::Allow,
        }
    }

    fn from_wire(w: WirePermissionType) -> Self {
        match w {
            WirePermissionType::Deny => Self::Deny,
            WirePermissionType::Allow => Self::Allow,
            WirePermissionType::Any => Self::Any,
            _ => Self::Unknown,
        }
    }
}

fn normalize(s: &str) -> String {
    s.trim().to_ascii_lowercase().replace(['-', ' '], "_")
}

macro_rules! from_str_impl {
    ($ty:ty, $valid:expr) => {
        impl FromStr for $ty {
            type Err = String;

            fn from_str(s: &str) -> std::result::Result<Self, String> {
                let want = normalize(s);
                for (name, value) in *$valid {
                    if want == *name {
                        return Ok(value);
                    }
                }
                Err(format!(
                    "unknown {} {s:?}; valid values: {}",
                    stringify!($ty),
                    $valid
                        .iter()
                        .map(|(n, _)| *n)
                        .collect::<Vec<_>>()
                        .join(", ")
                ))
            }
        }
    };
}

from_str_impl!(
    AclResourceType,
    &[
        ("any", AclResourceType::Any),
        ("topic", AclResourceType::Topic),
        ("group", AclResourceType::Group),
        ("cluster", AclResourceType::Cluster),
        ("transactional_id", AclResourceType::TransactionalId),
        ("transactionalid", AclResourceType::TransactionalId),
        ("delegation_token", AclResourceType::DelegationToken),
        ("delegationtoken", AclResourceType::DelegationToken),
        ("user", AclResourceType::User),
    ]
);

from_str_impl!(
    AclPatternType,
    &[
        ("any", AclPatternType::Any),
        ("match", AclPatternType::Match),
        ("literal", AclPatternType::Literal),
        ("prefixed", AclPatternType::Prefixed),
    ]
);

from_str_impl!(
    AclOperation,
    &[
        ("any", AclOperation::Any),
        ("all", AclOperation::All),
        ("read", AclOperation::Read),
        ("write", AclOperation::Write),
        ("create", AclOperation::Create),
        ("delete", AclOperation::Delete),
        ("alter", AclOperation::Alter),
        ("describe", AclOperation::Describe),
        ("cluster_action", AclOperation::ClusterAction),
        ("describe_configs", AclOperation::DescribeConfigs),
        ("alter_configs", AclOperation::AlterConfigs),
        ("idempotent_write", AclOperation::IdempotentWrite),
        ("create_tokens", AclOperation::CreateTokens),
        ("describe_tokens", AclOperation::DescribeTokens),
        ("two_phase_commit", AclOperation::TwoPhaseCommit),
    ]
);

from_str_impl!(
    AclPermissionType,
    &[
        ("any", AclPermissionType::Any),
        ("deny", AclPermissionType::Deny),
        ("allow", AclPermissionType::Allow),
    ]
);

/// One ACL binding: allow or deny `principal` at `host` to perform
/// `operation` on resources of `resource_type` matching `resource_name`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct AclBinding {
    pub resource_type: AclResourceType,
    pub resource_name: String,
    pub pattern_type: AclPatternType,
    pub principal: String,
    pub host: String,
    pub operation: AclOperation,
    pub permission_type: AclPermissionType,
}

impl AclBinding {
    fn to_wire(&self) -> WireBinding {
        WireBinding {
            resource_type: self.resource_type.to_wire(),
            resource_name: self.resource_name.clone(),
            pattern_type: self.pattern_type.to_wire(),
            principal: self.principal.clone(),
            host: self.host.clone(),
            operation: self.operation.to_wire(),
            permission_type: self.permission_type.to_wire(),
        }
    }

    fn from_wire(w: WireBinding) -> Self {
        Self {
            resource_type: AclResourceType::from_wire(w.resource_type),
            resource_name: w.resource_name,
            pattern_type: AclPatternType::from_wire(w.pattern_type),
            principal: w.principal,
            host: w.host,
            operation: AclOperation::from_wire(w.operation),
            permission_type: AclPermissionType::from_wire(w.permission_type),
        }
    }

    /// Whether the broker would accept this binding as a creation (or as an
    /// exact delete). Filters (`any`, `match`) are only for describing.
    pub fn validate(&self) -> Result<()> {
        let bad = |why: String| Err(Error::Config(why));
        match self.resource_type {
            AclResourceType::Topic
            | AclResourceType::Group
            | AclResourceType::Cluster
            | AclResourceType::TransactionalId
            | AclResourceType::DelegationToken
            | AclResourceType::User => {}
            other => {
                return bad(format!(
                    "ACL resource type {} cannot be created; use one of topic, group, cluster, transactional_id, delegation_token, user",
                    other.as_str()
                ));
            }
        }
        if self.resource_name.is_empty() && self.resource_type != AclResourceType::Cluster {
            return bad(format!(
                "ACL resource name is required for {} resources",
                self.resource_type.as_str()
            ));
        }
        match self.pattern_type {
            AclPatternType::Literal | AclPatternType::Prefixed => {}
            other => {
                return bad(format!(
                    "ACL pattern type {} cannot be created; use literal or prefixed",
                    other.as_str()
                ));
            }
        }
        if self.principal.trim().is_empty() {
            return bad("ACL principal is required, e.g. User:alice".into());
        }
        if self.host.trim().is_empty() {
            return bad("ACL host is required (\"*\" matches any host)".into());
        }
        match self.operation {
            AclOperation::Any | AclOperation::Unknown => {
                return bad(format!(
                    "ACL operation {} cannot be created; name a concrete operation such as read or write",
                    self.operation.as_str()
                ));
            }
            _ => {}
        }
        match self.permission_type {
            AclPermissionType::Allow | AclPermissionType::Deny => {}
            other => {
                return bad(format!(
                    "ACL permission type {} cannot be created; use allow or deny",
                    other.as_str()
                ));
            }
        }
        Ok(())
    }

    /// A filter matching exactly this binding (for delete).
    pub fn filter(&self) -> AclFilter {
        AclFilter {
            resource_type: self.resource_type,
            resource_name: Some(self.resource_name.clone()),
            pattern_type: self.pattern_type,
            principal: Some(self.principal.clone()),
            host: Some(self.host.clone()),
            operation: self.operation,
            permission_type: self.permission_type,
        }
    }

    /// Short human label, e.g. `topic/orders … User:alice read allow`.
    pub fn describe(&self) -> String {
        format!(
            "{}/{} {} {} {} {}",
            self.resource_type.as_str(),
            self.resource_name,
            self.pattern_type.as_str(),
            self.principal,
            self.operation.as_str(),
            self.permission_type.as_str()
        )
    }
}

/// A filter over ACL bindings; unset fields match anything.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AclFilter {
    pub resource_type: AclResourceType,
    pub resource_name: Option<String>,
    pub pattern_type: AclPatternType,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: AclOperation,
    pub permission_type: AclPermissionType,
}

impl AclFilter {
    /// Everything.
    pub fn all() -> Self {
        Self::default()
    }

    pub fn for_resource(resource_type: AclResourceType, name: impl Into<String>) -> Self {
        Self {
            resource_type,
            resource_name: Some(name.into()),
            ..Self::default()
        }
    }

    fn to_wire(&self) -> WireFilter {
        // `AclFilter` is non-exhaustive upstream; build it.
        let mut f = WireFilter::all()
            .resource_type(self.resource_type.to_wire())
            .pattern_type(self.pattern_type.to_wire())
            .operation(self.operation.to_wire())
            .permission_type(self.permission_type.to_wire());
        if let Some(name) = &self.resource_name {
            f = f.resource_name(name.clone());
        }
        if let Some(p) = &self.principal {
            f = f.principal(p.clone());
        }
        if let Some(h) = &self.host {
            f = f.host(h.clone());
        }
        f
    }
}

/// Outcome of creating one binding.
#[derive(Clone, Debug, Serialize)]
pub struct AclCreateOutcome {
    #[serde(flatten)]
    pub binding: AclBinding,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Outcome of deleting with one exact-binding filter.
#[derive(Clone, Debug, Serialize)]
pub struct AclDeleteOutcome {
    #[serde(flatten)]
    pub binding: AclBinding,
    /// Bindings the broker actually removed (0 or 1 for an exact filter).
    pub deleted: Vec<AclBinding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Client {
    /// ACL bindings matching `filter` (any broker).
    pub async fn describe_acls(&self, filter: &AclFilter) -> Result<Vec<AclBinding>> {
        let bindings = self
            .admin
            .describe_acls(filter.to_wire(), DescribeAclsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let mut out: Vec<AclBinding> = bindings.into_iter().map(AclBinding::from_wire).collect();
        out.sort_by(|a, b| {
            (
                a.resource_type.as_str(),
                &a.resource_name,
                a.pattern_type.as_str(),
                &a.principal,
                &a.host,
                a.operation.as_str(),
                a.permission_type.as_str(),
            )
                .cmp(&(
                    b.resource_type.as_str(),
                    &b.resource_name,
                    b.pattern_type.as_str(),
                    &b.principal,
                    &b.host,
                    b.operation.as_str(),
                    b.permission_type.as_str(),
                ))
        });
        Ok(out)
    }

    /// Creates ACL bindings (controller). Creating a binding that already
    /// exists succeeds. Returns one outcome per binding, in order.
    pub async fn create_acls(&self, bindings: &[AclBinding]) -> Result<Vec<AclCreateOutcome>> {
        for b in bindings {
            b.validate()?;
        }
        if bindings.is_empty() {
            return Ok(Vec::new());
        }
        let wire: Vec<WireBinding> = bindings.iter().map(AclBinding::to_wire).collect();
        let results = self
            .admin
            .create_acls(wire, CreateAclsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        Ok(bindings
            .iter()
            .cloned()
            .zip(results)
            .map(|(binding, (_, r))| AclCreateOutcome {
                error: r.err().map(|e| e.to_string()),
                binding,
            })
            .collect())
    }

    /// Deletes the bindings matched by each exact-binding filter
    /// (controller). Returns one outcome per binding, in order.
    pub async fn delete_acls(&self, bindings: &[AclBinding]) -> Result<Vec<AclDeleteOutcome>> {
        for b in bindings {
            b.validate()?;
        }
        if bindings.is_empty() {
            return Ok(Vec::new());
        }
        let filters: Vec<WireFilter> = bindings.iter().map(|b| b.filter().to_wire()).collect();
        let results = self
            .admin
            .delete_acls(filters, DeleteAclsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        Ok(bindings
            .iter()
            .cloned()
            .zip(results)
            .map(|(binding, (_, r))| match r {
                Ok(res) => {
                    let mut error = None;
                    if !res.failed.is_empty() {
                        error = Some(
                            res.failed
                                .iter()
                                .map(|(_, e)| e.to_string())
                                .collect::<Vec<_>>()
                                .join("; "),
                        );
                    }
                    AclDeleteOutcome {
                        deleted: res.deleted.into_iter().map(AclBinding::from_wire).collect(),
                        error,
                        binding,
                    }
                }
                Err(e) => AclDeleteOutcome {
                    deleted: Vec::new(),
                    error: Some(e.to_string()),
                    binding,
                },
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enum_names_round_trip_and_accept_kubernetes_spellings() {
        for (s, v) in [
            ("topic", AclResourceType::Topic),
            ("TOPIC", AclResourceType::Topic),
            ("transactional-id", AclResourceType::TransactionalId),
            ("TransactionalId", AclResourceType::TransactionalId),
        ] {
            assert_eq!(AclResourceType::from_str(s).unwrap(), v, "{s}");
        }
        assert_eq!(AclOperation::from_str("READ").unwrap(), AclOperation::Read);
        assert_eq!(
            AclOperation::from_str("describe-configs").unwrap(),
            AclOperation::DescribeConfigs
        );
        assert_eq!(
            AclPermissionType::from_str("Allow").unwrap(),
            AclPermissionType::Allow
        );
        assert_eq!(
            AclPatternType::from_str("prefixed").unwrap(),
            AclPatternType::Prefixed
        );
        let e = AclOperation::from_str("frobnicate").unwrap_err();
        assert!(e.contains("read"), "{e}");
        // Every serialized name parses back.
        for v in [
            AclResourceType::TransactionalId,
            AclResourceType::DelegationToken,
        ] {
            assert_eq!(AclResourceType::from_str(v.as_str()).unwrap(), v);
        }
        for v in [AclOperation::ClusterAction, AclOperation::TwoPhaseCommit] {
            assert_eq!(AclOperation::from_str(v.as_str()).unwrap(), v);
        }
    }

    #[test]
    fn create_validation_rejects_filter_values() {
        let good = AclBinding {
            resource_type: AclResourceType::Topic,
            resource_name: "orders".into(),
            pattern_type: AclPatternType::Literal,
            principal: "User:alice".into(),
            host: "*".into(),
            operation: AclOperation::Read,
            permission_type: AclPermissionType::Allow,
        };
        assert!(good.validate().is_ok());
        let mut any_op = good.clone();
        any_op.operation = AclOperation::Any;
        assert!(
            any_op
                .validate()
                .unwrap_err()
                .to_string()
                .contains("operation")
        );
        let mut no_name = good;
        no_name.resource_name.clear();
        assert!(no_name.validate().is_err());
    }

    #[test]
    fn wire_mapping_is_lossless_for_known_values() {
        let b = AclBinding {
            resource_type: AclResourceType::Group,
            resource_name: "billing".into(),
            pattern_type: AclPatternType::Prefixed,
            principal: "User:svc".into(),
            host: "10.0.0.1".into(),
            operation: AclOperation::DescribeConfigs,
            permission_type: AclPermissionType::Deny,
        };
        assert_eq!(AclBinding::from_wire(b.to_wire()), b);
        assert_eq!(b.filter().principal.as_deref(), Some("User:svc"));
    }
}
