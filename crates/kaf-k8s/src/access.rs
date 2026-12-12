//! RBAC checks with SelfSubjectAccessReview, so kaf can name every missing
//! permission up front instead of failing halfway (RFC 0007).

use std::fmt;

use k8s_openapi::api::authorization::v1::{
    ResourceAttributes, SelfSubjectAccessReview, SelfSubjectAccessReviewSpec,
};
use kube::Api;
use kube::api::PostParams;
use serde::Serialize;

use crate::{Error, KubeContext, Result};

/// One permission, like `kubectl auth can-i VERB RESOURCE -n NAMESPACE`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Permission {
    pub verb: String,
    /// API group; empty for the core group.
    pub group: String,
    pub resource: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subresource: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl Permission {
    pub fn new(verb: &str, group: &str, resource: &str, namespace: Option<&str>) -> Self {
        let (resource, subresource) = match resource.split_once('/') {
            Some((r, s)) => (r, Some(s.to_string())),
            None => (resource, None),
        };
        Self {
            verb: verb.into(),
            group: group.into(),
            resource: resource.into(),
            subresource,
            namespace: namespace.map(str::to_string),
            name: None,
        }
    }

    pub fn named(mut self, name: &str) -> Self {
        self.name = Some(name.into());
        self
    }

    /// The `kubectl auth can-i` command that checks this permission.
    pub fn can_i(&self) -> String {
        let mut s = format!("kubectl auth can-i {} {}", self.verb, self.resource_path());
        if let Some(n) = &self.name {
            s = format!(
                "kubectl auth can-i {} {}/{n}",
                self.verb,
                self.qualified_resource()
            );
            if let Some(sub) = &self.subresource {
                s.push_str(&format!(" --subresource={sub}"));
            }
        }
        match &self.namespace {
            Some(ns) => s.push_str(&format!(" -n {ns}")),
            None => s.push_str(" -A"),
        }
        s
    }

    fn qualified_resource(&self) -> String {
        if self.group.is_empty() {
            self.resource.clone()
        } else {
            format!("{}.{}", self.resource, self.group)
        }
    }

    fn resource_path(&self) -> String {
        match &self.subresource {
            Some(s) => format!("{}/{s}", self.qualified_resource()),
            None => self.qualified_resource(),
        }
    }
}

impl fmt::Display for Permission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.verb, self.resource_path())?;
        if let Some(n) = &self.name {
            write!(f, " {n:?}")?;
        }
        match &self.namespace {
            Some(ns) => write!(f, " in namespace {ns}"),
            None => write!(f, " in all namespaces"),
        }
    }
}

/// The result of one access review.
#[derive(Clone, Debug, Serialize)]
pub struct Check {
    pub permission: Permission,
    pub allowed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// What the tunnel needs in `namespace`: map hosts to pods and port-forward.
pub fn tunnel_permissions(namespace: &str) -> Vec<Permission> {
    let ns = Some(namespace);
    vec![
        Permission::new("get", "", "services", ns),
        Permission::new("list", "discovery.k8s.io", "endpointslices", ns),
        Permission::new("get", "", "pods", ns),
        Permission::new("create", "", "pods/portforward", ns),
    ]
}

/// Reviews each permission for the current user.
pub async fn check(ctx: &KubeContext, permissions: &[Permission]) -> Result<Vec<Check>> {
    let api: Api<SelfSubjectAccessReview> = Api::all(ctx.client().clone());
    let mut out = Vec::with_capacity(permissions.len());
    for p in permissions {
        let review = SelfSubjectAccessReview {
            spec: SelfSubjectAccessReviewSpec {
                resource_attributes: Some(ResourceAttributes {
                    verb: Some(p.verb.clone()),
                    group: Some(p.group.clone()),
                    resource: Some(p.resource.clone()),
                    subresource: p.subresource.clone(),
                    namespace: p.namespace.clone(),
                    name: p.name.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ..Default::default()
        };
        let res = api
            .create(&PostParams::default(), &review)
            .await
            .map_err(|e| Error::api("check permissions (SelfSubjectAccessReview)", e))?;
        let status = res.status.unwrap_or_default();
        out.push(Check {
            permission: p.clone(),
            allowed: status.allowed,
            reason: status
                .reason
                .filter(|r| !r.is_empty())
                .or(status.evaluation_error.filter(|r| !r.is_empty())),
        });
    }
    Ok(out)
}

/// Fails with one message naming every missing permission.
pub async fn require(ctx: &KubeContext, permissions: &[Permission]) -> Result<()> {
    let denied: Vec<Check> = check(ctx, permissions)
        .await?
        .into_iter()
        .filter(|c| !c.allowed)
        .collect();
    if denied.is_empty() {
        return Ok(());
    }
    let list: Vec<String> = denied
        .iter()
        .map(|c| format!("  - {}", c.permission))
        .collect();
    Err(Error::Invalid(format!(
        "missing Kubernetes permissions ({}):\n{}\nhint: ask your cluster admin for a Role with these rules; verify with `{}`",
        ctx.describe(),
        list.join("\n"),
        denied[0].permission.can_i()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describes_permissions_like_kubectl() {
        let p = Permission::new("create", "", "pods/portforward", Some("kafka"));
        assert_eq!(p.to_string(), "create pods/portforward in namespace kafka");
        assert_eq!(
            p.can_i(),
            "kubectl auth can-i create pods/portforward -n kafka"
        );
        let p = Permission::new("list", "kafka.strimzi.io", "kafkas", None);
        assert_eq!(
            p.to_string(),
            "list kafkas.kafka.strimzi.io in all namespaces"
        );
        assert_eq!(
            p.can_i(),
            "kubectl auth can-i list kafkas.kafka.strimzi.io -A"
        );
        let p = Permission::new("get", "", "secrets", Some("kafka")).named("my-user");
        assert_eq!(p.to_string(), "get secrets \"my-user\" in namespace kafka");
        assert_eq!(p.can_i(), "kubectl auth can-i get secrets/my-user -n kafka");
    }
}
