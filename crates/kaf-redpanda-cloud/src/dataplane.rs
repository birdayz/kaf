//! A cluster's Data Plane API (`dataplane_api.url`, `redpanda.api.dataplane.v1`): SCRAM
//! users and ACLs, with the org's Cloud token as the bearer token.

use std::fmt;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::api::{CallError, DEFAULT_MAX_PAGES, DEFAULT_PAGE_SIZE, authed, paginate, to_error};
use crate::{CloudTokens, Error, Secret};

const CREATE_USER: &str = "redpanda.api.dataplane.v1.UserService/CreateUser";
const LIST_USERS: &str = "redpanda.api.dataplane.v1.UserService/ListUsers";
const DELETE_USER: &str = "redpanda.api.dataplane.v1.UserService/DeleteUser";
const CREATE_ACL: &str = "redpanda.api.dataplane.v1.ACLService/CreateACL";
const DELETE_ACLS: &str = "redpanda.api.dataplane.v1.ACLService/DeleteACLs";

const MANAGE_HINT: &str = "the login needs a role that can manage users and ACLs on this cluster";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScramMechanism {
    #[serde(rename = "SASL_MECHANISM_SCRAM_SHA_256")]
    Sha256,
    #[serde(rename = "SASL_MECHANISM_SCRAM_SHA_512")]
    Sha512,
}

impl ScramMechanism {
    /// The Kafka SASL mechanism name.
    pub fn kafka_name(self) -> &'static str {
        match self {
            ScramMechanism::Sha256 => "SCRAM-SHA-256",
            ScramMechanism::Sha512 => "SCRAM-SHA-512",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct User {
    pub name: String,
    pub mechanism: Option<ScramMechanism>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ResourceType {
    #[serde(rename = "RESOURCE_TYPE_TOPIC")]
    Topic,
    #[serde(rename = "RESOURCE_TYPE_GROUP")]
    Group,
    /// Kafka names the cluster resource `kafka-cluster`.
    #[serde(rename = "RESOURCE_TYPE_CLUSTER")]
    Cluster,
    #[serde(rename = "RESOURCE_TYPE_TRANSACTIONAL_ID")]
    TransactionalId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum PatternType {
    #[serde(rename = "RESOURCE_PATTERN_TYPE_LITERAL")]
    Literal,
    #[serde(rename = "RESOURCE_PATTERN_TYPE_PREFIXED")]
    Prefixed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Operation {
    #[serde(rename = "OPERATION_ALL")]
    All,
    #[serde(rename = "OPERATION_READ")]
    Read,
    #[serde(rename = "OPERATION_WRITE")]
    Write,
    #[serde(rename = "OPERATION_CREATE")]
    Create,
    #[serde(rename = "OPERATION_DELETE")]
    Delete,
    #[serde(rename = "OPERATION_ALTER")]
    Alter,
    #[serde(rename = "OPERATION_DESCRIBE")]
    Describe,
    #[serde(rename = "OPERATION_CLUSTER_ACTION")]
    ClusterAction,
    #[serde(rename = "OPERATION_DESCRIBE_CONFIGS")]
    DescribeConfigs,
    #[serde(rename = "OPERATION_ALTER_CONFIGS")]
    AlterConfigs,
    #[serde(rename = "OPERATION_IDEMPOTENT_WRITE")]
    IdempotentWrite,
}

/// An ALLOW ACL for `User:<user>` from any host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Acl {
    pub resource_type: ResourceType,
    pub resource_name: String,
    pub pattern: PatternType,
    pub operation: Operation,
    pub user: String,
}

impl Acl {
    pub fn principal(&self) -> String {
        format!("User:{}", self.user)
    }

    fn wire(&self) -> AclWire<'_> {
        AclWire {
            resource_type: self.resource_type,
            resource_name: &self.resource_name,
            resource_pattern_type: self.pattern,
            principal: self.principal(),
            host: "*",
            operation: self.operation,
            permission_type: "PERMISSION_TYPE_ALLOW",
        }
    }
}

impl fmt::Display for Acl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?} {:?} {}={} for {}",
            self.operation,
            self.pattern,
            match self.resource_type {
                ResourceType::Topic => "topic",
                ResourceType::Group => "group",
                ResourceType::Cluster => "cluster",
                ResourceType::TransactionalId => "transactional-id",
            },
            self.resource_name,
            self.principal()
        )
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AclWire<'a> {
    resource_type: ResourceType,
    resource_name: &'a str,
    resource_pattern_type: PatternType,
    principal: String,
    host: &'static str,
    operation: Operation,
    permission_type: &'static str,
}

#[derive(Serialize)]
struct DeleteAclsRequest<'a> {
    filter: AclWire<'a>,
}

#[derive(Serialize)]
struct CreateUserRequest<'a> {
    user: NewUser<'a>,
}

#[derive(Serialize)]
struct NewUser<'a> {
    name: &'a str,
    password: &'a str,
    mechanism: ScramMechanism,
}

#[derive(Serialize)]
struct NameRequest<'a> {
    name: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListUsersRequest<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    filter: Option<NameRequest<'a>>,
    page_size: i32,
    #[serde(skip_serializing_if = "str::is_empty")]
    page_token: &'a str,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct WireUser {
    name: String,
    #[serde(deserialize_with = "known_mechanism")]
    mechanism: Option<ScramMechanism>,
}

fn known_mechanism<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<ScramMechanism>, D::Error> {
    let s = Option::<String>::deserialize(d)?;
    Ok(s.and_then(|s| serde_json::from_value(serde_json::Value::String(s)).ok()))
}

impl From<WireUser> for User {
    fn from(u: WireUser) -> User {
        User {
            name: u.name,
            mechanism: u.mechanism,
        }
    }
}

/// The password as it appears inside a JSON string, for scrubbing an echoed body.
fn json_escaped(s: &str) -> String {
    let quoted = serde_json::to_string(s).unwrap_or_default();
    quoted
        .strip_prefix('"')
        .and_then(|q| q.strip_suffix('"'))
        .unwrap_or_default()
        .to_string()
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct ListUsersResponse {
    users: Vec<WireUser>,
    #[serde(alias = "next_page_token")]
    next_page_token: String,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct CreateUserResponse {
    user: Option<WireUser>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct Ignored {}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RpcStatus {
    code: i64,
    message: String,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct MatchingAcl {
    error: Option<RpcStatus>,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct DeleteAclsResponse {
    #[serde(alias = "matching_acls")]
    matching_acls: Vec<MatchingAcl>,
}

/// Users and ACLs of one dedicated or BYOC cluster.
#[derive(Debug, Clone)]
pub struct DataPlane {
    url: String,
    tokens: CloudTokens,
}

impl DataPlane {
    pub fn new(url: impl Into<String>, tokens: CloudTokens) -> DataPlane {
        DataPlane {
            url: url.into(),
            tokens,
        }
    }

    async fn raw<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        method: &str,
        req: &Req,
        secrets: &[&str],
    ) -> Result<Result<Resp, CallError>, Error> {
        authed(&self.tokens, &self.url, method, req, secrets).await
    }

    fn map(&self, e: CallError, what: &str) -> Error {
        match e {
            CallError::Transport(detail) => Error::DataPlaneUnreachable {
                url: self.url.clone(),
                detail,
            },
            e => to_error(e, what, &self.tokens.login_hint(), MANAGE_HINT),
        }
    }

    /// Creates a SCRAM user with a password the caller generated. An existing user
    /// is never touched: that is [`Error::UserExists`].
    pub async fn create_user(
        &self,
        name: &str,
        password: &Secret,
        mechanism: ScramMechanism,
    ) -> Result<User, Error> {
        let req = CreateUserRequest {
            user: NewUser {
                name,
                password: password.expose(),
                mechanism,
            },
        };
        let what = format!("creating user {name}");
        match self
            .raw::<_, CreateUserResponse>(
                CREATE_USER,
                &req,
                &[password.expose(), json_escaped(password.expose()).as_str()],
            )
            .await?
        {
            Ok(r) => Ok(r.user.map(User::from).unwrap_or(User {
                name: name.to_string(),
                mechanism: Some(mechanism),
            })),
            Err(CallError::Status { status, code, .. })
                if (code.is_empty() && status == 409)
                    || code.eq_ignore_ascii_case("already_exists") =>
            {
                Err(Error::UserExists { name: name.into() })
            }
            Err(e) => Err(self.map(e, &what)),
        }
    }

    pub async fn list_users(&self) -> Result<Vec<User>, Error> {
        self.users(None).await
    }

    /// The user named `name`, if it exists.
    pub async fn user(&self, name: &str) -> Result<Option<User>, Error> {
        Ok(self
            .users(Some(name))
            .await?
            .into_iter()
            .find(|u| u.name == name))
    }

    async fn users(&self, name: Option<&str>) -> Result<Vec<User>, Error> {
        let what = "ListUsers";
        paginate(what, DEFAULT_MAX_PAGES, |page_token| async move {
            let req = ListUsersRequest {
                filter: name.map(|name| NameRequest { name }),
                page_size: DEFAULT_PAGE_SIZE,
                page_token: &page_token,
            };
            let r: ListUsersResponse = self
                .raw(LIST_USERS, &req, &[])
                .await?
                .map_err(|e| self.map(e, what))?;
            Ok((
                r.users.into_iter().map(User::from).collect(),
                r.next_page_token,
            ))
        })
        .await
    }

    pub async fn delete_user(&self, name: &str) -> Result<(), Error> {
        let _: Ignored = self
            .raw(DELETE_USER, &NameRequest { name }, &[])
            .await?
            .map_err(|e| self.map(e, &format!("user {name}")))?;
        Ok(())
    }

    pub async fn create_acl(&self, acl: &Acl) -> Result<(), Error> {
        let _: Ignored = self
            .raw(CREATE_ACL, &acl.wire(), &[])
            .await?
            .map_err(|e| self.map(e, &format!("creating ACL {acl}")))?;
        Ok(())
    }

    /// Deletes exactly this ACL; returns how many matched (0 if it did not exist).
    pub async fn delete_acl(&self, acl: &Acl) -> Result<usize, Error> {
        let req = DeleteAclsRequest { filter: acl.wire() };
        let r: DeleteAclsResponse = self
            .raw(DELETE_ACLS, &req, &[])
            .await?
            .map_err(|e| self.map(e, &format!("deleting ACL {acl}")))?;
        if let Some(err) = r
            .matching_acls
            .iter()
            .filter_map(|m| m.error.as_ref())
            .find(|e| e.code != 0 || !e.message.is_empty())
        {
            return Err(Error::AclDeleteFailed {
                acl: acl.to_string(),
                message: if err.message.is_empty() {
                    format!("code {}", err.code)
                } else {
                    err.message.clone()
                },
            });
        }
        Ok(r.matching_acls.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acls_use_proto_enum_names_and_a_user_principal() {
        let acl = Acl {
            resource_type: ResourceType::TransactionalId,
            resource_name: "kaf-".into(),
            pattern: PatternType::Prefixed,
            operation: Operation::Write,
            user: "kaf-alice".into(),
        };
        assert_eq!(
            serde_json::to_value(acl.wire()).unwrap(),
            serde_json::json!({
                "resourceType": "RESOURCE_TYPE_TRANSACTIONAL_ID",
                "resourceName": "kaf-",
                "resourcePatternType": "RESOURCE_PATTERN_TYPE_PREFIXED",
                "principal": "User:kaf-alice",
                "host": "*",
                "operation": "OPERATION_WRITE",
                "permissionType": "PERMISSION_TYPE_ALLOW",
            })
        );
        assert_eq!(
            acl.to_string(),
            "Write Prefixed transactional-id=kaf- for User:kaf-alice"
        );
    }

    #[test]
    fn users_decode_known_and_unknown_mechanisms() {
        let r: ListUsersResponse = serde_json::from_str(
            r#"{"users":[{"name":"a","mechanism":"SASL_MECHANISM_SCRAM_SHA_512"},{"name":"b"},{"name":"c","mechanism":"SASL_MECHANISM_NEW"}]}"#,
        )
        .unwrap();
        let users: Vec<User> = r.users.into_iter().map(User::from).collect();
        assert_eq!(users[0].mechanism, Some(ScramMechanism::Sha512));
        assert_eq!((users[1].mechanism, users[2].mechanism), (None, None));
        assert_eq!(ScramMechanism::Sha256.kafka_name(), "SCRAM-SHA-256");
    }
}
