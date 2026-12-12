//! Resources: JSON snapshots of the same data as the read tools (RFC 0004).
//!
//! `kaf://clusters`, `kaf://{cluster}/topics`, `kaf://{cluster}/topics/{topic}`,
//! `kaf://{cluster}/groups/{group}`.

use rmcp::ErrorData;
use rmcp::model::{ReadResourceResult, Resource, ResourceContents, ResourceTemplate};
use serde::Serialize;

use crate::error::{ErrorKind, ToolError};
use crate::scope::Scope;
use crate::tools::{
    self, Ctx, DescribeGroupArgs, DescribeTopicArgs, ListClustersArgs, ListTopicsArgs,
};

const JSON: &str = "application/json";

pub fn list(scope: &Scope) -> Vec<Resource> {
    let mut out = vec![
        Resource::new("kaf://clusters", "clusters")
            .with_title("Clusters")
            .with_description("Clusters this server can access (no credentials)")
            .with_mime_type(JSON),
    ];
    for c in scope.clusters() {
        out.push(
            Resource::new(
                format!("kaf://{}/topics", encode(&c.name)),
                format!("{} topics", c.name),
            )
            .with_title(format!("Topics of {}", c.name))
            .with_description("Topics with partition counts (first 1000)")
            .with_mime_type(JSON),
        );
    }
    out
}

pub fn templates() -> Vec<ResourceTemplate> {
    vec![
        ResourceTemplate::new("kaf://{cluster}/topics/{topic}", "topic")
            .with_title("Topic")
            .with_description("A topic's partitions, configs and consumer groups")
            .with_mime_type(JSON),
        ResourceTemplate::new("kaf://{cluster}/groups/{group}", "group")
            .with_title("Consumer group")
            .with_description("A consumer group's members, offsets and lag")
            .with_mime_type(JSON),
    ]
}

pub async fn read(ctx: &Ctx, uri: &str) -> Result<ReadResourceResult, ErrorData> {
    let not_found = || ErrorData::resource_not_found(format!("no resource {uri}"), None);
    let path = uri.strip_prefix("kaf://").ok_or_else(not_found)?;
    let parts: Vec<String> = path.splitn(3, '/').map(decode).collect();
    let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
    let json = match parts.as_slice() {
        ["clusters"] => to_json(tools::list_clusters(ctx, ListClustersArgs::default()).await),
        [cluster, "topics"] => to_json(
            tools::list_topics(
                ctx,
                ListTopicsArgs {
                    cluster: Some(cluster.to_string()),
                    limit: Some(1000),
                    ..Default::default()
                },
            )
            .await,
        ),
        [cluster, "topics", topic] => to_json(
            tools::describe_topic(
                ctx,
                DescribeTopicArgs {
                    cluster: Some(cluster.to_string()),
                    topic: topic.to_string(),
                    include_default_configs: false,
                    limit: None,
                    cursor: None,
                },
            )
            .await,
        ),
        [cluster, "groups", group] => to_json(
            tools::describe_group(
                ctx,
                DescribeGroupArgs {
                    cluster: Some(cluster.to_string()),
                    group: group.to_string(),
                    topics: None,
                    limit: None,
                    cursor: None,
                },
            )
            .await,
        ),
        _ => return Err(not_found()),
    }?;
    Ok(ReadResourceResult::new(vec![
        ResourceContents::text(json, uri).with_mime_type(JSON),
    ]))
}

fn to_json<T: Serialize>(r: Result<T, ToolError>) -> Result<String, ErrorData> {
    let v = r.map_err(|e| match e.kind {
        ErrorKind::NotFound => ErrorData::resource_not_found(e.text(), None),
        ErrorKind::InvalidArgument => ErrorData::invalid_params(e.text(), None),
        _ => ErrorData::internal_error(e.text(), None),
    })?;
    serde_json::to_string_pretty(&v).map_err(|e| ErrorData::internal_error(e.to_string(), None))
}

/// Percent-encodes `/`, `%` and spaces in a URI segment.
fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '/' => out.push_str("%2F"),
            '%' => out.push_str("%25"),
            ' ' => out.push_str("%20"),
            c => out.push(c),
        }
    }
    out
}

/// Decodes %XX escapes; invalid escapes are kept verbatim.
fn decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && let Some(v) = s
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_round_trip() {
        for s in ["plain", "a/b c%d", "ünï"] {
            assert_eq!(decode(&encode(s)), s);
        }
        assert_eq!(decode("%zz"), "%zz");
    }
}
