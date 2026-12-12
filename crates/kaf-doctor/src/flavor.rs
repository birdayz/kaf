//! Recognizing the broker software from ApiVersions and host names.

use kafka_protocol::messages::{ApiKey, ApiVersionsResponse};

use crate::report::{ApiRange, BrokerApis, FeatureLevel, Flavor};
use crate::target::Provider;

/// Redpanda advertises vendor APIs with keys ≥ 10000 (e.g. 15000); Apache
/// Kafka never does.
const VENDOR_API_KEYS: i16 = 10_000;

pub(crate) fn broker_apis(
    resp: &ApiVersionsResponse,
    version: i16,
    provider: Option<Provider>,
) -> BrokerApis {
    let mut apis: Vec<ApiRange> = resp
        .api_keys
        .iter()
        .map(|a| ApiRange {
            key: a.api_key,
            name: ApiKey::try_from(a.api_key)
                .map(|k| format!("{k:?}"))
                .unwrap_or_else(|()| format!("Unknown({})", a.api_key)),
            min: a.min_version,
            max: a.max_version,
        })
        .collect();
    apis.sort_by_key(|a| a.key);

    let mut features: Vec<FeatureLevel> = resp
        .supported_features
        .iter()
        .map(|f| FeatureLevel {
            name: f.name.to_string(),
            supported_max: f.max_version,
            finalized: resp
                .finalized_features
                .iter()
                .find(|ff| ff.name == f.name)
                .map(|ff| ff.max_version_level),
        })
        .collect();
    for ff in &resp.finalized_features {
        if !features.iter().any(|f| f.name == ff.name.as_str()) {
            features.push(FeatureLevel {
                name: ff.name.to_string(),
                supported_max: ff.max_version_level,
                finalized: Some(ff.max_version_level),
            });
        }
    }
    features.sort_by(|a, b| a.name.cmp(&b.name));

    let metadata_version = features
        .iter()
        .find(|f| f.name == "metadata.version")
        .map(|f| f.supported_max);
    let vendor_apis = apis.iter().any(|a| a.key >= VENDOR_API_KEYS);

    let flavor = match provider {
        Some(Provider::Confluent) => Flavor::ConfluentCloud,
        Some(Provider::Msk) => Flavor::AmazonMsk,
        Some(Provider::EventHubs) => Flavor::AzureEventHubs,
        Some(Provider::Redpanda) => Flavor::Redpanda,
        None if vendor_apis => Flavor::Redpanda,
        None if metadata_version.is_some() => Flavor::ApacheKafka,
        None => Flavor::Kafka,
    };
    let mut evidence = Vec::new();
    match (&flavor, provider) {
        (Flavor::Redpanda, None) => {
            if let Some(k) = apis.iter().find(|a| a.key >= VENDOR_API_KEYS) {
                evidence.push(format!("vendor API key {}", k.key));
            }
        }
        (_, Some(p)) => evidence.push(format!("{} host name", p.name())),
        _ => {}
    }
    let version_hint = match &flavor {
        Flavor::Redpanda | Flavor::AzureEventHubs => None,
        _ => metadata_version
            .and_then(kafka_release)
            .map(str::to_string)
            .or_else(|| api_level_hint(&apis)),
    };
    BrokerApis {
        flavor,
        version_hint,
        kraft: (!vendor_apis && metadata_version.is_some()).then_some(true),
        api_versions_version: version,
        evidence,
        apis,
        features,
    }
}

/// Cluster IDs of Redpanda brokers are `redpanda.<uuid>` (or the configured
/// `cluster_id`, which defaults to that form). Apache Kafka's are random
/// base64 UUIDs, so the prefix is decisive.
const REDPANDA_CLUSTER_PREFIX: &str = "redpanda";

/// What the Redpanda admin API (default port 9644) said about the node it
/// runs on, from `GET /v1/node_config`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AdminNode {
    pub node_id: Option<i32>,
    /// `advertised_kafka_api` as (address, port).
    pub advertised: Vec<(String, u16)>,
}

/// How an answering admin API relates to the broker being diagnosed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Admin {
    /// Nothing (Redpanda) answered on the admin port.
    Absent,
    /// A Redpanda admin API answers but is not this broker's: another
    /// process on the same host (a Kafka next to a Redpanda on a dev machine
    /// or shared VM). Not evidence for the diagnosed broker.
    Unrelated { address: String },
    /// The admin API belongs to this broker.
    Tied { address: String },
}

/// Ties an admin API's answer to the broker we diagnose: its node ID must be
/// one of the Metadata brokers *and* its advertised Kafka address must be
/// that same broker's advertised address. Merely answering proves nothing.
pub(crate) fn tie_admin(node: &AdminNode, brokers: &[crate::report::BrokerAddr]) -> bool {
    brokers.iter().any(|b| {
        node.node_id == Some(b.id)
            && u16::try_from(b.port).is_ok_and(|port| {
                node.advertised
                    .iter()
                    .any(|(host, p)| *p == port && host.eq_ignore_ascii_case(&b.host))
            })
    })
}

/// Refines the flavor with what only an answered Metadata request (cluster
/// ID) or the Redpanda admin API tell. ApiVersions alone is not enough:
/// current Redpanda releases do not necessarily advertise a vendor API key,
/// and then look like any other Kafka-compatible broker.
///
/// The cluster ID is decisive. The admin API is only a tie-breaker, and only
/// when it is [`Admin::Tied`] to this broker; an unrelated one is recorded as
/// non-decisive evidence.
///
/// Returns true when the flavor changed.
pub(crate) fn refine(apis: &mut BrokerApis, cluster_id: Option<&str>, admin: &Admin) -> bool {
    if matches!(apis.flavor, Flavor::Redpanda) {
        return false;
    }
    let by_cluster = cluster_id
        .and_then(|id| id.strip_prefix(REDPANDA_CLUSTER_PREFIX))
        .is_some_and(|rest| rest.starts_with('.') || rest.is_empty());
    let tied = match admin {
        Admin::Tied { address } if matches!(apis.flavor, Flavor::Kafka) => Some(address),
        _ => None,
    };
    if let Admin::Unrelated { address } = admin
        && !by_cluster
    {
        apis.evidence.push(format!(
            "not decisive: a Redpanda admin API answers on {address}, but it is not this broker's"
        ));
    }
    if !by_cluster && tied.is_none() {
        return false;
    }
    if by_cluster && let Some(id) = cluster_id {
        apis.evidence.push(format!("cluster ID {id}"));
    }
    if let Some(address) = tied {
        apis.evidence.push(format!(
            "Redpanda admin API on {address} reports this broker's node ID and advertised address"
        ));
    }
    apis.flavor = Flavor::Redpanda;
    apis.version_hint = None;
    apis.kraft = None;
    true
}

/// Parses an HTTP response to `GET /v1/node_config` from Redpanda's admin
/// API: served by Seastar's `httpd`, with a JSON body describing the node.
pub(crate) fn parse_admin_node(response: &str) -> Option<AdminNode> {
    let (head, body) = response.split_once("\r\n\r\n")?;
    let seastar = head
        .lines()
        .any(|l| l.to_ascii_lowercase().starts_with("server: seastar httpd"));
    if !head.starts_with("HTTP/1.") || !head.contains(" 200") || !seastar {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(body).ok()?;
    let advertised = v
        .get("advertised_kafka_api")?
        .as_array()?
        .iter()
        .filter_map(|a| {
            Some((
                a.get("address")?.as_str()?.to_string(),
                u16::try_from(a.get("port")?.as_u64()?).ok()?,
            ))
        })
        .collect();
    Some(AdminNode {
        node_id: v
            .get("node_id")
            .and_then(serde_json::Value::as_i64)
            .and_then(|n| i32::try_from(n).ok()),
        advertised,
    })
}

/// Apache Kafka release that introduced `metadata.version` level `level`
/// (the highest level a broker supports identifies its release).
fn kafka_release(level: i16) -> Option<&'static str> {
    Some(match level {
        ..=0 => return None,
        1 => "3.0",
        2 => "3.1",
        3 => "3.2",
        4..=7 => "3.3",
        8 => "3.4",
        9..=11 => "3.5",
        12..=14 => "3.6",
        15..=19 => "3.7",
        20 => "3.8",
        21 => "3.9",
        22..=25 => "4.0",
        26..=27 => "4.1",
        _ => "≥ 4.2",
    })
}

/// Without feature levels (ZooKeeper-mode Kafka, other implementations), the
/// API set still bounds the protocol level.
fn api_level_hint(apis: &[ApiRange]) -> Option<String> {
    let has = |k: i16| apis.iter().any(|a| a.key == k);
    let fetch_max = apis.iter().find(|a| a.key == 1).map(|a| a.max)?;
    Some(
        if has(65) {
            "API level ≥ 3.0"
        } else if has(60) {
            "API level 2.8"
        } else if fetch_max >= 12 {
            "API level 2.7"
        } else if fetch_max >= 11 {
            "API level 2.3–2.6"
        } else {
            "API level < 2.3"
        }
        .to_string(),
    )
}

#[cfg(test)]
mod tests {
    use kafka_protocol::messages::api_versions_response::{
        ApiVersion, FinalizedFeatureKey, SupportedFeatureKey,
    };
    use kafka_protocol::protocol::StrBytes;

    use super::*;

    fn resp(keys: &[(i16, i16, i16)], metadata_version: Option<i16>) -> ApiVersionsResponse {
        let mut r = ApiVersionsResponse::default().with_api_keys(
            keys.iter()
                .map(|&(k, min, max)| {
                    ApiVersion::default()
                        .with_api_key(k)
                        .with_min_version(min)
                        .with_max_version(max)
                })
                .collect(),
        );
        if let Some(mv) = metadata_version {
            let name = StrBytes::from_static_str("metadata.version");
            r = r
                .with_supported_features(vec![
                    SupportedFeatureKey::default()
                        .with_name(name.clone())
                        .with_min_version(7)
                        .with_max_version(mv),
                ])
                .with_finalized_features(vec![
                    FinalizedFeatureKey::default()
                        .with_name(name)
                        .with_max_version_level(mv)
                        .with_min_version_level(mv),
                ]);
        }
        r
    }

    #[test]
    fn apache_kafka_4_1() {
        let b = broker_apis(
            &resp(&[(0, 0, 13), (1, 4, 18), (18, 0, 4)], Some(27)),
            3,
            None,
        );
        assert!(matches!(b.flavor, Flavor::ApacheKafka));
        assert_eq!(b.version_hint.as_deref(), Some("4.1"));
        assert_eq!(b.kraft, Some(true));
        assert_eq!(b.apis[1].name, "Fetch");
        assert_eq!(b.features[0].finalized, Some(27));
    }

    #[test]
    fn redpanda_by_vendor_api() {
        let b = broker_apis(
            &resp(&[(18, 0, 4), (0, 0, 7), (15000, 0, 0)], None),
            3,
            None,
        );
        assert!(matches!(b.flavor, Flavor::Redpanda));
        assert_eq!(b.version_hint, None);
        assert_eq!(b.apis[0].key, 0, "sorted");
        assert_eq!(b.apis[2].name, "Unknown(15000)");
    }

    #[test]
    fn managed_services_by_host() {
        let b = broker_apis(&resp(&[(1, 0, 13)], Some(21)), 3, Some(Provider::Msk));
        assert!(matches!(b.flavor, Flavor::AmazonMsk));
        assert_eq!(b.version_hint.as_deref(), Some("3.9"));
    }

    #[test]
    fn zookeeper_kafka_api_level() {
        let b = broker_apis(&resp(&[(1, 0, 12), (60, 0, 0)], None), 3, None);
        assert!(matches!(b.flavor, Flavor::Kafka));
        assert_eq!(b.version_hint.as_deref(), Some("API level 2.8"));
    }

    /// ApiVersions of Redpanda v26.2.7 (recorded from the local compose
    /// broker) minus the vendor key 15000, which not every release advertises.
    fn redpanda_without_vendor_key() -> ApiVersionsResponse {
        let keys: Vec<(i16, i16, i16)> = [
            (0, 0, 7),
            (1, 4, 13),
            (2, 0, 6),
            (3, 0, 12),
            (8, 1, 8),
            (9, 1, 8),
            (10, 0, 4),
            (11, 0, 6),
            (12, 0, 4),
            (13, 0, 4),
            (14, 0, 4),
            (15, 0, 5),
            (16, 0, 4),
            (17, 0, 1),
            (18, 0, 4),
            (19, 0, 7),
            (20, 0, 6),
            (21, 0, 2),
            (22, 0, 3),
            (23, 0, 4),
            (24, 0, 3),
            (25, 0, 1),
            (26, 0, 3),
            (28, 0, 3),
            (29, 0, 2),
            (30, 0, 2),
            (31, 0, 2),
            (32, 0, 4),
            (33, 0, 2),
            (35, 0, 2),
            (36, 0, 2),
            (37, 0, 3),
            (42, 0, 2),
            (44, 0, 1),
            (45, 0, 0),
            (46, 0, 0),
            (47, 0, 0),
            (48, 0, 1),
            (49, 0, 1),
            (50, 0, 0),
            (51, 0, 0),
            (60, 0, 0),
            (61, 0, 0),
            (65, 0, 0),
            (66, 0, 0),
        ]
        .into();
        assert_eq!(keys.len(), 45);
        resp(&keys, None)
    }

    #[test]
    fn redpanda_without_vendor_key_is_found_by_cluster_id() {
        let mut b = broker_apis(&redpanda_without_vendor_key(), 3, None);
        // ApiVersions alone cannot tell: no vendor key, no feature levels.
        assert!(matches!(b.flavor, Flavor::Kafka), "{:?}", b.flavor);
        assert!(
            !refine(&mut b, Some("5L6g3nShT-eMCtK--X86sw"), &Admin::Absent),
            "Kafka-style ID"
        );
        assert!(matches!(b.flavor, Flavor::Kafka));
        assert!(refine(
            &mut b,
            Some("redpanda.9a9863d7-5f13-43b9-9a21-75cc853533f9"),
            &Admin::Absent
        ));
        assert!(matches!(b.flavor, Flavor::Redpanda));
        assert_eq!((b.version_hint, b.kraft), (None, None));
        assert_eq!(
            b.evidence,
            ["cluster ID redpanda.9a9863d7-5f13-43b9-9a21-75cc853533f9"]
        );
    }

    #[test]
    fn custom_redpanda_cluster_id_prefix_only_matches_exactly() {
        let mut b = broker_apis(&redpanda_without_vendor_key(), 3, None);
        assert!(!refine(&mut b, Some("redpandafoo"), &Admin::Absent));
        assert!(!refine(&mut b, None, &Admin::Absent));
        assert!(refine(&mut b, Some("redpanda"), &Admin::Absent));
    }

    fn broker(id: i32, host: &str, port: i32) -> crate::report::BrokerAddr {
        crate::report::BrokerAddr {
            id,
            host: host.into(),
            port,
            rack: None,
        }
    }

    const NODE_CONFIG: &str = "HTTP/1.1 200 OK\r\nContent-Length: 300\r\nContent-Type: application/json\r\nServer: Seastar httpd\r\n\r\n{\"advertised_kafka_api\":[{\"name\":\"PLAINTEXT\",\"address\":\"localhost\",\"port\":29292}],\"node_id_overrides\":[],\"kafka_api\":[{\"name\":\"PLAINTEXT\",\"address\":\"0.0.0.0\",\"port\":29292}],\"node_id\":0,\"kafka_api_tls\":[]}";

    #[test]
    fn parses_the_node_config_of_the_admin_api() {
        let n = parse_admin_node(NODE_CONFIG).unwrap();
        assert_eq!(n.node_id, Some(0));
        assert_eq!(n.advertised, [("localhost".to_string(), 29292)]);
        assert!(parse_admin_node(&NODE_CONFIG.replace("Seastar httpd", "nginx")).is_none());
        assert!(parse_admin_node(&NODE_CONFIG.replace("200 OK", "404 Not Found")).is_none());
        assert!(
            parse_admin_node("HTTP/1.1 200 OK\r\nServer: Seastar httpd\r\n\r\nnot json").is_none()
        );
        assert!(parse_admin_node("garbage").is_none());
    }

    #[test]
    fn admin_answer_is_tied_only_to_the_matching_broker() {
        let n = parse_admin_node(NODE_CONFIG).unwrap();
        assert!(tie_admin(&n, &[broker(0, "localhost", 29292)]));
        assert!(tie_admin(
            &n,
            &[broker(3, "x", 1), broker(0, "LOCALHOST", 29292)]
        ));
        // A Kafka on the same host: other port, or other node ID, or other host.
        assert!(!tie_admin(&n, &[broker(1, "localhost", 9092)]));
        assert!(!tie_admin(&n, &[broker(0, "localhost", 9092)]));
        assert!(!tie_admin(&n, &[broker(1, "localhost", 29292)]));
        assert!(!tie_admin(&n, &[broker(0, "kafka-0.example.com", 29292)]));
        assert!(!tie_admin(&n, &[]));
    }

    #[test]
    fn tied_admin_api_identifies_unlabelled_brokers_only() {
        let tied = Admin::Tied {
            address: "localhost:9644".into(),
        };
        let mut b = broker_apis(&redpanda_without_vendor_key(), 3, None);
        assert!(refine(&mut b, Some("custom-id"), &tied));
        assert!(matches!(b.flavor, Flavor::Redpanda));
        assert!(
            b.evidence[0].contains("node ID and advertised address"),
            "{:?}",
            b.evidence
        );
        // A real Kafka (feature levels) is never relabelled.
        let mut k = broker_apis(&resp(&[(1, 4, 18)], Some(27)), 3, None);
        assert!(!refine(&mut k, Some("abc"), &tied));
        assert!(matches!(k.flavor, Flavor::ApacheKafka));
    }

    #[test]
    fn unrelated_admin_api_is_only_non_decisive_evidence() {
        let other = Admin::Unrelated {
            address: "127.0.0.1:9644".into(),
        };
        let mut b = broker_apis(&redpanda_without_vendor_key(), 3, None);
        assert!(!refine(&mut b, Some("5L6g3nShT-eMCtK--X86sw"), &other));
        assert!(matches!(b.flavor, Flavor::Kafka));
        assert_eq!(b.evidence.len(), 1);
        assert!(
            b.evidence[0].starts_with("not decisive"),
            "{:?}",
            b.evidence
        );
        // The cluster ID still decides, without the admin remark.
        let mut r = broker_apis(&redpanda_without_vendor_key(), 3, None);
        assert!(refine(&mut r, Some("redpanda.x"), &other));
        assert_eq!(r.evidence, ["cluster ID redpanda.x"]);
    }

    #[test]
    fn already_identified_brokers_are_left_alone() {
        let mut b = broker_apis(&resp(&[(15000, 0, 0)], None), 3, None);
        assert_eq!(b.evidence, ["vendor API key 15000"]);
        assert!(!refine(
            &mut b,
            Some("redpanda.x"),
            &Admin::Tied {
                address: "h:9644".into()
            }
        ));
        assert_eq!(b.evidence.len(), 1);
    }
}
