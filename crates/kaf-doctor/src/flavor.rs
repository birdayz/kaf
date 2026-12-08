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
        apis,
        features,
    }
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
}
