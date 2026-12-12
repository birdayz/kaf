//! Removal of leaked test resources.
//!
//! Only names with a known test prefix are considered, and only when their age
//! is known and at least `min_age`: the name ends in `-<nanos>` (or `-<millis>`)
//! from [`crate::unique`], or in the PID of a test process that no longer exists
//! (older suites named topics `mcp-it-<pid>`). Anything else is left alone.

use std::time::Duration;

use krafka::admin::{
    DeleteConsumerGroupsOptions, DeleteTopicsOptions, ListConsumerGroupsOptions, ListTopicsOptions,
};

/// Prefixes used by the integration suites of this repository.
pub const TEST_PREFIXES: &[&str] = &[
    "records-cli-",
    "records-it-",
    "schema-cli-",
    "schema-xc-",
    "schema-it-",
    "groups-it-",
    "topics-it-",
    "k8s-it-",
    "mcp-it-",
    "tui-it-",
    "tui-mut-",
    "tui-sr-",
    "review-",
    "gpui-it-",
    // scripts/check-readme.py: docs-readme-<nanos>-<name>
    "docs-readme-",
];

#[derive(Clone, Debug)]
pub struct SweepOptions {
    /// Only names starting with one of these are touched.
    pub prefixes: Vec<String>,
    /// Names starting with one of these are never touched (they win).
    pub exclude: Vec<String>,
    pub min_age: Duration,
    pub dry_run: bool,
}

impl Default for SweepOptions {
    fn default() -> Self {
        Self {
            prefixes: TEST_PREFIXES.iter().map(|s| s.to_string()).collect(),
            // Other work areas' live data (RFC-independent, see AGENTS.md).
            exclude: ["scale-", "cache-"].iter().map(|s| s.to_string()).collect(),
            min_age: Duration::from_secs(3600),
            dry_run: true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    Topic,
    Group,
}

#[derive(Clone, Debug)]
pub struct Candidate {
    pub kind: Kind,
    pub name: String,
}

#[derive(Debug, Default)]
pub struct Report {
    /// Resources that matched (deleted unless `dry_run`).
    pub matched: Vec<Candidate>,
    pub deleted: usize,
    /// Matching prefix but no usable age: left alone.
    pub unknown_age: usize,
    pub failures: Vec<String>,
}

/// Creation time in nanoseconds since the epoch, from a `unique()` name.
pub(crate) fn created_at(name: &str) -> Option<u128> {
    // The timestamp is usually the last segment, but `schema-xc-<nanos>-avro-value`
    // has a suffix.
    name.rsplit('-').find_map(|seg| {
        if !seg.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let n: u128 = seg.parse().ok()?;
        match seg.len() {
            18..=19 => Some(n),
            13 => Some(n * 1_000_000),
            _ => None,
        }
    })
}

/// A trailing 5 to 8 digit number of a dead process (`name-<pid>`).
fn dead_pid(name: &str) -> bool {
    let last = name.rsplit('-').next().unwrap_or_default();
    if !(5..=8).contains(&last.len()) || !last.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    !std::path::Path::new("/proc").join(last).exists()
        && std::path::Path::new("/proc/self").exists()
}

/// A name that matches the prefixes but whose age cannot be told: no timestamp and no dead PID.
fn unknown_age(name: &str, opts: &SweepOptions) -> bool {
    let matches = opts.prefixes.iter().any(|p| name.starts_with(p.as_str()))
        && !opts.exclude.iter().any(|p| name.starts_with(p.as_str()));
    matches && created_at(name).is_none() && !dead_pid(name)
}

fn is_stale(name: &str, opts: &SweepOptions, now_nanos: u128) -> Option<bool> {
    if !opts.prefixes.iter().any(|p| name.starts_with(p.as_str()))
        || opts.exclude.iter().any(|p| name.starts_with(p.as_str()))
    {
        return None;
    }
    match created_at(name) {
        Some(t) => Some(now_nanos.saturating_sub(t) >= opts.min_age.as_nanos()),
        None => Some(dead_pid(name)).filter(|dead| *dead),
    }
}

/// Deletes (or, with `dry_run`, lists) stale test topics and groups on `brokers`.
pub async fn sweep(brokers: &str, opts: &SweepOptions) -> Result<Report, String> {
    let kafka = krafka::Kafka::builder(brokers)
        .connect()
        .await
        .map_err(|e| format!("cannot connect to {brokers}: {e}"))?;
    let admin = kafka.admin();
    let now = crate::now_nanos();
    let mut report = Report::default();

    let topics = admin
        .list_topics(ListTopicsOptions::default())
        .await
        .map_err(|e| format!("cannot list topics: {e}"))?;
    let mut stale_topics = Vec::new();
    for t in topics {
        if is_stale(&t, opts, now) == Some(true) {
            stale_topics.push(t);
        } else if unknown_age(&t, opts) {
            // Not young names (audit F69): those have a known age.
            report.unknown_age += 1;
        }
    }
    let groups = admin
        .list_consumer_groups(ListConsumerGroupsOptions::default())
        .await
        .map_err(|e| format!("cannot list groups: {e}"))?;
    let mut stale_groups = Vec::new();
    for (_, listing) in groups {
        for g in listing.unwrap_or_default() {
            if is_stale(&g.group_id, opts, now) == Some(true) {
                stale_groups.push(g.group_id);
            }
        }
    }
    stale_groups.sort();
    stale_groups.dedup();

    report
        .matched
        .extend(stale_groups.iter().map(|n| Candidate {
            kind: Kind::Group,
            name: n.clone(),
        }));
    report
        .matched
        .extend(stale_topics.iter().map(|n| Candidate {
            kind: Kind::Topic,
            name: n.clone(),
        }));
    if opts.dry_run {
        return Ok(report);
    }
    for chunk in stale_groups.chunks(50) {
        match admin
            .delete_consumer_groups(chunk.to_vec(), DeleteConsumerGroupsOptions::default())
            .await
        {
            Ok(res) => {
                for (g, r) in res {
                    match r {
                        Ok(()) => report.deleted += 1,
                        Err(e) => report.failures.push(format!("group {g}: {e}")),
                    }
                }
            }
            Err(e) => report.failures.push(format!("groups: {e}")),
        }
    }
    for chunk in stale_topics.chunks(50) {
        match admin
            .delete_topics(chunk.to_vec(), DeleteTopicsOptions::default())
            .await
        {
            Ok(res) => {
                for (t, r) in res {
                    match r {
                        Ok(()) => report.deleted += 1,
                        Err(e) => report.failures.push(format!("topic {t}: {e}")),
                    }
                }
            }
            Err(e) => report.failures.push(format!("topics: {e}")),
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: u128 = 3_600_000_000_000;

    fn opts() -> SweepOptions {
        SweepOptions {
            dry_run: false,
            ..SweepOptions::default()
        }
    }

    #[test]
    fn age_comes_from_the_name() {
        assert_eq!(
            created_at("records-cli-spread-1796767775831622146"),
            Some(1_796_767_775_831_622_146)
        );
        assert_eq!(
            created_at("x-1796767775831"),
            Some(1_796_767_775_831_000_000)
        );
        assert_eq!(
            created_at("schema-xc-1796762934826928313-avro-value"),
            Some(1_796_762_934_826_928_313)
        );
        assert_eq!(created_at("mcp-it-2394758"), None);
        assert_eq!(created_at("orders"), None);
    }

    #[test]
    fn only_old_known_prefixes_are_stale() {
        let now = 1_796_767_775_831_622_146 + 2 * HOUR;
        let o = opts();
        assert_eq!(
            is_stale("records-cli-spread-1796767775831622146", &o, now),
            Some(true)
        );
        // Younger than an hour: kept.
        let young = format!("records-cli-x-{}", now - HOUR / 2);
        assert_eq!(is_stale(&young, &o, now), Some(false));
        // Other agents' data and unknown prefixes: never touched.
        assert_eq!(is_stale("scale-t-1796767775831622146", &o, now), None);
        assert_eq!(is_stale("orders", &o, now), None);
        let mut with_scale = opts();
        with_scale.prefixes.push("scale-".into());
        assert_eq!(
            is_stale("scale-t-1796767775831622146", &with_scale, now),
            None,
            "exclude wins"
        );
    }

    #[test]
    fn young_topics_are_not_of_unknown_age() {
        let now = 1_796_767_775_831_622_146 + 2 * HOUR;
        let o = opts();
        let young = format!("records-cli-x-{}", now - HOUR / 2);
        assert!(!unknown_age(&young, &o), "age is known, just below min_age");
        assert!(unknown_age("records-cli-orders", &o));
        assert!(!unknown_age("orders", &o), "other prefixes are not counted");
        assert!(!unknown_age("scale-t", &o), "excluded");
        assert!(
            !unknown_age("mcp-it-99999999", &o) || !std::path::Path::new("/proc/self").exists()
        );
    }

    #[test]
    fn readme_check_names_are_sweepable() {
        let now = 1_796_767_775_831_622_146 + 2 * HOUR;
        let o = opts();
        let old = "docs-readme-1796767775831622146-orders";
        assert_eq!(is_stale(old, &o, now), Some(true));
        let young = format!("docs-readme-{}-payments-value", now - HOUR / 2);
        assert_eq!(is_stale(&young, &o, now), Some(false));
    }

    #[test]
    fn pid_named_topics_need_a_dead_process() {
        // Our own process is alive (guard), whatever the platform; the name is only
        // checked when the PID has the 5 to 8 digits `dead_pid` looks at.
        let me = std::process::id();
        assert!(!dead_pid(&format!("mcp-it-{me}")));
        if (5..=8).contains(&me.to_string().len()) {
            assert_eq!(is_stale(&format!("mcp-it-{me}"), &opts(), 0), None);
        }
        assert!(!dead_pid("mcp-it-1"));
        assert_eq!(is_stale("mcp-it-orders", &opts(), 0), None);
        if std::path::Path::new("/proc/self").exists() {
            // With procfs a huge PID is dead and its topic is stale.
            assert!(dead_pid("mcp-it-99999999"));
            assert_eq!(is_stale("mcp-it-99999999", &opts(), 0), Some(true));
        } else {
            // Windows, macOS: liveness is unknown, so legacy PID-named topics are never swept.
            assert!(!dead_pid("mcp-it-99999999"));
            assert_eq!(is_stale("mcp-it-99999999", &opts(), 0), None);
        }
    }
}
