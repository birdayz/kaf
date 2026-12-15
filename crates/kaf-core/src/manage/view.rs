//! What the cluster lists of the front ends show (RFC 0011 "TUI and desktop"):
//! providers and suggestions as the manager reported them, each provider's
//! last discovery, and the rows grouped like `kaf clusters ls`.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use super::{Event, Failure, Found, ProviderRow};
use crate::provider::Discovered;
use crate::provider::suggest::Suggestion;

/// Discovery results are reused for this long when a list opens again.
pub const DISCOVERY_TTL: Duration = Duration::from_secs(300);

/// One provider's discovery. A new run keeps the last result on screen
/// until its answer is in (refresh in place, RFC 0003).
#[derive(Clone, Debug)]
pub struct Disc {
    pub since: Instant,
    pub running: bool,
    pub result: Option<Result<Found, Failure>>,
}

impl Disc {
    /// Running for at least `delay`, long enough to show a spinner.
    pub fn slow(&self, now: Instant, delay: Duration) -> bool {
        self.running && now.duration_since(self.since) >= delay
    }
}

/// A row of a cluster list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Item {
    /// The heading of the suggested providers.
    Suggested,
    Suggestion(usize),
    /// A provider's heading; `None` heads the hand-written entries.
    Group(Option<String>),
    /// What went wrong discovering a provider, and what to do.
    Note(String),
    /// A configured cluster, by its index in the front end's list.
    Cluster(usize),
    /// A cluster the provider found that is not in the config.
    Found(String, usize),
}

/// An entry's `source:`, as far as the list needs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Source<'a> {
    pub provider: &'a str,
    pub id: &'a str,
    pub kind: &'a str,
}

impl Source<'_> {
    /// True if the entry was imported from `d` of `provider`.
    pub fn imported_from(&self, provider: &str, d: &Discovered) -> bool {
        self.provider == provider
            && self.id == d.id
            && (self.kind.is_empty() || self.kind == d.kind)
    }
}

/// The providers, suggestions and discoveries the manager reported.
#[derive(Debug, Default)]
pub struct Providers {
    pub rows: Vec<ProviderRow>,
    pub suggestions: Vec<Suggestion>,
    /// Local files that could not be read for suggestions.
    pub warnings: Vec<String>,
    pub discovery: HashMap<String, Disc>,
    /// When the last discovery of every provider started.
    pub discovered_at: Option<Instant>,
}

impl Providers {
    pub fn found(&self, provider: &str) -> Option<&Found> {
        self.discovery.get(provider)?.result.as_ref()?.as_ref().ok()
    }

    /// Some discovery runs for at least `delay`.
    pub fn discovering(&self, now: Instant, delay: Duration) -> bool {
        self.discovery.values().any(|d| d.slow(now, delay))
    }

    /// No discovery of every provider started within [`DISCOVERY_TTL`].
    pub fn stale(&self, now: Instant) -> bool {
        self.discovered_at
            .is_none_or(|t| now.duration_since(t) >= DISCOVERY_TTL)
    }

    /// Takes the provider, suggestion and discovery events; gives back the
    /// others.
    pub fn apply(&mut self, e: Event, now: Instant) -> Option<Event> {
        match e {
            Event::Providers(rows) => {
                let names: HashSet<&str> = rows.iter().map(|r| r.name.as_str()).collect();
                self.discovery.retain(|p, _| names.contains(p.as_str()));
                self.rows = rows;
            }
            Event::Suggestions(s, warnings) => {
                self.suggestions = s;
                self.warnings = warnings;
            }
            Event::Discovering(p) => {
                let d = self.discovery.entry(p).or_insert(Disc {
                    since: now,
                    running: true,
                    result: None,
                });
                d.since = now;
                d.running = true;
            }
            Event::Discovered(p, result) => {
                let d = self.discovery.entry(p).or_insert(Disc {
                    since: now,
                    running: false,
                    result: None,
                });
                d.running = false;
                d.result = Some(result);
            }
            other => return Some(other),
        }
        None
    }

    /// The rows of a cluster list for the entries with `sources` (in config
    /// order): suggestions first, then configured providers in config order,
    /// other sources (implicit kube contexts) as they appear and the
    /// hand-written entries, like `kaf clusters ls`. Each provider shows its
    /// entries, a note when its discovery failed or warned, and what it found
    /// that is not imported. Without providers or sources: the entries only.
    pub fn items(&self, sources: &[Option<Source<'_>>]) -> Vec<Item> {
        let mut items = Vec::new();
        let grouped = !self.rows.is_empty()
            || !self.suggestions.is_empty()
            || sources.iter().any(Option::is_some);
        if !grouped {
            items.extend((0..sources.len()).map(Item::Cluster));
            return items;
        }
        if !self.suggestions.is_empty() {
            items.push(Item::Suggested);
            items.extend((0..self.suggestions.len()).map(Item::Suggestion));
        }
        let mut groups: Vec<String> = self
            .rows
            .iter()
            .filter(|r| !r.implicit)
            .map(|r| r.name.clone())
            .collect();
        for s in sources.iter().flatten() {
            if !groups.iter().any(|g| g == s.provider) {
                groups.push(s.provider.to_string());
            }
        }
        for r in self.rows.iter().filter(|r| r.implicit) {
            if !groups.contains(&r.name) {
                groups.push(r.name.clone());
            }
        }
        for g in groups {
            items.push(Item::Group(Some(g.clone())));
            let failed = matches!(
                self.discovery.get(&g).and_then(|d| d.result.as_ref()),
                Some(Err(_))
            );
            if failed || self.found(&g).is_some_and(|f| !f.warnings.is_empty()) {
                items.push(Item::Note(g.clone()));
            }
            for (i, s) in sources.iter().enumerate() {
                if s.is_some_and(|s| s.provider == g) {
                    items.push(Item::Cluster(i));
                }
            }
            if let Some(f) = self.found(&g) {
                for (i, d) in f.clusters.iter().enumerate() {
                    if !sources.iter().flatten().any(|s| s.imported_from(&g, d)) {
                        items.push(Item::Found(g.clone(), i));
                    }
                }
            }
        }
        let manual: Vec<usize> = (0..sources.len())
            .filter(|&i| sources[i].is_none())
            .collect();
        if !manual.is_empty() {
            items.push(Item::Group(None));
            items.extend(manual.into_iter().map(Item::Cluster));
        }
        items
    }

    /// A stable key of `it` (for marks and the selection across rebuilds);
    /// `names` are the entry names `Item::Cluster` indexes.
    pub fn key(&self, it: &Item, names: &[&str]) -> String {
        match it {
            Item::Suggested => "s".into(),
            Item::Suggestion(i) => self
                .suggestions
                .get(*i)
                .map_or_else(String::new, suggestion_key),
            Item::Group(Some(p)) => format!("g:{p}"),
            Item::Group(None) => "g:".into(),
            Item::Note(p) => format!("n:{p}"),
            Item::Cluster(i) => names.get(*i).map_or_else(String::new, |n| format!("c:{n}")),
            Item::Found(p, i) => self
                .found(p)
                .and_then(|f| f.clusters.get(*i))
                .map_or_else(String::new, |d| found_key(p, d)),
        }
    }
}

pub fn suggestion_key(s: &Suggestion) -> String {
    format!("s:{}:{}", s.type_id, s.name)
}

pub fn found_key(provider: &str, d: &Discovered) -> String {
    found_key_of(provider, &d.kind, &d.id)
}

/// [`found_key`] of the cluster with `kind` and `id` (`source.kind`, `source.id`).
pub fn found_key_of(provider: &str, kind: &str, id: &str) -> String {
    format!("f:{provider}:{kind}:{id}")
}

/// A provider type for people: "Kubernetes".
pub fn type_label(type_id: &str) -> &str {
    use crate::provider::suggest::{MSK, REDPANDA_CLOUD};
    match type_id {
        crate::provider::k8s::TYPE_ID => "Kubernetes",
        REDPANDA_CLOUD => "Redpanda Cloud",
        MSK => "Amazon MSK",
        other => other,
    }
}

/// A discovery error in a few words: what kind of problem, else its first
/// clause (for a heading; front ends truncate it).
pub fn short_error(message: &str) -> &str {
    match super::Problem::of(message) {
        Some(p) => p.label(),
        None => message.split(['\n', ';']).next().unwrap_or(message).trim(),
    }
}

/// Where a suggestion was found, for people: "rpk login".
pub fn origin_label(origin: &str) -> &str {
    match origin {
        "rpk" => "rpk login",
        "aws" => "AWS config",
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_errors_name_the_problem_or_its_first_clause() {
        assert_eq!(
            short_error("provider \"p\": token expired"),
            "login expired"
        );
        assert_eq!(short_error("no answer within 20s"), "timed out");
        assert_eq!(short_error(" bad thing ; details"), "bad thing");
        assert_eq!(short_error("first line\nsecond"), "first line");
    }
}
