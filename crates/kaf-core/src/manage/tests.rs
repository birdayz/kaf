use std::sync::OnceLock;

use crate::provider::DeviceCode;

use crate::config::{ClusterSource, Sasl};
use crate::provider::{
    Delegated, Discovery, Entry, LoginFlow, Provider, ProviderType, Refresh, Status, Summary,
    TokenSource,
};
use tokio::sync::Semaphore;
use tokio::sync::mpsc::UnboundedReceiver;

use super::*;

const WORDS: Words = Words {
    app: "kaf ui",
    refresh: "press r",
    login: "P, then L",
    edit_provider: "P, then e",
    providers: "P",
    remove_cluster: "d removes it",
};

/// Discovery of providers with `gate: NAME` waits for a permit of gate NAME.
fn gate(name: &str) -> Arc<Semaphore> {
    static GATES: OnceLock<Mutex<HashMap<String, Arc<Semaphore>>>> = OnceLock::new();
    let mut gates = GATES.get_or_init(Default::default).lock().unwrap();
    gates
        .entry(name.to_string())
        .or_insert_with(|| Arc::new(Semaphore::new(0)))
        .clone()
}

/// A browser login: pending once, then done.
struct Browser {
    cfg: ProviderConfig,
    polled: bool,
}

impl LoginFlow for Browser {
    fn start(&mut self) -> BoxFuture<'_, provider::Result<LoginStep>> {
        Box::pin(async {
            Ok(LoginStep::Pending(DeviceCode {
                verification_url: "https://login.example/device".into(),
                user_code: "ABCD-EFGH".into(),
                poll_interval: Duration::ZERO,
            }))
        })
    }
    fn poll(&mut self) -> BoxFuture<'_, provider::Result<LoginStep>> {
        Box::pin(async {
            self.polled = true;
            let mut cfg = self.cfg.clone();
            cfg.settings.insert("logged-in".into(), true.into());
            Ok(LoginStep::Done(cfg))
        })
    }
}

/// A provider type standing in for any platform: `clusters:` lists what it
/// finds, `fail:` makes discovery fail, `gate: true` makes it slow.
struct Fake;

struct FakeProvider {
    name: String,
    settings: Mapping,
}

impl ProviderType for Fake {
    fn id(&self) -> &'static str {
        "fake"
    }
    fn caps(&self) -> Caps {
        Caps::DISCOVER | Caps::REFRESH | Caps::LOGIN
    }
    fn open(&self, cfg: &ProviderConfig) -> provider::Result<Box<dyn Provider>> {
        Ok(Box::new(FakeProvider {
            name: cfg.name.clone(),
            settings: cfg.settings.clone(),
        }))
    }
    fn setup(&self, how: SetupInput) -> provider::Result<Box<dyn LoginFlow>> {
        let cfg = ProviderConfig {
            name: how.name.unwrap_or_else(|| "fake".into()),
            type_id: "fake".into(),
            settings: how.settings,
        };
        if cfg.settings.get("browser").is_some() {
            return Ok(Box::new(Browser { cfg, polled: false }));
        }
        Ok(Box::new(Delegated(cfg)))
    }
}

impl FakeProvider {
    fn discovered(&self, id: &str) -> Discovered {
        Discovered {
            provider: self.name.clone(),
            id: id.into(),
            path: id.into(),
            kind: "fake".into(),
            state: "ready".into(),
            network: "public".into(),
            auth: "scram".into(),
            bootstrap: format!("{id}.example:9092"),
            name: format!("{}/{id}", self.name),
            detail: Arc::new(()),
        }
    }
}

impl Provider for FakeProvider {
    fn name(&self) -> &str {
        &self.name
    }
    fn type_id(&self) -> &'static str {
        "fake"
    }
    fn summary(&self) -> Summary {
        Summary {
            identity: format!("fake {}", self.name),
            login: Some(Login::LoggedIn),
            expires_at: None,
        }
    }
    fn status(&self) -> BoxFuture<'_, provider::Result<Status>> {
        unimplemented!()
    }
    fn discover(&self) -> BoxFuture<'_, provider::Result<Discovery>> {
        Box::pin(async move {
            if let Some(g) = self.settings.get("gate").and_then(Value::as_str) {
                gate(g).acquire().await.expect("gate").forget();
            }
            if let Some(f) = self.settings.get("fail").and_then(Value::as_str) {
                return Err(ProviderError::Backend {
                    provider: self.name.clone(),
                    message: f.to_string(),
                });
            }
            let ids: Vec<String> = self
                .settings
                .get("clusters")
                .and_then(|v| serde_yaml_ng::from_value(v.clone()).ok())
                .unwrap_or_default();
            Ok(Discovery {
                clusters: ids.iter().map(|id| self.discovered(id)).collect(),
                warnings: Vec::new(),
            })
        })
    }
    fn entry(&self, d: &Discovered, choice: &EntryChoice) -> provider::Result<Entry> {
        if d.id.starts_with("bad") {
            return Err(ProviderError::Entry(format!("{} is broken", d.id)));
        }
        let mut cluster = Cluster {
            name: d.name.clone(),
            brokers: vec![d.bootstrap.clone()],
            source: Some(ClusterSource {
                provider: self.name.clone(),
                id: d.id.clone(),
                kind: d.kind.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        if d.id.starts_with("needs") {
            match &choice.credentials {
                EntryCredentials::Password { username, password } => {
                    cluster.security_protocol = "SASL_PLAINTEXT".into();
                    cluster.sasl = Some(Sasl {
                        mechanism: "SCRAM-SHA-256".into(),
                        username: username.clone(),
                        password: password.clone(),
                        ..Default::default()
                    });
                }
                _ => {
                    return Err(ProviderError::Credentials {
                        message: "no user".into(),
                        missing: Missing::Password {
                            mechanism: "SCRAM-SHA-256".into(),
                        },
                    });
                }
            }
        }
        Ok(Entry {
            cluster,
            notes: vec![format!("note about {}", d.id)],
        })
    }
    /// By source id: `a` moved, `b` is gone, `e` fails, the rest are unchanged.
    fn refresh<'a>(&'a self, saved: &'a Cluster) -> BoxFuture<'a, provider::Result<Refresh>> {
        Box::pin(async move {
            let id = saved.source.as_ref().map_or("", |s| s.id.as_str());
            if self.settings.get("drift").is_none() {
                return Ok(Refresh::Unchanged);
            }
            match id {
                "a" => {
                    let mut fresh = saved.clone();
                    fresh.brokers = vec!["moved:9092".into()];
                    Ok(provider::refreshed(saved, &fresh))
                }
                "b" => Ok(Refresh::Gone),
                "e" => Err(ProviderError::Backend {
                    provider: self.name.clone(),
                    message: "refresh failed".into(),
                }),
                _ => Ok(Refresh::Unchanged),
            }
        })
    }
    fn credentials(&self) -> Option<Arc<dyn TokenSource>> {
        None
    }
}

struct Files(Vec<Suggestion>);

impl Local for Files {
    fn kube(&self) -> kaf_k8s::KubeContexts {
        kaf_k8s::KubeContexts::default()
    }
    fn suggestions(&self, _: &Config) -> Suggestions {
        Suggestions {
            items: self.0.clone(),
            warnings: vec!["cannot read /x".into()],
        }
    }
}

struct Checks;

impl Check for Checks {
    fn check(&self, _: Arc<Config>, c: Cluster) -> BoxFuture<'static, Result<String, String>> {
        Box::pin(async move {
            if c.name.contains("down") {
                Err("connection refused".into())
            } else {
                Ok("1 broker, 0 topics".into())
            }
        })
    }
}

fn suggestion(name: &str, type_id: &str) -> Suggestion {
    Suggestion {
        type_id: type_id.into(),
        name: name.into(),
        label: name.into(),
        origin: "kubeconfig",
        current: false,
        settings: serde_yaml_ng::from_str("{clusters: [x1]}").unwrap(),
    }
}

struct Harness {
    _dir: tempfile::TempDir,
    at: ConfigPath,
    worker: Worker,
    rx: UnboundedReceiver<Event>,
}

const CONFIG: &str = "providers:\n  - {name: f1, type: fake, clusters: [a, b, needs-c, bad-d]}\n  - {name: f2, type: fake, fail: 'pods is forbidden: User \"dev\" cannot list'}\nclusters:\n  - {name: local, brokers: ['localhost:9092']}\n";

fn harness(text: &str) -> Harness {
    harness_with(text, SecretStore::Inline)
}

fn harness_with(text: &str, secret_store: SecretStore) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let at = ConfigPath {
        path: dir.path().join("config"),
        explicit: true,
    };
    std::fs::write(&at.path, text).unwrap();
    let env = Env {
        at: at.clone(),
        registry: Arc::new(Registry::new(vec![Box::new(Fake)])),
        local: Arc::new(Files(vec![
            suggestion("kind-dev", "fake"),
            suggestion("acme", "redpanda-cloud"),
        ])),
        check: Arc::new(Checks),
        probe: None,
        secret_store,
        discover_timeout: Duration::from_secs(30),
        words: WORDS,
        auto_detect_local: true,
        before_check: None,
    };
    let (tx, rx) = unbounded_channel();
    let config = Arc::new(Config::parse(text).unwrap());
    let mut worker = Worker::new(env, config, tx);
    worker.start();
    Harness {
        _dir: dir,
        at,
        worker,
        rx,
    }
}

impl Harness {
    async fn run(&mut self, id: u64, op: Op) {
        self.worker.handle(Job { id, op }).await;
    }

    async fn next(&mut self) -> Event {
        self.rx.recv().await.expect("manager event")
    }

    /// Events until (and with) the first one `stop` matches.
    async fn until(&mut self, stop: impl Fn(&Event) -> bool) -> Vec<Event> {
        let mut out = Vec::new();
        loop {
            let e = self.next().await;
            let done = stop(&e);
            out.push(e);
            if done {
                return out;
            }
        }
    }

    fn pending(&mut self) -> Vec<Event> {
        let mut out = Vec::new();
        while let Ok(e) = self.rx.try_recv() {
            out.push(e);
        }
        out
    }

    fn file(&self) -> Config {
        Config::load(&self.at).unwrap()
    }

    async fn discover(&mut self) {
        self.run(
            0,
            Op::Discover {
                only: Some("f1".into()),
            },
        )
        .await;
        self.until(|e| matches!(e, Event::Discovered(p, _) if p == "f1"))
            .await;
    }

    async fn done(&mut self, id: u64) -> Result<Done, Failure> {
        let events = self
            .until(|e| matches!(e, Event::Done(i, _) if *i == id))
            .await;
        match events.into_iter().last() {
            Some(Event::Done(_, r)) => r,
            _ => unreachable!(),
        }
    }
}

fn key(id: &str) -> DiscKey {
    DiscKey {
        kind: "fake".into(),
        id: id.into(),
    }
}

#[tokio::test]
async fn discovery_lists_providers_and_suggestions_then_each_result() {
    let mut h = harness(CONFIG);
    h.run(0, Op::Discover { only: None }).await;
    let first = h.pending();
    let Event::Providers(rows) = &first[0] else {
        panic!("{first:?}")
    };
    let names: Vec<(&str, bool, &str)> = rows
        .iter()
        .map(|r| (r.name.as_str(), r.implicit, r.identity.as_str()))
        .collect();
    assert_eq!(names, [("f1", false, "fake f1"), ("f2", false, "fake f2")]);
    let Event::Suggestions(s, warnings) = &first[1] else {
        panic!("{first:?}")
    };
    // Types this build lacks are left out.
    assert_eq!(
        s.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
        ["kind-dev"]
    );
    assert_eq!(warnings, &["cannot read /x"]);
    assert!(matches!(&first[2], Event::Discovering(p) if p == "f1"));
    assert!(matches!(&first[3], Event::Discovering(p) if p == "f2"));
    let mut results = HashMap::new();
    while results.len() < 2 {
        if let Event::Discovered(p, r) = h.next().await {
            results.insert(p, r);
        }
    }
    let found = results["f1"].as_ref().unwrap();
    let ids: Vec<&str> = found.clusters.iter().map(|d| d.id.as_str()).collect();
    assert_eq!(ids, ["a", "b", "needs-c", "bad-d"]);
    let failed = results["f2"].as_ref().unwrap_err();
    assert!(failed.message.contains("forbidden"), "{failed:?}");
    assert!(
        failed.hints[0].contains("permissions"),
        "failures say what to do: {failed:?}"
    );
}

#[tokio::test]
async fn slow_discovery_does_not_hold_up_other_jobs_and_old_answers_are_dropped() {
    let mut h = harness("providers:\n  - {name: slow, type: fake, gate: slow, clusters: [a]}\n");
    h.run(0, Op::Discover { only: None }).await;
    h.run(0, Op::Discover { only: None }).await;
    let spec = ClusterSpec {
        name: "manual".into(),
        brokers: vec!["localhost:9092".into()],
        ..Default::default()
    };
    h.run(7, Op::AddCluster(spec)).await;
    let r = h.done(7).await.unwrap();
    assert_eq!(r.message, "Added cluster manual");
    // Both discoveries finish; only the newer one is reported.
    gate("slow").add_permits(2);
    let events = h
        .until(|e| matches!(e, Event::Discovered(p, _) if p == "slow"))
        .await;
    assert!(matches!(events.last(), Some(Event::Discovered(_, Ok(f))) if f.clusters.len() == 1));
    tokio::task::yield_now().await;
    assert!(
        !h.pending()
            .iter()
            .any(|e| matches!(e, Event::Discovered(..))),
        "the first discovery's answer is stale"
    );
}

#[tokio::test]
async fn import_saves_the_entry_and_checks_it() {
    let mut h = harness(CONFIG);
    h.discover().await;
    h.run(
        3,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("a")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    let events = h.until(|e| matches!(e, Event::Checked { .. })).await;
    assert!(
        matches!(&events[0], Event::Config { config, reloaded: false } if config.cluster("f1/a").is_some()),
        "{events:?}"
    );
    let Event::Done(3, Ok(done)) = &events[1] else {
        panic!("{events:?}")
    };
    assert_eq!(done.message, "Imported f1/a");
    assert_eq!(done.select.as_deref(), Some("f1/a"));
    assert_eq!(done.notes, ["f1/a: note about a"]);
    assert!(
        matches!(&events[2], Event::Checked { cluster, result: Ok(_), .. } if cluster == "f1/a")
    );
    let saved = h.file();
    let a = saved.cluster("f1/a").unwrap();
    assert_eq!(a.source.as_ref().unwrap().provider, "f1");
    assert!(saved.cluster("local").is_some(), "other entries stay");

    // Importing it again replaces the entry (audit S7).
    h.run(
        4,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("a")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    assert!(h.done(4).await.is_ok());
    assert_eq!(h.file().clusters.len(), 2);
}

#[tokio::test]
async fn failed_imports_change_nothing() {
    let mut h = harness(CONFIG);
    h.discover().await;
    let before = std::fs::read_to_string(&h.at.path).unwrap();
    h.run(
        1,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("bad-d")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    let e = h.done(1).await.unwrap_err();
    assert_eq!(e.message, "bad-d is broken");
    h.run(
        2,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("gone")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    let e = h.done(2).await.unwrap_err();
    assert!(e.message.contains("not found by f1"), "{e:?}");
    assert!(e.hints[0].contains("r"), "{e:?}");
    h.run(
        3,
        Op::Import {
            provider: "nope".into(),
            clusters: vec![key("a")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    assert!(
        h.done(3)
            .await
            .unwrap_err()
            .message
            .contains("not configured")
    );
    assert_eq!(std::fs::read_to_string(&h.at.path).unwrap(), before);
}

#[tokio::test]
async fn missing_credentials_are_asked_for_then_imported() {
    let mut h = harness(CONFIG);
    h.discover().await;
    h.run(
        5,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("needs-c")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    let events = h.pending();
    assert_eq!(events.len(), 1, "no Done, no save: {events:?}");
    let Event::NeedsCredentials {
        id,
        provider,
        key: k,
        path,
        missing,
        ..
    } = &events[0]
    else {
        panic!("{events:?}")
    };
    assert_eq!(
        (*id, provider.as_str(), path.as_str()),
        (5, "f1", "needs-c")
    );
    assert_eq!(*k, key("needs-c"));
    assert_eq!(
        *missing,
        Missing::Password {
            mechanism: "SCRAM-SHA-256".into()
        }
    );
    assert!(h.file().cluster("f1/needs-c").is_none());

    h.run(
        6,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("needs-c")],
            creds: EntryCredentials::Password {
                username: "app".into(),
                password: "env:PW".into(),
            },
        },
    )
    .await;
    assert!(h.done(6).await.is_ok());
    let saved = h.file();
    let sasl = saved.cluster("f1/needs-c").unwrap().sasl.clone().unwrap();
    assert_eq!(
        (sasl.username.as_str(), sasl.password.as_str()),
        ("app", "env:PW")
    );
}

#[tokio::test]
async fn importing_several_skips_what_needs_questions() {
    let mut h = harness(CONFIG);
    h.discover().await;
    h.run(
        1,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("a"), key("b"), key("needs-c"), key("bad-d")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    let done = h.done(1).await.unwrap();
    assert_eq!(done.message, "Imported 2 clusters");
    assert!(
        done.notes[0].contains("skipped needs-c: it needs credentials"),
        "{:?}",
        done.notes
    );
    assert!(done.notes[1].contains("skipped bad-d"), "{:?}", done.notes);
    assert_eq!(h.file().clusters.len(), 3);
}

#[tokio::test]
async fn changes_start_from_the_file_not_a_stale_copy() {
    let mut h = harness(CONFIG);
    // Another kaf process adds a cluster; the manager hasn't seen it.
    let mut other = Config::parse(CONFIG).unwrap();
    other
        .add_cluster(Cluster {
            name: "from-cli".into(),
            brokers: vec!["cli:9092".into()],
            ..Default::default()
        })
        .unwrap();
    other.save(&h.at).unwrap();
    h.run(
        1,
        Op::EditCluster {
            name: "local".into(),
            edit: ClusterEdit {
                read_only: Some(true),
                ..Default::default()
            },
        },
    )
    .await;
    let events = h.until(|e| matches!(e, Event::Done(1, _))).await;
    assert!(
        matches!(&events[0], Event::Config { reloaded: true, config } if config.cluster("from-cli").is_some()),
        "the UI hears about the other change: {events:?}"
    );
    let saved = h.file();
    assert!(
        saved.cluster("from-cli").is_some(),
        "kept the other process's change"
    );
    assert!(saved.cluster("local").unwrap().read_only);
    let Some(Event::Done(_, Ok(done))) = events.last() else {
        panic!()
    };
    assert_eq!(done.message, "local is read-only now");
}

#[tokio::test]
async fn a_file_changed_after_reading_is_not_overwritten() {
    let mut h = harness(CONFIG);
    let mut config = h.worker.fresh().unwrap();
    config.current_cluster = "local".into();
    std::fs::write(&h.at.path, format!("{CONFIG}# edited by hand\n")).unwrap();
    let e = h.worker.save(config).unwrap_err();
    assert!(e.message.contains("changed by another program"), "{e:?}");
    assert!(
        std::fs::read_to_string(&h.at.path)
            .unwrap()
            .contains("# edited by hand")
    );
}

#[tokio::test]
async fn the_file_is_watched_and_invalid_versions_are_said_once() {
    let mut h = harness(CONFIG);
    h.worker.watch();
    assert!(h.pending().is_empty(), "unchanged file: no event");
    std::fs::write(
        &h.at.path,
        "clusters:\n  - {name: renamed-elsewhere, brokers: ['x:1']}\n",
    )
    .unwrap();
    h.worker.watch();
    let e = h.pending();
    assert!(
        matches!(&e[..], [Event::Config { reloaded: true, config }] if config.cluster("renamed-elsewhere").is_some()),
        "{e:?}"
    );
    std::fs::write(&h.at.path, "clusters: [").unwrap();
    h.worker.watch();
    h.worker.watch();
    let e = h.pending();
    assert!(
        matches!(&e[..], [Event::ConfigInvalid(m)] if m.contains("invalid config")),
        "{e:?}"
    );
    // Changes are refused until the file is valid again.
    h.run(
        1,
        Op::RemoveCluster {
            name: "renamed-elsewhere".into(),
        },
    )
    .await;
    let r = h.done(1).await.unwrap_err();
    assert!(r.message.contains("invalid config"), "{r:?}");
    assert_eq!(std::fs::read_to_string(&h.at.path).unwrap(), "clusters: [");
}

#[tokio::test]
async fn configured_only_discovery_ignores_local_files_until_asked() {
    struct Context;
    impl Local for Context {
        fn kube(&self) -> kaf_k8s::KubeContexts {
            kaf_k8s::KubeContexts {
                names: vec!["local-kube".into()],
                current: Some("local-kube".into()),
            }
        }
        fn suggestions(&self, _: &Config) -> Suggestions {
            Suggestions {
                items: vec![suggestion("account", "fake")],
                warnings: vec![],
            }
        }
    }
    let mut h = harness("providers: [{name: saved, type: fake}]");
    let env = Arc::get_mut(&mut h.worker.env).unwrap();
    env.auto_detect_local = false;
    env.local = Arc::new(Context);
    h.run(0, Op::Discover { only: None }).await;
    assert!(
        matches!(h.next().await, Event::Providers(rows) if rows.len() == 1 && rows[0].name == "saved")
    );
    assert!(matches!(h.next().await, Event::Discovering(p) if p == "saved"));
    assert!(matches!(h.next().await, Event::Discovered(p, Ok(_)) if p == "saved"));
    h.run(1, Op::Suggest).await;
    assert!(matches!(h.next().await, Event::Suggestions(items, _) if items[0].name == "account"));
    assert!(h.pending().is_empty());
}

#[tokio::test]
async fn only_the_last_successful_preview_can_be_saved_and_it_cannot_overwrite_a_provider() {
    let mut h = harness(CONFIG);
    let preview = |name: &str, settings: &str| Op::PreviewProvider {
        type_id: "fake".into(),
        name: Some(name.into()),
        settings: serde_yaml_ng::from_str(settings).unwrap(),
    };
    h.run(1, preview("first", "{clusters: [a]}")).await;
    assert!(matches!(h.next().await, Event::Tested(1, Ok(_))));
    h.run(2, preview("second", "{fail: 'permission denied'}"))
        .await;
    assert!(
        matches!(h.next().await, Event::Tested(2, Err(f)) if f.message.contains("permission denied"))
    );
    for id in [1, 2] {
        h.run(id + 2, Op::SavePreview { preview: id }).await;
        assert!(h.done(id + 2).await.is_err());
    }
    assert_eq!(std::fs::read_to_string(&h.at.path).unwrap(), CONFIG);
    h.run(5, preview("new", "{clusters: [b]}")).await;
    assert!(matches!(h.next().await, Event::Tested(5, Ok(_))));
    let other = CONFIG.replace("name: f1", "name: new");
    std::fs::write(&h.at.path, &other).unwrap();
    h.run(6, Op::SavePreview { preview: 5 }).await;
    assert!(h.done(6).await.is_err());
    assert_eq!(std::fs::read_to_string(&h.at.path).unwrap(), other);
}

#[tokio::test]
async fn adding_a_suggested_provider_discovers_it() {
    let mut h = harness(CONFIG);
    let s = suggestion("kind-dev", "fake");
    h.run(
        2,
        Op::AddProvider {
            type_id: s.type_id,
            name: Some(s.name),
            settings: s.settings,
        },
    )
    .await;
    let events = h.until(|e| matches!(e, Event::Done(2, _))).await;
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::Discovering(p) if p == "kind-dev")),
        "{events:?}"
    );
    assert!(
        matches!(events.last(), Some(Event::Done(_, Ok(d))) if d.message == "Added provider kind-dev")
    );
    let found = h
        .until(|e| matches!(e, Event::Discovered(p, _) if p == "kind-dev"))
        .await;
    assert!(matches!(found.last(), Some(Event::Discovered(_, Ok(f))) if f.clusters[0].id == "x1"));
    assert!(h.file().provider("kind-dev").is_some());

    h.run(
        3,
        Op::AddProvider {
            type_id: "fake".into(),
            name: Some("kind-dev".into()),
            settings: Mapping::new(),
        },
    )
    .await;
    assert!(
        h.done(3)
            .await
            .unwrap_err()
            .message
            .contains("already exists")
    );
    h.run(
        4,
        Op::AddProvider {
            type_id: "msk".into(),
            name: None,
            settings: Mapping::new(),
        },
    )
    .await;
    assert!(
        h.done(4)
            .await
            .unwrap_err()
            .message
            .contains("not built into")
    );
}

#[tokio::test]
async fn removing_a_provider_keeps_its_clusters_unless_asked() {
    let mut h = harness(CONFIG);
    h.discover().await;
    h.run(
        1,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("a"), key("b")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    h.done(1).await.unwrap();
    h.run(
        2,
        Op::RemoveProvider {
            name: "f1".into(),
            with_clusters: false,
        },
    )
    .await;
    let done = h.done(2).await.unwrap();
    assert_eq!(done.message, "Removed provider f1; its 2 clusters stay");
    let saved = h.file();
    assert!(saved.provider("f1").is_none());
    assert!(saved.cluster("f1/a").unwrap().source.is_none());

    h.run(
        3,
        Op::RemoveProvider {
            name: "f2".into(),
            with_clusters: true,
        },
    )
    .await;
    assert_eq!(h.done(3).await.unwrap().message, "Removed provider f2");
}

#[tokio::test]
async fn editing_a_provider_renames_its_sources() {
    let mut h = harness(CONFIG);
    h.discover().await;
    h.run(
        1,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("a")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    h.done(1).await.unwrap();
    h.run(
        2,
        Op::EditProvider {
            name: "f1".into(),
            new_name: "first".into(),
            settings: serde_yaml_ng::from_str("{clusters: [a]}").unwrap(),
        },
    )
    .await;
    let done = h.done(2).await.unwrap();
    assert_eq!(done.notes, ["1 cluster now comes from first"]);
    let saved = h.file();
    assert_eq!(
        saved
            .cluster("f1/a")
            .unwrap()
            .source
            .as_ref()
            .unwrap()
            .provider,
        "first"
    );
}

#[tokio::test]
async fn clusters_by_hand_rename_and_remove() {
    let mut h = harness(CONFIG);
    let spec = ClusterSpec {
        name: "down".into(),
        brokers: vec!["localhost:1".into()],
        mechanism: Some("SCRAM-SHA-256".into()),
        username: Some("u".into()),
        password: Some("p".into()),
        ..Default::default()
    };
    h.run(1, Op::AddCluster(spec.clone())).await;
    assert!(h.done(1).await.is_ok());
    let checked = h.until(|e| matches!(e, Event::Checked { .. })).await;
    assert!(
        matches!(checked.last(), Some(Event::Checked { result: Err(e), .. }) if e.contains("refused"))
    );
    let c = h.file().cluster("down").cloned().unwrap();
    assert_eq!(c.security_protocol, "SASL_PLAINTEXT");
    assert_eq!(c.sasl.unwrap().mechanism, "SCRAM-SHA-256");

    h.run(2, Op::AddCluster(spec)).await;
    assert!(
        h.done(2)
            .await
            .unwrap_err()
            .message
            .contains("already exists")
    );

    h.run(
        3,
        Op::EditCluster {
            name: "down".into(),
            edit: ClusterEdit {
                name: Some("up".into()),
                brokers: Some(vec!["localhost:2".into()]),
                color: Some(Some("red".into())),
                ..Default::default()
            },
        },
    )
    .await;
    let done = h.done(3).await.unwrap();
    assert_eq!(done.renamed, Some(("down".into(), "up".into())));
    let up = h.file().cluster("up").cloned().unwrap();
    assert_eq!(up.brokers, ["localhost:2"]);
    assert_eq!(up.extra.get("color").and_then(Value::as_str), Some("red"));
    assert_eq!(up.sasl.unwrap().username, "u", "untouched fields stay");

    h.run(
        4,
        Op::EditCluster {
            name: "up".into(),
            edit: ClusterEdit {
                name: Some("local".into()),
                ..Default::default()
            },
        },
    )
    .await;
    assert!(
        h.done(4)
            .await
            .unwrap_err()
            .message
            .contains("already exists")
    );

    h.run(5, Op::RemoveCluster { name: "up".into() }).await;
    assert_eq!(h.done(5).await.unwrap().message, "Removed cluster up");
    assert!(h.file().cluster("up").is_none());
    h.run(6, Op::RemoveCluster { name: "up".into() }).await;
    assert!(h.done(6).await.is_err());
}

#[tokio::test]
async fn sync_reports_per_entry_results() {
    let mut h = harness(CONFIG);
    h.run(1, Op::Sync(SyncTarget::Provider("f1".into()))).await;
    assert!(
        h.done(1)
            .await
            .unwrap()
            .message
            .starts_with("Nothing to sync")
    );
    h.discover().await;
    h.run(
        2,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("a")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    h.done(2).await.unwrap();
    h.run(3, Op::Sync(SyncTarget::Provider("f1".into()))).await;
    assert_eq!(
        h.done(3).await.unwrap().message,
        "Synced: 0 changed, 1 unchanged"
    );
    h.run(4, Op::Sync(SyncTarget::Cluster("local".into())))
        .await;
    assert!(h.done(4).await.unwrap_err().message.contains("no source"));
}

#[test]
fn secrets_never_show_in_jobs() {
    let job = Job {
        id: 1,
        op: Op::Import {
            provider: "p".into(),
            clusters: vec![],
            creds: EntryCredentials::Password {
                username: "u".into(),
                password: "hunter2".into(),
            },
        },
    };
    let spec = ClusterSpec {
        password: Some("hunter2".into()),
        ..Default::default()
    };
    let edit = ClusterEdit {
        password: Some("hunter2".into()),
        ..Default::default()
    };
    let dump = format!("{job:?} {spec:?} {edit:?}");
    assert!(!dump.contains("hunter2"), "{dump}");
}

#[test]
fn forms_edit_settings_without_their_secrets() {
    let original: Mapping =
        serde_yaml_ng::from_str("{org-id: x, client-secret: 'keyring:kaf/provider/a'}").unwrap();
    let shown = editable(&original);
    assert!(shown.get("client-secret").is_none());
    let back = merged(&original, serde_yaml_ng::from_str("{org-id: y}").unwrap());
    assert_eq!(back.get("org-id").and_then(Value::as_str), Some("y"));
    assert_eq!(
        back.get("client-secret").and_then(Value::as_str),
        Some("keyring:kaf/provider/a")
    );
}

#[tokio::test]
async fn a_hung_discovery_times_out() {
    let mut h = harness("providers:\n  - {name: hung, type: fake, gate: never}\n");
    Arc::get_mut(&mut h.worker.env).unwrap().discover_timeout = Duration::from_millis(10);
    h.run(0, Op::Discover { only: None }).await;
    let events = h.until(|e| matches!(e, Event::Discovered(..))).await;
    let Some(Event::Discovered(p, Err(f))) = events.last() else {
        panic!("{events:?}")
    };
    assert_eq!(p, "hung");
    assert_eq!(f.message, "no answer within 0s");
    assert_eq!(Problem::of(&f.message), Some(Problem::TimedOut));
}

#[test]
fn discovery_failures_say_what_to_do_per_problem() {
    let k8s = ProviderConfig {
        name: "prod".into(),
        type_id: "k8s".into(),
        settings: serde_yaml_ng::from_str("{context: prod-eu}").unwrap(),
    };
    let hint = |m: &str| discover_failure(&k8s, m, &WORDS).hints[0].clone();
    for (message, problem, says) in [
        (
            "kafkas is forbidden: User \"dev\" cannot list",
            Problem::Forbidden,
            "limit the namespaces",
        ),
        (
            "HTTP 401 Unauthorized",
            Problem::Login,
            "kubectl --context prod-eu get ns",
        ),
        ("token expired", Problem::Login, "Log in to prod-eu again"),
        (
            "kube context \"prod-eu\" not found",
            Problem::NoContext,
            "context is gone",
        ),
        (
            "error trying to connect: dns error",
            Problem::Unreachable,
            "Is prod-eu reachable?",
        ),
        (
            "no answer within 20s",
            Problem::TimedOut,
            "Is prod-eu reachable?",
        ),
    ] {
        assert_eq!(Problem::of(message), Some(problem), "{message}");
        assert!(hint(message).contains(says), "{message}: {}", hint(message));
    }
    assert_eq!(Problem::of("something else"), None);
    assert!(hint("something else").contains("reachable"));
    let other = ProviderConfig {
        name: "acme".into(),
        type_id: "redpanda-cloud".into(),
        settings: Mapping::new(),
    };
    assert!(discover_failure(&other, "token expired", &WORDS).hints[0].contains("P, then L"));
}

#[tokio::test]
async fn a_same_length_change_is_not_overwritten_either() {
    let mut h = harness(CONFIG);
    let config = h.worker.fresh().unwrap();
    let same_length = CONFIG.replace("localhost:9092", "localhost:9093");
    assert_eq!(same_length.len(), CONFIG.len());
    // Same length and the same mtime: only the content tells.
    let mtime = std::fs::metadata(&h.at.path).unwrap().modified().unwrap();
    std::fs::write(&h.at.path, &same_length).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&h.at.path)
        .unwrap()
        .set_modified(mtime)
        .unwrap();
    let e = h.worker.save(config).unwrap_err();
    assert!(e.message.contains("changed by another program"), "{e:?}");
    assert_eq!(std::fs::read_to_string(&h.at.path).unwrap(), same_length);
}

#[tokio::test]
async fn a_file_that_differs_from_the_ui_is_sent_at_start() {
    let dir = tempfile::tempdir().unwrap();
    let at = ConfigPath {
        path: dir.path().join("config"),
        explicit: true,
    };
    std::fs::write(&at.path, CONFIG).unwrap();
    let env = Env {
        at,
        registry: Arc::new(Registry::new(vec![Box::new(Fake)])),
        local: Arc::new(Files(vec![])),
        check: Arc::new(Checks),
        probe: None,
        secret_store: SecretStore::Inline,
        discover_timeout: Duration::from_secs(30),
        words: WORDS,
        auto_detect_local: true,
        before_check: None,
    };
    let (tx, mut rx) = unbounded_channel();
    let mut w = Worker::new(env, Arc::new(Config::default()), tx);
    w.start();
    let Event::Config { config, reloaded } = rx.try_recv().unwrap() else {
        panic!()
    };
    assert!(reloaded && config.cluster("local").is_some());
}

#[tokio::test]
async fn removing_a_provider_with_its_clusters() {
    let mut h = harness(CONFIG);
    h.discover().await;
    h.run(
        1,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("a"), key("b")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    h.done(1).await.unwrap();
    h.run(
        2,
        Op::RemoveProvider {
            name: "f1".into(),
            with_clusters: true,
        },
    )
    .await;
    assert_eq!(
        h.done(2).await.unwrap().message,
        "Removed provider f1 and its 2 clusters"
    );
    let saved = h.file();
    assert!(saved.cluster("f1/a").is_none() && saved.cluster("f1/b").is_none());
    assert!(saved.cluster("local").is_some());
}

#[tokio::test]
async fn provider_changes_list_the_providers_again() {
    let mut h = harness(CONFIG);
    h.run(
        1,
        Op::EditProvider {
            name: "f1".into(),
            new_name: "first".into(),
            settings: serde_yaml_ng::from_str("{clusters: [a]}").unwrap(),
        },
    )
    .await;
    let events = h.until(|e| matches!(e, Event::Done(1, _))).await;
    let rows: Vec<&str> = events
        .iter()
        .find_map(|e| match e {
            Event::Providers(rows) => Some(rows.iter().map(|r| r.name.as_str()).collect()),
            _ => None,
        })
        .expect("providers after the edit");
    assert_eq!(rows, ["first", "f2"]);
    h.run(
        2,
        Op::RemoveProvider {
            name: "f2".into(),
            with_clusters: false,
        },
    )
    .await;
    let events = h.until(|e| matches!(e, Event::Done(2, _))).await;
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::Providers(rows) if rows.len() == 1))
    );
}

#[tokio::test]
async fn a_new_password_is_saved_with_or_without_a_rename() {
    let mut h = harness(CONFIG);
    let spec = ClusterSpec {
        name: "sasl".into(),
        brokers: vec!["localhost:9092".into()],
        mechanism: Some("PLAIN".into()),
        username: Some("u".into()),
        password: Some("old".into()),
        ..Default::default()
    };
    h.run(1, Op::AddCluster(spec)).await;
    h.done(1).await.unwrap();
    h.run(
        2,
        Op::EditCluster {
            name: "sasl".into(),
            edit: ClusterEdit {
                password: Some("new".into()),
                ..Default::default()
            },
        },
    )
    .await;
    h.done(2).await.unwrap();
    let pw = |h: &Harness, n: &str| h.file().cluster(n).unwrap().sasl.clone().unwrap().password;
    assert_eq!(pw(&h, "sasl"), "new");
    h.run(
        3,
        Op::EditCluster {
            name: "sasl".into(),
            edit: ClusterEdit {
                name: Some("renamed".into()),
                password: Some("newer".into()),
                ..Default::default()
            },
        },
    )
    .await;
    assert!(h.done(3).await.unwrap().renamed.is_some());
    assert_eq!(pw(&h, "renamed"), "newer");
    assert!(h.file().cluster("sasl").is_none());
}

#[tokio::test]
async fn sync_saves_changes_and_reports_gone_and_failed_entries() {
    let mut h =
        harness("providers:\n  - {name: x, type: fake, drift: true, clusters: [a, b, e]}\n");
    h.run(0, Op::Discover { only: None }).await;
    h.until(|e| matches!(e, Event::Discovered(..))).await;
    h.run(
        1,
        Op::Import {
            provider: "x".into(),
            clusters: vec![key("a"), key("b"), key("e")],
            creds: EntryCredentials::Auto,
        },
    )
    .await;
    h.done(1).await.unwrap();
    h.run(2, Op::Sync(SyncTarget::Provider("x".into()))).await;
    let done = h.done(2).await.unwrap();
    assert_eq!(
        done.message,
        "Synced: 1 changed, 0 unchanged, 1 gone, 1 failed"
    );
    assert!(
        done.notes.iter().any(|n| n == "x/a: brokers"),
        "{:?}",
        done.notes
    );
    assert!(
        done.notes
            .iter()
            .any(|n| n.contains("x/b no longer exists"))
    );
    assert!(done.notes.iter().any(|n| n.contains("refresh failed")));
    let saved = h.file();
    assert_eq!(saved.cluster("x/a").unwrap().brokers, ["moved:9092"]);
    assert!(saved.cluster("x/b").is_some(), "gone entries are kept");
    h.run(3, Op::Sync(SyncTarget::Cluster("x/e".into()))).await;
    let e = h.done(3).await.unwrap_err();
    assert_eq!(e.message, "Synced: 0 changed, 0 unchanged, 1 failed");
}

#[tokio::test]
async fn a_browser_login_is_shown_then_saved() {
    let mut h = harness("providers:\n  - {name: web, type: fake, browser: true}\n");
    h.run(1, Op::Login { name: "web".into() }).await;
    let events = h.until(|e| matches!(e, Event::Done(1, _))).await;
    assert!(
        matches!(&events[0], Event::LoginPending { provider, url, code }
            if provider == "web" && url == "https://login.example/device" && code == "ABCD-EFGH"),
        "{events:?}"
    );
    assert!(
        matches!(events.last(), Some(Event::Done(_, Ok(d))) if d.message == "Logged in to web")
    );
    let saved = h.file();
    assert_eq!(
        saved.provider("web").unwrap().settings.get("logged-in"),
        Some(&Value::Bool(true))
    );
}

/// Another kaf process writes the file while a job is under way.
fn meanwhile(h: &mut Harness, text: &'static str) {
    let path = h.at.path.clone();
    let once = std::sync::atomic::AtomicBool::new(false);
    Arc::get_mut(&mut h.worker.env).unwrap().before_check = Some(Arc::new(move || {
        if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
            std::fs::write(&path, text).unwrap();
        }
    }));
}

const ELSEWHERE: &str = "clusters:\n  - {name: written-elsewhere, brokers: ['x:1']}\n";

#[tokio::test]
async fn imports_adds_and_edits_never_overwrite_a_change_made_meanwhile() {
    for op in [
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("a")],
            creds: EntryCredentials::Auto,
        },
        Op::AddCluster(ClusterSpec {
            name: "new".into(),
            brokers: vec!["localhost:9092".into()],
            ..Default::default()
        }),
        Op::EditCluster {
            name: "local".into(),
            edit: ClusterEdit {
                name: Some("renamed".into()),
                ..Default::default()
            },
        },
        Op::RemoveCluster {
            name: "local".into(),
        },
        Op::AddProvider {
            type_id: "fake".into(),
            name: Some("f3".into()),
            settings: Mapping::new(),
        },
        Op::EditProvider {
            name: "f1".into(),
            new_name: "first".into(),
            settings: Mapping::new(),
        },
        Op::RemoveProvider {
            name: "f2".into(),
            with_clusters: false,
        },
        Op::Login { name: "f1".into() },
    ] {
        let mut h = harness(CONFIG);
        h.discover().await;
        meanwhile(&mut h, ELSEWHERE);
        h.run(1, op.clone()).await;
        let e = h.done(1).await.unwrap_err();
        assert!(
            e.message.contains("changed by another program"),
            "{op:?}: {e:?}"
        );
        assert!(e.hints[0].contains("reloaded"), "{op:?}: {e:?}");
        assert_eq!(
            std::fs::read_to_string(&h.at.path).unwrap(),
            ELSEWHERE,
            "{op:?}"
        );
    }
}

#[tokio::test]
async fn a_first_add_creates_the_default_config_but_a_deleted_one_is_not_recreated() {
    let dir = tempfile::tempdir().unwrap();
    let at = ConfigPath {
        path: dir.path().join("kaf").join("config"),
        explicit: false,
    };
    let env = Env {
        at: at.clone(),
        registry: Arc::new(Registry::new(vec![Box::new(Fake)])),
        local: Arc::new(Files(vec![])),
        check: Arc::new(Checks),
        probe: None,
        secret_store: SecretStore::Inline,
        discover_timeout: Duration::from_secs(30),
        words: WORDS,
        auto_detect_local: true,
        before_check: None,
    };
    let (tx, mut rx) = unbounded_channel();
    let mut w = Worker::new(env, Arc::new(Config::default()), tx);
    w.start();
    let mut done = move || loop {
        if let Event::Done(_, r) = rx.try_recv().expect("an answer") {
            break r;
        }
    };
    let spec = |name: &str| {
        Op::AddCluster(ClusterSpec {
            name: name.into(),
            brokers: vec!["localhost:9092".into()],
            ..Default::default()
        })
    };
    w.handle(Job {
        id: 1,
        op: spec("first"),
    })
    .await;
    assert!(done().is_ok());
    assert!(
        Config::load(&at).unwrap().cluster("first").is_some(),
        "zero-config first add"
    );

    let path = at.path.clone();
    Arc::get_mut(&mut w.env).unwrap().before_check = Some(Arc::new(move || {
        let _ = std::fs::remove_file(&path);
    }));
    w.handle(Job {
        id: 2,
        op: spec("second"),
    })
    .await;
    let e = done().unwrap_err();
    assert!(e.message.contains("changed by another program"), "{e:?}");
    assert!(!at.path.exists(), "a file deleted meanwhile stays deleted");

    // No file when read, one written meanwhile: that one stays.
    Arc::get_mut(&mut w.env).unwrap().before_check = None;
    let _ = w.reload();
    let path = at.path.clone();
    Arc::get_mut(&mut w.env).unwrap().before_check = Some(Arc::new(move || {
        if !path.exists() {
            std::fs::write(&path, ELSEWHERE).unwrap();
        }
    }));
    w.handle(Job {
        id: 3,
        op: spec("third"),
    })
    .await;
    assert!(
        done()
            .unwrap_err()
            .message
            .contains("changed by another program")
    );
    assert_eq!(std::fs::read_to_string(&at.path).unwrap(), ELSEWHERE);
}

fn with_keychain(test: impl AsyncFnOnce()) {
    crate::secret::memory::with(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(test())
    });
}

fn keychain(name: &str) -> Option<String> {
    let r = crate::secret::KeyringRef::for_cluster(name, "sasl");
    crate::secret::resolve(&r.reference()).ok()
}

/// A password edit writes the keychain before the stale-file check; a
/// refused save puts the earlier secret back.
#[test]
fn a_refused_password_edit_puts_the_keychain_back() {
    with_keychain(async || {
        let mut h = harness_with(CONFIG, SecretStore::Keyring);
        let spec = ClusterSpec {
            name: "sasl".into(),
            brokers: vec!["localhost:9092".into()],
            mechanism: Some("PLAIN".into()),
            username: Some("u".into()),
            password: Some("old".into()),
            ..Default::default()
        };
        h.run(1, Op::AddCluster(spec)).await;
        h.done(1).await.unwrap();
        assert_eq!(keychain("sasl").as_deref(), Some("old"));
        let saved = h
            .file()
            .cluster("sasl")
            .unwrap()
            .sasl
            .clone()
            .unwrap()
            .password;
        assert_eq!(saved, "keyring:kaf/sasl/sasl");
        let edit = || Op::EditCluster {
            name: "sasl".into(),
            edit: ClusterEdit {
                password: Some("new".into()),
                ..Default::default()
            },
        };
        meanwhile(&mut h, ELSEWHERE);
        h.run(2, edit()).await;
        assert!(
            h.done(2)
                .await
                .unwrap_err()
                .message
                .contains("changed by another program")
        );
        assert_eq!(
            keychain("sasl").as_deref(),
            Some("old"),
            "the earlier secret is back"
        );
        assert_eq!(std::fs::read_to_string(&h.at.path).unwrap(), ELSEWHERE);

        let mut h = harness_with(CONFIG, SecretStore::Keyring);
        h.run(
            3,
            Op::AddCluster(ClusterSpec {
                name: "sasl2".into(),
                brokers: vec!["localhost:9092".into()],
                mechanism: Some("PLAIN".into()),
                username: Some("u".into()),
                password: Some("old".into()),
                ..Default::default()
            }),
        )
        .await;
        h.done(3).await.unwrap();
        h.run(
            4,
            Op::EditCluster {
                name: "sasl2".into(),
                edit: ClusterEdit {
                    name: Some("sasl3".into()),
                    password: Some("new".into()),
                    ..Default::default()
                },
            },
        )
        .await;
        h.done(4).await.unwrap();
        assert_eq!(keychain("sasl3").as_deref(), Some("new"));
        assert_eq!(keychain("sasl2"), None, "the old name's secret moved");
        let saved = h
            .file()
            .cluster("sasl3")
            .unwrap()
            .sasl
            .clone()
            .unwrap()
            .password;
        assert_eq!(saved, "keyring:kaf/sasl3/sasl");
    });
}
