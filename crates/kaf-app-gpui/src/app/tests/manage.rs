//! Cluster management in the sidebar (RFC 0011) on the headless app. Most
//! tests feed manager events to the app the way kaf_core::manage sends them
//! and inspect the jobs it sends back, clicking the real elements. The last
//! ones run the real manager with a fake provider type on a config file.

use std::sync::Arc;

use futures::future::BoxFuture;
use gpui::{Modifiers, MouseButton};
use kaf_core::config::{Cluster, ClusterSource, Config, ConfigPath, ProviderConfig, Sasl};
use kaf_core::manage::view::Item;
use kaf_core::manage::{
    Check, ClusterEdit, DiscKey, Done, Event, Failure, Found, Job, Local, Op, ProviderRow,
    SyncTarget, Tested,
};
use kaf_core::onboarding::SecretStore;
use kaf_core::provider::suggest::{Suggestion, Suggestions};
use kaf_core::provider::{
    self, Caps, Delegated, Discovered, Discovery, Entry, EntryChoice, EntryCredentials,
    Error as ProviderError, Login, LoginFlow, Missing, Provider, ProviderType, Refresh, Registry,
    SetupInput, Status as ProviderStatus, Summary, TokenSource,
};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use super::*;
use crate::source::{ManageLink, config_clusters, entry_of};

const CONFIG: &str = "providers:\n  - {name: f1, type: fake, clusters: [a, b, c]}\nclusters:\n  - {name: local, brokers: ['localhost:9092']}\n  - name: f1/a\n    brokers: ['a.example:9092']\n    source: {provider: f1, id: a, kind: fake}\n";

struct Managed<'a> {
    rig: Rig,
    jobs: UnboundedReceiver<Job>,
    cx: &'a mut gpui::VisualTestContext,
}

fn managed<'a>(cx: &'a mut TestAppContext, text: &str) -> Managed<'a> {
    let config = Arc::new(Config::parse(text).unwrap());
    let (tx, jobs) = unbounded_channel();
    let clusters = config_clusters(&config).iter().map(entry_of).collect();
    let link = ManageLink {
        config,
        jobs: tx,
        events: None,
        manager: None,
    };
    let initial = Initial {
        cluster: Some("local".into()),
        ..Default::default()
    };
    let (rig, cx) = setup_backend(cx, clusters, Some(link), initial, Bench::None);
    Managed { rig, jobs, cx }
}

fn row(name: &str, type_id: &str, implicit: bool) -> ProviderRow {
    ProviderRow {
        name: name.into(),
        type_id: type_id.into(),
        implicit,
        identity: format!("{type_id} {name}"),
        login: Some(Login::LoggedIn),
        expires: None,
        caps: Caps::DISCOVER | Caps::LOGIN | Caps::REFRESH,
        settings: serde_yaml_ng::from_str("{clusters: [a, b, c]}").unwrap(),
    }
}

fn discovered(provider: &str, id: &str) -> Discovered {
    Discovered {
        provider: provider.into(),
        id: id.into(),
        path: id.into(),
        kind: "fake".into(),
        state: "ready".into(),
        network: "public".into(),
        auth: "scram".into(),
        bootstrap: format!("{id}.example:9092"),
        name: format!("{provider}/{id}"),
        detail: Arc::new(()),
    }
}

fn suggestion(name: &str) -> Suggestion {
    Suggestion {
        type_id: "fake".into(),
        name: name.into(),
        label: name.into(),
        origin: "kubeconfig",
        current: false,
        settings: serde_yaml_ng::from_str("{clusters: [x]}").unwrap(),
    }
}

fn found(provider: &str, ids: &[&str]) -> Event {
    Event::Discovered(
        provider.into(),
        Ok(Found {
            clusters: ids.iter().map(|id| discovered(provider, id)).collect(),
            warnings: Vec::new(),
        }),
    )
}

impl Managed<'_> {
    fn deliver(&mut self, e: Event) {
        self.rig
            .view
            .update_in(self.cx, |app, _, cx| app.on_manage(e, cx));
        self.cx.run_until_parked();
    }

    fn jobs(&mut self) -> Vec<Job> {
        let mut out = Vec::new();
        while let Ok(j) = self.jobs.try_recv() {
            out.push(j);
        }
        out
    }

    fn ops(&mut self) -> Vec<Op> {
        self.jobs().into_iter().map(|j| j.op).collect()
    }

    /// The providers and f1's discovery of a, b and c.
    fn discovered(&mut self) {
        self.deliver(Event::Providers(vec![
            row("f1", "fake", false),
            row("kind-dev", "fake", true),
        ]));
        self.deliver(Event::Discovering("f1".into()));
        self.deliver(found("f1", &["a", "b", "c"]));
    }

    fn bounds(&mut self, selector: &'static str) -> gpui::Bounds<gpui::Pixels> {
        self.cx.run_until_parked();
        self.cx
            .debug_bounds(selector)
            .unwrap_or_else(|| panic!("{selector} is not on screen"))
    }

    fn click(&mut self, selector: &'static str) {
        let b = self.bounds(selector);
        self.cx.simulate_click(b.center(), Modifiers::none());
    }

    fn right_click(&mut self, selector: &'static str) {
        let b = self.bounds(selector);
        self.cx
            .simulate_mouse_down(b.center(), MouseButton::Right, Modifiers::none());
    }

    fn items(&mut self) -> Vec<Item> {
        self.rig
            .view
            .read_with(self.cx, |app, _| app.manage.items.clone())
    }

    fn toast(&mut self) -> Option<(String, Option<Notice>, Option<String>)> {
        self.rig.view.read_with(self.cx, |app, _| {
            app.toast.as_ref().map(|(t, _)| {
                (
                    t.to_string(),
                    app.toast_notice.as_ref().map(|n| n.0),
                    app.toast_notice
                        .as_ref()
                        .and_then(|n| n.1.as_ref().map(|d| d.to_string())),
                )
            })
        })
    }

    /// Types into field `i` of the open sheet (or of the prompt with `prompt`).
    fn type_in(&mut self, prompt: bool, i: usize, text: &str) {
        let input = self.rig.view.read_with(self.cx, |app, _| {
            let fields = if prompt {
                &app.manage.prompt.as_ref().expect("a prompt").fields
            } else {
                &app.manage.sheet.as_ref().expect("a sheet").fields
            };
            fields[i].text_input().unwrap().clone()
        });
        input.update(self.cx, |f, cx| f.set_text(text, cx));
        self.cx.run_until_parked();
    }

    fn sheet_kind(&mut self) -> Option<super::clusters::SheetKind> {
        self.rig.view.read_with(self.cx, |app, _| {
            app.manage.sheet.as_ref().map(|s| s.kind.clone())
        })
    }

    fn sheet_error(&mut self) -> Option<String> {
        self.rig.view.read_with(self.cx, |app, _| {
            app.manage
                .sheet
                .as_ref()
                .and_then(|s| s.error.as_ref().map(|e| e.0.clone()))
        })
    }
}

fn key(id: &str) -> DiscKey {
    DiscKey {
        kind: "fake".into(),
        id: id.into(),
    }
}

#[gpui::test]
fn the_sidebar_discovers_on_start_and_groups_like_clusters_ls(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    assert_eq!(m.ops(), vec![Op::Discover { only: None }]);
    m.discovered();
    assert_eq!(
        m.items(),
        vec![
            Item::Group(Some("f1".into())),
            Item::Cluster(1),
            Item::Found("f1".into(), 1),
            Item::Found("f1".into(), 2),
            Item::Group(Some("kind-dev".into())),
            Item::Group(None),
            Item::Cluster(0),
        ]
    );
    for s in ["found-f1-b", "found-f1-c", "cluster-f1/a", "cluster-local"] {
        assert!(m.cx.debug_bounds(s).is_some(), "{s}");
    }
    assert!(
        m.cx.debug_bounds("found-f1-a").is_none(),
        "imported: not dimmed"
    );
    // Cached: no second discovery within the TTL.
    m.rig
        .view
        .update_in(m.cx, |app, _, cx| app.discover_if_stale(cx));
    assert!(m.ops().is_empty());
}

#[gpui::test]
fn synthetic_data_lists_clusters_without_groups_or_menus(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    rig.view.read_with(cx, |app, _| {
        assert_eq!(app.manage.items, vec![Item::Cluster(0), Item::Cluster(1)]);
    });
    cx.run_until_parked();
    assert!(cx.debug_bounds("add-cluster").is_none());
    let b = cx.debug_bounds("cluster-dev").unwrap();
    cx.simulate_mouse_down(b.center(), MouseButton::Right, Modifiers::none());
    rig.view
        .read_with(cx, |app, _| assert!(app.manage.menu.is_none()));
}

#[gpui::test]
fn a_spinner_shows_only_after_150_ms(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.deliver(Event::Providers(vec![row("f1", "fake", false)]));
    m.deliver(Event::Discovering("f1".into()));
    m.rig.view.read_with(m.cx, |app, _| {
        let d = &app.manage.list.discovery["f1"];
        assert!(!d.slow(d.since, clusters::SPINNER_DELAY));
        assert!(!d.slow(
            d.since + Duration::from_millis(149),
            clusters::SPINNER_DELAY
        ));
        assert!(d.slow(d.since + clusters::SPINNER_DELAY, clusters::SPINNER_DELAY));
    });
    // The last result stays on screen while a new discovery runs.
    m.deliver(found("f1", &["b"]));
    m.deliver(Event::Discovering("f1".into()));
    assert!(m.items().contains(&Item::Found("f1".into(), 0)));
}

#[gpui::test]
fn discovery_errors_explain_themselves_with_an_action(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.deliver(Event::Discovered(
        "f1".into(),
        Err(Failure::error(
            "provider \"f1\": token expired",
            vec!["Log in again: Log in in the provider's menu.".into()],
        )),
    ));
    assert!(m.items().contains(&Item::Note("f1".into())));
    assert!(
        !m.items().iter().any(|i| matches!(i, Item::Found(..))),
        "nothing found now"
    );
    m.click("note-action-f1");
    assert_eq!(m.ops(), vec![Op::Login { name: "f1".into() }]);
    // Other failures offer a retry of that provider only.
    m.deliver(Event::Discovered(
        "f1".into(),
        Err(Failure::error("no answer within 20s", Vec::new())),
    ));
    m.click("note-action-f1");
    assert_eq!(
        m.ops(),
        vec![Op::Discover {
            only: Some("f1".into())
        }]
    );
}

#[gpui::test]
fn a_click_imports_a_dimmed_row_and_the_check_is_a_notification(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.click("found-f1-b");
    let jobs = m.jobs();
    assert_eq!(
        jobs.iter().map(|j| j.op.clone()).collect::<Vec<_>>(),
        vec![Op::Import {
            provider: "f1".into(),
            clusters: vec![key("b")],
            creds: EntryCredentials::Auto,
        }]
    );
    // A second click while it runs does nothing.
    m.click("found-f1-b");
    assert!(m.jobs().is_empty());
    let mut text = CONFIG.to_string();
    text.push_str("  - name: f1/b\n    brokers: ['b.example:9092']\n    source: {provider: f1, id: b, kind: fake}\n");
    m.rig.drain_raw();
    m.deliver(Event::Config {
        config: Arc::new(Config::parse(&text).unwrap()),
        reloaded: false,
    });
    let cmds = m.rig.drain_raw();
    assert!(
        matches!(&cmds[..], [Cmd::AddCluster { slot: 2, entry, profile: Some(_) }, Cmd::Probe(2)] if entry.name == "f1/b"),
        "{cmds:?}"
    );
    m.deliver(Event::Done(
        jobs[0].id,
        Ok(Done {
            message: "Imported f1/b".into(),
            select: Some("f1/b".into()),
            ..Default::default()
        }),
    ));
    assert!(m.items().contains(&Item::Cluster(2)));
    assert!(!m.items().contains(&Item::Found("f1".into(), 1)));
    assert_eq!(m.toast().unwrap().0, "Imported f1/b");
    m.deliver(Event::Checked {
        cluster: "f1/b".into(),
        result: Ok("1 broker, 0 topics".into()),
        elapsed: Duration::from_millis(300),
    });
    assert_eq!(
        m.toast(),
        Some((
            "f1/b: connected in 0.3s".into(),
            Some(Notice::Done),
            Some("1 broker, 0 topics".into())
        ))
    );
    m.deliver(Event::Checked {
        cluster: "f1/b".into(),
        result: Err("connection refused".into()),
        elapsed: Duration::from_millis(300),
    });
    let (title, kind, detail) = m.toast().unwrap();
    assert_eq!(title, "f1/b is saved but didn't connect");
    assert_eq!(kind, Some(Notice::Error));
    assert!(detail.unwrap().contains("kaf doctor -c f1/b"));
}

#[gpui::test]
fn a_failed_import_says_why_and_the_row_can_be_tried_again(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.click("found-f1-c");
    let id = m.jobs()[0].id;
    m.deliver(Event::Done(
        id,
        Err(Failure::error(
            "c was not found by f1 any more",
            vec!["Click Refresh in the provider's menu to discover again.".into()],
        )),
    ));
    let (title, kind, detail) = m.toast().unwrap();
    assert_eq!(title, "c was not found by f1 any more");
    assert_eq!(kind, Some(Notice::Error));
    assert!(detail.unwrap().contains("discover again"));
    m.click("found-f1-c");
    assert_eq!(m.jobs().len(), 1, "no longer busy");
}

#[gpui::test]
fn missing_credentials_are_asked_inline(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.click("found-f1-c");
    let id = m.jobs()[0].id;
    m.deliver(Event::NeedsCredentials {
        id,
        provider: "f1".into(),
        key: key("c"),
        path: "c".into(),
        missing: Missing::Password {
            mechanism: "SCRAM-SHA-256".into(),
        },
    });
    assert!(m.cx.debug_bounds("import-prompt").is_some());
    m.rig.view.read_with(m.cx, |app, _| {
        let p = app.manage.prompt.as_ref().unwrap();
        assert_eq!(p.fields.len(), 2, "username and password, nothing else");
    });
    m.click("prompt-import");
    assert!(m.jobs().is_empty(), "nothing typed");
    m.type_in(true, 0, "alice");
    m.type_in(true, 1, "s3cret");
    m.rig.view.read_with(m.cx, |app, cx| {
        let p = app.manage.prompt.as_ref().unwrap();
        assert_eq!(
            p.fields[1].text_input().unwrap().read(cx).shown_text(),
            "••••••"
        );
    });
    m.click("prompt-import");
    let jobs = m.jobs();
    assert_eq!(
        jobs[0].op,
        Op::Import {
            provider: "f1".into(),
            clusters: vec![key("c")],
            creds: EntryCredentials::Password {
                username: "alice".into(),
                password: "s3cret".into()
            },
        }
    );
    m.deliver(Event::Done(jobs[0].id, Ok(Done::default())));
    m.rig
        .view
        .read_with(m.cx, |app, _| assert!(app.manage.prompt.is_none()));
    // A provider that knows several users asks which one.
    m.click("found-f1-b");
    let id = m.jobs()[0].id;
    m.deliver(Event::NeedsCredentials {
        id,
        provider: "f1".into(),
        key: key("b"),
        path: "b".into(),
        missing: Missing::User {
            users: vec!["reader".into(), "admin".into()],
        },
    });
    m.click("user-reader");
    assert_eq!(
        m.ops(),
        vec![Op::Import {
            provider: "f1".into(),
            clusters: vec![key("b")],
            creds: EntryCredentials::User("reader".into()),
        }]
    );
}

#[gpui::test]
fn several_marked_import_at_once_and_import_all_takes_the_rest(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.click("mark-f1-b");
    m.click("mark-f1-c");
    m.click("import-marked");
    assert_eq!(
        m.ops(),
        vec![Op::Import {
            provider: "f1".into(),
            clusters: vec![key("b"), key("c")],
            creds: EntryCredentials::Auto,
        }]
    );
    m.deliver(found("f1", &["a", "b", "c", "d"]));
    m.rig.view.update_in(m.cx, |app, _, cx| {
        app.manage.importing.clear();
        cx.notify();
    });
    m.click("import-all-f1");
    assert_eq!(
        m.ops(),
        vec![Op::Import {
            provider: "f1".into(),
            clusters: vec![key("b"), key("c"), key("d")],
            creds: EntryCredentials::Auto,
        }]
    );
}

#[gpui::test]
fn keyboard_enter_imports_and_space_marks(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.cx.simulate_keystrokes(crate::platform_key("secondary-0"));
    m.rig.view.read_with(m.cx, |app, _| {
        assert_eq!(
            app.manage.sel.as_deref(),
            Some("c:local"),
            "starts on the current cluster"
        );
    });
    m.cx.simulate_keystrokes("up up up");
    m.cx.simulate_keystrokes("space");
    m.rig.view.read_with(m.cx, |app, _| {
        assert!(app.manage.marked.contains("f:f1:fake:b"));
        assert_eq!(app.manage.sel.as_deref(), Some("f:f1:fake:c"));
    });
    m.cx.simulate_keystrokes("enter");
    assert_eq!(
        m.ops(),
        vec![Op::Import {
            provider: "f1".into(),
            clusters: vec![key("c")],
            creds: EntryCredentials::Auto,
        }]
    );
    m.cx.simulate_keystrokes("r");
    assert_eq!(m.ops(), vec![Op::Discover { only: None }]);
    m.cx.simulate_keystrokes("shift-f10");
    assert!(
        m.cx.debug_bounds("menu-refresh").is_some(),
        "the provider's menu"
    );
    m.cx.simulate_keystrokes("escape a");
    assert_eq!(
        m.sheet_kind(),
        Some(super::clusters::SheetKind::Add { manual: true })
    );
}

#[gpui::test]
fn cluster_menu_edit_rename_read_only_sync_and_remove(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.right_click("cluster-f1/a");
    for s in [
        "menu-edit",
        "menu-rename",
        "menu-read-only",
        "menu-sync",
        "menu-remove",
    ] {
        assert!(m.cx.debug_bounds(s).is_some(), "{s}");
    }
    m.click("menu-read-only");
    assert_eq!(
        m.ops(),
        vec![Op::EditCluster {
            name: "f1/a".into(),
            edit: ClusterEdit {
                read_only: Some(true),
                ..Default::default()
            },
        }]
    );
    m.right_click("cluster-f1/a");
    m.click("menu-sync");
    assert_eq!(m.ops(), vec![Op::Sync(SyncTarget::Cluster("f1/a".into()))]);
    // A hand-written entry has nothing to sync from.
    m.right_click("cluster-local");
    assert!(m.cx.debug_bounds("menu-sync").is_none());
    m.cx.simulate_keystrokes("escape");

    m.right_click("cluster-f1/a");
    m.click("menu-edit");
    m.type_in(false, 1, "a2.example:9092");
    m.click("sheet-submit");
    let edit = m.jobs();
    assert_eq!(
        edit[0].op,
        Op::EditCluster {
            name: "f1/a".into(),
            edit: ClusterEdit {
                brokers: Some(vec!["a2.example:9092".into()]),
                ..Default::default()
            },
        }
    );
    m.deliver(Event::Done(edit[0].id, Ok(Done::default())));
    assert!(m.sheet_kind().is_none());

    // Rename the cluster on screen: the view follows it.
    m.click("cluster-f1/a");
    m.rig
        .view
        .read_with(m.cx, |app, _| assert_eq!(app.cluster, 1));
    m.right_click("cluster-f1/a");
    m.click("menu-rename");
    m.type_in(false, 0, "orders");
    m.click("sheet-submit");
    let rename = m.jobs();
    assert!(
        matches!(&rename[0].op, Op::EditCluster { name, edit } if name == "f1/a" && edit.name.as_deref() == Some("orders"))
    );
    m.deliver(Event::Config {
        config: Arc::new(Config::parse(&CONFIG.replace("name: f1/a", "name: orders")).unwrap()),
        reloaded: false,
    });
    m.deliver(Event::Done(rename[0].id, Ok(Done::default())));
    m.rig.view.read_with(m.cx, |app, _| {
        assert_eq!(app.clusters[2].name, "orders", "a new slot");
        assert!(app.removed[1], "the old name's slot is gone");
        assert_eq!(app.cluster, 2, "the current cluster follows the rename");
    });

    m.right_click("cluster-orders");
    m.click("menu-remove");
    m.type_in(false, 0, "order");
    m.click("sheet-submit");
    assert!(m.jobs().is_empty());
    assert_eq!(
        m.sheet_error().as_deref(),
        Some("Type orders exactly to confirm.")
    );
    m.type_in(false, 0, "orders");
    m.click("sheet-submit");
    assert_eq!(
        m.ops(),
        vec![Op::RemoveCluster {
            name: "orders".into()
        }]
    );
}

#[gpui::test]
fn provider_menu_refresh_log_in_edit_and_remove(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.click("provider-menu-f1");
    for s in [
        "menu-refresh",
        "menu-log-in",
        "menu-sync",
        "menu-edit-provider",
        "menu-remove-provider",
    ] {
        assert!(m.cx.debug_bounds(s).is_some(), "{s}");
    }
    m.click("menu-refresh");
    assert_eq!(
        m.ops(),
        vec![Op::Discover {
            only: Some("f1".into())
        }]
    );
    m.click("provider-menu-f1");
    m.click("menu-log-in");
    assert_eq!(m.ops(), vec![Op::Login { name: "f1".into() }]);
    m.click("provider-menu-f1");
    m.click("menu-sync");
    assert_eq!(m.ops(), vec![Op::Sync(SyncTarget::Provider("f1".into()))]);

    m.click("provider-menu-f1");
    m.click("menu-edit-provider");
    m.rig.view.read_with(m.cx, |app, cx| {
        let s = app.manage.sheet.as_ref().unwrap();
        assert_eq!(s.fields[1].text(cx), r#"{"clusters":["a","b","c"]}"#);
    });
    m.type_in(false, 0, "f9");
    m.type_in(false, 1, "{clusters: [z]}");
    m.click("sheet-submit");
    let op = m.ops().remove(0);
    let Op::EditProvider {
        name,
        new_name,
        settings,
    } = op
    else {
        panic!("{op:?}")
    };
    assert_eq!((name.as_str(), new_name.as_str()), ("f1", "f9"));
    assert_eq!(
        serde_yaml_ng::to_string(&settings).unwrap(),
        "clusters:\n- z\n"
    );
    m.rig.view.update_in(m.cx, |app, _, _| {
        app.manage.sheet.as_mut().unwrap().busy = None
    });
    m.rig
        .view
        .update_in(m.cx, |app, w, cx| app.close_sheet(w, cx));

    m.click("provider-menu-f1");
    m.click("menu-remove-provider");
    m.type_in(false, 0, "f1");
    m.click("sheet-submit");
    assert_eq!(
        m.ops(),
        vec![Op::RemoveProvider {
            name: "f1".into(),
            with_clusters: false,
        }],
        "clusters stay by default"
    );
    // The current kube context is no configured provider: refresh only.
    m.rig.view.update_in(m.cx, |app, _, cx| {
        app.manage.sheet = None;
        cx.notify();
    });
    m.click("provider-menu-kind-dev");
    assert!(m.cx.debug_bounds("menu-refresh").is_some());
    assert!(m.cx.debug_bounds("menu-edit-provider").is_none());
}

#[gpui::test]
fn suggestions_are_per_platform_and_contact_only_the_selected_identity(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    let context = |name: &str| Suggestion {
        type_id: "k8s".into(),
        current: name == "two",
        settings: serde_yaml_ng::from_str(&format!("context: {name}")).unwrap(),
        ..suggestion(name)
    };
    let org = |name: &str| Suggestion {
        type_id: "redpanda-cloud".into(),
        origin: "rpk",
        label: "Example".into(),
        settings: serde_yaml_ng::from_str(&format!("org-id: {name}")).unwrap(),
        ..suggestion(name)
    };
    let identities = vec![context("one"), context("two"), org("east"), org("west")];
    let sidebar = m.items();
    assert_eq!(m.ops(), [Op::Discover { only: None }]);
    m.click("add-cluster");
    assert!(
        m.jobs().is_empty(),
        "opening + does not read local identities"
    );
    m.click("tab-provider");
    assert_eq!(m.ops(), [Op::Suggest]);
    m.deliver(Event::Suggestions(identities.clone(), vec![]));
    assert_eq!(m.items(), sidebar, "no suggestions in the sidebar");
    m.click("sheet-suggestion-k8s");
    assert!(m.bounds("discovery").left() >= px(SIDEBAR_W - 1.));
    assert!(m.cx.debug_bounds("sheet").is_none());
    assert!(m.jobs().is_empty());
    m.click("save-provider");
    assert!(m.jobs().is_empty());
    m.type_in(false, 1, "orders");
    m.click("dropdown-Kinds");
    m.click("option-Kinds-1");
    m.click("option-Kinds-2");
    m.cx.simulate_keystrokes("escape");
    m.click("test");
    let job = m.jobs().remove(0);
    let Op::PreviewProvider { name, settings, .. } = job.op else {
        panic!()
    };
    assert_eq!(name.as_deref(), Some("two"));
    assert_eq!(settings["context"], "two");
    assert_eq!(settings["namespaces"][0], "orders");
    assert_eq!(settings["kinds"][0], "strimzi");
    assert_eq!(settings["kinds"][1], "redpanda");
    m.click("discovery-cancel");
    m.click("add-cluster");
    m.click("tab-provider");
    assert_eq!(m.ops(), [Op::Suggest]);
    m.deliver(Event::Suggestions(identities, vec![]));
    m.click("sheet-suggestion-redpanda-cloud");
    m.deliver(Event::Tested(
        job.id,
        Ok(Tested::Provider {
            name: "two".into(),
            found: Found::default(),
        }),
    ));
    assert!(m.cx.debug_bounds("test-result").is_none());
    m.click("dropdown-Organization");
    m.click("option-Organization-1");
    m.click("test");
    let job = m.jobs().remove(0);
    assert!(matches!(&job.op, Op::PreviewProvider{ settings, .. } if settings["org-id"] == "west"));
    m.deliver(Event::Tested(
        job.id,
        Err(Failure::error("login expired", vec![])),
    ));
    assert!(m.cx.debug_bounds("test-result").is_some());
    m.click("save-provider");
    assert!(m.jobs().is_empty());
    m.cx.simulate_keystrokes("escape");
    assert!(m.sheet_kind().is_none());
}

#[gpui::test]
fn dropdowns_and_test_use_the_current_manual_draft(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.jobs();
    m.click("add-cluster");
    m.click("test");
    assert!(m.sheet_error().is_some());
    assert!(m.jobs().is_empty());
    m.type_in(false, 0, "staging");
    m.type_in(false, 1, "example:9093");
    m.click("dropdown-Security");
    m.click("option-Security-4");
    m.cx.simulate_keystrokes("tab enter down down enter");
    assert!(m.jobs().is_empty(), "selecting does not submit");
    m.type_in(false, 4, "alice");
    m.type_in(false, 5, "test-password");
    m.click("test");
    let job = m.jobs().remove(0);
    let Op::TestCluster(spec) = job.op else {
        panic!()
    };
    assert_eq!(spec.security_protocol.as_deref(), Some("SASL_SSL"));
    assert_eq!(spec.mechanism.as_deref(), Some("SCRAM-SHA-256"));
    m.click("sheet-submit");
    assert!(m.jobs().is_empty());
    m.type_in(false, 1, "new:9093");
    m.deliver(Event::Tested(job.id, Ok(Tested::Cluster("old".into()))));
    assert!(m.cx.debug_bounds("test-result").is_none());
    m.click("test");
    let job = m.jobs().remove(0);
    m.deliver(Event::Tested(
        job.id,
        Ok(Tested::Cluster("2 brokers".into())),
    ));
    assert!(m.cx.debug_bounds("test-result").is_some());
    m.click("dropdown-Mechanism");
    m.click("option-Mechanism-3");
    assert!(m.cx.debug_bounds("test-result").is_none());
    m.click("sheet-submit");
    assert!(
        matches!(&m.ops()[..], [Op::AddCluster(s)] if s.brokers == ["new:9093"] && s.mechanism.as_deref() == Some("SCRAM-SHA-512"))
    );
}

#[gpui::test]
fn plus_adds_a_suggested_provider_or_a_cluster_by_hand(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.click("add-cluster");
    m.click("tab-provider");
    assert_eq!(m.ops(), [Op::Suggest]);
    // Another identity of an existing type is accessible from + only.
    m.deliver(Event::Suggestions(vec![suggestion("staging")], Vec::new()));
    assert!(!m.items().contains(&Item::Suggested));
    m.click("sheet-suggestion-fake");
    assert!(m.cx.debug_bounds("discovery").is_some());
    assert!(m.ops().is_empty());
    m.click("test");
    assert!(
        matches!(&m.ops()[..], [Op::PreviewProvider { type_id, name: Some(n), .. }] if type_id == "fake" && n == "staging")
    );
    m.click("discovery-cancel");
    m.click("add-cluster");
    m.click("tab-provider");
    assert_eq!(m.ops(), [Op::Suggest]);
    assert_eq!(
        m.sheet_kind(),
        Some(super::clusters::SheetKind::Add { manual: false })
    );
    m.type_in(false, 1, "prod-eu");
    m.type_in(false, 2, "kafka");
    m.click("test");
    let job = m.jobs().remove(0);
    assert!(
        matches!(job.op, Op::PreviewProvider { type_id, settings, .. }
        if type_id == "k8s" && settings["context"] == "prod-eu" && settings["namespaces"][0] == "kafka")
    );
    m.deliver(Event::Tested(
        job.id,
        Ok(Tested::Provider {
            name: "prod-eu".into(),
            found: Found::default(),
        }),
    ));
    assert!(m.cx.debug_bounds("test-result").is_some());
    m.type_in(false, 2, "orders");
    assert!(m.cx.debug_bounds("test-result").is_none());
    m.click("sheet-submit");
    let op = m.ops().remove(0);
    let Op::AddProvider {
        type_id,
        name,
        settings,
    } = op
    else {
        panic!("{op:?}")
    };
    assert_eq!((type_id.as_str(), name), ("k8s", None));
    assert_eq!(
        serde_yaml_ng::to_string(&settings).unwrap(),
        "context: prod-eu\nnamespaces:\n- orders\n"
    );
    m.rig.view.update_in(m.cx, |app, _, _| {
        app.manage.sheet.as_mut().unwrap().busy = None
    });
    m.click("tab-manual");
    m.type_in(false, 0, "staging");
    m.type_in(false, 1, "staging");
    m.click("sheet-submit");
    assert!(m.sheet_error().unwrap().contains("HOST:PORT"));
    m.type_in(false, 1, "staging:9092");
    m.click("sheet-check");
    m.click("sheet-submit");
    let op = m.ops().remove(0);
    let Op::AddCluster(spec) = op else {
        panic!("{op:?}")
    };
    assert_eq!(spec.name, "staging");
    assert_eq!(spec.brokers, vec!["staging:9092".to_string()]);
    assert!(spec.read_only);
}

#[gpui::test]
fn a_changed_config_file_reloads_the_sidebar(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.rig.drain_raw();
    let text = "providers:\n  - {name: f1, type: fake, clusters: [a, b, c]}\n  - {name: f2, type: fake}\nclusters:\n  - {name: local, brokers: ['localhost:19092']}\n  - {name: ext, brokers: ['ext:9092']}\n";
    m.deliver(Event::Config {
        config: Arc::new(Config::parse(text).unwrap()),
        reloaded: true,
    });
    let cmds = m.rig.drain_raw();
    assert!(
        matches!(
            &cmds[..],
            [
                Cmd::AddCluster { slot: 2, .. },
                Cmd::Probe(2),
                Cmd::AddCluster { slot: 3, .. },
                Cmd::Probe(3),
                Cmd::DropCluster(0),
                Cmd::DropCluster(1),
            ]
        ),
        "{cmds:?}"
    );
    m.rig.view.read_with(m.cx, |app, _| {
        assert_eq!(app.clusters[2].detail, "localhost:19092");
        assert!(app.removed[0] && app.removed[1], "the old local and f1/a");
        assert_eq!(app.clusters[3].name, "ext");
        assert_eq!(app.cluster, 2, "the current cluster follows its entry");
        assert!(
            matches!(app.statuses[2], Status::Connecting),
            "reconnecting"
        );
    });
    assert!(!m.items().contains(&Item::Cluster(0)) && !m.items().contains(&Item::Cluster(1)));
    assert!(
        m.items().contains(&Item::Found("f1".into(), 0)),
        "a is not imported any more"
    );
    assert_eq!(m.toast().unwrap().0, "The config file changed; reloaded it");
    assert_eq!(
        m.ops(),
        vec![Op::Discover { only: None }],
        "providers changed"
    );
    // The current entry leaving the config moves to another one.
    m.deliver(Event::Config {
        config: Arc::new(
            Config::parse("clusters:\n  - {name: ext, brokers: ['ext:9092']}\n").unwrap(),
        ),
        reloaded: true,
    });
    m.rig
        .view
        .read_with(m.cx, |app, _| assert_eq!(app.cluster, 3));
    m.deliver(Event::ConfigInvalid("expected a mapping".into()));
    let (title, kind, detail) = m.toast().unwrap();
    assert_eq!(
        (title.as_str(), kind),
        ("The config file is invalid now", Some(Notice::Error))
    );
    assert!(detail.unwrap().contains("keeps the last valid one"));
}

#[gpui::test]
fn answers_for_an_edited_entry_never_reach_it(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.rig.view.update_in(m.cx, |app, _, cx| {
        app.handle(
            Msg::Status {
                cluster: 0,
                status: Status::Ok {
                    brokers: 1,
                    latency_ms: 1,
                },
            },
            cx,
        )
    });
    m.rig.drain_raw();
    m.deliver(Event::Config {
        config: Arc::new(Config::parse(&CONFIG.replace("localhost:9092", "other:9092")).unwrap()),
        reloaded: true,
    });
    // The old entry's probe, topic list and groups arrive late.
    m.rig.view.update_in(m.cx, |app, _, cx| {
        assert_eq!(app.cluster, 2);
        app.handle(
            Msg::Status {
                cluster: 0,
                status: Status::Ok {
                    brokers: 3,
                    latency_ms: 1,
                },
            },
            cx,
        );
        app.handle(
            Msg::Topics {
                cluster: 0,
                result: Ok(vec![TopicRow {
                    name: "old-topic".into(),
                    partitions: 1,
                    replicas: 1,
                    records: None,
                    rate: None,
                    spark: [0; 12],
                }]),
                elapsed: Duration::ZERO,
            },
            cx,
        );
        app.handle(
            Msg::Groups {
                cluster: 0,
                result: Ok(GroupsSnapshot::default()),
            },
            cx,
        );
        assert!(app.topics.is_empty() && app.topics_loading);
        assert!(app.groups.snapshot.is_none());
        assert!(matches!(app.statuses[2], Status::Connecting));
    });
    let cmds = m.rig.drain_raw();
    assert!(
        !cmds.iter().any(|c| matches!(c, Cmd::ListTopics(_))),
        "no topic list before the new entry connects: {cmds:?}"
    );
}

#[gpui::test]
fn a_file_that_repeats_a_new_name_gets_one_slot(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    let mut text = CONFIG.to_string();
    for _ in 0..2 {
        text.push_str("  - {name: x, brokers: ['x:9092']}\n");
    }
    m.deliver(Event::Config {
        config: Arc::new(Config::parse(&text).unwrap()),
        reloaded: true,
    });
    m.rig.view.read_with(m.cx, |app, _| {
        let xs = (0..app.clusters.len())
            .filter(|&i| !app.removed[i] && app.clusters[i].name == "x")
            .count();
        assert_eq!(xs, 1);
        assert_eq!(app.clusters.len(), 3);
    });
    // The current entry leaving the file without a rename: the first one left shows.
    m.rig
        .view
        .update_in(m.cx, |app, w, cx| app.select_cluster(2, w, cx));
    m.deliver(Event::Config {
        config: Arc::new(Config::parse(CONFIG).unwrap()),
        reloaded: true,
    });
    m.rig.view.read_with(m.cx, |app, _| {
        assert_eq!((app.cluster, app.removed[2]), (0, true))
    });
}

#[gpui::test]
fn an_edited_cluster_keeps_its_place_in_the_list(cx: &mut TestAppContext) {
    let text = "clusters:\n  - {name: a, brokers: ['a:9092']}\n  - {name: b, brokers: ['b:9092']}\n  - {name: c, brokers: ['c:9092']}\n";
    let mut m = managed(cx, text);
    assert_eq!(
        m.items(),
        vec![Item::Cluster(0), Item::Cluster(1), Item::Cluster(2)]
    );
    m.deliver(Event::Config {
        config: Arc::new(Config::parse(&text.replace("a:9092", "a2:9092")).unwrap()),
        reloaded: false,
    });
    assert_eq!(
        m.items(),
        vec![Item::Cluster(3), Item::Cluster(1), Item::Cluster(2)],
        "a's new slot shows where a was"
    );
    // A name the file repeats sits where it first appears.
    let mut twice = text.replace("a:9092", "a2:9092");
    twice.push_str("  - {name: a, brokers: ['a2:9092']}\n");
    m.deliver(Event::Config {
        config: Arc::new(Config::parse(&twice).unwrap()),
        reloaded: false,
    });
    assert_eq!(
        m.items(),
        vec![Item::Cluster(3), Item::Cluster(1), Item::Cluster(2)]
    );
}

#[gpui::test]
fn a_browser_login_shows_its_code_until_the_login_ends(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.click("provider-menu-f1");
    m.click("menu-log-in");
    let id = m.jobs().last().unwrap().id;
    m.deliver(Event::LoginPending {
        provider: "f1".into(),
        url: "https://login.example/device".into(),
        code: "ABCD-EFGH".into(),
    });
    assert!(matches!(
        m.sheet_kind(),
        Some(super::clusters::SheetKind::Login { code, .. }) if code == "ABCD-EFGH"
    ));
    assert_eq!(
        m.cx.opened_url().as_deref(),
        Some("https://login.example/device")
    );
    m.click("copy-code");
    let copied =
        m.cx.update(|_, cx| cx.read_from_clipboard().and_then(|c| c.text()));
    assert_eq!(copied.as_deref(), Some("ABCD-EFGH"));
    m.deliver(Event::Done(
        id,
        Ok(Done {
            message: "Logged in to f1".into(),
            ..Default::default()
        }),
    ));
    assert!(m.sheet_kind().is_none());
    assert_eq!(m.toast().unwrap().0, "Logged in to f1");
}

#[gpui::test]
fn a_refused_change_stays_in_its_sheet_with_the_reason(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.right_click("cluster-f1/a");
    m.click("menu-edit");
    m.type_in(false, 1, "a2.example:9092");
    m.click("sheet-submit");
    let id = m.jobs()[0].id;
    m.deliver(Event::Done(
        id,
        Err(Failure::error(
            "the config file changed since it was read",
            vec!["kaf desktop reloaded it: check the change and try again.".into()],
        )),
    ));
    m.rig.view.read_with(m.cx, |app, cx| {
        let s = app.manage.sheet.as_ref().expect("the sheet stays");
        assert!(s.busy.is_none());
        let (e, hints) = s.error.as_ref().unwrap();
        assert_eq!(e, "the config file changed since it was read");
        assert!(hints[0].contains("try again"));
        assert_eq!(
            s.fields[1].text(cx),
            "a2.example:9092",
            "what was typed stays"
        );
    });
    assert!(m.toast().is_none(), "said in the sheet, not as a toast");
}

#[gpui::test]
fn wrong_credentials_are_said_in_the_prompt(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.click("found-f1-c");
    let id = m.jobs()[0].id;
    m.deliver(Event::NeedsCredentials {
        id,
        provider: "f1".into(),
        key: key("c"),
        path: "c".into(),
        missing: Missing::Password {
            mechanism: "SCRAM-SHA-256".into(),
        },
    });
    m.type_in(true, 0, "alice");
    m.type_in(true, 1, "wrong");
    m.click("prompt-import");
    let id = m.jobs()[0].id;
    m.deliver(Event::Done(
        id,
        Err(Failure::error(
            "the keychain refused the password",
            vec!["Use env:VAR instead.".into()],
        )),
    ));
    m.rig.view.read_with(m.cx, |app, _| {
        let p = app.manage.prompt.as_ref().expect("the prompt stays");
        assert!(p.busy.is_none());
        assert_eq!(
            p.error.as_deref(),
            Some("the keychain refused the password Use env:VAR instead.")
        );
    });
    assert!(m.toast().is_none());
}

#[gpui::test]
fn a_forbidden_discovery_offers_to_edit_the_provider(cx: &mut TestAppContext) {
    let mut m = managed(cx, CONFIG);
    m.discovered();
    m.jobs();
    m.deliver(Event::Discovered(
        "f1".into(),
        Err(Failure::error(
            "pods is forbidden: User \"dev\" cannot list",
            vec!["The login may not list clusters; check its permissions.".into()],
        )),
    ));
    m.click("note-action-f1");
    assert!(matches!(
        m.sheet_kind(),
        Some(super::clusters::SheetKind::EditProvider { name, .. }) if name == "f1"
    ));
}

// ---- the real manager -------------------------------------------------------

/// A provider type standing in for any platform: `clusters:` lists what it
/// finds; ids starting with `needs` need a password, `fail:` fails discovery.
struct Fake;

struct FakeProvider {
    name: String,
    settings: serde_yaml_ng::Mapping,
}

impl ProviderType for Fake {
    fn id(&self) -> &'static str {
        "fake"
    }
    fn caps(&self) -> Caps {
        Caps::DISCOVER | Caps::REFRESH
    }
    fn open(&self, cfg: &ProviderConfig) -> provider::Result<Box<dyn Provider>> {
        Ok(Box::new(FakeProvider {
            name: cfg.name.clone(),
            settings: cfg.settings.clone(),
        }))
    }
    fn setup(&self, how: SetupInput) -> provider::Result<Box<dyn LoginFlow>> {
        Ok(Box::new(Delegated(ProviderConfig {
            name: how.name.unwrap_or_else(|| "fake".into()),
            type_id: "fake".into(),
            settings: how.settings,
        })))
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
            login: Some(Login::Delegated),
            expires_at: None,
        }
    }
    fn status(&self) -> BoxFuture<'_, provider::Result<ProviderStatus>> {
        unimplemented!()
    }
    fn discover(&self) -> BoxFuture<'_, provider::Result<Discovery>> {
        Box::pin(async move {
            if let Some(f) = self.settings.get("fail").and_then(|v| v.as_str()) {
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
                clusters: ids.iter().map(|id| discovered(&self.name, id)).collect(),
                warnings: Vec::new(),
            })
        })
    }
    fn entry(&self, d: &Discovered, choice: &EntryChoice) -> provider::Result<Entry> {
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
            let EntryCredentials::Password { username, password } = &choice.credentials else {
                return Err(ProviderError::Credentials {
                    message: "no user".into(),
                    missing: Missing::Password {
                        mechanism: "SCRAM-SHA-256".into(),
                    },
                });
            };
            cluster.security_protocol = "SASL_PLAINTEXT".into();
            cluster.sasl = Some(Sasl {
                mechanism: "SCRAM-SHA-256".into(),
                username: username.clone(),
                password: password.clone(),
                ..Default::default()
            });
        }
        Ok(Entry {
            cluster,
            notes: Vec::new(),
        })
    }
    fn refresh<'a>(&'a self, _: &'a Cluster) -> BoxFuture<'a, provider::Result<Refresh>> {
        Box::pin(async { Ok(Refresh::Unchanged) })
    }
    fn credentials(&self) -> Option<Arc<dyn TokenSource>> {
        None
    }
}

struct LocalLogin;

impl Local for LocalLogin {
    fn kube(&self) -> kaf_k8s::KubeContexts {
        panic!("desktop discovery must not load the implicit kube context");
    }
    fn suggestions(&self, _: &Config) -> Suggestions {
        Suggestions {
            items: vec![suggestion("staging")],
            warnings: vec![],
        }
    }
}

struct Reachable;

impl Check for Reachable {
    fn check(
        &self,
        _: std::sync::Arc<kaf_core::config::Config>,
        _: Cluster,
    ) -> BoxFuture<'static, Result<String, String>> {
        Box::pin(async { Ok("1 broker, 0 topics".into()) })
    }
}

struct Live<'a> {
    m: Managed<'a>,
    rt: tokio::runtime::Runtime,
    events: UnboundedReceiver<Event>,
    at: ConfigPath,
    _dir: tempfile::TempDir,
}

fn live<'a>(cx: &'a mut TestAppContext, text: &str) -> Live<'a> {
    let dir = tempfile::tempdir().unwrap();
    let at = ConfigPath {
        path: dir.path().join("config"),
        explicit: true,
    };
    std::fs::write(&at.path, text).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let env = kaf_core::manage::Env {
        at: at.clone(),
        registry: Arc::new(Registry::new(vec![Box::new(Fake)])),
        local: Arc::new(LocalLogin),
        check: Arc::new(Reachable),
        probe: None,
        secret_store: SecretStore::Inline,
        discover_timeout: Duration::from_secs(20),
        words: crate::source::WORDS,
        auto_detect_local: false,
        before_check: None,
    };
    let config = Arc::new(Config::parse(text).unwrap());
    let (tx, events) = unbounded_channel();
    let manager = kaf_core::manage::Manager::spawn(rt.handle(), env, config.clone(), tx);
    let clusters = config_clusters(&config).iter().map(entry_of).collect();
    let link = ManageLink {
        config,
        jobs: manager.jobs(),
        events: None,
        manager: Some(manager),
    };
    let initial = Initial {
        cluster: Some("local".into()),
        ..Default::default()
    };
    let (rig, cx) = setup_backend(cx, clusters, Some(link), initial, Bench::None);
    let (_, jobs) = unbounded_channel();
    Live {
        m: Managed { rig, jobs, cx },
        rt,
        events,
        at,
        _dir: dir,
    }
}

impl Live<'_> {
    /// Delivers the manager's events to the app until (and with) one that
    /// `stop` matches.
    fn until(&mut self, stop: impl Fn(&Event) -> bool) {
        loop {
            let e = self
                .rt
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(30), self.events.recv()).await
                })
                .expect("the manager answered in time")
                .expect("the manager runs");
            let done = stop(&e);
            self.m.deliver(e);
            if done {
                return;
            }
        }
    }

    /// Delivers events until the app is as `done` wants it.
    fn until_app(&mut self, done: impl Fn(&KafApp) -> bool) {
        while !self.m.rig.view.read_with(self.m.cx, |app, _| done(app)) {
            self.until(|_| true);
        }
    }

    fn file(&self) -> Config {
        Config::load(&self.at).unwrap()
    }
}

#[gpui::test]
fn tests_leave_the_file_untouched_until_add_and_import(cx: &mut TestAppContext) {
    let text = "clusters:\n  - {name: local, brokers: ['localhost:9092']}\n";
    let mut l = live(cx, text);
    l.until(|e| matches!(e, Event::Providers(..)));
    assert_eq!(l.m.items(), [Item::Cluster(0)]);
    l.m.click("add-cluster");
    l.m.type_in(false, 0, "manual");
    l.m.type_in(false, 1, "example:9092");
    l.m.cx.simulate_keystrokes("enter");
    l.until(|e| matches!(e, Event::Tested(_, Ok(Tested::Cluster(_)))));
    assert!(l.m.cx.debug_bounds("test-result").is_some());
    assert_eq!(std::fs::read_to_string(&l.at.path).unwrap(), text);

    l.m.click("tab-provider");
    l.until(|e| matches!(e, Event::Suggestions(..)));
    l.m.click("sheet-suggestion-fake");
    l.m.click("test");
    l.until(|e| matches!(e, Event::Tested(_, Ok(Tested::Provider { .. }))));
    assert!(l.m.cx.debug_bounds("test-result").is_some());
    assert_eq!(l.m.items(), [Item::Cluster(0)]);
    assert_eq!(std::fs::read_to_string(&l.at.path).unwrap(), text);

    l.m.click("save-provider");
    l.until(|e| {
        assert!(!matches!(e, Event::Discovering(_)), "reused the preview");
        matches!(e, Event::Done(..))
    });
    assert!(l.file().provider("staging").is_some());
    assert!(l.file().cluster("staging/x").is_none());
    assert!(l.m.sheet_kind().is_none());
    l.m.click("found-staging-x");
    l.until(|e| matches!(e, Event::Done(..)));
    assert!(l.file().cluster("staging/x").is_some());
}

#[gpui::test]
fn the_real_manager_discovers_imports_asks_and_follows_the_file(cx: &mut TestAppContext) {
    let mut l = live(
        cx,
        "providers:\n  - {name: f1, type: fake, clusters: [a, needs-b]}\n  - {name: f2, type: fake, fail: 'pods is forbidden'}\nclusters:\n  - {name: local, brokers: ['localhost:9092']}\n",
    );
    l.until_app(|app| {
        let d = &app.manage.list.discovery;
        ["f1", "f2"]
            .iter()
            .all(|p| d.get(*p).is_some_and(|d| d.result.is_some()))
    });
    let items = l.m.items();
    assert!(items.contains(&Item::Found("f1".into(), 0)), "{items:?}");
    assert!(items.contains(&Item::Note("f2".into())));

    l.m.click("found-f1-a");
    l.until(|e| matches!(e, Event::Done(..)));
    assert!(l.file().cluster("f1/a").is_some(), "saved");
    assert!(
        l.m.items()
            .iter()
            .any(|i| matches!(i, Item::Cluster(c) if *c == 1))
    );
    l.until(|e| matches!(e, Event::Checked { .. }));
    assert_eq!(l.m.toast().unwrap().1, Some(Notice::Done));

    l.m.click("found-f1-needs-b");
    l.until(|e| matches!(e, Event::NeedsCredentials { .. }));
    l.m.type_in(true, 0, "alice");
    l.m.type_in(true, 1, "pw");
    l.m.click("prompt-import");
    l.until(|e| matches!(e, Event::Done(..)));
    let saved = l.file();
    let sasl = saved.cluster("f1/needs-b").unwrap().sasl.as_ref().unwrap();
    assert_eq!(sasl.username, "alice");

    // Another process adds a cluster: the sidebar follows.
    let mut other = l.file();
    other.clusters.push(Cluster {
        name: "ext".into(),
        brokers: vec!["ext:9092".into()],
        ..Default::default()
    });
    other.save(&l.at).unwrap();
    l.until(|e| matches!(e, Event::Config { reloaded: true, .. }));
    l.m.rig.view.read_with(l.m.cx, |app, _| {
        assert!(app.clusters.iter().any(|c| c.name == "ext"));
    });
}
