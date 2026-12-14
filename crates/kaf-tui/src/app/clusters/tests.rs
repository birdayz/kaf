use std::time::Instant;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use kaf_core::provider::Missing;
use kaf_design::{ColorDepth, ThemeKind};

use super::*;
use crate::app::{Init, Page};
use crate::demo::Demo;
use crate::form::FormKind;
use crate::manage::{ClusterEdit, Found};
use crate::source::{Envelope, Update};
use crate::theme::Styles;
use kaf_core::manage::view::DISCOVERY_TTL;

const CONFIG: &str = "current-cluster: local\nproviders:\n  - {name: prod-k8s, type: k8s, context: prod-eu-k8s}\nclusters:\n  - {name: local, brokers: ['localhost:9092']}\n  - name: k8s-dev\n    brokers: ['my-cluster-kafka-bootstrap.kafka:9092']\n    via: 'k8s://kind-dev/kafka'\n    source: {provider: kind-dev, id: kafka/my-cluster, kind: strimzi}\n";

/// A live (not demo) app on CONFIG, at a fixed clock.
fn app() -> App {
    let config = Arc::new(Config::parse(CONFIG).unwrap());
    let mut a = App::new(Init {
        styles: Styles::new(ThemeKind::Dark, ColorDepth::TrueColor),
        demo: false,
        clusters: crate::cluster_rows(&config),
        cluster: "local".into(),
        now: Instant::now(),
    });
    a.config = Some(config);
    a.rebuild();
    a
}

fn ev(a: &mut App, e: Event) -> Vec<Effect> {
    a.apply(Envelope {
        epoch: 0,
        update: Update::Manage(e),
    })
}

fn key(a: &mut App, code: KeyCode) -> Vec<Effect> {
    a.on_key(KeyEvent::new(code, KeyModifiers::NONE))
}

fn typed(a: &mut App, s: &str) {
    for c in s.chars() {
        key(a, KeyCode::Char(c));
    }
}

fn ctrl_s(a: &mut App) -> Vec<Effect> {
    a.on_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL))
}

fn jobs(effects: &[Effect]) -> Vec<Job> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Manage(j) => Some(j.clone()),
            _ => None,
        })
        .collect()
}

/// The demo's providers, suggestion and discovery results, as a manager sends them.
fn discovered(a: &mut App) {
    let effects = a.run(super::super::Action::Tab(Tab::Clusters));
    for j in jobs(&effects) {
        for e in Demo::manage(&j) {
            ev(a, e);
        }
    }
}

fn keys(a: &App) -> Vec<String> {
    a.manage.items.iter().map(|it| a.item_key(it)).collect()
}

fn select(a: &mut App, key: &str) {
    a.list(ListId::Clusters).key = Some(key.into());
}

fn form(a: &App) -> &Form {
    match &a.overlay {
        Some(Overlay::Form(f)) => f,
        other => panic!("no form: {other:?}"),
    }
}

fn toasts(a: &App) -> Vec<String> {
    a.toasts.iter().map(|t| t.text.clone()).collect()
}

#[test]
fn plain_configs_stay_a_flat_list() {
    let config =
        Config::parse("clusters: [{name: a, brokers: ['x:1']}, {name: b, brokers: ['y:1']}]")
            .unwrap();
    let a = App::new(Init {
        styles: Styles::new(ThemeKind::Dark, ColorDepth::TrueColor),
        demo: false,
        clusters: crate::cluster_rows(&config),
        cluster: "a".into(),
        now: Instant::now(),
    });
    assert_eq!(keys(&a), ["c:a", "c:b"]);
}

#[test]
fn clusters_are_grouped_like_kaf_clusters_ls() {
    let mut a = app();
    // Before discovery: imported entries under their source, the rest under Configured.
    assert_eq!(keys(&a), ["g:kind-dev", "c:k8s-dev", "g:", "c:local"]);
    discovered(&mut a);
    assert_eq!(
        keys(&a),
        [
            "s",
            "s:k8s:staging-eks",
            "g:prod-k8s",
            "n:prod-k8s",
            "g:kind-dev",
            "c:k8s-dev",
            "f:kind-dev:redpanda:redpanda/rp",
            "f:kind-dev:strimzi:analytics/events",
            "f:kind-dev:service:default/kafka",
            "g:",
            "c:local",
        ],
        "configured providers first, then kube contexts, then hand-written entries; kafka/my-cluster is imported already"
    );
}

#[test]
fn discovery_starts_when_the_view_opens_and_is_cached() {
    let mut a = app();
    let first = jobs(&a.run(super::super::Action::Tab(Tab::Clusters)));
    assert_eq!(
        first,
        [Job {
            id: 0,
            op: Op::Discover { only: None }
        }]
    );
    a.run(super::super::Action::Tab(Tab::Topics));
    assert!(
        jobs(&a.run(super::super::Action::Tab(Tab::Clusters))).is_empty(),
        "cached"
    );
    let r = jobs(&key(&mut a, KeyCode::Char('r')));
    assert_eq!(r.len(), 1, "r discovers again");
    a.tick(a.now + DISCOVERY_TTL + Duration::from_secs(1));
    a.run(super::super::Action::Tab(Tab::Topics));
    assert_eq!(
        jobs(&a.run(super::super::Action::Tab(Tab::Clusters))).len(),
        1,
        "stale"
    );
}

#[test]
fn no_spinner_for_fast_discovery() {
    let mut a = app();
    let t0 = a.now;
    ev(&mut a, Event::Providers(Demo::providers()));
    ev(&mut a, Event::Discovering("kind-dev".into()));
    a.tick(t0 + Duration::from_millis(100));
    assert!(!a.manage.discovering(a.now, crate::app::SPINNER_DELAY));
    a.tick(t0 + Duration::from_millis(150));
    assert!(a.manage.discovery["kind-dev"].slow(a.now, crate::app::SPINNER_DELAY));
    assert!(a.animating(), "the spinner animates");
    ev(
        &mut a,
        Event::Discovered(
            "kind-dev".into(),
            Ok(Found {
                clusters: Demo::discovered(),
                warnings: vec![],
            }),
        ),
    );
    assert!(!a.manage.discovering(a.now, crate::app::SPINNER_DELAY));
    // A new run keeps showing the last result until it answers.
    ev(&mut a, Event::Discovering("kind-dev".into()));
    assert!(keys(&a).contains(&"f:kind-dev:redpanda:redpanda/rp".to_string()));
}

#[test]
fn discovery_errors_show_in_place_with_what_to_do() {
    let mut a = app();
    discovered(&mut a);
    let i = keys(&a).iter().position(|k| k == "n:prod-k8s").unwrap();
    assert_eq!(a.manage.items[i], ClusterItem::Note("prod-k8s".into()));
    let Some(Some(Err(f))) = a
        .manage
        .discovery
        .get("prod-k8s")
        .map(|d| d.result.as_ref())
    else {
        panic!()
    };
    assert!(f.message.contains("forbidden") && f.hints[0].contains("namespaces"));
    // Enter on the provider discovers it again.
    select(&mut a, "g:prod-k8s");
    let j = jobs(&key(&mut a, KeyCode::Enter));
    assert_eq!(
        j[0].op,
        Op::Discover {
            only: Some("prod-k8s".into())
        }
    );
}

#[test]
fn enter_imports_a_discovered_cluster() {
    let mut a = app();
    discovered(&mut a);
    select(&mut a, "f:kind-dev:redpanda:redpanda/rp");
    assert_eq!(a.hints()[0], ("enter", "import"));
    let j = jobs(&key(&mut a, KeyCode::Enter));
    let [Job { id, op }] = &j[..] else {
        panic!("{j:?}")
    };
    assert_eq!(
        *op,
        Op::Import {
            provider: "kind-dev".into(),
            clusters: vec![DiscKey {
                kind: "redpanda".into(),
                id: "redpanda/rp".into()
            }],
            creds: EntryCredentials::Auto,
        }
    );
    assert!(a.manage.busy("f:kind-dev:redpanda:redpanda/rp"));
    assert!(
        jobs(&key(&mut a, KeyCode::Enter)).is_empty(),
        "not twice while it runs"
    );
    ev(
        &mut a,
        Event::Done(
            *id,
            Ok(Done {
                message: "Imported k8s/redpanda/rp".into(),
                select: Some("k8s/redpanda/rp".into()),
                ..Default::default()
            }),
        ),
    );
    assert!(!a.manage.busy("f:kind-dev:redpanda:redpanda/rp"));
    assert_eq!(toasts(&a), ["Imported k8s/redpanda/rp"]);
    assert_eq!(
        a.list_ref(ListId::Clusters).unwrap().key.as_deref(),
        Some("c:k8s/redpanda/rp")
    );
}

#[test]
fn mark_several_then_import_or_import_all() {
    let mut a = app();
    discovered(&mut a);
    select(&mut a, "f:kind-dev:redpanda:redpanda/rp");
    key(&mut a, KeyCode::Char(' '));
    // space moves on, so the next one is marked by pressing it again.
    key(&mut a, KeyCode::Down);
    key(&mut a, KeyCode::Char(' '));
    assert_eq!(a.manage.marked.len(), 2);
    let j = jobs(&key(&mut a, KeyCode::Char('i')));
    let Op::Import { clusters, .. } = &j[0].op else {
        panic!()
    };
    let ids: Vec<&str> = clusters.iter().map(|k| k.id.as_str()).collect();
    assert_eq!(ids, ["redpanda/rp", "default/kafka"]);
    assert!(a.manage.marked.is_empty());

    let mut b = app();
    discovered(&mut b);
    select(&mut b, "c:k8s-dev");
    let j = jobs(&key(&mut b, KeyCode::Char('I')));
    let Op::Import {
        provider, clusters, ..
    } = &j[0].op
    else {
        panic!()
    };
    assert_eq!((provider.as_str(), clusters.len()), ("kind-dev", 3));
    select(&mut b, "c:local");
    assert!(jobs(&key(&mut b, KeyCode::Char('I'))).is_empty());
    select(&mut b, "c:local");
    key(&mut b, KeyCode::Char(' '));
    assert!(
        b.manage.marked.is_empty(),
        "only discovered rows are marked"
    );
}

#[test]
fn missing_credentials_open_a_form_that_imports() {
    let mut a = app();
    discovered(&mut a);
    select(&mut a, "f:kind-dev:redpanda:redpanda/rp");
    let id = jobs(&key(&mut a, KeyCode::Enter))[0].id;
    let key_rp = DiscKey {
        kind: "redpanda".into(),
        id: "redpanda/rp".into(),
    };
    ev(
        &mut a,
        Event::NeedsCredentials {
            id,
            provider: "kind-dev".into(),
            key: key_rp.clone(),
            path: "redpanda/rp".into(),
            missing: Missing::Password {
                mechanism: "SCRAM-SHA-256".into(),
            },
        },
    );
    assert!(matches!(form(&a).kind, FormKind::ImportCredentials { .. }));
    assert!(ctrl_s(&mut a).is_empty(), "nothing typed: refused");
    assert_eq!(form(&a).error.as_ref().unwrap().0, "Enter the username.");
    typed(&mut a, "admin");
    key(&mut a, KeyCode::Tab);
    typed(&mut a, "s3cret");
    let j = jobs(&ctrl_s(&mut a));
    assert_eq!(
        j[0].op,
        Op::Import {
            provider: "kind-dev".into(),
            clusters: vec![key_rp],
            creds: EntryCredentials::Password {
                username: "admin".into(),
                password: "s3cret".into()
            },
        }
    );
    // A failure keeps the form and what was typed.
    ev(
        &mut a,
        Event::Done(
            j[0].id,
            Err(Failure::error("SASL authentication failed", vec![])),
        ),
    );
    let f = form(&a);
    assert!(!f.busy);
    assert_eq!(f.error.as_ref().unwrap().0, "SASL authentication failed");
    let j = jobs(&ctrl_s(&mut a));
    ev(&mut a, Event::Done(j[0].id, Ok(Done::default())));
    assert!(a.overlay.is_none());
}

#[test]
fn a_user_choice_is_asked_for_by_name() {
    let mut a = app();
    let f = Form::import_credentials(
        "kind-dev",
        DiscKey {
            kind: "strimzi".into(),
            id: "kafka/x".into(),
        },
        "kafka/x",
        Missing::User {
            users: vec!["app".into(), "admin".into()],
        },
    );
    a.overlay = Some(Overlay::Form(Box::new(f)));
    a.run(super::super::Action::Tab(Tab::Clusters));
    key(&mut a, KeyCode::Backspace);
    key(&mut a, KeyCode::Backspace);
    key(&mut a, KeyCode::Backspace);
    typed(&mut a, "nobody");
    ctrl_s(&mut a);
    assert_eq!(
        form(&a).error.as_ref().unwrap().0,
        "Pick one of: app, admin."
    );
}

#[test]
fn suggestions_are_added_with_one_key() {
    let mut a = app();
    discovered(&mut a);
    select(&mut a, "s:k8s:staging-eks");
    let j = jobs(&key(&mut a, KeyCode::Enter));
    let Op::AddProvider {
        type_id,
        name,
        settings,
    } = &j[0].op
    else {
        panic!("{j:?}")
    };
    assert_eq!(
        (type_id.as_str(), name.as_deref()),
        ("k8s", Some("staging-eks"))
    );
    assert_eq!(
        settings.get("context").and_then(|v| v.as_str()),
        Some("staging-eks")
    );
}

#[test]
fn cluster_management_keys() {
    let mut a = app();
    discovered(&mut a);
    select(&mut a, "c:local");
    // w toggles read-only at once.
    let j = jobs(&key(&mut a, KeyCode::Char('w')));
    assert_eq!(
        j[0].op,
        Op::EditCluster {
            name: "local".into(),
            edit: ClusterEdit {
                read_only: Some(true),
                ..Default::default()
            }
        }
    );
    // d asks for the name.
    key(&mut a, KeyCode::Char('d'));
    assert!(form(&a).danger);
    typed(&mut a, "loca");
    assert!(jobs(&ctrl_s(&mut a)).is_empty());
    typed(&mut a, "l");
    assert_eq!(
        jobs(&ctrl_s(&mut a))[0].op,
        Op::RemoveCluster {
            name: "local".into()
        }
    );
    a.overlay = None;
    // R renames.
    key(&mut a, KeyCode::Char('R'));
    assert!(jobs(&ctrl_s(&mut a)).is_empty(), "same name refused");
    typed(&mut a, "-2");
    let j = jobs(&ctrl_s(&mut a));
    let Op::EditCluster { edit, .. } = &j[0].op else {
        panic!()
    };
    assert_eq!(edit.name.as_deref(), Some("local-2"));
    a.overlay = None;
    // e saves only what changed.
    key(&mut a, KeyCode::Char('e'));
    assert!(ctrl_s(&mut a).is_empty());
    assert_eq!(form(&a).error.as_ref().unwrap().0, "Nothing changed.");
    key(&mut a, KeyCode::Tab);
    key(&mut a, KeyCode::End);
    typed(&mut a, ", localhost:9093");
    let j = jobs(&ctrl_s(&mut a));
    assert_eq!(
        j[0].op,
        Op::EditCluster {
            name: "local".into(),
            edit: ClusterEdit {
                brokers: Some(vec!["localhost:9092".into(), "localhost:9093".into()]),
                ..Default::default()
            }
        }
    );
    a.overlay = None;
    // a adds by hand.
    key(&mut a, KeyCode::Char('a'));
    typed(&mut a, "new");
    key(&mut a, KeyCode::Tab);
    typed(&mut a, "broker");
    ctrl_s(&mut a);
    assert!(form(&a).error.as_ref().unwrap().0.contains("HOST:PORT"));
    typed(&mut a, ":9092");
    let j = jobs(&ctrl_s(&mut a));
    let Op::AddCluster(spec) = &j[0].op else {
        panic!()
    };
    assert_eq!(
        (spec.name.as_str(), spec.brokers.as_slice()),
        ("new", &["broker:9092".to_string()][..])
    );
    a.overlay = None;
    // S syncs the entry, or the provider under the cursor.
    select(&mut a, "c:k8s-dev");
    assert_eq!(
        jobs(&key(&mut a, KeyCode::Char('S')))[0].op,
        Op::Sync(SyncTarget::Cluster("k8s-dev".into()))
    );
    select(&mut a, "g:prod-k8s");
    assert_eq!(
        jobs(&key(&mut a, KeyCode::Char('S')))[0].op,
        Op::Sync(SyncTarget::Provider("prod-k8s".into()))
    );
    select(&mut a, "c:local");
    assert!(
        jobs(&key(&mut a, KeyCode::Char('S'))).is_empty(),
        "hand-written entries can't sync"
    );
}

#[test]
fn read_only_clusters_can_still_be_managed() {
    let mut a = app();
    a.clusters[0].read_only = true;
    a.rebuild();
    a.run(super::super::Action::Tab(Tab::Clusters));
    select(&mut a, "c:local");
    assert!(a.read_only());
    let j = jobs(&key(&mut a, KeyCode::Char('w')));
    let Op::EditCluster { edit, .. } = &j[0].op else {
        panic!()
    };
    assert_eq!(edit.read_only, Some(false));
}

#[test]
fn config_changes_reload_the_list_and_reconnect_the_current_cluster() {
    let mut a = app();
    let next = CONFIG.replace("localhost:9092", "localhost:9094")
        + "  - {name: added, brokers: ['a:1']}\n";
    let effects = ev(
        &mut a,
        Event::Config {
            config: Arc::new(Config::parse(&next).unwrap()),
            reloaded: true,
        },
    );
    assert!(keys(&a).contains(&"c:added".to_string()));
    assert!(effects.contains(&Effect::Probe(vec!["local".into(), "added".into()])));
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::Switch { cluster, .. } if cluster == "local")),
        "the current entry changed: {effects:?}"
    );
    assert!(toasts(&a).iter().any(|t| t.contains("reloaded")));
    let effects = ev(&mut a, Event::ConfigInvalid("invalid config: x".into()));
    assert!(effects.is_empty());
    assert!(
        toasts(&a)
            .iter()
            .any(|t| t.contains("keeps the last valid"))
    );
}

#[test]
fn renaming_the_current_cluster_follows_it() {
    let mut a = app();
    ev(
        &mut a,
        Event::Done(
            9,
            Ok(Done {
                message: "Renamed local to here".into(),
                renamed: Some(("local".into(), "here".into())),
                ..Default::default()
            }),
        ),
    );
    assert_eq!(a.cluster, "here");
}

#[test]
fn providers_screen() {
    let mut a = app();
    let effects = a.run(super::super::Action::Providers);
    assert_eq!(a.page(), &Page::Providers);
    for j in jobs(&effects) {
        for e in Demo::manage(&j) {
            ev(&mut a, e);
        }
    }
    let ks: Vec<String> = a
        .manage
        .provider_items
        .iter()
        .map(|it| a.provider_item_key(it))
        .collect();
    assert_eq!(ks, ["s:k8s:staging-eks", "p:prod-k8s", "p:kind-dev"]);
    a.list(ListId::Providers).key = Some("p:kind-dev".into());
    assert!(key(&mut a, KeyCode::Char('d')).is_empty());
    assert!(a.overlay.is_none(), "implicit providers aren't removed");
    assert!(
        toasts(&a)
            .last()
            .unwrap()
            .contains("not a configured provider")
    );
    assert!(jobs(&key(&mut a, KeyCode::Char('L'))).is_empty());
    assert!(
        toasts(&a).last().unwrap().contains("kubeconfig"),
        "delegated login"
    );
    a.list(ListId::Providers).key = Some("p:prod-k8s".into());
    key(&mut a, KeyCode::Char('d'));
    typed(&mut a, "prod-k8s");
    assert_eq!(
        jobs(&ctrl_s(&mut a))[0].op,
        Op::RemoveProvider {
            name: "prod-k8s".into(),
            with_clusters: false
        }
    );
    a.overlay = None;
    key(&mut a, KeyCode::Char('e'));
    key(&mut a, KeyCode::Tab);
    key(&mut a, KeyCode::Tab);
    a.on_key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL));
    typed(&mut a, "kafka, redpanda");
    let j = jobs(&ctrl_s(&mut a));
    let Op::EditProvider {
        name,
        new_name,
        settings,
    } = &j[0].op
    else {
        panic!()
    };
    assert_eq!((name.as_str(), new_name.as_str()), ("prod-k8s", "prod-k8s"));
    assert_eq!(
        serde_yaml_ng::to_string(settings).unwrap(),
        "context: prod-eu-k8s\nnamespaces:\n- kafka\n- redpanda\n"
    );
    a.overlay = None;
    key(&mut a, KeyCode::Char('a'));
    key(&mut a, KeyCode::Tab);
    typed(&mut a, "kind-dev");
    let j = jobs(&ctrl_s(&mut a));
    let Op::AddProvider {
        type_id,
        name,
        settings,
    } = &j[0].op
    else {
        panic!()
    };
    assert_eq!((type_id.as_str(), name.as_deref()), ("k8s", None));
    assert_eq!(
        settings.get("context").and_then(|v| v.as_str()),
        Some("kind-dev")
    );
    a.overlay = None;
    // Enter on a provider shows its clusters.
    a.list(ListId::Providers).key = Some("p:kind-dev".into());
    key(&mut a, KeyCode::Enter);
    assert_eq!(a.page(), &Page::Tab(Tab::Clusters));
    assert_eq!(
        a.selected_item(),
        Some(ClusterItem::Group(Some("kind-dev".into())))
    );
}

#[test]
fn the_demo_never_changes_a_config() {
    let mut a = App::new(Init {
        styles: Styles::new(ThemeKind::Dark, ColorDepth::TrueColor),
        demo: true,
        clusters: Demo::clusters(),
        cluster: "prod-eu".into(),
        now: Instant::now(),
    });
    discovered(&mut a);
    select(&mut a, "f:kind-dev:redpanda:redpanda/rp");
    assert!(jobs(&key(&mut a, KeyCode::Enter)).is_empty());
    assert!(toasts(&a).last().unwrap().contains("demo"));
    let refused = Demo::manage(&Job {
        id: 4,
        op: Op::RemoveCluster { name: "x".into() },
    });
    assert!(matches!(&refused[..], [Event::Done(4, Err(_))]));
}

#[test]
fn removing_a_provider_with_its_clusters_is_asked_for() {
    let mut a = app();
    let e = a.run(super::super::Action::Providers);
    for j in jobs(&e) {
        for ev_ in Demo::manage(&j) {
            ev(&mut a, ev_);
        }
    }
    a.overlay = Some(Overlay::Form(Box::new(Form::remove_provider(
        "prod-k8s", 2,
    ))));
    typed(&mut a, "prod-k8s");
    key(&mut a, KeyCode::Tab);
    key(&mut a, KeyCode::Char(' '));
    assert_eq!(
        jobs(&ctrl_s(&mut a))[0].op,
        Op::RemoveProvider {
            name: "prod-k8s".into(),
            with_clusters: true
        }
    );
}

#[test]
fn a_new_password_is_sent_only_when_typed() {
    let mut a = app();
    let row = crate::model::ClusterRow {
        name: "sasl".into(),
        brokers: vec!["b:1".into()],
        username: Some("u".into()),
        ..Default::default()
    };
    a.overlay = Some(Overlay::Form(Box::new(Form::edit_cluster(&row))));
    // Name, brokers, registry, color, read-only, username, password.
    for _ in 0..6 {
        key(&mut a, KeyCode::Tab);
    }
    typed(&mut a, "n3w");
    let j = jobs(&ctrl_s(&mut a));
    assert_eq!(
        j[0].op,
        Op::EditCluster {
            name: "sasl".into(),
            edit: ClusterEdit {
                password: Some("n3w".into()),
                ..Default::default()
            }
        }
    );
}

#[test]
fn a_user_pick_imports_as_that_user() {
    let mut a = app();
    a.overlay = Some(Overlay::Form(Box::new(Form::import_credentials(
        "kind-dev",
        DiscKey {
            kind: "strimzi".into(),
            id: "kafka/x".into(),
        },
        "kafka/x",
        Missing::User {
            users: vec!["app".into(), "admin".into()],
        },
    ))));
    let j = jobs(&ctrl_s(&mut a));
    let Op::Import { creds, .. } = &j[0].op else {
        panic!("{j:?}")
    };
    assert_eq!(
        *creds,
        EntryCredentials::User("app".into()),
        "the first is prefilled"
    );
}

#[test]
fn credentials_wait_while_another_form_is_open() {
    let mut a = app();
    a.overlay = Some(Overlay::Form(Box::new(Form::add_cluster())));
    ev(
        &mut a,
        Event::NeedsCredentials {
            id: 99,
            provider: "kind-dev".into(),
            key: DiscKey {
                kind: "redpanda".into(),
                id: "redpanda/rp".into(),
            },
            path: "redpanda/rp".into(),
            missing: Missing::Password {
                mechanism: "SCRAM-SHA-256".into(),
            },
        },
    );
    assert!(
        matches!(form(&a).kind, FormKind::AddCluster),
        "what was typed stays"
    );
    assert!(toasts(&a).last().unwrap().contains("needs credentials"));
}

#[test]
fn checks_end_in_a_toast() {
    let mut a = app();
    ev(
        &mut a,
        Event::Checked {
            cluster: "k8s/kafka/a".into(),
            result: Ok("3 brokers, 2 topics".into()),
            elapsed: Duration::from_millis(400),
        },
    );
    ev(
        &mut a,
        Event::Checked {
            cluster: "k8s/kafka/b".into(),
            result: Err("connection refused".into()),
            elapsed: Duration::from_secs(1),
        },
    );
    let t = toasts(&a);
    assert_eq!(t[0], "k8s/kafka/a: connected in 0.4s, 3 brokers, 2 topics");
    assert!(
        t[1].contains("didn't connect: connection refused")
            && t[1].contains("kaf doctor -c k8s/kafka/b")
    );
}

#[test]
fn providers_changed_elsewhere_are_discovered_again() {
    let mut a = app();
    let next = CONFIG.replace("context: prod-eu-k8s", "context: other");
    let effects = ev(
        &mut a,
        Event::Config {
            config: Arc::new(Config::parse(&next).unwrap()),
            reloaded: true,
        },
    );
    assert_eq!(
        jobs(&effects),
        [Job {
            id: 0,
            op: Op::Discover { only: None }
        }]
    );
    // Our own saves don't: the manager lists what it changed.
    let effects = ev(
        &mut a,
        Event::Config {
            config: Arc::new(Config::parse(CONFIG).unwrap()),
            reloaded: false,
        },
    );
    assert!(jobs(&effects).is_empty());
}

#[test]
fn a_browser_login_shows_its_code_until_done() {
    let mut a = app();
    ev(
        &mut a,
        Event::LoginPending {
            provider: "acme".into(),
            url: "https://login.example/device".into(),
            code: "ABCD-EFGH".into(),
        },
    );
    let Some(Overlay::SchemaResult { title, text, .. }) = &a.overlay else {
        panic!()
    };
    assert_eq!(*title, "Log in");
    assert!(text.contains("https://login.example/device") && text.contains("ABCD-EFGH"));
    ev(
        &mut a,
        Event::Done(
            5,
            Ok(Done {
                message: "Logged in to acme".into(),
                ..Default::default()
            }),
        ),
    );
    assert!(a.overlay.is_none());
}

#[test]
fn sync_needs_a_cluster_or_provider() {
    let mut a = app();
    discovered(&mut a);
    for k in ["g:", "s", "s:k8s:staging-eks"] {
        select(&mut a, k);
        assert!(jobs(&key(&mut a, KeyCode::Char('S'))).is_empty(), "{k}");
    }
}

#[test]
fn the_footer_says_what_enter_does_on_each_row() {
    let mut a = app();
    discovered(&mut a);
    for (row, want) in [
        ("s", None),
        ("s:k8s:staging-eks", Some("add provider")),
        ("g:prod-k8s", Some("discover")),
        ("n:prod-k8s", Some("discover")),
        ("f:kind-dev:redpanda:redpanda/rp", Some("import")),
        ("c:local", Some("switch")),
        ("g:", None),
    ] {
        select(&mut a, row);
        let enter = a
            .hints()
            .into_iter()
            .find(|(k, _)| *k == "enter")
            .map(|(_, l)| l);
        assert_eq!(enter, want, "{row}");
    }
}

#[test]
fn a_failed_browser_login_drops_its_code_too() {
    let mut a = app();
    ev(
        &mut a,
        Event::LoginPending {
            provider: "acme".into(),
            url: "https://login.example/device".into(),
            code: "ABCD-EFGH".into(),
        },
    );
    ev(
        &mut a,
        Event::Done(
            5,
            Err(Failure::error(
                "the login was not confirmed in time",
                vec![],
            )),
        ),
    );
    assert!(a.overlay.is_none());
    assert!(toasts(&a).last().unwrap().contains("not confirmed in time"));
}

#[test]
fn no_discover_hint_on_sources_kaf_cannot_ask() {
    let mut a = app();
    discovered(&mut a);
    // kind-dev is a provider row; a source without one gets no enter hint.
    let mut rows = Demo::providers();
    rows.retain(|r| r.name != "kind-dev");
    ev(&mut a, Event::Providers(rows));
    assert!(
        keys(&a).contains(&"g:kind-dev".to_string()),
        "k8s-dev keeps the group"
    );
    select(&mut a, "g:kind-dev");
    assert!(a.hints().iter().all(|(k, _)| *k != "enter"));
    assert!(jobs(&key(&mut a, KeyCode::Enter)).is_empty());
    assert!(
        toasts(&a)
            .last()
            .unwrap()
            .contains("no provider kaf can ask")
    );
}

#[test]
fn a_finished_login_leaves_other_results_open() {
    let mut a = app();
    ev(
        &mut a,
        Event::LoginPending {
            provider: "acme".into(),
            url: "https://login.example/device".into(),
            code: "ABCD".into(),
        },
    );
    a.overlay = Some(Overlay::SchemaResult {
        title: "Check schema",
        text: "compatible".into(),
        scroll: 0,
    });
    ev(&mut a, Event::Done(5, Ok(Done::default())));
    assert!(matches!(
        &a.overlay,
        Some(Overlay::SchemaResult {
            title: "Check schema",
            ..
        })
    ));
}
