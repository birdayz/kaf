use super::*;

fn config(text: &str) -> Config {
    Config::parse(text).unwrap()
}

fn kube(current: Option<&str>, names: &[&str]) -> Option<Result<kaf_k8s::KubeContexts, String>> {
    Some(Ok(kaf_k8s::KubeContexts {
        names: names.iter().map(ToString::to_string).collect(),
        current: current.map(str::to_string),
    }))
}

fn names(s: &Suggestions) -> Vec<(&str, &str)> {
    s.items
        .iter()
        .map(|s| (s.type_id.as_str(), s.name.as_str()))
        .collect()
}

const RPK: &str = r#"
version: 7
current_profile: dev
current_cloud_auth_org_id: 7f3c
current_cloud_auth_kind: sso
cloud_auth:
  - name: Acme Corp.-7f3c
    organization: Acme Corp.
    org_id: 7f3c
    kind: sso
    auth_token: eyJ.secret.token
  - name: Acme Corp.-7f3c
    organization: Acme Corp.
    org_id: 7f3c
    kind: client-credentials
    client_id: cid
    client_secret: hunter2
  - name: Globex-9a1b
    organization: Globex
    org_id: 9a1b
    kind: sso
    auth_token: expired.jwt.token
  - name: no-org
    kind: sso
"#;

const AWS: &str = "[default]\nregion = eu-west-1\n\n# comment\n[profile prod]\nregion=us-east-1\nsso_session = corp\n\n[sso-session corp]\nsso_region = us-east-1\n\n[profile dev]\n";

#[test]
fn kube_contexts_not_covered_by_a_k8s_provider() {
    let local = LocalFiles {
        kube: kube(Some("kind-dev"), &["kind-dev", "prod-eu", "staging"]),
        ..Default::default()
    };
    let s = suggest_from(&Config::default(), &local);
    assert_eq!(
        names(&s),
        [("k8s", "kind-dev"), ("k8s", "prod-eu"), ("k8s", "staging")]
    );
    assert!(s.items[0].current && !s.items[1].current);
    assert_eq!(s.items[1].origin, "kubeconfig");
    assert_eq!(setting(&s.items[1].settings, "context"), Some("prod-eu"));
    let setup = s.items[1].setup();
    assert_eq!(setup.name.as_deref(), Some("prod-eu"));

    // A provider for prod-eu, and one without context: (the current one).
    let c = config(
        "providers:\n  - {name: eu, type: k8s, context: prod-eu}\n  - {name: here, type: k8s, namespaces: [kafka]}\n",
    );
    assert_eq!(names(&suggest_from(&c, &local)), [("k8s", "staging")]);
}

#[test]
fn rpk_logins_once_per_org_without_reading_tokens() {
    let local = LocalFiles {
        rpk: Some(Ok(RPK.into())),
        ..Default::default()
    };
    let s = suggest_from(&Config::default(), &local);
    assert_eq!(
        names(&s),
        [
            ("redpanda-cloud", "acme-corp"),
            ("redpanda-cloud", "globex")
        ]
    );
    let acme = &s.items[0];
    assert_eq!(acme.label, "Acme Corp.");
    assert_eq!(acme.origin, "rpk");
    assert!(acme.current && !s.items[1].current);
    assert_eq!(setting(&acme.settings, "org-id"), Some("7f3c"));
    assert_eq!(setting(&acme.settings, "org-name"), Some("Acme Corp."));
    assert_eq!(setting(&acme.settings, "login"), Some("rpk"));
    let dump = format!("{s:?}");
    for secret in ["eyJ", "hunter2", "expired.jwt", "cid"] {
        assert!(!dump.contains(secret), "{secret} leaked: {dump}");
    }

    let c = config("providers:\n  - {name: acme, type: redpanda-cloud, org-id: 7f3c}\n");
    assert_eq!(
        names(&suggest_from(&c, &local)),
        [("redpanda-cloud", "globex")]
    );
}

#[test]
fn aws_profiles_with_their_region() {
    let local = LocalFiles {
        aws: Some(Ok(AWS.into())),
        ..Default::default()
    };
    let s = suggest_from(&Config::default(), &local);
    assert_eq!(
        names(&s),
        [
            ("msk", "aws-default"),
            ("msk", "aws-prod"),
            ("msk", "aws-dev")
        ]
    );
    assert!(s.items[0].current);
    assert_eq!(
        s.items[1].settings.get("regions"),
        Some(&Value::Sequence(vec!["us-east-1".into()]))
    );
    assert!(s.items[2].settings.get("regions").is_none());

    // A provider without profile: uses the default profile.
    let c = config(
        "providers:\n  - {name: a, type: msk, regions: [eu-west-1]}\n  - {name: b, type: msk, profile: dev}\n",
    );
    assert_eq!(names(&suggest_from(&c, &local)), [("msk", "aws-prod")]);
}

#[test]
fn names_stay_unique_and_unavailable_types_are_marked() {
    let local = LocalFiles {
        kube: kube(None, &["globex", "acme"]),
        rpk: Some(Ok(RPK.into())),
        ..Default::default()
    };
    let c = config("providers:\n  - {name: acme, type: k8s, context: other}\n");
    let s = suggest_from(&c, &local);
    assert_eq!(
        names(&s),
        [
            ("k8s", "globex"),
            ("k8s", "acme-2"),
            ("redpanda-cloud", "acme-corp"),
            ("redpanda-cloud", "globex-2"),
        ]
    );
    let registry = Registry::builtin();
    assert!(s.items[0].available(&registry));
    assert_eq!(
        s.items[2].available(&registry),
        cfg!(feature = "redpanda-cloud")
    );
}

#[test]
fn unreadable_files_are_warnings_not_errors() {
    let local = LocalFiles {
        kube: Some(Err("cannot use the kubeconfig: bad yaml".into())),
        rpk: Some(Ok("cloud_auth: [".into())),
        aws: Some(Err("cannot read /x: permission denied".into())),
    };
    let s = suggest_from(&Config::default(), &local);
    assert!(s.items.is_empty());
    assert_eq!(s.warnings.len(), 3, "{:?}", s.warnings);
    assert!(s.warnings[1].starts_with("cannot parse rpk.yaml"));
    assert!(
        suggest_from(&Config::default(), &LocalFiles::default())
            .items
            .is_empty()
    );
}

#[test]
fn slugs() {
    assert_eq!(slug("Acme Corp.", "org"), "acme-corp");
    assert_eq!(slug("  ---  ", "org"), "org");
    assert_eq!(slug("ÄÖ Ü x", "org"), "x");
    let s = suggest_from(
        &Config::default(),
        &LocalFiles {
            aws: Some(Ok("[profile 本番]\n".into())),
            ..Default::default()
        },
    );
    assert_eq!(names(&s), [("msk", "aws-profile")]);
}
