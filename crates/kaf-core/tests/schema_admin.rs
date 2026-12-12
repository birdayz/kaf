//! The action forms used by both interactive frontends. Real writes below
//! target unique subjects only. Global/config mutations use loopback fakes.
use kaf_core::codec::{RegistryClient, RegistryConfig, Subject};
use kaf_core::schema_admin::{
    ActionKind::{self, *},
    SchemaAction,
};
use kaf_testkit::registry::{route, serve};
use kaf_testkit::{Cleanup, unique};

fn action(kind: ActionKind, values: &[&str]) -> SchemaAction {
    let mut form = kind.form(None, None);
    assert_eq!(form.values.len(), values.len(), "{}", kind.title());
    for (field, input) in form.values.iter_mut().zip(values) {
        *field = input.to_string();
    }
    form
}

#[tokio::test]
async fn every_registry_write_requires_permission_and_an_explicit_target() {
    let server = serve(vec![]).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    for &kind in ActionKind::ALL {
        let form = kind.form(Some(":.shop:orders"), Some("shop"));
        assert_eq!(form.values.len(), kind.fields().len());
        assert!(!kind.title().is_empty());
        if matches!(kind, Lookup | Check | Export | PlanImport) {
            assert!(!kind.writes_registry());
        } else {
            assert!(kind.writes_registry());
            assert!(
                form.execute(&reg, true)
                    .await
                    .unwrap_err()
                    .contains("read-only")
            );
            assert!(
                form.execute(&reg, false)
                    .await
                    .unwrap_err()
                    .contains("Confirmation")
            );
        }
        let mut malformed = form;
        malformed.values.clear();
        assert!(malformed.execute(&reg, false).await.is_err());
    }
    assert_eq!(Register.form(None, Some("shop")).values[0], ":.shop:");
    assert_eq!(Lookup.form(None, Some("shop")).values[1], ".shop");
    assert_eq!(Export.form(None, None).values[1], "");
    for form in [
        action(Compatibility, &["context", ". ", "NONE", ". "]),
        action(Compatibility, &["context", ".", "NONE", "."]),
        action(Compatibility, &["subject", ":.shop:", "NONE", ":.shop:"]),
        action(Mode, &["subject", ":..:s", "readonly", "", ":..:s"]),
        action(Mode, &["context", ".s/global", "readonly", "", ".s/global"]),
        action(Import, &["backup", ":", "import"]),
        action(Compatibility, &["subject", "a", "bogus", "a"]),
        action(Compatibility, &["global", "global", "inherit", "global"]),
        action(Mode, &["subject", "x", "readonly", "yes", "x"]),
        action(Mode, &["global", "x", "readonly", "no", "x"]),
        action(Mode, &["subject", "x", "readonly", "", "other"]),
        action(Delete, &["x", "latest", "x"]),
        action(Delete, &["x", "", "x"]),
        action(Delete, &["..", "all", ".."]),
        action(Purge, &["x", "0", "x"]),
        action(Purge, &["x", "all", "other"]),
        action(Purge, &["x\n", "all", "x\n"]),
        action(Export, &["backup", "", "", "", ""]),
        action(Import, &["", "", "import"]),
    ] {
        assert!(form.execute(&reg, false).await.is_err(), "{form:?}");
    }
    assert!(server.recorded.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn writes_use_the_selected_scope_and_errors_do_not_echo_contracts() {
    let server = serve(vec![
        route("PUT", "/config/:.shop:", 200, r#"{"compatibility":"FULL"}"#),
        route("PUT", "/mode", 200, r#"{"mode":"IMPORT"}"#),
        route(
            "DELETE",
            "/mode/:.shop:orders",
            404,
            r#"{"error_code":40409,"message":"Not configured"}"#,
        ),
        route(
            "DELETE",
            "/config/unknown",
            404,
            r#"{"error_code":40401,"message":"Subject not found"}"#,
        ),
        route(
            "DELETE",
            "/subjects/x/versions/2",
            403,
            r#"{"error_code":40301,"message":"private"}"#,
        ),
    ])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    action(Compatibility, &["context", ".shop", "full", ".shop"])
        .execute(&reg, false)
        .await
        .unwrap();
    action(Mode, &["global", "global", "import", "yes", "global"])
        .execute(&reg, false)
        .await
        .unwrap();
    action(
        Mode,
        &["subject", ":.shop:orders", "inherit", "", ":.shop:orders"],
    )
    .execute(&reg, false)
    .await
    .unwrap();
    let missing = action(Compatibility, &["subject", "unknown", "inherit", "unknown"])
        .execute(&reg, false)
        .await
        .unwrap_err();
    assert!(missing.contains("40401"));
    let err = action(Delete, &["x", "2", "x"])
        .execute(&reg, false)
        .await
        .unwrap_err();
    assert!(err.contains("40301") && !err.contains("private"), "{err}");
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 5);
    assert!(requests[0].ends_with(r#"{"compatibility":"FULL"}"#));
    assert!(requests[1].starts_with("PUT /mode?force=true "));
    assert!(requests[1].ends_with(r#"{"mode":"IMPORT"}"#));
}

#[tokio::test]
async fn guid_lookup_and_file_check_redact_provider_errors() {
    let body = r#"{"error_code":40301,"message":"private-value"}"#;
    let guid = "01010101-0101-0101-0101-010101010101";
    let server = serve(vec![
        route("GET", &format!("/schemas/guids/{guid}"), 403, body),
        route("GET", "/subjects/dep/versions/1", 403, body),
    ])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("example.json");
    std::fs::write(&file, r#"{"$ref":"dep.json"}"#).unwrap();
    for form in [
        action(Lookup, &[&format!("guid:{guid}"), "."]),
        action(
            Check,
            &[
                "orders",
                file.to_str().unwrap(),
                "",
                "dep.json=dep@1",
                "",
                "",
            ],
        ),
    ] {
        let err = form.execute(&reg, true).await.unwrap_err();
        assert!(err.contains("40301") && !err.contains("private"), "{err}");
    }
}

#[tokio::test]
#[ignore = "needs a disposable Confluent registry; run in CI"]
async fn confluent_interactive_lifecycle() {
    let Ok(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY") else {
        return eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping interactive lifecycle");
    };
    let reg = RegistryClient::new(RegistryConfig::new(&url)).unwrap();
    let cleanup = Cleanup::registry_only(&url);
    let source = format!(".{}", unique("schema-it-actions"));
    let dest = format!("{source}-target");
    let files = tempfile::tempdir().unwrap();
    for (ext, name, dependency, writer) in [
        (
            "avsc",
            "shop.Address",
            r#"{"type":"record","name":"shop.Address","fields":[{"name":"city","type":"string"}]}"#,
            r#"{"type":"record","name":"shop.Order","fields":[{"name":"to","type":"shop.Address"}]}"#,
        ),
        (
            "proto",
            "address.proto",
            r#"syntax = "proto3"; package shop; message Address { string city = 1; }"#,
            r#"syntax = "proto3"; package shop; import "address.proto"; message Order { Address to = 1; }"#,
        ),
        (
            "json",
            "address.json",
            r#"{"type":"object","properties":{"city":{"type":"string"}}}"#,
            r#"{"type":"object","properties":{"to":{"$ref":"address.json"}}}"#,
        ),
    ] {
        let dep = format!("address-{ext}");
        let order = format!("order-{ext}");
        cleanup.subject(format!(":{dest}:{order}"));
        cleanup.subject(format!(":{dest}:{dep}"));
        let subject = cleanup.subject(format!(":{source}:{order}"));
        let dependency_subject = cleanup.subject(format!(":{source}:{dep}"));
        let reference = format!("{name}={dep}@1");
        let path = files.path().join(format!("schema.{ext}"));
        let file = path.to_str().unwrap();
        for (text, target, refs) in [
            (dependency, &dependency_subject, ""),
            (writer, &subject, reference.as_str()),
        ] {
            std::fs::write(&path, text).unwrap();
            let response = action(Register, &[target, file, "", refs, "yes", target])
                .execute(&reg, false)
                .await
                .unwrap();
            assert!(response.contains("GUID"), "{response}");
        }
        let check = action(Check, &[&subject, file, "", &reference, "yes", "1"])
            .execute(&reg, true)
            .await
            .unwrap();
        assert!(check.starts_with("Compatible"), "{check}");
        let v = reg
            .version(
                &Subject::parse(&subject, None),
                kaf_core::codec::Version::Latest,
                false,
            )
            .await
            .unwrap();
        for selector in [
            format!("id:{}", v.id),
            format!("guid:{}", v.guid.as_deref().unwrap()),
        ] {
            let out = action(Lookup, &[&selector, &source])
                .execute(&reg, true)
                .await
                .unwrap();
            assert!(
                out.contains(&format!("{name} → {dependency_subject}@1")),
                "{out}"
            );
            if selector.starts_with("id:") {
                assert!(out.contains(&format!("{subject}@1")), "{out}");
            }
        }
        for level in ["FULL_TRANSITIVE", "inherit"] {
            action(Compatibility, &["subject", &subject, level, &subject])
                .execute(&reg, false)
                .await
                .unwrap();
        }
        for mode in ["READONLY", "inherit"] {
            action(Mode, &["subject", &subject, mode, "no", &subject])
                .execute(&reg, false)
                .await
                .unwrap();
        }
    }
    let backup = files.path().join("backup");
    let dir = backup.to_str().unwrap();
    let export = action(Export, &[dir, &source, "", "no", "export"])
        .execute(&reg, true)
        .await
        .unwrap();
    assert!(export.contains("6 versions"), "{export}");
    let plan = action(PlanImport, &[dir, &dest])
        .execute(&reg, true)
        .await
        .unwrap();
    assert_eq!(plan.matches("would-register").count(), 6, "{plan}");
    assert!(reg.subjects(Some(&dest), true).await.unwrap().is_empty());
    for status in ["registered", "exists"] {
        let rows = action(Import, &[dir, &dest, "import"])
            .execute(&reg, false)
            .await
            .unwrap();
        assert_eq!(rows.matches(status).count(), 6, "{rows}");
    }
    let dependency = format!(":{dest}:address-json");
    let writer = format!(":{dest}:order-json");
    let err = action(Delete, &[&dependency, "1", &dependency])
        .execute(&reg, false)
        .await
        .unwrap_err();
    assert!(err.contains("42206"), "{err}");
    for (subject, version) in [(&writer, "1"), (&dependency, "all")] {
        for kind in [Delete, Purge] {
            action(kind, &[subject, version, subject])
                .execute(&reg, false)
                .await
                .unwrap();
        }
    }
}
