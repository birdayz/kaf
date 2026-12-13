//! Validate the supplied context before it can become another write target.

use std::process::Command;

use kaf_core::codec::registry::RegistryError;
use kaf_core::codec::{RegistryClient, RegistryConfig, Subject};
use kaf_core::schema_admin::ActionKind;
use kaf_core::schema_transfer::{self, TransferError};
use kaf_testkit::registry::{route, serve};
use serde_json::json;

fn fixture(url: &str, context: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let config = json!({"current-cluster":"test", "clusters":[{
        "name":"test", "brokers":["localhost:9092"], "schema-registry-url":url,
        "schema-registry":{"context":context}
    }]});
    std::fs::write(dir.path().join("config"), config.to_string()).unwrap();
    let backup = dir.path().join("backup/orders");
    std::fs::create_dir_all(&backup).unwrap();
    let row =
        json!({"subject":"orders","version":1,"id":1,"schema_type":"avro","schema":"\"string\""});
    std::fs::write(backup.join("v1.json"), row.to_string()).unwrap();
    dir
}

fn command(dir: &tempfile::TempDir) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_kaf"));
    cmd.current_dir(dir.path())
        .env("KAF_CONFIG", dir.path().join("config"))
        .env("HOME", dir.path())
        .env("XDG_CACHE_HOME", dir.path())
        .env_remove("KAF_CLUSTER")
        .env_remove("KAF_SCHEMA_REGISTRY");
    cmd
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_context_cli_rejects_blank_padded_and_ambiguous_scopes_before_http() {
    let server = serve(vec![]).await;
    let named = fixture(&server.url, ".profile");
    for raw in [
        "",
        " ",
        ":. :",
        ".billing ",
        " .billing",
        ":.billing :",
        ":..billing:",
        ":billing:",
    ] {
        let invalid = fixture(&server.url, raw);
        for (dir, option, source) in [
            (&named, &["--context", raw][..], "--context"),
            (&invalid, &[][..], "schema-registry.context"),
        ] {
            for args in [
                &["delete", "orders", "--permanent", "-y"][..],
                &["mode", "--set", "READONLY"],
                &["compat", "--set", "FULL"],
                &["import", "backup"],
                &["ls"],
                &[], // kaf schemas
            ] {
                let verb = if args.is_empty() { "schemas" } else { "schema" };
                let output = command(dir)
                    .arg(verb)
                    .args(option)
                    .args(args)
                    .output()
                    .unwrap();
                let err = String::from_utf8_lossy(&output.stderr);
                assert!(!output.status.success());
                assert!(
                    err.contains(source) && err.contains("invalid schema context"),
                    "{verb} {args:?} {source} {raw:?}: {err}"
                );
            }
        }
        assert!(server.recorded.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_context_cli_only_an_explicit_default_overrides_a_named_profile_to_global() {
    let server = serve(
        ["/mode/:.profile:", "/mode/:.billing:", "/mode"]
            .map(|path| route("PUT", path, 200, r#"{"mode":"READONLY"}"#))
            .into(),
    )
    .await;
    let dir = fixture(&server.url, ".profile");
    for (raw, path) in [
        (None, "/mode/:.profile:"),
        (Some("."), "/mode"),
        (Some(":.:"), "/mode"),
        (Some("billing"), "/mode/:.billing:"),
        (Some(".billing"), "/mode/:.billing:"),
        (Some(":.billing:"), "/mode/:.billing:"),
    ] {
        let mut cmd = command(&dir);
        cmd.arg("schema");
        if let Some(raw) = raw {
            cmd.args(["--context", raw]);
        }
        let out = cmd.args(["mode", "--set", "READONLY"]).output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let requests = std::mem::take(&mut *server.recorded.requests.lock().unwrap());
        assert_eq!(requests.len(), 1);
        assert!(requests[0].starts_with(&format!("PUT {path} ")), "{raw:?}");
    }
}

#[tokio::test]
async fn registry_context_invalid_settings_roots_never_reach_the_global_endpoint() {
    let server = serve(vec![]).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let global = Subject::context_root(".");
    assert!(matches!(
        reg.delete_mode(&global).await,
        Err(RegistryError::Config(_))
    ));
    assert!(matches!(
        reg.delete_compatibility_level(&global).await,
        Err(RegistryError::Config(_))
    ));
    for raw in [":..:", ":..billing:", ":. :", ":.billing :"] {
        for root in [Subject::parse(raw, None), Subject::context_root(raw)] {
            assert!(
                matches!(
                    reg.set_mode(Some(&root), "READONLY", false).await,
                    Err(RegistryError::Config(_))
                ),
                "{raw:?}"
            );
            assert!(
                matches!(
                    reg.set_compatibility_level(Some(&root), "FULL").await,
                    Err(RegistryError::Config(_))
                ),
                "{raw:?}"
            );
        }
    }
    assert!(server.recorded.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn registry_context_public_reads_and_imports_check_the_unmodified_scope() {
    let server = serve(vec![]).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let dir = fixture(&server.url, ".profile");
    let backup = dir.path().join("backup");
    for raw in [
        "",
        " ",
        ":. :",
        ".billing ",
        ":.billing :",
        ":..billing:",
        ":billing:",
    ] {
        let mut cfg = RegistryConfig::new(&server.url);
        cfg.context = raw.to_owned();
        assert!(matches!(
            RegistryClient::new(cfg),
            Err(RegistryError::Config(_))
        ));
        assert!(matches!(
            reg.subjects(Some(raw), false).await,
            Err(RegistryError::Config(_))
        ));
        assert!(matches!(
            reg.schema_by_id(raw, 1).await,
            Err(RegistryError::Config(_))
        ));
        assert!(matches!(
            kaf_core::codec::Compiled::guid_in_context(&reg, uuid::Uuid::nil(), raw).await,
            Err(kaf_core::codec::CodecError::Usage(_))
        ));
        assert!(matches!(
            reg.schema_by_id_in_context(raw, 1).await,
            Err(RegistryError::Config(_))
        ));
        assert!(matches!(
            reg.subjects_for_id(raw, 1).await,
            Err(RegistryError::Config(_))
        ));
        assert!(matches!(
            reg.resolve_references(&[], raw).await,
            Err(RegistryError::Config(_))
        ));
        for plan in [true, false] {
            let err = schema_transfer::import(&reg, Some(raw), &backup, plan)
                .await
                .unwrap_err();
            assert!(
                matches!(err, TransferError::Invalid(reason) if reason.contains("invalid schema context"))
            );
        }
    }
    let mut lookup = ActionKind::Lookup.form(None, None);
    lookup.values[0] = "id:1".into();
    lookup.values[1] = ". billing".into();
    assert!(
        lookup
            .execute(&reg, true)
            .await
            .unwrap_err()
            .contains("Enter a context")
    );
    assert!(server.recorded.requests.lock().unwrap().is_empty());
}
