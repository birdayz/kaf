//! The action forms used by both interactive frontends. Real writes below
//! target unique subjects only. Global/config mutations use loopback fakes.
use kaf_core::codec::{RegistryClient, RegistryConfig, Subject};
use kaf_core::schema_admin::{
    ActionKind::{self, *},
    SchemaAction,
};
use kaf_testkit::registry::{route, serve};
use kaf_testkit::{Cleanup, unique};
use serde_json::{Value, json};

#[path = "schema_admin/prepared.rs"]
mod prepared;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interactive_lookup_rejects_an_owner_list_that_outlives_a_deletion() {
    use kaf_testkit::registry::{response_gate, serve_with};

    const LIST: &str = "/contexts/.billing/schemas/ids/7/versions";
    let (gate, hold) = response_gate();
    let server = serve_with(move |method, path, _, _| {
        let reply = match (method, path) {
            ("GET", "/contexts/.billing/schemas/ids/7") => json!({"schema":"\"int\""}),
            ("GET", LIST) if hold() => json!([{"subject":"old","version":1}]),
            ("GET", LIST) => json!([{"subject":"new","version":2}]),
            ("DELETE", "/subjects/:.billing:old") => json!([1]),
            _ => return (400, "{}".into(), vec![]),
        };
        (200, reply.to_string(), vec![])
    })
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let lookup = action(Lookup, &["id:7", ".billing"]);
    let (stale, ()) = tokio::join!(lookup.execute(&reg, true), async {
        gate.started().await;
        action(Delete, &[":.billing:old", "all", ":.billing:old"])
            .execute(&reg, false)
            .await
            .unwrap();
        gate.release();
    });
    let err = stale.unwrap_err();
    assert!(err.contains("Repeat the lookup"), "{err}");
    assert!(!err.contains("old@1"));
    let fresh = lookup.execute(&reg, true).await.unwrap();
    assert!(
        fresh.lines().any(|line| line == ":.billing:new@2"),
        "{fresh}"
    );
    assert!(!fresh.contains("old@1"));
    assert_eq!(server.recorded.count("GET", LIST), 2);
}

#[tokio::test]
async fn lookup_requires_an_explicit_context_after_clearing_the_selection() {
    // The same numeric ID names different writers in the two contexts.
    let server = serve(vec![
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7",
            200,
            r#"{"schema":"\"int\""}"#,
        ),
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7/versions",
            200,
            "[]",
        ),
        route("GET", "/schemas/ids/7", 200, r#"{"schema":"\"string\""}"#),
        route("GET", "/schemas/ids/7/versions", 200, "[]"),
    ])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let mut lookup = Lookup.form(None, Some(".billing"));
    assert_eq!(lookup.values[1], ".billing");
    lookup.values[1].clear();
    for selector in ["id:7", "guid:01010101-0101-0101-0101-010101010101"] {
        lookup.values[0] = selector.into();
        let err = lookup.execute(&reg, true).await.unwrap_err();
        assert!(err.contains("Enter a context"), "{err}");
    }
    assert_eq!(Lookup.form(None, Some("")).values[1], "");
    assert_eq!(Lookup.form(None, None).values[1], ".");
    assert!(server.recorded.requests.lock().unwrap().is_empty());

    lookup.values[0] = "id:7".into();
    for (ctx, writer) in [(".billing", "int"), (".", "string")] {
        lookup.values[1] = ctx.into();
        let output = lookup.execute(&reg, true).await.unwrap();
        assert!(output.contains(&format!("context {ctx}\n")), "{output}");
        assert!(output.ends_with(&format!("\"{writer}\"")), "{output}");
    }
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    for (pair, prefix) in requests
        .as_chunks::<2>()
        .0
        .iter()
        .zip(["/contexts/.billing", ""])
    {
        assert!(pair[0].starts_with(&format!("GET {prefix}/schemas/ids/7 ")));
        assert!(pair[1].starts_with(&format!("GET {prefix}/schemas/ids/7/versions ")));
    }
}

#[tokio::test]
async fn successful_id_and_guid_lookups_only_expose_public_contract_details() {
    let guid = "01010101-0101-0101-0101-010101010101";
    let mut contract = json!({
        "guid": guid, "schemaType":"AVRO", "schema":"\"string\"",
        "metadata":{"properties":{"owner":"shop","key":"private-value"},"sensitive":["key"]},
        "ruleSet":{"domainRules":[{"name":"protect","kind":"TRANSFORM","mode":"WRITEREAD",
            "type":"ENCRYPT","params":{"key":"private-param"}}]}
    });
    // CP's global GUID response has no numeric ID or subject attribution.
    let global = contract.to_string();
    contract["subject"] = json!(":.shop:orders");
    contract["version"] = json!(1);
    let server = serve(vec![
        route(
            "GET",
            "/contexts/.shop/schemas/ids/7",
            200,
            &contract.to_string(),
        ),
        route(
            "GET",
            "/contexts/.shop/schemas/ids/7/versions",
            200,
            r#"[{"subject":":.shop:orders","version":1}]"#,
        ),
        route("GET", &format!("/schemas/guids/{guid}"), 200, &global),
    ])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    for selector in ["id:7".to_owned(), format!("guid:{guid}")] {
        let output = action(Lookup, &[&selector, ".shop"])
            .execute(&reg, true)
            .await
            .unwrap();
        assert!(!output.contains("private-value") && !output.contains("private-param"));
        assert!(output.contains(&format!("GUID {guid}")));
        assert_eq!(output.contains(":.shop:orders@1"), selector == "id:7");
        let section = |label: &str| {
            let text = output
                .lines()
                .find_map(|line| line.strip_prefix(label))
                .unwrap();
            serde_json::from_str::<Value>(text).unwrap()
        };
        let metadata = section("Metadata: ");
        assert_eq!(metadata["properties"]["owner"], "shop");
        assert_eq!(metadata["properties"]["key"], "<redacted>");
        let rules = section("Rules: ");
        assert_eq!(rules["domainRules"][0]["type"], "ENCRYPT");
        assert!(rules["domainRules"][0].get("params").is_none());
    }
}

#[tokio::test]
async fn compatibility_distinguishes_incompatible_new_and_missing_targets() {
    let reason = r#"{errorType:"TYPE_MISMATCH", additionalInfo:"reader type: INT not compatible with writer type: STRING"}"#;
    let incompatible = json!({"is_compatible":false,"messages":[reason,"{oldSchemaVersion: 3}"]});
    let missing = r#"{"error_code":40401,"message":"Subject 'new' not found."}"#;
    let server = serve(vec![
        route(
            "POST",
            "/compatibility/subjects/orders/versions/3",
            200,
            &incompatible.to_string(),
        ),
        route(
            "POST",
            "/compatibility/subjects/new/versions/latest",
            404,
            missing,
        ),
        route(
            "POST",
            "/compatibility/subjects/new/versions/3",
            404,
            missing,
        ),
    ])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("candidate.avsc");
    std::fs::write(&file, r#""int""#).unwrap();
    let check = |subject: &str, version: &str| {
        action(
            Check,
            &[subject, file.to_str().unwrap(), "", "", "", version],
        )
    };
    let result = check("orders", "3").execute(&reg, true).await.unwrap();
    assert_eq!(
        result,
        format!("Incompatible with orders@3.\n{reason}\n{{oldSchemaVersion: 3}}")
    );
    let result = check("new", "latest").execute(&reg, true).await.unwrap();
    assert_eq!(result, "No existing versions of new.");
    let err = check("new", "3").execute(&reg, true).await.unwrap_err();
    assert!(err.contains("HTTP 404, error 40401"), "{err}");
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    for (request, target) in
        requests
            .iter()
            .zip(["orders/versions/3", "new/versions/latest", "new/versions/3"])
    {
        assert!(request.starts_with(&format!(
            "POST /compatibility/subjects/{target}?verbose=true "
        )));
        assert!(request.ends_with(r#"{"schema":"\"int\""}"#));
    }
}

#[tokio::test]
async fn latest_check_requires_http_and_registry_codes_to_agree() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("candidate.avsc");
    std::fs::write(&file, r#""int""#).unwrap();
    for (status, body) in [
        (403, r#"{"error_code":40401,"message":"Denied"}"#),
        (404, r#"{"error_code":40402,"message":"Version not found"}"#),
        (404, r#"{"error_code":40403,"message":"Schema not found"}"#),
        (404, "no such route"),
    ] {
        let mock = serve(vec![route(
            "POST",
            "/compatibility/subjects/orders/versions/latest",
            status,
            body,
        )])
        .await;
        let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
        let err = action(Check, &["orders", file.to_str().unwrap(), "", "", "", ""])
            .execute(&reg, true)
            .await
            .unwrap_err();
        assert!(err.contains(&format!("HTTP {status}")), "{err}");
        let reqs = mock.recorded.requests.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        assert!(
            reqs[0]
                .starts_with("POST /compatibility/subjects/orders/versions/latest?verbose=true ")
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_actions_recheck_the_compiled_dependency_when_the_post_returns() {
    use kaf_testkit::registry::{response_gate, serve_with};
    const REGISTER: &str = "/subjects/orders/versions";
    const CHECK: &str = "/compatibility/subjects/orders/versions/latest?verbose=true";
    const LATEST: &str = "/subjects/dep/versions/latest";
    let tmp = tempfile::tempdir().unwrap();
    for (name, root, import, kind, before, after) in [
        (
            "orders.avsc",
            r#"{"type":"record","name":"Order","fields":[{"name":"price","type":"Price"}]}"#,
            "Price",
            "AVRO",
            r#"{"type":"record","name":"Price","fields":[]}"#,
            r#"{"type":"record","name":"Price","fields":[{"name":"n","type":"int"}]}"#,
        ),
        (
            "orders.json",
            r#"{"$ref":"price.json"}"#,
            "price.json",
            "JSON",
            r#"{"type":"integer"}"#,
            r#"{"type":"string"}"#,
        ),
    ] {
        let file = tmp.path().join(name);
        std::fs::write(&file, root).unwrap();
        for (op, target, confirm) in [(Register, REGISTER, "orders"), (Check, CHECK, "")] {
            let (gate, hold) = response_gate();
            let server = serve_with(move |method, path, _, body| {
                let reply = match (method, path) {
                    ("GET", "/subjects/dep/versions/1" | LATEST) => json!({
                        "subject":"dep", "version":1, "id":7, "schemaType":kind,
                        "schema":if path == LATEST {after} else {before}
                    }),
                    ("POST", path) if path == target => {
                        let writer: Value = serde_json::from_str(body).unwrap();
                        assert_eq!(writer["schema"], root);
                        assert_eq!(
                            writer["references"],
                            json!([{"name":import,"subject":"dep","version":1}])
                        );
                        hold();
                        if path == CHECK {
                            json!({"is_compatible":true})
                        } else {
                            json!({"id":9})
                        }
                    }
                    _ => return (400, "{}".into(), vec![]),
                };
                (200, reply.to_string(), vec![])
            })
            .await;
            let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
            let form = action(
                op,
                &[
                    "orders",
                    file.to_str().unwrap(),
                    "",
                    &format!("{import}=dep@1"),
                    "",
                    confirm,
                ],
            );
            let (posted, ()) = tokio::join!(form.execute(&reg, false), async {
                gate.started().await;
                let err = reg
                    .version(
                        &Subject::new("dep"),
                        kaf_core::codec::Version::Latest,
                        false,
                    )
                    .await
                    .unwrap_err();
                assert!(err.to_string().contains("conflicting writers"), "{err}");
                gate.release();
            });
            let err = posted.unwrap_err();
            assert!(
                err.contains("conflicting writers") && err.contains("/subjects/dep/versions/1"),
                "{err}"
            );
            assert_eq!(server.recorded.count("POST", target), 1);
            assert_eq!(server.recorded.count("POST", "/subjects/orders"), 0);
        }
    }
}

#[tokio::test]
async fn interactive_register_only_reports_a_verified_version_after_id_only_success() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("orders.avsc");
    std::fs::write(&file, r#""string""#).unwrap();
    let subject = ":.shop:orders";
    let found = |id| json!({"subject":subject,"version":7,"id":id,"schema":"\"string\""});
    let mut conflict = found(42);
    conflict["schema"] = json!("\"int\"");
    let mut redirected = found(42);
    redirected["references"] = json!([{"name":"Dep","subject":":.::.private-ctx:dep","version":1}]);
    for (status, reply, suffix) in [
        (
            403,
            json!({"error_code":40301,"message":"private-value"}),
            Some(""),
        ),
        (200, found(41), Some("")),
        (200, found(42), Some(" v7")),
        // Unlike a missing version, a contradictory writer for the same ID
        // must never be reported as a successful ID-only registration.
        (200, conflict, None),
        (200, redirected, None),
    ] {
        let server = serve(vec![
            route(
                "POST",
                "/subjects/:.shop:orders/versions",
                200,
                r#"{"id":42}"#,
            ),
            route(
                "POST",
                "/subjects/:.shop:orders",
                status,
                &reply.to_string(),
            ),
        ])
        .await;
        let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        let output = action(
            Register,
            &[subject, file.to_str().unwrap(), "", "", "yes", subject],
        )
        .execute(&reg, false)
        .await;
        if let Some(suffix) = suffix {
            assert_eq!(
                output.unwrap(),
                format!("Registered {subject}{suffix} · ID 42")
            );
        } else {
            let err = output.unwrap_err();
            assert!(!err.contains("private-"));
            assert!(
                err.contains(&format!("conflicting writers for destination {subject}@7")),
                "{err}"
            );
        }
        let requests = server.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for (request, path) in requests.iter().zip(["/versions", ""]) {
            assert!(
                request.starts_with(&format!("POST /subjects/{subject}{path}?normalize=true "))
            );
            assert!(request.ends_with(r#"{"schema":"\"string\""}"#));
        }
    }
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
        let target = Subject::parse(&subject, None);
        for (kind, value, unset_code) in [
            (Compatibility, "FULL_TRANSITIVE", 40408),
            (Mode, "READONLY", 40409),
        ] {
            let set = |value: &str| match kind {
                Mode => action(kind, &["subject", &subject, value, "no", &subject]),
                _ => action(kind, &["subject", &subject, value, &subject]),
            };
            let read = async |inherit| match kind {
                Mode => reg.mode(Some(&target), inherit).await,
                _ => reg.compatibility_level(Some(&target), inherit).await,
            };
            let baseline = read(true).await.unwrap();
            assert_ne!(baseline, value);
            let applied = set(value).execute(&reg, false).await;
            let own = read(false).await;
            // Reset even if the PUT or read failed: READONLY blocks cleanup.
            let reset = set("inherit").execute(&reg, false).await;
            let cleared = read(false).await;
            if kind == Mode && cleared.is_ok() {
                let _ = reg.delete_mode(&target).await;
            }
            assert_eq!(applied.unwrap(), format!("subject {subject}: {value}"));
            assert_eq!(own.unwrap(), value);
            reset.unwrap();
            assert_eq!(cleared.unwrap_err().error_code(), Some(unset_code));
            assert_eq!(read(true).await.unwrap(), baseline);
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
    // Evolve the imported writer twice. A targeted purge must preserve
    // both siblings, while "all" must remove both even across a version gap.
    let path = files.path().join("evolved.json");
    let reference = format!("address.json={dependency}@1");
    for version in [2, 3] {
        let schema = json!({"type":"object", "title":format!("Order v{version}"),
            "properties":{"to":{"$ref":"address.json"}}});
        std::fs::write(&path, schema.to_string()).unwrap();
        action(
            Register,
            &[
                &writer,
                path.to_str().unwrap(),
                "",
                &reference,
                "yes",
                &writer,
            ],
        )
        .execute(&reg, false)
        .await
        .unwrap();
    }
    for (subject, version, removed, survivors, before) in [
        (&writer, "2", &[2][..], &[1, 3][..], &[1, 2, 3][..]),
        (&writer, "all", &[1, 3][..], &[][..], &[1, 3][..]),
        (&dependency, "all", &[1][..], &[][..], &[1][..]),
    ] {
        let target = Subject::parse(subject, None);
        assert_eq!(reg.versions(&target, false).await.unwrap(), before);
        for (kind, label, with_deleted) in [
            (Delete, "Soft-deleted", before),
            (Purge, "Permanently deleted", survivors),
        ] {
            let output = action(kind, &[subject, version, subject])
                .execute(&reg, false)
                .await
                .unwrap();
            assert_eq!(output, format!("{label} {subject} versions {removed:?}."));
            for (deleted, expected) in [(false, survivors), (true, with_deleted)] {
                let versions = reg.versions(&target, deleted).await;
                if expected.is_empty() {
                    assert_eq!(versions.unwrap_err().error_code(), Some(40401));
                } else {
                    assert_eq!(versions.unwrap(), expected);
                }
            }
        }
    }
}
