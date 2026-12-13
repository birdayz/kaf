//! The CLI and both interactive file actions must compile and send the same
//! owner-relative bindings, even when the profile selects another context.

use std::process::Command;

use kaf_core::codec::registry::RegistryError;
use kaf_core::codec::{CodecError, RegistryClient, RegistryConfig, SchemaType, Subject};
use kaf_core::schema_admin::ActionKind;
use kaf_core::schema_file;
use kaf_testkit::registry::{route, serve};
use serde_json::{Value, json};

const WRITER: &str = r#"{"type":"record","name":"Invoice","fields":[
    {"name":"a","type":"Local"},{"name":"b","type":"Global"}
]}"#;

fn dependency(subject: &str, version: i32, name: &str) -> String {
    // ID 9 denotes different writers in the two contexts.
    let schema = json!({"type":"record", "name":name, "fields":[]});
    json!({"subject":subject, "id":9, "version":version, "schema":schema.to_string()}).to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_and_check_resolve_latest_against_the_qualified_owner() {
    exercise(
        ":.billing:invoice",
        ["Local=dep@latest", "Global=:.:dep"],
        [
            "/subjects/:.billing:dep/versions/latest",
            "/subjects/dep/versions/latest",
        ],
        ":.:dep",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_default_owner_compiles_bare_numeric_references_in_default_context() {
    // The dependency should stay bare on the wire here. Local compilation
    // must not reinterpret it relative to the configured .profile context.
    exercise(
        ":.:invoice",
        ["Local=:.billing:dep@7", "Global=dep@3"],
        [
            "/subjects/:.billing:dep/versions/7",
            "/subjects/dep/versions/3",
        ],
        "dep",
    )
    .await;
}

#[tokio::test]
#[ignore = "requires Confluent Schema Registry with contexts; run in CI"]
async fn confluent_references_bind_the_named_and_default_writers() {
    use kaf_core::codec::Version;
    use kaf_core::codec::registry::NewSchema;
    let Some(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY")
        .ok()
        .filter(|v| !v.is_empty())
    else {
        return eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping reference binding");
    };
    let reg = RegistryClient::new(RegistryConfig::new(&url)).unwrap();
    let cleanup = kaf_testkit::Cleanup::registry_only(&url);
    let base = kaf_testkit::unique("schema-cli-binding");
    let context = format!(".{base}");
    let owner = Subject::new(format!("{base}-invoice"));
    let named_owner = Subject::in_context(&owner.name, &context);
    let global = Subject::new(format!("{base}-dep"));
    let local = Subject::in_context(&global.name, &context);
    for subject in [&owner, &named_owner, &global, &local] {
        cleanup.subject(subject.qualified());
    }
    let namespace = base.replace('-', "_");
    for (subject, name, fields) in [
        (&global, "Global", json!([])),
        (&local, "Local", json!([])),
        (
            &local,
            "Local",
            json!([{"name":"city","type":"string","default":""}]),
        ),
    ] {
        let dep = json!({"type":"record", "name":name, "namespace":namespace, "fields":fields});
        let schema = NewSchema::new(SchemaType::Avro, dep.to_string());
        reg.register(subject, &schema, false).await.unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("invoice.avsc");
    let mut writer: Value = serde_json::from_str(WRITER).unwrap();
    writer["namespace"] = json!(namespace);
    std::fs::write(&file, writer.to_string()).unwrap();
    let mut action = ActionKind::Register.form(Some(&owner.qualified()), None);
    action.values[1] = file.to_str().unwrap().into();
    action.values[3] = format!(
        "{namespace}.Local={}@latest, {namespace}.Global={}",
        local.qualified(),
        global.name
    );
    action.values[5] = owner.qualified();
    action.execute(&reg, false).await.unwrap();
    let result = reg.version(&owner, Version::Latest, false).await.unwrap();
    assert_eq!(
        json!(result.references),
        json!([
            {"name":format!("{namespace}.Local"),"subject":local.qualified(),"version":2},
            {"name":format!("{namespace}.Global"),"subject":global.name,"version":1}
        ])
    );

    // CP 8.4.1 prepends the owner's context to an explicit default subject
    // (:.ctx::.:dep). Report the refusal; never retry as a relative subject.
    action.values[0] = named_owner.qualified();
    action.values[3] = format!(
        "{namespace}.Local={}@latest, {namespace}.Global=:.:{}",
        global.name, global.name
    );
    action.values[5] = named_owner.qualified();
    let err = action.execute(&reg, false).await.unwrap_err();
    assert!(err.contains("42201"), "{err}");
    assert!(
        reg.versions(&named_owner, false)
            .await
            .unwrap_err()
            .is_not_found()
    );
}

const LIMIT: usize = 8 * 1024 * 1024;

fn with_metadata(subject: &str, name: &str, bytes: usize) -> String {
    let mut doc: Value = serde_json::from_str(&dependency(subject, 1, name)).unwrap();
    doc["metadata"] = json!({"properties":{"note":"x".repeat(bytes)}});
    doc.to_string()
}

#[tokio::test]
async fn prepare_charges_all_bindings_before_fetch_and_shares_one_budget_for_latest() {
    let owner = Subject::new("invoice");
    let server = serve(vec![
        route(
            "GET",
            "/subjects/local/versions/latest",
            200,
            &with_metadata("local", "Local", LIMIT / 2),
        ),
        route(
            "GET",
            "/subjects/global/versions/latest",
            200,
            &with_metadata("global", "Global", LIMIT / 2),
        ),
    ])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let err = schema_file::prepare(
        &reg,
        &owner,
        SchemaType::Avro,
        WRITER.into(),
        ["Local=local@latest"; 1025],
        "invoice.avsc",
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            err,
            schema_file::Error::Compile(CodecError::Registry(RegistryError::ReferenceLimit))
        ),
        "{err}"
    );
    assert!(server.recorded.requests.lock().unwrap().is_empty());

    let err = schema_file::prepare(
        &reg,
        &owner,
        SchemaType::Avro,
        WRITER.into(),
        ["Local=local", "Global=global@latest", "Extra=sentinel"],
        "invoice.avsc",
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            err,
            schema_file::Error::Latest {
                source: RegistryError::ReferenceLimit,
                ..
            }
        ),
        "{err}"
    );
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].starts_with("GET /subjects/local/versions/latest "));
    assert!(requests[1].starts_with("GET /subjects/global/versions/latest "));
}

#[tokio::test]
async fn prepare_pins_mixed_bindings_to_one_avro_dependency_in_either_order() {
    let body = dependency("dep", 1, "Local");
    let server = serve(vec![
        route("GET", "/subjects/dep/versions/latest", 200, &body),
        route("GET", "/subjects/dep/versions/1", 200, &body),
    ])
    .await;
    for (bindings, gets) in [
        (
            ["Local=dep@1", "Local=dep@latest", "Local=dep"],
            ["1", "latest"],
        ),
        (
            ["Local=dep", "Local=dep@latest", "Local=dep@1"],
            ["latest", "1"],
        ),
    ] {
        let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        let schema = schema_file::prepare(
            &reg,
            &Subject::new("invoice"),
            SchemaType::Avro,
            "\"Local\"".into(),
            bindings,
            "invoice.avsc",
        )
        .await
        .unwrap();
        assert_eq!(schema.schema().references.len(), 3);
        assert!(schema.schema().references.iter().all(|r| r.version == 1));
        let requests = std::mem::take(&mut *server.recorded.requests.lock().unwrap());
        // One verification per endpoint, not one fetch per binding.
        assert_eq!(requests.len(), gets.len());
        for (request, selector) in requests.iter().zip(gets) {
            assert!(request.starts_with(&format!("GET /subjects/dep/versions/{selector} ")));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflicting_latest_and_numbered_bindings_stop_both_callers_before_any_post() {
    let owner = ":.billing:invoice";
    let dep = ":.billing:dep";
    let pinned = "/subjects/:.billing:dep/versions/1";
    let latest = "/subjects/:.billing:dep/versions/latest";
    for (bindings, paths) in [
        (["Local=dep@1", "Local=dep@latest"], [pinned, latest]),
        (["Local=dep@latest", "Local=dep@1"], [latest, pinned]),
    ] {
        // If only the first document wins, this is a valid Avro registration.
        let mut other: Value = serde_json::from_str(&dependency(dep, 1, "Other")).unwrap();
        other["id"] = json!(10);
        other["references"] = json!([{"name":"Child","subject":"child","version":1}]);
        let server = serve(vec![
            route("GET", paths[0], 200, &dependency(dep, 1, "Local")),
            route("GET", paths[1], 200, &other.to_string()),
        ])
        .await;
        let dir = fixture(&server.url);
        std::fs::write(dir.path().join("invoice.avsc"), r#""Local""#).unwrap();
        for (kind, verb) in [
            (ActionKind::Register, "register"),
            (ActionKind::Check, "check"),
        ] {
            let output = cli(&dir, owner, verb, &bindings);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success() && output.stdout.is_empty(),
                "{stderr}"
            );
            assert!(stderr.contains("conflicting writers"), "{stderr}");
            let err = interactive(&dir, &server.url, owner, kind, &bindings)
                .await
                .unwrap_err();
            assert!(err.contains("Unexpected registry response"), "{err}");
            // No child GET, lookup, compatibility check or registration.
            let requests = std::mem::take(&mut *server.recorded.requests.lock().unwrap());
            assert_eq!(requests.len(), 4, "{requests:?}");
            for (request, path) in requests.iter().zip(paths.into_iter().cycle()) {
                assert!(request.starts_with(&format!("GET {path} ")), "{request}");
            }
        }
    }
}

#[tokio::test]
async fn prepare_rejects_full_size_latest_before_caching_the_numbered_version() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    for (binding, chunked) in [("Local=dep", false), ("Local=dep@latest", true)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for version in ["latest", "1"] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut lines = BufReader::new(&mut socket).lines();
                let request = lines.next_line().await.unwrap().unwrap();
                assert!(
                    request.starts_with(&format!("GET /subjects/dep/versions/{version} ")),
                    "{request}"
                );
                while !lines.next_line().await.unwrap().unwrap().is_empty() {}
                let body = if version == "latest" {
                    with_metadata("dep", "Wrong", LIMIT)
                } else {
                    dependency("dep", 1, "Local")
                };
                let head =
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\n";
                if chunked && version == "latest" {
                    let (a, b) = body.split_at(LIMIT / 2);
                    let response = format!(
                        "{head}Transfer-Encoding: chunked\r\n\r\n{:x}\r\n{a}\r\n{:x}\r\n{b}\r\n0\r\n\r\n",
                        a.len(),
                        b.len()
                    );
                    // The client may close the socket at the byte limit.
                    let _ = socket.write_all(response.as_bytes()).await;
                } else {
                    let response = format!("{head}Content-Length: {}\r\n\r\n", body.len());
                    socket.write_all(response.as_bytes()).await.unwrap();
                    let sent = socket.write_all(body.as_bytes()).await;
                    if version == "1" {
                        sent.unwrap();
                    }
                }
            }
        });
        let reg = RegistryClient::new(RegistryConfig::new(&url)).unwrap();
        let owner = Subject::new("invoice");
        let err = schema_file::prepare(
            &reg,
            &owner,
            SchemaType::Avro,
            "\"Local\"".into(),
            [binding],
            "invoice.avsc",
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err,
                schema_file::Error::Latest {
                    source: RegistryError::ReferenceLimit,
                    ..
                }
            ),
            "{err}"
        );
        // Latest always bypasses the read cache. Retry the numbered version
        // on this same client to prove that the rejected response wasn't stored.
        schema_file::prepare(
            &reg,
            &owner,
            SchemaType::Avro,
            "\"Local\"".into(),
            ["Local=dep@1"],
            "invoice.avsc",
        )
        .await
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }
}

fn fixture(url: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("invoice.avsc");
    std::fs::write(&file, WRITER).unwrap();
    let config = dir.path().join("config");
    std::fs::write(
        &config,
        format!(
            "current-cluster: test
clusters:
  - name: test
    brokers: [localhost:9092]
    schema-registry-url: {}
    schema-registry: {{context: .profile}}
",
            url
        ),
    )
    .unwrap();
    dir
}

fn command(dir: &tempfile::TempDir) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_kaf"));
    cmd.env("KAF_CONFIG", dir.path().join("config"))
        .env("HOME", dir.path())
        .env("XDG_CACHE_HOME", dir.path())
        .env_remove("KAF_CLUSTER")
        .env_remove("KAF_SCHEMA_REGISTRY");
    cmd
}

fn cli(
    dir: &tempfile::TempDir,
    owner: &str,
    verb: &str,
    bindings: &[&str],
) -> std::process::Output {
    let selector = if verb == "check" {
        format!("{owner}@2")
    } else {
        owner.to_owned()
    };
    command(dir)
        .args(["schema", verb, &selector])
        .args(bindings.iter().flat_map(|&binding| ["--ref", binding]))
        .arg("-f")
        .arg(dir.path().join("invoice.avsc"))
        .output()
        .unwrap()
}

async fn interactive(
    dir: &tempfile::TempDir,
    url: &str,
    owner: &str,
    kind: ActionKind,
    bindings: &[&str],
) -> Result<String, String> {
    let mut cfg = RegistryConfig::new(url);
    cfg.context = ".profile".into();
    let reg = RegistryClient::new(cfg).unwrap();
    let checking = kind == ActionKind::Check;
    let mut action = kind.form(Some(owner), Some(".profile"));
    action.values[1] = dir.path().join("invoice.avsc").to_str().unwrap().into();
    action.values[3] = bindings.join(", ");
    action.values[5] = if checking { "2" } else { owner }.into();
    action.execute(&reg, checking).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registration_requires_a_real_lookup_miss_and_a_trustworthy_dry_run() {
    for (status, body, lookup_miss, new_subject) in [
        (
            404,
            r#"{"error_code":40401,"message":"Subject not found"}"#,
            true,
            true,
        ),
        (
            404,
            r#"{"error_code":40402,"message":"Version not found"}"#,
            false,
            false,
        ),
        (
            404,
            r#"{"error_code":40403,"message":"Schema not found"}"#,
            true,
            false,
        ),
        (404, "route not found", false, false),
        (
            403,
            r#"{"error_code":40401,"message":"Denied"}"#,
            false,
            false,
        ),
    ] {
        let server = serve(vec![
            route("POST", "/subjects/lookup", status, body),
            route(
                "POST",
                "/subjects/lookup/versions",
                200,
                r#"{"id":7,"version":1}"#,
            ),
            route(
                "POST",
                "/subjects/check",
                404,
                r#"{"error_code":40403,"message":"Schema not found"}"#,
            ),
            route(
                "POST",
                "/compatibility/subjects/check/versions/latest",
                status,
                body,
            ),
        ])
        .await;
        let dir = fixture(&server.url);
        let file = dir.path().join("simple.avsc");
        std::fs::write(&file, r#""string""#).unwrap();
        for args in [
            &["register", ":.:lookup"][..],
            &["register", ":.:check", "--dry-run"],
            &["check", ":.:check"],
        ] {
            let out = command(&dir)
                .arg("schema")
                .args(args)
                .arg("-f")
                .arg(&file)
                .output()
                .unwrap();
            let err = String::from_utf8_lossy(&out.stderr);
            let expected = if args[1] == ":.:lookup" {
                lookup_miss
            } else {
                new_subject
            };
            assert_eq!(
                out.status.success(),
                expected,
                "{args:?} {status} {body}: {err}"
            );
            if !expected {
                if status == 403 {
                    assert!(
                        err.contains("40401") && !err.contains("subject not found"),
                        "{err}"
                    );
                }
                assert!(err.contains(&format!("HTTP {status}")), "{err}");
                assert!(out.stdout.is_empty());
                assert!(!err.contains("kaf schemas"), "{err}");
            }
            let reqs = std::mem::take(&mut *server.recorded.requests.lock().unwrap());
            let paths: Vec<_> = reqs
                .iter()
                .map(|r| r.split_whitespace().nth(1).unwrap())
                .collect();
            let check = "/compatibility/subjects/check/versions/latest?verbose=true";
            match (args[1], args[0]) {
                (":.:lookup", _) if lookup_miss => {
                    assert_eq!(paths, ["/subjects/lookup", "/subjects/lookup/versions"])
                }
                (":.:lookup", _) => assert_eq!(paths, ["/subjects/lookup"]),
                (_, "register") => assert_eq!(paths, ["/subjects/check", check]),
                _ => assert_eq!(paths, [check]),
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_confirmed_absent_override_makes_reset_idempotent() {
    for (verb, kind, path, unset, wrong, value) in [
        (
            "compat",
            ActionKind::Compatibility,
            "/config/orders",
            40408,
            40409,
            r#"{"compatibilityLevel":"BACKWARD"}"#,
        ),
        (
            "mode",
            ActionKind::Mode,
            "/mode/orders",
            40409,
            40408,
            r#"{"mode":"READWRITE"}"#,
        ),
    ] {
        let error = |code| json!({"error_code":code,"message":"private"}).to_string();
        for (status, body, absent) in [
            (404, error(unset), true),
            (404, error(wrong), false),
            (404, error(40401), false),
            (404, "route not found".into(), false),
            (403, error(unset), false),
        ] {
            let mut read = route("GET", path, 200, value);
            if absent {
                read.responses.push_front((status, body.clone(), vec![]));
            }
            let server = serve(vec![route("DELETE", path, status, &body), read]).await;
            let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
            let mut form = kind.form(Some("orders"), None);
            form.values[2] = "inherit".into();
            *form.values.last_mut().unwrap() = "orders".into();
            let result = form.execute(&reg, false).await;
            let out = command(&fixture(&server.url))
                .args(["schema", verb, ":.:orders", "--unset", "-o", "json"])
                .output()
                .unwrap();
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(
                out.status.success(),
                absent,
                "{verb} {status} {body}: {err}"
            );
            if absent {
                assert!(result.unwrap().contains("inherits"));
                let row: Value = serde_json::from_slice(&out.stdout).unwrap();
                assert_eq!(row["source"], "global");
            } else {
                for message in [err.into_owned(), result.unwrap_err()] {
                    assert!(message.contains(&format!("HTTP {status}")), "{message}");
                    assert!(!message.contains("private"), "{message}");
                }
                assert!(out.stdout.is_empty());
            }
            let calls = server.recorded.requests.lock().unwrap();
            assert_eq!(calls.len(), if absent { 4 } else { 2 });
            assert!(
                calls[..2]
                    .iter()
                    .all(|r| r.starts_with(&format!("DELETE {path} ")))
            );
            if absent {
                assert!(calls[2].starts_with(&format!("GET {path} ")));
                assert!(calls[3].starts_with(&format!("GET {path}?defaultToGlobal=true ")));
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn matching_confirmation_cannot_retarget_subject_mutations() {
    let server = serve(vec![]).await;
    let dir = fixture(&server.url);
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    for name in [
        ":..:orders",
        ":..billing:orders",
        ":.src::.other:orders",
        ":.::.other:orders",
        ":.src:",
        ":.src:.",
        ":.src:..",
    ] {
        for (kind, index, value) in [
            (ActionKind::Purge, 1, "all"),
            (ActionKind::Delete, 1, "2"),
            (ActionKind::Mode, 2, "READONLY"),
            (ActionKind::Compatibility, 2, "inherit"),
            (ActionKind::Register, 1, "missing.avsc"),
        ] {
            let mut action = kind.form(Some(name), None);
            action.values[index] = value.into();
            // Validate before asking for confirmation or reading a file. Even
            // repeating the invalid input verbatim cannot authorize the target.
            for confirmation in ["", name] {
                *action.values.last_mut().unwrap() = confirmation.into();
                let err = action.execute(&reg, false).await.unwrap_err();
                assert!(err.contains("ambiguous subject"), "{kind:?}: {err}");
            }
        }
        for args in [
            ["delete", name, "--permanent", "-y"],
            ["mode", name, "--set", "READONLY"],
            ["compat", name, "--set", "FULL"],
        ] {
            let output = command(&dir).arg("schema").args(args).output().unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1), "{args:?}: {stderr}");
            assert!(stderr.contains("ambiguous subject"), "{args:?}: {stderr}");
        }
        assert!(server.recorded.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ambiguous_owners_and_file_bindings_stop_before_the_first_lookup() {
    let server = serve(vec![]).await;
    let dir = fixture(&server.url);
    for (owner, binding) in [
        (":..:orders", "Global=dep@1"),
        (":..billing:orders", "Global=dep@1"),
        (":.billing:orders", "Global=:..:dep@1"),
        (":.:orders", "Global=:..billing:dep@latest"),
        (":.billing:orders", "Global=:.src::.other:dep"),
        (":.::.other:orders", "Global=dep@1"),
        (":.:orders", "Global=:.::.other:dep@1"),
        (":.billing:orders", "Global=:.::.other:dep@latest"),
        (":.billing:orders", "Global=:.src:"),
        (":.billing:orders", "Global=:.src:.@1"),
    ] {
        for (kind, verb) in [
            (ActionKind::Register, "register"),
            (ActionKind::Check, "check"),
        ] {
            let refs = ["Local=first@latest", binding];
            let output = cli(&dir, owner, verb, &refs);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1), "{stderr}");
            assert!(stderr.contains("ambiguous subject"), "{stderr}");
            let err = interactive(&dir, &server.url, owner, kind, &refs)
                .await
                .unwrap_err();
            assert!(err.contains("ambiguous subject"), "{err}");
            assert!(server.recorded.requests.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn direct_registry_methods_reject_ambiguous_subjects_and_references() {
    use kaf_core::codec::Version;
    use kaf_core::codec::registry::{NewSchema, Reference};
    let server = serve(vec![]).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let bad = Subject::parse(":.::.other:orders", None);
    let owner = Subject::new("orders");
    let plain = NewSchema::new(SchemaType::Avro, "\"int\"");
    let mut invalid = NewSchema::new(SchemaType::Avro, WRITER);
    invalid.references.push(Reference {
        name: "Local".into(),
        subject: ":.::.other:dep".into(),
        version: 1,
    });
    // The second binding would otherwise coalesce with the first after
    // stripping the outer default qualifier. Check all names before fetching.
    invalid.references.insert(
        0,
        Reference {
            name: "Local".into(),
            subject: ":.other:dep".into(),
            version: 1,
        },
    );
    assert!(
        reg.resolve_references(&invalid.references, ".")
            .await
            .is_err()
    );
    for (target, schema) in [(&bad, &plain), (&owner, &invalid)] {
        assert!(reg.register(target, schema, false).await.is_err());
        assert!(reg.lookup(target, schema, false).await.is_err());
        assert!(
            reg.check_compatibility(target, Version::Latest, schema, false)
                .await
                .is_err()
        );
    }
    assert!(reg.versions(&bad, true).await.is_err());
    assert!(reg.version(&bad, Version::Number(1), true).await.is_err());
    assert!(reg.referenced_by(&bad, Version::Latest).await.is_err());
    assert!(reg.delete_subject(&bad, true).await.is_err());
    assert!(
        reg.delete_version(&bad, Version::Number(1), true)
            .await
            .is_err()
    );
    assert!(reg.set_mode(Some(&bad), "READONLY", false).await.is_err());
    assert!(reg.delete_compatibility_level(&bad).await.is_err());
    assert!(server.recorded.requests.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_binding_errors_stop_both_callers_before_any_post() {
    let owner = ":.billing:invoice";
    let path = "/subjects/:.billing:dep/versions/latest";
    for (status, code, exit, hint, action_hint) in [
        (404, 40401, 3, "kaf schemas", "context, subject and version"),
        (403, 40301, 4, "lack permission", "permissions"),
    ] {
        let body = json!({"error_code":code, "message":"echoed-secret"}).to_string();
        let server = serve(vec![route("GET", path, status, &body)]).await;
        let dir = fixture(&server.url);
        let check_requests = || {
            let requests = std::mem::take(&mut *server.recorded.requests.lock().unwrap());
            assert_eq!(requests.len(), 1, "{requests:?}");
            assert!(
                requests[0].starts_with(&format!("GET {path} ")),
                "{requests:?}"
            );
        };
        for (kind, verb) in [
            (ActionKind::Register, "register"),
            (ActionKind::Check, "check"),
        ] {
            if status == 404 {
                // Even a valid preceding binding must not trigger I/O before syntax validation.
                let invalid = ["Local=dep@latest", "=dep@latest"];
                let output = cli(&dir, owner, verb, &invalid);
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert_eq!(output.status.code(), Some(1), "{stderr}");
                assert!(
                    stderr.contains("invalid --ref: expected NAME=SUBJECT"),
                    "{stderr}"
                );
                let err = interactive(&dir, &server.url, owner, kind, &invalid)
                    .await
                    .unwrap_err();
                assert!(err.contains("expected NAME=SUBJECT"), "{err}");
                assert!(server.recorded.requests.lock().unwrap().is_empty());
            }
            let bindings = ["Local=dep@latest"];
            let output = cli(&dir, owner, verb, &bindings);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(exit), "{stderr}");
            assert!(output.stdout.is_empty());
            assert!(
                stderr.contains(hint) && stderr.contains(&code.to_string()),
                "{stderr}"
            );
            assert!(!stderr.contains("echoed-secret"));
            check_requests();
            let err = interactive(&dir, &server.url, owner, kind, &bindings)
                .await
                .unwrap_err();
            assert!(
                err.contains(action_hint) && err.contains(&format!("HTTP {status}, error {code}")),
                "{err}"
            );
            assert!(!err.contains("echoed-secret"));
            check_requests();
        }
    }
}

async fn exercise(owner: &str, bindings: [&str; 2], gets: [&str; 2], default_dep: &str) {
    let name = owner.strip_prefix(":.:").unwrap_or(owner);
    let lookup = format!("/subjects/{name}");
    let register = format!("{lookup}/versions");
    let check = format!("/compatibility{lookup}/versions/2");
    // Replay the registration behavior measured on CP 8.4.1 above. In both
    // directions the serialized dependency identities must remain intact.
    let explicit_default = default_dep.starts_with(":.:");
    let registration = if explicit_default {
        route(
            "POST",
            &register,
            422,
            r#"{"error_code":42201,"message":"No schema reference found for subject :.billing::.:dep"}"#,
        )
    } else {
        route("POST", &register, 200, r#"{"id":10,"version":3}"#)
    };
    let server = serve(vec![
        route(
            "GET",
            gets[0],
            200,
            &dependency(":.billing:dep", 7, "Local"),
        ),
        route("GET", gets[1], 200, &dependency("dep", 3, "Global")),
        route(
            "POST",
            &lookup,
            404,
            r#"{"error_code":40403,"message":"Schema not found"}"#,
        ),
        registration,
        route("POST", &check, 200, r#"{"is_compatible":true}"#),
    ])
    .await;
    let dir = fixture(&server.url);
    let expected = json!([
        {"name":"Local","subject":":.billing:dep","version":7},
        {"name":"Global","subject":default_dep,"version":3}
    ]);
    for (kind, verb) in [
        (ActionKind::Register, "register"),
        (ActionKind::Check, "check"),
    ] {
        let checking = kind == ActionKind::Check;
        let output = cli(&dir, owner, verb, &bindings);
        let refused = !checking && explicit_default;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.success(), !refused, "{verb}: {stderr}");
        if refused {
            assert!(stderr.contains("42201"), "{stderr}");
        }
        let result = interactive(&dir, &server.url, owner, kind, &bindings).await;
        if refused {
            assert!(result.unwrap_err().contains("42201"));
        } else {
            result.unwrap();
        }

        let requests = std::mem::take(&mut *server.recorded.requests.lock().unwrap());
        let post = if checking { &check } else { &register };
        let mut paths = Vec::new();
        for request in &requests {
            let (head, body) = request.split_once("\r\n\r\n").unwrap();
            let path = head
                .split_whitespace()
                .nth(1)
                .unwrap()
                .split('?')
                .next()
                .unwrap();
            paths.push(path);
            if head.starts_with("POST ") {
                let sent: Value = serde_json::from_str(body).unwrap();
                assert_eq!(sent["references"], expected, "{path}");
            }
        }
        // The CLI looks up an existing registration first; the interactive
        // action registers directly. Both use a fresh client per invocation.
        let mut expected_paths = gets.to_vec();
        if !checking {
            expected_paths.push(&lookup);
        }
        expected_paths.extend([post.as_str(), gets[0], gets[1], post.as_str()]);
        assert_eq!(paths, expected_paths);
    }
}
