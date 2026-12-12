//! The CLI and both interactive file actions must compile and send the same
//! owner-relative bindings, even when the profile selects another context.

use std::process::Command;

use kaf_core::codec::{RegistryClient, RegistryConfig};
use kaf_core::schema_admin::ActionKind;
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
    use kaf_core::codec::registry::{NewSchema, SchemaType};
    use kaf_core::codec::{Subject, Version};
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
            server.url
        ),
    )
    .unwrap();
    let expected = json!([
        {"name":"Local","subject":":.billing:dep","version":7},
        {"name":"Global","subject":default_dep,"version":3}
    ]);
    for (kind, verb) in [
        (ActionKind::Register, "register"),
        (ActionKind::Check, "check"),
    ] {
        let checking = kind == ActionKind::Check;
        let selector = if checking {
            format!("{owner}@2")
        } else {
            owner.to_owned()
        };
        let output = Command::new(env!("CARGO_BIN_EXE_kaf"))
            .env("KAF_CONFIG", &config)
            .env("HOME", dir.path())
            .env("XDG_CACHE_HOME", dir.path())
            .env_remove("KAF_CLUSTER")
            .env_remove("KAF_SCHEMA_REGISTRY")
            .args([
                "schema",
                verb,
                &selector,
                "--ref",
                bindings[0],
                "--ref",
                bindings[1],
                "-f",
            ])
            .arg(&file)
            .output()
            .unwrap();
        let refused = !checking && explicit_default;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.success(), !refused, "{verb}: {stderr}");
        if refused {
            assert!(stderr.contains("42201"), "{stderr}");
        }
        let mut cfg = RegistryConfig::new(&server.url);
        cfg.context = ".profile".into();
        let reg = RegistryClient::new(cfg).unwrap();
        let mut action = kind.form(Some(owner), Some(".profile"));
        action.values[1] = file.to_str().unwrap().into();
        action.values[3] = bindings.join(", ");
        action.values[5] = if checking { "2" } else { owner }.into();
        let result = action.execute(&reg, checking).await;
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
