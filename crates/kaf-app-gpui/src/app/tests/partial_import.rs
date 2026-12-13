//! A failed import can change both the open version history and the list's IDs.

use std::sync::atomic::{AtomicBool, Ordering};

use kaf_core::codec::{RegistryClient, RegistryConfig};
use kaf_core::schema_admin::ActionKind;
use kaf_testkit::registry::{Mock, serve_with};
use serde_json::{Value, json};

use super::*;
use crate::admin;

const ADDRESS: &str = "address-value";
const INVOICE: &str = "invoice-value";
const OLD: &str = r#"{"type":"record","name":"Address","namespace":"billing","fields":[{"name":"city","type":"string"}]}"#;
const NEW: &str = r#"{"type":"record","name":"Address","namespace":"billing","fields":[{"name":"city","type":"string"},{"name":"country","type":"string","default":""}]}"#;
const PARENT: &str = r#"{"type":"record","name":"Invoice","namespace":"billing","fields":[{"name":"to","type":"billing.Address"}]}"#;

fn backup() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let reference = json!({"name":"billing.Address", "subject":ADDRESS, "version":3});
    for (name, version, id, schema, references) in [
        (ADDRESS, 3, 10, NEW, json!([])),
        (INVOICE, 1, 11, PARENT, json!([reference])),
    ] {
        let subject = dir.path().join(name);
        std::fs::create_dir(&subject).unwrap();
        let data = json!({"subject":name, "version":version, "id":id,
            "schema_type":"avro", "schema":schema, "references":references});
        std::fs::write(subject.join(format!("v{version}.json")), data.to_string()).unwrap();
    }
    dir
}

// As in confluent-lifecycle-8.4.1.json, both lookups return 40403 and the
// registration supplies the destination version. The parent adds a required
// field without a default, so BACKWARD rejects it (409/40901).
async fn registry() -> Mock {
    let registered = AtomicBool::new(false);
    serve_with(move |method, target, _, body| {
        let saved = registered.load(Ordering::Acquire);
        let version = |subject, version, id, schema| {
            json!({"subject":subject, "version":version, "id":id, "schemaType":"AVRO",
                "schema":schema, "deleted":false})
        };
        let data = match (method, target) {
            ("GET", "/subjects") => json!([ADDRESS, INVOICE]),
            ("GET", "/contexts") => json!(["."]),
            ("GET", "/config?defaultToGlobal=true" | "/config/address-value") => {
                json!({"compatibilityLevel":"BACKWARD"})
            }
            ("GET", "/mode?defaultToGlobal=true" | "/mode/address-value?defaultToGlobal=true") => {
                json!({"mode":"READWRITE"})
            }
            ("GET", "/subjects/address-value/versions/latest/referencedby") => json!([]),
            ("GET", "/subjects/address-value/versions") if saved => json!([1, 2]),
            ("GET", "/subjects/address-value/versions") => json!([1]),
            ("GET", "/subjects/address-value/versions/2" | "/subjects/address-value/versions/latest") if saved => {
                version(ADDRESS, 2, 3, NEW)
            }
            ("GET", "/subjects/address-value/versions/1" | "/subjects/address-value/versions/latest") => {
                version(ADDRESS, 1, 1, OLD)
            }
            ("GET", "/subjects/invoice-value/versions/latest") => {
                version(INVOICE, 1, 2, r#"{"type":"record","name":"Invoice","namespace":"billing","fields":[]}"#)
            }
            ("POST", path) => {
                // The backup points at v3, but both the lookup and registration
                // of the parent must use the newly assigned v2.
                let expected = if saved {
                    json!({"schema":PARENT,"references":[{"name":"billing.Address","subject":ADDRESS,"version":2}]})
                } else {
                    json!({"schema":NEW})
                };
                assert_eq!(serde_json::from_str::<Value>(body).unwrap(), expected);
                match (path, saved) {
                    ("/subjects/address-value", false) | ("/subjects/invoice-value", true) => {
                        return (404, r#"{"error_code":40403,"message":"Schema not found"}"#.into(), vec![]);
                    }
                    ("/subjects/address-value/versions", false) => {
                        registered.store(true, Ordering::Release);
                        json!({"id":3,"version":2,"schemaType":"AVRO","schema":NEW})
                    }
                    ("/subjects/invoice-value/versions", true) => {
                        return (409, r#"{"error_code":40901,"message":"Schema being registered is incompatible with an earlier schema for subject invoice-value"}"#.into(), vec![]);
                    }
                    _ => panic!("unexpected registration step: {path}"),
                }
            }
            _ => panic!("unexpected {method} {target}"),
        };
        (200, data.to_string(), vec![])
    }).await
}

#[gpui::test]
fn partial_import_retains_parent_error_and_refreshes_dependency(cx: &mut TestAppContext) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mock = rt.block_on(registry());
    let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    let (mut worker, mut replies) = crate::it::ctx_for(None, Some(Ok(reg.into())), false);
    worker.cluster = 1;
    let (mut rig, cx) = setup(cx, "dev");
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        app.synthetic = false;
        app.open_subject(ADDRESS, None, w, cx);
    });
    let read = |rig: &mut Rig, expected_pin: Option<i32>| {
        let [
            Cmd::ListSubjects(1, list, None),
            Cmd::SubjectDetail(1, detail, name, false, pin),
        ]: [Cmd; 2] = rig.drain_raw().try_into().unwrap()
        else {
            panic!("expected list and detail refreshes")
        };
        assert_eq!(name, ADDRESS);
        assert_eq!(pin, expected_pin);
        rt.block_on(async {
            tokio::join!(
                admin::list_subjects(worker.clone(), list, None),
                admin::subject_detail(worker.clone(), detail, name, false, pin),
            );
        });
        (list, detail)
    };
    let refresh = |rig: &mut Rig,
                   cx: &mut gpui::VisualTestContext,
                   after: Option<u64>,
                   replies: &mut mpsc::Receiver<Msg>| {
        let (list, detail) = read(rig, after.map(|_| 1));
        if let Some(write) = after {
            assert!(list > write && detail > write);
        }
        rig.view.update_in(cx, |app, _, cx| {
            app.handle(replies.try_recv().unwrap(), cx);
            app.handle(replies.try_recv().unwrap(), cx);
        });
        let [Cmd::EnrichSubjects(1, names, generation)]: [Cmd; 1] =
            rig.drain_raw().try_into().unwrap()
        else {
            panic!("expected fresh enrichment")
        };
        assert_eq!(generation, list);
        assert_eq!(names, [ADDRESS, INVOICE]);
        rt.block_on(admin::enrich_subjects(worker.clone(), names, generation));
        rig.view
            .update_in(cx, |app, _, cx| app.handle(replies.try_recv().unwrap(), cx));
        cx.run_until_parked();
    };
    refresh(&mut rig, cx, None, &mut replies);
    rig.view.read_with(cx, |app, _| {
        assert_eq!(app.schemas.infos[ADDRESS].id, 1);
        assert_eq!(app.subject.as_ref().unwrap().version().unwrap().schema, OLD);
    });

    // Hold two real pre-import worker replies per request type. Deliver one
    // pair while the new requests are loading (so only the IDs distinguish
    // them), and the other after the new history and IDs are on screen.
    let [late, racing] = std::array::from_fn(|_| {
        rig.view.update_in(cx, |app, _, _| {
            app.request_subjects();
            app.request_subject();
        });
        let (list, detail) = read(&mut rig, Some(1));
        let old = [replies.try_recv().unwrap(), replies.try_recv().unwrap()];
        assert!(
            old.iter()
                .any(|m| matches!(m, Msg::Subjects { req, result: Ok(_), .. } if *req == list))
        );
        assert!(old.iter().any(
            |m| matches!(m, Msg::SubjectDetail { req, result: Ok(d), .. }
            if *req == detail && d.version_count == 1 && d.versions[0].schema == OLD)
        ));
        old
    });

    let dir = backup();
    let path = dir.path().to_str().unwrap();
    cx.simulate_keystrokes("a up");
    cx.write_to_clipboard(ClipboardItem::new_string(path.to_owned()));
    cx.simulate_keystrokes(crate::platform_key("secondary-v"));
    cx.simulate_keystrokes("tab tab");
    cx.simulate_input("import");
    cx.dispatch_action(Submit);
    let [Cmd::SchemaAction(1, write, action)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap()
    else {
        panic!("expected import")
    };
    assert_eq!(action.kind, ActionKind::Import);
    assert_eq!(action.values, [path, "", "import"]);
    rt.block_on(admin::schema_action(worker.clone(), write, action));
    let error = rig.view.update_in(cx, |app, _, cx| {
        app.handle(replies.try_recv().unwrap(), cx);
        assert!(app.schemas.infos.is_empty());
        assert!(app.schemas.loading && app.subject.as_ref().unwrap().loading);
        let error = app.registry_dialog.as_ref().unwrap().error.clone().unwrap();
        assert!(
            error.contains(INVOICE) && error.contains("HTTP 409") && error.contains("40901"),
            "{error}"
        );
        for reply in racing {
            app.handle(reply, cx);
        }
        assert!(app.schemas.loading && app.subject.as_ref().unwrap().loading);
        assert_eq!(
            app.registry_dialog.as_ref().unwrap().error.as_ref(),
            Some(&error)
        );
        error
    });
    refresh(&mut rig, cx, Some(write), &mut replies);
    rig.view.update_in(cx, |app, _, cx| {
        for reply in late {
            app.handle(reply, cx);
        }
        assert_eq!(
            app.registry_dialog.as_ref().unwrap().error.as_ref(),
            Some(&error)
        );
        assert!(!app.schemas.loading && app.schemas.error.is_none());
        assert_eq!(app.schemas.name_at(0), Some(ADDRESS));
        let info = &app.schemas.infos[ADDRESS];
        assert_eq!((info.latest, info.id), (2, 3));
        assert_eq!(app.schemas.infos[INVOICE].id, 2);
        let subject = app.subject.as_ref().unwrap();
        assert!(!subject.loading && subject.error.is_none());
        assert_eq!(subject.detail.as_ref().unwrap().version_count, 2);
    });
    assert!(rig.drain_raw().is_empty(), "late list restarted enrichment");
    cx.simulate_keystrokes("escape up"); // close the error, select the newly registered version
    rig.view.read_with(cx, |app, _| {
        let version = app.subject.as_ref().unwrap().version().unwrap();
        assert_eq!(
            (version.version, version.id, version.schema.as_str()),
            (2, 3, NEW)
        );
    });
}
