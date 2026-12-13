//! Version reporting starts a fresh plan, but must still check the registration's
//! original owner and dependency pins. No prepared-file proof backs these calls.
use super::*;
use kaf_testkit::registry::Mock;

fn assert_requests(mock: &Mock, calls: &[(&str, &str)], writer: &Value) {
    let requests = mock.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), calls.len(), "{requests:?}");
    for (request, &(method, path)) in requests.iter().zip(calls) {
        assert!(
            request.starts_with(&format!("{method} {path} HTTP/")),
            "{request}"
        );
        let body = request.split_once("\r\n\r\n").unwrap().1;
        if method == "POST" {
            assert_eq!(serde_json::from_str::<Value>(body).unwrap(), *writer);
        } else {
            assert!(body.is_empty());
        }
    }
}

#[tokio::test]
async fn registration_proof_binds_the_client_subject_id_and_guid() {
    let orders = Subject::new("orders");
    let other = Subject::new("other");
    let namesake = Subject::in_context("orders", "sales");
    let schema = NewSchema::new(SchemaType::Json, "{}");
    let writer = json!({"schemaType":"JSON", "schema":"{}"});
    let mut found = order();
    found["guid"] = json!(A);
    for numbered in [false, true] {
        let reply = if numbered {
            json!({"id":7, "version":3, "guid":A, "schemaType":"JSON", "schema":"{}"})
        } else {
            json!({"id":7})
        };
        let mock = serve(vec![
            route("POST", REGISTER, 200, &reply.to_string()),
            route("POST", LOOKUP, 200, &found.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        let peer = client(&mock.url);
        let original = reg.register(&orders, &schema, false).await.unwrap();
        assert_eq!(original.version, numbered.then_some(3));
        assert_eq!(original.guid.as_deref(), numbered.then_some(A));
        let mut edited_id = original.clone();
        edited_id.id = 8;
        let mut edited_guid = original.clone();
        edited_guid.guid = Some(B.into());
        for (case, receiver, owner, receipt) in [
            ("subject", &reg, &other, &original),
            ("context", &reg, &namesake, &original),
            ("client", &peer, &orders, &original),
            ("ID", &reg, &orders, &edited_id),
            ("GUID", &reg, &orders, &edited_guid),
        ] {
            let result = receiver
                .registration_version(owner, &schema, false, receipt)
                .await;
            assert!(
                matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == &owner.qualified()),
                "{case}, numbered={numbered}: {result:?}"
            );
        }
        // None of the rejected receipts may reach a lookup, even for ID-only.
        let mut calls = vec![("POST", REGISTER)];
        assert_requests(&mock, &calls, &writer);
        let version = reg
            .registration_version(&orders, &schema, false, &original)
            .await
            .unwrap();
        assert_eq!(version, Some(3));
        if !numbered {
            calls.push(("POST", LOOKUP));
        }
        assert_requests(&mock, &calls, &writer);
    }
}

#[tokio::test]
async fn offline_registration_version_requires_the_original_dependency_pin() {
    const PRICE: &str = "/subjects/price/versions/1";
    const OTHER: &str = "/subjects/other/versions/1";
    let price = |subject| {
        json!({"subject":subject, "id":4, "guid":B, "version":1,
        "schemaType":"PROTOBUF", "schema":r#"syntax="proto3"; message Price { int32 n=1; }"#})
        .to_string()
    };
    let orders = Subject::new("orders");
    let mut parent = NewSchema::new(
        SchemaType::Protobuf,
        r#"syntax="proto3"; import "price.proto"; message Order { Price price=1; }"#,
    );
    parent.references.push(Reference {
        name: "price.proto".into(),
        subject: "price".into(),
        version: 1,
    });
    let writer =
        json!({"schemaType":"PROTOBUF", "schema":parent.schema, "references":parent.references});
    let mut reply = writer.clone();
    reply["id"] = json!(7);
    reply["version"] = json!(3);
    reply["guid"] = json!(A);
    for (changed, path) in [("price", PRICE), ("other", OTHER)] {
        let mock = serve(vec![
            route("GET", PRICE, 200, &price("price")),
            route("GET", OTHER, 200, &price("other")),
            route("POST", REGISTER, 200, &reply.to_string()),
            route("DELETE", path, 200, "1"),
        ])
        .await;
        let reg = client(&mock.url);
        let pin = Version::Number(1);
        reg.version(&Subject::new("other"), pin, false)
            .await
            .unwrap();
        // Protobuf preflight fetches price@1 in register's short-lived plan.
        let original = reg.register(&orders, &parent, false).await.unwrap();
        assert_eq!(original.version, Some(3));
        // Simulate recreation with the same version, schema, ID and GUID.
        let subject = Subject::new(changed);
        for permanent in [false, true] {
            assert_eq!(
                reg.delete_version(&subject, pin, permanent).await.unwrap(),
                1
            );
        }
        assert_eq!(reg.version(&subject, pin, false).await.unwrap().id, 4);
        let result = reg
            .registration_version(&orders, &parent, false, &original)
            .await;
        if path == PRICE {
            assert!(
                matches!(&result, Err(RegistryError::WriterReference(source))
                if matches!(source.as_ref(), RegistryError::InvalidResponse { url, message }
                    if url.ends_with(PRICE) && message.contains("conflicting writers"))),
                "{result:?}"
            );
        } else {
            assert_eq!(result.unwrap(), Some(3));
        }
        assert_requests(
            &mock,
            &[
                ("GET", OTHER),
                ("GET", PRICE),
                ("POST", REGISTER),
                ("DELETE", path),
                ("DELETE", &format!("{path}?permanent=true")),
                ("GET", path),
            ],
            &writer,
        );
    }
}
