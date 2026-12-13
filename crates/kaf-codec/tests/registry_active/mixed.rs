//! File imports can name the same resolved version through both selectors.
use super::*;

const PRICE: &str = "/subjects/price/versions/1";
const BATCH: &str = "/subjects/batch/versions";

#[tokio::test]
async fn mixed_file_selectors_compare_both_documents_against_one_pinned_subtree() {
    for (kind, original, equivalent, conflict, batch, names, price) in [
        (
            SchemaType::Json,
            "{}",
            "{ }",
            "false",
            r#"{"allOf":[{"$ref":"a.json"},{"$ref":"b.json"}]}"#,
            ["a.json", "b.json"],
            None,
        ),
        (
            SchemaType::Avro,
            r#"{"type":"record","name":"Order","fields":[{"name":"n","type":"int"}]}"#,
            r#"{"type":"record","name":"Order","fields":[{"name":"n","type":{"type":"int"}}]}"#,
            r#"{"type":"record","name":"Order","fields":[{"name":"n","type":"string"}]}"#,
            r#"{"type":"record","name":"Batch","fields":[{"name":"order","type":"Order"}]}"#,
            ["Order", "Order"],
            None,
        ),
        (
            SchemaType::Protobuf,
            r#"syntax="proto3"; import "price.proto"; message Order { Price price = 1; }"#,
            r#"syntax="proto3"; import "price.proto"; message Order { Price price=1; }"#,
            r#"syntax="proto3"; import "price.proto"; message Order { Price price=2; }"#,
            r#"syntax="proto3"; import "order.proto"; message Batch { Order order = 1; }"#,
            ["order.proto", "order.proto"],
            Some(r#"syntax="proto3"; message Price { int32 n = 1; }"#),
        ),
    ] {
        let refs = price.map_or_else(
            || json!([]),
            |_| json!([{"name":"price.proto","subject":"price","version":1}]),
        );
        let id = json!({"schemaType":kind.registry_name(),"schema":original,"references":refs});
        let doc = |text| {
            json!({"subject":"orders","version":3,"id":7,
            "schemaType":kind.registry_name(),"schema":text,"references":refs})
            .to_string()
        };
        for (other, changed) in [(equivalent, false), (conflict, true)] {
            for latest_first in [false, true] {
                let case = format!("{kind} latest_first={latest_first} changed={changed}");
                let (first, second, selector, versions) = if latest_first {
                    (LATEST, NUMBERED, "orders", [-1, 3])
                } else {
                    (NUMBERED, LATEST, "orders@3", [3, -1])
                };
                let mut routes = vec![
                    route("GET", first, 200, &doc(original)),
                    route("GET", second, 200, &doc(other)),
                    route("GET", "/schemas/ids/7", 200, &id.to_string()),
                    route("POST", BATCH, 200, r#"{"id":9,"version":1}"#),
                ];
                if let Some(price) = price {
                    let reply = json!({"subject":"price","version":1,"id":6,"schemaType":"PROTOBUF","schema":price});
                    routes.push(route("GET", PRICE, 200, &reply.to_string()));
                }
                let server = serve(routes).await;
                let reg = client(&server.url);
                let enc = Encoder::new(reg.clone(), EncoderOptions::default());
                let selector = SchemaSelector::parse(selector, None).unwrap();
                let held = enc.resolve("t", &selector, false, None).await.unwrap();
                let numeric = enc
                    .resolve("t", &SchemaSelector::Id(7), false, None)
                    .await
                    .unwrap();
                let row = if price.is_some() {
                    json!({"price":{"n":7}})
                } else {
                    json!({"n":7})
                };
                let frame = enc.encode(&held, &row).unwrap();
                assert_eq!(enc.encode(&numeric, &row).unwrap(), frame);

                let mut file = NewSchema::new(kind, batch);
                for (name, version) in names.into_iter().zip(versions) {
                    file.references.push(Reference {
                        name: name.into(),
                        subject: "orders".into(),
                        version,
                    });
                }
                let prepared = reg.prepare_file(file, ".").await;
                if changed {
                    let err = prepared.unwrap_err().source;
                    assert!(
                        err.to_string().contains("conflicting writers"),
                        "{case}: {err}"
                    );
                    for writer in [&held, &numeric] {
                        assert!(enc.encode(writer, &row).is_err(), "{case}");
                    }
                } else {
                    let (file, docs) = prepared.unwrap_or_else(|e| panic!("{case}: {}", e.source));
                    assert!(file.schema().references.iter().all(|r| r.version == 3));
                    let imports: Vec<_> = docs.iter().map(|d| d.name.as_str()).collect();
                    let expected = match kind {
                        SchemaType::Json => &["a.json", "b.json"][..],
                        SchemaType::Avro => &["Order"],
                        SchemaType::Protobuf => &["price.proto", "order.proto"],
                    };
                    assert_eq!(imports, expected, "{case}");
                    reg.register_prepared(&Subject::new("batch"), &file, false)
                        .await
                        .unwrap_or_else(|e| panic!("{case}: {e}"));
                    for writer in [&held, &numeric] {
                        assert_eq!(enc.encode(writer, &row).unwrap(), frame, "{case}");
                    }
                }
                assert_eq!(server.recorded.count("GET", NUMBERED), 1, "{case}");
                assert_eq!(
                    server.recorded.count("GET", LATEST),
                    1 + usize::from(latest_first),
                    "{case}"
                );
                assert_eq!(
                    server.recorded.count("GET", PRICE),
                    usize::from(price.is_some())
                );
                assert_eq!(server.recorded.count("POST", BATCH), usize::from(!changed));
            }
        }
    }
}
