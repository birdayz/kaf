//! A registry reply that discloses a writer for an ID must not leave a
//! contradicted numeric or version writer usable, on every route to the reply.
use super::*;
use kaf_codec::EncodeSchema;
use kaf_testkit::registry::Response;

const ID: &str = "/schemas/ids/7";
const FIRST: &str = "/subjects/orders/versions/1";
const PROTO: &str = r#"syntax = "proto3"; message Order { int32 n = 1; }"#;

fn ok(reply: Value) -> Response {
    (200, reply.to_string(), vec![])
}

/// Caches the writers behind `orders@version` and `id:7`.
async fn held(enc: &Encoder, version: &str) -> [EncodeSchema; 2] {
    let mut out = Vec::new();
    for selector in [version, "id:7"] {
        let selector = SchemaSelector::parse(selector, None).unwrap();
        out.push(enc.resolve("orders", &selector, false, None).await.unwrap());
    }
    out.try_into().unwrap()
}

#[track_caller]
fn assert_usable(enc: &Encoder, held: &[EncodeSchema; 2], row: &Value, usable: bool, case: &str) {
    for schema in held {
        assert_eq!(enc.encode(schema, row).is_ok(), usable, "{case}");
    }
}

#[tokio::test]
async fn a_disclosure_for_an_unseen_subject_cannot_discard_the_numeric_writer() {
    for (text, conflict) in [
        (r#""int""#, false),
        (r#"{"type":"int"}"#, false),
        (r#""string""#, true),
    ] {
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", ID) => ok(json!({"schema":"\"int\""})),
            (_, "/subjects/fresh" | "/subjects/fresh/versions" | "/subjects/fresh/versions/1") => {
                ok(json!({"subject":"fresh","version":1,"id":7,"schema":text}))
            }
            _ => (
                404,
                r#"{"error_code":40401,"message":"none"}"#.into(),
                vec![],
            ),
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let numeric = enc
            .resolve("t", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap_or_else(|e| panic!("{text}: {e}"));
        let unrelated = enc.encode(&numeric, &json!(5)).unwrap();
        let submitted = NewSchema::new(SchemaType::Avro, text);
        let result = reg
            .register(&Subject::new("fresh"), &submitted, false)
            .await;
        if conflict {
            assert!(result.is_err(), "{text}: {result:?}");
            assert!(enc.encode(&numeric, &json!(5)).is_err(), "{text}");
        } else {
            result.unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(
                enc.encode(&numeric, &json!(5)).unwrap(),
                unrelated,
                "{text}"
            );
        }
    }
}

async fn disclose(
    enc: &Encoder,
    file: &NewSchema,
    route: &str,
) -> Result<(), kaf_codec::CodecError> {
    let subject = Subject::new("orders");
    if route == LATEST {
        let selector = SchemaSelector::parse("orders@latest", None).unwrap();
        enc.resolve("orders", &selector, false, None).await?;
    } else {
        enc.from_file(
            "orders",
            file,
            Some(subject),
            route == REGISTER,
            false,
            None,
        )
        .await?;
    }
    Ok(())
}

/// Lookup, registration and latest replies that contradict the cached JSON writer.
#[tokio::test]
async fn a_contradictory_json_reply_revokes_the_version_and_its_id() {
    let known =
        json!({"subject":"orders","version":3,"id":7,"schemaType":"JSON","schema":"{}","guid":A});
    for (patch, conflict) in [
        (json!({"schema":"false"}), true),
        (json!({"schemaType":"AVRO"}), true),
        (json!({"guid":B}), true),
        (json!({"schema":"{ }"}), false),
        (json!({"guid":A}), false),
    ] {
        for source in [LOOKUP, REGISTER, LATEST] {
            let mut reply = known.clone();
            for (k, v) in patch.as_object().unwrap() {
                reply[k] = v.clone();
            }
            let (known, reply_body) = (known.clone(), reply.clone());
            let server = serve_with(move |method, path, _, _| match (method, path) {
                ("GET", NUMBERED) => ok(known.clone()),
                ("GET", ID) => ok(json!({"schemaType":"JSON","schema":"{}","guid":A})),
                ("POST", LOOKUP | REGISTER) | ("GET", LATEST) => ok(reply_body.clone()),
                _ => (403, "{}".into(), vec![]),
            })
            .await;
            let reg = client(&server.url);
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let held = held(&enc, "orders@3").await;
            let row = json!({"value":42});
            assert_usable(&enc, &held, &row, true, "warm");
            let file = NewSchema::new(SchemaType::Json, "{}");
            let case = format!("{patch} {source}");
            let result = disclose(&enc, &file, source).await;
            assert_eq!(result.is_err(), conflict, "{case}: {:?}", result.err());
            assert_usable(&enc, &held, &row, !conflict, &case);
        }
    }
}

/// A compiled Avro/Protobuf disclosure for the same ID and version: a changed
/// writer expires the version pin and the numeric writer, a respelling neither.
#[tokio::test]
async fn a_compiled_disclosure_revokes_both_held_selectors_only_when_changed() {
    for (kind, known, equivalent, changed, row) in [
        (
            SchemaType::Avro,
            r#""int""#.to_string(),
            r#"{"type":"int"}"#.to_string(),
            r#""string""#.to_string(),
            json!(5),
        ),
        (
            SchemaType::Protobuf,
            PROTO.to_string(),
            PROTO.replace("= 1", "=1"),
            PROTO.replace("int32", "string"),
            json!({"n":5}),
        ),
    ] {
        for (disclosed, conflict) in [(equivalent, false), (changed, true)] {
            for source in [LOOKUP, REGISTER, LATEST] {
                let name = kind.registry_name();
                let (text, reply) = (known.clone(), disclosed.clone());
                let server = serve_with(move |method, path, _, _| match (method, path) {
                    ("GET", FIRST) => ok(json!({"subject":"orders","version":1,"id":7,"schemaType":name,"schema":text})),
                    ("GET", ID) => ok(json!({"schemaType":name,"schema":text})),
                    ("POST", LOOKUP | REGISTER) | ("GET", LATEST) => ok(json!({"subject":"orders","version":1,"id":7,"schemaType":name,"schema":reply})),
                    _ => (403, "{}".into(), vec![]),
                })
                .await;
                let reg = client(&server.url);
                let enc = Encoder::new(reg.clone(), EncoderOptions::default());
                let held = held(&enc, "orders@1").await;
                assert_usable(&enc, &held, &row, true, "warm");
                let file = NewSchema::new(kind, known.clone());
                let result = disclose(&enc, &file, source).await;
                let case = format!("{name} {disclosed} {source}");
                assert_eq!(result.is_err(), conflict, "{case}: {:?}", result.err());
                assert_usable(&enc, &held, &row, !conflict, &case);
            }
        }
    }
}

/// The submission and the POST echo are spelled alike, the numeric and version
/// documents differently: only compiling both against the pinned import shows
/// they are one writer (equivalent) or two (a renamed field).
#[tokio::test]
async fn an_imported_respelling_is_accepted_and_a_changed_writer_is_not() {
    const ORDER: &str = r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"ship","type":"shop.Address"}]}"#;
    const RESPELT: &str = r#"{ "name": "Order", "namespace": "shop", "type": "record", "fields": [ { "type": "Address", "name": "ship" } ] }"#;
    const ADDRESS: &str = "/subjects/address/versions/1";
    let references = json!([{"name":"shop.Address","subject":"address","version":1}]);
    let mut file = NewSchema::new(SchemaType::Avro, ORDER);
    file.references = serde_json::from_value(references.clone()).unwrap();
    for (changed, cold) in [(false, false), (true, false), (false, true), (true, true)] {
        for source in [LOOKUP, REGISTER] {
            let held_text = if changed {
                RESPELT.replace("ship", "bill")
            } else {
                RESPELT.to_string()
            };
            let refs = references.clone();
            let doc = move |text: &str| json!({"subject":"orders","version":1,"id":7,"guid":A,"schema":text,"references":refs});
            let echo = doc(ORDER);
            let held_doc = doc(&held_text);
            let server = serve_with(move |method, path, _, _| match (method, path) {
                ("GET", FIRST | "/schemas/ids/7" | "/schemas/guids/01010101-0101-0101-0101-010101010101") => {
                    ok(held_doc.clone())
                }
                ("GET", ADDRESS) => ok(json!({"subject":"address","version":1,"id":8,
                    "schema":r#"{"type":"record","name":"shop.Address","fields":[{"name":"city","type":"string"}]}"#})),
                ("POST", LOOKUP | REGISTER) => ok(echo.clone()),
                _ => (403, "{}".into(), vec![]),
            })
            .await;
            let enc = Encoder::new(client(&server.url), EncoderOptions::default());
            let case = format!("changed={changed} cold={cold} {source}");
            let field = if changed { "bill" } else { "ship" };
            let row = json!({ field: {"city":"LA"} });
            if cold {
                // Nothing numeric is cached before the POST echo is compiled.
                let result = disclose(&enc, &file, source).await;
                let numeric = enc
                    .resolve("orders", &SchemaSelector::Id(7), false, None)
                    .await;
                assert_eq!(result.is_err(), changed, "{case}: {:?}", result.err());
                if !changed {
                    assert!(enc.encode(&numeric.unwrap(), &row).is_ok(), "{case}");
                }
                continue;
            }
            let held = held(&enc, "orders@1").await;
            assert_usable(&enc, &held, &row, true, &case);
            let before = enc.encode(&held[1], &row).unwrap();
            let result = disclose(&enc, &file, source).await;
            assert_eq!(result.is_err(), changed, "{case}: {:?}", result.err());
            assert_usable(&enc, &held, &row, !changed, &case);
            if !changed {
                let fresh = enc
                    .from_file(
                        "orders",
                        &file,
                        Some(Subject::new("orders")),
                        source == REGISTER,
                        false,
                        None,
                    )
                    .await
                    .unwrap();
                assert_eq!(enc.encode(&fresh, &row).unwrap(), before, "{case}");
            }
        }
    }
}
