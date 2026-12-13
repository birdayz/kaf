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
    reg: &RegistryClient,
    enc: &Encoder,
    file: &NewSchema,
    route: &str,
) -> Result<(), kaf_codec::CodecError> {
    let subject = Subject::new("orders");
    if route == LATEST {
        reg.version(&subject, Version::Latest, false).await?;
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
            let result = disclose(&reg, &enc, &file, source).await;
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
                let result = disclose(&reg, &enc, &file, source).await;
                let case = format!("{name} {disclosed} {source}");
                assert_eq!(result.is_err(), conflict, "{case}: {:?}", result.err());
                assert_usable(&enc, &held, &row, !conflict, &case);
            }
        }
    }
}
