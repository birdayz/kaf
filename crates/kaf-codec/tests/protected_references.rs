//! Synthetic rule-bearing responses: stock CP 8.4.1 does not retain ruleSet.
//! Use the registry decoder (not just Contract::mask) in strict mode so a
//! broken writer or missing dependency cannot pass as a whole-side mask.
use std::sync::Arc;

use kaf_codec::json_schema::JsonSchemaCodec;
use kaf_codec::{
    DecodeAs, Decoder, DecoderOptions, ENCRYPTED, RegistryClient, RegistryConfig, SchemaType,
};
use kaf_testkit::registry::{route, serve};
use serde_json::{Value, json};

const DRAFT_7: &str = "http://json-schema.org/draft-07/schema#";
const DRAFT_2020: &str = "https://json-schema.org/draft/2020-12/schema";

fn tagged() -> Value {
    json!({"type":"string","confluent:tags":["PII"]})
}

async fn check_mask(
    ty: SchemaType,
    writer: Value,
    refs: &[(&str, Value)],
    payload: &[u8],
    expected: Value,
    paths: &[&str],
) {
    let mut routes = vec![];
    let mut references = vec![];
    for (i, (name, doc)) in refs.iter().enumerate() {
        let subject = format!("dependency-{i}");
        references.push(json!({"name":name,"subject":subject,"version":1}));
        let info = json!({"subject":subject,"version":1,"id":i+1,
            "schemaType":ty.registry_name(),"schema":doc.to_string()});
        routes.push(route(
            "GET",
            &format!("/subjects/{subject}/versions/1"),
            200,
            &info.to_string(),
        ));
    }
    let response = json!({"schemaType":ty.registry_name(),"schema":writer.to_string(),"references":references,
        "ruleSet":{"domainRules":[{"name":"enc","kind":"TRANSFORM","type":"ENCRYPT",
            "mode":"WRITEREAD","tags":["PII"],"params":{"encrypt.kek.name":"k"}}]}});
    routes.push(route("GET", "/schemas/ids/42", 200, &response.to_string()));
    let mock = serve(routes).await;
    let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    let decoder = Decoder::new(
        Some(Arc::new(client)),
        DecoderOptions {
            value: if ty == SchemaType::Avro {
                DecodeAs::Avro
            } else {
                DecodeAs::JsonSchema
            },
            validate: true,
            resolve_subjects: false,
            ..Default::default()
        },
    )
    .unwrap();
    let frame = [&[0, 0, 0, 0, 42][..], payload].concat();
    let decoded = decoder
        .decode::<&str, &[u8]>("people", &[], &frame, false)
        .await
        .unwrap()
        .unwrap();
    let warnings = decoder.take_warnings();
    assert!(!format!("{decoded:?}{warnings:?}").contains("hidden-"));
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("does not decrypt"));
    assert_eq!(decoded.value, expected);
    assert_eq!(decoded.schema.unwrap().encrypted, paths);
}

#[tokio::test]
async fn null_namespace_masks_avro_definitions_and_references() {
    for (root, name) in [("Root", "Person"), ("shop.Root", ".Person")] {
        let writer = json!({"type":"record","name":root,"fields":[
            {"name":"a","type":{"type":"record","name":name,"fields":[
                {"name":"ssn","type":"string","confluent:tags":["PII"]}]}},
            {"name":"b","type":".Person"}, {"name":"city","type":"string"}]});
        check_mask(
            SchemaType::Avro,
            writer,
            &[],
            b"\x10hidden-A\x10hidden-B\x0cBerlin",
            json!({"a":{"ssn":ENCRYPTED},"b":{"ssn":ENCRYPTED},"city":"Berlin"}),
            &["a.ssn", "b.ssn"],
        )
        .await;
    }
}

async fn check_whole(writer: Value, refs: &[(&str, Value)], value: Value) {
    // Whole-side masking skips validation. Prove the fixture actually
    // compiles and accepts this payload before testing protection.
    let bindings: Vec<_> = refs
        .iter()
        .map(|(name, doc)| (name.to_string(), doc.to_string()))
        .collect();
    let codec = JsonSchemaCodec::parse(&writer.to_string(), &bindings).unwrap();
    codec.validate(&value).unwrap();
    check_mask(
        SchemaType::Json,
        writer,
        refs,
        value.to_string().as_bytes(),
        json!(ENCRYPTED),
        &["$"],
    )
    .await;
}

#[tokio::test]
async fn selected_fragment_can_shadow_a_registered_public_binding() {
    let uri = "https://example.test/ssn.json";
    let writer = json!({"$schema":DRAFT_2020,"properties":{
        "sibling":tagged(),"home":{"$ref":"child.json#/examples/0"}}});
    let child = json!({"examples":[{
        "$defs":{"ssn":{"$id":uri,"type":"string","confluent:tags":["PII"]}},
        "properties":{"ssn":{"$ref":uri}}}]});
    // The string is valid only if validation found the embedded definition.
    let refs = [("child.json", child), (uri, json!({"type":"integer"}))];
    check_whole(
        writer,
        &refs,
        json!({"sibling":"hidden-A","home":{"ssn":"hidden-B"}}),
    )
    .await;
}

#[tokio::test]
async fn registry_binding_cannot_shadow_the_writers_own_resource() {
    // The validator has already installed the writer at its retrieval URI.
    let writer = json!({"$defs":{"value":tagged()},"properties":{
        "sibling":tagged(),"ssn":{"$ref":"json-schema:///#/$defs/value"}}});
    let refs = [(
        "json-schema:///",
        json!({"$defs":{"value":{"type":"integer"}}}),
    )];
    check_whole(
        writer,
        &refs,
        json!({"sibling":"hidden-A","ssn":"hidden-B"}),
    )
    .await;
}

#[tokio::test]
async fn fragment_resources_can_affect_other_fields_before_masking() {
    let uri = "https://example.test/ssn.json";
    // The dependency declares draft 7 but a separately queued fragment
    // without $schema uses the registry default (here 2020-12).
    let child = json!({"$schema":DRAFT_7,"examples":[{
        "$defs":{"ssn":{"$id":uri,"type":"string","confluent:tags":["PII"]}}}]});
    let profile = json!({"properties":{"ssn":{"$ref":uri}}});
    let refs = [
        ("child.json", child),
        ("profile.json", profile),
        (uri, json!({"type":"integer"})),
    ];
    let select = json!({"$ref":"child.json#/examples/0"});
    for trigger in [
        select.clone(),
        // referencing also follows direct $refs at a node-relative pointer
        // while collecting external resources, before validation.
        json!({"$ref":"#/examples/0","examples":[select]}),
    ] {
        let writer = json!({"$schema":DRAFT_2020,"$defs":{"trigger":trigger},"examples":[{}],
            "properties":{"sibling":tagged(),"home":{"$ref":"profile.json"}}});
        check_whole(
            writer,
            &refs,
            json!({"sibling":"hidden-A","home":{"ssn":"hidden-B"}}),
        )
        .await;
    }
}

#[tokio::test]
async fn selected_fragment_leaves_other_example_ids_as_instance_data() {
    let writer =
        json!({"$schema":DRAFT_2020,"properties":{"home":{"$ref":"child.json#/examples/1"}}});
    let child = json!({"examples":[
        {"id":"entry", "$defs":{"ssn":{"$id":"not-a-resource"}}},
        {"properties":{"ssn":tagged(),"city":{}}, "examples":[{"id":"entry"}]}]});
    let value = json!({"home":{"ssn":"hidden-A","city":"Berlin"}});
    check_mask(
        SchemaType::Json,
        writer,
        &[("child.json", child)],
        value.to_string().as_bytes(),
        json!({"home":{"ssn":ENCRYPTED,"city":"Berlin"}}),
        &["home.ssn"],
    )
    .await;
}

#[tokio::test]
async fn nested_draft_cannot_hide_a_resource_crossed_by_a_pointer() {
    let writer = json!({"$schema":DRAFT_2020,
        "$defs":{"value":{"type":"integer"}, "outer":{"$schema":DRAFT_7,"$defs":{
            "embedded":{"$id":"nested","$defs":{"node":{"$ref":"#/$defs/value"},"value":tagged()}}}}},
        "properties":{"sibling":tagged(),"ssn":{"$ref":"#/$defs/outer/$defs/embedded/$defs/node"}}});
    check_whole(writer, &[], json!({"sibling":"hidden-A","ssn":"hidden-B"})).await;
}

#[tokio::test]
async fn draft_four_id_without_dollar_changes_the_pointer_base() {
    let writer = json!({"$schema":"http://json-schema.org/draft-04/schema#",
        "definitions":{"value":{"type":"integer"}, "embedded":{"id":"nested",
            "definitions":{"node":{"$ref":"#/definitions/value"},"value":tagged()}}},
        "properties":{"sibling":tagged(),"ssn":{"$ref":"#/definitions/embedded/definitions/node"}}});
    check_whole(writer, &[], json!({"sibling":"hidden-A","ssn":"hidden-B"})).await;
}

#[tokio::test]
async fn custom_meta_schema_masks_whole_but_unselected_examples_do_not() {
    let mut writer = json!({"$schema":"https://example.test/meta.json",
        "properties":{"ssn":tagged(),"city":{"type":"string"}}});
    let value = json!({"ssn":"hidden-A","city":"Berlin"});
    check_whole(
        writer.clone(),
        &[("meta.json", json!({"$schema":DRAFT_7}))],
        value.clone(),
    )
    .await;
    writer["$schema"] = json!(DRAFT_7);
    writer["examples"] = json!([{"id":"instance","$id":"not-a-resource"}]);
    check_mask(
        SchemaType::Json,
        writer,
        &[],
        value.to_string().as_bytes(),
        json!({"ssn":ENCRYPTED,"city":"Berlin"}),
        &["ssn"],
    )
    .await;
}
