//! Protobuf: registry schemas (with references) and local .proto files, compiled at
//! runtime with protox; dynamic messages via prost-reflect; canonical JSON mapping.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, FileDescriptor, MessageDescriptor, ReflectMessage,
    SerializeOptions, Value,
};
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};
use serde_json::Value as Json;

use crate::subject::glob_match;

/// Confluent's own imports, available to every registry schema like the
/// well-known types are.
const CONFLUENT_META: &str = r#"syntax = "proto3";
package confluent;
import "google/protobuf/descriptor.proto";
option go_package = "github.com/confluentinc/schema-registry/confluent";
message Meta {
  string doc = 1;
  map<string, string> params = 2;
  repeated string tags = 3;
}
extend google.protobuf.FileOptions { Meta file_meta = 1088; }
extend google.protobuf.MessageOptions { Meta message_meta = 1088; }
extend google.protobuf.FieldOptions { Meta field_meta = 1088; }
extend google.protobuf.EnumOptions { Meta enum_meta = 1088; }
extend google.protobuf.EnumValueOptions { Meta enum_value_meta = 1088; }
"#;
const CONFLUENT_DECIMAL: &str = r#"syntax = "proto3";
package confluent.type;
option go_package = "github.com/confluentinc/schema-registry/confluent/type/decimal";
message Decimal {
  bytes value = 1;
  uint32 precision = 2;
  int32 scale = 3;
}
"#;

/// In-memory sources (registry schema text by import name).
struct MemoryResolver(HashMap<String, String>);

impl FileResolver for MemoryResolver {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        match self.0.get(name) {
            Some(src) => File::from_source(name, src),
            None => Err(protox::Error::file_not_found(name)),
        }
    }
}

/// A compiled registry Protobuf schema.
#[derive(Debug, Clone)]
pub struct ProtoSchema {
    file: FileDescriptor,
}

impl ProtoSchema {
    /// Compiles a schema; `references` are `(import name, source)` pairs.
    pub fn compile(source: &str, references: &[(String, String)]) -> Result<Self, String> {
        let mut files = HashMap::new();
        for (name, text) in references {
            if files.entry(name.clone()).or_insert_with(|| text.clone()) != text {
                return Err(
                    "ambiguous Protobuf import; supply only one source per filename".into(),
                );
            }
        }
        files
            .entry("confluent/meta.proto".into())
            .or_insert_with(|| CONFLUENT_META.into());
        files
            .entry("confluent/type/decimal.proto".into())
            .or_insert_with(|| CONFLUENT_DECIMAL.into());
        let main = ["schema.proto", "kaf-registry-schema.proto"]
            .into_iter()
            .find(|n| !files.contains_key(*n))
            .unwrap_or("kaf-registry-schema-main.proto")
            .to_string();
        files.insert(main.clone(), source.to_string());
        let mut chain = ChainFileResolver::new();
        chain.add(MemoryResolver(files));
        chain.add(GoogleFileResolver::new());
        let mut compiler = protox::Compiler::with_file_resolver(chain);
        compiler.include_imports(true);
        compiler.open_file(&main).map_err(|e| proto_error(&e))?;
        // Protected Any fields serialize as harmless empty messages until
        // the JSON mask replaces them. Keep Empty available in the same pool.
        if compiler
            .descriptor_pool()
            .get_message_by_name("google.protobuf.Any")
            .is_some()
            && compiler
                .descriptor_pool()
                .get_message_by_name("google.protobuf.Empty")
                .is_none()
        {
            compiler
                .open_file("google/protobuf/empty.proto")
                .map_err(|e| proto_error(&e))?;
        }
        let pool = compiler.descriptor_pool();
        let file = pool
            .get_file_by_name(&main)
            .ok_or_else(|| "compiled schema is missing from its descriptor pool".to_string())?;
        Ok(Self { file })
    }

    pub fn file(&self) -> &FileDescriptor {
        &self.file
    }

    /// The message selected by Confluent message indexes.
    pub fn message_for_indexes(&self, indexes: &[i32]) -> Result<MessageDescriptor, String> {
        let mut candidates: Vec<MessageDescriptor> = self.file.messages().collect();
        let mut found = None;
        for &i in indexes {
            let m = usize::try_from(i)
                .ok()
                .and_then(|i| candidates.get(i))
                .cloned()
                .ok_or_else(|| format!("message index {indexes:?} does not exist in the schema"))?;
            candidates = m.child_messages().collect();
            found = Some(m);
        }
        let message = found.ok_or_else(|| "schema defines no messages".to_string())?;
        // Entries occupy nested indexes but cannot be writer messages.
        if message.is_map_entry() {
            return Err("a synthetic map entry is not a Protobuf writer message".into());
        }
        Ok(message)
    }

    /// The first message of the file (the default for producing).
    pub fn first_message(&self) -> Result<MessageDescriptor, String> {
        self.message_for_indexes(&[0])
    }

    /// A message of this schema by full name (leading dot optional), or by simple
    /// name when unambiguous.
    pub fn message(&self, name: &str) -> Result<MessageDescriptor, String> {
        find_message(self.file.parent_pool(), name, Some(&self.file))
    }
}

/// Confluent message indexes of a message (path of positions from the file's
/// top-level messages through nested types).
pub fn message_indexes(m: &MessageDescriptor) -> Vec<i32> {
    let mut path = Vec::new();
    let mut cur = m.clone();
    loop {
        match cur.parent_message() {
            Some(p) => {
                let i = p.child_messages().position(|c| c == cur).unwrap_or(0);
                path.push(i as i32);
                cur = p;
            }
            None => {
                let i = cur
                    .parent_file()
                    .messages()
                    .position(|c| c == cur)
                    .unwrap_or(0);
                path.push(i as i32);
                break;
            }
        }
    }
    path.reverse();
    path
}

/// Decodes a message to canonical Protobuf JSON (default values included, so
/// fields are visible even when zero).
pub fn decode(desc: &MessageDescriptor, bytes: &[u8]) -> Result<Json, String> {
    decode_message(desc, bytes, false)
}

pub(crate) fn decode_message(
    desc: &MessageDescriptor,
    bytes: &[u8],
    protected: bool,
) -> Result<Json, String> {
    let mut msg = DynamicMessage::decode(desc.clone(), bytes).map_err(|e| e.to_string())?;
    if protected {
        hide_dynamic_fields(&mut msg)
            .map_err(|()| "cannot safely render protected Protobuf fields")?;
    }
    let opts = SerializeOptions::new().skip_default_fields(false);
    msg.serialize_with_options(serde_json::value::Serializer, &opts)
        .map_err(|e| e.to_string())
}

/// Never let the JSON serializer recursively unpack protected Any bytes.
/// Preserve presence and collection keys so the mask reports the right paths.
fn hide_dynamic_fields(msg: &mut DynamicMessage) -> Result<(), ()> {
    if msg.descriptor().full_name() == "google.protobuf.Any" {
        msg.clear();
        msg.try_set_field_by_name(
            "type_url",
            Value::String("type.googleapis.com/google.protobuf.Empty".into()),
        )
        .map_err(|_| ())?;
        return Ok(());
    }
    // Extension names and their tags aren't ordinary fields. Fail closed
    // before serializing an extension, including any nested dynamic value.
    if msg.extensions().next().is_some() {
        return Err(());
    }
    fn visit(value: &mut Value) -> Result<(), ()> {
        match value {
            Value::Message(inner) => hide_dynamic_fields(inner),
            Value::List(items) => items.iter_mut().try_for_each(visit),
            Value::Map(map) => map.values_mut().try_for_each(visit),
            _ => Ok(()),
        }
    }
    msg.fields_mut().try_for_each(|(_, value)| visit(value))
}

/// Encodes canonical Protobuf JSON as a message.
pub fn encode(desc: &MessageDescriptor, json: &Json) -> Result<Vec<u8>, String> {
    let msg = DynamicMessage::deserialize(desc.clone(), json.clone()).map_err(|e| e.to_string())?;
    Ok(msg.encode_to_vec())
}

/// Local .proto files (kaf 0.2 `--proto-include` / `--proto-exclude`), compiled
/// without protoc.
#[derive(Debug, Clone)]
pub struct LocalProtos {
    pool: DescriptorPool,
}

impl LocalProtos {
    /// Compiles every `.proto` under the include directories, skipping files whose
    /// path (relative to its include directory) starts with or glob-matches an
    /// exclude. Include directories are also the import paths.
    pub fn load(includes: &[PathBuf], excludes: &[String]) -> Result<Self, String> {
        if includes.is_empty() {
            return Err("no --proto-include directories given".into());
        }
        let mut names = Vec::new();
        for inc in includes {
            if inc.is_file() {
                return Err(format!(
                    "--proto-include takes directories, {} is a file; pass its directory",
                    inc.display()
                ));
            }
            let mut found = Vec::new();
            walk(inc, inc, &mut found)
                .map_err(|e| format!("cannot read {}: {e}", inc.display()))?;
            found.retain(|rel| !excluded(rel, excludes));
            names.extend(found);
        }
        names.sort();
        names.dedup();
        if names.is_empty() {
            return Err(format!(
                "no .proto files found in {}",
                includes
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        let mut compiler = protox::Compiler::new(includes).map_err(|e| proto_error(&e))?;
        compiler.include_imports(true);
        compiler.open_files(&names).map_err(|e| proto_error(&e))?;
        Ok(Self {
            pool: compiler.descriptor_pool(),
        })
    }

    pub fn pool(&self) -> &DescriptorPool {
        &self.pool
    }

    /// A message by full name (`pkg.Msg`, leading dot optional).
    pub fn message(&self, name: &str) -> Result<MessageDescriptor, String> {
        find_message(&self.pool, name, None)
    }
}

fn find_message(
    pool: &DescriptorPool,
    name: &str,
    file: Option<&FileDescriptor>,
) -> Result<MessageDescriptor, String> {
    let name = name.trim_start_matches('.');
    let in_scope =
        |m: &MessageDescriptor| file.is_none_or(|f| m.parent_file() == *f) && !m.is_map_entry();
    if let Some(m) = pool.get_message_by_name(name) {
        if in_scope(&m) {
            return Ok(m);
        }
        // An imported message would get indexes relative to its own file.
        if file.is_some() && !m.is_map_entry() {
            return Err(format!(
                "message type {name:?} belongs to imported file {:?}, not to this schema",
                m.parent_file().name()
            ));
        }
    }
    let by_simple: Vec<MessageDescriptor> = pool
        .all_messages()
        .filter(|m| {
            in_scope(m) && (m.name() == name || m.full_name().ends_with(&format!(".{name}")))
        })
        .collect();
    match by_simple.as_slice() {
        [one] => Ok(one.clone()),
        [] => {
            let known: Vec<String> = pool
                .all_messages()
                .filter(in_scope)
                .map(|m| m.full_name().to_string())
                .take(10)
                .collect();
            Err(format!(
                "message type {name:?} not found{}",
                if known.is_empty() {
                    String::new()
                } else {
                    format!("; known types include: {}", known.join(", "))
                }
            ))
        }
        many => Err(format!(
            "message type {name:?} is ambiguous: {}",
            many.iter()
                .map(|m| m.full_name())
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// protox errors with their file and position (`file.proto:3:5: ...`), which
/// only the Debug rendering includes.
fn proto_error(e: &protox::Error) -> String {
    format!("{e:?}")
}

fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            walk(root, &path, out)?;
        } else if path.extension().is_some_and(|e| e == "proto")
            && let Ok(rel) = path.strip_prefix(root)
        {
            // protox file names use '/' on every platform.
            let name = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            out.push(name);
        }
    }
    Ok(())
}

fn excluded(rel: &str, excludes: &[String]) -> bool {
    excludes.iter().any(|e| {
        let e = e.trim_start_matches("./");
        rel.starts_with(e) || glob_match(e, rel)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SHOP: &str = r#"
syntax = "proto3";
package shop;
import "google/protobuf/timestamp.proto";
import "common/money.proto";

message Order {
  int64 id = 1;
  common.Money total = 2;
  google.protobuf.Timestamp created = 3;
  map<string, string> labels = 4;
  message Line { string sku = 1; int32 qty = 2; }
  repeated Line lines = 5;
  Status status = 6;
}
enum Status { NEW = 0; PAID = 1; }
message Refund { int64 order_id = 1; }
"#;
    const MONEY: &str = r#"syntax = "proto3"; package common; message Money { string currency = 1; int64 units = 2; }"#;

    fn shop() -> ProtoSchema {
        ProtoSchema::compile(SHOP, &[("common/money.proto".into(), MONEY.into())]).unwrap()
    }

    #[test]
    fn indexes_select_messages() {
        let s = shop();
        assert_eq!(
            s.message_for_indexes(&[0]).unwrap().full_name(),
            "shop.Order"
        );
        assert_eq!(
            s.message_for_indexes(&[1]).unwrap().full_name(),
            "shop.Refund"
        );
        // Nested types include the synthetic map entry (LabelsEntry) first, as in
        // Confluent's DescriptorProto-based indexes.
        let line = s.message("shop.Order.Line").unwrap();
        let idx = message_indexes(&line);
        assert_eq!(s.message_for_indexes(&idx).unwrap(), line);
        assert_eq!(message_indexes(&s.message("Refund").unwrap()), [1]);
        assert!(s.message_for_indexes(&[5]).is_err());
        // imported messages would get indexes of their own file.
        let e = s.message("common.Money").unwrap_err();
        assert!(e.contains("imported file"), "{e}");
        assert!(s.message("Nope").unwrap_err().contains("shop.Order"));
    }

    #[test]
    fn json_round_trip_with_wkt_and_references() {
        let s = shop();
        let order = s.first_message().unwrap();
        let v = json!({
            "id": "42",
            "total": {"currency": "EUR", "units": "1250"},
            "created": "2024-01-01T00:00:00Z",
            "labels": {"a": "b"},
            "lines": [{"sku": "x", "qty": 2}],
            "status": "PAID"
        });
        let bytes = encode(&order, &v).unwrap();
        let back = decode(&order, &bytes).unwrap();
        assert_eq!(back["id"], "42");
        assert_eq!(back["total"]["units"], "1250");
        assert_eq!(back["created"], "2024-01-01T00:00:00Z");
        assert_eq!(back["lines"][0]["qty"], 2);
        assert_eq!(back["status"], "PAID");
        assert!(encode(&order, &json!({"nope": 1})).is_err());
    }

    #[test]
    fn compile_errors_and_confluent_imports() {
        assert!(ProtoSchema::compile("syntax = \"proto3\"; message {", &[]).is_err());
        let missing = ProtoSchema::compile(SHOP, &[]).unwrap_err();
        assert!(missing.contains("common/money.proto"), "{missing}");
        let meta = r#"syntax = "proto3"; import "confluent/meta.proto"; import "confluent/type/decimal.proto";
            message M { confluent.type.Decimal d = 1 [(confluent.field_meta).doc = "x"]; }"#;
        assert!(ProtoSchema::compile(meta, &[]).is_ok());
    }

    #[test]
    fn local_protos() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("common")).unwrap();
        std::fs::create_dir_all(dir.path().join("broken")).unwrap();
        std::fs::write(dir.path().join("shop.proto"), SHOP).unwrap();
        std::fs::write(dir.path().join("common/money.proto"), MONEY).unwrap();
        std::fs::write(dir.path().join("broken/bad.proto"), "not proto").unwrap();
        let err = LocalProtos::load(&[dir.path().to_path_buf()], &[]).unwrap_err();
        assert!(err.contains("bad.proto"), "{err}");
        let p = LocalProtos::load(&[dir.path().to_path_buf()], &["broken".into()]).unwrap();
        let m = p.message(".shop.Order").unwrap();
        let bytes = encode(&m, &json!({"id": "1"})).unwrap();
        assert_eq!(decode(&m, &bytes).unwrap()["id"], "1");
        assert!(p.message("shop.Nope").is_err());
        assert!(LocalProtos::load(&[], &[]).is_err());
    }
}
