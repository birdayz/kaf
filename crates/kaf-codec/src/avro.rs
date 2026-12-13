//! Avro: schemas with references, logical types, JSON in and out.
//!
//! Output styles: `Plain` is what people want to read and `jq`: unions unwrapped,
//! dates/timestamps as RFC 3339, decimals as exact strings. `Avro` is the Avro JSON
//! encoding (unions as `{"type": value}`, logical types as their underlying value),
//! as Confluent's console consumers print it. Pass the same style to
//! `encode_with_style` on replay: decimal text and bytes can look identical.
//! `bytes`/`fixed` are strings of code points 0–255 in both styles (Avro spec), so
//! decoded output can always be produced again.

mod unique_keys;

use std::collections::HashMap;

use apache_avro::schema::{InnerDecimalSchema, Name, RecordSchema, UuidSchema};
use apache_avro::types::Value as AV;
use apache_avro::{Days, Decimal, Duration, Millis, Months, Schema};
use serde_json::{Map, Number, Value as Json};

use crate::time::{self, Unit};

/// JSON representation of Avro values, including ambiguous decimal strings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AvroJson {
    #[default]
    Plain,
    /// Avro JSON encoding.
    Avro,
}

/// Schema defaults use physical logical-type values but never union wrappers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum InputStyle {
    Plain,
    Avro,
    SchemaDefault,
}

/// A parsed Avro schema with its referenced schemas.
#[derive(Debug)]
pub struct AvroCodec {
    schema: Schema,
    // Read big-decimals as bytes so validation sees the full physical field.
    wire_schema: Option<Box<Schema>>,
    check_map_keys: bool,
    schemata: Vec<Schema>,
    names: HashMap<Name, Schema>,
}

impl AvroCodec {
    /// Parses `schema`; `references` are the referenced schemas' texts,
    /// dependencies first.
    pub fn parse(schema: &str, references: &[&str]) -> Result<Self, String> {
        let (schema, mut schemata) = if references.is_empty() {
            (
                Schema::parse_str(schema).map_err(|e| e.to_string())?,
                Vec::new(),
            )
        } else {
            Schema::parse_str_with_list(schema, references).map_err(|e| e.to_string())?
        };
        let mut names = HashMap::new();
        for s in schemata.iter().chain(std::iter::once(&schema)) {
            collect_names(s, &mut names);
        }
        let mut wire = schema.clone();
        let mut has_map = false;
        let mut has_decimal = prepare_wire_schema(&mut wire, &mut has_map)?;
        let wire_schema = has_decimal.then(|| Box::new(wire));
        for reference in &mut schemata {
            has_decimal |= prepare_wire_schema(reference, &mut has_map)?;
        }
        Ok(Self {
            schema,
            wire_schema,
            check_map_keys: has_map && has_decimal,
            schemata,
            names,
        })
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    fn wire_schema(&self) -> &Schema {
        self.wire_schema.as_deref().unwrap_or(&self.schema)
    }

    /// Full name of the top-level named type (record name strategies).
    pub fn full_name(&self) -> Option<String> {
        self.schema.name().map(|n| n.fullname(None))
    }

    // KafkaAvroSerializer checks the *physical* type of the root schema.
    // Bytes fields inside records, arrays and unions keep their Avro length.
    fn raw_bytes(schema: &Schema) -> bool {
        match schema {
            Schema::Bytes | Schema::BigDecimal | Schema::Uuid(UuidSchema::Bytes) => true,
            Schema::Decimal(d) => matches!(d.inner, InnerDecimalSchema::Bytes),
            _ => false,
        }
    }

    /// Decodes one Confluent Avro payload; trailing bytes are an error.
    pub fn decode(&self, bytes: &[u8], style: AvroJson) -> Result<Json, String> {
        if Self::raw_bytes(&self.schema) {
            if matches!(self.schema, Schema::Bytes) {
                return Ok(code_points(bytes));
            }
            let value = resolve_bytes(bytes, &self.schema)?;
            if style == AvroJson::Avro {
                return Ok(code_points(bytes));
            }
            return self.to_json(&value, &self.schema, style);
        }
        let all: Vec<&Schema> = self
            .schemata
            .iter()
            .chain(std::iter::once(self.wire_schema()))
            .collect();
        let reader = apache_avro::reader::datum::GenericDatumReader::builder(self.wire_schema())
            .writer_schemata(all)
            .map_err(|e| e.to_string())?
            .build()
            .map_err(|e| e.to_string())?;
        let mut cursor = bytes;
        let value = reader.read_value(&mut cursor).map_err(|e| e.to_string())?;
        if !cursor.is_empty() {
            return Err(format!(
                "{} unexpected bytes after the Avro datum",
                cursor.len()
            ));
        }
        if self.check_map_keys {
            // read_value bounds the datum but its HashMap could hide a malformed
            // big-decimal. Check for collisions before accepting the result.
            reader
                .read_deser::<unique_keys::UniqueKeys>(&mut &bytes[..])
                .map_err(|e| e.to_string())?;
        }
        self.to_json(&value, &self.schema, style)
    }

    /// Check duplicates before a JSON object can collapse into a map and
    /// hide a malformed big-decimal, just as on the binary read path.
    pub(crate) fn check_input_keys(&self, bytes: &[u8]) -> Result<(), String> {
        if self.check_map_keys {
            serde_json::from_slice::<unique_keys::UniqueKeys>(bytes).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Encodes JSON as a Confluent Avro payload. Numeric strings are decimals.
    pub fn encode(&self, json: &Json) -> Result<Vec<u8>, String> {
        self.encode_with_style(json, AvroJson::Plain)
    }

    /// In Avro JSON, even a decimal string like "1" denotes physical bytes.
    pub fn encode_with_style(&self, json: &Json, style: AvroJson) -> Result<Vec<u8>, String> {
        let style = match style {
            AvroJson::Plain => InputStyle::Plain,
            AvroJson::Avro => InputStyle::Avro,
        };
        let value = self.json_to_avro(json, &self.schema, "$", style)?;
        Self::payload(self.wire_schema(), &self.schemata, value)
    }

    fn payload(schema: &Schema, references: &[Schema], value: AV) -> Result<Vec<u8>, String> {
        if let AV::Bytes(raw) = value {
            return Ok(raw);
        }
        let all: Vec<&Schema> = references.iter().chain(std::iter::once(schema)).collect();
        let writer = apache_avro::writer::datum::GenericDatumWriter::builder(schema)
            .schemata(all)
            .map_err(|e| e.to_string())?
            .build()
            .map_err(|e| e.to_string())?;
        let mut datum = writer
            .write_value_to_vec(value)
            .map_err(|e| e.to_string())?;
        if Self::raw_bytes(schema) {
            // Bytes-backed logical types: let Avro do the conversion, then
            // remove just the outer length (one zigzag varint).
            let end = datum
                .iter()
                .position(|b| b & 0x80 == 0)
                .ok_or("missing Avro bytes length")?;
            datum.drain(..=end);
        }
        Ok(datum)
    }

    fn resolve<'a>(&'a self, s: &'a Schema) -> Result<&'a Schema, String> {
        let mut cur = s;
        for _ in 0..64 {
            match cur {
                Schema::Ref { name } => {
                    cur = self
                        .names
                        .get(name)
                        .ok_or_else(|| format!("unknown Avro type {}", name.fullname(None)))?;
                }
                other => return Ok(other),
            }
        }
        Err("Avro type references form a cycle".into())
    }

    fn to_json(&self, v: &AV, s: &Schema, style: AvroJson) -> Result<Json, String> {
        let s = self.resolve(s)?;
        let plain = style == AvroJson::Plain;
        Ok(match (v, s) {
            (AV::Null, _) => Json::Null,
            (AV::Boolean(b), _) => Json::Bool(*b),
            (AV::Int(i), _) => Json::from(*i),
            (AV::Long(l), _) => Json::from(*l),
            (AV::Float(f), _) => float(f64::from(*f)),
            (AV::Double(d), _) => float(*d),
            (AV::Bytes(b), Schema::BigDecimal) => {
                let value = resolve_bytes(b, s)?;
                if plain {
                    self.to_json(&value, s, style)?
                } else {
                    code_points(b)
                }
            }
            (AV::Bytes(b), _) | (AV::Fixed(_, b), _) => code_points(b),
            (AV::String(s), _) => Json::String(s.clone()),
            (AV::Enum(_, sym), _) => Json::String(sym.clone()),
            (AV::Union(i, inner), Schema::Union(u)) => {
                let branch = u
                    .variants()
                    .get(*i as usize)
                    .ok_or_else(|| format!("union branch {i} out of range"))?;
                let j = self.to_json(inner, branch, style)?;
                if plain || matches!(**inner, AV::Null) {
                    j
                } else {
                    let mut m = Map::new();
                    m.insert(self.branch_name(branch)?, j);
                    Json::Object(m)
                }
            }
            (AV::Array(items), Schema::Array(a)) => Json::Array(
                items
                    .iter()
                    .map(|i| self.to_json(i, &a.items, style))
                    .collect::<Result<_, _>>()?,
            ),
            (AV::Map(m), Schema::Map(ms)) => {
                let mut keys: Vec<&String> = m.keys().collect();
                keys.sort();
                let mut out = Map::new();
                for k in keys {
                    out.insert(k.clone(), self.to_json(&m[k], &ms.types, style)?);
                }
                Json::Object(out)
            }
            (AV::Record(fields), Schema::Record(r)) => {
                let mut out = Map::new();
                for (name, fv) in fields {
                    let f = field(r, name)?;
                    out.insert(name.clone(), self.to_json(fv, &f.schema, style)?);
                }
                Json::Object(out)
            }
            (AV::Date(d), _) if plain => Json::String(time::format_date(i64::from(*d))),
            (AV::Date(d), _) => Json::from(*d),
            (AV::TimeMillis(t), _) if plain => {
                Json::String(time::format_time(i64::from(*t), Unit::Millis))
            }
            (AV::TimeMillis(t), _) => Json::from(*t),
            (AV::TimeMicros(t), _) if plain => Json::String(time::format_time(*t, Unit::Micros)),
            (AV::TimestampMillis(t), _) if plain => {
                Json::String(time::format_timestamp(*t, Unit::Millis, true))
            }
            (AV::TimestampMicros(t), _) if plain => {
                Json::String(time::format_timestamp(*t, Unit::Micros, true))
            }
            (AV::TimestampNanos(t), _) if plain => {
                Json::String(time::format_timestamp(*t, Unit::Nanos, true))
            }
            (AV::LocalTimestampMillis(t), _) if plain => {
                Json::String(time::format_timestamp(*t, Unit::Millis, false))
            }
            (AV::LocalTimestampMicros(t), _) if plain => {
                Json::String(time::format_timestamp(*t, Unit::Micros, false))
            }
            (AV::LocalTimestampNanos(t), _) if plain => {
                Json::String(time::format_timestamp(*t, Unit::Nanos, false))
            }
            (
                AV::TimeMicros(t)
                | AV::TimestampMillis(t)
                | AV::TimestampMicros(t)
                | AV::TimestampNanos(t)
                | AV::LocalTimestampMillis(t)
                | AV::LocalTimestampMicros(t)
                | AV::LocalTimestampNanos(t),
                _,
            ) => Json::from(*t),
            (AV::Decimal(d), Schema::Decimal(ds)) => {
                let bytes = Vec::<u8>::try_from(d).map_err(|e| e.to_string())?;
                check_decimal_size(bytes.len())?;
                let (negative, digits) = unscaled_digits(&bytes);
                if digits.len() > ds.precision.get() {
                    return Err(format!("decimal exceeds precision {}", ds.precision));
                }
                if plain {
                    Json::String(format_decimal(negative, digits, ds.scale))
                } else {
                    code_points(&bytes)
                }
            }
            (AV::Decimal(d), _) => code_points(&Vec::<u8>::try_from(d).map_err(|e| e.to_string())?),
            (AV::BigDecimal(b), _) => {
                let text = b.to_string();
                check_big_decimal_text(&text)?;
                Json::String(text)
            }
            (AV::Uuid(u), Schema::Uuid(UuidSchema::Bytes | UuidSchema::Fixed(_))) if !plain => {
                code_points(u.as_bytes())
            }
            (AV::Uuid(u), _) => Json::String(u.to_string()),
            (AV::Duration(d), _) if plain => serde_json::json!({
                "months": u32::from(d.months()),
                "days": u32::from(d.days()),
                "millis": u32::from(d.millis()),
            }),
            (AV::Duration(d), _) => code_points(&<[u8; 12]>::from(*d)),
            (v, s) => return Err(format!("Avro value {v:?} does not match schema {s:?}")),
        })
    }

    /// Avro JSON union branch name of a schema.
    fn branch_name(&self, s: &Schema) -> Result<String, String> {
        Ok(match s {
            Schema::Null => "null".into(),
            Schema::Boolean => "boolean".into(),
            Schema::Int | Schema::Date | Schema::TimeMillis => "int".into(),
            Schema::Long
            | Schema::TimeMicros
            | Schema::TimestampMillis
            | Schema::TimestampMicros
            | Schema::TimestampNanos
            | Schema::LocalTimestampMillis
            | Schema::LocalTimestampMicros
            | Schema::LocalTimestampNanos => "long".into(),
            Schema::Float => "float".into(),
            Schema::Double => "double".into(),
            Schema::Bytes | Schema::BigDecimal | Schema::Uuid(UuidSchema::Bytes) => "bytes".into(),
            Schema::String | Schema::Uuid(UuidSchema::String) => "string".into(),
            Schema::Decimal(d) => match &d.inner {
                InnerDecimalSchema::Bytes => "bytes".into(),
                InnerDecimalSchema::Fixed(f) => f.name.fullname(None),
            },
            Schema::Uuid(UuidSchema::Fixed(f)) | Schema::Fixed(f) | Schema::Duration(f) => {
                f.name.fullname(None)
            }
            Schema::Array(_) => "array".into(),
            Schema::Map(_) => "map".into(),
            Schema::Union(_) => return Err("nested unions are not allowed".into()),
            Schema::Record(r) => r.name.fullname(None),
            Schema::Enum(e) => e.name.fullname(None),
            Schema::Ref { name } => name.fullname(None),
        })
    }

    fn json_to_avro(
        &self,
        j: &Json,
        s: &Schema,
        path: &str,
        style: InputStyle,
    ) -> Result<AV, String> {
        let s = self.resolve(s)?;
        let mismatch = |what: &str| format!("{path}: expected {what}, got {}", describe(j));
        match s {
            Schema::Null => j
                .is_null()
                .then_some(AV::Null)
                .ok_or_else(|| mismatch("null")),
            Schema::Boolean => j
                .as_bool()
                .map(AV::Boolean)
                .ok_or_else(|| mismatch("a boolean")),
            Schema::Int => int(j)
                .and_then(|i| i32::try_from(i).ok())
                .map(AV::Int)
                .ok_or_else(|| mismatch("an int (32-bit)")),
            Schema::Long => int(j).map(AV::Long).ok_or_else(|| mismatch("a long")),
            Schema::Float => to_f64(j)
                .map(|f| AV::Float(f as f32))
                .ok_or_else(|| mismatch("a float")),
            Schema::Double => to_f64(j)
                .map(AV::Double)
                .ok_or_else(|| mismatch("a double")),
            Schema::Bytes => from_code_points(j)
                .map(AV::Bytes)
                .ok_or_else(|| mismatch("bytes (a string of code points 0-255)")),
            Schema::String => j
                .as_str()
                .map(|s| AV::String(s.into()))
                .ok_or_else(|| mismatch("a string")),
            Schema::Fixed(f) => match from_code_points(j) {
                Some(b) if b.len() == f.size => Ok(AV::Fixed(f.size, b)),
                _ => Err(mismatch(&format!(
                    "fixed {} of {} bytes",
                    f.name.fullname(None),
                    f.size
                ))),
            },
            Schema::Enum(e) => match j.as_str() {
                Some(sym) => match e.symbols.iter().position(|s| s == sym) {
                    Some(i) => Ok(AV::Enum(i as u32, sym.into())),
                    None => Err(format!(
                        "{path}: {sym:?} is not a symbol of enum {} ({})",
                        e.name.fullname(None),
                        e.symbols.join(", ")
                    )),
                },
                None => Err(mismatch("an enum symbol")),
            },
            Schema::Array(a) => match j {
                Json::Array(items) => Ok(AV::Array(
                    items
                        .iter()
                        .enumerate()
                        .map(|(i, v)| {
                            self.json_to_avro(v, &a.items, &format!("{path}[{i}]"), style)
                        })
                        .collect::<Result<_, _>>()?,
                )),
                _ => Err(mismatch("an array")),
            },
            Schema::Map(m) => match j {
                Json::Object(o) => Ok(AV::Map(
                    o.iter()
                        .map(|(k, v)| {
                            Ok((
                                k.clone(),
                                self.json_to_avro(v, &m.types, &format!("{path}.{k}"), style)?,
                            ))
                        })
                        .collect::<Result<_, String>>()?,
                )),
                _ => Err(mismatch("an object (map)")),
            },
            Schema::Union(u) => {
                let variants = u.variants();
                if j.is_null() {
                    return variants
                        .iter()
                        .position(|v| matches!(v, Schema::Null))
                        .map(|i| AV::Union(i as u32, Box::new(AV::Null)))
                        .ok_or_else(|| mismatch("a non-null value"));
                }
                // Plain JSON and defaults contain unwrapped values. In particular,
                // {"map":{}} may be a literal entry, even if {} also fits the branch.
                let mut errors = Vec::new();
                if style != InputStyle::Avro {
                    for (i, v) in variants.iter().enumerate() {
                        if matches!(v, Schema::Null) {
                            continue;
                        }
                        match self.json_to_avro(j, v, path, style) {
                            Ok(x) => return Ok(AV::Union(i as u32, Box::new(x))),
                            Err(e) => errors.push(e),
                        }
                    }
                }
                // Plain input accepts Avro's tag shorthand only as a fallback.
                if style != InputStyle::SchemaDefault
                    && let Json::Object(o) = j
                    && o.len() == 1
                    && let Some((k, inner)) = o.iter().next()
                {
                    let mut short = None;
                    let mut ambiguous = false;
                    for (i, v) in variants.iter().enumerate() {
                        let name = self.branch_name(self.resolve(v)?)?;
                        if name == *k {
                            let x = self.json_to_avro(inner, v, path, style)?;
                            return Ok(AV::Union(i as u32, Box::new(x)));
                        }
                        if name.rsplit('.').next() == Some(k.as_str()) && short.replace(i).is_some()
                        {
                            ambiguous = true;
                        }
                    }
                    if ambiguous {
                        return Err(format!(
                            "{path}: ambiguous union branch {k:?}; use the full name"
                        ));
                    }
                    if let Some(i) = short {
                        let x = self.json_to_avro(inner, &variants[i], path, style)?;
                        return Ok(AV::Union(i as u32, Box::new(x)));
                    }
                }
                if style == InputStyle::Avro {
                    return Err(mismatch("a tagged Avro union branch"));
                }
                Err(format!(
                    "{path}: value matches no branch of the union: {}",
                    errors.join("; ")
                ))
            }
            Schema::Record(r) => {
                let Json::Object(o) = j else {
                    return Err(mismatch(&format!(
                        "an object (record {})",
                        r.name.fullname(None)
                    )));
                };
                // The lookup includes reader aliases. Writer input must use
                // canonical names, exactly the keys consumed below.
                if let Some(unknown) = o.keys().find(|k| field(r, k).is_err()) {
                    return Err(format!(
                        "{path}: unknown field {unknown:?} for record {} (fields: {})",
                        r.name.fullname(None),
                        r.fields
                            .iter()
                            .map(|f| f.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                }
                let mut fields = Vec::with_capacity(r.fields.len());
                for f in &r.fields {
                    let fpath = format!("{path}.{}", f.name);
                    let v = match (o.get(&f.name), &f.default) {
                        (Some(v), _) => self.json_to_avro(v, &f.schema, &fpath, style)?,
                        (None, Some(d)) => {
                            self.json_to_avro(d, &f.schema, &fpath, InputStyle::SchemaDefault)?
                        }
                        (None, None) if self.nullable(&f.schema) => {
                            self.json_to_avro(&Json::Null, &f.schema, &fpath, style)?
                        }
                        (None, None) => return Err(format!("{path}: missing field {:?}", f.name)),
                    };
                    fields.push((f.name.clone(), v));
                }
                Ok(AV::Record(fields))
            }
            Schema::Decimal(d) => {
                let mut bytes = match j {
                    Json::Number(n) => decimal_from_str(&n.to_string(), d.scale)?,
                    Json::String(_) if style != InputStyle::Plain => from_code_points(j)
                        .ok_or_else(|| mismatch("decimal bytes (code points 0-255)"))?,
                    Json::String(s) => match decimal_from_str(s, d.scale) {
                        Ok(b) => b,
                        // Only non-decimal text may be the Avro-JSON bytes form; a
                        // well-formed decimal that does not fit the scale is an error,
                        // never reinterpreted as raw bytes.
                        Err(e) if looks_like_decimal(s) => return Err(format!("{path}: {e}")),
                        Err(e) => from_code_points(j).ok_or_else(|| format!("{path}: {e}"))?,
                    },
                    _ => return Err(mismatch("a decimal (string or number)")),
                };
                if let InnerDecimalSchema::Fixed(f) = &d.inner {
                    if style != InputStyle::Plain && j.is_string() && bytes.len() != f.size {
                        return Err(mismatch(&format!("a fixed decimal of {} bytes", f.size)));
                    }
                    bytes = sign_extend(&bytes, f.size).ok_or_else(|| {
                        format!("{path}: decimal does not fit in {} bytes", f.size)
                    })?;
                }
                check_decimal_size(bytes.len())?;
                if d.precision.get() < unscaled_digits(&bytes).1.len() {
                    return Err(format!("{path}: decimal exceeds precision {}", d.precision));
                }
                Decimal::new(&bytes)
                    .map(AV::Decimal)
                    .map_err(|e| format!("{path}: {e}"))
            }
            Schema::BigDecimal if style != InputStyle::Plain => {
                let bytes = from_code_points(j).ok_or_else(|| mismatch("big-decimal bytes"))?;
                resolve_bytes(&bytes, s).map_err(|e| format!("{path}: {e}"))?;
                Ok(AV::Bytes(bytes))
            }
            Schema::BigDecimal => {
                let s = match j {
                    Json::Number(n) => n.to_string(),
                    Json::String(s) => s.clone(),
                    _ => return Err(mismatch("a decimal (string or number)")),
                };
                check_big_decimal_text(&s)?;
                let decimal = s
                    .parse::<apache_avro::BigDecimal>()
                    .map_err(|e| format!("{path}: invalid decimal {s:?}: {e}"))?;
                check_decimal_size(
                    usize::try_from(decimal.fractional_digit_count().unsigned_abs())
                        .unwrap_or(usize::MAX),
                )?;
                Self::payload(&Schema::BigDecimal, &[], AV::BigDecimal(decimal)).map(AV::Bytes)
            }
            Schema::Uuid(UuidSchema::Bytes | UuidSchema::Fixed(_))
                if style != InputStyle::Plain =>
            {
                from_code_points(j)
                    .and_then(|b| uuid::Uuid::from_slice(&b).ok())
                    .map(AV::Uuid)
                    .ok_or_else(|| mismatch("16 UUID bytes"))
            }
            Schema::Uuid(_) => j
                .as_str()
                .and_then(|s| uuid::Uuid::parse_str(s).ok())
                .map(AV::Uuid)
                .ok_or_else(|| mismatch("a UUID string")),
            Schema::Date => match j {
                Json::String(s) => time::parse_date(s)
                    .and_then(|d| i32::try_from(d).ok())
                    .map(AV::Date)
                    .ok_or_else(|| mismatch("a date (YYYY-MM-DD)")),
                _ => int(j)
                    .and_then(|i| i32::try_from(i).ok())
                    .map(AV::Date)
                    .ok_or_else(|| mismatch("a date")),
            },
            Schema::TimeMillis => time_value(j, Unit::Millis)
                .and_then(|t| i32::try_from(t).ok())
                .map(AV::TimeMillis)
                .ok_or_else(|| mismatch("a time (HH:MM:SS.sss or milliseconds)")),
            Schema::TimeMicros => time_value(j, Unit::Micros)
                .map(AV::TimeMicros)
                .ok_or_else(|| mismatch("a time (HH:MM:SS.ssssss or microseconds)")),
            Schema::TimestampMillis => ts(j, Unit::Millis)
                .map(AV::TimestampMillis)
                .ok_or_else(|| mismatch("a timestamp")),
            Schema::TimestampMicros => ts(j, Unit::Micros)
                .map(AV::TimestampMicros)
                .ok_or_else(|| mismatch("a timestamp")),
            Schema::TimestampNanos => ts(j, Unit::Nanos)
                .map(AV::TimestampNanos)
                .ok_or_else(|| mismatch("a timestamp")),
            Schema::LocalTimestampMillis => ts(j, Unit::Millis)
                .map(AV::LocalTimestampMillis)
                .ok_or_else(|| mismatch("a timestamp")),
            Schema::LocalTimestampMicros => ts(j, Unit::Micros)
                .map(AV::LocalTimestampMicros)
                .ok_or_else(|| mismatch("a timestamp")),
            Schema::LocalTimestampNanos => ts(j, Unit::Nanos)
                .map(AV::LocalTimestampNanos)
                .ok_or_else(|| mismatch("a timestamp")),
            Schema::Duration(_) => {
                if let Json::Object(o) = j {
                    let part = |k: &str| {
                        o.get(k)
                            .and_then(Json::as_u64)
                            .and_then(|v| u32::try_from(v).ok())
                            .ok_or_else(|| {
                                format!("{path}: duration needs {k:?} (unsigned 32-bit)")
                            })
                    };
                    Ok(AV::Duration(Duration::new(
                        Months::new(part("months")?),
                        Days::new(part("days")?),
                        Millis::new(part("millis")?),
                    )))
                } else {
                    match from_code_points(j) {
                        Some(b) if b.len() == 12 => {
                            let mut a = [0u8; 12];
                            a.copy_from_slice(&b);
                            Ok(AV::Duration(Duration::from(a)))
                        }
                        _ => Err(mismatch("a duration {months, days, millis}")),
                    }
                }
            }
            Schema::Ref { .. } => Err(format!("{path}: unresolved reference")),
        }
    }

    fn nullable(&self, s: &Schema) -> bool {
        matches!(self.resolve(s), Ok(Schema::Union(u)) if u.is_nullable())
    }
}

// Bound decimal conversion work and scale-based padding before any formatting.
// A single raw byte can otherwise request billions of fractional digits.
const DECIMAL_LIMIT: usize = 4096;

fn check_big_decimal_text(s: &str) -> Result<(), String> {
    if s.len() > DECIMAL_LIMIT {
        return Err(format!(
            "Avro big-decimal text exceeds the codec limit of {DECIMAL_LIMIT} bytes; use shorter text or Avro JSON bytes (--avro-json on consume)"
        ));
    }
    Ok(())
}

fn check_decimal_size(n: usize) -> Result<(), String> {
    if n > DECIMAL_LIMIT {
        return Err(format!(
            "Avro decimal exceeds the codec limit of {DECIMAL_LIMIT} digits of precision or scale, or {DECIMAL_LIMIT} physical bytes"
        ));
    }
    Ok(())
}

/// Check decimal bounds and replace big-decimal in reader/writer schemas.
/// Keep the original logical types in the JSON conversion schema and name map.
fn prepare_wire_schema(schema: &mut Schema, has_map: &mut bool) -> Result<bool, String> {
    let mut changed = false;
    match schema {
        Schema::Decimal(d) => {
            check_decimal_size(d.precision.get().max(d.scale))?;
            if let InnerDecimalSchema::Fixed(f) = &d.inner {
                check_decimal_size(f.size)?;
            }
        }
        Schema::BigDecimal => {
            *schema = Schema::Bytes;
            changed = true;
        }
        Schema::Record(r) => {
            for field in &mut r.fields {
                changed |= prepare_wire_schema(&mut field.schema, has_map)?;
            }
        }
        Schema::Array(a) => changed = prepare_wire_schema(&mut a.items, has_map)?,
        Schema::Map(m) => {
            *has_map = true;
            changed = prepare_wire_schema(&mut m.types, has_map)?;
        }
        Schema::Union(u) => {
            let mut variants = u.variants().to_vec();
            for v in &mut variants {
                changed |= prepare_wire_schema(v, has_map)?;
            }
            if changed {
                *u = apache_avro::schema::UnionSchema::new(variants).map_err(|e| e.to_string())?;
            }
        }
        _ => {}
    }
    Ok(changed)
}

/// apache-avro resolves big-decimal without checking for trailing bytes.
/// Check the integer length before it can allocate, then require exactly one scale.
fn resolve_bytes(bytes: &[u8], schema: &Schema) -> Result<AV, String> {
    if matches!(schema, Schema::Decimal(_) | Schema::BigDecimal) {
        check_decimal_size(bytes.len())?;
    }
    if matches!(schema, Schema::BigDecimal) {
        // Avro longs are zigzag LEB128. prost checks for overflow in byte ten,
        // which apache-avro 0.23 silently truncates. The scale may have either sign.
        let mut rest = bytes;
        let invalid = "invalid big-decimal integer length";
        let len = prost::encoding::decode_varint(&mut rest).map_err(|_| invalid)?;
        if len == 0 || len & 1 != 0 {
            return Err(invalid.into());
        }
        rest = usize::try_from(len >> 1)
            .ok()
            .and_then(|n| rest.get(n..))
            .ok_or(invalid)?;
        let scale =
            prost::encoding::decode_varint(&mut rest).map_err(|_| "invalid big-decimal scale")?;
        // Bound both positive and negative scales (zigzag unsigned form).
        check_decimal_size(usize::try_from(scale.div_ceil(2)).unwrap_or(usize::MAX))?;
        if !rest.is_empty() {
            return Err("unexpected bytes after the big-decimal scale".into());
        }
    }
    let value = AV::Bytes(bytes.to_vec())
        .resolve(schema)
        .map_err(|e| e.to_string())?;
    if let AV::BigDecimal(decimal) = &value {
        check_decimal_size(usize::try_from(decimal.digits()).unwrap_or(usize::MAX))?;
    }
    Ok(value)
}

fn collect_names(s: &Schema, out: &mut HashMap<Name, Schema>) {
    match s {
        Schema::Record(r) => {
            if out.insert(r.name.clone(), s.clone()).is_none() {
                for f in &r.fields {
                    collect_names(&f.schema, out);
                }
            }
        }
        Schema::Enum(e) => {
            out.insert(e.name.clone(), s.clone());
        }
        Schema::Fixed(f) | Schema::Duration(f) | Schema::Uuid(UuidSchema::Fixed(f)) => {
            out.insert(f.name.clone(), s.clone());
        }
        Schema::Decimal(d) => {
            if let InnerDecimalSchema::Fixed(f) = &d.inner {
                out.insert(f.name.clone(), s.clone());
            }
        }
        Schema::Array(a) => collect_names(&a.items, out),
        Schema::Map(m) => collect_names(&m.types, out),
        Schema::Union(u) => {
            for v in u.variants() {
                collect_names(v, out);
            }
        }
        _ => {}
    }
}

fn field<'a>(
    r: &'a RecordSchema,
    name: &str,
) -> Result<&'a apache_avro::schema::RecordField, String> {
    r.lookup
        .get(name)
        .and_then(|&i| r.fields.get(i))
        .filter(|f| f.name == name)
        .ok_or_else(|| format!("field {name} not in record {}", r.name.fullname(None)))
}

fn float(f: f64) -> Json {
    match Number::from_f64(f) {
        Some(n) => Json::Number(n),
        None if f.is_nan() => Json::String("NaN".into()),
        None if f > 0.0 => Json::String("Infinity".into()),
        None => Json::String("-Infinity".into()),
    }
}

fn to_f64(j: &Json) -> Option<f64> {
    match j {
        Json::Number(n) => n.as_f64(),
        Json::String(s) => match s.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        },
        _ => None,
    }
}

/// Integers from JSON numbers, or numeric strings (64-bit values often arrive
/// as strings, e.g. from Protobuf JSON).
fn int(j: &Json) -> Option<i64> {
    match j {
        Json::Number(n) => n.as_i64(),
        Json::String(s) => s.parse().ok(),
        _ => None,
    }
}

fn time_value(j: &Json, unit: Unit) -> Option<i64> {
    match j {
        Json::String(s) if s.contains(':') => time::parse_time(s, unit),
        _ => int(j),
    }
}

fn ts(j: &Json, unit: Unit) -> Option<i64> {
    match j {
        Json::String(s) if s.contains('-') && s.len() >= 10 && !s.starts_with('-') => {
            time::parse_timestamp(s, unit)
        }
        _ => int(j),
    }
}

fn describe(j: &Json) -> String {
    let s = j.to_string();
    let kind = match j {
        Json::Null => "null",
        Json::Bool(_) => "boolean",
        Json::Number(_) => "number",
        Json::String(_) => "string",
        Json::Array(_) => "array",
        Json::Object(_) => "object",
    };
    if s.chars().count() > 40 {
        format!("{kind} {}…", s.chars().take(40).collect::<String>())
    } else {
        format!("{kind} {s}")
    }
}

/// Avro JSON bytes: one code point (0–255) per byte.
pub(crate) fn code_points(b: &[u8]) -> Json {
    Json::String(b.iter().map(|&c| char::from(c)).collect())
}

fn from_code_points(j: &Json) -> Option<Vec<u8>> {
    j.as_str()?
        .chars()
        .map(|c| u8::try_from(u32::from(c)).ok())
        .collect()
}

/// Sign and magnitude of an unscaled two's-complement big-endian decimal.
fn unscaled_digits(bytes: &[u8]) -> (bool, String) {
    let negative = bytes.first().is_some_and(|b| b & 0x80 != 0);
    let mut mag: Vec<u8> = bytes.to_vec();
    if negative {
        // Two's complement negation: invert and add one.
        for b in &mut mag {
            *b = !*b;
        }
        for b in mag.iter_mut().rev() {
            let (v, carry) = b.overflowing_add(1);
            *b = v;
            if !carry {
                break;
            }
        }
    }
    (negative, magnitude_to_decimal(&mag))
}

fn format_decimal(negative: bool, mut digits: String, scale: usize) -> String {
    if digits.len() <= scale {
        digits = format!("{}{digits}", "0".repeat(scale + 1 - digits.len()));
    }
    let (int_part, frac) = digits.split_at(digits.len() - scale);
    let sign = if negative && digits.bytes().any(|d| d != b'0') {
        "-"
    } else {
        ""
    };
    if scale == 0 {
        format!("{sign}{int_part}")
    } else {
        format!("{sign}{int_part}.{frac}")
    }
}

fn magnitude_to_decimal(mag: &[u8]) -> String {
    let mut n: Vec<u8> = mag.iter().copied().skip_while(|&b| b == 0).collect();
    if n.is_empty() {
        return "0".into();
    }
    let mut out = Vec::new();
    while !n.is_empty() {
        let mut rem: u32 = 0;
        for b in &mut n {
            let cur = (rem << 8) | u32::from(*b);
            *b = (cur / 10) as u8;
            rem = cur % 10;
        }
        out.push(b'0' + rem as u8);
        let lead = n.iter().take_while(|&&b| b == 0).count();
        n.drain(..lead);
    }
    out.reverse();
    String::from_utf8(out).unwrap_or_default()
}

/// True when `s` is plain decimal syntax (optional sign, digits, at most one '.').
fn looks_like_decimal(s: &str) -> bool {
    let t = s.trim();
    let t = t.strip_prefix(['-', '+']).unwrap_or(t);
    let (i, f) = t.split_once('.').unwrap_or((t, ""));
    let digits = |p: &str| p.chars().all(|c| c.is_ascii_digit());
    !(i.is_empty() && f.is_empty()) && digits(i) && digits(f)
}

/// Exact decimal string → unscaled two's-complement big-endian bytes (minimal).
pub(crate) fn decimal_from_str(s: &str, scale: usize) -> Result<Vec<u8>, String> {
    let t = s.trim();
    let (negative, t) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let (int_part, frac) = t.split_once('.').unwrap_or((t, ""));
    let valid = |p: &str| p.chars().all(|c| c.is_ascii_digit());
    if (int_part.is_empty() && frac.is_empty()) || !valid(int_part) || !valid(frac) {
        return Err(format!("invalid decimal {s:?}"));
    }
    let frac_trimmed = frac.trim_end_matches('0');
    if frac_trimmed.len() > scale {
        return Err(format!(
            "decimal {s:?} has more than {scale} fractional digits"
        ));
    }
    let int_part = int_part.trim_start_matches('0');
    check_decimal_size(int_part.len().saturating_add(scale))?;
    let digits = format!("{int_part}{frac_trimmed:0<scale$}");
    // Base-256 magnitude from decimal digits.
    let mut mag: Vec<u8> = vec![0];
    for d in digits.bytes() {
        let mut carry = u32::from(d - b'0');
        for b in mag.iter_mut().rev() {
            let v = u32::from(*b) * 10 + carry;
            *b = v as u8;
            carry = v >> 8;
        }
        while carry > 0 {
            mag.insert(0, carry as u8);
            carry >>= 8;
        }
    }
    let lead = mag
        .iter()
        .take_while(|&&b| b == 0)
        .count()
        .min(mag.len() - 1);
    mag.drain(..lead);
    if mag[0] & 0x80 != 0 {
        mag.insert(0, 0);
    }
    let is_zero = mag.iter().all(|&b| b == 0);
    if negative && !is_zero {
        for b in &mut mag {
            *b = !*b;
        }
        for b in mag.iter_mut().rev() {
            let (v, carry) = b.overflowing_add(1);
            *b = v;
            if !carry {
                break;
            }
        }
        // Drop redundant leading 0xff bytes.
        while mag.len() > 1 && mag[0] == 0xff && mag[1] & 0x80 != 0 {
            mag.remove(0);
        }
    }
    Ok(mag)
}

fn sign_extend(bytes: &[u8], size: usize) -> Option<Vec<u8>> {
    let negative = bytes.first().is_some_and(|b| b & 0x80 != 0);
    let fill = if negative { 0xff } else { 0 };
    if bytes.len() > size {
        // Only redundant sign bytes may be dropped.
        let extra = bytes.len() - size;
        let ok =
            bytes[..extra].iter().all(|&b| b == fill) && (bytes[extra] & 0x80 != 0) == negative;
        return ok.then(|| bytes[extra..].to_vec());
    }
    let mut v = vec![fill; size - bytes.len()];
    v.extend_from_slice(bytes);
    Some(v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ORDER: &str = r#"{
      "type": "record", "name": "Order", "namespace": "shop",
      "fields": [
        {"name": "id", "type": "long"},
        {"name": "customer", "type": ["null", "string"], "default": null},
        {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}},
        {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "PAID"]}},
        {"name": "created", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "day", "type": {"type": "int", "logicalType": "date"}},
        {"name": "uid", "type": {"type": "string", "logicalType": "uuid"}},
        {"name": "tags", "type": {"type": "array", "items": "string"}, "default": []},
        {"name": "attrs", "type": {"type": "map", "values": "int"}, "default": {}},
        {"name": "raw", "type": "bytes", "default": ""},
        {"name": "next", "type": ["null", "Status", "long"], "default": null}
      ]
    }"#;

    fn order_json() -> Json {
        json!({
            "id": 7,
            "customer": "ada",
            "amount": "12.50",
            "status": "PAID",
            "created": "2024-01-01T00:00:00.123Z",
            "day": "2024-01-02",
            "uid": "8a1d2e3c-4b5f-4a6d-9e7f-0a1b2c3d4e5f",
            "tags": ["a", "b"],
            "attrs": {"x": 1},
            "raw": "\u{0}\u{ff}",
            "next": 3
        })
    }

    #[test]
    fn plain_round_trip_with_logical_types() {
        let c = AvroCodec::parse(ORDER, &[]).unwrap();
        assert_eq!(c.full_name().as_deref(), Some("shop.Order"));
        let bytes = c.encode(&order_json()).unwrap();
        let back = c.decode(&bytes, AvroJson::Plain).unwrap();
        assert_eq!(back, order_json());
        // Keys keep schema order.
        let keys: Vec<&String> = back.as_object().unwrap().keys().collect();
        assert_eq!(keys[0], "id");
        assert_eq!(keys[10], "next");
    }

    #[test]
    fn avro_json_style_wraps_unions_and_round_trips() {
        let c = AvroCodec::parse(ORDER, &[]).unwrap();
        let bytes = c.encode(&order_json()).unwrap();
        let avro = c.decode(&bytes, AvroJson::Avro).unwrap();
        assert_eq!(avro["customer"], json!({"string": "ada"}));
        assert_eq!(avro["next"], json!({"long": 3}));
        assert_eq!(avro["created"], json!(1_704_067_200_123i64));
        assert_eq!(avro["day"], json!(19_724));
        assert_eq!(avro["amount"], json!("\u{4}\u{e2}"), "1250 as code points");
        // Avro JSON input encodes to the same bytes.
        assert_eq!(c.encode_with_style(&avro, AvroJson::Avro).unwrap(), bytes);
    }

    #[test]
    fn defaults_and_errors() {
        let c = AvroCodec::parse(ORDER, &[]).unwrap();
        let minimal = json!({"id": 1, "amount": 1, "status": "NEW", "created": 0, "day": 0,
                             "uid": "8a1d2e3c-4b5f-4a6d-9e7f-0a1b2c3d4e5f"});
        let back = c
            .decode(&c.encode(&minimal).unwrap(), AvroJson::Plain)
            .unwrap();
        assert_eq!(back["customer"], Json::Null);
        assert_eq!(back["amount"], "1.00");
        assert_eq!(back["created"], "1970-01-01T00:00:00.000Z");
        let mut bad = minimal.clone();
        bad["status"] = json!("GONE");
        assert!(
            c.encode(&bad)
                .unwrap_err()
                .contains("not a symbol of enum shop.Status")
        );
        let mut unknown = minimal.clone();
        unknown["nope"] = json!(1);
        assert!(
            c.encode(&unknown)
                .unwrap_err()
                .contains("unknown field \"nope\"")
        );
        let missing = json!({"id": 1});
        assert!(c.encode(&missing).unwrap_err().contains("missing field"));
        let mut overflow = minimal;
        overflow["amount"] = json!("1.234");
        assert!(c.encode(&overflow).is_err());
    }

    #[test]
    fn decimal_scale_overflow_is_not_reinterpreted_as_bytes() {
        // "12.345" on decimal(38,2) used to become raw ASCII bytes.
        let c = AvroCodec::parse(
            r#"{"type":"bytes","logicalType":"decimal","precision":38,"scale":2}"#,
            &[],
        )
        .unwrap();
        let e = c.encode(&json!("12.345")).unwrap_err();
        assert!(e.contains("fractional digits"), "{e}");
        assert!(c.encode(&json!("12.34")).is_ok());
    }

    #[test]
    fn confluent_top_level_bytes_have_no_length() {
        let raw = AvroCodec::parse(r#""bytes""#, &[]).unwrap();
        for bytes in [&[][..], &[0], &[2, 0xff], &[0x80; 128]] {
            let text = code_points(bytes);
            assert_eq!(raw.encode(&text).unwrap(), bytes);
            for style in [AvroJson::Plain, AvroJson::Avro] {
                assert_eq!(raw.decode(bytes, style).unwrap(), text);
            }
        }
        let nested = AvroCodec::parse(
            r#"{"type":"record","name":"Blob","fields":[{"name":"data","type":"bytes"}]}"#,
            &[],
        )
        .unwrap();
        let value = json!({"data":"ÿ"});
        assert_eq!(nested.encode(&value).unwrap(), [2, 0xff]);
        assert_eq!(nested.decode(&[2, 0xff], AvroJson::Plain).unwrap(), value);
    }

    #[test]
    fn confluent_bytes_logical_types() {
        const DECIMAL: &str = r#"{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}"#;
        let c = AvroCodec::parse(DECIMAL, &[]).unwrap();
        assert_eq!(c.encode(&json!("1")).unwrap(), [100]);
        for (schema, input, wire) in [
            (DECIMAL, "0.49", b"1".as_slice()),
            (DECIMAL, "125.94", b"12".as_slice()),
            (
                r#"{"type":"bytes","logicalType":"decimal","precision":160,"scale":0}"#,
                "52579638940951361174800098032179788735213199296440758344013966445967702078719792065889703130066287951725615130143082552367662285537045372338955486298369",
                &[1; 64], // Avro's outer length would take two bytes (80 01).
            ),
            (DECIMAL, "12.50", &[4, 226]),
            (
                r#"{"type":"bytes","logicalType":"uuid"}"#,
                "01010101-0101-0101-0101-010101010101",
                &[1; 16],
            ),
            (
                r#"{"type":"bytes","logicalType":"big-decimal"}"#,
                "12.50",
                &[4, 4, 226, 4],
            ),
        ] {
            let c = AvroCodec::parse(schema, &[]).unwrap();
            assert_eq!(c.encode(&json!(input)).unwrap(), wire, "{schema}");
            assert_eq!(c.decode(wire, AvroJson::Plain).unwrap(), input, "{schema}");
            let physical = code_points(wire);
            assert_eq!(
                c.decode(wire, AvroJson::Avro).unwrap(),
                physical,
                "{schema}"
            );
            assert_eq!(
                c.encode_with_style(&physical, AvroJson::Avro).unwrap(),
                wire,
                "{schema}"
            );
        }
    }

    #[test]
    fn decimal_defaults_and_collection_items_use_physical_avro_json() {
        let c = AvroCodec::parse(r#"{"type":"record","name":"Totals","fields":[
            {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2},"default":"1"},
            {"name":"items","type":{"type":"array","items":{"type":"map","values":
                {"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}}}]}"#, &[]).unwrap();
        let bytes = c.encode(&json!({"items":[{"k":"0.49"}]})).unwrap();
        let avro = json!({"amount":"1", "items":[{"k":"1"}]});
        assert_eq!(c.decode(&bytes, AvroJson::Avro).unwrap(), avro);
        assert_eq!(c.encode_with_style(&avro, AvroJson::Avro).unwrap(), bytes);
    }

    #[test]
    fn union_exact_name_precedes_short_names_and_defaults_are_physical() {
        let c = AvroCodec::parse(
            r#"[
            {"type":"fixed","name":"ns.D","size":1,"logicalType":"decimal","precision":2,"scale":2},
            {"type":"fixed","name":"D","size":1,"logicalType":"decimal","precision":2,"scale":0}]"#,
            &[],
        )
        .unwrap();
        for (index, tag, plain) in [(0, "ns.D", "0.49"), (2, "D", "49")] {
            let wire = [index, 0x31];
            let avro = json!({(tag):"1"});
            assert_eq!(c.decode(&wire, AvroJson::Avro).unwrap(), avro);
            assert_eq!(c.encode_with_style(&avro, AvroJson::Avro).unwrap(), wire);
            assert_eq!(c.decode(&wire, AvroJson::Plain).unwrap(), plain);
        }
        let defaults = AvroCodec::parse(r#"{"type":"record","name":"R","fields":[
            {"name":"d","type":[{"type":"bytes","logicalType":"decimal","precision":9,"scale":2},"null"],"default":"1"}]}"#, &[]).unwrap();
        let bytes = defaults.encode(&json!({})).unwrap();
        assert_eq!(bytes, [0, 2, 0x31]);
        assert_eq!(
            defaults.decode(&bytes, AvroJson::Plain).unwrap(),
            json!({"d":"0.49"})
        );
    }

    #[test]
    fn union_short_names_must_be_unambiguous() {
        let c = AvroCodec::parse(
            r#"[
            {"type":"fixed","name":"ns.D","size":1},
            {"type":"fixed","name":"other.D","size":1},
            {"type":"fixed","name":"ns.F","size":1}]"#,
            &[],
        )
        .unwrap();
        let err = c
            .encode_with_style(&json!({"D":"1"}), AvroJson::Avro)
            .unwrap_err();
        assert!(err.contains("ambiguous union branch"), "{err}");
        assert_eq!(
            c.encode_with_style(&json!({"F":"1"}), AvroJson::Avro)
                .unwrap(),
            [4, 49]
        );
        assert_eq!(
            c.encode_with_style(&json!({"other.D":"1"}), AvroJson::Avro)
                .unwrap(),
            [2, 49]
        );
    }

    #[test]
    fn writer_aliases_cannot_swallow_tags_or_maps() {
        let a = r#"{"type":"record","name":"A","fields":[{"name":"n","aliases":["R"],"type":"int","default":0}]}"#;
        let c = AvroCodec::parse(
            &format!(
                r#"[{a},{{"type":"record","name":"R","fields":[{{"name":"x","type":"int"}}]}}]"#
            ),
            &[],
        )
        .unwrap();
        assert_eq!(c.encode(&json!({"R":{"x":7}})).unwrap(), [2, 14]);
        let c =
            AvroCodec::parse(&format!(r#"[{a},{{"type":"map","values":"string"}}]"#), &[]).unwrap();
        assert_eq!(
            c.encode(&json!({"R":"x"})).unwrap(),
            [2, 2, 2, b'R', 2, b'x', 0]
        );
        let c = AvroCodec::parse(a, &[]).unwrap();
        assert!(
            c.encode(&json!({"R":7,"n":1}))
                .unwrap_err()
                .contains("unknown field")
        );

        let c = AvroCodec::parse(r#"["null","string"]"#, &[]).unwrap();
        assert_eq!(
            c.encode(&json!({"string":"ada"})).unwrap(),
            [2, 6, b'a', b'd', b'a']
        );
        assert!(
            c.encode_with_style(&json!("ada"), AvroJson::Avro)
                .unwrap_err()
                .contains("tagged Avro union")
        );
    }

    #[test]
    fn decimal_conversion_bounds_schema_and_payload_sizes() {
        let huge =
            r#"{"type":"bytes","logicalType":"decimal","precision":2147483647,"scale":2147483647}"#;
        assert!(
            AvroCodec::parse(huge, &[])
                .unwrap_err()
                .contains("codec limit")
        );
        let nested = format!(r#"{{"type":"array","items":{huge}}}"#);
        assert!(
            AvroCodec::parse(&nested, &[])
                .unwrap_err()
                .contains("codec limit")
        );
        assert!(
            decimal_from_str("1", usize::MAX)
                .unwrap_err()
                .contains("codec limit")
        );
        let c = AvroCodec::parse(
            r#"{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}"#,
            &[],
        )
        .unwrap();
        let long = vec![1; DECIMAL_LIMIT + 1];
        assert!(
            c.decode(&long, AvroJson::Plain)
                .unwrap_err()
                .contains("codec limit")
        );
        assert!(
            c.encode_with_style(&code_points(&long), AvroJson::Avro)
                .unwrap_err()
                .contains("codec limit")
        );
        let c = AvroCodec::parse(r#"{"type":"bytes","logicalType":"big-decimal"}"#, &[]).unwrap();
        for input in ["1e4097", "1e-4097"] {
            assert!(c.encode(&json!(input)).unwrap_err().contains("codec limit"));
        }
        for scale in [8193, 8194] {
            let mut field = vec![2, 1];
            prost::encoding::encode_varint(scale, &mut field);
            assert!(
                c.decode(&field, AvroJson::Plain)
                    .unwrap_err()
                    .contains("codec limit")
            );
        }
    }

    #[test]
    fn decimal_limits_include_physical_precision_text_and_nested_storage() {
        let big = r#"{"type":"bytes","logicalType":"big-decimal"}"#;
        let root = AvroCodec::parse(big, &[]).unwrap();
        let nested = |ty: &str| {
            AvroCodec::parse(
                &format!(r#"{{"type":"record","name":"R","fields":[{{"name":"d","type":{ty}}}]}}"#),
                &[],
            )
            .unwrap()
        };
        let field = |bytes: &[u8]| {
            let mut out = vec![];
            prost::encoding::encode_varint((bytes.len() as u64) * 2, &mut out);
            out.extend(bytes);
            out
        };
        // 4,932 digits, despite occupying fewer than 4,096 bytes.
        let mut integer = vec![255; 2048];
        integer[0] = 127;
        let mut raw = field(&integer);
        raw.push(0);
        let record = nested(big);
        for style in [AvroJson::Plain, AvroJson::Avro] {
            assert!(
                root.decode(&raw, style)
                    .unwrap_err()
                    .contains("codec limit")
            );
            assert!(
                record
                    .decode(&field(&raw), style)
                    .unwrap_err()
                    .contains("codec limit")
            );
        }
        assert!(
            root.encode_with_style(&code_points(&raw), AvroJson::Avro)
                .unwrap_err()
                .contains("codec limit")
        );
        let digits = "9".repeat(4096);
        let bytes = root.encode(&json!(digits)).unwrap();
        assert_eq!(root.decode(&bytes, AvroJson::Plain).unwrap(), digits);
        let minus = format!("-{digits}");
        let mut negative = field(&decimal_from_str(&minus, 0).unwrap());
        negative.push(0);
        assert!(
            root.decode(&negative, AvroJson::Plain)
                .unwrap_err()
                .contains("big-decimal text")
        );
        assert_eq!(
            root.decode(&negative, AvroJson::Avro).unwrap(),
            code_points(&negative)
        );
        for input in ["1".repeat(4097), format!("{}1", "0".repeat(4096))] {
            let err = root.encode(&json!(input)).unwrap_err();
            assert!(
                err.contains("big-decimal text") && err.contains("4096 bytes"),
                "{err}"
            );
        }
        assert_eq!(
            root.encode(&json!(format!("{}1", "0".repeat(4095))))
                .unwrap(),
            [2, 1, 0]
        );
        assert_eq!(decimal_from_str("000001.25", 2).unwrap(), [125]);
        assert_eq!(root.encode(&json!("1e-4096")).unwrap(), [2, 1, 128, 64]);
        let fixed = |size| {
            AvroCodec::parse(
                &format!(
                    r#"{{"type":"fixed","name":"D","size":{size},"logicalType":"decimal","precision":3,"scale":1}}"#
                ),
                &[],
            )
        };
        let mut padded = vec![0; 4096];
        padded[4095] = 12;
        assert_eq!(fixed(4096).unwrap().encode(&json!("1.2")).unwrap(), padded);
        assert!(fixed(4097).unwrap_err().contains("codec limit"));
        let record = nested(r#"{"type":"bytes","logicalType":"decimal","precision":3,"scale":1}"#);
        assert_eq!(
            record.decode(&field(&padded), AvroJson::Plain).unwrap(),
            json!({"d":"1.2"})
        );
        padded.insert(0, 0);
        assert!(
            record
                .decode(&field(&padded), AvroJson::Plain)
                .unwrap_err()
                .contains("codec limit")
        );
    }

    #[test]
    fn nested_decimal_precision_and_independent_big_decimal_storage_limits() {
        let schema = |precision| {
            format!(
                r#"{{"type":"bytes","logicalType":"decimal","precision":{precision},"scale":0}}"#
            )
        };
        assert!(AvroCodec::parse(&schema(4096), &[]).is_ok());
        assert!(
            AvroCodec::parse(&schema(4097), &[])
                .unwrap_err()
                .contains("codec limit")
        );
        let fixed = r#"{"type":"fixed","name":"D","size":2,"logicalType":"decimal","precision":2,"scale":0}"#;
        for (field, bytes) in [(schema(2), [2, 123]), (fixed.to_string(), [0, 123])] {
            let s = format!(
                r#"{{"type":"record","name":"R","fields":[{{"name":"d","type":{field}}}]}}"#
            );
            let c = AvroCodec::parse(&s, &[]).unwrap();
            for style in [AvroJson::Plain, AvroJson::Avro] {
                assert!(
                    c.decode(&bytes, style)
                        .unwrap_err()
                        .contains("decimal exceeds precision 2")
                );
                c.decode(&[bytes[0], 99], style).unwrap();
            }
        }
        let root =
            AvroCodec::parse(r#"{"type":"bytes","logicalType":"big-decimal"}"#, &[]).unwrap();
        for n in [4096, 4097] {
            let mut raw = vec![];
            prost::encoding::encode_varint((n as u64 - 3) * 2, &mut raw);
            raw.resize(n - 2, 0);
            raw.extend([1, 0]);
            assert_eq!(raw.len(), n);
            let physical = code_points(&raw);
            let encoded = root.encode_with_style(&physical, AvroJson::Avro);
            let plain = root.decode(&raw, AvroJson::Plain);
            let avro = root.decode(&raw, AvroJson::Avro);
            if n == 4096 {
                assert_eq!(encoded.unwrap(), raw);
                assert_eq!(plain.unwrap(), "1");
                assert_eq!(avro.unwrap(), physical);
            } else {
                for e in [encoded.unwrap_err(), plain.unwrap_err(), avro.unwrap_err()] {
                    assert!(e.contains("codec limit"), "{e}");
                }
            }
        }
    }

    #[test]
    fn plain_union_maps_and_defaults_are_not_explicit_tags() {
        let c = AvroCodec::parse(
            r#"[
            {"type":"fixed","name":"ns.D","size":1},
            {"type":"fixed","name":"other.D","size":1},
            {"type":"map","values":"int"}]"#,
            &[],
        )
        .unwrap();
        let wire = [4, 2, 2, b'D', 84, 0];
        let plain = c.decode(&wire, AvroJson::Plain).unwrap();
        assert_eq!(plain, json!({"D":42}));
        assert_eq!(c.encode(&plain).unwrap(), wire);

        let c = AvroCodec::parse(
            r#"[{"type":"fixed","name":"F","size":2},{"type":"map","values":"string"}]"#,
            &[],
        )
        .unwrap();
        let input = json!({"F":"x"});
        assert_eq!(c.encode(&input).unwrap(), [2, 2, 2, b'F', 2, b'x', 0]);
        let err = c.encode_with_style(&input, AvroJson::Avro).unwrap_err();
        assert!(err.contains("fixed F of 2 bytes"), "{err}");

        let c = AvroCodec::parse(r#"{"type":"record","name":"R","fields":[
            {"name":"m","type":[{"type":"map","values":"string"},"null"],"default":{"map":"hello"}}]}"#, &[]).unwrap();
        for style in [AvroJson::Plain, AvroJson::Avro] {
            let wire = c.encode_with_style(&json!({}), style).unwrap();
            assert_eq!(
                c.decode(&wire, AvroJson::Plain).unwrap(),
                json!({"m":{"map":"hello"}})
            );
        }
    }

    #[test]
    fn map_keys_that_also_form_valid_union_tags_survive_replay() {
        let c = AvroCodec::parse(r#"{"type":"record","name":"R","fields":[
            {"name":"m","type":[{"type":"map","values":{"type":"map","values":"string"}},"null"],"default":{"map":{}}},
            {"name":"s","type":[{"type":"map","values":"string"},"string"],"default":{"string":"hello"}}]}"#, &[]).unwrap();
        let plain = json!({"m":{"map":{}}, "s":{"string":"hello"}});
        let tagged = json!({"m":{"map":{"map":{}}}, "s":{"map":{"string":"hello"}}});
        for (style, expected) in [(AvroJson::Plain, plain), (AvroJson::Avro, tagged)] {
            let wire = c.encode_with_style(&json!({}), style).unwrap();
            assert_eq!(wire[0], 0);
            assert_eq!(wire[8], 0); // s is a map, not the string branch
            let decoded = c.decode(&wire, style).unwrap();
            assert_eq!(decoded, expected);
            assert_eq!(c.encode_with_style(&decoded, style).unwrap(), wire);
        }
    }

    #[test]
    fn big_decimal_validates_lengths_scale_and_nested_bytes() {
        let root =
            AvroCodec::parse(r#"{"type":"bytes","logicalType":"big-decimal"}"#, &[]).unwrap();
        let nested = AvroCodec::parse(
            r#"{"type":"record","name":"R","fields":[
            {"name":"d","type":{"type":"bytes","logicalType":"big-decimal"}}]}"#,
            &[],
        )
        .unwrap();
        let invalid = "invalid big-decimal integer length";
        let overflow_len = [&[0x82][..], &[0x80; 8], &[2, 1, 0]].concat();
        let overflow_scale = [&[2, 1][..], &[0x80; 9], &[2]].concat();
        for (bytes, why) in [
            (&[0, 0][..], invalid),
            (&[1, 0], invalid),
            (&[6, 1, 0], invalid),
            (&overflow_len, invalid),
            (&overflow_scale, "invalid big-decimal scale"),
            (
                &[4, 4, 226, 4, 255],
                "unexpected bytes after the big-decimal scale",
            ),
        ] {
            let field = [&[(bytes.len() * 2) as u8][..], bytes].concat();
            for style in [AvroJson::Plain, AvroJson::Avro] {
                assert_eq!(root.decode(bytes, style).unwrap_err(), why);
                assert_eq!(nested.decode(&field, style).unwrap_err(), why);
            }
            let err = root
                .encode_with_style(&code_points(bytes), AvroJson::Avro)
                .unwrap_err();
            assert!(err.contains(why), "{err}");
        }
        // A redundant sign byte is valid. Avro JSON must not normalize it away.
        let field = [10, 6, 0, 4, 226, 4];
        let avro = json!({"d":code_points(&field[1..])});
        assert_eq!(
            nested.decode(&field, AvroJson::Plain).unwrap(),
            json!({"d":"12.50"})
        );
        assert_eq!(nested.decode(&field, AvroJson::Avro).unwrap(), avro);
        assert_eq!(
            nested.encode_with_style(&avro, AvroJson::Avro).unwrap(),
            field
        );
    }

    #[test]
    fn inline_big_decimal_checks_every_map_entry() {
        let map = r#"{"type":"map","values":{"type":"bytes","logicalType":"big-decimal"}}"#;
        let c = AvroCodec::parse(map, &[]).unwrap();
        // First k has a truncated integer; a later valid k must not hide it.
        for wire in [
            &[4, 2, b'k', 2, 2, 2, b'k', 6, 2, 1, 0, 0][..],
            &[2, 2, b'k', 2, 2, 2, 2, b'k', 6, 2, 1, 0, 0], // across blocks
        ] {
            for style in [AvroJson::Plain, AvroJson::Avro] {
                let err = c.decode(wire, style).unwrap_err();
                assert!(err.contains("duplicate Avro map key"), "{err}");
            }
        }
        let c = AvroCodec::parse(&format!(r#"{{"type":"array","items":{map}}}"#), &[]).unwrap();
        let trailing = [2, 2, 2, b'k', 8, 2, 1, 0, 255, 0, 0];
        for style in [AvroJson::Plain, AvroJson::Avro] {
            let err = c.decode(&trailing, style).unwrap_err();
            assert!(
                err.contains("unexpected bytes after the big-decimal scale"),
                "{err}"
            );
        }
        let wire = [2, 2, 2, b'k', 8, 4, 0, 1, 0, 0, 0]; // redundant sign byte
        assert_eq!(
            c.decode(&wire, AvroJson::Plain).unwrap(),
            json!([{"k":"1"}])
        );
        let physical = json!([{"k":code_points(&[4,0,1,0])}]);
        assert_eq!(c.decode(&wire, AvroJson::Avro).unwrap(), physical);
        assert_eq!(
            c.encode_with_style(&physical, AvroJson::Avro).unwrap(),
            wire
        );
    }

    #[test]
    fn referenced_big_decimal_in_union_and_collections() {
        let reference = r#"{"type":"record","name":"Amount","fields":[
            {"name":"n","type":["null",{"type":"bytes","logicalType":"big-decimal"}]}]}"#;
        let c = AvroCodec::parse(
            r#"{"type":"array","items":{"type":"map","values":"Amount"}}"#,
            &[reference],
        )
        .unwrap();
        let plain = json!([{"total":{"n":"12.50"}}]);
        let avro = json!([{"total":{"n":{"bytes":code_points(&[4,4,226,4])}}}]);
        let bytes = c.encode(&plain).unwrap();
        assert_eq!(c.decode(&bytes, AvroJson::Plain).unwrap(), plain);
        assert_eq!(c.decode(&bytes, AvroJson::Avro).unwrap(), avro);
        assert_eq!(c.encode_with_style(&avro, AvroJson::Avro).unwrap(), bytes);
        let duplicate = [2, 4, 2, b'k', 2, 2, 2, 2, b'k', 0, 0, 0];
        let err = c.decode(&duplicate, AvroJson::Plain).unwrap_err();
        assert!(err.contains("duplicate Avro map key"), "{err}");
    }

    #[test]
    fn only_a_referenced_record_contains_a_map() {
        let reference = r#"{"type":"record","name":"Amounts","fields":[
            {"name":"m","type":{"type":"map","values":{"type":"bytes","logicalType":"big-decimal"}}}]}"#;
        let c = AvroCodec::parse(
            r#"{"type":"record","name":"R","fields":[{"name":"a","type":"Amounts"}]}"#,
            &[reference],
        )
        .unwrap();
        let duplicate = [4, 2, b'k', 2, 2, 2, b'k', 6, 2, 1, 0, 0];
        for style in [AvroJson::Plain, AvroJson::Avro] {
            let err = c.decode(&duplicate, style).unwrap_err();
            assert!(err.contains("duplicate Avro map key"), "{err}");
        }
    }

    #[test]
    fn big_decimal_map_check_accepts_unrelated_record_fields() {
        let c = AvroCodec::parse(r#"{"type":"record","name":"Mixed","fields":[
            {"name":"amounts","type":{"type":"map","values":{"type":"bytes","logicalType":"big-decimal"}}},
            {"name":"state","type":{"type":"enum","name":"State","symbols":["OPEN"]}},
            {"name":"flag","type":"boolean"},{"name":"label","type":"string"},
            {"name":"i","type":"int"},{"name":"l","type":"long"},
            {"name":"f","type":"float"},{"name":"d","type":"double"},
            {"name":"none","type":"null"}]}"#, &[]).unwrap();
        let value = json!({"amounts":{"n":"1"}, "state":"OPEN", "flag":true, "label":"n", "i":2, "l":3, "f":1.25, "d":2.25, "none":null});
        let wire = c.encode(&value).unwrap();
        assert_eq!(c.decode(&wire, AvroJson::Plain).unwrap(), value);
    }

    #[test]
    fn fixed_uuid_is_sixteen_physical_bytes() {
        let c = AvroCodec::parse(
            r#"{"type":"fixed","name":"U","size":16,"logicalType":"uuid"}"#,
            &[],
        )
        .unwrap();
        let wire = [
            0, 17, 34, 51, 68, 85, 102, 119, 136, 153, 170, 187, 204, 221, 238, 255,
        ];
        let plain = json!("00112233-4455-6677-8899-aabbccddeeff");
        for (style, value) in [
            (AvroJson::Plain, plain),
            (AvroJson::Avro, code_points(&wire)),
        ] {
            assert_eq!(c.decode(&wire, style).unwrap(), value);
            assert_eq!(c.encode_with_style(&value, style).unwrap(), wire);
        }
    }

    #[test]
    fn invalid_logical_bytes_fail_in_both_styles() {
        let uuid = AvroCodec::parse(r#"{"type":"bytes","logicalType":"uuid"}"#, &[]).unwrap();
        let big = AvroCodec::parse(r#"{"type":"bytes","logicalType":"big-decimal"}"#, &[]).unwrap();
        for (codec, wire) in [
            (&uuid, &[1; 15][..]),
            (&big, &[4, 4, 226]),
            (&big, &[6, 4]),
            (&big, &[4, 4, 226, 4, 0xff]),
            (&big, &[4, 4, 226, 4, 0]),
        ] {
            for style in [AvroJson::Plain, AvroJson::Avro] {
                assert!(codec.decode(wire, style).is_err(), "{wire:?}");
            }
            assert!(
                codec
                    .encode_with_style(&code_points(wire), AvroJson::Avro)
                    .is_err()
            );
        }
    }

    #[test]
    fn logical_types_keep_their_physical_encoding() {
        let fixed = r#"{"type":"fixed","name":"D","size":4,"logicalType":"decimal","precision":9,"scale":2}"#;
        let c = AvroCodec::parse(fixed, &[]).unwrap();
        assert_eq!(c.encode(&json!("8253734.92")).unwrap(), b"1234");
        assert_eq!(c.decode(b"1234", AvroJson::Avro).unwrap(), "1234");
        assert!(c.encode_with_style(&json!("123"), AvroJson::Avro).is_err());
        let uuid = AvroCodec::parse(r#"{"type":"string","logicalType":"uuid"}"#, &[]).unwrap();
        let id = "01010101-0101-0101-0101-010101010101";
        let wire = [&[72][..], id.as_bytes()].concat();
        for style in [AvroJson::Plain, AvroJson::Avro] {
            assert_eq!(uuid.decode(&wire, style).unwrap(), id);
            assert_eq!(uuid.encode_with_style(&json!(id), style).unwrap(), wire);
        }
        let nested = AvroCodec::parse(r#"{"type":"record","name":"R","fields":[
            {"name":"d","type":["null",{"type":"fixed","name":"D","size":4,"logicalType":"decimal","precision":9,"scale":2}]},
            {"name":"b","type":{"type":"bytes","logicalType":"big-decimal"}},
            {"name":"u","type":{"type":"bytes","logicalType":"uuid"}}]}"#, &[]).unwrap();
        let wire = [&[2][..], b"1234", &[8, 4, 4, 226, 4, 32], &[1; 16]].concat();
        let physical =
            json!({"d":{"D":"1234"}, "b":code_points(&[4,4,226,4]), "u":code_points(&[1;16])});
        assert_eq!(nested.decode(&wire, AvroJson::Avro).unwrap(), physical);
        assert_eq!(
            nested.encode_with_style(&physical, AvroJson::Avro).unwrap(),
            wire
        );
    }

    #[test]
    fn trailing_bytes_and_garbage_are_errors() {
        let c = AvroCodec::parse(r#""string""#, &[]).unwrap();
        let mut b = c.encode(&json!("hi")).unwrap();
        assert_eq!(c.decode(&b, AvroJson::Plain).unwrap(), json!("hi"));
        b.push(0);
        assert!(c.decode(&b, AvroJson::Plain).is_err());
        assert!(c.decode(&[0x7f], AvroJson::Plain).is_err());
    }

    #[test]
    fn references() {
        let address = r#"{"type":"record","name":"Address","namespace":"shop","fields":[{"name":"city","type":"string"}]}"#;
        let customer = r#"{"type":"record","name":"Customer","namespace":"shop","fields":[
            {"name":"name","type":"string"},{"name":"home","type":"shop.Address"},
            {"name":"work","type":["null","shop.Address"],"default":null}]}"#;
        let c = AvroCodec::parse(customer, &[address]).unwrap();
        let v = json!({"name": "ada", "home": {"city": "Berlin"}, "work": {"city": "Paris"}});
        let bytes = c.encode(&v).unwrap();
        assert_eq!(c.decode(&bytes, AvroJson::Plain).unwrap(), v);
        assert_eq!(
            c.decode(&bytes, AvroJson::Avro).unwrap()["work"],
            json!({"shop.Address": {"city": "Paris"}})
        );
        assert!(
            AvroCodec::parse(customer, &[]).is_err(),
            "unresolved reference"
        );
    }

    #[test]
    fn decimals() {
        for (s, scale, want) in [
            ("0", 0, "0"),
            ("12.50", 2, "12.50"),
            ("-1", 0, "-1"),
            ("-0.01", 2, "-0.01"),
            ("128", 0, "128"),
            ("-128", 0, "-128"),
            ("-129", 0, "-129"),
            (
                "123456789012345678901234567890.123",
                3,
                "123456789012345678901234567890.123",
            ),
        ] {
            let b = decimal_from_str(s, scale).unwrap();
            let (negative, digits) = unscaled_digits(&b);
            assert_eq!(
                format_decimal(negative, digits, scale),
                want,
                "{s} -> {b:?}"
            );
        }
        assert_eq!(decimal_from_str("128", 0).unwrap(), [0, 128]);
        assert_eq!(decimal_from_str("-128", 0).unwrap(), [0x80]);
        assert_eq!(decimal_from_str("-1", 0).unwrap(), [0xff]);
        assert!(decimal_from_str("1e5", 0).is_err());
        assert!(decimal_from_str("abc", 0).is_err());
        assert_eq!(sign_extend(&[0xff], 3), Some(vec![0xff, 0xff, 0xff]));
        assert_eq!(sign_extend(&[0, 0, 5], 1), Some(vec![5]));
        assert_eq!(sign_extend(&[1, 0], 1), None);
    }

    #[test]
    fn fixed_decimal_and_duration() {
        let s = r#"{"type":"record","name":"R","fields":[
          {"name":"d","type":{"type":"fixed","name":"D","size":4,"logicalType":"decimal","precision":8,"scale":1}},
          {"name":"t","type":{"type":"fixed","name":"T","size":12,"logicalType":"duration"}},
          {"name":"m","type":{"type":"int","logicalType":"time-millis"}}]}"#;
        let c = AvroCodec::parse(s, &[]).unwrap();
        let v =
            json!({"d": "-12.5", "t": {"months": 1, "days": 2, "millis": 3}, "m": "01:00:00.000"});
        let bytes = c.encode(&v).unwrap();
        assert_eq!(c.decode(&bytes, AvroJson::Plain).unwrap(), v);
    }
}
