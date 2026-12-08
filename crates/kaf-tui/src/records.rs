//! Records in the message browser: from `kaf-core` records (bytes plus the
//! decoded key and value) to what the views display.

use kaf_core::record::decode::{Decoded, SchemaInfo};
use kaf_core::record::format::DecodedRecord;

use crate::model::{RecordRow, SchemaChip};

/// Text for a key, value or header: UTF-8 as is, binary as a hex preview
/// instead of mangled characters (RFC 0009: bytes are never mangled).
pub fn text(b: Option<&[u8]>) -> Option<String> {
    let b = b?;
    Some(match std::str::from_utf8(b) {
        Ok(s) => s.to_string(),
        Err(_) => {
            let head = &b[..b.len().min(24)];
            let hex: Vec<String> = head.iter().map(|x| format!("{x:02x}")).collect();
            format!(
                "⟨binary, {} B⟩ {}{}",
                b.len(),
                hex.join(" "),
                if b.len() > head.len() { " …" } else { "" }
            )
        }
    })
}

fn chip(d: Option<&Decoded>) -> Option<SchemaChip> {
    let s: &SchemaInfo = d?.schema.as_ref()?;
    Some(SchemaChip {
        format: s.format.clone(),
        id: s.id,
        subject: s.subject.clone(),
        version: s.version,
    })
}

/// A schema-decoded value is shown as its JSON; everything else as text.
fn shown(bytes: Option<&[u8]>, decoded: Option<&Decoded>) -> Option<String> {
    match decoded {
        Some(d) if d.schema.is_some() => Some(d.json.get().to_string()),
        _ => text(bytes),
    }
}

/// The display form of a record.
pub fn row(d: &DecodedRecord) -> RecordRow {
    let r = &d.record;
    RecordRow {
        partition: r.partition,
        offset: r.offset,
        timestamp_ms: r.timestamp,
        key: shown(r.key.as_deref(), d.key.as_ref()),
        value: shown(r.value.as_deref(), d.value.as_ref()),
        headers: r
            .headers
            .iter()
            .map(|h| (h.key.clone(), text(h.value.as_deref())))
            .collect(),
        key_schema: chip(d.key.as_ref()),
        value_schema: chip(d.value.as_ref()),
    }
}

#[cfg(test)]
mod tests {
    use kaf_core::record::decode::{JsonDecoder, ValueDecoder};
    use kaf_core::record::{Bytes, Header, Record};

    use super::*;

    fn record(key: Option<&[u8]>, value: Option<&[u8]>) -> DecodedRecord {
        let record = Record {
            topic: "t".into(),
            partition: 2,
            offset: 7,
            timestamp: 1000,
            timestamp_type: Default::default(),
            headers: vec![
                Header::new("h", Some(Bytes::from_static(b"v"))),
                Header::new("n", None),
            ],
            key: key.map(Bytes::copy_from_slice),
            value: value.map(Bytes::copy_from_slice),
        };
        let json = |b: Option<&[u8]>| b.and_then(|b| JsonDecoder.decode("t", &[], b, false));
        DecodedRecord {
            key: json(key),
            value: json(value),
            record,
        }
    }

    #[test]
    fn binary_is_previewed_not_mangled() {
        assert_eq!(text(Some(b"hi")).as_deref(), Some("hi"));
        assert_eq!(
            text(Some(&[0xff, 0x00])).as_deref(),
            Some("⟨binary, 2 B⟩ ff 00")
        );
        assert_eq!(text(None), None);
    }

    #[test]
    fn nulls_stay_null_and_headers_keep_null_values() {
        let r = row(&record(None, None));
        assert_eq!((r.key, r.value), (None, None));
        assert_eq!(
            r.headers,
            vec![("h".into(), Some("v".into())), ("n".into(), None)]
        );
        let r = row(&record(Some(b""), Some(br#"{"a":1}"#)));
        assert_eq!(r.key.as_deref(), Some(""), "empty is not null");
        assert_eq!(r.value.as_deref(), Some(r#"{"a":1}"#));
        assert!(r.value_schema.is_none(), "plain JSON has no schema chip");
    }
}
