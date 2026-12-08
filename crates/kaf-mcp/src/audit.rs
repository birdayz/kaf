//! `--audit-log FILE`: one JSON line per mutating tool call (RFC 0004).

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::Mutex;

use rmcp::model::JsonObject;
use serde::Serialize;
use serde_json::Value;

use crate::error::ToolError;
use crate::tools::{Reply, ToolDef};
use crate::util;

pub(crate) struct AuditLog {
    file: Mutex<File>,
}

#[derive(Serialize)]
struct Entry<'a> {
    time: String,
    tool: &'a str,
    cluster: &'a str,
    dry_run: Option<bool>,
    arguments: Value,
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a ToolError>,
}

impl AuditLog {
    pub fn open(path: &Path) -> io::Result<Self> {
        let mut o = OpenOptions::new();
        o.create(true).append(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
        Ok(Self {
            file: Mutex::new(o.open(path)?),
        })
    }

    pub fn record(
        &self,
        def: &ToolDef,
        cluster: &str,
        args: JsonObject,
        result: &Result<Reply, ToolError>,
    ) -> io::Result<()> {
        let dry_run = match args.get("dry_run") {
            Some(v) => v.as_bool(),
            // The tool's default: true for resets and deletions.
            None => (def.input)()
                .get("properties")
                .and_then(|p| p.get("dry_run"))
                .and_then(|d| d.get("default"))
                .and_then(Value::as_bool),
        };
        let entry = Entry {
            time: util::now_rfc3339(),
            tool: def.name,
            cluster,
            dry_run,
            arguments: redact(args),
            ok: result.is_ok(),
            summary: result.as_ref().ok().map(|r| r.text.as_str()),
            error: result.as_ref().err(),
        };
        let mut line = serde_json::to_vec(&entry).map_err(io::Error::other)?;
        line.push(b'\n');
        let mut f = self
            .file
            .lock()
            .map_err(|_| io::Error::other("audit log lock poisoned"))?;
        f.write_all(&line)?;
        f.flush()
    }
}

/// Record payloads are user data, not needed to audit what happened: keep
/// their size only.
fn redact(mut args: JsonObject) -> Value {
    if let Some(Value::Array(records)) = args.get_mut("records") {
        for r in records {
            for field in ["value", "key"] {
                if let Some(v) = r.get_mut(field)
                    && let Some(s) = v.as_str()
                {
                    *v = Value::from(format!("<{} bytes>", s.len()));
                }
            }
        }
    }
    Value::Object(args)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::find;

    #[test]
    fn writes_one_line_per_call_without_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let log = AuditLog::open(&path).unwrap();
        let args: JsonObject = serde_json::from_str(
            r#"{"topic": "t", "records": [{"key": "secret-key", "value": "secret-value"}]}"#,
        )
        .unwrap();
        let err = Err(ToolError::invalid("nope"));
        log.record(find("produce").unwrap(), "dev", args, &err)
            .unwrap();
        let args: JsonObject = serde_json::from_str(r#"{"topic": "t"}"#).unwrap();
        log.record(find("delete_topic").unwrap(), "dev", args, &err)
            .unwrap();

        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert!(!text.contains("secret"), "{text}");
        assert_eq!(lines[0]["tool"], "produce");
        assert_eq!(lines[0]["dry_run"], false);
        assert_eq!(lines[0]["arguments"]["records"][0]["value"], "<12 bytes>");
        assert_eq!(lines[1]["dry_run"], true, "default of deletions");
        assert_eq!(lines[1]["ok"], false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }
}
