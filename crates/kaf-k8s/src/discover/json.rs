//! Small helpers to read dynamic (CRD) objects.

use serde_json::Value;

pub(crate) fn get<'a>(v: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter().try_fold(v, |v, k| v.get(*k))
}

pub(crate) fn str_at<'a>(v: &'a Value, path: &[&str]) -> Option<&'a str> {
    get(v, path)?.as_str().filter(|s| !s.is_empty())
}

pub(crate) fn bool_at(v: &Value, path: &[&str]) -> Option<bool> {
    get(v, path)?.as_bool()
}

pub(crate) fn u64_at(v: &Value, path: &[&str]) -> Option<u64> {
    let v = get(v, path)?;
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}

pub(crate) fn array_at<'a>(v: &'a Value, path: &[&str]) -> &'a [Value] {
    get(v, path)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

pub(crate) fn name(v: &Value) -> &str {
    str_at(v, &["metadata", "name"]).unwrap_or_default()
}

pub(crate) fn namespace(v: &Value) -> &str {
    str_at(v, &["metadata", "namespace"]).unwrap_or("default")
}

pub(crate) fn label<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    str_at(v, &["metadata", "labels", key])
}

/// `status.conditions[type=Ready].status == "True"`, if reported.
pub(crate) fn ready_condition(v: &Value) -> Option<bool> {
    array_at(v, &["status", "conditions"])
        .iter()
        .find(|c| str_at(c, &["type"]) == Some("Ready"))
        .map(|c| str_at(c, &["status"]) == Some("True"))
}
