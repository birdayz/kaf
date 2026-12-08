//! `k8s-secret:ns/name#key` references (RFC 0007): read at connect time,
//! never copied into the config.

use k8s_openapi::api::core::v1::Secret;
use kube::Api;

use crate::{Error, KubeContext, Result, SecretKeyRef};

/// Reads one key of a Secret.
pub async fn read(ctx: &KubeContext, r: &SecretKeyRef) -> Result<Vec<u8>> {
    let api: Api<Secret> = Api::namespaced(ctx.client().clone(), &r.namespace);
    let secret = api
        .get_opt(&r.name)
        .await
        .map_err(|e| Error::api(format!("read secret {}/{}", r.namespace, r.name), e))?
        .ok_or_else(|| {
            Error::NotFound(format!(
                "secret {}/{} not found ({})",
                r.namespace,
                r.name,
                ctx.describe()
            ))
        })?;
    if let Some(v) = secret.data.as_ref().and_then(|d| d.get(&r.key)) {
        return Ok(v.0.clone());
    }
    if let Some(v) = secret.string_data.as_ref().and_then(|d| d.get(&r.key)) {
        return Ok(v.clone().into_bytes());
    }
    let mut keys: Vec<&str> = secret
        .data
        .iter()
        .flat_map(|d| d.keys())
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    Err(Error::NotFound(format!(
        "secret {}/{} has no key {:?} (keys: {})",
        r.namespace,
        r.name,
        r.key,
        if keys.is_empty() {
            "none".into()
        } else {
            keys.join(", ")
        }
    )))
}

/// Reads one key of a Secret as UTF-8 text (passwords), trimming a trailing newline.
pub async fn read_string(ctx: &KubeContext, r: &SecretKeyRef) -> Result<String> {
    let bytes = read(ctx, r).await?;
    let s =
        String::from_utf8(bytes).map_err(|_| Error::Invalid(format!("{r} is not UTF-8 text")))?;
    Ok(s.trim_end_matches(['\n', '\r']).to_string())
}

/// [`read`] for synchronous callers (config resolution), on a private
/// runtime in a helper thread so it works inside and outside of tokio.
pub fn read_blocking(context: Option<&str>, r: &SecretKeyRef) -> Result<Vec<u8>> {
    let context = context.map(str::to_string);
    let r = r.clone();
    std::thread::scope(|s| {
        s.spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| Error::Invalid(format!("cannot start runtime: {e}")))?;
            rt.block_on(async {
                let ctx = KubeContext::connect(context.as_deref(), None).await?;
                read(&ctx, &r).await
            })
        })
        .join()
        .unwrap_or_else(|_| Err(Error::Invalid("secret reader thread panicked".into())))
    })
}
