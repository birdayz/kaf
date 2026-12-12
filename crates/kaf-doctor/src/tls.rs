//! The TLS step: handshake with rustls, then report the certificate chain and
//! whether it verifies. Verification runs in a capturing verifier so doctor
//! can show the chain *and* the reason it would be rejected.

use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kaf_core::client::TlsSpec;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    AlertDescription, CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore,
};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use x509_parser::prelude::{FromDer, GeneralName, X509Certificate};

use crate::hints::TlsFailure;
use crate::report::{CertInfo, TlsInfo};

/// Certificates expiring sooner than this are a warning.
pub(crate) const EXPIRY_WARN_DAYS: i64 = 14;

/// How a CA held in memory (from a `k8s-secret:` reference) is named in reports.
const IN_MEMORY_CA: &str = "(from a Kubernetes secret)";

/// Trust roots and client identity, loaded once per run.
pub(crate) struct TlsSetup {
    provider: Arc<CryptoProvider>,
    roots: Arc<RootCertStore>,
    client: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
    pub(crate) ca_file: Option<String>,
    pub(crate) insecure: bool,
    /// Number of trust anchors, for the config step.
    pub(crate) root_count: usize,
}

impl TlsSetup {
    pub(crate) fn load(spec: &TlsSpec) -> Result<Self, String> {
        let mut roots = RootCertStore::empty();
        let ca_label = match (&spec.ca_pem, &spec.ca_file) {
            (Some(_), _) => Some(IN_MEMORY_CA.to_string()),
            (None, f) => f.clone(),
        };
        match (&spec.ca_pem, &spec.ca_file) {
            (Some(pem), _) => {
                let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(pem)
                    .collect::<Result<_, _>>()
                    .map_err(|e| format!("the TLS CA certificate is not valid PEM: {e}"))?;
                if certs.is_empty() {
                    return Err("the TLS CA certificate contains no certificates".into());
                }
                for c in certs {
                    roots
                        .add(c)
                        .map_err(|e| format!("invalid CA certificate: {e}"))?;
                }
            }
            (None, Some(path)) => {
                let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(path)
                    .map_err(|e| format!("cannot read TLS.cafile {path}: {e}"))?
                    .collect::<Result<_, _>>()
                    .map_err(|e| format!("TLS.cafile {path} is not valid PEM: {e}"))?;
                if certs.is_empty() {
                    return Err(format!("TLS.cafile {path} contains no certificates"));
                }
                for c in certs {
                    roots
                        .add(c)
                        .map_err(|e| format!("TLS.cafile {path}: invalid CA certificate: {e}"))?;
                }
            }
            (None, None) => {
                // Errors for individual unreadable system certs are not fatal.
                let native = rustls_native_certs::load_native_certs();
                roots.add_parsable_certificates(native.certs);
            }
        }
        let client = match (
            &spec.client_identity,
            &spec.client_cert_file,
            &spec.client_key_file,
        ) {
            (Some(id), _, _) => {
                let chain: Vec<CertificateDer<'static>> =
                    CertificateDer::pem_slice_iter(&id.cert_chain)
                        .collect::<Result<_, _>>()
                        .map_err(|e| format!("the TLS client certificate is not valid PEM: {e}"))?;
                if chain.is_empty() {
                    return Err("the TLS client certificate contains no certificates".into());
                }
                let key = PrivateKeyDer::from_pem_slice(id.key_pem())
                    .map_err(|e| format!("cannot read the TLS client private key: {e}"))?;
                Some((chain, key))
            }
            (None, Some(cert), Some(key)) => {
                let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert)
                    .map_err(|e| format!("cannot read TLS.clientfile {cert}: {e}"))?
                    .collect::<Result<_, _>>()
                    .map_err(|e| format!("TLS.clientfile {cert} is not valid PEM: {e}"))?;
                if chain.is_empty() {
                    return Err(format!("TLS.clientfile {cert} contains no certificates"));
                }
                let key = PrivateKeyDer::from_pem_file(key).map_err(|e| {
                    format!("cannot read a private key from TLS.clientkeyfile {key}: {e}")
                })?;
                Some((chain, key))
            }
            (None, None, None) => None,
            _ => {
                return Err(
                    "TLS client authentication needs both TLS.clientfile and TLS.clientkeyfile"
                        .into(),
                );
            }
        };
        let root_count = roots.len();
        Ok(Self {
            provider: crypto_provider(),
            roots: Arc::new(roots),
            client,
            ca_file: ca_label,
            insecure: spec.insecure,
            root_count,
        })
    }

    /// No trust anchors and no client identity: for probing whether a port
    /// speaks TLS at all (the capturing verifier never rejects).
    pub(crate) fn load_permissive() -> Result<Self, String> {
        Ok(Self {
            provider: crypto_provider(),
            roots: Arc::new(RootCertStore::empty()),
            client: None,
            ca_file: None,
            insecure: true,
            root_count: 0,
        })
    }

    /// Trust roots the way the Schema Registry client builds them (kaf-codec
    /// registry): the OS trust store always, plus every configured CA (both
    /// `ca_pem` and `ca_file`). Doctor must accept what the real client accepts.
    pub(crate) fn load_registry(spec: &TlsSpec) -> Result<Self, String> {
        let mut setup = Self::load(spec)?;
        let mut roots = (*setup.roots).clone();
        // `load` ignores the file when a PEM is set; the client uses both.
        if spec.ca_pem.is_some()
            && let Some(path) = &spec.ca_file
        {
            let only_file = TlsSpec {
                ca_file: Some(path.clone()),
                ..Default::default()
            };
            roots
                .roots
                .extend(Self::load(&only_file)?.roots.roots.iter().cloned());
        }
        if spec.ca_pem.is_some() || spec.ca_file.is_some() {
            let native = rustls_native_certs::load_native_certs();
            roots.add_parsable_certificates(native.certs);
        }
        setup.root_count = roots.len();
        setup.roots = Arc::new(roots);
        Ok(setup)
    }

    pub(crate) fn has_client_cert(&self) -> bool {
        self.client.is_some()
    }

    fn config(&self) -> Result<(ClientConfig, Arc<Capture>), String> {
        let inner =
            WebPkiServerVerifier::builder_with_provider(self.roots.clone(), self.provider.clone())
                .build()
                .ok();
        let capture = Arc::new(Capture {
            inner,
            provider: self.provider.clone(),
            result: Mutex::new(None),
        });
        let builder = ClientConfig::builder_with_provider(self.provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .dangerous()
            .with_custom_certificate_verifier(capture.clone());
        let config = match &self.client {
            Some((chain, key)) => builder
                .with_client_auth_cert(chain.clone(), key.clone_key())
                .map_err(|e| format!("invalid TLS client certificate or key: {e}"))?,
            None => builder.with_no_client_auth(),
        };
        Ok((config, capture))
    }

    /// Runs the handshake. On success returns the stream, what we learned,
    /// and the verification failure (if the chain would be rejected).
    pub(crate) async fn handshake(
        &self,
        tcp: TcpStream,
        host: &str,
        timeout: Duration,
    ) -> Result<Handshake, TlsFailure> {
        let (config, capture) = self.config().map_err(TlsFailure::Other)?;
        let server_name = ServerName::try_from(host.to_string())
            .map_err(|e| TlsFailure::Other(format!("invalid TLS server name {host:?}: {e}")))?;
        let connector = TlsConnector::from(Arc::new(config));
        let stream = tokio::time::timeout(timeout, connector.connect(server_name, tcp))
            .await
            .map_err(|_| {
                TlsFailure::Other(format!("no TLS handshake within {}s", timeout.as_secs()))
            })?
            .map_err(|e| classify_io(&e, self.has_client_cert()))?;

        let (_, conn) = stream.get_ref();
        let chain: Vec<CertInfo> = conn
            .peer_certificates()
            .unwrap_or_default()
            .iter()
            .filter_map(|c| cert_info(c))
            .collect();
        let sans = chain
            .first()
            .map(|c| c.subject_alt_names.clone())
            .unwrap_or_default();
        let verify_error = capture.result.lock().ok().and_then(|mut r| r.take());
        let failure = verify_error
            .as_ref()
            .map(|e| verification_failure(e, host, &chain, self.ca_file.as_deref()));
        let info = TlsInfo {
            server_name: host.to_string(),
            version: conn.protocol_version().map(|v| match v {
                rustls::ProtocolVersion::TLSv1_3 => "TLS 1.3".to_string(),
                rustls::ProtocolVersion::TLSv1_2 => "TLS 1.2".to_string(),
                other => format!("{other:?}"),
            }),
            cipher_suite: conn
                .negotiated_cipher_suite()
                .map(|s| format!("{:?}", s.suite())),
            verified: verify_error.is_none(),
            verify_error: verify_error.map(|e| e.to_string()),
            name_matches: name_matches(host, &sans),
            client_certificate: self.has_client_cert(),
            chain,
        };
        Ok(Handshake {
            stream,
            info,
            failure,
        })
    }
}

/// ring, like krafka (kaf-client): no C toolchain beyond ring's own needs.
#[allow(
    deprecated,
    reason = "ring is the provider the workspace builds; post-quantum key exchange needs aws-lc-rs"
)]
fn crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

pub(crate) struct Handshake {
    pub(crate) stream: TlsStream<TcpStream>,
    pub(crate) info: TlsInfo,
    /// Why verification failed, if it did.
    pub(crate) failure: Option<TlsFailure>,
}

/// Records the real verifier's verdict but lets the handshake continue, so
/// doctor can show the certificate chain that was rejected.
#[derive(Debug)]
struct Capture {
    inner: Option<Arc<WebPkiServerVerifier>>,
    provider: Arc<CryptoProvider>,
    result: Mutex<Option<rustls::Error>>,
}

impl ServerCertVerifier for Capture {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let verdict = match &self.inner {
            Some(v) => v
                .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
                .err(),
            // No trust anchors at all: nothing can verify.
            None => Some(rustls::Error::InvalidCertificate(
                CertificateError::UnknownIssuer,
            )),
        };
        if let Ok(mut r) = self.result.lock() {
            *r = verdict;
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Maps an I/O error from a TLS connection (handshake or later reads, where
/// TLS 1.3 servers report client certificate problems) to a failure.
pub(crate) fn classify_io(e: &std::io::Error, client_cert: bool) -> TlsFailure {
    use std::io::ErrorKind;
    if let Some(re) = e.get_ref().and_then(|i| i.downcast_ref::<rustls::Error>()) {
        return match re {
            rustls::Error::AlertReceived(AlertDescription::CertificateRequired) => {
                TlsFailure::ClientCertRequired
            }
            rustls::Error::AlertReceived(
                AlertDescription::BadCertificate
                | AlertDescription::UnknownCA
                | AlertDescription::CertificateUnknown
                | AlertDescription::CertificateExpired
                | AlertDescription::CertificateRevoked
                | AlertDescription::UnsupportedCertificate,
            ) => {
                if client_cert {
                    TlsFailure::ClientCertRejected
                } else {
                    TlsFailure::ClientCertRequired
                }
            }
            rustls::Error::AlertReceived(
                AlertDescription::ProtocolVersion | AlertDescription::InsufficientSecurity,
            )
            | rustls::Error::PeerIncompatible(_) => TlsFailure::NoCommonVersion,
            rustls::Error::InvalidMessage(_) | rustls::Error::InappropriateMessage { .. } => {
                TlsFailure::Closed
            }
            other => TlsFailure::Other(other.to_string()),
        };
    }
    match e.kind() {
        ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset | ErrorKind::BrokenPipe => {
            TlsFailure::Closed
        }
        _ => TlsFailure::Other(e.to_string()),
    }
}

fn verification_failure(
    e: &rustls::Error,
    host: &str,
    chain: &[CertInfo],
    ca_file: Option<&str>,
) -> TlsFailure {
    let leaf = chain.first();
    match e {
        rustls::Error::InvalidCertificate(c) => match c {
            CertificateError::UnknownIssuer => TlsFailure::UnknownIssuer {
                ca_file: ca_file.map(str::to_string),
                self_signed: leaf.is_some_and(|l| l.self_signed),
            },
            CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. } => {
                TlsFailure::NameMismatch {
                    server_name: host.to_string(),
                    names: leaf
                        .map(|l| l.subject_alt_names.clone())
                        .unwrap_or_default(),
                }
            }
            CertificateError::Expired | CertificateError::ExpiredContext { .. } => {
                TlsFailure::Expired {
                    not_after: leaf.map(|l| l.not_after.clone()).unwrap_or_default(),
                }
            }
            CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. } => {
                TlsFailure::NotYetValid {
                    not_before: leaf.map(|l| l.not_before.clone()).unwrap_or_default(),
                }
            }
            other => TlsFailure::Other(format!("{other:?}")),
        },
        other => TlsFailure::Other(other.to_string()),
    }
}

fn cert_info(der: &CertificateDer<'_>) -> Option<CertInfo> {
    let (_, cert) = X509Certificate::from_der(der.as_ref()).ok()?;
    let mut sans = Vec::new();
    if let Ok(Some(ext)) = cert.subject_alternative_name() {
        for name in &ext.value.general_names {
            match name {
                GeneralName::DNSName(d) => sans.push((*d).to_string()),
                GeneralName::IPAddress(b) => {
                    let ip = match b.len() {
                        4 => <[u8; 4]>::try_from(*b).ok().map(IpAddr::from),
                        16 => <[u8; 16]>::try_from(*b).ok().map(IpAddr::from),
                        _ => None,
                    };
                    if let Some(ip) = ip {
                        sans.push(ip.to_string());
                    }
                }
                _ => {}
            }
        }
    }
    let not_before = cert.validity().not_before.timestamp();
    let not_after = cert.validity().not_after.timestamp();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64);
    let subject = cert.subject().to_string();
    let issuer = cert.issuer().to_string();
    Some(CertInfo {
        self_signed: subject == issuer,
        subject,
        issuer,
        subject_alt_names: sans,
        not_before: rfc3339(not_before),
        not_after: rfc3339(not_after),
        days_left: (not_after - now).div_euclid(86_400),
    })
}

/// Whether `host` matches one of the certificate's SANs (RFC 6125: wildcards
/// cover exactly one left-most label).
pub(crate) fn name_matches(host: &str, sans: &[String]) -> bool {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return sans
            .iter()
            .any(|s| s.parse::<IpAddr>().is_ok_and(|s| s == ip));
    }
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    sans.iter().any(|san| {
        let san = san.trim_end_matches('.').to_ascii_lowercase();
        match san.strip_prefix("*.") {
            Some(suffix) => host
                .split_once('.')
                .is_some_and(|(label, rest)| !label.is_empty() && rest == suffix),
            None => san == host,
        }
    })
}

/// Unix seconds as RFC 3339 UTC (`2026-12-08T09:15:03Z`).
pub(crate) fn rfc3339(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Howard Hinnant's `civil_from_days`.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ca_path() -> String {
        format!("{}/tests/testdata/ca.pem", env!("CARGO_MANIFEST_DIR"))
    }

    /// Audit F23: with a private CA configured, the registry check must still
    /// trust the OS roots like the real registry client does.
    #[test]
    fn registry_roots_add_the_configured_ca_to_the_native_roots() {
        let native = TlsSetup::load(&TlsSpec::default()).unwrap().root_count;
        let spec = TlsSpec {
            ca_file: Some(ca_path()),
            ..Default::default()
        };
        assert_eq!(
            TlsSetup::load(&spec).unwrap().root_count,
            1,
            "broker setup: only the CA"
        );
        assert_eq!(
            TlsSetup::load_registry(&spec).unwrap().root_count,
            native + 1
        );

        let pem = std::fs::read(ca_path()).unwrap();
        let both = TlsSpec {
            ca_pem: Some(pem),
            ca_file: Some(ca_path()),
            ..Default::default()
        };
        assert_eq!(
            TlsSetup::load_registry(&both).unwrap().root_count,
            native + 2,
            "PEM and file are both trusted"
        );
        // Nothing configured: just the native roots, once.
        assert_eq!(
            TlsSetup::load_registry(&TlsSpec::default())
                .unwrap()
                .root_count,
            native
        );
    }

    #[test]
    fn san_matching() {
        let sans = vec![
            "*.example.com".to_string(),
            "kafka".into(),
            "10.0.0.1".into(),
        ];
        assert!(name_matches("b1.example.com", &sans));
        assert!(name_matches("B1.Example.com.", &sans));
        assert!(!name_matches("a.b1.example.com", &sans));
        assert!(!name_matches("example.com", &sans));
        assert!(name_matches("kafka", &sans));
        assert!(name_matches("10.0.0.1", &sans));
        assert!(!name_matches("10.0.0.2", &sans));
    }

    #[test]
    fn dates() {
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339(1_798_761_600), "2027-01-01T00:00:00Z");
        assert_eq!(rfc3339(951_782_400 + 3_661), "2000-02-29T01:01:01Z");
        assert_eq!(rfc3339(-86_400), "1969-12-31T00:00:00Z");
    }

    #[test]
    fn rustls_alerts_map_to_client_cert_hints() {
        let alert = |a| std::io::Error::other(rustls::Error::AlertReceived(a));
        assert_eq!(
            classify_io(&alert(AlertDescription::CertificateRequired), false),
            TlsFailure::ClientCertRequired
        );
        assert_eq!(
            classify_io(&alert(AlertDescription::BadCertificate), true),
            TlsFailure::ClientCertRejected
        );
        assert_eq!(
            classify_io(&std::io::ErrorKind::UnexpectedEof.into(), false),
            TlsFailure::Closed
        );
    }
}
