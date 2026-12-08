//! A minimal raw Kafka connection: length-prefixed requests and responses
//! encoded with the `kafka-protocol` codecs. Used for the steps that must run
//! before (or without) a full client: ApiVersions, SASL, Metadata.

use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{ApiKey, RequestHeader, ResponseHeader};
use kafka_protocol::protocol::{Decodable, Encodable, Request, StrBytes};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Largest response we accept. Brokers never send more for the requests
/// doctor makes; anything bigger means the port does not speak Kafka.
const MAX_RESPONSE: usize = 64 * 1024 * 1024;

pub(crate) trait Io: AsyncRead + AsyncWrite + Unpin + Send + Sync {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + Sync> Io for T {}

#[derive(Debug, thiserror::Error)]
pub(crate) enum WireError {
    #[error("the broker closed the connection")]
    Closed,
    /// The peer answered with a TLS record: it expects a TLS handshake.
    #[error("the broker answered with TLS")]
    TlsResponse,
    #[error("no response within {}s", .0.as_secs())]
    Timeout(Duration),
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("invalid response: {0}")]
    Protocol(String),
}

impl WireError {
    fn protocol(e: impl std::fmt::Display) -> Self {
        Self::Protocol(e.to_string())
    }
}

pub(crate) struct Conn {
    io: Box<dyn Io>,
    correlation_id: i32,
    client_id: StrBytes,
    timeout: Duration,
}

impl Conn {
    pub(crate) fn new(io: Box<dyn Io>, client_id: &str, timeout: Duration) -> Self {
        Self {
            io,
            correlation_id: 0,
            client_id: StrBytes::from_string(client_id.to_string()),
            timeout,
        }
    }

    /// Sends `req` at `version` and waits for its response.
    pub(crate) async fn call<R: Request>(
        &mut self,
        req: &R,
        version: i16,
    ) -> Result<R::Response, WireError> {
        let timeout = self.timeout;
        tokio::time::timeout(timeout, self.exchange(req, version))
            .await
            .map_err(|_| WireError::Timeout(timeout))?
    }

    async fn exchange<R: Request>(
        &mut self,
        req: &R,
        version: i16,
    ) -> Result<R::Response, WireError> {
        let key = ApiKey::try_from(R::KEY)
            .map_err(|()| WireError::Protocol(format!("unknown API key {}", R::KEY)))?;
        self.correlation_id = self.correlation_id.wrapping_add(1);
        let header = RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(self.correlation_id)
            .with_client_id(Some(self.client_id.clone()));

        let mut body = BytesMut::new();
        header
            .encode(&mut body, key.request_header_version(version))
            .map_err(WireError::protocol)?;
        req.encode(&mut body, version)
            .map_err(WireError::protocol)?;
        let mut frame = BytesMut::with_capacity(body.len() + 4);
        frame.put_i32(i32::try_from(body.len()).map_err(WireError::protocol)?);
        frame.extend_from_slice(&body);
        self.io.write_all(&frame).await?;
        self.io.flush().await?;

        let mut len = [0u8; 4];
        read_exact(&mut self.io, &mut len).await?;
        if looks_like_tls(&len) {
            return Err(WireError::TlsResponse);
        }
        let size = u32::from_be_bytes(len) as usize;
        if size > MAX_RESPONSE {
            return Err(WireError::Protocol(format!(
                "response of {size} bytes; the port does not seem to speak Kafka"
            )));
        }
        let mut buf = vec![0u8; size];
        read_exact(&mut self.io, &mut buf).await?;
        let mut buf = Bytes::from(buf);
        let rh = ResponseHeader::decode(&mut buf, key.response_header_version(version))
            .map_err(WireError::protocol)?;
        if rh.correlation_id != self.correlation_id {
            return Err(WireError::Protocol(format!(
                "correlation id {} does not match request {}",
                rh.correlation_id, self.correlation_id
            )));
        }
        let resp = R::Response::decode(&mut buf, version).map_err(WireError::protocol)?;
        if buf.has_remaining() {
            // Trailing bytes are tolerated (newer tagged fields), not fatal.
        }
        Ok(resp)
    }
}

async fn read_exact(io: &mut Box<dyn Io>, buf: &mut [u8]) -> Result<(), WireError> {
    match io.read_exact(buf).await {
        Ok(_) => Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
            ) =>
        {
            Err(WireError::Closed)
        }
        Err(e) => Err(WireError::Io(e)),
    }
}

/// TLS records start with a content type (21 alert, 22 handshake) followed by
/// protocol version 3.x. A Kafka length prefix of that size (≥ 352 MB) is
/// impossible, so this is unambiguous.
pub(crate) fn looks_like_tls(prefix: &[u8; 4]) -> bool {
    matches!(prefix[0], 0x15 | 0x16) && prefix[1] == 0x03 && prefix[2] <= 0x04
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_alert_is_detected() {
        assert!(looks_like_tls(&[0x15, 0x03, 0x03, 0x00]));
        assert!(looks_like_tls(&[0x16, 0x03, 0x01, 0x00]));
        assert!(!looks_like_tls(&[0x00, 0x00, 0x01, 0x2c]));
    }
}
