//! Registry client and GUID-header encoder for loopback fixtures.
use std::sync::Arc;

use kaf_codec::{Encoder, EncoderOptions, IdPlacement, RegistryClient, RegistryConfig};
use kaf_testkit::registry::Mock;

pub fn client(server: &Mock) -> Arc<RegistryClient> {
    Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap())
}

pub fn encoder(reg: &Arc<RegistryClient>) -> Encoder {
    Encoder::new(
        reg.clone(),
        EncoderOptions {
            placement: IdPlacement::Header,
            ..Default::default()
        },
    )
}
