//! Schema Registry client and record codecs for kaf (RFC 0005).
//!
//! - [`registry::RegistryClient`]: the Schema Registry REST API.
//! - [`Decoder`]: per-record decoding for consume (`auto` wire-format detection).
//! - [`Encoder`]: schema resolution and encoding for produce.
//! - [`wire`]: header/prefix/message-index parsing and writing.

pub mod avro;
mod compiled;
mod contract;
mod decoder;
mod encoder;
mod error;
pub mod json_schema;
pub mod msgpack;
pub mod protobuf;
pub mod registry;
pub mod subject;
mod time;
pub mod wire;

pub use avro::AvroJson;
pub use compiled::Compiled;
pub use contract::{Contract, ENCRYPTED};
pub use decoder::{DecodeAs, Decoded, Decoder, DecoderOptions, SchemaRef, SchemaSource};
pub use encoder::{
    EncodeSchema, Encoded, Encoder, EncoderOptions, IdPlacement, SchemaSelector, SubjectStrategy,
};
pub use error::CodecError;
pub use prost_reflect;
pub use protobuf::LocalProtos;
pub use registry::{
    BearerSource, OAuthConfig, RegistryAuth, RegistryClient, RegistryConfig, RegistryError,
    RegistryProxy, RegistryTls, RetryNotice, SchemaType,
};
pub use subject::{Subject, SubjectVersion, Version};
