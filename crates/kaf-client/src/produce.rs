//! Writing records (RFC 0006 "Produce pipeline", audit P1, P8, P10).

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use krafka::producer::{Acks as KAcks, Producer as KProducer, Record};
use serde::Serialize;

use crate::records::Header;
use crate::{Client, Error, Result};

/// Acknowledgements the producer waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Acks {
    /// Fire and forget (`acks=0`); disables idempotence.
    None,
    /// The partition leader (`acks=1`); disables idempotence.
    Leader,
    /// All in-sync replicas (`acks=all`), the default.
    #[default]
    All,
}

/// Batch compression codec.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Compression {
    #[default]
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

/// Chooses a partition when a record has none. `key` is `None` for keyless
/// records; the answer must be in `0..partitions`.
pub trait RecordPartitioner: Send + Sync {
    fn partition(&self, key: Option<&[u8]>, partitions: i32) -> i32;
}

/// Producer settings. Defaults: idempotent, `acks=all`, no compression, the
/// engine's Java-compatible partitioner (murmur2 for keys, KIP-794 sticky for
/// keyless records).
#[derive(Clone, Default)]
pub struct ProducerOptions {
    pub acks: Acks,
    pub compression: Compression,
    /// Overrides the built-in partitioner.
    pub partitioner: Option<Arc<dyn RecordPartitioner>>,
    /// How long to wait for more records before sending a batch.
    pub linger: Option<Duration>,
}

impl fmt::Debug for ProducerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProducerOptions")
            .field("acks", &self.acks)
            .field("compression", &self.compression)
            .field("custom_partitioner", &self.partitioner.is_some())
            .field("linger", &self.linger)
            .finish()
    }
}

/// A record to write. `None` key/value are Kafka nulls (a null value is a
/// tombstone); empty bytes are empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProduceRecord {
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<Header>,
    /// Explicit partition; otherwise the partitioner decides.
    pub partition: Option<i32>,
    /// Milliseconds since the epoch; otherwise the current time.
    pub timestamp: Option<i64>,
}

/// Where a record was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Delivered {
    pub partition: i32,
    /// `-1` when the broker reports no offset (`acks=0`, or a retried batch
    /// the broker deduplicated).
    pub offset: i64,
    /// Broker timestamp (LogAppendTime topics), or `-1`.
    pub timestamp: i64,
}

/// The acknowledgement of one enqueued record.
pub struct PendingDelivery {
    partition: i32,
    inner: Pin<Box<dyn Future<Output = Result<Delivered>> + Send>>,
}

impl PendingDelivery {
    /// The partition the record was routed to, known before the ack.
    pub fn partition(&self) -> i32 {
        self.partition
    }
}

impl Future for PendingDelivery {
    type Output = Result<Delivered>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.inner.as_mut().poll(cx)
    }
}

/// A batching, pipelining producer.
pub struct Producer {
    inner: KProducer,
}

struct Adapter(Arc<dyn RecordPartitioner>);

impl krafka::producer::Partitioner for Adapter {
    fn partition(&self, _topic: &str, key: Option<&[u8]>, partition_count: usize) -> i32 {
        let n = i32::try_from(partition_count).unwrap_or(i32::MAX).max(1);
        self.0.partition(key, n)
    }
}

impl Client {
    /// Creates a producer. Idempotent unless `acks` is weaker than `all`
    /// (Kafka requires `acks=all` for idempotence, audit P10).
    pub async fn producer(&self, opts: &ProducerOptions) -> Result<Producer> {
        let mut b = self
            .kafka
            .producer()
            .acks(match opts.acks {
                Acks::None => KAcks::None,
                Acks::Leader => KAcks::Leader,
                Acks::All => KAcks::All,
            })
            .idempotent(opts.acks == Acks::All)
            .compression(match opts.compression {
                Compression::None => krafka::Compression::None,
                Compression::Gzip => krafka::Compression::Gzip,
                Compression::Snappy => krafka::Compression::Snappy,
                Compression::Lz4 => krafka::Compression::Lz4,
                Compression::Zstd => krafka::Compression::Zstd,
            });
        if let Some(linger) = opts.linger {
            b = b.linger(linger);
        }
        if let Some(p) = &opts.partitioner {
            b = b.partitioner(Adapter(Arc::clone(p)));
        }
        let inner = b.build().await.map_err(Error::from_krafka)?;
        Ok(Producer { inner })
    }
}

impl Producer {
    /// Number of partitions of `topic`.
    pub async fn partition_count(&self, topic: &str) -> Result<i32> {
        let ps =
            self.inner
                .partitions_for(topic)
                .await
                .map_err(|e| match Error::from_krafka(e) {
                    Error::Broker { code: 3, .. } => Error::TopicNotFound(topic.to_string()),
                    e => e,
                })?;
        Ok(ps.len() as i32)
    }

    /// Queues a record; returns once it is queued. Records reach each
    /// partition in enqueue order. Await the returned handle for the result.
    pub async fn enqueue(&self, topic: &str, r: ProduceRecord) -> Result<PendingDelivery> {
        let mut rec = Record::new(topic, Bytes::new());
        rec.key = r.key;
        rec.value = r.value;
        rec.partition = r.partition;
        rec.timestamp = r.timestamp;
        rec.headers = r.headers.into_iter().map(|h| (h.key, h.value)).collect();
        let handle = self.inner.enqueue(rec).await.map_err(Error::from_krafka)?;
        let partition = handle.partition();
        Ok(PendingDelivery {
            partition,
            inner: Box::pin(async move {
                let m = handle.await.map_err(Error::from_krafka)?;
                Ok(Delivered {
                    partition: m.partition,
                    offset: if m.is_success() { m.offset } else { -1 },
                    timestamp: m.timestamp,
                })
            }),
        })
    }

    /// Sends everything queued and waits for the acknowledgements.
    pub async fn flush(&self) -> Result<()> {
        self.inner.flush().await.map_err(Error::from_krafka)
    }

    /// Flushes and releases connections.
    pub async fn close(self) -> Result<()> {
        self.inner.close().await.map_err(Error::from_krafka)
    }
}
