//! Cheap permission probes used by `kaf doctor`.

use std::collections::BTreeSet;

use krafka::admin::ListConsumerGroupsOptions;

use crate::{Client, Error, Result};

impl Client {
    /// Number of consumer groups this principal can see, asking every broker
    /// (ListGroups). The first broker error is returned, so authorization
    /// failures surface with their Kafka error code.
    pub async fn probe_list_groups(&self) -> Result<usize> {
        let per_broker = self
            .admin
            .list_consumer_groups(ListConsumerGroupsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let mut ids = BTreeSet::new();
        for (_, listing) in per_broker {
            for g in listing.map_err(Error::from_krafka)? {
                ids.insert(g.group_id);
            }
        }
        Ok(ids.len())
    }
}
