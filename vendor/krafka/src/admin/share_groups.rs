//! Share groups (KIP-932): describe.

use std::collections::HashMap;

use crate::error::Result;
use crate::protocol::{
    ApiKey, ShareGroupDescribeRequest, ShareGroupDescribeResponse, ShareGroupDescription, versions,
};

use super::AdminClient;
use super::driver::{Mode, Target, answer, exchange, negotiate};

admin_options! {
    /// Options for [`AdminClient::describe_share_groups`].
    DescribeShareGroupsOptions {
        /// Ask for each group's authorized operations.
        include_authorized_operations: bool,
    }
}

impl AdminClient {
    /// Describe share groups at their coordinators (Kafka 4.1+): state,
    /// epochs, assignor, and each member's subscription and assignment.
    ///
    /// Returns a result per group. A group that is not a share group is
    /// `GROUP_ID_NOT_FOUND`.
    ///
    /// # Errors
    ///
    /// The call fails for a closed client.
    pub async fn describe_share_groups<I, S>(
        &self,
        group_ids: I,
        options: DescribeShareGroupsOptions,
    ) -> Result<HashMap<String, Result<ShareGroupDescription>>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut groups: Vec<String> = group_ids
            .into_iter()
            .map(|s| s.as_ref().to_string())
            .collect();
        groups.sort_unstable();
        groups.dedup();
        let call = self.call("DescribeShareGroups", Mode::Read, options.timeout)?;
        let include_authorized_operations = options.include_authorized_operations;
        Ok(call
            .fan_out(
                groups,
                |g| Target::GroupCoordinator(g.clone()),
                |conn, group_ids| async move {
                    let version = negotiate(
                        &conn,
                        ApiKey::ShareGroupDescribe,
                        versions::SHARE_GROUP_DESCRIBE_MIN,
                        versions::SHARE_GROUP_DESCRIBE_MAX,
                    )?;
                    let request = ShareGroupDescribeRequest {
                        group_ids,
                        include_authorized_operations,
                    };
                    let response: ShareGroupDescribeResponse =
                        exchange(&conn, ApiKey::ShareGroupDescribe, version, &request).await?;
                    Ok(response
                        .groups
                        .into_iter()
                        .map(|g| {
                            let result =
                                answer(g.error_code, g.error_message.clone()).map(|()| g.clone());
                            (g.group_id, result)
                        })
                        .collect())
                },
            )
            .await)
    }
}
