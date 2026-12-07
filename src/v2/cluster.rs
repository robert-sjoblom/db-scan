use std::{collections::HashMap, sync::Arc};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::{pipeline::PipelineContext, v2::scan::AnalyzedNode};

/// Listens for incoming Nodes, groups them by `cluster_id`, and sends complete Clusters
/// to the provided cluster channel. A Cluster is considered complete when it has 3 Nodes.
///
/// A second record for a node already in its cluster's pending group never counts towards
/// the 3. The record whose role is more informative (see [`Role::informativeness`]) is kept;
/// on a tie the first one stays.
///
/// If the channel closes, the function will exit gracefully after logging any incomplete clusters.
pub async fn cluster_builder(
    _: Arc<PipelineContext>,
    mut node_rx: UnboundedReceiver<AnalyzedNode>,
    cluster_tx: UnboundedSender<Cluster>,
) {
    let mut nodes: HashMap<u32, Vec<AnalyzedNode>> = HashMap::new();

    while let Some(node) = node_rx.recv().await {
        tracing::trace!(
            sender_count = node_rx.sender_strong_count(),
            "node receiver active"
        );
        tracing::trace!(node_id = node.id, node_name = %node.node_name, cluster_id = node.cluster_id, "received node");
        tracing::trace!(clusters_count = nodes.len(), "current clusters in progress");

        let cluster_id = node.cluster_id;
        let pending = nodes.entry(cluster_id).or_default();
        // A repeated node would complete the group early and strand a real member.
        if let Some(first) = pending.iter_mut().find(|seen| seen.id == node.id) {
            let second_wins = node.role.informativeness() > first.role.informativeness();
            tracing::error!(
                node_id = node.id,
                cluster_id,
                first_node_name = %first.node_name,
                second_node_name = %node.node_name,
                first_role = first.role.variant_name(),
                second_role = node.role.variant_name(),
                kept = if second_wins { "second" } else { "first" },
                "received a second record for a node already in the pending cluster"
            );
            if second_wins {
                *first = node;
            }
            continue;
        }
        pending.push(node);

        // If we have received all nodes for a cluster, send the cluster to the cluster channel
        if pending.len() == 3 {
            let cluster_nodes = nodes.remove(&cluster_id).unwrap();
            let env = cluster_nodes[0].env();
            let name = cluster_nodes[0].cluster_name();
            let cluster = Cluster {
                id: cluster_id,
                name: name.clone(),
                nodes: cluster_nodes,
                env,
            };
            // TODO: don't use unwraps like this.
            cluster_tx.send(cluster).unwrap();
            tracing::info!(cluster_id = cluster_id, cluster_name = %name, "sent complete cluster");
        }
    }

    if nodes.is_empty() {
        tracing::info!("node channel closed, all clusters processed");
    } else {
        tracing::warn!(incomplete_clusters = nodes.len(), clusters = ?nodes, "node channel closed with incomplete clusters");
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone)]
pub struct Cluster {
    pub id: u32,
    pub name: String,
    pub env: String,
    pub nodes: Vec<AnalyzedNode>,
}

impl Cluster {
    /// Returns an iterator over all nodes in the cluster.
    pub fn nodes(&self) -> &[AnalyzedNode] {
        self.nodes.as_slice()
    }

    /// Returns an iterator over all primary nodes in the cluster.
    pub fn primaries(&self) -> impl Iterator<Item = &AnalyzedNode> {
        self.nodes.iter().filter(|n| n.role.is_primary())
    }

    /// Returns an iterator over all replica nodes in the cluster.
    pub fn replicas(&self) -> impl Iterator<Item = &AnalyzedNode> {
        self.nodes.iter().filter(|n| n.role.is_replica())
    }

    /// Returns the primary node if exactly one exists.
    pub fn primary(&self) -> Option<&AnalyzedNode> {
        let primaries: Vec<_> = self.primaries().collect();
        if primaries.len() == 1 {
            primaries.first().copied()
        } else {
            tracing::debug!(
                primary_count = primaries.len(),
                "no single primary found in cluster"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use tokio::sync::mpsc::unbounded_channel;

    use crate::{
        timings::Event,
        v2::{
            scan::Role,
            tests_common::{NodeBuilder, PrimaryHealthBuilder, ReplicaHealthBuilder},
            writer::WriterOptions,
        },
    };

    use super::*;

    fn node(id: u32, name: &str, role: Role) -> AnalyzedNode {
        NodeBuilder::new(name).with_id(id).build_with_role(role)
    }

    async fn build_clusters(records: Vec<AnalyzedNode>) -> Vec<Cluster> {
        let (timings_tx, _timings_rx) = unbounded_channel::<Event>();
        let ctx = Arc::new(PipelineContext::new(
            timings_tx,
            Arc::new(WriterOptions::default()),
            None,
        ));
        let (node_tx, node_rx) = unbounded_channel();
        let (cluster_tx, mut cluster_rx) = unbounded_channel();

        for record in records {
            node_tx.send(record).unwrap();
        }
        drop(node_tx);
        cluster_builder(ctx, node_rx, cluster_tx).await;

        let mut clusters = Vec::new();
        while let Some(cluster) = cluster_rx.recv().await {
            clusters.push(cluster);
        }
        clusters
    }

    fn primary() -> Role {
        Role::Primary {
            health: Box::new(PrimaryHealthBuilder::new().build()),
        }
    }

    fn replica() -> Role {
        Role::Replica {
            health: Box::new(ReplicaHealthBuilder::new().build()),
        }
    }

    /// Sends two records for db001 followed by db002 and db003, and returns the
    /// role the single emitted cluster holds for db001.
    async fn role_kept_for_duplicated_node(first: Role, second: Role) -> Role {
        let clusters = build_clusters(vec![
            node(1, "dev-pg-app001-db001", first),
            node(1, "dev-pg-app001-db001", second),
            node(2, "dev-pg-app001-db002", Role::Unknown),
            node(3, "dev-pg-app001-db003", Role::Unknown),
        ])
        .await;

        assert_eq!(clusters.len(), 1, "expected exactly one cluster");
        let ids: Vec<u32> = clusters[0].nodes.iter().map(|n| n.id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
        clusters[0].nodes[0].role.clone()
    }

    #[tokio::test]
    async fn duplicate_with_known_role_replaces_earlier_unknown() {
        let kept = role_kept_for_duplicated_node(Role::Unknown, Role::UnknownPrimary).await;

        assert_eq!(kept, Role::UnknownPrimary);
    }

    #[tokio::test]
    async fn duplicate_with_unknown_role_does_not_replace_known_role() {
        let kept = role_kept_for_duplicated_node(Role::UnknownPrimary, Role::Unknown).await;

        assert_eq!(kept, Role::UnknownPrimary);
    }

    #[tokio::test]
    async fn duplicate_with_health_data_replaces_role_without_health() {
        let replica = replica();

        let kept = role_kept_for_duplicated_node(Role::UnknownReplica, replica.clone()).await;

        assert_eq!(kept, replica);
    }

    #[tokio::test]
    async fn duplicate_of_equal_informativeness_keeps_first() {
        let primary = primary();

        let kept = role_kept_for_duplicated_node(primary.clone(), replica()).await;

        assert_eq!(kept, primary);
    }

    #[tokio::test]
    async fn duplicate_after_cluster_was_emitted_does_not_emit_second_cluster() {
        let first = node(1, "dev-pg-app001-db001", Role::Unknown);
        let second = node(2, "dev-pg-app001-db002", Role::Unknown);
        let third = node(3, "dev-pg-app001-db003", Role::Unknown);

        let clusters = build_clusters(vec![
            first.clone(),
            second.clone(),
            third.clone(),
            first.clone(),
        ])
        .await;

        assert_eq!(clusters.len(), 1, "expected exactly one cluster");
        assert_eq!(clusters[0].nodes, vec![first, second, third]);
    }
}
