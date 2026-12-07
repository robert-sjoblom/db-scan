use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::{pipeline::PipelineContext, v2::scan::AnalyzedNode};

/// Number of nodes a cluster is expected to have: one primary and two replicas.
pub const EXPECTED_NODE_COUNT: usize = 3;
/// Number of replicas a cluster is expected to have.
pub const EXPECTED_REPLICA_COUNT: usize = EXPECTED_NODE_COUNT - 1;

/// Listens for incoming Nodes, groups them by `cluster_id`, and sends every group as a
/// Cluster once the node channel closes, whatever its size. Judging the size is left to
/// analysis, so a cluster with a missing or an extra node is still reported.
///
/// Clusters are sent ordered by cluster id and each cluster's nodes are ordered by node
/// name, so the output does not depend on the order in which the scans completed.
///
/// A second record for a node already in its cluster's group is never counted as another
/// member. The record whose role is more informative (see [`Role::informativeness`]) is
/// kept; on a tie the first one stays.
pub async fn cluster_builder(
    _: Arc<PipelineContext>,
    mut node_rx: UnboundedReceiver<AnalyzedNode>,
    cluster_tx: UnboundedSender<Cluster>,
) {
    let mut groups: BTreeMap<u32, Vec<AnalyzedNode>> = BTreeMap::new();

    while let Some(node) = node_rx.recv().await {
        tracing::trace!(node_id = node.id, node_name = %node.node_name, cluster_id = node.cluster_id, "received node");

        let cluster_id = node.cluster_id;
        let group = groups.entry(cluster_id).or_default();
        // A repeated node would otherwise be counted as an extra cluster member.
        if let Some(first) = group.iter_mut().find(|seen| seen.id == node.id) {
            let second_wins = node.role.informativeness() > first.role.informativeness();
            tracing::error!(
                node_id = node.id,
                cluster_id,
                first_node_name = %first.node_name,
                second_node_name = %node.node_name,
                first_role = first.role.variant_name(),
                second_role = node.role.variant_name(),
                kept = if second_wins { "second" } else { "first" },
                "received a second record for a node already in the cluster"
            );
            if second_wins {
                *first = node;
            }
            continue;
        }
        group.push(node);
    }

    tracing::info!(
        clusters = groups.len(),
        "node channel closed, sending clusters"
    );

    for (cluster_id, mut nodes) in groups {
        nodes.sort_by(|a, b| a.node_name.cmp(&b.node_name).then(a.id.cmp(&b.id)));
        let Some(first) = nodes.first() else {
            continue;
        };
        let env = first.env();
        let name = first.cluster_name();
        let names: BTreeSet<String> = nodes.iter().map(AnalyzedNode::cluster_name).collect();
        if names.len() > 1 {
            tracing::warn!(
                cluster_id,
                cluster_names = ?names,
                "nodes of one cluster id yield different cluster names"
            );
        }
        if nodes.len() != EXPECTED_NODE_COUNT {
            tracing::warn!(
                cluster_id,
                cluster_name = %name,
                node_count = nodes.len(),
                expected = EXPECTED_NODE_COUNT,
                "cluster has an unexpected number of nodes"
            );
        }
        let cluster = Cluster {
            id: cluster_id,
            name: name.clone(),
            nodes,
            env,
        };
        if cluster_tx.send(cluster).is_err() {
            tracing::warn!(
                cluster_id,
                cluster_name = %name,
                "cluster receiver closed, pipeline is shutting down; remaining clusters are not sent"
            );
            return;
        }
        tracing::debug!(cluster_id, cluster_name = %name, "sent cluster");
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
    use rstest::rstest;
    use tokio::sync::mpsc::{error::TryRecvError, unbounded_channel};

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

    fn context() -> Arc<PipelineContext> {
        let (timings_tx, _timings_rx) = unbounded_channel::<Event>();
        Arc::new(PipelineContext::new(
            timings_tx,
            Arc::new(WriterOptions::default()),
            None,
        ))
    }

    async fn build_clusters(records: Vec<AnalyzedNode>) -> Vec<Cluster> {
        let (node_tx, node_rx) = unbounded_channel();
        let (cluster_tx, mut cluster_rx) = unbounded_channel();

        for record in records {
            node_tx.send(record).unwrap();
        }
        drop(node_tx);
        cluster_builder(context(), node_rx, cluster_tx).await;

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

    /// A node of cluster `cluster_id`, named `dev-pg-app<cluster_id>-db<db>`.
    fn member(cluster_id: u32, db: u32) -> AnalyzedNode {
        let mut node = node(
            cluster_id * 10 + db,
            &format!("dev-pg-app{cluster_id:03}-db{db:03}"),
            Role::Unknown,
        );
        node.cluster_id = cluster_id;
        node
    }

    fn node_names(cluster: &Cluster) -> Vec<&str> {
        cluster.nodes.iter().map(|n| n.node_name.as_str()).collect()
    }

    #[rstest]
    #[case::one_node(1)]
    #[case::two_nodes(2)]
    #[case::three_nodes(3)]
    #[case::four_nodes(4)]
    #[tokio::test]
    async fn group_of_any_size_is_emitted_when_node_channel_closes(#[case] size: u32) {
        let records: Vec<AnalyzedNode> = (1..=size).map(|db| member(7, db)).collect();

        let clusters = build_clusters(records.clone()).await;

        assert_eq!(
            clusters,
            vec![Cluster {
                id: 7,
                name: "dev-pg-app007".to_owned(),
                env: "dev".to_owned(),
                nodes: records,
            }]
        );
    }

    #[tokio::test]
    async fn nothing_is_emitted_before_node_channel_closes() {
        let (node_tx, node_rx) = unbounded_channel();
        let (cluster_tx, mut cluster_rx) = unbounded_channel();
        let builder = tokio::spawn(cluster_builder(context(), node_rx, cluster_tx));

        for db in 1..=3 {
            node_tx.send(member(7, db)).unwrap();
        }
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(cluster_rx.try_recv(), Err(TryRecvError::Empty));

        drop(node_tx);
        builder.await.unwrap();

        assert_eq!(cluster_rx.recv().await.map(|c| c.id), Some(7));
        assert_eq!(cluster_rx.recv().await, None);
    }

    #[tokio::test]
    async fn interleaved_clusters_come_out_ordered_by_id_with_nodes_ordered_by_name() {
        let clusters = build_clusters(vec![
            member(9, 3),
            member(2, 2),
            member(9, 1),
            member(5, 1),
            member(2, 3),
            member(9, 2),
            member(2, 1),
        ])
        .await;

        let actual: Vec<(u32, Vec<&str>)> =
            clusters.iter().map(|c| (c.id, node_names(c))).collect();
        assert_eq!(
            actual,
            vec![
                (
                    2,
                    vec![
                        "dev-pg-app002-db001",
                        "dev-pg-app002-db002",
                        "dev-pg-app002-db003"
                    ]
                ),
                (5, vec!["dev-pg-app005-db001"]),
                (
                    9,
                    vec![
                        "dev-pg-app009-db001",
                        "dev-pg-app009-db002",
                        "dev-pg-app009-db003"
                    ]
                ),
            ]
        );
    }

    #[tokio::test]
    async fn slow_primary_of_four_node_cluster_stays_in_its_cluster() {
        let mut slow_primary = member(7, 1);
        slow_primary.role = primary();

        let clusters = build_clusters(vec![
            member(7, 2),
            member(7, 3),
            member(7, 4),
            slow_primary.clone(),
        ])
        .await;

        assert_eq!(clusters.len(), 1, "expected exactly one cluster");
        assert_eq!(clusters[0].primary(), Some(&slow_primary));
    }

    #[tokio::test]
    async fn dropped_cluster_receiver_does_not_panic() {
        let (node_tx, node_rx) = unbounded_channel();
        let (cluster_tx, cluster_rx) = unbounded_channel();
        for record in [member(2, 1), member(5, 1)] {
            node_tx.send(record).unwrap();
        }
        drop(cluster_rx);
        drop(node_tx);

        cluster_builder(context(), node_rx, cluster_tx).await;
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
    async fn duplicate_arriving_after_all_other_members_is_not_counted() {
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

    #[tokio::test]
    async fn more_informative_duplicate_arriving_after_third_record_replaces_earlier_one() {
        let second = node(2, "dev-pg-app001-db002", Role::Unknown);
        let third = node(3, "dev-pg-app001-db003", Role::Unknown);
        let informative = node(1, "dev-pg-app001-db001", primary());

        let clusters = build_clusters(vec![
            node(1, "dev-pg-app001-db001", Role::Unknown),
            second.clone(),
            third.clone(),
            informative.clone(),
        ])
        .await;

        assert_eq!(clusters.len(), 1, "expected exactly one cluster");
        assert_eq!(clusters[0].nodes, vec![informative, second, third]);
    }
}
