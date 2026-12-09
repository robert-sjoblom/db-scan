use std::sync::Arc;

use serde::Serialize;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tracing::instrument;

use crate::{
    errors::DbErrorKind,
    pipeline::PipelineContext,
    v2::{
        analyze::{
            checks::{
                check_archive, check_chained_replication, check_disk_errors, check_failover,
                check_health_check_failed, check_lag, check_quorum, check_streaming,
                check_sync_commit, check_unreachable, check_writes_blocked,
                check_writes_unprotected,
            },
            split_brain::{
                resolve_split_brain, resolve_with_unexpected_node_count,
                resolve_without_primary_health,
            },
        },
        cluster::{Cluster, EXPECTED_NODE_COUNT},
        scan::{AnalyzedNode, Role},
    },
};

/// WAL generation rate in bytes per second (approximately 16MB/s under typical load).
const WAL_GENERATION_RATE_BYTES_PER_SEC: u64 = 16_000_000;
/// Maximum acceptable replication lag in seconds.
const LAG_THRESHOLD_SECONDS: u64 = 5;
/// Replication lag threshold in bytes.
const LAG_THRESHOLD_BYTES: u64 = WAL_GENERATION_RATE_BYTES_PER_SEC * LAG_THRESHOLD_SECONDS;

type NodeName = String;

pub type SplitBrainInfo = crate::v2::analyze::split_brain::SplitBrainInfo;
pub type SplitBrainResolution = crate::v2::analyze::split_brain::SplitBrainResolution;
pub type SplitBrainFinding = crate::v2::analyze::split_brain::SplitBrainFinding;
pub type Confidence = crate::v2::analyze::split_brain::Confidence;
#[cfg(test)]
pub type ReplicationLink = crate::v2::analyze::split_brain::ReplicationLink;

pub(crate) use split_brain::{candidates_in_name_order, fleet_application_name};

mod checks;
mod classify;
mod split_brain;
mod sync_standby_names;

#[derive(Debug, Eq, PartialEq, Clone, Serialize)]
pub struct AnalyzedCluster {
    pub cluster: Cluster,
    pub verdict: Verdict,
}

impl AnalyzedCluster {
    /// Get the cluster name.
    pub fn name(&self) -> &str {
        &self.cluster.name
    }
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize)]
/// Represents the overall health of the `PostgreSQL` cluster.
pub enum ClusterHealth {
    /// ✅ The cluster is fully operational and redundant.
    ///
    /// - One primary and two replicas are online.
    /// - Replication lag is within the acceptable threshold (< 5s).
    /// - Quorum is satisfied.
    Healthy {
        failover: bool,
        cluster: AnalyzedCluster,
    },

    /// ⚠️ The cluster is operational but has lost some redundancy or performance.
    ///    Customer impact is low, but the risk of a full outage is elevated.
    ///
    /// - **Reduced Redundancy:** One of the two replicas is offline or unhealthy.
    /// - **High Lag:** The primary is up, and replicas are connected, but replication
    ///   lag exceeds the 5s threshold.
    Degraded {
        lag: u64,
        cluster: AnalyzedCluster,
        reason: Reason,
    },
    /// 🚨 The cluster is in a non-operational or dangerous state requiring immediate
    ///    human intervention. Data is at risk, writes are failing, or the cluster is
    ///    operating without any redundancy.
    ///
    /// - **Split Brain:** The monitor detects more than one active primary.
    ///   While we do have quorum synchronous commit enabled, this is still a
    ///   dangerous state that requires immediate attention.
    /// - **`WritesBlocked`:** Primary has `sync_commit=on` but no sync replicas to satisfy quorum.
    /// - **`WritesUnprotected`:** Primary has `sync_commit=off` with no replicas (DR mode).
    /// - **`NoPrimary`:** No primary found in the cluster.
    Critical {
        cluster: AnalyzedCluster,
        reason: Reason,
    },

    /// ❓ The state of the cluster cannot be determined.
    ///
    /// - The monitoring tool cannot connect to any nodes.
    /// - The cluster does not have exactly three nodes.
    /// - The only primary answered but its health check failed.
    Unknown {
        cluster: AnalyzedCluster,
        reachable_nodes: usize,
        reason: Reason,
    },
}

impl ClusterHealth {
    /// Returns a reference to the analyzed cluster.
    pub fn cluster(&self) -> &AnalyzedCluster {
        match self {
            ClusterHealth::Healthy { cluster, .. }
            | ClusterHealth::Degraded { cluster, .. }
            | ClusterHealth::Critical { cluster, .. }
            | ClusterHealth::Unknown { cluster, .. } => cluster,
        }
    }
}

#[derive(Debug, Eq, PartialEq, Ord, PartialOrd, Clone, Copy, Serialize)]
#[cfg_attr(test, derive(strum::EnumIter))]
pub enum Reason {
    // Declaration order = ascending severity; classify picks the worst via
    // `max()`. Unknown reasons fire only when no nodes are reachable, the
    // topology is unrecognized or the only primary could not be read, so they
    // never coexist with the tiers below.

    // Unknown reasons
    /// Cannot connect to any nodes in the cluster.
    NoNodesReachable,
    /// The cluster does not have exactly [`EXPECTED_NODE_COUNT`] nodes.
    UnexpectedTopology,
    /// The only node reporting `pg_is_in_recovery()` = false failed its health
    /// check, so nothing is known about the primary beyond its existence.
    PrimaryHealthCheckFailed,

    // Degraded reasons (least -> most severe within the tier).
    /// I/O or block-device errors found in dmesg.
    DiskIoErrors,
    /// One or more streaming replicas have a `sync_state` other than `quorum`.
    NotInQuorum,
    /// A replica is replicating from another replica instead of the primary (cascading replication).
    ChainedReplica,
    /// A replica has `wal_receiver` = None, indicating it's rebuilding or disconnected.
    RebuildingReplica,
    HighReplicationLag,
    /// Archive was working but the most recent push failed
    /// (`last_failed_time > last_archived_time`). WAL is retained until the
    /// next successful push, so durability isn't yet lost.
    ArchiveLagging,
    /// One or more nodes are unreachable or answered and then failed their
    /// health check; pg-level reduced-redundancy state
    /// outranks lower Degraded findings so it surfaces as the headline reason.
    ReducedRedundancy,

    // Critical reasons (least -> most severe within the tier).
    /// Quorum sync is not activated.
    SyncCommitOff,
    /// Archiving is not enabled.
    ArchivingDisabled,
    /// Archive command has never succeeded since becoming primary.
    ArchiveFailure,
    /// Filesystem-level errors found in dmesg.
    FilesystemErrors,
    /// Primary has `sync_commit=off` with no replicas - DR mode, no redundancy.
    WritesUnprotected,
    /// Primary has `sync_commit=on` but no sync replicas - writes are blocked.
    WritesBlocked,
    /// No primary found in the cluster.
    NoPrimary,
    /// Multiple nodes return `pg_is_in_recovery()` = false.
    SplitBrain,
}

#[derive(Debug, Eq, PartialEq)]
enum Tier {
    Degraded,
    Critical,
    Unknown,
}

#[derive(Debug, Default, Eq, PartialEq, Clone, Serialize)]
pub struct Verdict {
    node_verdicts: Vec<(NodeName, NodeVerdict)>,
    cluster_verdict: Option<ClusterVerdict>,
}

impl Verdict {
    fn push_node_verdict(&mut self, node_name: NodeName, verdict: NodeVerdict) {
        self.node_verdicts.push((node_name, verdict));
    }

    pub(super) fn max_lag(&self) -> u64 {
        self.node_verdicts
            .iter()
            .filter_map(|(_, v)| {
                let NodeVerdict::HighLag { bytes } = v else {
                    return None;
                };

                Some(*bytes)
            })
            .max()
            .unwrap_or(0)
    }

    pub fn has_failover(&self) -> bool {
        self.node_verdicts
            .iter()
            .any(|(_, v)| matches!(v, NodeVerdict::IsFailoverNode))
    }

    pub(super) fn node_reasons(&self) -> impl Iterator<Item = Reason> {
        self.node_verdicts
            .iter()
            .filter_map(|(_, v)| Option::<Reason>::from(v))
    }

    pub fn node_verdicts(&self) -> &[(String, NodeVerdict)] {
        &self.node_verdicts
    }

    pub fn cluster_verdict(&self) -> Option<&ClusterVerdict> {
        self.cluster_verdict.as_ref()
    }
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize)]
pub enum NodeVerdict {
    ArchiveFailure {
        failed_count: i64,
        last_wal: Option<String>,
        last_failed_at: Option<chrono::DateTime<chrono::Utc>>,
    },
    ArchiveLagging {
        failed_count: i64,
        last_wal: Option<String>,
        last_failed_at: Option<chrono::DateTime<chrono::Utc>>,
        last_archived_at: Option<chrono::DateTime<chrono::Utc>>,
    },
    ArchivingDisabled,
    IsFailoverNode,
    HighLag {
        bytes: u64,
    },
    DiskIoErrors {
        io: u32,
        block: u32,
    },
    FilesystemErrors {
        count: u32,
    },
    ChainedReplication {
        upstream: String,
    },
    NotStreaming,
    NotInQuorum,
    SyncCommitOff,
    /// Node is reachable in inventory but unreachable for health checks
    /// `(Role::Unknown)`. One or more of these -> cluster has reduced redundancy.
    Unreachable {
        cause: Option<DbErrorKind>,
    },
    /// Node accepted the connection and answered `pg_is_in_recovery()`, then
    /// failed its health check `(Role::UnknownReplica)`. Its replication state
    /// is unverified, so it counts against redundancy like an unreachable node.
    HealthCheckFailed {
        cause: Option<DbErrorKind>,
    },
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize)]
pub enum ClusterVerdict {
    SplitBrain(SplitBrainInfo),
    WritesBlocked,
    WritesUnprotected,
    NoPrimary,
    NoNodesReachable,
    /// The cluster does not have exactly [`EXPECTED_NODE_COUNT`] nodes, so the
    /// single-primary checks, which assume one primary and two replicas, are skipped.
    UnexpectedTopology {
        node_count: usize,
    },
    /// Exactly one node reports itself as primary and its health check failed
    /// `(Role::UnknownPrimary)`.
    PrimaryHealthCheckFailed {
        node: NodeName,
        cause: Option<DbErrorKind>,
    },
}

/// Async task that analyzes clusters and sends results through a channel.
///
/// This function receives [`Cluster`] instances from `cluster_rx`, performs health analysis,
/// and sends the resulting [`ClusterHealth`] through `analyzed_tx`.
///
/// # Arguments
///
/// * `cluster_rx` - Receiver channel for clusters to analyze
/// * `analyzed_tx` - Sender channel for analyzed cluster health results
///
/// # Behavior
///
/// The task runs until the `cluster_rx` channel is closed by the sender. Each received
/// cluster is processed through [`analyze_with_enrichment`] which fetches backup progress
/// data asynchronously before performing synchronous health analysis.
#[instrument(skip_all, level = "info")]
pub async fn analyze_clusters(
    _ctx: Arc<PipelineContext>,
    mut cluster_rx: UnboundedReceiver<Cluster>,
    analyzed_tx: UnboundedSender<ClusterHealth>,
) {
    while let Some(cluster) = cluster_rx.recv().await {
        match analyzed_tx.send(analyze_cluster(cluster)) {
            Ok(()) => tracing::trace!("sent analyzed cluster"),
            Err(e) => tracing::error!(error = %e, "failed to send analyzed cluster"),
        }
    }
}

pub(crate) fn analyze_cluster(cluster: Cluster) -> ClusterHealth {
    classify::classify(analyze(cluster))
}

fn analyze(cluster: Cluster) -> AnalyzedCluster {
    let mut verdict = Verdict::default();

    let node_count = cluster.nodes().len();
    let primaries: Vec<_> = cluster.primaries().collect();
    let replicas: Vec<_> = cluster.replicas().collect();
    // Nodes that reported `pg_is_in_recovery()` = false and then failed their
    // health check. They are primaries all the same, so they count towards
    // split brain even though `primaries` (nodes with health data) omits them.
    let unknown_primaries: Vec<_> = cluster
        .nodes()
        .iter()
        .filter(|n| matches!(n.role, Role::UnknownPrimary))
        .collect();

    if cluster
        .nodes()
        .iter()
        .all(|n| matches!(n.role, Role::Unknown))
    {
        verdict.cluster_verdict = Some(ClusterVerdict::NoNodesReachable);
        return AnalyzedCluster { cluster, verdict };
    }

    // Multiple primaries - Critical (split brain)
    if primaries.len() + unknown_primaries.len() > 1 {
        // The resolver's rules assume one primary and two replicas.
        let split_brain_info = if node_count != EXPECTED_NODE_COUNT {
            resolve_with_unexpected_node_count(&primaries, &unknown_primaries, node_count)
        } else if unknown_primaries.is_empty() {
            resolve_split_brain(&primaries, &replicas)
        } else {
            resolve_without_primary_health(&primaries, &unknown_primaries)
        };
        verdict.cluster_verdict = Some(ClusterVerdict::SplitBrain(split_brain_info));
        return AnalyzedCluster { cluster, verdict };
    }

    if primaries.is_empty() {
        verdict.cluster_verdict = Some(match unknown_primaries.first() {
            // The primary exists but could not be read - Unknown.
            Some(node) => ClusterVerdict::PrimaryHealthCheckFailed {
                node: node.node_name.clone(),
                cause: node.errors.first().copied(),
            },
            // Nodes answered but none is a primary - Critical.
            None => ClusterVerdict::NoPrimary,
        });
        return AnalyzedCluster { cluster, verdict };
    }

    if node_count != EXPECTED_NODE_COUNT {
        verdict.cluster_verdict = Some(ClusterVerdict::UnexpectedTopology { node_count });
        return AnalyzedCluster { cluster, verdict };
    }

    // At this point we have exactly 1 primary
    let primary = primaries[0];

    check_archive(primary, &mut verdict);
    check_sync_commit(primary, &mut verdict);
    check_failover(primary, &mut verdict);
    check_lag(primary, &replicas, &mut verdict);
    check_quorum(primary, &replicas, &mut verdict);
    check_chained_replication(primary, &replicas, &mut verdict);
    check_writes_unprotected(primary, &replicas, &mut verdict);
    check_writes_blocked(primary, &mut verdict);

    for node in cluster.nodes() {
        check_disk_errors(node, &mut verdict);
        check_streaming(node, &mut verdict);
        check_unreachable(node, primary, &mut verdict);
        check_health_check_failed(node, &mut verdict);
    }

    AnalyzedCluster { cluster, verdict }
}

/// Extract timeline ID from a primary node.
///
/// Returns `None` if the node is not a primary.
fn get_timeline(node: &AnalyzedNode) -> Option<i32> {
    match &node.role {
        Role::Primary { health } => Some(health.timeline_id),
        Role::Unknown | Role::UnknownPrimary | Role::UnknownReplica | Role::Replica { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v2::tests_common::{
        ClusterBuilder, NodeBuilder, PrimaryHealthBuilder, ReplicaHealthBuilder, healthy,
    };

    use pretty_assertions::assert_eq;

    #[test]
    fn test_healthy_cluster() {
        // Uses the canonical JSON fixture as serde/schema coverage for Cluster.
        let cluster = healthy::non_failover_cluster();

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Healthy {
                    failover: false,
                    ..
                }
            ),
            "expected Healthy non-failover, got {actual:?}"
        );
    }

    #[test]
    fn test_degraded_cluster_one_replica_down() {
        // Primary streams to one replica; a third node is unreachable.
        let primary = NodeBuilder::new("dev-pg-app001-db001.sto1.example.com")
            .with_id(1)
            .with_primary(PrimaryHealthBuilder::new().with_replication(1).build())
            .build();
        let replica = NodeBuilder::new("dev-pg-app001-db002.sto2.example.com")
            .with_id(2)
            .with_replica(ReplicaHealthBuilder::new().build())
            .build();
        let unknown = NodeBuilder::new("dev-pg-app001-db003.sto3.example.com")
            .with_id(3)
            .with_unknown()
            .build();
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![primary, replica, unknown])
            .build();

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Degraded {
                    reason: Reason::ReducedRedundancy,
                    ..
                }
            ),
            "expected Degraded ReducedRedundancy, got {actual:?}"
        );
    }

    #[test]
    fn test_degraded_cluster_rebuilding_replica() {
        // Primary streams to one replica; another replica has no WAL receiver
        // (online but rebuilding).
        let primary = NodeBuilder::new("dev-pg-app001-db001.sto1.example.com")
            .with_id(1)
            .with_primary(PrimaryHealthBuilder::new().with_replication(1).build())
            .build();
        let streaming = NodeBuilder::new("dev-pg-app001-db002.sto2.example.com")
            .with_id(2)
            .with_replica(ReplicaHealthBuilder::new().build())
            .build();
        let rebuilding = NodeBuilder::new("dev-pg-app001-db003.sto3.example.com")
            .with_id(3)
            .with_replica(ReplicaHealthBuilder::new().without_wal_receiver().build())
            .build();
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![primary, streaming, rebuilding])
            .build();

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Degraded {
                    reason: Reason::RebuildingReplica,
                    ..
                }
            ),
            "expected Degraded RebuildingReplica, got {actual:?}"
        );
    }

    #[test]
    fn test_degraded_cluster_chained_replica() {
        // db002 streams from db001 (primary); db003 streams from db002 (chained).
        let primary = NodeBuilder::new("dev-pg-app001-db001.sto1.example.com")
            .with_id(1)
            .with_primary(PrimaryHealthBuilder::new().with_replication(1).build())
            .build();
        let primary_ip = primary.ip_address.to_string();
        let r1 = NodeBuilder::new("dev-pg-app001-db002.sto2.example.com")
            .with_id(2)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_sender_host(&primary_ip)
                    .build(),
            )
            .build();
        let r1_ip = r1.ip_address.to_string();
        let r2 = NodeBuilder::new("dev-pg-app001-db003.sto3.example.com")
            .with_id(3)
            .with_replica(ReplicaHealthBuilder::new().with_sender_host(&r1_ip).build())
            .build();
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![primary, r1, r2])
            .build();

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Degraded {
                    reason: Reason::ChainedReplica,
                    ..
                }
            ),
            "expected Degraded ChainedReplica, got {actual:?}"
        );

        #[expect(clippy::wildcard_enum_match_arm, reason = "it's a test")]
        // The chained replica details (which replica, what upstream) live in the verdict.
        let chained = actual
            .cluster()
            .verdict
            .node_verdicts
            .iter()
            .find_map(|(name, v)| match v {
                NodeVerdict::ChainedReplication { upstream } => {
                    Some((name.as_str(), upstream.as_str()))
                }
                _ => None,
            });
        assert_eq!(
            chained,
            Some((
                "dev-pg-app001-db003.sto3.example.com",
                "dev-pg-app001-db002.sto2.example.com",
            )),
        );
    }
}

#[cfg(test)]
mod cluster_state_tests {
    use std::collections::HashMap;

    use super::*;
    use crate::v2::{
        analyze::split_brain::Confidence,
        cluster::Cluster,
        scan::{
            AnalyzedNode, Role,
            disk_check::{DiskCheckOutcome, DiskCheckResult},
            health_check_primary::{ArchiverStats, PgSyncSettings, PrimaryHealthCheckResult},
            health_check_replica::{LagInfo, ReplicaHealthCheckResult},
        },
        tests_common::{ClusterBuilder, NodeBuilder, PrimaryHealthBuilder, ReplicaHealthBuilder},
    };
    use chrono::Utc;

    use pretty_assertions::assert_eq;

    // Convenience functions using the shared builders
    pub fn make_primary_health(
        replication_count: usize,
        replay_lag: Option<&str>,
    ) -> PrimaryHealthCheckResult {
        let mut builder = PrimaryHealthBuilder::new().with_replication(replication_count);
        if let Some(lag) = replay_lag {
            builder = builder.with_lag(lag);
        }
        builder.build()
    }

    pub fn make_primary_health_with_config(
        replication_count: usize,
        replay_lag: Option<&str>,
        configuration: HashMap<String, String>,
    ) -> PrimaryHealthCheckResult {
        let mut builder = PrimaryHealthBuilder::new()
            .with_replication(replication_count)
            .with_config(configuration);
        if let Some(lag) = replay_lag {
            builder = builder.with_lag(lag);
        }
        builder.build()
    }

    pub fn make_replica_health() -> ReplicaHealthCheckResult {
        ReplicaHealthBuilder::new().build()
    }

    pub fn make_node(id: u32, name: &str, role: Role) -> AnalyzedNode {
        NodeBuilder::new(name).with_id(id).build_with_role(role)
    }

    pub fn make_cluster(nodes: Vec<AnalyzedNode>) -> Cluster {
        ClusterBuilder::new("dev-pg-app001")
            .with_nodes(nodes)
            .build()
    }

    #[test]
    fn test_unknown_when_all_nodes_unreachable() {
        let cluster = make_cluster(vec![
            make_node(1, "dev-pg-app001-db001.sto1.example.com", Role::Unknown),
            make_node(2, "dev-pg-app001-db002.sto2.example.com", Role::Unknown),
            make_node(3, "dev-pg-app001-db003.sto3.example.com", Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Unknown {
                    reachable_nodes: 0,
                    reason: Reason::NoNodesReachable,
                    ..
                }
            ),
            "expected Unknown NoNodesReachable, got {actual:?}"
        );
    }

    #[test]
    fn test_critical_when_only_primary_reachable_sync_on() {
        // Single primary reachable with sync_commit=on (default) - writes are blocked
        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health(0, None)),
                },
            ),
            make_node(2, "dev-pg-app001-db002.sto2.example.com", Role::Unknown),
            make_node(3, "dev-pg-app001-db003.sto3.example.com", Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::WritesBlocked,
                    ..
                }
            ),
            "expected Critical WritesBlocked, got {actual:?}"
        );
    }

    #[test]
    fn test_critical_when_no_primary_found() {
        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
            make_node(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
            make_node(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::NoPrimary,
                    ..
                }
            ),
            "expected Critical NoPrimary, got {actual:?}"
        );
    }

    #[test]
    fn test_degraded_high_replication_lag() {
        // Create a cluster with high lag (> 80MB threshold = > 5 seconds)
        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health(2, Some("00:00:10.000000"))), // 10 seconds lag
                },
            ),
            make_node(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
            make_node(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
        ]);

        let actual = classify::classify(analyze(cluster));

        // LSN diff: 48F/6957B540 - 48F/6357B540 = 0x06000000 = 100,663,296 bytes (~96MB)
        let ClusterHealth::Degraded {
            reason: Reason::HighReplicationLag,
            lag,
            ..
        } = &actual
        else {
            panic!("expected Degraded HighReplicationLag, got {actual:?}");
        };
        assert_eq!(*lag, 100_663_296);
    }

    #[test]
    fn test_healthy_with_failover_db002_is_primary() {
        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
            make_node(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health(2, Some("00:00:00.001"))),
                },
            ),
            make_node(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(&actual, ClusterHealth::Healthy { failover: true, .. }),
            "expected Healthy with failover, got {actual:?}"
        );
    }

    #[test]
    fn test_healthy_with_failover_db003_is_primary() {
        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
            make_node(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
            make_node(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health(2, Some("00:00:00.001"))),
                },
            ),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(&actual, ClusterHealth::Healthy { failover: true, .. }),
            "expected Healthy with failover, got {actual:?}"
        );
    }

    #[test]
    fn test_critical_writes_blocked_sync_commit_on_no_replicas() {
        // Scenario: Primary with sync_commit=on (default) but no replicas
        // This means writes will block waiting for quorum
        let mut config = HashMap::new();
        config.insert("synchronous_commit".to_owned(), "on".to_owned());

        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health_with_config(0, None, config)),
                },
            ),
            make_node(2, "dev-pg-app001-db002.sto2.example.com", Role::Unknown),
            make_node(3, "dev-pg-app001-db003.sto3.example.com", Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::WritesBlocked,
                    ..
                }
            ),
            "expected Critical WritesBlocked, got {actual:?}"
        );
    }

    #[test]
    fn test_critical_writes_unprotected_sync_commit_off() {
        // Scenario: Primary with sync_commit=off and no replicas (DR mode)
        // Writes succeed but no redundancy
        let mut config = HashMap::new();
        config.insert("synchronous_commit".to_owned(), "off".to_owned());

        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health_with_config(0, None, config)),
                },
            ),
            make_node(2, "dev-pg-app001-db002.sto2.example.com", Role::Unknown),
            make_node(3, "dev-pg-app001-db003.sto3.example.com", Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::WritesUnprotected,
                    ..
                }
            ),
            "expected Critical WritesUnprotected, got {actual:?}"
        );
    }

    #[test]
    fn test_critical_writes_unprotected_sync_commit_local() {
        // Scenario: Primary with sync_commit=local (equivalent to off for replication)
        let mut config = HashMap::new();
        config.insert("synchronous_commit".to_owned(), "local".to_owned());

        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health_with_config(0, None, config)),
                },
            ),
            make_node(2, "dev-pg-app001-db002.sto2.example.com", Role::Unknown),
            make_node(3, "dev-pg-app001-db003.sto3.example.com", Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::WritesUnprotected,
                    ..
                }
            ),
            "expected Critical WritesUnprotected, got {actual:?}"
        );
    }

    #[test]
    fn test_critical_writes_unprotected_empty_synchronous_standby_names() {
        // Scenario: Primary with sync_commit=remote_apply BUT synchronous_standby_names=""
        // When synchronous_standby_names is empty, PostgreSQL doesn't wait for any standby,
        // so writes proceed without blocking even though sync_commit suggests otherwise.
        // This is effectively unprotected writes (DR mode / misconfiguration).
        // See: https://postgresqlco.nf/doc/en/param/synchronous_commit/
        let mut config = HashMap::new();
        config.insert("synchronous_commit".to_owned(), "remote_apply".to_owned());
        config.insert("synchronous_standby_names".to_owned(), String::new());

        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health_with_config(0, None, config)),
                },
            ),
            make_node(2, "dev-pg-app001-db002.sto2.example.com", Role::Unknown),
            make_node(3, "dev-pg-app001-db003.sto3.example.com", Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::WritesUnprotected,
                    ..
                }
            ),
            "expected Critical WritesUnprotected, got {actual:?}"
        );
    }

    #[test]
    fn test_critical_archive_failure_and_writes_blocked_no_streaming() {
        // Scenario captured from prod machine where:
        // - Primary db003 (failover node) has archive_mode=on but archiving has
        //   never succeeded (archived_count=0, failed_count=237).
        // - synchronous_commit=remote_apply, synchronous_standby_names is set
        //   (non-empty) — sync replication is configured.
        // - pg_stat_replication is empty (no streaming replicas connected).
        // - Both replicas are reachable but report wal_receiver=None.
        //
        // Two Critical conditions coexist: ArchiveFailure (durability broken)
        // and WritesBlocked (writers hang waiting for an ack that won't come).
        // Customer-visible write hang outranks archive failure -> headline
        // Reason should be WritesBlocked. The ArchiveFailure node verdict
        // must still be present so the operator sees both findings.
        let mut config = HashMap::new();
        config.insert("synchronous_commit".to_owned(), "remote_apply".to_owned());
        config.insert(
            "synchronous_standby_names".to_owned(),
            "ANY 1 ( prod_pg_db001, prod_pg_db002 )".to_owned(),
        );
        config.insert("archive_mode".to_owned(), "on".to_owned());
        config.insert(
            "archive_command".to_owned(),
            "/usr/bin/pgbackrest --stanza=prod-pg archive-push %p".to_owned(),
        );

        let archiver = ArchiverStats {
            archived_count: 0,
            failed_count: 237,
            last_archived_wal: None,
            last_archived_time: None,
            last_failed_wal: Some("0000000B000003C0000000FC".to_owned()),
            last_failed_time: None,
        };

        let primary_health = PrimaryHealthBuilder::new()
            .with_replication(0)
            .with_config(config)
            .with_archiver(archiver)
            .build();

        let disconnected_replica = ReplicaHealthBuilder::new().without_wal_receiver().build();

        let cluster = make_cluster(vec![
            make_node(
                1,
                "prod-pg-db001.sto2.example.com",
                Role::Replica {
                    health: Box::new(disconnected_replica.clone()),
                },
            ),
            make_node(
                2,
                "prod-pg-db002.sto3.example.com",
                Role::Replica {
                    health: Box::new(disconnected_replica),
                },
            ),
            make_node(
                3,
                "prod-pg-db003.sto1.example.com",
                Role::Primary {
                    health: Box::new(primary_health),
                },
            ),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::WritesBlocked,
                    ..
                }
            ),
            "expected Critical WritesBlocked, got {actual:?}"
        );

        let verdict = &actual.cluster().verdict;

        assert_eq!(
            verdict.cluster_verdict(),
            Some(&ClusterVerdict::WritesBlocked),
        );

        #[expect(clippy::wildcard_enum_match_arm, reason = "it's a test")]
        let archive = verdict.node_verdicts().iter().find_map(|(_, v)| match v {
            NodeVerdict::ArchiveFailure {
                failed_count,
                last_wal,
                ..
            } => Some((*failed_count, last_wal.as_deref())),
            _ => None,
        });
        assert_eq!(archive, Some((237, Some("0000000B000003C0000000FC"))));
    }

    #[test]
    fn test_critical_writes_unprotected_disconnected_replicas_empty_standby_names() {
        // Scenario: Primary with sync_commit=remote_apply, synchronous_standby_names=""
        // Two replicas exist but are disconnected (wal_receiver=None).
        // This happens during DR when standby names were cleared and replicas
        // can't reconnect (e.g., broken prev-link, WAL issues).
        // Even though replicas are visible, no replication is happening.
        let mut config = HashMap::new();
        config.insert("synchronous_commit".to_owned(), "remote_apply".to_owned());
        config.insert("synchronous_standby_names".to_owned(), String::new());

        // Replica health with no wal_receiver (disconnected)
        let disconnected_replica = ReplicaHealthBuilder::new()
            .with_timeline(18)
            .without_wal_receiver()
            .with_lag(LagInfo {
                apply_lag_bytes: Some(0x0002_0000),
                last_transaction_replay_at: Some(Utc::now()),
            })
            .build();

        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health_with_config(0, None, config)),
                },
            ),
            make_node(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(disconnected_replica.clone()),
                },
            ),
            make_node(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(disconnected_replica),
                },
            ),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::WritesUnprotected,
                    ..
                }
            ),
            "expected Critical WritesUnprotected, got {actual:?}"
        );
    }

    #[test]
    fn test_critical_archive_failure_never_succeeded() {
        // Scenario: Primary with archive_mode=on but archiving has never succeeded
        // archived_count=0 with failed_count > 0 means archive command never worked
        let mut config = HashMap::new();
        config.insert("archive_mode".to_owned(), "on".to_owned());
        config.insert(
            "archive_command".to_owned(),
            "/usr/bin/pgbackrest --stanza=dev-pg-app001 archive-push %p".to_owned(),
        );

        let archiver = ArchiverStats {
            archived_count: 0,
            failed_count: 16452,
            last_archived_wal: None,
            last_archived_time: None,
            last_failed_wal: Some("000000120000058300000073".to_owned()),
            last_failed_time: None,
        };

        let primary_health = PrimaryHealthBuilder::new()
            .with_replication(2)
            .with_config(config)
            .with_archiver(archiver)
            .build();

        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(primary_health),
                },
            ),
            make_node(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
            make_node(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::ArchiveFailure,
                    ..
                }
            ),
            "expected Critical ArchiveFailure, got {actual:?}"
        );

        #[expect(clippy::wildcard_enum_match_arm, reason = "it's a test")]
        let archive = actual
            .cluster()
            .verdict
            .node_verdicts
            .iter()
            .find_map(|(_, v)| match v {
                NodeVerdict::ArchiveFailure {
                    failed_count,
                    last_wal,
                    ..
                } => Some((*failed_count, last_wal.as_deref())),
                _ => None,
            });
        assert_eq!(archive, Some((16452, Some("000000120000058300000073"))),);
    }

    #[test]
    fn test_critical_sync_commit_off_when_standby_names_empty_with_async_replicas() {
        // Mirrors the real dump: synchronous_commit=on, synchronous_standby_names="",
        // both replicas streaming with sync_state=async. Empty standby_names
        // means postgres can't actually sync — sync replication is effectively
        // disabled at the primary regardless of sync_commit value. This is a
        // misconfiguration that puts writes at risk -> Critical SyncCommitOff.
        let mut config = HashMap::new();
        config.insert("synchronous_commit".to_owned(), "on".to_owned());
        config.insert("synchronous_standby_names".to_owned(), String::new());

        let primary_health = PrimaryHealthBuilder::new()
            .with_replication(2)
            .with_config(config)
            .with_sync_state(PgSyncSettings::Async)
            .build();

        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(primary_health),
                },
            ),
            make_node(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
            make_node(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::SyncCommitOff,
                    ..
                }
            ),
            "expected Critical SyncCommitOff, got {actual:?}"
        );
    }

    #[test]
    fn test_degraded_when_one_replica_is_potential() {
        // Only one of the two replicas is in Quorum; the other is Potential.
        // Strict policy: any non-quorum replica -> Degraded.
        // The builder applies sync_state uniformly to all replicas, so we
        // override one entry post-build to get a heterogeneous shape.
        let mut primary_health = PrimaryHealthBuilder::new()
            .with_replication(2)
            .with_sync_state(PgSyncSettings::Quorum)
            .build();
        primary_health.replication[1].sync_state = PgSyncSettings::Potential;

        let cluster = make_cluster(vec![
            make_node(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(primary_health),
                },
            ),
            make_node(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
            make_node(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ),
        ]);

        let actual = classify::classify(analyze(cluster));
        assert!(
            matches!(
                actual,
                ClusterHealth::Degraded {
                    reason: Reason::NotInQuorum,
                    ..
                }
            ),
            "expected Degraded NotInQuorum, got {actual:?}"
        );
    }

    #[test]
    fn analyze_pipeline_wires_split_brain_into_cluster_verdict() {
        // Integration check: two primaries with equal timelines, one replica streaming
        // from db002. Verifies analyze() routes through resolve_split_brain and surfaces
        // a populated ClusterVerdict::SplitBrain — regression guard for the wiring,
        // not the resolution logic (covered by split_brain unit tests).
        use std::net::Ipv4Addr;

        use crate::v2::analyze::split_brain::{
            ReplicationLink, SplitBrainFinding, SplitBrainInfo, SplitBrainResolution,
        };

        let ip_db1 = Ipv4Addr::new(127, 1, 12, 151);
        let ip_db2 = Ipv4Addr::new(127, 2, 12, 151);

        let db1 = NodeBuilder::new("dev-pg-app001-db001.sto1.example.com")
            .with_id(1)
            .with_ip(ip_db1)
            .with_primary(PrimaryHealthBuilder::new().with_timeline(13).build())
            .build();
        let db2 = NodeBuilder::new("dev-pg-app001-db002.sto2.example.com")
            .with_id(2)
            .with_ip(ip_db2)
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_timeline(13)
                    .with_followers(&["dev_pg_app001_db003"])
                    // db002's own list names the other two nodes; the builder
                    // default is db001's.
                    .with_synchronous_standby_names(
                        "ANY 1 ( dev_pg_app001_db001, dev_pg_app001_db003 )",
                    )
                    .build(),
            )
            .build();
        let db3 = NodeBuilder::new("dev-pg-app001-db003.sto3.example.com")
            .with_id(3)
            .with_replica(
                crate::v2::tests_common::ReplicaHealthBuilder::new()
                    .with_timeline(13)
                    .with_sender_host(&ip_db2.to_string())
                    .build(),
            )
            .build();
        let cluster = make_cluster(vec![db1, db2, db3]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::SplitBrain,
                    ..
                }
            ),
            "expected Critical SplitBrain, got {actual:?}"
        );

        let verdict = &actual.cluster().verdict;
        assert_eq!(
            verdict.cluster_verdict(),
            Some(&ClusterVerdict::SplitBrain(SplitBrainInfo {
                true_primary: "dev-pg-app001-db002.sto2.example.com".to_owned(),
                stale_primaries: vec!["dev-pg-app001-db001.sto1.example.com".to_owned()],
                resolution: SplitBrainResolution::ReplicaFollowing {
                    replicas_following_true: vec![
                        "dev-pg-app001-db003.sto3.example.com".to_owned(),
                    ],
                },
                confidence: Confidence::BestEffort,
                findings: vec![
                    SplitBrainFinding::BidirectionalFlushingConfirmed(ReplicationLink::new(
                        "dev-pg-app001-db002.sto2.example.com",
                        "dev-pg-app001-db003.sto3.example.com",
                    )),
                    // db001 has no live follower among its fleet-shaped standby
                    // names (the builder default), so its quorum is unsatisfied.
                    SplitBrainFinding::PrimaryQuorumUnsatisfied {
                        primary: "dev-pg-app001-db001.sto1.example.com".to_owned(),
                        required: 1,
                        observed: 0,
                    },
                ],
            })),
        );
    }

    #[test]
    fn c_b_capture_resolves_lower_timeline_has_quorum() {
        use crate::v2::analyze::split_brain::{
            ReplicationLink, SplitBrainFinding, SplitBrainInfo, SplitBrainResolution,
        };
        use crate::v2::tests_common::split_brain::c_b_lower_timeline_has_quorum;

        let actual = analyze(c_b_lower_timeline_has_quorum());

        assert_eq!(
            actual.verdict.cluster_verdict(),
            Some(&ClusterVerdict::SplitBrain(SplitBrainInfo {
                true_primary: "dev-pg-app002-db001.sto1.example.com".to_owned(),
                stale_primaries: vec!["dev-pg-app002-db002.sto2.example.com".to_owned()],
                resolution: SplitBrainResolution::LowerTimelineHasQuorum {
                    true_primary_timeline: 10,
                    stale_timeline: 11,
                    replicas_following_true: vec![
                        "dev-pg-app002-db003.sto3.example.com".to_owned(),
                    ],
                    fork_lsn: Some("747/A2FFFC18".to_owned()),
                },
                confidence: Confidence::BestEffort,
                findings: vec![
                    SplitBrainFinding::BidirectionalFlushingConfirmed(ReplicationLink::new(
                        "dev-pg-app002-db001.sto1.example.com",
                        "dev-pg-app002-db003.sto3.example.com",
                    )),
                    SplitBrainFinding::PrimaryQuorumUnsatisfied {
                        primary: "dev-pg-app002-db002.sto2.example.com".to_owned(),
                        required: 1,
                        observed: 0,
                    },
                ],
            })),
        );
    }

    #[test]
    fn c_b_capture_renders_keep_lower_timeline_fence_higher() {
        use crate::v2::tests_common::split_brain::c_b_lower_timeline_has_quorum;

        let health = classify::classify(analyze(c_b_lower_timeline_has_quorum()));
        let table = crate::v2::writer::render_for_tests(&health);

        assert!(
            table.contains("CRITICAL dev-pg-app002"),
            "table was:\n{table}"
        );
        assert!(
            table.contains("db001@sto1\u{b9}\u{2070} vs db002@sto2\u{b9}\u{b9}"),
            "table was:\n{table}"
        );
        assert!(
            table.contains("db003@sto3->db001@sto1"),
            "table was:\n{table}"
        );
        assert!(
            table.contains(
                "SplitBrain: keep db001@sto1 (lower TL=10, has quorum), \
                 fence db002@sto2 (TL=11, quorum unsatisfied)"
            ),
            "table was:\n{table}"
        );
    }

    #[test]
    fn c_a_capture_resolves_both() {
        use crate::v2::analyze::split_brain::{
            ReplicationLink, SplitBrainFinding, SplitBrainInfo, SplitBrainResolution,
        };
        use crate::v2::tests_common::split_brain::c_a_both;

        let actual = analyze(c_a_both());

        assert_eq!(
            actual.verdict.cluster_verdict(),
            Some(&ClusterVerdict::SplitBrain(SplitBrainInfo {
                true_primary: "dev-pg-app003-db002.sto3.example.com".to_owned(),
                stale_primaries: vec!["dev-pg-app003-db001.sto2.example.com".to_owned()],
                resolution: SplitBrainResolution::Both {
                    true_primary_timeline: 11,
                    stale_timeline: 10,
                    replicas_following_true: vec![
                        "dev-pg-app003-db003.sto1.example.com".to_owned(),
                    ],
                    fork_lsn: Some("5C0/8E0000A0".to_owned()),
                },
                confidence: Confidence::BestEffort,
                findings: vec![
                    SplitBrainFinding::BidirectionalFlushingConfirmed(ReplicationLink::new(
                        "dev-pg-app003-db002.sto3.example.com",
                        "dev-pg-app003-db003.sto1.example.com",
                    )),
                    SplitBrainFinding::PrimaryQuorumUnsatisfied {
                        primary: "dev-pg-app003-db001.sto2.example.com".to_owned(),
                        required: 1,
                        observed: 0,
                    },
                ],
            })),
        );
    }

    #[test]
    fn c_a_capture_renders_demote_zombie() {
        use crate::v2::tests_common::split_brain::c_a_both;

        let health = classify::classify(analyze(c_a_both()));
        let table = crate::v2::writer::render_for_tests(&health);

        assert!(
            table.contains("CRITICAL dev-pg-app003"),
            "table was:\n{table}"
        );
        assert!(
            table.contains("db002@sto3\u{b9}\u{b9} vs db001@sto2\u{b9}\u{2070}"),
            "table was:\n{table}"
        );
        assert!(
            table.contains("db003@sto1->db002@sto3"),
            "table was:\n{table}"
        );
        assert!(
            table.contains(
                "SplitBrain: keep db002@sto3 (TL=11, has quorum), \
                 demote db001@sto2 (TL=10, quorum unsatisfied)"
            ),
            "table was:\n{table}"
        );
    }

    fn make_node_with_disk(
        id: u32,
        name: &str,
        role: Role,
        disk: Option<DiskCheckOutcome>,
    ) -> AnalyzedNode {
        let mut n = NodeBuilder::new(name).with_id(id).build_with_role(role);
        n.disk_check = disk;
        n
    }

    pub fn checked(io: u32, fs: u32, blk: u32) -> DiskCheckOutcome {
        DiskCheckOutcome::Checked(DiskCheckResult {
            io_errors: io,
            filesystem_errors: fs,
            block_errors: blk,
            sample_messages: vec![],
        })
    }

    #[test]
    fn disk_healthy_cluster_with_io_errors_becomes_degraded() {
        let cluster = make_cluster(vec![
            make_node_with_disk(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health(2, None)),
                },
                Some(checked(2, 0, 1)),
            ),
            make_node_with_disk(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                Some(checked(0, 0, 0)),
            ),
            make_node_with_disk(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                Some(checked(0, 0, 0)),
            ),
        ]);

        let health = classify::classify(analyze(cluster));
        assert!(
            matches!(
                &health,
                ClusterHealth::Degraded {
                    reason: Reason::DiskIoErrors,
                    ..
                }
            ),
            "expected Degraded DiskIoErrors, got {health:?}"
        );
        assert!(
            health
                .cluster()
                .verdict
                .node_verdicts
                .iter()
                .any(|(_, v)| { matches!(v, NodeVerdict::DiskIoErrors { io: 2, block: 1 }) })
        );
    }

    #[test]
    fn disk_healthy_cluster_with_filesystem_errors_becomes_critical() {
        let cluster = make_cluster(vec![
            make_node_with_disk(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health(2, None)),
                },
                Some(checked(0, 3, 0)),
            ),
            make_node_with_disk(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                Some(checked(0, 0, 0)),
            ),
            make_node_with_disk(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                Some(checked(0, 0, 0)),
            ),
        ]);

        let health = classify::classify(analyze(cluster));
        assert!(
            matches!(
                &health,
                ClusterHealth::Critical {
                    reason: Reason::FilesystemErrors,
                    ..
                }
            ),
            "expected Critical FilesystemErrors, got {health:?}"
        );
        assert!(
            health
                .cluster()
                .verdict
                .node_verdicts
                .iter()
                .any(|(_, v)| { matches!(v, NodeVerdict::FilesystemErrors { count: 3 }) })
        );
    }

    #[test]
    fn disk_degraded_cluster_with_filesystem_errors_upgrades_to_critical() {
        // Cluster is already Degraded (one replica down) + filesystem errors -> Critical
        let cluster = make_cluster(vec![
            make_node_with_disk(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health(1, None)),
                },
                Some(checked(0, 2, 0)),
            ),
            make_node_with_disk(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                Some(checked(0, 0, 0)),
            ),
            make_node_with_disk(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Unknown,
                None,
            ),
        ]);

        let health = classify::classify(analyze(cluster));
        assert!(
            matches!(
                &health,
                ClusterHealth::Critical {
                    reason: Reason::FilesystemErrors,
                    ..
                }
            ),
            "expected Critical FilesystemErrors, got {health:?}"
        );
        assert!(
            health
                .cluster()
                .verdict
                .node_verdicts
                .iter()
                .any(|(_, v)| { matches!(v, NodeVerdict::FilesystemErrors { count: 2 }) })
        );
    }

    #[test]
    fn disk_degraded_cluster_with_only_io_errors_stays_degraded_with_pg_reason() {
        // Cluster is already Degraded (one replica down) + only io errors -> still Degraded (pg reason)
        let cluster = make_cluster(vec![
            make_node_with_disk(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health(1, None)),
                },
                Some(checked(5, 0, 2)),
            ),
            make_node_with_disk(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                Some(checked(0, 0, 0)),
            ),
            make_node_with_disk(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Unknown,
                None,
            ),
        ]);

        let health = classify::classify(analyze(cluster));
        assert!(
            matches!(
                &health,
                ClusterHealth::Degraded {
                    reason: Reason::ReducedRedundancy,
                    ..
                }
            ),
            "expected Degraded ReducedRedundancy (pg reason preserved), got {health:?}"
        );
    }

    #[test]
    fn disk_critical_cluster_pg_reason_is_preserved() {
        // Cluster is already Critical (no primary) -> filesystem errors don't change the reason
        let cluster = make_cluster(vec![
            make_node_with_disk(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                Some(checked(0, 5, 0)),
            ),
            make_node_with_disk(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                Some(checked(0, 0, 0)),
            ),
            make_node_with_disk(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                Some(checked(0, 0, 0)),
            ),
        ]);

        let health = classify::classify(analyze(cluster));
        assert!(
            matches!(
                &health,
                ClusterHealth::Critical {
                    reason: Reason::NoPrimary,
                    ..
                }
            ),
            "expected Critical NoPrimary (pg reason preserved), got {health:?}"
        );
    }

    #[test]
    fn disk_failed_outcome_does_not_affect_verdict() {
        use crate::v2::scan::disk_check::DiskCheckOutcome;
        let cluster = make_cluster(vec![
            make_node_with_disk(
                1,
                "dev-pg-app001-db001.sto1.example.com",
                Role::Primary {
                    health: Box::new(make_primary_health(2, None)),
                },
                Some(DiskCheckOutcome::Failed {
                    reason: "SSH timeout".to_owned(),
                }),
            ),
            make_node_with_disk(
                2,
                "dev-pg-app001-db002.sto2.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                None,
            ),
            make_node_with_disk(
                3,
                "dev-pg-app001-db003.sto3.example.com",
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
                None,
            ),
        ]);

        let health = classify::classify(analyze(cluster));
        assert!(
            matches!(&health, ClusterHealth::Healthy { .. }),
            "expected Healthy (failed disk check ignored), got {health:?}"
        );
    }

    const DB001: &str = "dev-pg-app001-db001.sto1.example.com";
    const DB002: &str = "dev-pg-app001-db002.sto2.example.com";
    const DB003: &str = "dev-pg-app001-db003.sto3.example.com";

    /// A node that answered `pg_is_in_recovery()` and then failed its health query.
    fn make_failed_node(id: u32, name: &str, role: Role, cause: DbErrorKind) -> AnalyzedNode {
        let mut node = make_node(id, name, role);
        node.errors = vec![cause];
        node
    }

    fn healthy_primary(id: u32, name: &str, replication_count: usize) -> AnalyzedNode {
        make_node(
            id,
            name,
            Role::Primary {
                health: Box::new(make_primary_health(replication_count, None)),
            },
        )
    }

    fn healthy_replica(id: u32, name: &str) -> AnalyzedNode {
        make_node(
            id,
            name,
            Role::Replica {
                health: Box::new(make_replica_health()),
            },
        )
    }

    fn split_brain_info(health: &ClusterHealth) -> &SplitBrainInfo {
        let ClusterHealth::Critical {
            cluster,
            reason: Reason::SplitBrain,
        } = health
        else {
            panic!("expected Critical SplitBrain, got {health:?}");
        };
        let Some(ClusterVerdict::SplitBrain(info)) = cluster.verdict.cluster_verdict() else {
            panic!("expected a SplitBrain cluster verdict, got {health:?}");
        };
        info
    }

    #[test]
    fn unknown_primary_beside_healthy_primary_is_refused_split_brain() {
        let cluster = make_cluster(vec![
            healthy_primary(1, DB001, 1),
            make_failed_node(2, DB002, Role::UnknownPrimary, DbErrorKind::QueryFailed),
            healthy_replica(3, DB003),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(
            split_brain_info(&actual),
            &SplitBrainInfo {
                true_primary: DB001.to_owned(),
                stale_primaries: vec![DB002.to_owned()],
                resolution: SplitBrainResolution::Indeterminate,
                confidence: Confidence::Refuse,
                findings: vec![SplitBrainFinding::PrimaryHealthUnavailable {
                    node: DB002.to_owned(),
                    cause: Some(DbErrorKind::QueryFailed),
                }],
            }
        );
    }

    #[test]
    fn unknown_primary_beside_two_healthy_primaries_is_refused_split_brain() {
        let cluster = make_cluster(vec![
            make_failed_node(3, DB003, Role::UnknownPrimary, DbErrorKind::InvalidResponse),
            healthy_primary(2, DB002, 0),
            healthy_primary(1, DB001, 0),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(
            split_brain_info(&actual),
            &SplitBrainInfo {
                true_primary: DB001.to_owned(),
                stale_primaries: vec![DB002.to_owned(), DB003.to_owned()],
                resolution: SplitBrainResolution::Indeterminate,
                confidence: Confidence::Refuse,
                findings: vec![SplitBrainFinding::PrimaryHealthUnavailable {
                    node: DB003.to_owned(),
                    cause: Some(DbErrorKind::InvalidResponse),
                }],
            }
        );
    }

    #[test]
    fn two_unknown_primaries_are_refused_split_brain_naming_both() {
        let cluster = make_cluster(vec![
            make_failed_node(2, DB002, Role::UnknownPrimary, DbErrorKind::QueryFailed),
            make_failed_node(1, DB001, Role::UnknownPrimary, DbErrorKind::InvalidResponse),
            make_failed_node(3, DB003, Role::UnknownReplica, DbErrorKind::QueryFailed),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(
            split_brain_info(&actual),
            &SplitBrainInfo {
                true_primary: DB001.to_owned(),
                stale_primaries: vec![DB002.to_owned()],
                resolution: SplitBrainResolution::Indeterminate,
                confidence: Confidence::Refuse,
                findings: vec![
                    SplitBrainFinding::PrimaryHealthUnavailable {
                        node: DB001.to_owned(),
                        cause: Some(DbErrorKind::InvalidResponse),
                    },
                    SplitBrainFinding::PrimaryHealthUnavailable {
                        node: DB002.to_owned(),
                        cause: Some(DbErrorKind::QueryFailed),
                    },
                ],
            }
        );
    }

    #[test]
    fn two_healthy_primaries_resolve_through_the_resolver_unchanged() {
        let db001 = healthy_primary(1, DB001, 0);
        let db002 = healthy_primary(2, DB002, 0);
        let db003 = healthy_replica(3, DB003);
        let expected = resolve_split_brain(&[&db001, &db002], &[&db003]);
        let cluster = make_cluster(vec![db001.clone(), db002.clone(), db003.clone()]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(split_brain_info(&actual), &expected);
    }

    #[test]
    fn two_healthy_primaries_with_a_follower_resolve_through_the_resolver_unchanged() {
        let db001 = healthy_primary(1, DB001, 0);
        let db002 = make_node(
            2,
            DB002,
            Role::Primary {
                health: Box::new(
                    PrimaryHealthBuilder::new()
                        .with_followers(&["dev_pg_app001_db003"])
                        .with_synchronous_standby_names(
                            "ANY 1 ( dev_pg_app001_db001, dev_pg_app001_db003 )",
                        )
                        .build(),
                ),
            },
        );
        let db003 = make_node(
            3,
            DB003,
            Role::Replica {
                health: Box::new(
                    ReplicaHealthBuilder::new()
                        .with_sender_host(&db002.ip_address.to_string())
                        .build(),
                ),
            },
        );
        let expected = resolve_split_brain(&[&db001, &db002], &[&db003]);
        let cluster = make_cluster(vec![db001.clone(), db002.clone(), db003.clone()]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(
            expected.resolution,
            SplitBrainResolution::ReplicaFollowing {
                replicas_following_true: vec![DB003.to_owned()],
            }
        );
        assert_eq!(split_brain_info(&actual), &expected);
    }

    #[test]
    fn unknown_replica_in_otherwise_healthy_cluster_is_degraded() {
        // The primary lists both followers as streaming, so the verdict also
        // shows that the primary's view does not excuse a failed health check.
        let cluster = make_cluster(vec![
            healthy_primary(1, DB001, 2),
            healthy_replica(2, DB002),
            make_failed_node(3, DB003, Role::UnknownReplica, DbErrorKind::InvalidResponse),
        ]);

        let actual = classify::classify(analyze(cluster));

        let ClusterHealth::Degraded {
            cluster,
            reason: Reason::ReducedRedundancy,
            ..
        } = &actual
        else {
            panic!("expected Degraded ReducedRedundancy, got {actual:?}");
        };
        assert_eq!(
            cluster.verdict.node_verdicts(),
            &[(
                DB003.to_owned(),
                NodeVerdict::HealthCheckFailed {
                    cause: Some(DbErrorKind::InvalidResponse)
                }
            )]
        );
    }

    #[test]
    fn lone_unknown_primary_with_replicas_is_primary_health_check_failed() {
        let cluster = make_cluster(vec![
            make_failed_node(1, DB001, Role::UnknownPrimary, DbErrorKind::QueryFailed),
            healthy_replica(2, DB002),
            healthy_replica(3, DB003),
        ]);

        let actual = classify::classify(analyze(cluster));

        let ClusterHealth::Unknown {
            cluster,
            reachable_nodes: 3,
            reason: Reason::PrimaryHealthCheckFailed,
        } = &actual
        else {
            panic!("expected Unknown PrimaryHealthCheckFailed with 3 reachable, got {actual:?}");
        };
        assert_eq!(
            cluster.verdict.cluster_verdict(),
            Some(&ClusterVerdict::PrimaryHealthCheckFailed {
                node: DB001.to_owned(),
                cause: Some(DbErrorKind::QueryFailed),
            })
        );
    }

    #[test]
    fn all_nodes_failing_health_checks_count_as_reachable() {
        let cluster = make_cluster(vec![
            make_failed_node(1, DB001, Role::UnknownPrimary, DbErrorKind::QueryFailed),
            make_failed_node(2, DB002, Role::UnknownReplica, DbErrorKind::QueryFailed),
            make_failed_node(3, DB003, Role::UnknownReplica, DbErrorKind::QueryFailed),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Unknown {
                    reachable_nodes: 3,
                    reason: Reason::PrimaryHealthCheckFailed,
                    ..
                }
            ),
            "expected Unknown PrimaryHealthCheckFailed with 3 reachable, got {actual:?}"
        );
    }

    #[test]
    fn lone_unknown_primary_beside_unreachable_nodes_counts_one_reachable() {
        let cluster = make_cluster(vec![
            make_failed_node(1, DB001, Role::UnknownPrimary, DbErrorKind::QueryFailed),
            make_node(2, DB002, Role::Unknown),
            make_node(3, DB003, Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Unknown {
                    reachable_nodes: 1,
                    reason: Reason::PrimaryHealthCheckFailed,
                    ..
                }
            ),
            "expected Unknown PrimaryHealthCheckFailed with 1 reachable, got {actual:?}"
        );
    }

    #[test]
    fn only_unknown_replicas_is_no_primary() {
        let cluster = make_cluster(vec![
            make_failed_node(1, DB001, Role::UnknownReplica, DbErrorKind::QueryFailed),
            make_failed_node(2, DB002, Role::UnknownReplica, DbErrorKind::QueryFailed),
            make_node(3, DB003, Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::NoPrimary,
                    ..
                }
            ),
            "expected Critical NoPrimary, got {actual:?}"
        );
    }

    fn unknown_primary(id: u32, name: &str) -> AnalyzedNode {
        make_failed_node(id, name, Role::UnknownPrimary, DbErrorKind::QueryFailed)
    }

    fn unknown_replica(id: u32, name: &str) -> AnalyzedNode {
        make_failed_node(id, name, Role::UnknownReplica, DbErrorKind::QueryFailed)
    }

    const DB004: &str = "dev-pg-app001-db004.sto1.example.com";

    fn refused_split_brain_candidates(health: &ClusterHealth) -> Vec<&str> {
        let info = split_brain_info(health);
        assert_eq!(info.confidence, Confidence::Refuse);
        std::iter::once(&info.true_primary)
            .chain(&info.stale_primaries)
            .map(String::as_str)
            .collect()
    }

    #[test]
    fn two_nodes_primary_and_unknown_primary_is_refused_split_brain() {
        let cluster = make_cluster(vec![
            healthy_primary(1, DB001, 0),
            unknown_primary(2, DB002),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(refused_split_brain_candidates(&actual), vec![DB001, DB002]);
        assert_eq!(
            split_brain_info(&actual).findings,
            vec![
                SplitBrainFinding::UnexpectedNodeCount { node_count: 2 },
                SplitBrainFinding::PrimaryHealthUnavailable {
                    node: DB002.to_owned(),
                    cause: Some(DbErrorKind::QueryFailed),
                },
            ]
        );
    }

    #[test]
    fn two_nodes_unknown_primary_and_replica_is_primary_health_check_failed() {
        let cluster = make_cluster(vec![unknown_primary(1, DB001), healthy_replica(2, DB002)]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Unknown {
                    reachable_nodes: 2,
                    reason: Reason::PrimaryHealthCheckFailed,
                    ..
                }
            ),
            "expected Unknown PrimaryHealthCheckFailed with 2 reachable, got {actual:?}"
        );
    }

    #[test]
    fn single_unknown_replica_is_no_primary() {
        let cluster = make_cluster(vec![unknown_replica(1, DB001)]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::NoPrimary,
                    ..
                }
            ),
            "expected Critical NoPrimary, got {actual:?}"
        );
    }

    #[test]
    fn four_nodes_primary_and_three_unknown_primaries_is_refused_split_brain() {
        let cluster = make_cluster(vec![
            healthy_primary(1, DB001, 0),
            unknown_primary(2, DB002),
            unknown_primary(3, DB003),
            unknown_primary(4, DB004),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(
            refused_split_brain_candidates(&actual),
            vec![DB001, DB002, DB003, DB004]
        );
        let findings = &split_brain_info(&actual).findings;
        assert_eq!(
            findings.first(),
            Some(&SplitBrainFinding::UnexpectedNodeCount { node_count: 4 })
        );
        assert_eq!(findings.len(), 4);
    }

    #[test]
    fn four_nodes_unknown_primary_and_three_replicas_is_primary_health_check_failed() {
        let cluster = make_cluster(vec![
            unknown_primary(1, DB001),
            healthy_replica(2, DB002),
            healthy_replica(3, DB003),
            healthy_replica(4, DB004),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Unknown {
                    reachable_nodes: 4,
                    reason: Reason::PrimaryHealthCheckFailed,
                    ..
                }
            ),
            "expected Unknown PrimaryHealthCheckFailed with 4 reachable, got {actual:?}"
        );
    }

    #[test]
    fn empty_cluster_is_no_nodes_reachable() {
        let actual = classify::classify(analyze(make_cluster(vec![])));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Unknown {
                    reachable_nodes: 0,
                    reason: Reason::NoNodesReachable,
                    ..
                }
            ),
            "expected Unknown NoNodesReachable with 0 reachable, got {actual:?}"
        );
    }

    fn unexpected_topology_node_count(health: &ClusterHealth) -> usize {
        let ClusterHealth::Unknown {
            cluster,
            reason: Reason::UnexpectedTopology,
            ..
        } = health
        else {
            panic!("expected Unknown UnexpectedTopology, got {health:?}");
        };
        let Some(ClusterVerdict::UnexpectedTopology { node_count }) =
            cluster.verdict.cluster_verdict()
        else {
            panic!("expected an UnexpectedTopology cluster verdict, got {health:?}");
        };
        *node_count
    }

    #[test]
    fn two_nodes_primary_and_replica_is_unexpected_topology() {
        let cluster = make_cluster(vec![
            healthy_primary(1, DB001, 1),
            healthy_replica(2, DB002),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(unexpected_topology_node_count(&actual), 2);
        assert_eq!(actual.cluster().verdict.node_verdicts(), &[]);
    }

    #[test]
    fn single_primary_is_unexpected_topology() {
        let cluster = make_cluster(vec![healthy_primary(1, DB001, 0)]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(unexpected_topology_node_count(&actual), 1);
    }

    #[test]
    fn four_nodes_primary_and_three_replicas_is_unexpected_topology() {
        let cluster = make_cluster(vec![
            healthy_primary(1, DB001, 3),
            healthy_replica(2, DB002),
            healthy_replica(3, DB003),
            healthy_replica(4, DB004),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(unexpected_topology_node_count(&actual), 4);
    }

    #[test]
    fn four_nodes_primary_two_replicas_and_unreachable_node_is_unexpected_topology() {
        let cluster = make_cluster(vec![
            healthy_primary(1, DB001, 2),
            healthy_replica(2, DB002),
            healthy_replica(3, DB003),
            make_node(4, DB004, Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(unexpected_topology_node_count(&actual), 4);
    }

    /// The verdict for a split brain the resolver was not asked to resolve.
    fn refused_for_node_count(node_count: usize, candidates: &[&str]) -> SplitBrainInfo {
        SplitBrainInfo {
            true_primary: candidates[0].to_owned(),
            stale_primaries: candidates[1..].iter().map(|c| (*c).to_owned()).collect(),
            resolution: SplitBrainResolution::Indeterminate,
            confidence: Confidence::Refuse,
            findings: vec![SplitBrainFinding::UnexpectedNodeCount { node_count }],
        }
    }

    fn primary_on_timeline(id: u32, name: &str, timeline: i32, follower: &str) -> AnalyzedNode {
        make_node(
            id,
            name,
            Role::Primary {
                health: Box::new(
                    PrimaryHealthBuilder::new()
                        .with_timeline(timeline)
                        .with_followers(&[follower])
                        .build(),
                ),
            },
        )
    }

    fn replica_following(id: u32, name: &str, upstream: &AnalyzedNode) -> AnalyzedNode {
        make_node(
            id,
            name,
            Role::Replica {
                health: Box::new(
                    ReplicaHealthBuilder::new()
                        .with_sender_host(&upstream.ip_address.to_string())
                        .build(),
                ),
            },
        )
    }

    #[test]
    fn two_nodes_two_primaries_is_refused_split_brain() {
        let cluster = make_cluster(vec![
            healthy_primary(1, DB001, 0),
            healthy_primary(2, DB002, 0),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(
            split_brain_info(&actual),
            &refused_for_node_count(2, &[DB001, DB002])
        );
    }

    #[test]
    fn two_nodes_two_replicas_is_no_primary() {
        let cluster = make_cluster(vec![healthy_replica(1, DB001), healthy_replica(2, DB002)]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Critical {
                    reason: Reason::NoPrimary,
                    ..
                }
            ),
            "expected Critical NoPrimary, got {actual:?}"
        );
    }

    #[rstest::rstest]
    #[case::different_timelines(10, 11)]
    #[case::equal_timelines(10, 10)]
    fn four_nodes_with_a_follower_on_each_primary_is_refused_split_brain(
        #[case] db001_timeline: i32,
        #[case] db002_timeline: i32,
    ) {
        let db001 = primary_on_timeline(1, DB001, db001_timeline, "dev_pg_app001_db003");
        let db002 = primary_on_timeline(2, DB002, db002_timeline, "dev_pg_app001_db004");
        let db003 = replica_following(3, DB003, &db001);
        let db004 = replica_following(4, DB004, &db002);
        let cluster = make_cluster(vec![db001, db002, db003, db004]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(
            split_brain_info(&actual),
            &refused_for_node_count(4, &[DB001, DB002])
        );
        let table = crate::v2::writer::render_for_tests(&actual);
        assert!(
            table.contains("REFUSE/SplitBrain: 4 nodes, expected 3; cannot resolve"),
            "table was:\n{table}"
        );
    }

    #[test]
    fn four_nodes_three_primaries_on_three_timelines_is_refused_naming_all_three() {
        let db001 = primary_on_timeline(1, DB001, 10, "dev_pg_app001_db004");
        let db004 = replica_following(4, DB004, &db001);
        let cluster = make_cluster(vec![
            make_node(
                3,
                DB003,
                Role::Primary {
                    health: Box::new(PrimaryHealthBuilder::new().with_timeline(12).build()),
                },
            ),
            make_node(
                2,
                DB002,
                Role::Primary {
                    health: Box::new(PrimaryHealthBuilder::new().with_timeline(11).build()),
                },
            ),
            db001,
            db004,
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(
            split_brain_info(&actual),
            &refused_for_node_count(4, &[DB001, DB002, DB003])
        );
    }

    #[test]
    fn four_nodes_primary_and_unknown_primary_is_refused_with_both_findings() {
        let cluster = make_cluster(vec![
            healthy_primary(1, DB001, 2),
            unknown_primary(2, DB002),
            healthy_replica(3, DB003),
            healthy_replica(4, DB004),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert_eq!(
            split_brain_info(&actual),
            &SplitBrainInfo {
                findings: vec![
                    SplitBrainFinding::UnexpectedNodeCount { node_count: 4 },
                    SplitBrainFinding::PrimaryHealthUnavailable {
                        node: DB002.to_owned(),
                        cause: Some(DbErrorKind::QueryFailed),
                    },
                ],
                ..refused_for_node_count(4, &[DB001, DB002])
            }
        );
        let table = crate::v2::writer::render_for_tests(&actual);
        assert!(
            table.contains(
                "REFUSE/SplitBrain: 4 nodes, expected 3; \
                 primary health check failed on db002@sto2 (query failed); cannot resolve"
            ),
            "table was:\n{table}"
        );
    }

    #[test]
    fn two_unreachable_nodes_is_no_nodes_reachable() {
        let cluster = make_cluster(vec![
            make_node(1, DB001, Role::Unknown),
            make_node(2, DB002, Role::Unknown),
        ]);

        let actual = classify::classify(analyze(cluster));

        assert!(
            matches!(
                &actual,
                ClusterHealth::Unknown {
                    reason: Reason::NoNodesReachable,
                    ..
                }
            ),
            "expected Unknown NoNodesReachable, got {actual:?}"
        );
    }

    #[test]
    fn three_nodes_never_yield_unexpected_topology() {
        let roles = || {
            vec![
                Role::Unknown,
                Role::UnknownPrimary,
                Role::UnknownReplica,
                Role::Primary {
                    health: Box::new(make_primary_health(2, None)),
                },
                Role::Replica {
                    health: Box::new(make_replica_health()),
                },
            ]
        };

        for first in roles() {
            for second in roles() {
                for third in roles() {
                    let cluster = make_cluster(vec![
                        make_node(1, DB001, first.clone()),
                        make_node(2, DB002, second.clone()),
                        make_node(3, DB003, third),
                    ]);

                    let actual = classify::classify(analyze(cluster));

                    assert!(
                        !matches!(
                            actual.cluster().verdict.cluster_verdict(),
                            Some(ClusterVerdict::UnexpectedTopology { .. })
                        ),
                        "3-node cluster yielded UnexpectedTopology: {actual:?}"
                    );
                }
            }
        }
    }
}
