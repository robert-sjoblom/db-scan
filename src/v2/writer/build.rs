use std::collections::BTreeMap;

use crate::{
    errors::DbErrorKind,
    v2::{
        analyze::{
            AnalyzedCluster, ClusterHealth, ClusterVerdict, Confidence, NodeVerdict, Reason,
            SplitBrainFinding, SplitBrainInfo, SplitBrainResolution, candidates_in_name_order,
            fleet_application_name,
        },
        cluster::EXPECTED_NODE_COUNT,
        scan::{
            AnalyzedNode,
            disk_check::DiskCheckOutcome,
            health_check_primary::{ReplicationConnection, ReplicationState},
        },
    },
};

use super::view::{
    ClusterView, NodeView, PrimaryView, ReasonView, ReplicaView, ReplicasView, Status,
};

pub(crate) fn build_cluster_view(health: &ClusterHealth) -> ClusterView {
    match health {
        ClusterHealth::Healthy { failover, cluster } => {
            let show_tl = timelines_differ(&cluster.cluster.nodes);
            let primary = build_primary_view(cluster, show_tl);
            let replicas =
                build_replicas_view(cluster.cluster.primary(), &cluster.cluster.nodes, show_tl);
            ClusterView {
                status: Status::Healthy,
                name: cluster.name().to_owned(),
                primary,
                replicas,
                lag_bytes: None,
                disk: "-".to_owned(),
                reason: ReasonView {
                    short: if *failover {
                        "Failover".to_owned()
                    } else {
                        "-".to_owned()
                    },
                    details_json: "{}".to_owned(),
                },
                failover: *failover,
            }
        }
        ClusterHealth::Degraded {
            lag,
            cluster,
            reason,
        } => {
            let show_tl = timelines_differ(&cluster.cluster.nodes);
            let primary = build_primary_view(cluster, show_tl);
            let replicas =
                build_replicas_view(cluster.cluster.primary(), &cluster.cluster.nodes, show_tl);
            let reason_view = build_reason_view(*reason, cluster);
            let disk = extract_disk_info(cluster);
            let failover = cluster.verdict.has_failover();
            log_degraded(cluster.name(), &reason_view.short, *lag);
            ClusterView {
                status: Status::Degraded,
                name: cluster.name().to_owned(),
                primary,
                replicas,
                lag_bytes: Some(*lag),
                disk,
                reason: reason_view,
                failover,
            }
        }
        ClusterHealth::Critical { cluster, reason } => {
            let (primary, replicas) = build_primary_replicas_for_critical(cluster, *reason);
            let reason_view = build_reason_view(*reason, cluster);
            let disk = extract_disk_info(cluster);
            log_critical(cluster, *reason, &reason_view.short);
            ClusterView {
                status: Status::Critical,
                name: cluster.name().to_owned(),
                primary,
                replicas,
                lag_bytes: None,
                disk,
                reason: reason_view,
                failover: false,
            }
        }
        ClusterHealth::Unknown {
            cluster,
            reachable_nodes,
            reason,
        } => {
            let reason_view = build_reason_view(*reason, cluster);
            let disk = extract_disk_info(cluster);
            tracing::warn!(
                cluster = %cluster.name(),
                reachable_nodes = reachable_nodes,
                reason = %reason_view.short,
                "cluster state unknown"
            );
            ClusterView {
                status: Status::Unknown,
                name: cluster.name().to_owned(),
                primary: PrimaryView::Dash,
                replicas: ReplicasView::Unknown {
                    reachable: *reachable_nodes,
                    nodes: cluster.cluster.nodes.len(),
                },
                lag_bytes: None,
                disk,
                reason: reason_view,
                failover: false,
            }
        }
    }
}

fn build_primary_view(cluster: &AnalyzedCluster, show_tl: bool) -> PrimaryView {
    match cluster.cluster.primary() {
        None => PrimaryView::None,
        Some(node) => {
            let tl = if show_tl {
                node.role.as_primary().map(|h| h.timeline_id)
            } else {
                None
            };
            PrimaryView::Single(NodeView {
                display: extract_db_number(&node.node_name),
                timeline: tl,
            })
        }
    }
}

fn build_replicas_view(
    primary: Option<&AnalyzedNode>,
    nodes: &[AnalyzedNode],
    show_tl: bool,
) -> ReplicasView {
    let Some(primary_health) = primary.and_then(|p| p.role.as_primary()) else {
        return ReplicasView::None;
    };

    if primary_health.replication.is_empty() {
        return ReplicasView::None;
    }

    let grouped = group_connections_by_identity(&primary_health.replication);
    let replicas: Vec<ReplicaView> = grouped
        .into_iter()
        .map(|((app_name, _), conns)| {
            let normalized = normalize_application_name(&app_name);
            let tl = if show_tl {
                find_replica_timeline(&app_name, nodes)
            } else {
                None
            };
            ReplicaView {
                node: NodeView {
                    display: normalized,
                    timeline: tl,
                },
                conn_count: conns.len(),
            }
        })
        .collect();

    if replicas.is_empty() {
        ReplicasView::None
    } else {
        ReplicasView::List(replicas)
    }
}

fn build_primary_replicas_for_critical(
    cluster: &AnalyzedCluster,
    reason: Reason,
) -> (PrimaryView, ReplicasView) {
    match reason {
        Reason::NoPrimary => (PrimaryView::None, ReplicasView::None),
        Reason::SplitBrain => {
            let Some(ClusterVerdict::SplitBrain(info)) = cluster.verdict.cluster_verdict() else {
                unreachable!("Reason::SplitBrain implies ClusterVerdict::SplitBrain");
            };
            split_brain_views(info, &cluster.cluster.nodes)
        }
        Reason::WritesBlocked | Reason::WritesUnprotected => {
            let show_tl = timelines_differ(&cluster.cluster.nodes);
            let primary = build_primary_view(cluster, show_tl);
            (primary, ReplicasView::None)
        }
        Reason::ReducedRedundancy
        | Reason::HighReplicationLag
        | Reason::RebuildingReplica
        | Reason::ChainedReplica
        | Reason::NotInQuorum
        | Reason::ArchiveFailure
        | Reason::ArchiveLagging
        | Reason::ArchivingDisabled
        | Reason::SyncCommitOff
        | Reason::NoNodesReachable
        | Reason::UnexpectedTopology
        | Reason::PrimaryHealthCheckFailed
        | Reason::DiskIoErrors
        | Reason::FilesystemErrors => {
            let show_tl = timelines_differ(&cluster.cluster.nodes);
            let primary = build_primary_view(cluster, show_tl);
            let replicas =
                build_replicas_view(cluster.cluster.primary(), &cluster.cluster.nodes, show_tl);
            (primary, replicas)
        }
    }
}

/// PRIMARY and REPLICAS for a split brain. With no primary designated both name
/// the nodes involved without attributing the role to any of them.
fn split_brain_views(info: &SplitBrainInfo, nodes: &[AnalyzedNode]) -> (PrimaryView, ReplicasView) {
    let show_tl = timelines_differ(nodes);
    let node_view = |name: &str| NodeView {
        display: extract_db_number(name),
        timeline: show_tl.then(|| find_node_timeline(name, nodes)).flatten(),
    };
    let primary = if info.designates_primary() {
        PrimaryView::SplitBrain {
            true_primary: node_view(&info.true_primary),
            stale: info
                .stale_primaries
                .iter()
                .map(|stale| node_view(stale))
                .collect(),
        }
    } else {
        PrimaryView::SplitBrainUndesignated(
            info.candidates()
                .into_iter()
                .map(|candidate| node_view(candidate))
                .collect(),
        )
    };
    (primary, build_split_brain_replicas(info))
}

fn build_split_brain_replicas(info: &SplitBrainInfo) -> ReplicasView {
    match &info.resolution {
        SplitBrainResolution::ReplicaFollowing {
            replicas_following_true,
        }
        | SplitBrainResolution::Both {
            replicas_following_true,
            ..
        }
        | SplitBrainResolution::LowerTimelineHasQuorum {
            replicas_following_true,
            ..
        } => {
            let replica_view = |replica: &String| NodeView {
                display: extract_db_number(replica),
                timeline: None,
            };
            if replicas_following_true.is_empty() {
                ReplicasView::None
            } else if info.designates_primary() {
                let true_primary_display = extract_db_number(&info.true_primary);
                ReplicasView::SplitBrainFollowing(
                    replicas_following_true
                        .iter()
                        .map(|replica| {
                            (
                                replica_view(replica),
                                NodeView {
                                    display: true_primary_display.clone(),
                                    timeline: None,
                                },
                            )
                        })
                        .collect(),
                )
            } else {
                ReplicasView::SplitBrainUndesignated(
                    replicas_following_true.iter().map(replica_view).collect(),
                )
            }
        }
        SplitBrainResolution::HigherTimeline { .. } | SplitBrainResolution::Indeterminate => {
            ReplicasView::None
        }
    }
}

fn build_reason_view(reason: Reason, cluster: &AnalyzedCluster) -> ReasonView {
    let (short, details_json) = format_reason(reason, cluster);
    let node_count = cluster.cluster.nodes.len();
    // These verdicts outrank UnexpectedTopology, and the node the cluster is
    // missing may be the very one that would have changed them.
    let outranks_topology = matches!(
        reason,
        Reason::NoPrimary | Reason::PrimaryHealthCheckFailed | Reason::NoNodesReachable
    );
    if !outranks_topology || node_count == EXPECTED_NODE_COUNT {
        return ReasonView {
            short,
            details_json,
        };
    }

    let mut details = match serde_json::from_str(&details_json) {
        Ok(serde_json::Value::Object(map)) => map,
        Ok(_) | Err(_) => serde_json::Map::new(),
    };
    details.insert("node_count".to_owned(), node_count.into());
    details.insert("expected_node_count".to_owned(), EXPECTED_NODE_COUNT.into());
    ReasonView {
        short: format!("{short} ({})", node_count_phrase(node_count)),
        details_json: serde_json::Value::Object(details).to_string(),
    }
}

/// `2 nodes, expected 3`, shared by every reason that reports the node count.
fn node_count_phrase(node_count: usize) -> String {
    let unit = if node_count == 1 { "node" } else { "nodes" };
    format!("{node_count} {unit}, expected {EXPECTED_NODE_COUNT}")
}

fn log_degraded(cluster: &str, reason: &str, lag: u64) {
    tracing::warn!(
        cluster = %cluster,
        reason = %reason,
        lag_bytes = lag,
        "cluster degraded"
    );
}

/// Fields of the `SPLIT BRAIN DETECTED` event; a `None` field is left out of it.
/// A result that designates no primary names `candidates` and neither role.
#[derive(Debug, PartialEq, Eq)]
struct SplitBrainEvent<'a> {
    true_primary: Option<&'a str>,
    stale_primaries: Option<&'a [String]>,
    candidates: Option<Vec<&'a String>>,
    resolution: &'static str,
    resolution_detail: Option<&'a SplitBrainResolution>,
    confidence: Confidence,
}

fn split_brain_event(info: &SplitBrainInfo) -> SplitBrainEvent<'_> {
    let designated = info.designates_primary();
    SplitBrainEvent {
        true_primary: designated.then_some(info.true_primary.as_str()),
        stale_primaries: designated.then_some(info.stale_primaries.as_slice()),
        candidates: (!designated).then(|| info.candidates()),
        resolution: info.resolution.variant_name(),
        resolution_detail: designated.then_some(&info.resolution),
        confidence: info.confidence,
    }
}

fn log_critical(cluster: &AnalyzedCluster, reason: Reason, reason_str: &str) {
    let name = cluster.name();
    match reason {
        Reason::SplitBrain => {
            let Some(ClusterVerdict::SplitBrain(info)) = cluster.verdict.cluster_verdict() else {
                unreachable!("Reason::SplitBrain implies ClusterVerdict::SplitBrain");
            };
            let event = split_brain_event(info);
            tracing::error!(
                cluster = %name,
                reason = %reason_str,
                true_primary = event.true_primary.map(tracing::field::display),
                stale_primaries = event.stale_primaries.map(tracing::field::debug),
                candidates = event.candidates.as_ref().map(tracing::field::debug),
                resolution = event.resolution,
                resolution_detail = event.resolution_detail.map(tracing::field::debug),
                confidence = ?event.confidence,
                "SPLIT BRAIN DETECTED"
            );
        }
        Reason::WritesBlocked => {
            tracing::error!(
                cluster = %name,
                reason = %reason_str,
                "writes blocked - no sync replicas available"
            );
        }
        Reason::WritesUnprotected => {
            tracing::error!(
                cluster = %name,
                reason = %reason_str,
                "writes unprotected - no replication redundancy"
            );
        }
        Reason::NoPrimary => {
            tracing::error!(
                cluster = %name,
                reason = %reason_str,
                "no primary found in cluster"
            );
        }
        Reason::ReducedRedundancy
        | Reason::HighReplicationLag
        | Reason::RebuildingReplica
        | Reason::ChainedReplica
        | Reason::NotInQuorum
        | Reason::ArchiveFailure
        | Reason::ArchiveLagging
        | Reason::ArchivingDisabled
        | Reason::SyncCommitOff
        | Reason::NoNodesReachable
        | Reason::UnexpectedTopology
        | Reason::PrimaryHealthCheckFailed
        | Reason::DiskIoErrors
        | Reason::FilesystemErrors => {
            tracing::error!(
                cluster = %name,
                reason = %reason_str,
                "cluster critical"
            );
        }
    }
}

fn timelines_differ(nodes: &[AnalyzedNode]) -> bool {
    let mut seen: Option<i32> = None;
    for node in nodes {
        let tl = match &node.role {
            crate::v2::scan::Role::Primary { health } => Some(health.timeline_id),
            crate::v2::scan::Role::Replica { health } => Some(health.timeline_id),
            crate::v2::scan::Role::Unknown
            | crate::v2::scan::Role::UnknownPrimary
            | crate::v2::scan::Role::UnknownReplica => None,
        };
        if let Some(tl) = tl {
            match seen {
                None => seen = Some(tl),
                Some(prev) if prev != tl => return true,
                _ => {}
            }
        }
    }
    false
}

fn find_replica_timeline(app_name: &str, nodes: &[AnalyzedNode]) -> Option<i32> {
    let normalized = normalize_application_name(app_name);
    nodes
        .iter()
        .find(|n| {
            n.node_name
                .split('-')
                .find(|p| p.starts_with("db"))
                .and_then(|p| p.split('.').next())
                == Some(normalized.as_str())
        })
        .and_then(|n| match &n.role {
            crate::v2::scan::Role::Replica { health } => Some(health.timeline_id),
            crate::v2::scan::Role::Unknown
            | crate::v2::scan::Role::UnknownPrimary
            | crate::v2::scan::Role::UnknownReplica
            | crate::v2::scan::Role::Primary { .. } => None,
        })
}

fn find_node_timeline(node_name: &str, nodes: &[AnalyzedNode]) -> Option<i32> {
    nodes
        .iter()
        .find(|n| n.node_name == node_name)
        .and_then(|n| match &n.role {
            crate::v2::scan::Role::Primary { health } => Some(health.timeline_id),
            crate::v2::scan::Role::Replica { health } => Some(health.timeline_id),
            crate::v2::scan::Role::Unknown
            | crate::v2::scan::Role::UnknownPrimary
            | crate::v2::scan::Role::UnknownReplica => None,
        })
}

fn extract_db_number(node_name: &str) -> String {
    // Node naming: env-pg-appXXX-dbYYY.zone.example.com
    let Some(db_part) = node_name.split('-').find(|p| p.starts_with("db")) else {
        return node_name.to_owned();
    };

    let mut parts = db_part.splitn(3, '.');
    match (parts.next(), parts.next()) {
        (Some(db_num), Some(zone)) => format!("{}@{}", db_num, zone),
        (Some(db_num), None) => db_num.to_owned(),
        _ => node_name.to_owned(),
    }
}

fn normalize_application_name(app_name: &str) -> String {
    // Application names are like: dev_pg_app001_db002
    if let Some(db_part) = app_name.split('_').next_back()
        && db_part.starts_with("db")
    {
        return db_part.to_owned();
    }
    app_name.to_owned()
}

fn extract_disk_info(cluster: &AnalyzedCluster) -> String {
    let mut total_io = 0_u32;
    let mut total_fs = 0_u32;
    let mut total_block = 0_u32;
    let mut checked = 0;
    let mut failed = 0;

    for node in &cluster.cluster.nodes {
        match &node.disk_check {
            Some(DiskCheckOutcome::Checked(result)) => {
                checked += 1;
                total_io += result.io_errors;
                total_fs += result.filesystem_errors;
                total_block += result.block_errors;
            }
            Some(DiskCheckOutcome::Failed { .. }) => {
                failed += 1;
            }
            None => {}
        }
    }

    if checked == 0 && failed == 0 {
        return "-".to_owned();
    }

    let total_errors = total_io + total_fs + total_block;

    if failed > 0 && checked == 0 {
        return format!("check failed ({})", failed);
    }

    if total_errors == 0 {
        return "ok".to_owned();
    }

    let mut parts = Vec::new();
    if total_io > 0 {
        parts.push(format!("{}io", total_io));
    }
    if total_fs > 0 {
        parts.push(format!("{}fs", total_fs));
    }
    if total_block > 0 {
        parts.push(format!("{}blk", total_block));
    }

    parts.join(",")
}

#[expect(
    clippy::too_many_lines,
    reason = "one match arm per Reason variant; splitting would just trade size for indirection"
)]
fn format_reason(reason: Reason, cluster: &AnalyzedCluster) -> (String, String) {
    let verdict = &cluster.verdict;
    match reason {
        Reason::ReducedRedundancy => {
            let unreachable: Vec<(&str, Option<DbErrorKind>)> = verdict
                .node_verdicts()
                .iter()
                .filter_map(|(name, v)| {
                    if let NodeVerdict::Unreachable { cause } = v {
                        Some((name.as_str(), *cause))
                    } else {
                        None
                    }
                })
                .collect();
            // Answered the connection, then failed the health check: worded apart
            // from the unreachable nodes so the operator knows the host is up.
            let health_check_failed: Vec<(&str, Option<DbErrorKind>)> = verdict
                .node_verdicts()
                .iter()
                .filter_map(|(name, v)| {
                    if let NodeVerdict::HealthCheckFailed { cause } = v {
                        Some((name.as_str(), *cause))
                    } else {
                        None
                    }
                })
                .collect();
            if unreachable.is_empty() && health_check_failed.is_empty() {
                return ("ReducedRedundancy".to_owned(), "{}".to_owned());
            }
            let nodes: Vec<String> = unreachable
                .iter()
                .map(|(name, cause)| match cause {
                    Some(cause) => format!("{} {cause}", extract_db_number(name)),
                    None => extract_db_number(name),
                })
                .chain(health_check_failed.iter().map(|(name, cause)| match cause {
                    Some(cause) => {
                        format!("{} health check failed ({cause})", extract_db_number(name))
                    }
                    None => format!("{} health check failed", extract_db_number(name)),
                }))
                .collect();
            let short = format!("ReducedRedundancy: {}", nodes.join(", "));
            let node_list = |entries: &[(&str, Option<DbErrorKind>)]| {
                serde_json::Value::from(
                    entries
                        .iter()
                        .map(|(node, cause)| serde_json::json!({ "node": node, "cause": cause }))
                        .collect::<Vec<_>>(),
                )
            };
            let mut details = serde_json::Map::new();
            if !unreachable.is_empty() {
                details.insert("unreachable".to_owned(), node_list(&unreachable));
            }
            if !health_check_failed.is_empty() {
                details.insert(
                    "health_check_failed".to_owned(),
                    node_list(&health_check_failed),
                );
            }
            (short, serde_json::Value::Object(details).to_string())
        }
        Reason::HighReplicationLag => ("HighReplicationLag".to_owned(), "{}".to_owned()),
        Reason::RebuildingReplica => ("RebuildingReplica".to_owned(), "{}".to_owned()),
        Reason::ChainedReplica => {
            // Find the first ChainedReplication entry; data lives in the verdict.
            let chained = verdict.node_verdicts().iter().find_map(|(name, v)| {
                if let NodeVerdict::ChainedReplication { upstream } = v {
                    Some((name.as_str(), upstream.as_str()))
                } else {
                    None
                }
            });
            let Some((chained_replica, upstream_replica)) = chained else {
                return ("ChainedReplica".to_owned(), "{}".to_owned());
            };
            let short = format!(
                "ChainedReplica: {}->{}",
                extract_db_number(chained_replica),
                extract_db_number(upstream_replica)
            );
            let details = serde_json::json!({
                "chained_replica": chained_replica,
                "upstream_replica": upstream_replica
            })
            .to_string();
            (short, details)
        }
        Reason::NotInQuorum => {
            let replicas: Vec<&str> = verdict
                .node_verdicts()
                .iter()
                .filter_map(|(name, v)| {
                    matches!(v, NodeVerdict::NotInQuorum).then_some(name.as_str())
                })
                .collect();
            let short = format!("NotInQuorum: {}", replicas.join(", "));
            let details = serde_json::json!({ "replicas": replicas }).to_string();
            (short, details)
        }
        Reason::NoPrimary => ("NoPrimary".to_owned(), "{}".to_owned()),
        Reason::SplitBrain => {
            let Some(ClusterVerdict::SplitBrain(info)) = verdict.cluster_verdict() else {
                return ("SplitBrain".to_owned(), "{}".to_owned());
            };
            split_brain_reason(info, &cluster.cluster.nodes)
        }
        Reason::WritesBlocked => ("WritesBlocked".to_owned(), "{}".to_owned()),
        Reason::WritesUnprotected => ("WritesUnprotected".to_owned(), "{}".to_owned()),
        Reason::ArchiveFailure => {
            let archive = verdict.node_verdicts().iter().find_map(|(_, v)| {
                if let NodeVerdict::ArchiveFailure {
                    failed_count,
                    last_wal,
                    last_failed_at,
                } = v
                {
                    Some((*failed_count, last_wal.as_deref(), *last_failed_at))
                } else {
                    None
                }
            });
            let Some((failed_count, last_failed_wal, last_failed_at)) = archive else {
                return ("ArchiveFailure".to_owned(), "{}".to_owned());
            };
            let short = match last_failed_at {
                Some(ts) => format!(
                    "ArchiveFailure: {failed_count} failures (last {})",
                    ts.format("%Y-%m-%d %H:%M UTC")
                ),
                None => format!("ArchiveFailure: {failed_count} failures"),
            };
            let details = serde_json::json!({
                "failed_count": failed_count,
                "last_failed_wal": last_failed_wal,
                "last_failed_at": last_failed_at,
            })
            .to_string();
            (short, details)
        }
        Reason::ArchiveLagging => {
            let archive = verdict.node_verdicts().iter().find_map(|(_, v)| {
                if let NodeVerdict::ArchiveLagging {
                    failed_count,
                    last_wal,
                    last_failed_at,
                    last_archived_at,
                } = v
                {
                    Some((
                        *failed_count,
                        last_wal.as_deref(),
                        *last_failed_at,
                        *last_archived_at,
                    ))
                } else {
                    None
                }
            });
            let Some((failed_count, last_failed_wal, last_failed_at, last_archived_at)) = archive
            else {
                return ("ArchiveLagging".to_owned(), "{}".to_owned());
            };
            let short = match last_failed_at {
                Some(ts) => format!(
                    "ArchiveLagging: {failed_count} failures (last {})",
                    ts.format("%Y-%m-%d %H:%M UTC")
                ),
                None => format!("ArchiveLagging: {failed_count} failures"),
            };
            let details = serde_json::json!({
                "failed_count": failed_count,
                "last_failed_wal": last_failed_wal,
                "last_failed_at": last_failed_at,
                "last_archived_at": last_archived_at,
            })
            .to_string();
            (short, details)
        }
        Reason::ArchivingDisabled => ("ArchivingDisabled".to_owned(), "{}".to_owned()),
        Reason::SyncCommitOff => ("SyncCommitOff".to_owned(), "{}".to_owned()),
        Reason::NoNodesReachable => ("NoNodesReachable".to_owned(), "{}".to_owned()),
        Reason::UnexpectedTopology => {
            let Some(ClusterVerdict::UnexpectedTopology { node_count }) = verdict.cluster_verdict()
            else {
                return ("UnexpectedTopology".to_owned(), "{}".to_owned());
            };
            let short = format!("UnexpectedTopology: {}", node_count_phrase(*node_count));
            let details = serde_json::json!({
                "node_count": node_count,
                "expected_node_count": EXPECTED_NODE_COUNT,
            })
            .to_string();
            (short, details)
        }
        Reason::PrimaryHealthCheckFailed => {
            let Some(ClusterVerdict::PrimaryHealthCheckFailed { node, cause }) =
                verdict.cluster_verdict()
            else {
                return ("PrimaryHealthCheckFailed".to_owned(), "{}".to_owned());
            };
            let short = format!(
                "PrimaryHealthCheckFailed: {}",
                node_with_cause(node, *cause)
            );
            let details = serde_json::json!({ "node": node, "cause": cause }).to_string();
            (short, details)
        }
        Reason::DiskIoErrors => {
            let entry = verdict.node_verdicts().iter().find_map(|(name, v)| {
                if let NodeVerdict::DiskIoErrors { io, block } = v {
                    Some((name.as_str(), *io, *block))
                } else {
                    None
                }
            });
            let Some((node, io_errors, block_errors)) = entry else {
                return ("DiskIoErrors".to_owned(), "{}".to_owned());
            };
            let short = format!(
                "disk I/O errors on {} (io={}, blk={})",
                extract_db_number(node),
                io_errors,
                block_errors
            );
            (short, "{}".to_owned())
        }
        Reason::FilesystemErrors => {
            let entry = verdict.node_verdicts().iter().find_map(|(name, v)| {
                if let NodeVerdict::FilesystemErrors { count } = v {
                    Some((name.as_str(), *count))
                } else {
                    None
                }
            });
            let Some((node, count)) = entry else {
                return ("FilesystemErrors".to_owned(), "{}".to_owned());
            };
            let short = format!(
                "filesystem errors on {} ({})",
                extract_db_number(node),
                count
            );
            (short, "{}".to_owned())
        }
    }
}

/// Short string and details JSON for a split-brain verdict, per ADR-002 §4.
///
/// Every finding is serialized into the details JSON; only the sanity gates and
/// the resolution reach the operator-facing short string.
///
/// `nodes` are the cluster's nodes, used to show a `pg_stat_replication` client
/// by its node name when its `application_name` belongs to one.
fn split_brain_reason(info: &SplitBrainInfo, nodes: &[AnalyzedNode]) -> (String, String) {
    let short = match info.confidence {
        Confidence::Refuse => format_refuse(info, nodes),
        Confidence::Conflicting => format!("CONFLICTING/{}", format_resolution(info, nodes)),
        Confidence::BestEffort => format_resolution(info, nodes),
    };
    (short, split_brain_details(info))
}

/// `SplitBrainInfo` with the label withheld: the same keys in the same order,
/// plus `candidates` in name order.
#[derive(serde::Serialize)]
struct UndesignatedSplitBrain<'a> {
    true_primary: Option<&'a str>,
    stale_primaries: [&'a str; 0],
    candidates: Vec<&'a String>,
    resolution: &'a SplitBrainResolution,
    confidence: Confidence,
    findings: &'a [SplitBrainFinding],
}

fn split_brain_details(info: &SplitBrainInfo) -> String {
    let details = if info.designates_primary() {
        serde_json::to_string(info)
    } else {
        // Every field is named so that a new one fails to compile here.
        let SplitBrainInfo {
            true_primary,
            stale_primaries,
            resolution,
            confidence,
            findings,
        } = info;
        serde_json::to_string(&UndesignatedSplitBrain {
            true_primary: None,
            stale_primaries: [],
            candidates: candidates_in_name_order(true_primary, stale_primaries),
            resolution,
            confidence: *confidence,
            findings,
        })
    };
    details.unwrap_or_else(|_| "{}".to_owned())
}

/// Names the sanity gate that failed or, with every gate passed, the replication
/// evidence the resolver refused on. The resolution text is suppressed so an
/// operator cannot act on a winner pick the resolver refuses to stand behind.
fn format_refuse(info: &SplitBrainInfo, nodes: &[AnalyzedNode]) -> String {
    let gate = info
        .findings
        .iter()
        .find_map(|finding| match finding {
            SplitBrainFinding::SystemIdentifierMismatch { nodes } => {
                Some(format!("system_identifier mismatch ({})", nodes.join(", ")))
            }
            SplitBrainFinding::SynchronousCommitWeakened { primary, value } => {
                Some(format!("synchronous_commit={} on {}", value, primary))
            }
            SplitBrainFinding::SyncQuorumDisabled { primary } => Some(format!(
                "synchronous_standby_names empty/unparseable on {}",
                primary
            )),
            SplitBrainFinding::PrimaryHealthUnavailable { .. } => {
                Some(format_primary_health_unavailable(info))
            }
            SplitBrainFinding::TooManyPrimaries { primaries } => Some(format!(
                "{} primaries ({}); cannot resolve",
                primaries.len(),
                primaries
                    .iter()
                    .map(|primary| extract_db_number(primary))
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
            SplitBrainFinding::UnexpectedNodeCount { node_count } => {
                let count = node_count_phrase(*node_count);
                Some(if unread_primaries(info).is_empty() {
                    format!("{count}; cannot resolve")
                } else {
                    format!("{count}; {}", format_primary_health_unavailable(info))
                })
            }
            SplitBrainFinding::ReplicaWalReceiverStale { .. }
            | SplitBrainFinding::PrimaryDoesNotSeeReplica(_)
            | SplitBrainFinding::BidirectionalFlushingConfirmed(_)
            | SplitBrainFinding::ReplicaInCatchup(_)
            | SplitBrainFinding::PrimaryQuorumUnsatisfied { .. }
            | SplitBrainFinding::DivergentReplicaWal { .. }
            | SplitBrainFinding::ReplicaStreamingFromUnknownSender { .. }
            | SplitBrainFinding::PrimaryReportsUnconfirmedReplica { .. }
            | SplitBrainFinding::ReplicaForkPositionUnknown { .. } => None,
        })
        .or_else(|| {
            let evidence = unconfirmed_replication_evidence(info, nodes);
            (!evidence.is_empty()).then(|| format!("{}; cannot resolve", evidence.join("; ")))
        })
        .unwrap_or_else(|| "sanity gate failed".to_owned());

    format!("REFUSE/SplitBrain: {}", gate)
}

/// One clause per finding that reports replication no gated follower accounts
/// for, in the order found. Empty means no replica was observed streaming by its
/// own `wal_receiver` and no candidate primary reports a client that may be live.
fn unconfirmed_replication_evidence(info: &SplitBrainInfo, nodes: &[AnalyzedNode]) -> Vec<String> {
    info.findings
        .iter()
        .filter_map(|finding| match finding {
            SplitBrainFinding::PrimaryDoesNotSeeReplica(link) => {
                let primary = extract_db_number(&link.primary);
                Some(format!(
                    "{} streaming from {primary}, unconfirmed by {primary}",
                    extract_db_number(&link.replica)
                ))
            }
            SplitBrainFinding::ReplicaStreamingFromUnknownSender {
                replica,
                sender_host,
                sender_port,
                ..
            } => Some(format!(
                "{} streaming from unrecognized sender {sender_host}:{sender_port}",
                extract_db_number(replica)
            )),
            SplitBrainFinding::PrimaryReportsUnconfirmedReplica {
                primary,
                application_name,
                client_addr,
                state,
            } => {
                let client = replication_client(application_name, client_addr.as_deref(), nodes);
                let state = match state {
                    ReplicationState::Streaming => "streaming".to_owned(),
                    ReplicationState::Startup
                    | ReplicationState::Catchup
                    | ReplicationState::Backup
                    | ReplicationState::Stopping
                    | ReplicationState::Unknown => format!("in state {state}"),
                };
                Some(format!(
                    "{} reports {client} {state}, unconfirmed from the replica side",
                    extract_db_number(primary)
                ))
            }
            SplitBrainFinding::DivergentReplicaWal {
                replica_node,
                replica_received_tli,
                replica_flushed_lsn,
                fork_tli,
                fork_lsn,
            } => Some(format!(
                "{} holds WAL up to {replica_flushed_lsn} on TL={replica_received_tli}, past \
                 the fork at {fork_lsn}; acknowledged writes may exist only on TL={fork_tli}",
                extract_db_number(replica_node)
            )),
            SplitBrainFinding::ReplicaForkPositionUnknown {
                replica,
                received_tli,
                higher_timeline_primary,
                fork_lsn,
            } => {
                let replica = extract_db_number(replica);
                Some(match fork_lsn {
                    None => format!(
                        "{replica} received TL={received_tli}; {} history has no fork from \
                         TL={received_tli}",
                        extract_db_number(higher_timeline_primary)
                    ),
                    Some(fork_lsn) => format!(
                        "{replica} received TL={received_tli}; its position against the fork \
                         at {fork_lsn} is unreadable"
                    ),
                })
            }
            SplitBrainFinding::SystemIdentifierMismatch { .. }
            | SplitBrainFinding::SynchronousCommitWeakened { .. }
            | SplitBrainFinding::SyncQuorumDisabled { .. }
            | SplitBrainFinding::ReplicaWalReceiverStale { .. }
            | SplitBrainFinding::BidirectionalFlushingConfirmed(_)
            | SplitBrainFinding::ReplicaInCatchup(_)
            | SplitBrainFinding::PrimaryQuorumUnsatisfied { .. }
            | SplitBrainFinding::PrimaryHealthUnavailable { .. }
            | SplitBrainFinding::UnexpectedNodeCount { .. }
            | SplitBrainFinding::TooManyPrimaries { .. } => None,
        })
        .collect()
}

/// A `pg_stat_replication` client: the cluster node whose fleet application name
/// the row carries, or the raw `application_name` for any other client.
fn replication_client(
    application_name: &str,
    client_addr: Option<&str>,
    nodes: &[AnalyzedNode],
) -> String {
    let node = nodes.iter().find(|n| {
        !application_name.is_empty() && fleet_application_name(&n.node_name) == application_name
    });
    match (node, application_name, client_addr) {
        (Some(node), _, _) => extract_db_number(&node.node_name),
        (None, "", Some(addr)) => format!("an unnamed client at {addr}"),
        (None, "", None) => "an unnamed client".to_owned(),
        (None, name, _) => format!("client '{name}'"),
    }
}

/// Names every candidate primary whose health check failed; one unread
/// candidate is enough to leave the split brain unresolved.
fn format_primary_health_unavailable(info: &SplitBrainInfo) -> String {
    format!(
        "primary health check failed on {}; cannot resolve",
        unread_primaries(info).join(", ")
    )
}

fn unread_primaries(info: &SplitBrainInfo) -> Vec<String> {
    info.findings
        .iter()
        .filter_map(|finding| {
            if let SplitBrainFinding::PrimaryHealthUnavailable { node, cause } = finding {
                Some(node_with_cause(node, *cause))
            } else {
                None
            }
        })
        .collect()
}

/// `db002@sto2 (query failed)`, or the bare display name when no cause was recorded.
fn node_with_cause(node: &str, cause: Option<DbErrorKind>) -> String {
    match cause {
        Some(cause) => format!("{} ({cause})", extract_db_number(node)),
        None => extract_db_number(node),
    }
}

/// The variant-to-action mapping from ADR-002 §4: name the action.
fn format_resolution(info: &SplitBrainInfo, nodes: &[AnalyzedNode]) -> String {
    let true_primary = extract_db_number(&info.true_primary);
    let true_quorum = quorum_clause(info, &info.true_primary);
    // A resolution carries one stale timeline, which describes a lone stale node.
    // Several stale nodes each show only a timeline they reported themselves.
    let lone_stale = info.stale_primaries.len() == 1;
    let stale_with = |stale_timeline: Option<i32>| {
        info.stale_primaries
            .iter()
            .map(|stale| {
                let name = extract_db_number(stale);
                let quorum = quorum_clause(info, stale);
                let timeline = stale_timeline.and_then(|tl| {
                    find_node_timeline(stale, nodes).or_else(|| lone_stale.then_some(tl))
                });
                match timeline {
                    Some(tl) => format!("{name} (TL={tl}, {quorum})"),
                    None => format!("{name} ({quorum})"),
                }
            })
            .collect::<Vec<_>>()
            .join(", ")
    };

    match &info.resolution {
        SplitBrainResolution::Both {
            true_primary_timeline,
            stale_timeline,
            ..
        } => format!(
            "SplitBrain: keep {true_primary} (TL={true_primary_timeline}, {true_quorum}), \
             demote {}",
            stale_with(Some(*stale_timeline))
        ),
        SplitBrainResolution::LowerTimelineHasQuorum {
            true_primary_timeline,
            stale_timeline,
            ..
        } => format!(
            "SplitBrain: keep {true_primary} (lower TL={true_primary_timeline}, {true_quorum}), \
             fence {}",
            stale_with(Some(*stale_timeline))
        ),
        SplitBrainResolution::HigherTimeline {
            true_primary_timeline,
            stale_timeline,
            ..
        } => {
            let evidence = unconfirmed_replication_evidence(info, nodes);
            let replicas = if evidence.is_empty() {
                "no replica observed streaming".to_owned()
            } else {
                evidence.join("; ")
            };
            format!(
                "SplitBrain: keep {true_primary} (TL={true_primary_timeline}, {true_quorum}), \
                 demote {}; {replicas}",
                stale_with(Some(*stale_timeline))
            )
        }
        SplitBrainResolution::ReplicaFollowing { .. } => format!(
            "SplitBrain: keep {true_primary} ({true_quorum}), demote {}; same TL",
            stale_with(None)
        ),
        SplitBrainResolution::Indeterminate => {
            "SplitBrain: cannot determine true primary (insufficient evidence)".to_owned()
        }
    }
}

/// A missing finding means the quorum was satisfied: the §2 gates guarantee every
/// candidate primary's `synchronous_standby_names` parsed and the derivation ran for it.
fn quorum_clause(info: &SplitBrainInfo, node: &str) -> &'static str {
    let unsatisfied = info.findings.iter().any(|finding| {
        matches!(
            finding,
            SplitBrainFinding::PrimaryQuorumUnsatisfied { primary, .. } if primary == node
        )
    });
    if unsatisfied {
        "quorum unsatisfied"
    } else {
        "has quorum"
    }
}

type ConnectionKey = (String, Option<String>);

fn group_connections_by_identity(
    replication: &[ReplicationConnection],
) -> BTreeMap<ConnectionKey, Vec<&ReplicationConnection>> {
    let mut grouped: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for conn in replication {
        let key = (conn.application_name.clone(), conn.client_addr.clone());
        grouped.entry(key).or_default().push(conn);
    }
    grouped
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::{
        errors::DbErrorKind,
        v2::{
            analyze::{Confidence, ReplicationLink, SplitBrainFinding, analyze_cluster},
            cluster::Cluster,
            scan::{Role, health_check_primary::ReplicationState},
            tests_common::{
                ClusterBuilder, NodeBuilder, PrimaryHealthBuilder, ReplicaHealthBuilder,
            },
            writer::view::RenderMode,
        },
    };

    use super::*;

    /// db001 primary streaming to db002; db003 failed its connection with `cause`.
    fn cluster_with_db003_down(cause: Option<DbErrorKind>) -> Cluster {
        let primary = NodeBuilder::new("dev-pg-app001-db001.sto1.example.com")
            .with_id(1)
            .with_primary(PrimaryHealthBuilder::new().with_replication(1).build())
            .build();
        let replica = NodeBuilder::new("dev-pg-app001-db002.sto2.example.com")
            .with_id(2)
            .with_replica(ReplicaHealthBuilder::new().build())
            .build();
        let mut down = NodeBuilder::new("dev-pg-app001-db003.sto3.example.com")
            .with_id(3)
            .with_unknown()
            .build();
        down.errors = cause.into_iter().collect();
        ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![primary, replica, down])
            .build()
    }

    #[test]
    fn reduced_redundancy_short_names_node_and_cause() {
        let health = analyze_cluster(cluster_with_db003_down(Some(DbErrorKind::StartingUp)));

        let view = build_cluster_view(&health);

        assert_eq!(
            view.reason.short,
            "ReducedRedundancy: db003@sto3 starting up"
        );
    }

    #[test]
    fn reduced_redundancy_short_names_node_without_cause() {
        let health = analyze_cluster(cluster_with_db003_down(None));

        let view = build_cluster_view(&health);

        assert_eq!(view.reason.short, "ReducedRedundancy: db003@sto3");
    }

    #[test]
    fn reduced_redundancy_details_carry_full_node_name_and_cause() {
        let health = analyze_cluster(cluster_with_db003_down(Some(DbErrorKind::StartingUp)));

        let view = build_cluster_view(&health);

        let details: serde_json::Value = serde_json::from_str(&view.reason.details_json).unwrap();
        assert_eq!(
            details,
            serde_json::json!({
                "unreachable": [
                    { "node": "dev-pg-app001-db003.sto3.example.com", "cause": "StartingUp" }
                ]
            })
        );
    }

    #[test]
    fn lower_tl_short_string_names_action() {
        let info = SplitBrainInfo {
            true_primary: "db001".to_owned(),
            stale_primaries: vec!["db002".to_owned()],
            resolution: SplitBrainResolution::LowerTimelineHasQuorum {
                true_primary_timeline: 11,
                stale_timeline: 12,
                replicas_following_true: vec!["db003".to_owned()],
                fork_lsn: None,
            },
            confidence: Confidence::BestEffort,
            findings: vec![SplitBrainFinding::PrimaryQuorumUnsatisfied {
                primary: "db002".to_owned(),
                required: 1,
                observed: 0,
            }],
        };

        let (short, _) = split_brain_reason(&info, &[]);

        assert!(short.contains("fence db002"), "short was: {short}");
        assert!(short.contains("lower TL=11"), "short was: {short}");
    }

    #[test]
    fn refuse_overrides_resolution_text() {
        let info = SplitBrainInfo {
            true_primary: "db001".to_owned(),
            stale_primaries: vec!["db002".to_owned()],
            resolution: SplitBrainResolution::HigherTimeline {
                true_primary_timeline: 12,
                stale_timeline: 11,
                fork_lsn: None,
            },
            confidence: Confidence::Refuse,
            findings: vec![SplitBrainFinding::SystemIdentifierMismatch {
                nodes: vec!["db003".to_owned()],
            }],
        };

        let (short, _) = split_brain_reason(&info, &[]);

        assert!(short.starts_with("REFUSE/"), "short was: {short}");
        assert!(
            short.contains("system_identifier mismatch"),
            "short was: {short}"
        );
        // The resolution text must NOT appear:
        assert!(!short.contains("has quorum"), "short was: {short}");
    }

    #[test]
    fn refuse_names_sync_quorum_disabled_gate() {
        let info = SplitBrainInfo {
            true_primary: "db001".to_owned(),
            stale_primaries: vec!["db002".to_owned()],
            resolution: SplitBrainResolution::HigherTimeline {
                true_primary_timeline: 12,
                stale_timeline: 11,
                fork_lsn: None,
            },
            confidence: Confidence::Refuse,
            findings: vec![SplitBrainFinding::SyncQuorumDisabled {
                primary: "db002".to_owned(),
            }],
        };

        let (short, _) = split_brain_reason(&info, &[]);

        assert!(short.starts_with("REFUSE/"), "short was: {short}");
        assert!(
            short.contains("synchronous_standby_names empty/unparseable on db002"),
            "short was: {short}"
        );
    }

    #[test]
    fn findings_appear_in_details_json() {
        let info = SplitBrainInfo {
            true_primary: "db001".to_owned(),
            stale_primaries: vec!["db002".to_owned()],
            resolution: SplitBrainResolution::Indeterminate,
            confidence: Confidence::Conflicting,
            findings: vec![SplitBrainFinding::ReplicaWalReceiverStale {
                replica: "db003".to_owned(),
                claimed_sender: "db002".to_owned(),
            }],
        };

        let (_, details) = split_brain_reason(&info, &[]);

        assert!(
            details.contains("ReplicaWalReceiverStale"),
            "details were: {details}"
        );
        assert!(details.contains("db003"), "details were: {details}");
    }

    #[test]
    fn fork_lsn_appears_in_details_json() {
        let info = SplitBrainInfo {
            true_primary: "db001".to_owned(),
            stale_primaries: vec!["db002".to_owned()],
            resolution: SplitBrainResolution::LowerTimelineHasQuorum {
                true_primary_timeline: 10,
                stale_timeline: 11,
                replicas_following_true: vec!["db003".to_owned()],
                fork_lsn: Some("747/A2FFFC18".to_owned()),
            },
            confidence: Confidence::BestEffort,
            findings: vec![],
        };

        let (_, details) = split_brain_reason(&info, &[]);

        assert!(
            details.contains(r#""fork_lsn":"747/A2FFFC18""#),
            "details were: {details}"
        );
    }

    #[test]
    fn resolution_text_uses_display_names_not_fqdns() {
        let info = SplitBrainInfo {
            true_primary: "dev-pg-app003-db002.sto3.example.com".to_owned(),
            stale_primaries: vec!["dev-pg-app003-db001.sto2.example.com".to_owned()],
            resolution: SplitBrainResolution::Both {
                true_primary_timeline: 11,
                stale_timeline: 10,
                replicas_following_true: vec!["dev-pg-app003-db003.sto1.example.com".to_owned()],
                fork_lsn: None,
            },
            confidence: Confidence::BestEffort,
            findings: vec![SplitBrainFinding::PrimaryQuorumUnsatisfied {
                primary: "dev-pg-app003-db001.sto2.example.com".to_owned(),
                required: 1,
                observed: 0,
            }],
        };

        let (short, _) = split_brain_reason(&info, &[]);

        assert!(short.contains("keep db002@sto3"), "short was: {short}");
        assert!(short.contains("demote db001@sto2"), "short was: {short}");
        assert!(!short.contains("example.com"), "short was: {short}");
    }

    #[test]
    fn quorum_clauses_are_derived_from_findings() {
        let info = SplitBrainInfo {
            true_primary: "db002".to_owned(),
            stale_primaries: vec!["db001".to_owned()],
            resolution: SplitBrainResolution::Both {
                true_primary_timeline: 11,
                stale_timeline: 10,
                replicas_following_true: vec!["db003".to_owned()],
                fork_lsn: None,
            },
            confidence: Confidence::BestEffort,
            findings: vec![SplitBrainFinding::PrimaryQuorumUnsatisfied {
                primary: "db001".to_owned(),
                required: 1,
                observed: 0,
            }],
        };

        let (short, _) = split_brain_reason(&info, &[]);

        assert_eq!(
            short,
            "SplitBrain: keep db002 (TL=11, has quorum), demote db001 (TL=10, quorum unsatisfied)"
        );
    }

    #[test]
    fn higher_timeline_does_not_claim_quorum_for_elected_primary() {
        // HigherTimeline fires only when no primary has a live follower, so the
        // elected primary carries its own finding too.
        let info = SplitBrainInfo {
            true_primary: "db002".to_owned(),
            stale_primaries: vec!["db001".to_owned()],
            resolution: SplitBrainResolution::HigherTimeline {
                true_primary_timeline: 11,
                stale_timeline: 10,
                fork_lsn: None,
            },
            confidence: Confidence::Conflicting,
            findings: vec![
                SplitBrainFinding::PrimaryQuorumUnsatisfied {
                    primary: "db001".to_owned(),
                    required: 1,
                    observed: 0,
                },
                SplitBrainFinding::PrimaryQuorumUnsatisfied {
                    primary: "db002".to_owned(),
                    required: 1,
                    observed: 0,
                },
            ],
        };

        let (short, _) = split_brain_reason(&info, &[]);

        assert!(!short.contains("has quorum"), "short was: {short}");
        assert!(
            short.contains("keep db002 (TL=11, quorum unsatisfied)"),
            "short was: {short}"
        );
        assert!(
            short.ends_with("; no replica observed streaming"),
            "short was: {short}"
        );
    }

    #[test]
    fn conflicting_confidence_is_prefixed() {
        let info = SplitBrainInfo {
            true_primary: "db002".to_owned(),
            stale_primaries: vec!["db001".to_owned()],
            resolution: SplitBrainResolution::Both {
                true_primary_timeline: 11,
                stale_timeline: 10,
                replicas_following_true: vec!["db003".to_owned()],
                fork_lsn: None,
            },
            confidence: Confidence::Conflicting,
            findings: vec![SplitBrainFinding::PrimaryQuorumUnsatisfied {
                primary: "db002".to_owned(),
                required: 1,
                observed: 0,
            }],
        };

        let (short, _) = split_brain_reason(&info, &[]);

        assert!(
            short.starts_with("CONFLICTING/SplitBrain: keep db002"),
            "short was: {short}"
        );
    }

    const DB001: &str = "dev-pg-app001-db001.sto1.example.com";
    const DB002: &str = "dev-pg-app001-db002.sto2.example.com";
    const DB003: &str = "dev-pg-app001-db003.sto3.example.com";

    fn failed_node(id: u32, name: &str, role: Role, cause: Option<DbErrorKind>) -> AnalyzedNode {
        let mut node = NodeBuilder::new(name).with_id(id).build_with_role(role);
        node.errors = cause.into_iter().collect();
        node
    }

    /// db001 primary streaming to db002; db003 answered as a replica and then
    /// failed its health check with `cause`.
    fn cluster_with_db003_health_check_failed(cause: Option<DbErrorKind>) -> Cluster {
        let primary = NodeBuilder::new(DB001)
            .with_id(1)
            .with_primary(PrimaryHealthBuilder::new().with_replication(1).build())
            .build();
        let replica = NodeBuilder::new(DB002)
            .with_id(2)
            .with_replica(ReplicaHealthBuilder::new().build())
            .build();
        ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![
                primary,
                replica,
                failed_node(3, DB003, Role::UnknownReplica, cause),
            ])
            .build()
    }

    #[test]
    fn reduced_redundancy_short_names_failed_health_check_and_cause() {
        let health = analyze_cluster(cluster_with_db003_health_check_failed(Some(
            DbErrorKind::InvalidResponse,
        )));

        let view = build_cluster_view(&health);

        assert_eq!(
            view.reason.short,
            "ReducedRedundancy: db003@sto3 health check failed (invalid response)"
        );
    }

    #[test]
    fn reduced_redundancy_short_names_failed_health_check_without_cause() {
        let health = analyze_cluster(cluster_with_db003_health_check_failed(None));

        let view = build_cluster_view(&health);

        assert_eq!(
            view.reason.short,
            "ReducedRedundancy: db003@sto3 health check failed"
        );
    }

    #[test]
    fn reduced_redundancy_details_list_failed_health_checks_separately() {
        let health = analyze_cluster(cluster_with_db003_health_check_failed(Some(
            DbErrorKind::InvalidResponse,
        )));

        let view = build_cluster_view(&health);

        let details: serde_json::Value = serde_json::from_str(&view.reason.details_json).unwrap();
        assert_eq!(
            details,
            serde_json::json!({
                "health_check_failed": [
                    { "node": DB003, "cause": "InvalidResponse" }
                ]
            })
        );
    }

    fn cluster_with_only_db001_unknown_primary(cause: Option<DbErrorKind>) -> Cluster {
        let replica = |id, name| {
            NodeBuilder::new(name)
                .with_id(id)
                .with_replica(ReplicaHealthBuilder::new().build())
                .build()
        };
        ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![
                failed_node(1, DB001, Role::UnknownPrimary, cause),
                replica(2, DB002),
                replica(3, DB003),
            ])
            .build()
    }

    #[test]
    fn primary_health_check_failed_short_names_node_and_cause() {
        let health = analyze_cluster(cluster_with_only_db001_unknown_primary(Some(
            DbErrorKind::QueryFailed,
        )));

        let view = build_cluster_view(&health);

        assert!(matches!(view.status, Status::Unknown));
        assert_eq!(
            view.reason.short,
            "PrimaryHealthCheckFailed: db001@sto1 (query failed)"
        );
    }

    #[test]
    fn primary_health_check_failed_short_names_node_without_cause() {
        let health = analyze_cluster(cluster_with_only_db001_unknown_primary(None));

        let view = build_cluster_view(&health);

        assert_eq!(view.reason.short, "PrimaryHealthCheckFailed: db001@sto1");
    }

    #[test]
    fn primary_health_check_failed_details_carry_full_node_name_and_cause() {
        let health = analyze_cluster(cluster_with_only_db001_unknown_primary(Some(
            DbErrorKind::QueryFailed,
        )));

        let view = build_cluster_view(&health);

        let details: serde_json::Value = serde_json::from_str(&view.reason.details_json).unwrap();
        assert_eq!(
            details,
            serde_json::json!({ "node": DB001, "cause": "QueryFailed" })
        );
    }

    #[test]
    fn primary_health_check_failed_counts_every_answering_node_as_reachable() {
        let health = analyze_cluster(cluster_with_only_db001_unknown_primary(Some(
            DbErrorKind::QueryFailed,
        )));

        let view = build_cluster_view(&health);

        assert!(matches!(
            view.replicas,
            ReplicasView::Unknown {
                reachable: 3,
                nodes: 3
            }
        ));
    }

    #[test]
    fn refuse_names_primary_whose_health_check_failed() {
        let primary = NodeBuilder::new(DB001)
            .with_id(1)
            .with_primary(PrimaryHealthBuilder::new().with_replication(1).build())
            .build();
        let replica = NodeBuilder::new(DB003)
            .with_id(3)
            .with_replica(ReplicaHealthBuilder::new().build())
            .build();
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![
                primary,
                failed_node(
                    2,
                    DB002,
                    Role::UnknownPrimary,
                    Some(DbErrorKind::QueryFailed),
                ),
                replica,
            ])
            .build();

        let view = build_cluster_view(&analyze_cluster(cluster));

        assert!(matches!(view.status, Status::Critical));
        assert_eq!(
            view.reason.short,
            "REFUSE/SplitBrain: primary health check failed on db002@sto2 (query failed); \
             cannot resolve"
        );
    }

    #[test]
    fn refuse_names_every_primary_whose_health_check_failed() {
        let info = SplitBrainInfo {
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
                    cause: None,
                },
            ],
        };

        let (short, details) = split_brain_reason(&info, &[]);

        assert_eq!(
            short,
            "REFUSE/SplitBrain: primary health check failed on db001@sto1 (invalid response), \
             db002@sto2; cannot resolve"
        );
        assert!(
            details.contains("PrimaryHealthUnavailable"),
            "details were: {details}"
        );
    }

    #[test]
    fn reduced_redundancy_lists_unreachable_then_failed_health_check() {
        let primary = NodeBuilder::new(DB001)
            .with_id(1)
            .with_primary(PrimaryHealthBuilder::new().build())
            .build();
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![
                primary,
                failed_node(
                    2,
                    DB002,
                    Role::UnknownReplica,
                    Some(DbErrorKind::QueryFailed),
                ),
                failed_node(3, DB003, Role::Unknown, Some(DbErrorKind::StartingUp)),
            ])
            .build();
        let health = analyze_cluster(cluster);
        let ClusterHealth::Critical { cluster, .. } = &health else {
            panic!("expected Critical (no streaming replica), got {health:?}");
        };

        let (short, details) = format_reason(Reason::ReducedRedundancy, cluster);

        assert_eq!(
            short,
            "ReducedRedundancy: db003@sto3 starting up, \
             db002@sto2 health check failed (query failed)"
        );
        let details: serde_json::Value = serde_json::from_str(&details).unwrap();
        assert_eq!(
            details,
            serde_json::json!({
                "unreachable": [{ "node": DB003, "cause": "StartingUp" }],
                "health_check_failed": [{ "node": DB002, "cause": "QueryFailed" }]
            })
        );
    }

    #[test]
    fn refused_split_brain_row_renders_candidates_by_name_and_no_replicas() {
        let primary = NodeBuilder::new(DB001)
            .with_id(1)
            .with_primary(PrimaryHealthBuilder::new().with_replication(1).build())
            .build();
        let replica = NodeBuilder::new(DB003)
            .with_id(3)
            .with_replica(ReplicaHealthBuilder::new().build())
            .build();
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![
                primary,
                failed_node(
                    2,
                    DB002,
                    Role::UnknownPrimary,
                    Some(DbErrorKind::QueryFailed),
                ),
                replica,
            ])
            .build();

        let table = crate::v2::writer::render_for_tests(&analyze_cluster(cluster));

        assert!(
            table.contains(
                "CRITICAL dev-pg-app001 ? db001@sto1/db002@sto2 -        -   \
                 REFUSE/SplitBrain: primary health check failed on db002@sto2 (query failed); \
                 cannot resolve"
            ),
            "table was:\n{table}"
        );
    }

    #[test]
    fn primary_health_check_failed_row_renders_dash_primary_and_reachable_count() {
        let health = analyze_cluster(cluster_with_only_db001_unknown_primary(Some(
            DbErrorKind::QueryFailed,
        )));

        let table = crate::v2::writer::render_for_tests(&health);

        assert!(
            table.contains(
                "UNKNOWN  dev-pg-app001 -       ?/2 (3 reachable) -   \
                 PrimaryHealthCheckFailed: db001@sto1 (query failed)"
            ),
            "table was:\n{table}"
        );
    }

    const DB003_APPLICATION_NAME: &str = "dev_pg_app001_db003";
    /// db002's history: TL 11 ended at 48F/70000000, where TL 12 forked off. The
    /// replica builder's positions lie before it unless a test moves them.
    const FORK_LSN: &str = "48F/70000000";
    const PAST_THE_FORK: &str = "48F/70000028";
    const DB002_TIMELINE_HISTORY: &str = "10\t48F/10000000\tno recovery target specified\n\
                                          11\t48F/70000000\tno recovery target specified\n";
    const KEEP_HIGHER_TIMELINE_NO_REPLICA_OBSERVED: &str = "CONFLICTING/SplitBrain: keep \
        db002@sto2 (TL=12, quorum unsatisfied), demote db001@sto1 (TL=11, quorum unsatisfied); \
        no replica observed streaming";

    /// Seconds before the builders' clock.
    fn seconds_ago(seconds: i64) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::<chrono::Utc>::UNIX_EPOCH - chrono::Duration::seconds(seconds)
    }

    /// Older than any freshness threshold used in these tests.
    fn aged_out() -> chrono::DateTime<chrono::Utc> {
        seconds_ago(600)
    }

    fn wal_sender_timeout(ms: &str) -> std::collections::HashMap<String, String> {
        std::collections::HashMap::from([("wal_sender_timeout".to_owned(), ms.to_owned())])
    }

    /// db001, the pre-failover primary, still on TL 11.
    fn lower_timeline_primary(health: PrimaryHealthBuilder) -> AnalyzedNode {
        NodeBuilder::new(DB001)
            .with_id(1)
            .with_primary(health.with_timeline(11).build())
            .build()
    }

    /// db002, promoted to TL 12, with whatever history `health` carries.
    fn higher_timeline_primary_with(health: PrimaryHealthBuilder) -> AnalyzedNode {
        NodeBuilder::new(DB002)
            .with_id(2)
            .with_primary(
                health
                    .with_timeline(12)
                    .with_synchronous_standby_names(
                        "ANY 1 ( dev_pg_app001_db001, dev_pg_app001_db003 )",
                    )
                    .build(),
            )
            .build()
    }

    /// db002, promoted to TL 12 at `FORK_LSN`.
    fn higher_timeline_primary(health: PrimaryHealthBuilder) -> AnalyzedNode {
        higher_timeline_primary_with(health.with_timeline_history(DB002_TIMELINE_HISTORY))
    }

    fn ip_of(node: &AnalyzedNode) -> String {
        node.ip_address.to_string()
    }

    fn db001_ip() -> String {
        ip_of(&lower_timeline_primary(PrimaryHealthBuilder::new()))
    }

    fn db002_ip() -> String {
        ip_of(&higher_timeline_primary(PrimaryHealthBuilder::new()))
    }

    /// db003 as a replica; the builder puts its `wal_receiver` on TL 11.
    fn db003_replica(health: ReplicaHealthBuilder) -> AnalyzedNode {
        NodeBuilder::new(DB003)
            .with_id(3)
            .with_replica(health.build())
            .build()
    }

    /// db003 with a `wal_receiver` naming db001 whose last message aged out.
    fn db003_stale_on_db001() -> ReplicaHealthBuilder {
        ReplicaHealthBuilder::new()
            .with_sender_host(&db001_ip())
            .with_last_msg_receipt_time(Some(aged_out()))
    }

    fn db003_unreachable() -> AnalyzedNode {
        failed_node(
            3,
            DB003,
            Role::Unknown,
            Some(DbErrorKind::ConnectionTimeout),
        )
    }

    /// The resolver's verdict and the REASON cell for a split brain between
    /// `db001` (TL 11) and `db002` (TL 12).
    fn resolve_split(
        db001: AnalyzedNode,
        db002: AnalyzedNode,
        db003: AnalyzedNode,
    ) -> (SplitBrainInfo, String) {
        resolve_split_nodes(vec![db001, db002, db003])
    }

    fn resolve_split_nodes(nodes: Vec<AnalyzedNode>) -> (SplitBrainInfo, String) {
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(nodes)
            .build();
        let health = analyze_cluster(cluster);
        let Some(ClusterVerdict::SplitBrain(info)) = health.cluster().verdict.cluster_verdict()
        else {
            panic!("expected a SplitBrain cluster verdict, got {health:?}");
        };
        (info.clone(), build_cluster_view(&health).reason.short)
    }

    fn quorum_unsatisfied(primary: &str) -> SplitBrainFinding {
        SplitBrainFinding::PrimaryQuorumUnsatisfied {
            primary: primary.to_owned(),
            required: 1,
            observed: 0,
        }
    }

    fn receiver_stale(claimed_sender: &str) -> SplitBrainFinding {
        SplitBrainFinding::ReplicaWalReceiverStale {
            replica: DB003.to_owned(),
            claimed_sender: claimed_sender.to_owned(),
        }
    }

    /// The finding for the first `pg_stat_replication` row of `primary`.
    fn unconfirmed_row(primary: &AnalyzedNode) -> SplitBrainFinding {
        let row = &primary.role.as_primary().unwrap().replication[0];
        SplitBrainFinding::PrimaryReportsUnconfirmedReplica {
            primary: primary.node_name.clone(),
            application_name: row.application_name.clone(),
            client_addr: row.client_addr.clone(),
            state: row.state.clone(),
        }
    }

    fn divergent_wal(position: &str) -> SplitBrainFinding {
        SplitBrainFinding::DivergentReplicaWal {
            replica_node: DB003.to_owned(),
            replica_received_tli: 11,
            replica_flushed_lsn: position.to_owned(),
            fork_tli: 11,
            fork_lsn: FORK_LSN.to_owned(),
        }
    }

    fn fork_position_unknown(fork_lsn: Option<&str>) -> SplitBrainFinding {
        SplitBrainFinding::ReplicaForkPositionUnknown {
            replica: DB003.to_owned(),
            received_tli: 11,
            higher_timeline_primary: DB002.to_owned(),
            fork_lsn: fork_lsn.map(str::to_owned),
        }
    }

    fn refused_timeline_pick(findings: Vec<SplitBrainFinding>) -> SplitBrainInfo {
        SplitBrainInfo {
            true_primary: DB001.to_owned(),
            stale_primaries: vec![DB002.to_owned()],
            resolution: SplitBrainResolution::Indeterminate,
            confidence: Confidence::Refuse,
            findings,
        }
    }

    fn higher_timeline_kept(findings: Vec<SplitBrainFinding>) -> SplitBrainInfo {
        SplitBrainInfo {
            true_primary: DB002.to_owned(),
            stale_primaries: vec![DB001.to_owned()],
            resolution: SplitBrainResolution::HigherTimeline {
                true_primary_timeline: 12,
                stale_timeline: 11,
                fork_lsn: Some(FORK_LSN.to_owned()),
            },
            confidence: Confidence::Conflicting,
            findings,
        }
    }

    #[test]
    fn replica_streaming_from_lower_timeline_unseen_by_it_is_refused() {
        // db003 is freshly streaming from db001 by its own account; db001's row for
        // it carries an aged-out reply_time, so the primary side does not confirm.
        let (info, short) = resolve_split(
            lower_timeline_primary(
                PrimaryHealthBuilder::new()
                    .with_followers(&[DB003_APPLICATION_NAME])
                    .with_follower_reply_time(aged_out()),
            ),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(ReplicaHealthBuilder::new().with_sender_host(&db001_ip())),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                SplitBrainFinding::PrimaryDoesNotSeeReplica(ReplicationLink::new(DB001, DB003)),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
            ])
        );
        assert_eq!(
            short,
            "REFUSE/SplitBrain: db003@sto3 streaming from db001@sto1, unconfirmed by \
             db001@sto1; cannot resolve"
        );
    }

    #[test]
    fn replica_streaming_from_unrecognized_sender_is_refused() {
        // primary_conninfo names a host that is neither candidate's inventory IP.
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(
                ReplicaHealthBuilder::new().with_sender_host("dev-pg-app001-vip.example.com"),
            ),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                SplitBrainFinding::ReplicaStreamingFromUnknownSender {
                    replica: DB003.to_owned(),
                    sender_host: "dev-pg-app001-vip.example.com".to_owned(),
                    sender_port: 5432,
                    received_tli: 11,
                },
            ])
        );
        assert_eq!(
            short,
            "REFUSE/SplitBrain: db003@sto3 streaming from unrecognized sender \
             dev-pg-app001-vip.example.com:5432; cannot resolve"
        );
    }

    #[test]
    fn unrecognized_sender_freshness_uses_the_widest_candidate_threshold() {
        // 100 s since the last message: aged out under db001's 60 s threshold,
        // fresh under db002's 180 s one.
        let (info, _) = resolve_split(
            lower_timeline_primary(
                PrimaryHealthBuilder::new().with_config(wal_sender_timeout("60000")),
            ),
            higher_timeline_primary(
                PrimaryHealthBuilder::new().with_config(wal_sender_timeout("300000")),
            ),
            db003_replica(
                ReplicaHealthBuilder::new()
                    .with_sender_host("dev-pg-app001-vip.example.com")
                    .with_last_msg_receipt_time(Some(seconds_ago(100))),
            ),
        );

        assert_eq!(info.confidence, Confidence::Refuse);
        assert!(matches!(
            info.findings.last(),
            Some(SplitBrainFinding::ReplicaStreamingFromUnknownSender { .. })
        ));
    }

    #[test]
    fn lower_timeline_primary_reporting_unreachable_replica_streaming_is_refused() {
        let db001 = lower_timeline_primary(
            PrimaryHealthBuilder::new().with_followers(&[DB003_APPLICATION_NAME]),
        );
        let row = unconfirmed_row(&db001);

        let (info, short) = resolve_split(
            db001,
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_unreachable(),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                row
            ])
        );
        assert_eq!(
            short,
            "REFUSE/SplitBrain: db001@sto1 reports db003@sto3 streaming, unconfirmed from the \
             replica side; cannot resolve"
        );
    }

    #[test]
    fn lower_timeline_primary_row_beside_replica_without_wal_receiver_is_refused() {
        // The receiver-less replica alone is the known gap; db001 still listing it
        // as streaming is what withholds the pick.
        let db001 = lower_timeline_primary(
            PrimaryHealthBuilder::new().with_followers(&[DB003_APPLICATION_NAME]),
        );
        let row = unconfirmed_row(&db001);

        let (info, short) = resolve_split(
            db001,
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(ReplicaHealthBuilder::new().without_wal_receiver()),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                row
            ])
        );
        assert_eq!(
            short,
            "REFUSE/SplitBrain: db001@sto1 reports db003@sto3 streaming, unconfirmed from the \
             replica side; cannot resolve"
        );
    }

    #[rstest::rstest]
    #[case::catchup(ReplicationState::Catchup, false, "in state catchup")]
    #[case::streaming_without_reply_time(ReplicationState::Streaming, true, "streaming")]
    #[case::unrecognized_state(ReplicationState::Unknown, false, "in state unknown")]
    #[case::unrecognized_state_without_reply_time(
        ReplicationState::Unknown,
        true,
        "in state unknown"
    )]
    fn lower_timeline_primary_row_that_cannot_be_ruled_out_is_refused(
        #[case] state: ReplicationState,
        #[case] reply_time_missing: bool,
        #[case] rendered_state: &str,
    ) {
        let mut health = PrimaryHealthBuilder::new()
            .with_followers(&[DB003_APPLICATION_NAME])
            .with_follower_state(state);
        if reply_time_missing {
            health = health.without_follower_reply_time();
        }
        let db001 = lower_timeline_primary(health);
        let row = unconfirmed_row(&db001);

        let (info, short) = resolve_split(
            db001,
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_unreachable(),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                row
            ])
        );
        assert_eq!(
            short,
            format!(
                "REFUSE/SplitBrain: db001@sto1 reports db003@sto3 {rendered_state}, unconfirmed \
                 from the replica side; cannot resolve"
            )
        );
    }

    #[test]
    fn lower_timeline_primary_row_for_a_client_outside_the_cluster_is_named_raw() {
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new().with_followers(&["pg_receivewal"])),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_unreachable(),
        );

        assert_eq!(info.confidence, Confidence::Refuse);
        assert_eq!(
            short,
            "REFUSE/SplitBrain: db001@sto1 reports client 'pg_receivewal' streaming, \
             unconfirmed from the replica side; cannot resolve"
        );
    }

    #[rstest::rstest]
    // 100 s since the standby's last reply.
    #[case::within_its_own_threshold("300000", "60000", true)]
    #[case::beyond_its_own_threshold("60000", "300000", false)]
    fn primary_side_row_is_aged_by_its_own_primary_threshold(
        #[case] db001_timeout: &str,
        #[case] db002_timeout: &str,
        #[case] refused: bool,
    ) {
        let (info, _) = resolve_split(
            lower_timeline_primary(
                PrimaryHealthBuilder::new()
                    .with_config(wal_sender_timeout(db001_timeout))
                    .with_followers(&[DB003_APPLICATION_NAME])
                    .with_follower_reply_time(seconds_ago(100)),
            ),
            higher_timeline_primary(
                PrimaryHealthBuilder::new().with_config(wal_sender_timeout(db002_timeout)),
            ),
            db003_unreachable(),
        );

        assert_eq!(info.confidence == Confidence::Refuse, refused, "{info:#?}");
    }

    #[test]
    fn stale_receiver_past_the_fork_on_lower_timeline_is_refused() {
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(db003_stale_on_db001().with_flushed_lsn(PAST_THE_FORK)),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                receiver_stale(DB001),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                divergent_wal(PAST_THE_FORK),
            ])
        );
        assert_eq!(
            short,
            "REFUSE/SplitBrain: db003@sto3 holds WAL up to 48F/70000028 on TL=11, past the \
             fork at 48F/70000000; acknowledged writes may exist only on TL=11; cannot resolve"
        );
    }

    #[test]
    fn receiver_past_the_fork_naming_the_higher_timeline_primary_is_refused() {
        // Re-pointed at db002 while still holding TL 11 WAL from past the fork.
        let (info, _) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(
                ReplicaHealthBuilder::new()
                    .with_sender_host(&db002_ip())
                    .with_last_msg_receipt_time(Some(aged_out()))
                    .with_flushed_lsn(PAST_THE_FORK),
            ),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                receiver_stale(DB002),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                divergent_wal(PAST_THE_FORK),
            ])
        );
    }

    #[test]
    fn stale_receiver_past_the_fork_naming_an_unrecognized_sender_is_refused() {
        let (info, _) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(
                ReplicaHealthBuilder::new()
                    .with_sender_host("dev-pg-app001-vip.example.com")
                    .with_last_msg_receipt_time(Some(aged_out()))
                    .with_flushed_lsn(PAST_THE_FORK),
            ),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                divergent_wal(PAST_THE_FORK),
            ])
        );
    }

    #[rstest::rstest]
    #[case::replay_position(
        ReplicaHealthBuilder::new().with_last_wal_replay_lsn("48F/70000140"),
        "48F/70000140"
    )]
    #[case::receive_position(
        ReplicaHealthBuilder::new().with_last_wal_receive_lsn("48F/700000F8"),
        "48F/700000F8"
    )]
    #[case::furthest_of_both(
        ReplicaHealthBuilder::new()
            .with_last_wal_replay_lsn("48F/70000140")
            .with_last_wal_receive_lsn("48F/700001A0"),
        "48F/700001A0"
    )]
    fn restarted_receiver_is_placed_by_the_furthest_position_reported(
        #[case] health: ReplicaHealthBuilder,
        #[case] furthest: &str,
    ) {
        // flushed_lsn restarted before the fork; the replica got further earlier.
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(
                health
                    .with_sender_host(&db001_ip())
                    .with_last_msg_receipt_time(Some(aged_out()))
                    .with_flushed_lsn("48F/6F000000"),
            ),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                receiver_stale(DB001),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                divergent_wal(furthest),
            ])
        );
        assert_eq!(
            short,
            format!(
                "REFUSE/SplitBrain: db003@sto3 holds WAL up to {furthest} on TL=11, past the \
                 fork at 48F/70000000; acknowledged writes may exist only on TL=11; cannot \
                 resolve"
            )
        );
    }

    #[rstest::rstest]
    #[case::no_history_collected(None)]
    // db002's lineage is 10 -> 12: TL 11 is a sibling, never an ancestor.
    #[case::forked_from_an_ancestor(Some("10\t48F/10000000\tno recovery target specified\n"))]
    fn receiver_on_lower_timeline_with_no_recorded_fork_is_refused(#[case] history: Option<&str>) {
        let db002 = match history {
            Some(history) => PrimaryHealthBuilder::new().with_timeline_history(history),
            None => PrimaryHealthBuilder::new(),
        };

        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary_with(db002),
            db003_replica(db003_stale_on_db001()),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                receiver_stale(DB001),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                fork_position_unknown(None),
            ])
        );
        assert_eq!(
            short,
            "REFUSE/SplitBrain: db003@sto3 received TL=11; db002@sto2 history has no fork from \
             TL=11; cannot resolve"
        );
    }

    #[rstest::rstest]
    #[case::empty("")]
    #[case::unparseable("not-an-lsn")]
    fn receiver_on_lower_timeline_with_unreadable_position_is_refused(#[case] flushed_lsn: &str) {
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(db003_stale_on_db001().with_flushed_lsn(flushed_lsn)),
        );

        assert_eq!(
            info,
            refused_timeline_pick(vec![
                receiver_stale(DB001),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                fork_position_unknown(Some(FORK_LSN)),
            ])
        );
        assert_eq!(
            short,
            "REFUSE/SplitBrain: db003@sto3 received TL=11; its position against the fork at \
             48F/70000000 is unreadable; cannot resolve"
        );
    }

    #[test]
    fn unreadable_flushed_lsn_beside_a_readable_position_before_the_fork_keeps_higher_timeline() {
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(
                db003_stale_on_db001()
                    .with_flushed_lsn("")
                    .with_last_wal_replay_lsn("48F/6F000000"),
            ),
        );

        assert_eq!(
            info,
            higher_timeline_kept(vec![
                receiver_stale(DB001),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
            ])
        );
        assert_eq!(short, KEEP_HIGHER_TIMELINE_NO_REPLICA_OBSERVED);
    }

    #[test]
    fn unreachable_replica_with_nothing_streaming_keeps_higher_timeline() {
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_unreachable(),
        );

        assert_eq!(
            info,
            higher_timeline_kept(vec![quorum_unsatisfied(DB001), quorum_unsatisfied(DB002)])
        );
        assert_eq!(short, KEEP_HIGHER_TIMELINE_NO_REPLICA_OBSERVED);
    }

    #[test]
    fn unreachable_replica_with_no_recorded_fork_keeps_higher_timeline() {
        // A missing fork alone refuses nothing: no receiver is on the lower timeline.
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary_with(PrimaryHealthBuilder::new()),
            db003_unreachable(),
        );

        assert!(matches!(
            info.resolution,
            SplitBrainResolution::HigherTimeline { fork_lsn: None, .. }
        ));
        assert_eq!(info.confidence, Confidence::Conflicting);
        assert_eq!(short, KEEP_HIGHER_TIMELINE_NO_REPLICA_OBSERVED);
    }

    #[rstest::rstest]
    #[case::fork_recorded(higher_timeline_primary(PrimaryHealthBuilder::new()))]
    #[case::no_fork_recorded(higher_timeline_primary_with(PrimaryHealthBuilder::new()))]
    fn replica_without_wal_receiver_keeps_higher_timeline(#[case] db002: AnalyzedNode) {
        // ADR-002 rows C-f and C-g: the interim behaviour, a known gap.
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            db002,
            db003_replica(ReplicaHealthBuilder::new().without_wal_receiver()),
        );

        assert_eq!(info.true_primary, DB002);
        assert!(matches!(
            info.resolution,
            SplitBrainResolution::HigherTimeline { .. }
        ));
        assert_eq!(info.confidence, Confidence::Conflicting);
        assert_eq!(
            info.findings,
            vec![quorum_unsatisfied(DB001), quorum_unsatisfied(DB002)]
        );
        assert_eq!(short, KEEP_HIGHER_TIMELINE_NO_REPLICA_OBSERVED);
    }

    #[rstest::rstest]
    #[case::streaming(ReplicationState::Streaming)]
    #[case::unrecognized_state(ReplicationState::Unknown)]
    fn aged_out_primary_side_row_does_not_block_the_timeline_pick(#[case] state: ReplicationState) {
        let (info, short) = resolve_split(
            lower_timeline_primary(
                PrimaryHealthBuilder::new()
                    .with_followers(&[DB003_APPLICATION_NAME])
                    .with_follower_state(state)
                    .with_follower_reply_time(aged_out()),
            ),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_unreachable(),
        );

        assert_eq!(
            info,
            higher_timeline_kept(vec![quorum_unsatisfied(DB001), quorum_unsatisfied(DB002)])
        );
        assert_eq!(short, KEEP_HIGHER_TIMELINE_NO_REPLICA_OBSERVED);
    }

    #[rstest::rstest]
    #[case::at_the_fork("48F/70000000")]
    #[case::before_the_fork("48F/6FFFFFF8")]
    #[case::before_the_fork_with_a_lower_high_word("48E/FF000000")]
    fn stale_receiver_not_past_the_fork_keeps_higher_timeline(#[case] flushed_lsn: &str) {
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(db003_stale_on_db001().with_flushed_lsn(flushed_lsn)),
        );

        assert_eq!(
            info,
            higher_timeline_kept(vec![
                receiver_stale(DB001),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
            ])
        );
        assert_eq!(short, KEEP_HIGHER_TIMELINE_NO_REPLICA_OBSERVED);
    }

    /// A candidate primary on `timeline`; `id` 1 is db001, 2 is db002.
    fn candidate_on(id: u32, timeline: i32, health: PrimaryHealthBuilder) -> AnalyzedNode {
        let (name, standbys) = if id == 1 {
            (DB001, "ANY 1 ( dev_pg_app001_db002, dev_pg_app001_db003 )")
        } else {
            (DB002, "ANY 1 ( dev_pg_app001_db001, dev_pg_app001_db003 )")
        };
        NodeBuilder::new(name)
            .with_id(id)
            .with_primary(
                health
                    .with_timeline(timeline)
                    .with_synchronous_standby_names(standbys)
                    .build(),
            )
            .build()
    }

    #[test]
    fn receiver_on_a_third_lineage_with_no_recorded_fork_is_refused() {
        // db001 on TL 10, db002 on TL 12 forked from TL 10, db003's receiver on
        // TL 11: a lineage neither candidate is on and db002 never passed through.
        let (info, short) = resolve_split(
            candidate_on(1, 10, PrimaryHealthBuilder::new()),
            candidate_on(
                2,
                12,
                PrimaryHealthBuilder::new()
                    .with_timeline_history("10\t48F/10000000\tno recovery target specified\n"),
            ),
            db003_replica(db003_stale_on_db001()),
        );

        assert_eq!(info.resolution, SplitBrainResolution::Indeterminate);
        assert_eq!(info.confidence, Confidence::Refuse);
        assert_eq!(
            info.findings.last(),
            Some(&fork_position_unknown(None)),
            "{:#?}",
            info.findings
        );
        assert_eq!(
            short,
            "REFUSE/SplitBrain: db003@sto3 received TL=11; db002@sto2 history has no fork from \
             TL=11; cannot resolve"
        );
    }

    #[test]
    fn receiver_past_the_fork_on_a_timeline_no_candidate_is_on_is_refused() {
        // db002's lineage is 10 -> 11 -> 12 and db001 is still on TL 10; db003 holds
        // TL 11 WAL from past the point where TL 12 forked off.
        let (info, _) = resolve_split(
            candidate_on(1, 10, PrimaryHealthBuilder::new()),
            candidate_on(
                2,
                12,
                PrimaryHealthBuilder::new().with_timeline_history(DB002_TIMELINE_HISTORY),
            ),
            db003_replica(db003_stale_on_db001().with_flushed_lsn(PAST_THE_FORK)),
        );

        assert_eq!(info.resolution, SplitBrainResolution::Indeterminate);
        assert_eq!(info.confidence, Confidence::Refuse);
        assert_eq!(info.findings.last(), Some(&divergent_wal(PAST_THE_FORK)));
    }

    #[test]
    fn receiver_on_an_ancestor_timeline_before_its_fork_keeps_higher_timeline() {
        // db003's receiver is on TL 10, which db002's lineage left at 48F/10000000.
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(
                db003_stale_on_db001()
                    .with_timeline(10)
                    .with_flushed_lsn("48F/0F000000"),
            ),
        );

        assert_eq!(
            info,
            higher_timeline_kept(vec![
                receiver_stale(DB001),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
            ])
        );
        assert_eq!(short, KEEP_HIGHER_TIMELINE_NO_REPLICA_OBSERVED);
    }

    #[rstest::rstest]
    #[case::before_the_fork("0/4FFFFF8", false)]
    #[case::at_the_fork("0/5000000", false)]
    #[case::past_the_fork("0/5000028", true)]
    fn receiver_is_placed_against_the_fork_from_timeline_one(
        #[case] flushed_lsn: &str,
        #[case] refused: bool,
    ) {
        // A TL 1 primary has no history file of its own; db002's records the fork.
        let (info, _) = resolve_split(
            candidate_on(1, 1, PrimaryHealthBuilder::new()),
            candidate_on(
                2,
                2,
                PrimaryHealthBuilder::new()
                    .with_timeline_history("1\t0/5000000\tno recovery target specified\n"),
            ),
            db003_replica(
                db003_stale_on_db001()
                    .with_timeline(1)
                    .with_flushed_lsn(flushed_lsn),
            ),
        );

        assert_eq!(info.confidence == Confidence::Refuse, refused, "{info:#?}");
        assert_eq!(
            info.findings
                .iter()
                .any(|f| matches!(f, SplitBrainFinding::DivergentReplicaWal { .. })),
            refused,
            "{:#?}",
            info.findings
        );
        assert_eq!(
            matches!(
                info.resolution,
                SplitBrainResolution::HigherTimeline {
                    true_primary_timeline: 2,
                    stale_timeline: 1,
                    ..
                }
            ),
            !refused
        );
    }

    #[test]
    fn unrecognized_sender_on_the_highest_timeline_keeps_the_pick() {
        // Only db002's lineage produces TL 12, so whatever host db003 streams from
        // it is not acknowledging for db001.
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(12)
                    .with_sender_host("dev-pg-app001-vip.example.com"),
            ),
        );

        assert_eq!(
            info,
            higher_timeline_kept(vec![
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                SplitBrainFinding::ReplicaStreamingFromUnknownSender {
                    replica: DB003.to_owned(),
                    sender_host: "dev-pg-app001-vip.example.com".to_owned(),
                    sender_port: 5432,
                    received_tli: 12,
                },
            ])
        );
        assert_eq!(
            short,
            "CONFLICTING/SplitBrain: keep db002@sto2 (TL=12, quorum unsatisfied), demote \
             db001@sto1 (TL=11, quorum unsatisfied); db003@sto3 streaming from unrecognized \
             sender dev-pg-app001-vip.example.com:5432"
        );
    }

    #[rstest::rstest]
    // The promoted db002 lingers in db001's pg_stat_replication.
    #[case::the_other_candidate("dev_pg_app001_db002")]
    #[case::the_reporting_primary_itself("dev_pg_app001_db001")]
    fn lower_timeline_primary_row_naming_a_candidate_does_not_block(
        #[case] application_name: &str,
    ) {
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new().with_followers(&[application_name])),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_unreachable(),
        );

        assert_eq!(
            info,
            higher_timeline_kept(vec![quorum_unsatisfied(DB001), quorum_unsatisfied(DB002)])
        );
        assert_eq!(short, KEEP_HIGHER_TIMELINE_NO_REPLICA_OBSERVED);
    }

    #[test]
    fn refusal_with_a_replica_present_is_the_same_under_reversed_node_order() {
        let nodes = || {
            vec![
                lower_timeline_primary(
                    PrimaryHealthBuilder::new().with_followers(&[DB003_APPLICATION_NAME]),
                ),
                higher_timeline_primary(PrimaryHealthBuilder::new()),
                db003_replica(db003_stale_on_db001().with_flushed_lsn(PAST_THE_FORK)),
            ]
        };
        let mut reversed_nodes = nodes();
        reversed_nodes.reverse();

        let forward = resolve_split_nodes(nodes());
        let reversed = resolve_split_nodes(reversed_nodes);

        assert_eq!(forward.0.confidence, Confidence::Refuse);
        assert_eq!(forward.0.findings.len(), 5, "{:#?}", forward.0.findings);
        assert_eq!(forward, reversed);
    }

    #[test]
    fn unconfirmed_row_on_higher_timeline_primary_keeps_the_pick() {
        // A primary-side row for db002 sides with the timeline pick. It is still
        // one-sided, so no follower is counted and the pick stays Conflicting.
        let db002 = higher_timeline_primary(
            PrimaryHealthBuilder::new().with_followers(&[DB003_APPLICATION_NAME]),
        );
        let row = unconfirmed_row(&db002);

        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            db002,
            db003_unreachable(),
        );

        assert_eq!(
            info,
            higher_timeline_kept(vec![
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                row
            ])
        );
        assert_eq!(
            short,
            "CONFLICTING/SplitBrain: keep db002@sto2 (TL=12, quorum unsatisfied), demote \
             db001@sto1 (TL=11, quorum unsatisfied); db002@sto2 reports db003@sto3 streaming, \
             unconfirmed from the replica side"
        );
    }

    #[test]
    fn replica_streaming_from_higher_timeline_unseen_by_it_keeps_the_pick() {
        // db003 follows db002 on TL 12 by its own account; db002 lists no row for it.
        let (info, short) = resolve_split(
            lower_timeline_primary(PrimaryHealthBuilder::new()),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(12)
                    .with_sender_host(&db002_ip()),
            ),
        );

        assert_eq!(
            info,
            higher_timeline_kept(vec![
                SplitBrainFinding::PrimaryDoesNotSeeReplica(ReplicationLink::new(DB002, DB003)),
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
            ])
        );
        assert_eq!(
            short,
            "CONFLICTING/SplitBrain: keep db002@sto2 (TL=12, quorum unsatisfied), demote \
             db001@sto1 (TL=11, quorum unsatisfied); db003@sto3 streaming from db002@sto2, \
             unconfirmed by db002@sto2"
        );
    }

    /// db001, db002 and db003 as primaries on the given timelines, each naming the
    /// other two as its standbys.
    fn three_primaries(timelines: [i32; 3]) -> Vec<AnalyzedNode> {
        let standbys = [
            "ANY 1 ( dev_pg_app001_db002, dev_pg_app001_db003 )",
            "ANY 1 ( dev_pg_app001_db001, dev_pg_app001_db003 )",
            "ANY 1 ( dev_pg_app001_db001, dev_pg_app001_db002 )",
        ];
        [DB001, DB002, DB003]
            .into_iter()
            .zip(1..)
            .zip(timelines.into_iter().zip(standbys))
            .map(|((name, id), (timeline, standbys))| {
                NodeBuilder::new(name)
                    .with_id(id)
                    .with_primary(
                        PrimaryHealthBuilder::new()
                            .with_timeline(timeline)
                            .with_synchronous_standby_names(standbys)
                            .build(),
                    )
                    .build()
            })
            .collect()
    }

    fn refused_three_primaries() -> SplitBrainInfo {
        SplitBrainInfo {
            true_primary: DB001.to_owned(),
            stale_primaries: vec![DB002.to_owned(), DB003.to_owned()],
            resolution: SplitBrainResolution::Indeterminate,
            confidence: Confidence::Refuse,
            findings: vec![SplitBrainFinding::TooManyPrimaries {
                primaries: vec![DB001.to_owned(), DB002.to_owned(), DB003.to_owned()],
            }],
        }
    }

    const REFUSE_THREE_PRIMARIES: &str =
        "REFUSE/SplitBrain: 3 primaries (db001@sto1, db002@sto2, db003@sto3); cannot resolve";
    const ALL_THREE_AS_PRIMARY: &str = "? db001@sto1/db002@sto2/db003@sto3";

    #[rstest::rstest]
    #[case::two_highest_one_lower([12, 12, 11])]
    #[case::three_distinct([13, 12, 11])]
    #[case::all_equal([12, 12, 12])]
    #[case::one_highest_two_lower([12, 11, 11])]
    #[case::highest_on_last_name([11, 12, 13])]
    fn three_primaries_are_refused_naming_all_three(#[case] timelines: [i32; 3]) {
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(three_primaries(timelines))
            .build();
        let health = analyze_cluster(cluster);

        let view = build_cluster_view(&health);

        assert_eq!(
            health.cluster().verdict.cluster_verdict(),
            Some(&ClusterVerdict::SplitBrain(refused_three_primaries()))
        );
        assert!(matches!(view.status, Status::Critical));
        assert_eq!(view.reason.short, REFUSE_THREE_PRIMARIES);
        assert_eq!(view.primary.render(RenderMode::Plain), ALL_THREE_AS_PRIMARY);
        assert_eq!(view.replicas.render(RenderMode::Plain), "-");
        assert_eq!(
            details_of(&view),
            serde_json::json!({
                "true_primary": null,
                "stale_primaries": [],
                "candidates": [DB001, DB002, DB003],
                "resolution": "Indeterminate",
                "confidence": "Refuse",
                "findings": [{ "TooManyPrimaries": { "primaries": [DB001, DB002, DB003] } }]
            })
        );
    }

    #[rstest::rstest]
    #[case([0, 1, 2])]
    #[case([0, 2, 1])]
    #[case([1, 0, 2])]
    #[case([1, 2, 0])]
    #[case([2, 0, 1])]
    #[case([2, 1, 0])]
    fn three_primaries_refusal_is_the_same_in_any_node_order(#[case] order: [usize; 3]) {
        let nodes = three_primaries([13, 12, 11]);
        let shuffled = order.into_iter().map(|i| nodes[i].clone()).collect();

        let (info, short) = resolve_split_nodes(shuffled);

        assert_eq!(info, refused_three_primaries());
        assert_eq!(short, REFUSE_THREE_PRIMARIES);
    }

    #[test]
    fn two_primaries_and_an_unread_primary_row_lists_all_three() {
        let mut nodes = three_primaries([12, 11, 11]);
        nodes[2] = failed_node(
            3,
            DB003,
            Role::UnknownPrimary,
            Some(DbErrorKind::QueryFailed),
        );
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(nodes)
            .build();

        let view = build_cluster_view(&analyze_cluster(cluster));

        assert_eq!(view.primary.render(RenderMode::Plain), ALL_THREE_AS_PRIMARY);
        assert_eq!(
            view.reason.short,
            "REFUSE/SplitBrain: primary health check failed on db003@sto3 (query failed); \
             cannot resolve"
        );
    }

    /// A result the resolver no longer produces: db001 kept over two stale primaries.
    fn kept_over_two_stale(resolution: SplitBrainResolution) -> SplitBrainInfo {
        SplitBrainInfo {
            true_primary: DB001.to_owned(),
            stale_primaries: vec![DB002.to_owned(), DB003.to_owned()],
            resolution,
            confidence: Confidence::Conflicting,
            findings: vec![
                quorum_unsatisfied(DB001),
                quorum_unsatisfied(DB002),
                quorum_unsatisfied(DB003),
            ],
        }
    }

    #[test]
    fn higher_timeline_with_two_stale_primaries_names_both_with_their_own_timelines() {
        let info = kept_over_two_stale(SplitBrainResolution::HigherTimeline {
            true_primary_timeline: 13,
            stale_timeline: 12,
            fork_lsn: None,
        });

        let (short, _) = split_brain_reason(&info, &three_primaries([13, 12, 11]));

        assert_eq!(
            short,
            "CONFLICTING/SplitBrain: keep db001@sto1 (TL=13, quorum unsatisfied), demote \
             db002@sto2 (TL=12, quorum unsatisfied), db003@sto3 (TL=11, quorum unsatisfied); \
             no replica observed streaming"
        );
    }

    #[test]
    fn lone_stale_primary_with_no_timeline_of_its_own_shows_the_resolution_timeline() {
        let mut info = kept_over_two_stale(SplitBrainResolution::HigherTimeline {
            true_primary_timeline: 13,
            stale_timeline: 12,
            fork_lsn: None,
        });
        info.stale_primaries.truncate(1);

        let (short, _) = split_brain_reason(&info, &[]);

        assert_eq!(
            short,
            "CONFLICTING/SplitBrain: keep db001@sto1 (TL=13, quorum unsatisfied), demote \
             db002@sto2 (TL=12, quorum unsatisfied); no replica observed streaming"
        );
    }

    #[test]
    fn several_stale_primaries_with_no_timeline_of_their_own_show_none() {
        let info = kept_over_two_stale(SplitBrainResolution::HigherTimeline {
            true_primary_timeline: 13,
            stale_timeline: 12,
            fork_lsn: None,
        });

        let (short, _) = split_brain_reason(&info, &[]);

        assert_eq!(
            short,
            "CONFLICTING/SplitBrain: keep db001@sto1 (TL=13, quorum unsatisfied), demote \
             db002@sto2 (quorum unsatisfied), db003@sto3 (quorum unsatisfied); \
             no replica observed streaming"
        );
    }

    #[test]
    fn replica_following_with_two_stale_primaries_names_both() {
        let mut info = kept_over_two_stale(SplitBrainResolution::ReplicaFollowing {
            replicas_following_true: vec![],
        });
        info.confidence = Confidence::BestEffort;
        info.findings.remove(0);

        let (short, _) = split_brain_reason(&info, &[]);

        assert_eq!(
            short,
            "SplitBrain: keep db001@sto1 (has quorum), demote db002@sto2 (quorum unsatisfied), \
             db003@sto3 (quorum unsatisfied); same TL"
        );
    }

    /// db001 primary and `size - 1` healthy replicas named db002 onwards.
    fn cluster_of_size(size: u32) -> Cluster {
        let nodes = (1..=size)
            .map(|db| {
                let builder =
                    NodeBuilder::new(&format!("dev-pg-app001-db{db:03}.sto1.example.com"))
                        .with_id(db);
                if db == 1 {
                    builder
                        .with_primary(PrimaryHealthBuilder::new().with_replication(1).build())
                        .build()
                } else {
                    builder
                        .with_replica(ReplicaHealthBuilder::new().build())
                        .build()
                }
            })
            .collect();
        ClusterBuilder::new("dev-pg-app001")
            .with_nodes(nodes)
            .build()
    }

    #[rstest::rstest]
    #[case::one_node(1, "UnexpectedTopology: 1 node, expected 3")]
    #[case::two_nodes(2, "UnexpectedTopology: 2 nodes, expected 3")]
    #[case::four_nodes(4, "UnexpectedTopology: 4 nodes, expected 3")]
    #[case::five_nodes(5, "UnexpectedTopology: 5 nodes, expected 3")]
    fn unexpected_topology_short_names_node_count(#[case] size: u32, #[case] expected: &str) {
        let view = build_cluster_view(&analyze_cluster(cluster_of_size(size)));

        assert!(matches!(view.status, Status::Unknown));
        assert_eq!(view.reason.short, expected);
    }

    #[test]
    fn unexpected_topology_details_carry_node_count_and_expected_count() {
        let view = build_cluster_view(&analyze_cluster(cluster_of_size(4)));

        let details: serde_json::Value = serde_json::from_str(&view.reason.details_json).unwrap();
        assert_eq!(
            details,
            serde_json::json!({ "node_count": 4, "expected_node_count": 3 })
        );
    }

    #[rstest::rstest]
    #[case::one_node(1, "? (1 of 1 nodes reachable)")]
    #[case::two_nodes(2, "? (2 of 2 nodes reachable)")]
    #[case::four_nodes(4, "? (4 of 4 nodes reachable)")]
    #[case::five_nodes(5, "? (5 of 5 nodes reachable)")]
    fn unexpected_topology_replicas_column_names_reachable_and_total_nodes(
        #[case] size: u32,
        #[case] expected: &str,
    ) {
        let view = build_cluster_view(&analyze_cluster(cluster_of_size(size)));

        assert!(matches!(view.primary, PrimaryView::Dash));
        assert_eq!(view.replicas_content(RenderMode::Plain), expected);
    }

    #[test]
    fn unexpected_topology_row_renders_dash_primary_and_node_counts() {
        let table = crate::v2::writer::render_for_tests(&analyze_cluster(cluster_of_size(2)));

        assert!(
            table.contains(
                "UNKNOWN  dev-pg-app001 -       ? (2 of 2 nodes reachable) -   \
                 UnexpectedTopology: 2 nodes, expected 3"
            ),
            "table was:\n{table}"
        );
    }

    #[test]
    fn unreachable_two_node_cluster_row_has_no_fixed_replica_denominator() {
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(vec![
                failed_node(1, DB001, Role::Unknown, None),
                failed_node(2, DB002, Role::Unknown, None),
            ])
            .build();

        let view = build_cluster_view(&analyze_cluster(cluster));

        assert_eq!(view.reason.short, "NoNodesReachable (2 nodes, expected 3)");
        assert_eq!(
            view.replicas_content(RenderMode::Plain),
            "? (0 of 2 nodes reachable)"
        );
    }

    fn replica_node(id: u32, name: &str) -> AnalyzedNode {
        NodeBuilder::new(name)
            .with_id(id)
            .with_replica(ReplicaHealthBuilder::new().build())
            .build()
    }

    fn view_of(nodes: Vec<AnalyzedNode>) -> ClusterView {
        let cluster = ClusterBuilder::new("dev-pg-app001")
            .with_nodes(nodes)
            .build();
        build_cluster_view(&analyze_cluster(cluster))
    }

    fn details_of(view: &ClusterView) -> serde_json::Value {
        serde_json::from_str(&view.reason.details_json).unwrap()
    }

    #[test]
    fn no_primary_in_short_cluster_names_node_count() {
        let view = view_of(vec![replica_node(1, DB001), replica_node(2, DB002)]);

        assert_eq!(view.reason.short, "NoPrimary (2 nodes, expected 3)");
        assert_eq!(
            details_of(&view),
            serde_json::json!({ "node_count": 2, "expected_node_count": 3 })
        );
    }

    #[test]
    fn no_primary_in_single_node_cluster_names_node_count() {
        let view = view_of(vec![replica_node(1, DB001)]);

        assert_eq!(view.reason.short, "NoPrimary (1 node, expected 3)");
    }

    #[test]
    fn primary_health_check_failed_in_short_cluster_names_node_count() {
        let view = view_of(vec![
            failed_node(
                1,
                DB001,
                Role::UnknownPrimary,
                Some(DbErrorKind::QueryFailed),
            ),
            replica_node(2, DB002),
        ]);

        assert_eq!(
            view.reason.short,
            "PrimaryHealthCheckFailed: db001@sto1 (query failed) (2 nodes, expected 3)"
        );
        assert_eq!(
            details_of(&view),
            serde_json::json!({
                "node": DB001,
                "cause": "QueryFailed",
                "node_count": 2,
                "expected_node_count": 3
            })
        );
    }

    #[test]
    fn no_nodes_reachable_in_oversized_cluster_names_node_count() {
        let view = view_of(
            (1..=4)
                .map(|db| {
                    failed_node(
                        db,
                        &format!("dev-pg-app001-db{db:03}.sto1.example.com"),
                        Role::Unknown,
                        None,
                    )
                })
                .collect(),
        );

        assert_eq!(view.reason.short, "NoNodesReachable (4 nodes, expected 3)");
        assert_eq!(
            details_of(&view),
            serde_json::json!({ "node_count": 4, "expected_node_count": 3 })
        );
    }

    #[test]
    fn three_node_reasons_carry_no_node_count() {
        let no_primary = view_of(vec![
            replica_node(1, DB001),
            replica_node(2, DB002),
            replica_node(3, DB003),
        ]);
        let unreachable = view_of(vec![
            failed_node(1, DB001, Role::Unknown, None),
            failed_node(2, DB002, Role::Unknown, None),
            failed_node(3, DB003, Role::Unknown, None),
        ]);
        let primary_unread = build_cluster_view(&analyze_cluster(
            cluster_with_only_db001_unknown_primary(Some(DbErrorKind::QueryFailed)),
        ));

        assert_eq!(no_primary.reason.short, "NoPrimary");
        assert_eq!(no_primary.reason.details_json, "{}");
        assert_eq!(unreachable.reason.short, "NoNodesReachable");
        assert_eq!(unreachable.reason.details_json, "{}");
        assert_eq!(
            unreachable.replicas_content(RenderMode::Plain),
            "?/2 (0 reachable)"
        );
        assert_eq!(
            primary_unread.reason.short,
            "PrimaryHealthCheckFailed: db001@sto1 (query failed)"
        );
        assert_eq!(
            details_of(&primary_unread),
            serde_json::json!({ "node": DB001, "cause": "QueryFailed" })
        );
    }

    /// db001 and db002 both on TL 12 with no follower; db003 unreachable.
    fn equal_timelines_without_followers() -> Vec<AnalyzedNode> {
        vec![
            candidate_on(1, 12, PrimaryHealthBuilder::new()),
            candidate_on(2, 12, PrimaryHealthBuilder::new()),
            db003_unreachable(),
        ]
    }

    /// The fallthrough guard refuses: db003 last streamed from db001 past the fork.
    fn refused_by_the_fallthrough_guard() -> Vec<AnalyzedNode> {
        vec![
            lower_timeline_primary(
                PrimaryHealthBuilder::new().with_followers(&[DB003_APPLICATION_NAME]),
            ),
            higher_timeline_primary(PrimaryHealthBuilder::new()),
            db003_replica(db003_stale_on_db001().with_flushed_lsn(PAST_THE_FORK)),
        ]
    }

    /// db002 on TL 12 with db003 as its gated follower; db001 on TL 11 with
    /// `db001_health`.
    fn db003_following_db002(db001_health: PrimaryHealthBuilder) -> Vec<AnalyzedNode> {
        vec![
            lower_timeline_primary(db001_health),
            higher_timeline_primary(
                PrimaryHealthBuilder::new().with_followers(&[DB003_APPLICATION_NAME]),
            ),
            db003_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(12)
                    .with_sender_host(&db002_ip()),
            ),
        ]
    }

    /// A `Both` result a sanity gate refuses: the label is db002, second by name.
    fn resolved_then_refused_by_a_sanity_gate() -> Vec<AnalyzedNode> {
        db003_following_db002(PrimaryHealthBuilder::new().with_synchronous_commit("off"))
    }

    fn designated_higher_timeline_with_follower() -> Vec<AnalyzedNode> {
        db003_following_db002(PrimaryHealthBuilder::new())
    }

    /// Every surface a split brain is reported on, as an operator or script reads it.
    #[derive(Debug, PartialEq)]
    struct Surfaces {
        primary_plain: String,
        primary_sigils: String,
        replicas_plain: String,
        replicas_sigils: String,
        csv_fields: Vec<String>,
        details_json: String,
        log_event: BTreeMap<String, String>,
    }

    fn surfaces(nodes: Vec<AnalyzedNode>) -> Surfaces {
        let health = analyze_cluster(
            ClusterBuilder::new("dev-pg-app001")
                .with_nodes(nodes)
                .build(),
        );
        let Some(ClusterVerdict::SplitBrain(info)) = health.cluster().verdict.cluster_verdict()
        else {
            panic!("expected a SplitBrain cluster verdict, got {health:?}");
        };
        let view = build_cluster_view(&health);

        Surfaces {
            primary_plain: view.primary_content(RenderMode::Plain),
            primary_sigils: view.primary_content(RenderMode::WithSigils),
            replicas_plain: view.replicas_content(RenderMode::Plain),
            replicas_sigils: view.replicas_content(RenderMode::WithSigils),
            csv_fields: crate::v2::writer::csv::fields(&view).to_vec(),
            details_json: view.reason.details_json.clone(),
            log_event: emitted_fields(&split_brain_event(info)),
        }
    }

    /// The fields the event carries, each as the log line prints it.
    fn emitted_fields(event: &SplitBrainEvent<'_>) -> BTreeMap<String, String> {
        [
            ("true_primary", event.true_primary.map(str::to_owned)),
            (
                "stale_primaries",
                event.stale_primaries.map(|stale| format!("{stale:?}")),
            ),
            (
                "candidates",
                event.candidates.as_ref().map(|c| format!("{c:?}")),
            ),
            ("resolution", Some(event.resolution.to_owned())),
            (
                "resolution_detail",
                event.resolution_detail.map(|detail| format!("{detail:?}")),
            ),
            ("confidence", Some(format!("{:?}", event.confidence))),
        ]
        .into_iter()
        .filter_map(|(name, value)| Some((name.to_owned(), value?)))
        .collect()
    }

    fn log_event(fields: &[(&str, &str)]) -> BTreeMap<String, String> {
        fields
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    /// `template` with `<db001>`..`<db003>` replaced by the full node names.
    fn details_json(template: &str) -> String {
        template
            .replace("<db001>", DB001)
            .replace("<db002>", DB002)
            .replace("<db003>", DB003)
    }

    /// The CSV columns after `scan_time` of a critical row without a lag.
    fn csv_fields(primary: &str, replicas: &str, reason: &str, details_json: &str) -> Vec<String> {
        [
            "CRITICAL",
            "dev-pg-app001",
            primary,
            replicas,
            "",
            reason,
            details_json,
        ]
        .map(str::to_owned)
        .to_vec()
    }

    fn assert_same_in_reversed_node_order(nodes: fn() -> Vec<AnalyzedNode>, expected: &Surfaces) {
        let mut reversed = nodes();
        reversed.reverse();

        assert_eq!(&surfaces(nodes()), expected);
        assert_eq!(&surfaces(reversed), expected);
    }

    const QUORUM_UNSATISFIED_ON_DB001: &str =
        r#"{"PrimaryQuorumUnsatisfied":{"primary":"<db001>","required":1,"observed":0}}"#;
    const QUORUM_UNSATISFIED_ON_DB002: &str =
        r#"{"PrimaryQuorumUnsatisfied":{"primary":"<db002>","required":1,"observed":0}}"#;
    const DB003_FLUSHING_FOR_DB002: &str =
        r#"{"BidirectionalFlushingConfirmed":{"primary":"<db002>","replica":"<db003>"}}"#;
    const BOTH_FOLLOWED_BY_DB003: &str = r#"{"Both":{"true_primary_timeline":12,"stale_timeline":11,"replicas_following_true":["<db003>"],"fork_lsn":"48F/70000000"}}"#;

    #[test]
    fn equal_timelines_without_followers_names_both_candidates_on_every_surface() {
        const REASON: &str =
            "CONFLICTING/SplitBrain: cannot determine true primary (insufficient evidence)";
        let details = details_json(&format!(
            r#"{{"true_primary":null,"stale_primaries":[],"candidates":["<db001>","<db002>"],"resolution":"Indeterminate","confidence":"Conflicting","findings":[{QUORUM_UNSATISFIED_ON_DB001},{QUORUM_UNSATISFIED_ON_DB002}]}}"#
        ));

        assert_same_in_reversed_node_order(
            equal_timelines_without_followers,
            &Surfaces {
                primary_plain: "? db001@sto1/db002@sto2".to_owned(),
                primary_sigils: "? db001@sto1/db002@sto2".to_owned(),
                replicas_plain: "-".to_owned(),
                replicas_sigils: "-".to_owned(),
                csv_fields: csv_fields("? db001@sto1/db002@sto2", "-", REASON, &details),
                log_event: log_event(&[
                    ("candidates", &format!("[{DB001:?}, {DB002:?}]")),
                    ("resolution", "Indeterminate"),
                    ("confidence", "Conflicting"),
                ]),
                details_json: details,
            },
        );
    }

    #[test]
    fn fallthrough_guard_refusal_names_both_candidates_on_every_surface() {
        const REASON: &str = "REFUSE/SplitBrain: db003@sto3 holds WAL up to 48F/70000028 on \
                              TL=11, past the fork at 48F/70000000; acknowledged writes may \
                              exist only on TL=11; db001@sto1 reports db003@sto3 streaming, \
                              unconfirmed from the replica side; cannot resolve";
        let db001_row =
            serde_json::to_string(&unconfirmed_row(&refused_by_the_fallthrough_guard()[0]))
                .unwrap();
        let details = details_json(&format!(
            r#"{{"true_primary":null,"stale_primaries":[],"candidates":["<db001>","<db002>"],"resolution":"Indeterminate","confidence":"Refuse","findings":[{{"ReplicaWalReceiverStale":{{"replica":"<db003>","claimed_sender":"<db001>"}}}},{QUORUM_UNSATISFIED_ON_DB001},{QUORUM_UNSATISFIED_ON_DB002},{{"DivergentReplicaWal":{{"replica_node":"<db003>","replica_received_tli":11,"replica_flushed_lsn":"48F/70000028","fork_tli":11,"fork_lsn":"48F/70000000"}}}},{db001_row}]}}"#
        ));

        assert_same_in_reversed_node_order(
            refused_by_the_fallthrough_guard,
            &Surfaces {
                primary_plain: "? db001@sto1/db002@sto2".to_owned(),
                primary_sigils: "? db001@sto1\u{b9}\u{b9}/db002@sto2\u{b9}\u{b2}".to_owned(),
                replicas_plain: "-".to_owned(),
                replicas_sigils: "-".to_owned(),
                csv_fields: csv_fields("? db001@sto1/db002@sto2", "-", REASON, &details),
                log_event: log_event(&[
                    ("candidates", &format!("[{DB001:?}, {DB002:?}]")),
                    ("resolution", "Indeterminate"),
                    ("confidence", "Refuse"),
                ]),
                details_json: details,
            },
        );
    }

    #[test]
    fn three_primaries_refusal_names_all_three_candidates_on_every_surface() {
        let details = details_json(
            r#"{"true_primary":null,"stale_primaries":[],"candidates":["<db001>","<db002>","<db003>"],"resolution":"Indeterminate","confidence":"Refuse","findings":[{"TooManyPrimaries":{"primaries":["<db001>","<db002>","<db003>"]}}]}"#,
        );

        assert_same_in_reversed_node_order(
            || three_primaries([13, 12, 11]),
            &Surfaces {
                primary_plain: "? db001@sto1/db002@sto2/db003@sto3".to_owned(),
                primary_sigils: "? db001@sto1\u{b9}\u{b3}/db002@sto2\u{b9}\u{b2}/\
                                 db003@sto3\u{b9}\u{b9}"
                    .to_owned(),
                replicas_plain: "-".to_owned(),
                replicas_sigils: "-".to_owned(),
                csv_fields: csv_fields(
                    "? db001@sto1/db002@sto2/db003@sto3",
                    "-",
                    REFUSE_THREE_PRIMARIES,
                    &details,
                ),
                log_event: log_event(&[
                    ("candidates", &format!("[{DB001:?}, {DB002:?}, {DB003:?}]")),
                    ("resolution", "Indeterminate"),
                    ("confidence", "Refuse"),
                ]),
                details_json: details,
            },
        );
    }

    #[test]
    fn sanity_gate_refusal_of_a_resolved_result_withholds_the_pick_on_every_surface() {
        const REASON: &str = "REFUSE/SplitBrain: synchronous_commit=off on \
                              dev-pg-app001-db001.sto1.example.com";
        let details = details_json(&format!(
            r#"{{"true_primary":null,"stale_primaries":[],"candidates":["<db001>","<db002>"],"resolution":{BOTH_FOLLOWED_BY_DB003},"confidence":"Refuse","findings":[{{"SynchronousCommitWeakened":{{"primary":"<db001>","value":"off"}}}},{DB003_FLUSHING_FOR_DB002},{QUORUM_UNSATISFIED_ON_DB001}]}}"#
        ));

        assert_same_in_reversed_node_order(
            resolved_then_refused_by_a_sanity_gate,
            &Surfaces {
                primary_plain: "? db001@sto1/db002@sto2".to_owned(),
                primary_sigils: "? db001@sto1\u{b9}\u{b9}/db002@sto2\u{b9}\u{b2}".to_owned(),
                replicas_plain: "db003@sto3->?".to_owned(),
                replicas_sigils: "db003@sto3->?".to_owned(),
                csv_fields: csv_fields(
                    "? db001@sto1/db002@sto2",
                    "db003@sto3->?",
                    REASON,
                    &details,
                ),
                log_event: log_event(&[
                    ("candidates", &format!("[{DB001:?}, {DB002:?}]")),
                    ("resolution", "Both"),
                    ("confidence", "Refuse"),
                ]),
                details_json: details,
            },
        );
    }

    #[test]
    fn refused_replica_following_on_equal_timelines_withholds_the_pick() {
        let nodes = || {
            vec![
                candidate_on(
                    1,
                    12,
                    PrimaryHealthBuilder::new().with_synchronous_commit("off"),
                ),
                candidate_on(
                    2,
                    12,
                    PrimaryHealthBuilder::new().with_followers(&[DB003_APPLICATION_NAME]),
                ),
                db003_replica(
                    ReplicaHealthBuilder::new()
                        .with_timeline(12)
                        .with_sender_host(&db002_ip()),
                ),
            ]
        };
        let mut reversed = nodes();
        reversed.reverse();

        for nodes in [nodes(), reversed] {
            let health = analyze_cluster(
                ClusterBuilder::new("dev-pg-app001")
                    .with_nodes(nodes)
                    .build(),
            );
            let Some(ClusterVerdict::SplitBrain(info)) = health.cluster().verdict.cluster_verdict()
            else {
                panic!("expected a SplitBrain cluster verdict, got {health:?}");
            };
            assert_eq!(
                info.resolution,
                SplitBrainResolution::ReplicaFollowing {
                    replicas_following_true: vec![DB003.to_owned()],
                }
            );
            assert_eq!(info.confidence, Confidence::Refuse);
            assert_eq!(info.true_primary, DB002);

            let view = build_cluster_view(&health);

            for mode in [RenderMode::Plain, RenderMode::WithSigils] {
                assert_eq!(view.primary_content(mode), "? db001@sto1/db002@sto2");
                assert_eq!(view.replicas_content(mode), "db003@sto3->?");
            }
        }
    }

    #[test]
    fn designated_result_keeps_the_pick_on_every_surface() {
        const REASON: &str = "SplitBrain: keep db002@sto2 (TL=12, has quorum), \
                              demote db001@sto1 (TL=11, quorum unsatisfied)";
        let details = details_json(&format!(
            r#"{{"true_primary":"<db002>","stale_primaries":["<db001>"],"resolution":{BOTH_FOLLOWED_BY_DB003},"confidence":"BestEffort","findings":[{DB003_FLUSHING_FOR_DB002},{QUORUM_UNSATISFIED_ON_DB001}]}}"#
        ));

        assert_same_in_reversed_node_order(
            designated_higher_timeline_with_follower,
            &Surfaces {
                primary_plain: "db002@sto2 vs db001@sto1".to_owned(),
                primary_sigils: "db002@sto2\u{b9}\u{b2} vs db001@sto1\u{b9}\u{b9}".to_owned(),
                replicas_plain: "db003@sto3->db002@sto2".to_owned(),
                replicas_sigils: "db003@sto3->db002@sto2".to_owned(),
                csv_fields: csv_fields(
                    "db002@sto2 vs db001@sto1",
                    "db003@sto3->db002@sto2",
                    REASON,
                    &details,
                ),
                log_event: log_event(&[
                    ("true_primary", DB002),
                    ("stale_primaries", &format!("[{DB001:?}]")),
                    ("resolution", "Both"),
                    (
                        "resolution_detail",
                        &format!(
                            "Both {{ true_primary_timeline: 12, stale_timeline: 11, \
                             replicas_following_true: [{DB003:?}], fork_lsn: Some({FORK_LSN:?}) }}"
                        ),
                    ),
                    ("confidence", "BestEffort"),
                ]),
                details_json: details,
            },
        );
    }

    fn every_resolution() -> Vec<SplitBrainResolution> {
        let replicas_following_true = vec![DB003.to_owned()];
        vec![
            SplitBrainResolution::HigherTimeline {
                true_primary_timeline: 12,
                stale_timeline: 11,
                fork_lsn: None,
            },
            SplitBrainResolution::ReplicaFollowing {
                replicas_following_true: replicas_following_true.clone(),
            },
            SplitBrainResolution::Both {
                true_primary_timeline: 12,
                stale_timeline: 11,
                replicas_following_true: replicas_following_true.clone(),
                fork_lsn: None,
            },
            SplitBrainResolution::LowerTimelineHasQuorum {
                true_primary_timeline: 11,
                stale_timeline: 12,
                replicas_following_true,
                fork_lsn: None,
            },
            SplitBrainResolution::Indeterminate,
        ]
    }

    /// What the row and the details show for `info`, in both render modes.
    fn rendered(info: &SplitBrainInfo, nodes: &[AnalyzedNode]) -> Vec<String> {
        let (primary, replicas) = split_brain_views(info, nodes);
        vec![
            primary.render(RenderMode::Plain),
            primary.render(RenderMode::WithSigils),
            replicas.render(RenderMode::Plain),
            replicas.render(RenderMode::WithSigils),
            split_brain_details(info),
        ]
    }

    #[test]
    fn undesignated_output_does_not_depend_on_which_candidate_carries_the_label() {
        use strum::IntoEnumIterator as _;

        let nodes = three_primaries([13, 12, 11]);
        let candidates = [DB001, DB002, DB003];
        let mut undesignated = 0;

        for candidate_count in [2, 3] {
            let candidates = &candidates[..candidate_count];
            for resolution in every_resolution() {
                for confidence in Confidence::iter() {
                    let labelled = |label: &str| SplitBrainInfo {
                        true_primary: label.to_owned(),
                        stale_primaries: candidates
                            .iter()
                            .rev()
                            .filter(|candidate| **candidate != label)
                            .map(|candidate| (*candidate).to_owned())
                            .collect(),
                        resolution: resolution.clone(),
                        confidence,
                        findings: Vec::new(),
                    };
                    if labelled(DB001).designates_primary() {
                        continue;
                    }
                    undesignated += 1;

                    let expected = rendered(&labelled(DB001), &nodes);
                    let names: Vec<String> = candidates
                        .iter()
                        .map(|candidate| extract_db_number(candidate))
                        .collect();
                    assert_eq!(expected[0], format!("? {}", names.join("/")));
                    assert!(expected[1].starts_with("? db001@sto1"), "{expected:?}");
                    assert!(!expected[2].contains("->db"), "{expected:?}");
                    assert!(!expected[3].contains("->db"), "{expected:?}");
                    let details: serde_json::Value = serde_json::from_str(&expected[4]).unwrap();
                    assert_eq!(details["true_primary"], serde_json::Value::Null);
                    assert_eq!(details["stale_primaries"], serde_json::json!([]));
                    assert_eq!(details["candidates"], serde_json::json!(candidates));

                    for label in candidates {
                        assert_eq!(
                            rendered(&labelled(label), &nodes),
                            expected,
                            "label on {label}, {resolution:?}, {confidence:?}"
                        );
                    }
                }
            }
        }

        // Indeterminate at each of the three confidences plus four resolved
        // variants refused, for two and for three candidates.
        assert_eq!(undesignated, 14);
    }
}
