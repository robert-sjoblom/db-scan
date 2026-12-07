use std::collections::BTreeMap;

use crate::{
    errors::DbErrorKind,
    v2::{
        analyze::{
            AnalyzedCluster, ClusterHealth, ClusterVerdict, Confidence, NodeVerdict, Reason,
            SplitBrainFinding, SplitBrainInfo, SplitBrainResolution, Verdict,
        },
        cluster::EXPECTED_NODE_COUNT,
        scan::{
            AnalyzedNode, disk_check::DiskCheckOutcome, health_check_primary::ReplicationConnection,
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
            let show_tl = timelines_differ(&cluster.cluster.nodes);
            let true_tl = if show_tl {
                find_node_timeline(&info.true_primary, &cluster.cluster.nodes)
            } else {
                None
            };
            let stale: Vec<NodeView> = info
                .stale_primaries
                .iter()
                .map(|s| {
                    let tl = if show_tl {
                        find_node_timeline(s, &cluster.cluster.nodes)
                    } else {
                        None
                    };
                    NodeView {
                        display: extract_db_number(s),
                        timeline: tl,
                    }
                })
                .collect();
            let primary = PrimaryView::SplitBrain {
                true_primary: NodeView {
                    display: extract_db_number(&info.true_primary),
                    timeline: true_tl,
                },
                stale,
            };
            let replicas = build_split_brain_replicas(info);
            (primary, replicas)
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
            let true_primary_display = extract_db_number(&info.true_primary);
            let pairs: Vec<(NodeView, NodeView)> = replicas_following_true
                .iter()
                .map(|r| {
                    (
                        NodeView {
                            display: extract_db_number(r),
                            timeline: None,
                        },
                        NodeView {
                            display: true_primary_display.clone(),
                            timeline: None,
                        },
                    )
                })
                .collect();
            if pairs.is_empty() {
                ReplicasView::None
            } else {
                ReplicasView::SplitBrainFollowing(pairs)
            }
        }
        SplitBrainResolution::HigherTimeline { .. } | SplitBrainResolution::Indeterminate => {
            ReplicasView::None
        }
    }
}

fn build_reason_view(reason: Reason, cluster: &AnalyzedCluster) -> ReasonView {
    let (short, details_json) = format_reason(reason, &cluster.verdict);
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

fn log_critical(cluster: &AnalyzedCluster, reason: Reason, reason_str: &str) {
    let name = cluster.name();
    match reason {
        Reason::SplitBrain => {
            let Some(ClusterVerdict::SplitBrain(info)) = cluster.verdict.cluster_verdict() else {
                unreachable!("Reason::SplitBrain implies ClusterVerdict::SplitBrain");
            };
            tracing::error!(
                cluster = %name,
                reason = %reason_str,
                true_primary = %info.true_primary,
                stale_primaries = ?info.stale_primaries,
                resolution = ?info.resolution,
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
fn format_reason(reason: Reason, verdict: &Verdict) -> (String, String) {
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
            split_brain_reason(info)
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
fn split_brain_reason(info: &SplitBrainInfo) -> (String, String) {
    let short = match info.confidence {
        Confidence::Refuse => format_refuse(info),
        Confidence::Conflicting => format!("CONFLICTING/{}", format_resolution(info)),
        Confidence::BestEffort => format_resolution(info),
    };
    let details = serde_json::to_string(info).unwrap_or_else(|_| "{}".to_owned());
    (short, details)
}

/// Names the sanity gate that failed. The resolution text is suppressed so an
/// operator cannot act on a winner pick the resolver refuses to stand behind.
fn format_refuse(info: &SplitBrainInfo) -> String {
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
            | SplitBrainFinding::DivergentReplicaWal { .. } => None,
        })
        .unwrap_or_else(|| "sanity gate failed".to_owned());

    format!("REFUSE/SplitBrain: {}", gate)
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
fn format_resolution(info: &SplitBrainInfo) -> String {
    let true_primary = extract_db_number(&info.true_primary);
    let true_quorum = quorum_clause(info, &info.true_primary);
    let stale_name = info.stale_primaries.first().map_or("", String::as_str);
    let stale = extract_db_number(stale_name);
    let stale_quorum = quorum_clause(info, stale_name);

    match &info.resolution {
        SplitBrainResolution::Both {
            true_primary_timeline,
            stale_timeline,
            ..
        } => format!(
            "SplitBrain: keep {true_primary} (TL={true_primary_timeline}, {true_quorum}), \
             demote {stale} (TL={stale_timeline}, {stale_quorum})"
        ),
        SplitBrainResolution::LowerTimelineHasQuorum {
            true_primary_timeline,
            stale_timeline,
            ..
        } => format!(
            "SplitBrain: keep {true_primary} (lower TL={true_primary_timeline}, {true_quorum}), \
             fence {stale} (TL={stale_timeline}, {stale_quorum})"
        ),
        SplitBrainResolution::HigherTimeline {
            true_primary_timeline,
            stale_timeline,
            ..
        } => format!(
            "SplitBrain: keep {true_primary} (TL={true_primary_timeline}, {true_quorum}), \
             demote {stale} (TL={stale_timeline}, {stale_quorum}); no live replicas"
        ),
        SplitBrainResolution::ReplicaFollowing { .. } => format!(
            "SplitBrain: keep {true_primary} ({true_quorum}), demote {stale} ({stale_quorum}); \
             same TL"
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
    use crate::{
        errors::DbErrorKind,
        v2::{
            analyze::{Confidence, SplitBrainFinding, analyze_cluster},
            cluster::Cluster,
            scan::Role,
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

        let (short, _) = split_brain_reason(&info);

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

        let (short, _) = split_brain_reason(&info);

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

        let (short, _) = split_brain_reason(&info);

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

        let (_, details) = split_brain_reason(&info);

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

        let (_, details) = split_brain_reason(&info);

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

        let (short, _) = split_brain_reason(&info);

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

        let (short, _) = split_brain_reason(&info);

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

        let (short, _) = split_brain_reason(&info);

        assert!(!short.contains("has quorum"), "short was: {short}");
        assert!(
            short.contains("keep db002 (TL=11, quorum unsatisfied)"),
            "short was: {short}"
        );
        assert!(short.ends_with("; no live replicas"), "short was: {short}");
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

        let (short, _) = split_brain_reason(&info);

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

        let (short, details) = split_brain_reason(&info);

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

        let (short, details) = format_reason(Reason::ReducedRedundancy, &cluster.verdict);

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
                "CRITICAL dev-pg-app001 db001@sto1 vs db002@sto2 -        -   \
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
}
