use std::collections::HashMap;

use serde::Serialize;

use crate::{
    errors::DbErrorKind,
    v2::{
        analyze::{
            NodeName,
            checks::parse_lsn,
            get_timeline,
            sync_standby_names::{Quorum, parse},
        },
        scan::{
            AnalyzedNode, Role,
            health_check_primary::{
                PrimaryHealthCheckResult, ReplicationConnection, ReplicationState,
            },
            health_check_replica::{ReplicaHealthCheckResult, WalReceiverInfo},
        },
    },
};

const WEAKENED_SYNCHRONOUS_COMMIT: [&str; 4] = ["local", "off", "remote_write", ""];

/// How split-brain was resolved.
///
/// On the variants that carry two timelines, `fork_lsn` is where the lower timeline
/// ended and the higher one forked off, read from the higher-TL primary's timeline
/// history. It is None when that history has no entry for the lower timeline, which
/// means the higher timeline forked from an ancestor rather than from the lower
/// timeline itself.
#[derive(Debug, Eq, PartialEq, Clone, Serialize)]
pub enum SplitBrainResolution {
    /// Higher timeline indicates the true primary (most recent promotion).
    HigherTimeline {
        true_primary_timeline: i32,
        stale_timeline: i32,
        fork_lsn: Option<String>,
    },
    /// Replicas are streaming from the true primary.
    ReplicaFollowing {
        replicas_following_true: Vec<NodeName>,
    },
    /// Both timeline and replica evidence agree.
    Both {
        true_primary_timeline: i32,
        stale_timeline: i32,
        replicas_following_true: Vec<NodeName>,
        fork_lsn: Option<String>,
    },
    /// A live replica is flushing for the lower-timeline primary, which therefore has
    /// quorum; the higher-timeline primary was isolated after its promotion.
    LowerTimelineHasQuorum {
        true_primary_timeline: i32,
        stale_timeline: i32,
        replicas_following_true: Vec<NodeName>,
        fork_lsn: Option<String>,
    },
    /// Cannot determine true primary - timelines equal with no replica evidence,
    /// a candidate primary's health check failed, the cluster does not have
    /// the expected number of nodes, more than two nodes claim primary, or the
    /// timelines differ and unconfirmed replication evidence contradicts keeping
    /// the higher one.
    Indeterminate,
}

impl SplitBrainResolution {
    pub(crate) fn variant_name(&self) -> &'static str {
        match self {
            SplitBrainResolution::HigherTimeline { .. } => "HigherTimeline",
            SplitBrainResolution::ReplicaFollowing { .. } => "ReplicaFollowing",
            SplitBrainResolution::Both { .. } => "Both",
            SplitBrainResolution::LowerTimelineHasQuorum { .. } => "LowerTimelineHasQuorum",
            SplitBrainResolution::Indeterminate => "Indeterminate",
        }
    }
}

/// Information extracted from timeline analysis of multiple primaries.
///
/// Used during split-brain resolution to categorize primaries by their timeline.
struct TimelineInfo<'a> {
    /// The highest timeline ID found among primaries.
    highest_timeline: i32,
    /// The primary node with the highest timeline (first one if multiple).
    highest_timeline_node: &'a AnalyzedNode,
    /// Primaries that share the highest timeline (could be multiple if equal).
    primaries_with_highest_timeline: Vec<(&'a AnalyzedNode, i32)>,
    /// Primaries with timelines lower than the highest (stale primaries).
    primaries_with_lower_timeline: Vec<(&'a AnalyzedNode, i32)>,
}

/// Information about a split-brain scenario and its resolution.
#[derive(Debug, Eq, PartialEq, Clone, Serialize)]
pub struct SplitBrainInfo {
    /// The node determined to be the true primary based on timeline analysis.
    pub true_primary: NodeName,
    /// The node(s) that are stale primaries (should be demoted).
    pub stale_primaries: Vec<NodeName>,
    /// How the true primary was determined.
    pub resolution: SplitBrainResolution,
    pub confidence: Confidence,
    pub findings: Vec<SplitBrainFinding>,
}

impl SplitBrainInfo {
    /// False when the resolver stands behind no candidate: the evidence was
    /// inconclusive (`Indeterminate`) or a gate or guard declined to interpret it
    /// (`Refuse`). `true_primary` is then a label only, and every output surface
    /// shows `candidates()` in its place.
    pub(crate) fn designates_primary(&self) -> bool {
        match (&self.resolution, self.confidence) {
            (SplitBrainResolution::Indeterminate, _) | (_, Confidence::Refuse) => false,
            (
                SplitBrainResolution::HigherTimeline { .. }
                | SplitBrainResolution::ReplicaFollowing { .. }
                | SplitBrainResolution::Both { .. }
                | SplitBrainResolution::LowerTimelineHasQuorum { .. },
                Confidence::Conflicting | Confidence::BestEffort,
            ) => true,
        }
    }

    /// Every node claiming primary, in name order.
    pub(crate) fn candidates(&self) -> Vec<&NodeName> {
        candidates_in_name_order(&self.true_primary, &self.stale_primaries)
    }
}

pub(crate) fn candidates_in_name_order<'a>(
    true_primary: &'a NodeName,
    stale_primaries: &'a [NodeName],
) -> Vec<&'a NodeName> {
    let mut candidates: Vec<&NodeName> = std::iter::once(true_primary)
        .chain(stale_primaries)
        .collect();
    candidates.sort();
    candidates
}

#[derive(Debug, Eq, PartialEq, Ord, PartialOrd, Copy, Clone, Serialize)]
#[cfg_attr(test, derive(strum::EnumIter))]
pub enum Confidence {
    Refuse,
    Conflicting,
    BestEffort,
}

/// Structured finding attached to a split-brain resolution.
/// Categories defined in ADR-002 §4.
#[derive(Debug, Eq, PartialEq, Clone, Serialize)]
pub enum SplitBrainFinding {
    SystemIdentifierMismatch {
        nodes: Vec<NodeName>,
    },
    SynchronousCommitWeakened {
        primary: NodeName,
        value: String,
    },
    SyncQuorumDisabled {
        primary: NodeName,
    },
    ReplicaWalReceiverStale {
        replica: NodeName,
        claimed_sender: NodeName,
    },
    PrimaryDoesNotSeeReplica(ReplicationLink),
    BidirectionalFlushingConfirmed(ReplicationLink),
    ReplicaInCatchup(ReplicationLink),
    PrimaryQuorumUnsatisfied {
        primary: NodeName,
        required: u32,
        observed: u32,
    },
    /// A replica whose `wal_receiver` is on a timeline other than the highest
    /// reports a position past the point where the highest timeline's lineage left
    /// that timeline.
    /// `fork_tli` is the timeline that ended at `fork_lsn`; `replica_flushed_lsn`
    /// is the furthest of the positions the replica reports (flushed, received,
    /// replayed).
    DivergentReplicaWal {
        replica_node: NodeName,
        replica_received_tli: i32,
        replica_flushed_lsn: String,
        fork_tli: i32,
        fork_lsn: String,
    },
    /// A replica is live-streaming by its own `wal_receiver` from a host and port
    /// that match no candidate primary. Which primary it acks for is unknown unless
    /// `received_tli` is the highest timeline.
    ReplicaStreamingFromUnknownSender {
        replica: NodeName,
        sender_host: String,
        sender_port: i32,
        received_tli: i32,
    },
    /// A candidate primary's `pg_stat_replication` has a row that may be live and
    /// that no replica's own `wal_receiver` confirmed.
    PrimaryReportsUnconfirmedReplica {
        primary: NodeName,
        application_name: String,
        client_addr: Option<String>,
        state: ReplicationState,
    },
    /// A replica's `wal_receiver` is on a timeline other than the highest and its
    /// position cannot be placed against the higher timeline's fork. With `fork_lsn`
    /// None the higher-timeline primary's history records no fork from that
    /// timeline; otherwise an LSN could not be read.
    ReplicaForkPositionUnknown {
        replica: NodeName,
        received_tli: i32,
        higher_timeline_primary: NodeName,
        fork_lsn: Option<String>,
    },
    /// A candidate primary answered `pg_is_in_recovery()` = false and then failed
    /// its health check, so its timeline, followers and sync settings are unread.
    PrimaryHealthUnavailable {
        node: NodeName,
        cause: Option<DbErrorKind>,
    },
    /// The cluster does not have the expected number of nodes. The resolution
    /// rules assume one primary and two replicas, so no winner is picked.
    UnexpectedNodeCount {
        node_count: usize,
    },
    /// More than two nodes are primaries with health data. The resolution rules
    /// weigh one primary against one other, and such verdicts do not combine into
    /// one over three, so no winner is picked. `primaries` is in name order.
    TooManyPrimaries {
        primaries: Vec<NodeName>,
    },
}

#[derive(Debug, Serialize, Clone, Eq, PartialEq)]
pub struct ReplicationLink {
    pub primary: NodeName,
    pub replica: NodeName,
}

impl ReplicationLink {
    pub fn new<T: Into<NodeName>>(primary: T, replica: T) -> Self {
        Self {
            primary: primary.into(),
            replica: replica.into(),
        }
    }
}

/// Resolve a split-brain scenario by determining the true primary.
///
/// Resolution strategy:
/// 1. Compare timelines - higher timeline = more recent promotion
/// 2. Check which primary the replicas are streaming from (`received_tli`)
/// 3. If both agree, high confidence. If they disagree, prefer replica evidence.
///
/// The strategy compares two primaries. With more than two the result is
/// `Indeterminate` with a `TooManyPrimaries` finding and every candidate listed;
/// `true_primary` is the first by name and carries no evidence.
pub(super) fn resolve_split_brain(
    primaries: &[&AnalyzedNode],
    replicas: &[&AnalyzedNode],
) -> SplitBrainInfo {
    assert!(
        primaries.len() >= 2,
        "resolve_split_brain requires at least 2 primaries"
    );

    // Name order, so the findings read the same whatever order the scan returned
    // the nodes in.
    let mut primaries = primaries.to_vec();
    primaries.sort_by(|a, b| a.node_name.cmp(&b.node_name));
    let primaries = primaries.as_slice();

    if primaries.len() > 2 {
        let finding = SplitBrainFinding::TooManyPrimaries {
            primaries: primaries.iter().map(|p| p.node_name.clone()).collect(),
        };
        return refused(primaries, &[], vec![finding]);
    }

    let timeline_info = extract_timeline_info(primaries);

    let reference_sysid = reference_sysid(primaries);
    let mismatched_nodes = mismatched_sysid_nodes(primaries, replicas, reference_sysid.as_deref());

    let filtered_replicas = replicas
        .iter()
        .filter(|r| !mismatched_nodes.contains(&r.node_name))
        .copied()
        .collect::<Vec<_>>();

    let mut findings = if mismatched_nodes.is_empty() {
        Vec::new()
    } else {
        vec![SplitBrainFinding::SystemIdentifierMismatch {
            nodes: mismatched_nodes,
        }]
    };

    for p in primaries {
        let Some(h) = p.role.as_primary() else {
            continue;
        };
        let v = h
            .configuration
            .get("synchronous_commit")
            .map_or("", String::as_str);

        if WEAKENED_SYNCHRONOUS_COMMIT.contains(&v) {
            findings.push(SplitBrainFinding::SynchronousCommitWeakened {
                primary: p.node_name.clone(),
                value: v.to_owned(),
            });
        }

        // An empty/unparseable `synchronous_standby_names` means
        // `SyncStandbysDefined()` is false, so `synchronous_commit` fast-exits
        // without waiting on any standby -- the primary acks locally and
        // immediately regardless of its `synchronous_commit` setting. The
        // quorum-sync safety argument (an isolated primary acked nothing)
        // does not hold here, so this is Refuse-worthy independent of the
        // `synchronous_commit` check above.
        let synchronous_standby_names = h
            .configuration
            .get("synchronous_standby_names")
            .map_or("", String::as_str);
        if parse(synchronous_standby_names).is_none() {
            findings.push(SplitBrainFinding::SyncQuorumDisabled {
                primary: p.node_name.clone(),
            });
        }
    }

    let (replicas_following, following_findings) =
        build_replica_following_map(&timeline_info, filtered_replicas.as_slice());
    findings.extend(following_findings);
    findings.extend(emit_quorum_findings(primaries, &replicas_following));

    determine_true_primary(
        &timeline_info,
        &replicas_following,
        filtered_replicas.as_slice(),
        findings,
    )
}

/// Split brain where at least one candidate primary failed its health check.
///
/// Timelines, followers and sync settings of such a candidate are unread, so
/// comparing the remaining candidates could crown the wrong node. The result is
/// always `Indeterminate` with one `PrimaryHealthUnavailable` finding per unread
/// candidate. `true_primary` is the first candidate by name, the same tiebreak
/// the equal-timeline path uses, and carries no evidence.
pub(super) fn resolve_without_primary_health(
    primaries: &[&AnalyzedNode],
    unknown_primaries: &[&AnalyzedNode],
) -> SplitBrainInfo {
    assert!(
        !unknown_primaries.is_empty() && primaries.len() + unknown_primaries.len() >= 2,
        "resolve_without_primary_health requires at least 2 candidates, one without health data"
    );

    refused(primaries, unknown_primaries, Vec::new())
}

/// Split brain in a cluster whose node count is not the expected one.
///
/// The resolution rules assume one primary and two replicas; with any other
/// size the follower and timeline evidence can contradict itself, so the
/// candidates are left uncompared. The result is always `Indeterminate` with an
/// `UnexpectedNodeCount` finding, followed by one `PrimaryHealthUnavailable`
/// finding per unread candidate. `true_primary` is the first candidate by name
/// and carries no evidence.
pub(super) fn resolve_with_unexpected_node_count(
    primaries: &[&AnalyzedNode],
    unknown_primaries: &[&AnalyzedNode],
    node_count: usize,
) -> SplitBrainInfo {
    assert!(
        primaries.len() + unknown_primaries.len() >= 2,
        "resolve_with_unexpected_node_count requires at least 2 candidates"
    );

    refused(
        primaries,
        unknown_primaries,
        vec![SplitBrainFinding::UnexpectedNodeCount { node_count }],
    )
}

/// An unresolved split brain: every candidate listed in name order, `findings`
/// first and then one `PrimaryHealthUnavailable` per unread candidate.
fn refused(
    primaries: &[&AnalyzedNode],
    unknown_primaries: &[&AnalyzedNode],
    mut findings: Vec<SplitBrainFinding>,
) -> SplitBrainInfo {
    let by_name = |a: &&AnalyzedNode, b: &&AnalyzedNode| a.node_name.cmp(&b.node_name);

    let mut candidates: Vec<&AnalyzedNode> = primaries
        .iter()
        .chain(unknown_primaries.iter())
        .copied()
        .collect();
    candidates.sort_by(by_name);

    let mut unread = unknown_primaries.to_vec();
    unread.sort_by(by_name);
    findings.extend(
        unread
            .iter()
            .map(|n| SplitBrainFinding::PrimaryHealthUnavailable {
                node: n.node_name.clone(),
                cause: n.errors.first().copied(),
            }),
    );

    SplitBrainInfo {
        true_primary: candidates[0].node_name.clone(),
        stale_primaries: candidates
            .iter()
            .skip(1)
            .map(|n| n.node_name.clone())
            .collect(),
        resolution: SplitBrainResolution::Indeterminate,
        confidence: Confidence::Refuse,
        findings,
    }
}

/// Extract and categorize timeline information from primary nodes.
///
/// Sorts primaries by timeline (highest first) and partitions them into
/// those with the highest timeline and those with lower (stale) timelines.
fn extract_timeline_info<'a>(primaries: &[&'a AnalyzedNode]) -> TimelineInfo<'a> {
    // Extract timeline info from primaries
    let mut primary_timelines: Vec<(&AnalyzedNode, i32)> = primaries
        .iter()
        .filter_map(|p| get_timeline(p).map(|tl| (*p, tl)))
        .collect();

    // Highest timeline first; ties by node name so the equal-timeline pick is stable
    // across runs (ADR-002, Consequences).
    primary_timelines.sort_by(|a, b| {
        b.1.cmp(&a.1)
            .then_with(|| a.0.node_name.cmp(&b.0.node_name))
    });

    let highest_timeline = primary_timelines[0].1;
    let highest_timeline_node = primary_timelines[0].0;

    // Find primaries with the highest timeline (could be multiple if equal)
    let primaries_with_highest_timeline: Vec<_> = primary_timelines
        .iter()
        .filter(|(_, tl)| *tl == highest_timeline)
        .copied()
        .collect();

    // Find primaries with lower timelines
    let primaries_with_lower_timeline: Vec<_> = primary_timelines
        .iter()
        .filter(|(_, tl)| *tl < highest_timeline)
        .copied()
        .collect();

    TimelineInfo {
        highest_timeline,
        highest_timeline_node,
        primaries_with_highest_timeline,
        primaries_with_lower_timeline,
    }
}

/// Build a map of which replicas are bidirectionally streaming for each primary.
///
/// A replica counts as following a primary only when both sides of the streaming
/// connection look fresh.
///
///   - Replica side (authoritative): `wal_receiver` names this primary, status is
///     `streaming`/`catchup` and `last_msg_receipt_time` is within the freshness
///     threshold.
///   - Primary side (corroborating): `pg_stat_replication` has a row whose non-empty
///     `application_name` matches the replica's fleet application name (see
///     `fleet_application_name` -- `application_name` and `node_name` are different
///     namespaces and must be normalized before comparing), stat is `streaming`/`catchup`,
///     and `reply_time` is fresh
///
/// Outcomes:
///   - replica-side fails -> not following (silent).
///   - replica-side passes but primary-side fails -> not following + `PrimaryDoesNotSeeReplica`
///   - Both pass -> following + `BidirectionalFlushingConfirmed` (plus `ReplicaInCatchup`
///     if the primary-side state is `catchup`
///
/// Freshness compares each node's own `current_time` with timestamps read from that
/// same node, so the scanner's clock plays no part. `reply_time` is stamped by the
/// standby's clock, so the primary-side half is exposed to skew between the two nodes.
fn build_replica_following_map(
    timeline_info: &TimelineInfo<'_>,
    replicas: &[&AnalyzedNode],
) -> (HashMap<NodeName, Vec<NodeName>>, Vec<SplitBrainFinding>) {
    let mut findings = Vec::new();
    let mut following: HashMap<String, Vec<String>> = HashMap::new();

    // Iterate both highest- and lower-timeline primaries. A lower-TL primary with
    // a flushing replica is the `LowerTimelineHasQuorum` signal this module exist
    // to detect.
    let all_primaries = timeline_info
        .primaries_with_highest_timeline
        .iter()
        .chain(timeline_info.primaries_with_lower_timeline.iter())
        .map(|(p, _)| *p);

    for primary in all_primaries {
        let Some(p_health) = primary.role.as_primary() else {
            continue;
        };
        // Uses the primary's `wal_sender_timeout`; the replica row's lifetime actually
        // follows the standby's `wal_receiver_timeout`, which is not collected yet. Both
        // are 5min fleet-wide, so the threshold holds (ADR-002 §1).
        let threshold_ms = freshness_threshold_ms(p_health);

        for replica in replicas {
            let Role::Replica { health: r_health } = &replica.role else {
                continue;
            };
            let Some(wr) = &r_health.wal_receiver else {
                continue;
            };

            // Replica-side gate (authoritative). The `last_msg_receipt_time`
            // freshness check is what separates a live stream from a stale row:
            // a dead `wal_receiver` keeps its values until `wal_sender_timeout`
            // fires, so without this check `status="streaming"` alone would pass
            // on a connection that just died.
            let replica_passes = wr.sender_host == primary.ip_address.to_string()
                && wr.sender_port == 5432
                && receiver_is_live(wr, r_health, threshold_ms);

            if !replica_passes {
                // Only flag stale when the replica's `sender_host` named this
                // primary. Otherwise the replica isn't pointing here, and every
                // primary in the outer loop would emit a finding for every replica
                // that follows some *other* primary.
                if wr.sender_host == primary.ip_address.to_string() {
                    findings.push(SplitBrainFinding::ReplicaWalReceiverStale {
                        replica: replica.node_name.clone(),
                        claimed_sender: primary.node_name.clone(),
                    });
                }
                continue;
            }

            // primary-side gate (corroborating). Rejects:
            // - empty `application_name`; it's a pg default and matches indiscriminately
            // - `state=backup`: pg_basebackup clients, not replication consumers.
            let replica_application_name = fleet_application_name(&replica.node_name);
            let primary_row = p_health.replication.iter().find(|conn| {
                !conn.application_name.is_empty()
                    && conn.application_name == replica_application_name
                    && sender_row_is_live(conn, p_health, threshold_ms)
            });

            match primary_row {
                Some(row) => {
                    following
                        .entry(primary.node_name.clone())
                        .or_default()
                        .push(replica.node_name.clone());

                    findings.push(SplitBrainFinding::BidirectionalFlushingConfirmed(
                        ReplicationLink::new(&primary.node_name, &replica.node_name),
                    ));

                    if matches!(row.state, ReplicationState::Catchup) {
                        findings.push(SplitBrainFinding::ReplicaInCatchup(ReplicationLink::new(
                            &primary.node_name,
                            &replica.node_name,
                        )));
                    }
                }
                None => findings.push(SplitBrainFinding::PrimaryDoesNotSeeReplica(
                    ReplicationLink::new(&primary.node_name, &replica.node_name),
                )),
            }
        }
    }

    (following, findings)
}

/// Determine the true primary based on timeline and replica evidence.
///
/// Resolution strategy:
/// 1. If one primary has a higher timeline, it's likely the true primary
/// 2. Check which primary the replicas are streaming from
/// 3. Replica evidence can override timeline if replicas follow a lower-timeline primary
///    (indicates the higher-timeline primary was isolated after promotion)
fn determine_true_primary(
    timeline_info: &TimelineInfo<'_>,
    replicas_following: &HashMap<NodeName, Vec<NodeName>>,
    replicas: &[&AnalyzedNode],
    mut findings: Vec<SplitBrainFinding>,
) -> SplitBrainInfo {
    debug_assert_eq!(
        timeline_info.primaries_with_highest_timeline.len()
            + timeline_info.primaries_with_lower_timeline.len(),
        2,
        "determine_true_primary compares exactly 2 primaries"
    );

    let mut split_brain_info = if timeline_info.primaries_with_highest_timeline.len() == 1
        && !timeline_info.primaries_with_lower_timeline.is_empty()
    {
        resolve_with_different_timelines(timeline_info, replicas_following, replicas, &findings)
    } else if timeline_info.primaries_with_highest_timeline.len() > 1 {
        resolve_with_equal_timelines(timeline_info, replicas_following)
    } else {
        // Single primary with highest timeline, no stale ones (shouldn't happen with >= 2 primaries)
        let stale_primaries: Vec<NodeName> = timeline_info
            .primaries_with_highest_timeline
            .iter()
            .skip(1)
            .map(|(n, _)| n.node_name.clone())
            .collect();

        SplitBrainInfo {
            true_primary: timeline_info.highest_timeline_node.node_name.clone(),
            stale_primaries,
            resolution: SplitBrainResolution::Indeterminate,
            confidence: Confidence::BestEffort,
            findings: vec![],
        }
    };

    findings.append(&mut split_brain_info.findings);
    split_brain_info.findings = findings;

    // The resolver's own confidence is a floor: it refuses when a finding that is
    // only a contradiction on its own speaks against the pick it would have made.
    let true_primary = split_brain_info.true_primary.as_str();
    let confidence = split_brain_info
        .findings
        .iter()
        .map(|f| determine_confidence_level(f, true_primary))
        .fold(split_brain_info.confidence, Ord::min);

    split_brain_info.confidence = confidence;
    split_brain_info
}

fn determine_confidence_level(finding: &SplitBrainFinding, true_primary: &str) -> Confidence {
    match finding {
        SplitBrainFinding::SystemIdentifierMismatch { .. }
        | SplitBrainFinding::SynchronousCommitWeakened { .. }
        | SplitBrainFinding::SyncQuorumDisabled { .. }
        | SplitBrainFinding::DivergentReplicaWal { .. }
        | SplitBrainFinding::ReplicaForkPositionUnknown { .. }
        | SplitBrainFinding::PrimaryHealthUnavailable { .. }
        | SplitBrainFinding::UnexpectedNodeCount { .. }
        | SplitBrainFinding::TooManyPrimaries { .. } => Confidence::Refuse,
        // A quorum-blocked primary cannot have ack'd writes. When it's a stale
        // primary, that's the proof behind the resolution -- benign. When it's
        // the primary we elected, we're keeping one that can't currently ack:
        // shaky, but not a safety-model break, so Conflicting rather than Refuse.
        SplitBrainFinding::PrimaryQuorumUnsatisfied { primary, .. } => {
            if primary == true_primary {
                Confidence::Conflicting
            } else {
                Confidence::BestEffort
            }
        }
        // Contradictions a verdict can stand beside. The one-sided ones make
        // `resolve_with_different_timelines` refuse when they speak for a
        // lower-timeline primary; that floor is applied by the resolver, since this
        // mapping cannot tell which timeline a primary is on.
        SplitBrainFinding::ReplicaWalReceiverStale { .. }
        | SplitBrainFinding::PrimaryDoesNotSeeReplica(_)
        | SplitBrainFinding::PrimaryReportsUnconfirmedReplica { .. }
        | SplitBrainFinding::ReplicaStreamingFromUnknownSender { .. }
        | SplitBrainFinding::ReplicaInCatchup(_) => Confidence::Conflicting,
        SplitBrainFinding::BidirectionalFlushingConfirmed(_) => Confidence::BestEffort,
    }
}

/// Resolve split-brain when primaries have different timelines.
///
/// One primary has a higher timeline - but we still need to check if replicas disagree.
/// Replica evidence can override timeline analysis.
///
/// With no gated follower on either side the higher timeline is kept only when
/// nothing observed speaks against it; see `contradicts_timeline_pick`.
fn resolve_with_different_timelines(
    timeline_info: &TimelineInfo<'_>,
    replicas_following: &HashMap<NodeName, Vec<NodeName>>,
    replicas: &[&AnalyzedNode],
    gate_findings: &[SplitBrainFinding],
) -> SplitBrainInfo {
    let stale_tl = timeline_info.primaries_with_lower_timeline[0].1;
    let highest_tl_node = timeline_info.highest_timeline_node;
    let highest_tl = timeline_info.highest_timeline;
    // Some in the usual failover, where TL N+1 forked directly from TL N. None when
    // the higher timeline is a sibling of the lower one (a second promotion from a
    // common ancestor) or when the higher-timeline primary returned no history. A
    // failed history read never reaches the resolver (the node becomes
    // UnknownPrimary).
    let fork_lsn = highest_tl_node
        .role
        .as_primary()
        .and_then(|h| h.fork_lsn_for(stale_tl));

    let replicas_following_highest = replicas_following
        .get(&highest_tl_node.node_name)
        .cloned()
        .unwrap_or_default();

    // Check if any replicas are following a lower-timeline primary instead
    let mut replicas_following_stale: Vec<NodeName> = vec![];
    let mut stale_with_followers: Option<&AnalyzedNode> = None;

    for (stale_node, _) in &timeline_info.primaries_with_lower_timeline {
        if let Some(followers) = replicas_following.get(&stale_node.node_name)
            && !followers.is_empty()
        {
            replicas_following_stale.clone_from(followers);
            stale_with_followers = Some(*stale_node);
            break;
        }
    }

    if !replicas_following_stale.is_empty() && replicas_following_highest.is_empty() {
        // Replicas are following the lower-timeline primary - it's the real primary
        // The higher-timeline was likely isolated after a failed promotion
        let stale_node = stale_with_followers.unwrap();

        SplitBrainInfo {
            true_primary: stale_node.node_name.clone(),
            stale_primaries: vec![highest_tl_node.node_name.clone()],
            resolution: SplitBrainResolution::LowerTimelineHasQuorum {
                true_primary_timeline: stale_tl,
                stale_timeline: highest_tl,
                replicas_following_true: replicas_following_stale,
                fork_lsn,
            },
            confidence: Confidence::BestEffort,
            findings: vec![],
        }
    } else if !replicas_following_highest.is_empty() {
        // Both timeline and replica evidence agree
        let stale_primaries: Vec<NodeName> = timeline_info
            .primaries_with_lower_timeline
            .iter()
            .map(|(n, _)| n.node_name.clone())
            .collect();

        SplitBrainInfo {
            true_primary: highest_tl_node.node_name.clone(),
            stale_primaries,
            resolution: SplitBrainResolution::Both {
                true_primary_timeline: highest_tl,
                stale_timeline: stale_tl,
                replicas_following_true: replicas_following_highest,
                fork_lsn,
            },
            confidence: Confidence::BestEffort,
            findings: vec![],
        }
    } else {
        let lower_timeline_primaries: Vec<&NodeName> = timeline_info
            .primaries_with_lower_timeline
            .iter()
            .map(|(n, _)| &n.node_name)
            .collect();
        let findings = unconfirmed_replication_evidence(timeline_info, replicas);

        if gate_findings
            .iter()
            .chain(findings.iter())
            .any(|f| contradicts_timeline_pick(f, &lower_timeline_primaries, highest_tl))
        {
            // Name order, the same label `refused` uses; it carries no evidence.
            let mut candidates = lower_timeline_primaries;
            candidates.push(&highest_tl_node.node_name);
            candidates.sort();

            return SplitBrainInfo {
                true_primary: candidates[0].clone(),
                stale_primaries: candidates.into_iter().skip(1).cloned().collect(),
                resolution: SplitBrainResolution::Indeterminate,
                confidence: Confidence::Refuse,
                findings,
            };
        }

        // Nothing speaks against the higher timeline - trust it
        SplitBrainInfo {
            true_primary: highest_tl_node.node_name.clone(),
            stale_primaries: lower_timeline_primaries.into_iter().cloned().collect(),
            resolution: SplitBrainResolution::HigherTimeline {
                true_primary_timeline: highest_tl,
                stale_timeline: stale_tl,
                fork_lsn,
            },
            confidence: Confidence::BestEffort,
            findings,
        }
    }
}

/// Whether a finding is evidence that a lower-timeline primary may hold
/// acknowledged writes, which demoting it in favour of the higher timeline would
/// destroy. Consulted only when no replica passed the full gate for any primary.
fn contradicts_timeline_pick(
    finding: &SplitBrainFinding,
    lower_timeline_primaries: &[&NodeName],
    highest_timeline: i32,
) -> bool {
    match finding {
        // One side of a streaming connection to this primary looks live. That is
        // short of proof that it acks (the other side disagrees or is unread), and
        // equally short of proof that the primary is isolated.
        SplitBrainFinding::PrimaryDoesNotSeeReplica(link) => {
            lower_timeline_primaries.contains(&&link.primary)
        }
        SplitBrainFinding::PrimaryReportsUnconfirmedReplica { primary, .. } => {
            lower_timeline_primaries.contains(&primary)
        }
        // An unknown sender could be either primary behind a hostname, VIP or
        // second interface, so the replica's allegiance is unprovable. The
        // exception is a receiver on the highest timeline: only the higher
        // primary's lineage produces that timeline, so the replica cannot be
        // acknowledging for a lower one.
        SplitBrainFinding::ReplicaStreamingFromUnknownSender { received_tli, .. } => {
            *received_tli != highest_timeline
        }
        // Only ever reported for a receiver off the highest timeline.
        SplitBrainFinding::DivergentReplicaWal { .. }
        | SplitBrainFinding::ReplicaForkPositionUnknown { .. } => true,
        SplitBrainFinding::SystemIdentifierMismatch { .. }
        | SplitBrainFinding::SynchronousCommitWeakened { .. }
        | SplitBrainFinding::SyncQuorumDisabled { .. }
        | SplitBrainFinding::ReplicaWalReceiverStale { .. }
        | SplitBrainFinding::BidirectionalFlushingConfirmed(_)
        | SplitBrainFinding::ReplicaInCatchup(_)
        | SplitBrainFinding::PrimaryQuorumUnsatisfied { .. }
        | SplitBrainFinding::PrimaryHealthUnavailable { .. }
        | SplitBrainFinding::UnexpectedNodeCount { .. }
        | SplitBrainFinding::TooManyPrimaries { .. } => false,
    }
}

/// Replication evidence the gate leaves unreported, collected when no replica
/// passed it for any primary. Ordered: fork findings, unknown senders, then
/// primary-side rows.
fn unconfirmed_replication_evidence(
    timeline_info: &TimelineInfo<'_>,
    replicas: &[&AnalyzedNode],
) -> Vec<SplitBrainFinding> {
    let candidates: Vec<(&AnalyzedNode, &PrimaryHealthCheckResult)> = timeline_info
        .primaries_with_highest_timeline
        .iter()
        .chain(timeline_info.primaries_with_lower_timeline.iter())
        .filter_map(|(p, _)| p.role.as_primary().map(|h| (*p, h)))
        .collect();
    let receivers: Vec<(&AnalyzedNode, &ReplicaHealthCheckResult, &WalReceiverInfo)> = replicas
        .iter()
        .filter_map(|r| match &r.role {
            Role::Replica { health } => health.wal_receiver.as_ref().map(|wr| (*r, &**health, wr)),
            Role::Primary { .. } | Role::Unknown | Role::UnknownPrimary | Role::UnknownReplica => {
                None
            }
        })
        .collect();

    let mut findings = Vec::new();

    // WAL on another timeline past the point where the highest timeline's lineage
    // left it exists off that lineage only. Under synchronous replication the
    // standby's flush is what lets a primary acknowledge a commit, so acknowledged
    // writes may sit in it. This holds however stale the receiver is: the WAL
    // already arrived. Every receiver off the highest timeline is placed, whether
    // or not a candidate primary is on its timeline.
    let higher_timeline_node = timeline_info.highest_timeline_node;
    for (replica, r_health, wr) in &receivers {
        if wr.received_tli == timeline_info.highest_timeline {
            continue;
        }
        let position_unknown = |fork_lsn| SplitBrainFinding::ReplicaForkPositionUnknown {
            replica: replica.node_name.clone(),
            received_tli: wr.received_tli,
            higher_timeline_primary: higher_timeline_node.node_name.clone(),
            fork_lsn,
        };
        // No recorded fork means the replica's timeline is no known ancestor of
        // the higher one, so nothing supports discarding what the replica holds.
        let Some(fork_lsn) = higher_timeline_node
            .role
            .as_primary()
            .and_then(|h| h.fork_lsn_for(wr.received_tli))
        else {
            findings.push(position_unknown(None));
            continue;
        };
        // `flushed_lsn` restarts from the requested start point when a walreceiver
        // starts on a timeline, so on its own it is a lower bound. Replay is fed by
        // that receiver, so the replay position lies on the same timeline or an
        // ancestor of it and survives a receiver restart. The receive position
        // reads the receiver's own counter and is included for completeness.
        let furthest = [
            Some(&wr.flushed_lsn),
            r_health.last_wal_replay_lsn.as_ref(),
            r_health.last_wal_receive_lsn.as_ref(),
        ]
        .into_iter()
        .flatten()
        .filter_map(|lsn| parse_lsn(lsn).map(|position| (position, lsn)))
        .max_by_key(|(position, _)| *position);
        let (Some((position, lsn)), Some(fork)) = (furthest, parse_lsn(&fork_lsn)) else {
            findings.push(position_unknown(Some(fork_lsn)));
            continue;
        };
        if position > fork {
            findings.push(SplitBrainFinding::DivergentReplicaWal {
                replica_node: replica.node_name.clone(),
                replica_received_tli: wr.received_tli,
                replica_flushed_lsn: lsn.clone(),
                fork_tli: wr.received_tli,
                fork_lsn,
            });
        }
    }

    // No primary to take the threshold from, so the most generous one decides
    // whether the receiver is live.
    let widest_threshold_ms = candidates
        .iter()
        .map(|(_, h)| freshness_threshold_ms(h))
        .max()
        .unwrap_or(0);
    for (replica, r_health, wr) in &receivers {
        let names_candidate = candidates
            .iter()
            .any(|(p, _)| wr.sender_host == p.ip_address.to_string() && wr.sender_port == 5432);
        if !names_candidate && receiver_is_live(wr, r_health, widest_threshold_ms) {
            findings.push(SplitBrainFinding::ReplicaStreamingFromUnknownSender {
                replica: replica.node_name.clone(),
                sender_host: wr.sender_host.clone(),
                sender_port: wr.sender_port,
                received_tli: wr.received_tli,
            });
        }
    }

    // Every such row is unconfirmed here: a confirmed one would have made its
    // replica a gated follower. The row can outlive its connection until
    // `wal_sender_timeout` fires, so it never counts as a follower; while it is
    // fresh, the primary may still have been acknowledging commits moments ago.
    //
    // A row naming a candidate primary is skipped. A promoted standby leaves such
    // a row on its old primary until the walsender notices; everything it flushed
    // for that primary is in its own WAL, so the row says nothing about writes the
    // other candidate lacks.
    let candidate_application_names: Vec<String> = candidates
        .iter()
        .map(|(p, _)| fleet_application_name(&p.node_name))
        .collect();
    for (primary, p_health) in &candidates {
        let threshold_ms = freshness_threshold_ms(p_health);
        for conn in &p_health.replication {
            if candidate_application_names.contains(&conn.application_name) {
                continue;
            }
            if sender_row_may_be_live(conn, p_health, threshold_ms) {
                findings.push(SplitBrainFinding::PrimaryReportsUnconfirmedReplica {
                    primary: primary.node_name.clone(),
                    application_name: conn.application_name.clone(),
                    client_addr: conn.client_addr.clone(),
                    state: conn.state.clone(),
                });
            }
        }
    }

    findings
}

/// Resolve split-brain when primaries have equal timelines.
///
/// When timelines are equal, we need replica evidence to determine the true primary.
fn resolve_with_equal_timelines(
    timeline_info: &TimelineInfo<'_>,
    replicas_following: &HashMap<NodeName, Vec<NodeName>>,
) -> SplitBrainInfo {
    // Find which primary has replicas following it
    let mut primary_with_followers: Option<&AnalyzedNode> = None;
    let mut followers_list: Vec<NodeName> = vec![];

    for (primary, _) in &timeline_info.primaries_with_highest_timeline {
        if let Some(followers) = replicas_following.get(&primary.node_name)
            && !followers.is_empty()
        {
            primary_with_followers = Some(*primary);
            followers_list.clone_from(followers);
            break;
        }
    }

    if let Some(true_primary_node) = primary_with_followers {
        let stale_primaries: Vec<NodeName> = timeline_info
            .primaries_with_highest_timeline
            .iter()
            .filter(|(n, _)| n.node_name != true_primary_node.node_name)
            .map(|(n, _)| n.node_name.clone())
            .collect();

        SplitBrainInfo {
            true_primary: true_primary_node.node_name.clone(),
            stale_primaries,
            resolution: SplitBrainResolution::ReplicaFollowing {
                replicas_following_true: followers_list,
            },
            confidence: Confidence::BestEffort,
            findings: vec![],
        }
    } else {
        // Cannot determine - mark first as "true" but resolution is indeterminate
        let first = timeline_info.primaries_with_highest_timeline[0].0;
        let stale_primaries: Vec<NodeName> = timeline_info
            .primaries_with_highest_timeline
            .iter()
            .skip(1)
            .map(|(n, _)| n.node_name.clone())
            .collect();

        SplitBrainInfo {
            true_primary: first.node_name.clone(),
            stale_primaries,
            resolution: SplitBrainResolution::Indeterminate,
            confidence: Confidence::BestEffort,
            findings: vec![],
        }
    }
}

/// Determine the reference `system_identifier` from primaries. Returns `Some(sid)`
/// when a majority class exists (in a 3-node HA cluster); `None` when primaries
/// disagree (no majority).
fn reference_sysid(primaries: &[&AnalyzedNode]) -> Option<String> {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for p in primaries {
        if let Some(sid) = p.role.as_primary().map(|h| h.system_identifier.as_str()) {
            *counts.entry(sid).or_insert(0) += 1;
        }
    }

    counts
        .into_iter()
        .filter(|(_, count)| *count >= 2)
        .max_by_key(|(_, count)| *count)
        .map(|(sid, _)| sid.to_owned())
}

/// Returns the set of node names whose sysid differs from `reference`,
/// or every node when `reference` is None.
fn mismatched_sysid_nodes(
    primaries: &[&AnalyzedNode],
    replicas: &[&AnalyzedNode],
    reference: Option<&str>,
) -> Vec<NodeName> {
    let matches = |sid: &str| reference == Some(sid);

    primaries
        .iter()
        .chain(replicas.iter())
        .filter_map(|n| {
            let sid = match &n.role {
                Role::Primary { health } => Some(health.system_identifier.as_str()),
                Role::Replica { health } => Some(health.system_identifier.as_str()),
                Role::Unknown | Role::UnknownPrimary | Role::UnknownReplica => None,
            }?;
            if matches(sid) {
                None
            } else {
                Some(n.node_name.clone())
            }
        })
        .collect()
}

/// ADR-002 §1: half the primary's `wal_sender_timeout` plus 30 s.
fn freshness_threshold_ms(primary: &PrimaryHealthCheckResult) -> i64 {
    (parse_wal_sender_timeout(&primary.configuration) / 2) + 30_000
}

/// Replica-side liveness: the walreceiver is streaming and heard from its sender
/// within the threshold, by the replica's own clock.
fn receiver_is_live(
    wal_receiver: &WalReceiverInfo,
    replica: &ReplicaHealthCheckResult,
    threshold_ms: i64,
) -> bool {
    matches!(wal_receiver.status.as_str(), "streaming" | "catchup")
        && wal_receiver
            .last_msg_receipt_time
            .is_some_and(|t| (replica.current_time - t).num_milliseconds() <= threshold_ms)
}

/// Primary-side liveness: the walsender is streaming (`backup` is a
/// `pg_basebackup` client) and its standby replied within the threshold, by the
/// primary's own clock.
fn sender_row_is_live(
    row: &ReplicationConnection,
    primary: &PrimaryHealthCheckResult,
    threshold_ms: i64,
) -> bool {
    matches!(
        row.state,
        ReplicationState::Streaming | ReplicationState::Catchup
    ) && row
        .reply_time
        .is_some_and(|t| (primary.current_time - t).num_milliseconds() <= threshold_ms)
}

/// The guard's wider reading of a primary-side row. The gate asks whether a row
/// can be trusted as a follower; the guard asks whether it can be ruled out. A
/// state this build does not recognise or a missing `reply_time` rules nothing
/// out, and only a `reply_time` older than the threshold does.
fn sender_row_may_be_live(
    row: &ReplicationConnection,
    primary: &PrimaryHealthCheckResult,
    threshold_ms: i64,
) -> bool {
    matches!(
        row.state,
        ReplicationState::Streaming | ReplicationState::Catchup | ReplicationState::Unknown
    ) && row
        .reply_time
        .is_none_or(|t| (primary.current_time - t).num_milliseconds() <= threshold_ms)
}

/// Parses `wal_sender_timeout` from `pg_settings.setting`.
fn parse_wal_sender_timeout(cfg: &HashMap<String, String>) -> i64 {
    cfg.get("wal_sender_timeout")
        .and_then(|s| s.parse().ok())
        .unwrap_or(60_000) // pg default
}

/// `application_name` is the node's first FQDN label with hyphens replaced by
/// underscores, while `node_name` is the FQDN. Normalize before comparing.
pub(crate) fn fleet_application_name(node_name: &str) -> String {
    node_name
        .split('.')
        .next()
        .unwrap_or(node_name)
        .replace('-', "_")
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "we don't have MAXINT followers"
)]
/// A gated replica is a replica that passed through the bidirectional-streaming gate (`build_replica_following_map`).
///
/// Concretely, a replica is "gated" for a primary when *both sides* of the streaming connection looked fresh
/// (see `split_brain.rs:222`).
///
/// Replicas that fail either side don't appear in the `replicas_following` map -- they exist physically, but are not
/// counted as followers.
///
/// This matters for quorum because `synchronous_standby_names` lists _names_ of potential sync standbys. Postgres only
/// acks a write when enough of them respond. A replica that is listed but isn't flushing cannot ack writes, so doesn't
/// contribute to quorum _right now_.
///
/// So the count in this function is:
/// observed = | members(SSN) ∩ gated(primary) | .
///
/// That is, how many SSN-listed standbys are _also_ currently live followers of this primary. If it's below `required`,
/// the primary can't be acking sync writes.
///
/// `members` is in `synchronous_standby_names` form (fleet application name); `gated` is in
/// `node_name` form. The intersection normalizes `gated` via `fleet_application_name` before
/// comparing -- the two are different namespaces, so a raw `==` is always empty.
fn emit_quorum_findings(
    primaries: &[&AnalyzedNode],
    replicas_following: &HashMap<NodeName, Vec<NodeName>>,
) -> Vec<SplitBrainFinding> {
    let mut findings = Vec::new();

    for p in primaries {
        let Some(h) = p.role.as_primary() else {
            continue;
        };
        let synchronous_standby_names = h
            .configuration
            .get("synchronous_standby_names")
            .map_or("", String::as_str);
        let Some(Quorum { count, members, .. }) = parse(synchronous_standby_names) else {
            continue;
        };

        // A replica is "gated" for a primary when both sides of the
        // streaming connection looked fresh
        let gated = replicas_following
            .get(&p.node_name)
            .cloned()
            .unwrap_or_default();
        let observed = members
            .iter()
            .filter(|m| gated.iter().any(|g| fleet_application_name(g) == **m))
            .count() as u32;

        if observed < count {
            findings.push(SplitBrainFinding::PrimaryQuorumUnsatisfied {
                primary: p.node_name.clone(),
                required: count,
                observed,
            });
        }
    }

    findings
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;
    use crate::v2::{
        scan::health_check_primary::PrimaryHealthCheckResult,
        tests_common::{NodeBuilder, PrimaryHealthBuilder, ReplicaHealthBuilder},
    };

    use chrono::{DateTime, Utc};
    use pretty_assertions::assert_eq;
    use rstest::rstest;

    /// `ANY 1` over the two other nodes, self-excluded, the way every node's list is
    /// rendered regardless of role.
    fn fleet_ssn(self_name: &str) -> String {
        let others: Vec<&str> = ["db001", "db002", "db003"]
            .into_iter()
            .filter(|n| *n != self_name)
            .collect();
        format!("ANY 1 ( {} )", others.join(", "))
    }

    fn primary(id: u32, name: &str, ip: Ipv4Addr, timeline: i32) -> AnalyzedNode {
        NodeBuilder::new(name)
            .with_id(id)
            .with_ip(ip)
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_timeline(timeline)
                    .with_synchronous_standby_names(&fleet_ssn(name))
                    .build(),
            )
            .build()
    }

    fn primary_with_health(
        id: u32,
        name: &str,
        ip: Ipv4Addr,
        health: PrimaryHealthCheckResult,
    ) -> AnalyzedNode {
        NodeBuilder::new(name)
            .with_id(id)
            .with_ip(ip)
            .with_primary(health)
            .build()
    }

    fn primary_with_followers(
        id: u32,
        name: &str,
        ip: Ipv4Addr,
        timeline: i32,
        followers: &[&str],
    ) -> AnalyzedNode {
        NodeBuilder::new(name)
            .with_id(id)
            .with_ip(ip)
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_timeline(timeline)
                    .with_synchronous_standby_names(&fleet_ssn(name))
                    .with_followers(followers)
                    .build(),
            )
            .build()
    }

    /// db002 on TL 12, forked from TL 11 past the position the replica builder
    /// reports, so a TL 11 receiver is placed before the fork.
    fn db002_forked_past_replica_position() -> AnalyzedNode {
        primary_with_health(
            2,
            "db002",
            IP_DB2,
            PrimaryHealthBuilder::new()
                .with_timeline(12)
                .with_synchronous_standby_names(&fleet_ssn("db002"))
                .with_timeline_history("11\t48F/70000000\tno recovery target specified\n")
                .build(),
        )
    }

    fn replica_following(id: u32, name: &str, sender_ip: Ipv4Addr, timeline: i32) -> AnalyzedNode {
        NodeBuilder::new(name)
            .with_id(id)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(timeline)
                    .with_sender_host(&sender_ip.to_string())
                    .build(),
            )
            .build()
    }

    const IP_DB1: Ipv4Addr = Ipv4Addr::new(127, 1, 12, 151);
    const IP_DB2: Ipv4Addr = Ipv4Addr::new(127, 2, 12, 151);
    const IP_DB3: Ipv4Addr = Ipv4Addr::new(127, 3, 12, 151);

    /// Confidence is picked via `min()` in `determine_confidence_level`, so `PartialOrd` defines
    /// the severity hierarchy. When adding a new Confidence, add a pair here so
    /// a future re-ordering can't silently demote it.
    fn severity_rank(c: Confidence) -> u8 {
        match c {
            Confidence::Refuse => 0,
            Confidence::Conflicting => 5,
            Confidence::BestEffort => 10,
        }
    }

    #[rstest]
    #[case::system_identifier_mismatch(
        SplitBrainFinding::SystemIdentifierMismatch { nodes: vec!["db003".to_owned()] },
        "db001",
        Confidence::Refuse
    )]
    #[case::synchronous_commit_weakened(
        SplitBrainFinding::SynchronousCommitWeakened { primary: "db001".to_owned(), value: "remote_write".to_owned() },
        "db001",
        Confidence::Refuse
    )]
    // Quorum-unsatisfied on a *stale* primary is the proof behind the resolution -> benign.
    #[case::primary_quorum_unsatisfied_stale(
        SplitBrainFinding::PrimaryQuorumUnsatisfied { primary: "db002".to_owned(), required: 1, observed: 0 },
        "db001",
        Confidence::BestEffort
    )]
    // Quorum-unsatisfied on the *elected* primary means we're keeping one that can't ack -> Conflicting.
    #[case::primary_quorum_unsatisfied_elected(
        SplitBrainFinding::PrimaryQuorumUnsatisfied { primary: "db001".to_owned(), required: 1, observed: 0 },
        "db001",
        Confidence::Conflicting
    )]
    #[case::divergent_replica_wal(
        SplitBrainFinding::DivergentReplicaWal {
            replica_node: "db003".to_owned(),
            replica_received_tli: 2,
            replica_flushed_lsn: "0/3000100".to_owned(),
            fork_tli: 2,
            fork_lsn: "0/3000000".to_owned(),
        },
        "db001",
        Confidence::Refuse
    )]
    #[case::replica_wal_receiver_stale(
        SplitBrainFinding::ReplicaWalReceiverStale { replica: "db003".to_owned(), claimed_sender: "db001".to_owned() },
        "db001",
        Confidence::Conflicting
    )]
    #[case::primary_does_not_see_replica(
        SplitBrainFinding::PrimaryDoesNotSeeReplica(ReplicationLink::new("db001", "db003")),
        "db001",
        Confidence::Conflicting
    )]
    #[case::replica_in_catchup(
        SplitBrainFinding::ReplicaInCatchup(ReplicationLink::new("db001", "db003")),
        "db001",
        Confidence::Conflicting
    )]
    #[case::bidirectional_flushing_confirmed(
        SplitBrainFinding::BidirectionalFlushingConfirmed(ReplicationLink::new("db001", "db003")),
        "db001",
        Confidence::BestEffort
    )]
    #[case::replica_streaming_from_unknown_sender(
        SplitBrainFinding::ReplicaStreamingFromUnknownSender {
            replica: "db003".to_owned(),
            sender_host: "pg-app001.example.com".to_owned(),
            sender_port: 5432,
            received_tli: 11,
        },
        "db001",
        Confidence::Conflicting
    )]
    // On its own a primary-side row is a contradiction; the resolver refuses when it
    // names a lower-timeline primary.
    #[case::primary_reports_unconfirmed_replica(
        SplitBrainFinding::PrimaryReportsUnconfirmedReplica {
            primary: "db001".to_owned(),
            application_name: "db003".to_owned(),
            client_addr: None,
            state: ReplicationState::Streaming,
        },
        "db001",
        Confidence::Conflicting
    )]
    #[case::replica_fork_position_unknown(
        SplitBrainFinding::ReplicaForkPositionUnknown {
            replica: "db003".to_owned(),
            received_tli: 11,
            higher_timeline_primary: "db002".to_owned(),
            fork_lsn: None,
        },
        "db001",
        Confidence::Refuse
    )]
    #[case::primary_health_unavailable(
        SplitBrainFinding::PrimaryHealthUnavailable { node: "db002".to_owned(), cause: None },
        "db001",
        Confidence::Refuse
    )]
    #[case::unexpected_node_count(
        SplitBrainFinding::UnexpectedNodeCount { node_count: 4 },
        "db001",
        Confidence::Refuse
    )]
    #[case::too_many_primaries(
        SplitBrainFinding::TooManyPrimaries {
            primaries: vec!["db001".to_owned(), "db002".to_owned(), "db003".to_owned()],
        },
        "db001",
        Confidence::Refuse
    )]
    fn finding_to_confidence(
        #[case] input: SplitBrainFinding,
        #[case] true_primary: &str,
        #[case] expected: Confidence,
    ) {
        let actual = determine_confidence_level(&input, true_primary);
        assert_eq!(actual, expected);
    }

    fn labelled(resolution: SplitBrainResolution, confidence: Confidence) -> SplitBrainInfo {
        SplitBrainInfo {
            true_primary: "db002".to_owned(),
            stale_primaries: vec!["db003".to_owned(), "db001".to_owned()],
            resolution,
            confidence,
            findings: vec![],
        }
    }

    #[rstest::rstest]
    #[case::higher_timeline(SplitBrainResolution::HigherTimeline {
        true_primary_timeline: 12,
        stale_timeline: 11,
        fork_lsn: None,
    })]
    #[case::replica_following(SplitBrainResolution::ReplicaFollowing {
        replicas_following_true: vec!["db003".to_owned()],
    })]
    #[case::both(SplitBrainResolution::Both {
        true_primary_timeline: 12,
        stale_timeline: 11,
        replicas_following_true: vec!["db003".to_owned()],
        fork_lsn: None,
    })]
    #[case::lower_timeline_has_quorum(SplitBrainResolution::LowerTimelineHasQuorum {
        true_primary_timeline: 11,
        stale_timeline: 12,
        replicas_following_true: vec!["db003".to_owned()],
        fork_lsn: None,
    })]
    fn resolved_result_designates_a_primary_unless_refused(
        #[case] resolution: SplitBrainResolution,
    ) {
        assert!(labelled(resolution.clone(), Confidence::BestEffort).designates_primary());
        assert!(labelled(resolution.clone(), Confidence::Conflicting).designates_primary());
        assert!(!labelled(resolution, Confidence::Refuse).designates_primary());
    }

    #[test]
    fn indeterminate_designates_no_primary_at_any_confidence() {
        use strum::IntoEnumIterator as _;

        for confidence in Confidence::iter() {
            assert!(
                !labelled(SplitBrainResolution::Indeterminate, confidence).designates_primary(),
                "{confidence:?}"
            );
        }
    }

    #[test]
    fn candidates_are_in_name_order_whichever_holds_the_label() {
        let info = labelled(SplitBrainResolution::Indeterminate, Confidence::Refuse);

        assert_eq!(info.candidates(), ["db001", "db002", "db003"]);
    }

    #[test]
    fn sanity_gate_on_a_resolved_result_designates_no_primary() {
        let db1 = NodeBuilder::new("db001")
            .with_id(1)
            .with_ip(IP_DB1)
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_timeline(11)
                    .with_synchronous_standby_names(&fleet_ssn("db001"))
                    .with_synchronous_commit("off")
                    .build(),
            )
            .build();
        let db2 = primary_with_followers(2, "db002", IP_DB2, 12, &["db003"]);
        let db3 = replica_following(3, "db003", IP_DB2, 12);

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert!(matches!(info.resolution, SplitBrainResolution::Both { .. }));
        assert_eq!(info.confidence, Confidence::Refuse);
        assert_eq!(info.true_primary, "db002");
        assert!(!info.designates_primary());
    }

    #[test]
    fn confidence_ordering_matches_severity_rank() {
        use strum::IntoEnumIterator as _;

        for a in Confidence::iter() {
            for b in Confidence::iter() {
                let ra = severity_rank(a);
                let rb = severity_rank(b);
                assert_eq!(
                    a.cmp(&b),
                    ra.cmp(&rb),
                    "PartialOrd disagrees with severity_rank: \
                     {a:?} (rank {ra}) vs {b:?} (rank {rb})",
                );
            }
        }
    }

    #[test]
    fn reference_sysid_none_when_primaries_disagree() {
        let db1 = NodeBuilder::new("db001")
            .with_primary(PrimaryHealthBuilder::new().build())
            .build();
        let db2 = NodeBuilder::new("db002")
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_system_identifier("1234")
                    .build(),
            )
            .build();

        assert!(reference_sysid(&[&db1, &db2]).is_none());
    }

    #[test]
    fn reference_sysid_some_when_primaries_agree() {
        let db1 = NodeBuilder::new("db001")
            .with_primary(PrimaryHealthBuilder::new().build())
            .build();
        let db2 = NodeBuilder::new("db002")
            .with_primary(PrimaryHealthBuilder::new().build())
            .build();

        assert!(reference_sysid(&[&db1, &db2]).is_some());
    }

    #[test]
    fn mismatched_sysid_nodes_flags_only_divergent() {
        let db1 = NodeBuilder::new("db001")
            .with_primary(PrimaryHealthBuilder::new().build())
            .build();
        let db2 = NodeBuilder::new("db002")
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_system_identifier("foreign")
                    .build(),
            )
            .build();
        let db3 = NodeBuilder::new("db003")
            .with_replica(ReplicaHealthBuilder::new().build())
            .build();

        let mismatched =
            mismatched_sysid_nodes(&[&db1, &db2], &[&db3], Some("6968745321024393216"));

        assert_eq!(mismatched, vec!["db002".to_owned()]);
    }

    #[test]
    fn mismatched_sysid_nodes_none_reference_flags_all() {
        let db1 = NodeBuilder::new("db001")
            .with_primary(PrimaryHealthBuilder::new().build())
            .build();
        let db2 = NodeBuilder::new("db002")
            .with_replica(ReplicaHealthBuilder::new().build())
            .build();

        let mismatched = mismatched_sysid_nodes(&[&db1], &[&db2], None);

        assert_eq!(mismatched, vec!["db001".to_owned(), "db002".to_owned()]);
    }

    #[test]
    fn mismatched_sysid_nodes_flags_replica_with_foreign_sysid() {
        let db1 = NodeBuilder::new("db001")
            .with_primary(PrimaryHealthBuilder::new().build())
            .build();
        let db2 = NodeBuilder::new("db002")
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_system_identifier("foreign")
                    .build(),
            )
            .build();

        let mismatched = mismatched_sysid_nodes(&[&db1], &[&db2], Some("6968745321024393216"));

        assert_eq!(mismatched, vec!["db002".to_owned()]);
    }

    #[test]
    fn sysid_mismatch_sets_refuse_and_emits_finding() {
        // db001 and db002 share the default sysid; db003 has a foreign sysid.
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = NodeBuilder::new("db003")
            .with_id(3)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(11)
                    .with_sender_host(&IP_DB1.to_string())
                    .with_system_identifier("foreign")
                    .build(),
            )
            .build();

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.confidence, Confidence::Refuse);
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::SystemIdentifierMismatch { nodes }
                if nodes == &vec!["db003".to_owned()]
        )));
        assert_eq!(info.true_primary, "db002");
        assert!(matches!(
            info.resolution,
            SplitBrainResolution::HigherTimeline { .. }
        ));
    }

    #[test]
    fn primaries_disagree_on_sysid_excludes_all_replicas() {
        // Two primaries hold different sysids -> no reference exists -> all nodes
        // flagged; replica is filtered out and resolution falls back to timeline-only.
        let db1 = NodeBuilder::new("db001")
            .with_id(1)
            .with_ip(IP_DB1)
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_timeline(11)
                    .with_system_identifier("X")
                    .build(),
            )
            .build();
        let db2 = NodeBuilder::new("db002")
            .with_id(2)
            .with_ip(IP_DB2)
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_timeline(12)
                    .with_system_identifier("Y")
                    .build(),
            )
            .build();
        let db3 = replica_following(3, "db003", IP_DB1, 11);

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.confidence, Confidence::Refuse);
        assert_eq!(info.true_primary, "db002");
        assert!(matches!(
            info.resolution,
            SplitBrainResolution::HigherTimeline { .. }
        ));
    }

    #[test]
    fn higher_timeline_wins_when_no_replica_evidence() {
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary(2, "db002", IP_DB2, 12);
        let primaries = vec![&db1, &db2];
        let replicas: Vec<&AnalyzedNode> = vec![];

        let info = resolve_split_brain(&primaries, &replicas);

        assert_eq!(
            info,
            SplitBrainInfo {
                true_primary: "db002".to_owned(),
                stale_primaries: vec!["db001".to_owned()],
                resolution: SplitBrainResolution::HigherTimeline {
                    true_primary_timeline: 12,
                    stale_timeline: 11,
                    fork_lsn: None,
                },
                // Neither primary has a live follower, so both report quorum
                // unsatisfied. The elected primary's finding is what makes this
                // Conflicting rather than BestEffort (ADR-002 §3): we are keeping
                // a primary that cannot currently ack.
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
            }
        );
    }

    #[test]
    fn fork_lsn_is_read_from_the_higher_timeline_history() {
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary_with_health(
            2,
            "db002",
            IP_DB2,
            PrimaryHealthBuilder::new()
                .with_timeline(12)
                .with_synchronous_standby_names(&fleet_ssn("db002"))
                .with_timeline_history(
                    "10\t0/3000000\tno recovery target specified\n\
                     11\t0/5000000\tno recovery target specified\n",
                )
                .build(),
        );

        let info = resolve_split_brain(&[&db1, &db2], &[]);

        assert_eq!(
            info.resolution,
            SplitBrainResolution::HigherTimeline {
                true_primary_timeline: 12,
                stale_timeline: 11,
                fork_lsn: Some("0/5000000".to_owned()),
            }
        );
    }

    #[test]
    fn fork_lsn_is_none_when_the_higher_timeline_forked_from_an_ancestor() {
        // db002's lineage is 10 -> 12: it never ran on TL 11, so its history has no
        // switch point for db001's timeline.
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary_with_health(
            2,
            "db002",
            IP_DB2,
            PrimaryHealthBuilder::new()
                .with_timeline(12)
                .with_synchronous_standby_names(&fleet_ssn("db002"))
                .with_timeline_history("10\t0/3000000\tno recovery target specified\n")
                .build(),
        );

        let info = resolve_split_brain(&[&db1, &db2], &[]);

        assert_eq!(
            info.resolution,
            SplitBrainResolution::HigherTimeline {
                true_primary_timeline: 12,
                stale_timeline: 11,
                fork_lsn: None,
            }
        );
    }

    #[test]
    fn timeline_and_replica_evidence_agree() {
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary_with_followers(2, "db002", IP_DB2, 12, &["db003"]);
        let db3 = replica_following(3, "db003", IP_DB2, 12);
        let primaries = vec![&db1, &db2];
        let replicas = vec![&db3];

        let info = resolve_split_brain(&primaries, &replicas);

        assert_eq!(
            info,
            SplitBrainInfo {
                true_primary: "db002".to_owned(),
                stale_primaries: vec!["db001".to_owned()],
                resolution: SplitBrainResolution::Both {
                    true_primary_timeline: 12,
                    stale_timeline: 11,
                    replicas_following_true: vec!["db003".to_owned()],
                    fork_lsn: None,
                },
                confidence: Confidence::BestEffort,
                findings: vec![
                    SplitBrainFinding::BidirectionalFlushingConfirmed(ReplicationLink::new(
                        "db002", "db003",
                    )),
                    // The stale primary has no live follower (ADR-002 §4).
                    SplitBrainFinding::PrimaryQuorumUnsatisfied {
                        primary: "db001".to_owned(),
                        required: 1,
                        observed: 0,
                    },
                ],
            }
        );
    }

    #[test]
    fn replica_following_lower_timeline_overrides() {
        // db002 has higher timeline (isolated after promotion);
        // replica still streams from db001 — db001 is the true primary.
        let db1 = primary_with_followers(1, "db001", IP_DB1, 11, &["db003"]);
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = replica_following(3, "db003", IP_DB1, 11);
        let primaries = vec![&db1, &db2];
        let replicas = vec![&db3];

        let info = resolve_split_brain(&primaries, &replicas);

        assert_eq!(
            info,
            SplitBrainInfo {
                true_primary: "db001".to_owned(),
                stale_primaries: vec!["db002".to_owned()],
                resolution: SplitBrainResolution::LowerTimelineHasQuorum {
                    true_primary_timeline: 11,
                    stale_timeline: 12,
                    replicas_following_true: vec!["db003".to_owned()],
                    fork_lsn: None,
                },
                confidence: Confidence::BestEffort,
                findings: vec![
                    SplitBrainFinding::BidirectionalFlushingConfirmed(ReplicationLink::new(
                        "db001", "db003",
                    )),
                    // The isolated higher-TL primary's unsatisfied quorum is the
                    // proof behind the resolution (ADR-002 §4, matrix row C-b).
                    SplitBrainFinding::PrimaryQuorumUnsatisfied {
                        primary: "db002".to_owned(),
                        required: 1,
                        observed: 0,
                    },
                ],
            }
        );
    }

    #[test]
    fn equal_timelines_resolved_by_replica_following() {
        let db1 = primary(1, "db001", IP_DB1, 13);
        let db2 = primary_with_followers(2, "db002", IP_DB2, 13, &["db003"]);
        let db3 = replica_following(3, "db003", IP_DB2, 13);
        let primaries = vec![&db1, &db2];
        let replicas = vec![&db3];

        let info = resolve_split_brain(&primaries, &replicas);

        assert_eq!(
            info,
            SplitBrainInfo {
                true_primary: "db002".to_owned(),
                stale_primaries: vec!["db001".to_owned()],
                resolution: SplitBrainResolution::ReplicaFollowing {
                    replicas_following_true: vec!["db003".to_owned()],
                },
                confidence: Confidence::BestEffort,
                findings: vec![
                    SplitBrainFinding::BidirectionalFlushingConfirmed(ReplicationLink::new(
                        "db002", "db003",
                    )),
                    SplitBrainFinding::PrimaryQuorumUnsatisfied {
                        primary: "db001".to_owned(),
                        required: 1,
                        observed: 0,
                    },
                ],
            }
        );
    }

    #[test]
    fn three_primaries_are_refused_even_when_one_has_a_confirmed_follower() {
        let db1 = primary(1, "db001", IP_DB1, 13);
        let db2 = primary_with_followers(2, "db002", IP_DB2, 13, &["db004"]);
        let db3 = primary(3, "db003", IP_DB3, 13);
        let db4 = replica_following(4, "db004", IP_DB2, 13);

        let info = resolve_split_brain(&[&db3, &db1, &db2], &[&db4]);

        assert_eq!(
            info,
            SplitBrainInfo {
                true_primary: "db001".to_owned(),
                stale_primaries: vec!["db002".to_owned(), "db003".to_owned()],
                resolution: SplitBrainResolution::Indeterminate,
                confidence: Confidence::Refuse,
                findings: vec![SplitBrainFinding::TooManyPrimaries {
                    primaries: vec!["db001".to_owned(), "db002".to_owned(), "db003".to_owned()],
                }],
            }
        );
    }

    fn too_many_primaries() -> Vec<SplitBrainFinding> {
        vec![SplitBrainFinding::TooManyPrimaries {
            primaries: vec!["db001".to_owned(), "db002".to_owned(), "db003".to_owned()],
        }]
    }

    #[test]
    fn three_primaries_with_a_foreign_system_identifier_report_only_the_primary_count() {
        let db1 = primary(1, "db001", IP_DB1, 12);
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = primary_with_health(
            3,
            "db003",
            IP_DB3,
            PrimaryHealthBuilder::new()
                .with_timeline(11)
                .with_synchronous_standby_names(&fleet_ssn("db003"))
                .with_system_identifier("foreign")
                .build(),
        );

        let info = resolve_split_brain(&[&db1, &db2, &db3], &[]);

        assert_eq!(info.confidence, Confidence::Refuse);
        assert_eq!(info.findings, too_many_primaries());
    }

    #[test]
    fn three_primaries_with_synchronous_commit_off_report_only_the_primary_count() {
        let db1 = primary(1, "db001", IP_DB1, 13);
        let db2 = primary_with_health(
            2,
            "db002",
            IP_DB2,
            PrimaryHealthBuilder::new()
                .with_timeline(12)
                .with_synchronous_standby_names(&fleet_ssn("db002"))
                .with_synchronous_commit("off")
                .build(),
        );
        let db3 = primary(3, "db003", IP_DB3, 11);

        let info = resolve_split_brain(&[&db1, &db2, &db3], &[]);

        assert_eq!(info.confidence, Confidence::Refuse);
        assert_eq!(info.findings, too_many_primaries());
    }

    #[test]
    fn equal_timelines_pick_is_stable_across_input_order() {
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary(2, "db002", IP_DB2, 11);
        let replicas: Vec<&AnalyzedNode> = vec![];

        let forward = resolve_split_brain(&[&db1, &db2], &replicas);
        let reversed = resolve_split_brain(&[&db2, &db1], &replicas);

        assert_eq!(forward.true_primary, "db001");
        assert_eq!(reversed.true_primary, "db001");
        assert_eq!(reversed.stale_primaries, vec!["db002".to_owned()]);
    }

    #[test]
    fn missing_primary_health_pick_is_stable_across_input_order() {
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db3 = primary(3, "db003", IP_DB3, 12);
        let mut db2 = NodeBuilder::new("db002")
            .with_id(2)
            .build_with_role(Role::UnknownPrimary);
        db2.errors = vec![DbErrorKind::QueryFailed];

        let forward = resolve_without_primary_health(&[&db1, &db3], &[&db2]);
        let reversed = resolve_without_primary_health(&[&db3, &db1], &[&db2]);

        assert_eq!(forward, reversed);
        assert_eq!(
            forward,
            SplitBrainInfo {
                // Name order, the same tiebreak the equal-timeline path uses:
                // db003's higher timeline must not win while db002 is unread.
                true_primary: "db001".to_owned(),
                stale_primaries: vec!["db002".to_owned(), "db003".to_owned()],
                resolution: SplitBrainResolution::Indeterminate,
                confidence: Confidence::Refuse,
                findings: vec![SplitBrainFinding::PrimaryHealthUnavailable {
                    node: "db002".to_owned(),
                    cause: Some(DbErrorKind::QueryFailed),
                }],
            }
        );
    }

    #[test]
    fn equal_timelines_no_replica_evidence_is_indeterminate() {
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary(2, "db002", IP_DB2, 11);
        let primaries = vec![&db1, &db2];
        let replicas: Vec<&AnalyzedNode> = vec![];

        let info = resolve_split_brain(&primaries, &replicas);

        assert_eq!(
            info,
            SplitBrainInfo {
                true_primary: "db001".to_owned(),
                stale_primaries: vec!["db002".to_owned()],
                resolution: SplitBrainResolution::Indeterminate,
                // Both primaries are isolated, so both report quorum unsatisfied;
                // the tiebreak-picked true primary's finding makes it Conflicting.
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
            },
        );
    }

    #[test]
    fn build_replica_following_map_groups_by_sender_ip() {
        let db1 = primary_with_followers(1, "db001", IP_DB1, 12, &["r1", "r2"]);
        let db2 = primary_with_followers(2, "db002", IP_DB2, 11, &["r3"]);
        let r1 = replica_following(3, "r1", IP_DB1, 12);
        let r2 = replica_following(4, "r2", IP_DB1, 12);
        let r3 = replica_following(5, "r3", IP_DB2, 11);
        let primaries = vec![&db1, &db2];
        let replicas = vec![&r1, &r2, &r3];

        let info = extract_timeline_info(&primaries);
        let (map, _findings) = build_replica_following_map(&info, &replicas);

        assert_eq!(map.get("db001").unwrap().len(), 2);
        assert!(map.get("db001").unwrap().contains(&"r1".to_owned()));
        assert!(map.get("db001").unwrap().contains(&"r2".to_owned()));
        assert_eq!(map.get("db002").unwrap(), &vec!["r3".to_owned()]);
    }

    #[test]
    fn gate_rejects_stale_last_msg_receipt() {
        // Replica's wal_receiver row is stale (last_msg_receipt_time aged out
        // past freshness threshold). Gate must reject it as a follower of db001.
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = db002_forked_past_replica_position();
        let stale = DateTime::<Utc>::UNIX_EPOCH - chrono::Duration::seconds(600);
        let db3 = NodeBuilder::new("db003")
            .with_id(3)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(11)
                    .with_sender_host(&IP_DB1.to_string())
                    .with_last_msg_receipt_time(Some(stale))
                    .build(),
            )
            .build();

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.true_primary, "db002");
        assert!(matches!(
            info.resolution,
            SplitBrainResolution::HigherTimeline { .. }
        ));
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::ReplicaWalReceiverStale { replica, claimed_sender }
                if replica == "db003" && claimed_sender == "db001"
        )));
    }

    #[test]
    fn gate_rejects_status_not_streaming() {
        // wal_receiver.status="stopped" — not actively streaming.
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = db002_forked_past_replica_position();
        let db3 = NodeBuilder::new("db003")
            .with_id(3)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(11)
                    .with_sender_host(&IP_DB1.to_string())
                    .with_wal_receiver_status("stopped")
                    .build(),
            )
            .build();

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.true_primary, "db002");
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::ReplicaWalReceiverStale { replica, claimed_sender }
                if replica == "db003" && claimed_sender == "db001"
        )));
    }

    #[test]
    fn gate_rejects_wrong_sender_port() {
        // wal_receiver.sender_port != 5432 — defends against weird configs. The
        // replica is not a follower of db001, yet it is live-streaming from
        // something on that host, so the timeline pick is refused.
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = db002_forked_past_replica_position();
        let db3 = NodeBuilder::new("db003")
            .with_id(3)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(11)
                    .with_sender_host(&IP_DB1.to_string())
                    .with_sender_port(5433)
                    .build(),
            )
            .build();

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.resolution, SplitBrainResolution::Indeterminate);
        assert_eq!(info.confidence, Confidence::Refuse);
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::ReplicaWalReceiverStale { replica, claimed_sender }
                if replica == "db003" && claimed_sender == "db001"
        )));
        assert_eq!(
            info.findings.last(),
            Some(&SplitBrainFinding::ReplicaStreamingFromUnknownSender {
                replica: "db003".to_owned(),
                sender_host: IP_DB1.to_string(),
                sender_port: 5433,
                received_tli: 11,
            })
        );
        assert_eq!(info.findings.len(), 4, "{:#?}", info.findings);
    }

    #[test]
    fn fresh_primary_row_cannot_rescue_a_stale_receiver() {
        // db001 still lists db003 as streaming while db003's own wal_receiver is
        // stale. The row must not make db003 a follower of db001 (ADR-002, gate
        // precedence), and it must not be ignored in favour of the timeline either.
        let db1 = primary_with_followers(1, "db001", IP_DB1, 11, &["db003"]);
        let db2 = db002_forked_past_replica_position();
        let stale = DateTime::<Utc>::UNIX_EPOCH - chrono::Duration::seconds(600);
        let db3 = NodeBuilder::new("db003")
            .with_id(3)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(11)
                    .with_sender_host(&IP_DB1.to_string())
                    .with_last_msg_receipt_time(Some(stale))
                    .build(),
            )
            .build();

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(
            info,
            SplitBrainInfo {
                true_primary: "db001".to_owned(),
                stale_primaries: vec!["db002".to_owned()],
                resolution: SplitBrainResolution::Indeterminate,
                confidence: Confidence::Refuse,
                findings: vec![
                    SplitBrainFinding::ReplicaWalReceiverStale {
                        replica: "db003".to_owned(),
                        claimed_sender: "db001".to_owned(),
                    },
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
                    SplitBrainFinding::PrimaryReportsUnconfirmedReplica {
                        primary: "db001".to_owned(),
                        application_name: "db003".to_owned(),
                        client_addr: db1.role.as_primary().unwrap().replication[0]
                            .client_addr
                            .clone(),
                        state: ReplicationState::Streaming,
                    },
                ],
            }
        );
    }

    #[test]
    fn refused_timeline_pick_is_stable_across_input_order() {
        let db1 = primary_with_followers(1, "db001", IP_DB1, 11, &["db003"]);
        let db2 = primary(2, "db002", IP_DB2, 12);

        let forward = resolve_split_brain(&[&db1, &db2], &[]);
        let reversed = resolve_split_brain(&[&db2, &db1], &[]);

        assert_eq!(forward.true_primary, "db001");
        assert_eq!(forward.stale_primaries, vec!["db002".to_owned()]);
        assert_eq!(reversed.true_primary, "db001");
        assert_eq!(reversed.stale_primaries, vec!["db002".to_owned()]);
    }

    #[test]
    fn gate_silent_when_wal_receiver_missing() {
        // Replica has no wal_receiver at all — gate skips silently. No
        // ReplicaWalReceiverStale should be emitted (no sender_host to compare).
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = NodeBuilder::new("db003")
            .with_id(3)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(11)
                    .without_wal_receiver()
                    .build(),
            )
            .build();

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.true_primary, "db002");
        assert!(
            !info
                .findings
                .iter()
                .any(|f| matches!(f, SplitBrainFinding::ReplicaWalReceiverStale { .. }))
        );
    }

    #[test]
    fn gate_rejects_none_last_msg_receipt_time() {
        // last_msg_receipt_time is None — can't prove freshness, must reject.
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = db002_forked_past_replica_position();
        let db3 = NodeBuilder::new("db003")
            .with_id(3)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(11)
                    .with_sender_host(&IP_DB1.to_string())
                    .with_last_msg_receipt_time(None)
                    .build(),
            )
            .build();

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.true_primary, "db002");
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::ReplicaWalReceiverStale { replica, claimed_sender }
                if replica == "db003" && claimed_sender == "db001"
        )));
    }

    #[test]
    fn gate_accepts_catchup_status_and_emits_replica_in_catchup() {
        // status="catchup" on both sides — legitimately following mid-recovery.
        // Gate passes; ReplicaInCatchup surfaces alongside BidirectionalFlushingConfirmed.
        let db1 = NodeBuilder::new("db001")
            .with_id(1)
            .with_ip(IP_DB1)
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_timeline(11)
                    .with_followers(&["db003"])
                    .with_follower_state(ReplicationState::Catchup)
                    .build(),
            )
            .build();
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = NodeBuilder::new("db003")
            .with_id(3)
            .with_replica(
                ReplicaHealthBuilder::new()
                    .with_timeline(11)
                    .with_sender_host(&IP_DB1.to_string())
                    .with_wal_receiver_status("catchup")
                    .build(),
            )
            .build();

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.true_primary, "db001");
        assert!(matches!(
            info.resolution,
            SplitBrainResolution::LowerTimelineHasQuorum { .. }
        ));
        assert!(
            info.findings
                .iter()
                .any(|f| matches!(f, SplitBrainFinding::BidirectionalFlushingConfirmed(_)))
        );
        assert!(
            info.findings
                .iter()
                .any(|f| matches!(f, SplitBrainFinding::ReplicaInCatchup(_)))
        );
    }

    #[test]
    fn gate_rejects_empty_application_name() {
        // Primary's pg_stat_replication has a row with empty application_name.
        // Replica-side gate passes, but no row matches "db003" -> PrimaryDoesNotSeeReplica.
        // db003 is freshly streaming from db001 by its own account, so db001 may be
        // the one receiving commits: no follower is counted and no winner is picked.
        let db1 = primary_with_followers(1, "db001", IP_DB1, 11, &[""]);
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = replica_following(3, "db003", IP_DB1, 11);

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.resolution, SplitBrainResolution::Indeterminate);
        assert_eq!(info.confidence, Confidence::Refuse);
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::PrimaryDoesNotSeeReplica(link)
                if link.primary == "db001" && link.replica == "db003"
        )));
    }

    #[test]
    fn gate_rejects_state_backup() {
        // pg_stat_replication row has state=Backup (pg_basebackup client),
        // not a flushing replica. Primary-side gate rejects.
        let db1 = NodeBuilder::new("db001")
            .with_id(1)
            .with_ip(IP_DB1)
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_timeline(11)
                    .with_followers(&["db003"])
                    .with_follower_state(ReplicationState::Backup)
                    .build(),
            )
            .build();
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = replica_following(3, "db003", IP_DB1, 11);

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.resolution, SplitBrainResolution::Indeterminate);
        assert_eq!(info.confidence, Confidence::Refuse);
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::PrimaryDoesNotSeeReplica(link)
                if link.primary == "db001" && link.replica == "db003"
        )));
    }

    #[test]
    fn gate_silent_when_sender_host_differs_no_stale_finding() {
        // Replica follows db002 (sender_host=IP_DB2). When the gate iterates
        // db001 as the candidate primary, the replica's sender_host doesn't
        // match — no ReplicaWalReceiverStale should be emitted for db001.
        // That finding is reserved for replicas that *claim* to follow this
        // primary but fail a downstream check.
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary_with_followers(2, "db002", IP_DB2, 12, &["db003"]);
        let db3 = replica_following(3, "db003", IP_DB2, 12);

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert!(!info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::ReplicaWalReceiverStale { claimed_sender, .. }
                if claimed_sender == "db001"
        )));
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::BidirectionalFlushingConfirmed(link)
                if link.primary == "db002" && link.replica == "db003"
        )));
    }

    #[test]
    fn extract_timeline_info_partitions_by_highest() {
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = primary(3, "db003", IP_DB3, 12);
        let primaries = vec![&db1, &db2, &db3];

        let info = extract_timeline_info(&primaries);

        assert_eq!(info.highest_timeline, 12);
        assert_eq!(info.primaries_with_highest_timeline.len(), 2);
        assert_eq!(info.primaries_with_lower_timeline.len(), 1);
        assert_eq!(info.primaries_with_lower_timeline[0].0.node_name, "db001");
    }

    #[test]
    fn synchronous_commit_weakened_refuses() {
        let db1 = primary_with_health(
            1,
            "db001",
            IP_DB1,
            PrimaryHealthBuilder::new()
                .with_synchronous_commit("remote_write")
                .build(),
        );
        let db2 = primary(2, "db002", IP_DB2, 12);

        let info = resolve_split_brain(&[&db1, &db2], &[]);

        assert_eq!(info.confidence, Confidence::Refuse);
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::SynchronousCommitWeakened { primary, value }
            if primary == "db001" && value == "remote_write"
        )));
    }

    #[test]
    fn empty_synchronous_standby_names_refuses() {
        // Empty SSN means SyncStandbysDefined() is false, so
        // synchronous_commit fast-exits without waiting on any standby --
        // the primary acks locally and immediately regardless of its
        // synchronous_commit setting. The quorum-sync safety argument does
        // not hold, independent of the synchronous_commit check.
        let db1 = primary_with_health(
            1,
            "db001",
            IP_DB1,
            PrimaryHealthBuilder::new()
                .with_synchronous_standby_names("")
                .build(),
        );
        let db2 = primary(2, "db002", IP_DB2, 12);

        let info = resolve_split_brain(&[&db1, &db2], &[]);

        assert_eq!(info.confidence, Confidence::Refuse);
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::SyncQuorumDisabled { primary } if primary == "db001"
        )));
    }

    #[test]
    fn unparseable_synchronous_standby_names_refuses() {
        let db1 = primary_with_health(
            1,
            "db001",
            IP_DB1,
            PrimaryHealthBuilder::new()
                // Missing '(' after the count -- the legacy (no-prefix) form
                // parses any comma-separated list, so this must keep the
                // "ANY "/"FIRST " prefix to actually fail parsing.
                .with_synchronous_standby_names("ANY 1 db002")
                .build(),
        );
        let db2 = primary(2, "db002", IP_DB2, 12);

        let info = resolve_split_brain(&[&db1, &db2], &[]);

        assert_eq!(info.confidence, Confidence::Refuse);
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::SyncQuorumDisabled { primary } if primary == "db001"
        )));
    }

    #[test]
    fn synchronous_commit_on_does_not_refuse() {
        // Both default to synchronous_commit = "on"
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary(2, "db002", IP_DB2, 12);

        let info = resolve_split_brain(&[&db1, &db2], &[]);
        assert_ne!(info.confidence, Confidence::Refuse);
    }

    #[test]
    fn primary_with_no_followers_emits_quorum_unsatisfied() {
        let db1 = primary_with_health(
            1,
            "db001",
            IP_DB1,
            PrimaryHealthBuilder::new()
                .with_synchronous_standby_names("ANY 1 (db002, db003")
                .build(),
        );

        let db2 = primary_with_health(
            2,
            "db002",
            IP_DB2,
            PrimaryHealthBuilder::new()
                .with_synchronous_standby_names("ANY 1 (db002, db003)")
                .build(),
        );

        let db3 = replica_following(3, "db003", IP_DB1, 11);

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        // db002 has no followers -> quorum unsatisfied
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::PrimaryQuorumUnsatisfied { primary, required: 1, observed: 0 }
                if primary == "db002"
        )));

        // db001 has db003 following -> quorum satisfied; no finding for db001
        assert!(!info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::PrimaryQuorumUnsatisfied { primary, .. }
                if primary == "db001"
        )));
    }

    #[test]
    fn quorum_unsatisfied_on_stale_primary_does_not_refuse() {
        // db002 has the higher timeline but is isolated: it requires db003 as a
        // sync standby, yet db003 is streaming from db001. db001 is the elected
        // primary, so db002's unsatisfied quorum is the proof behind the
        // resolution -- it must not drag the verdict to Refuse.
        let db1 = primary_with_followers(1, "db001", IP_DB1, 11, &["db003"]);
        let db2 = primary_with_health(
            2,
            "db002",
            IP_DB2,
            PrimaryHealthBuilder::new()
                .with_timeline(12)
                .with_synchronous_standby_names("ANY 1 (db003)")
                .build(),
        );
        let db3 = replica_following(3, "db003", IP_DB1, 11);

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.true_primary, "db001");
        assert_eq!(
            info.confidence,
            Confidence::BestEffort,
            "{:#?}",
            info.findings
        );
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::PrimaryQuorumUnsatisfied { primary, .. }
                if primary == "db002"
        )));
    }

    #[test]
    fn quorum_unsatisfied_on_elected_primary_is_conflicting() {
        // No replica evidence, so the resolver trusts timeline and elects the
        // higher-TL db002. But db002 requires a sync standby it doesn't have, so
        // we're keeping a primary that can't currently ack -> Conflicting.
        let db1 = primary(1, "db001", IP_DB1, 11);
        let db2 = primary_with_health(
            2,
            "db002",
            IP_DB2,
            PrimaryHealthBuilder::new()
                .with_timeline(12)
                .with_synchronous_standby_names("ANY 1 (db003)")
                .build(),
        );

        let info = resolve_split_brain(&[&db1, &db2], &[]);

        assert_eq!(info.true_primary, "db002");
        assert_eq!(
            info.confidence,
            Confidence::Conflicting,
            "{:#?}",
            info.findings
        );
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::PrimaryQuorumUnsatisfied { primary, .. }
                if primary == "db002"
        )));
    }

    #[test]
    fn gate_matches_fleet_shaped_application_name() {
        let db1 = NodeBuilder::new("prod-pg-app001-db001.sto1.example.com")
            .with_id(1)
            .with_ip(IP_DB1)
            .with_primary(
                PrimaryHealthBuilder::new()
                    .with_timeline(11)
                    .with_followers(&["prod_pg_app001_db003"])
                    .build(),
            )
            .build();
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = replica_following(3, "prod-pg-app001-db003.sto3.example.com", IP_DB1, 11);

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert_eq!(info.true_primary, "prod-pg-app001-db001.sto1.example.com");
        assert!(info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::BidirectionalFlushingConfirmed(link)
                if link.primary == "prod-pg-app001-db001.sto1.example.com"
                    && link.replica == "prod-pg-app001-db003.sto3.example.com"
        )));
    }

    #[test]
    fn quorum_satisfied_with_fleet_shaped_names() {
        // `synchronous_standby_names` lists standbys in application-name form;
        // `replicas_following` is keyed by `node_name` (FQDN). Regression for
        // F2: the intersection must normalize `node_name` before comparing, or
        // `observed` stays pinned at 0 on every fleet-shaped cluster.
        let db1 = primary_with_health(
            1,
            "prod-pg-app001-db001.sto1.example.com",
            IP_DB1,
            PrimaryHealthBuilder::new()
                .with_timeline(11)
                .with_synchronous_standby_names("ANY 1 (prod_pg_app001_db003)")
                .with_followers(&["prod_pg_app001_db003"])
                .build(),
        );
        let db2 = primary(2, "db002", IP_DB2, 12);
        let db3 = replica_following(3, "prod-pg-app001-db003.sto3.example.com", IP_DB1, 11);

        let info = resolve_split_brain(&[&db1, &db2], &[&db3]);

        assert!(!info.findings.iter().any(|f| matches!(
            f,
            SplitBrainFinding::PrimaryQuorumUnsatisfied { primary, .. }
                if primary == "prod-pg-app001-db001.sto1.example.com"
        )));
    }
}
