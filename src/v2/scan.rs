use std::{net::Ipv4Addr, sync::Arc};

use serde::{Deserialize, Serialize};
use tokio::{
    sync::{
        Semaphore,
        mpsc::{UnboundedReceiver, UnboundedSender},
    },
    task::JoinHandle,
};
use tokio_postgres::Client;
use tracing::{Instrument as _, instrument};

use anyhow::Context as _;

use crate::{
    config::get_config,
    errors::{self, DbErrorKind},
    pipeline::PipelineContext,
    v2::{
        db,
        node::Node,
        scan::{disk_check::DiskCheckOutcome, health_check_primary::PrimaryHealthCheckResult},
    },
};

pub mod disk_check;
pub mod health_check_primary;
pub mod health_check_replica;

#[instrument(skip_all, level = "info")]
pub async fn scan_nodes(
    _: Arc<PipelineContext>,
    mut rx: UnboundedReceiver<Node>,
    tx: UnboundedSender<AnalyzedNode>,
) {
    let semaphore = Arc::new(Semaphore::new(get_config().max_concurrency));
    let mut handles = Vec::new();
    while let Some(node) = rx.recv().await {
        let tx = tx.clone();
        let permit = Arc::clone(&semaphore)
            .acquire_owned()
            .await
            .expect("scan semaphore closed");
        handles.push(tokio::spawn(async move {
            let _permit = permit;
            scan(node, tx).await;
        }));
    }
    futures::future::join_all(handles).await;
}

#[instrument(skip(tx), level = "debug", fields(node_name = %node.name, node_id = node.id))]
async fn scan(node: Node, tx: UnboundedSender<AnalyzedNode>) {
    let node = Arc::from(node);
    let config = get_config();
    tracing::info!("starting node scan");

    // Start disk check in parallel if enabled — runs concurrently with PG health check
    let disk_check_handle = if config.check_disks && config.ssh_user.is_some() {
        let n = Arc::clone(&node);
        let user = config.ssh_user.clone().unwrap();
        Some(tokio::spawn(async move {
            disk_check::check_disk_health(&n, &user).await
        }))
    } else {
        None
    };

    // The task boundary turns a panic anywhere in the query path into a `JoinError`,
    // so the node is still reported and its cluster can complete.
    let examination = tokio::spawn(examine(Arc::clone(&node)).in_current_span());

    report(&node, examination, disk_check_handle, &tx).await;
}

/// Sends the one record a node gets, whatever became of its examination.
async fn report(
    node: &Node,
    examination: JoinHandle<AnalyzedNode>,
    disk_check: Option<JoinHandle<DiskCheckOutcome>>,
    tx: &UnboundedSender<AnalyzedNode>,
) {
    let mut analyzed = examination.await.unwrap_or_else(|err| {
        tracing::error!(node_name = %node.name, error = %err, "node examination ended without a result");
        AnalyzedNode::failed(node, Role::Unknown, DbErrorKind::Other)
    });
    analyzed.disk_check = collect_disk_check(disk_check).await;
    if tx.send(analyzed).is_err() {
        tracing::error!(node_name = %node.name, "failed to send analyzed node");
    }
}

/// Connects to the node and runs the role-specific health check. Every outcome,
/// failures included, is the returned record; `disk_check` is left for the caller.
async fn examine(node: Arc<Node>) -> AnalyzedNode {
    // Retry connection up to 3 times (initial attempt + 2 retries)
    let mut last_error = None;
    let (client, conn) = 'retry: {
        for attempt in 1..=3 {
            match db::connect(&node).await {
                Ok((client, conn)) => {
                    if attempt > 1 {
                        tracing::info!(
                            node_name = %node.name,
                            attempt = attempt,
                            max_attempts = 3,
                            "successfully connected after retry"
                        );
                    }
                    break 'retry (client, conn);
                }
                Err(e) => {
                    if attempt < 3 {
                        tracing::warn!(
                            node_name = %node.name,
                            attempt = attempt,
                            max_attempts = 3,
                            error = ?e,
                            "connection attempt failed, retrying"
                        );
                        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
                    } else {
                        tracing::error!(
                            node_name = %node.name,
                            attempt = attempt,
                            max_attempts = 3,
                            error = ?e,
                            "connection failed after all retries"
                        );
                    }
                    last_error = Some(e);
                }
            }
        }

        // If we get here, all retries failed
        let err = last_error.unwrap();
        return AnalyzedNode::failed(&node, Role::Unknown, errors::extract_kind(&err));
    };

    // The driver only logs. When it ends, tokio-postgres fails the in-flight query
    // and every later one with a closed error, so the query path below reports the node.
    let conn_node = Arc::clone(&node);
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            tracing::error!(
                node_name = %conn_node.name,
                error = ?e,
                kind = ?errors::classify_postgres(&e),
                "postgres connection closed with error",
            );
        }
    });

    let primary = match is_primary(&client).await {
        Ok(r) => r,
        Err(err) => {
            tracing::error!(node_name = %node.name, error = ?err, "is_primary check failed");
            return AnalyzedNode::failed(&node, Role::Unknown, errors::extract_kind(&err));
        }
    };

    if primary {
        health_check_primary::check(&client, &node).await
    } else {
        health_check_replica::check(&client, &node).await
    }
}

async fn collect_disk_check(
    handle: Option<JoinHandle<DiskCheckOutcome>>,
) -> Option<DiskCheckOutcome> {
    match handle {
        None => None,
        Some(h) => h.await.ok(),
    }
}

#[instrument(skip(client), level = "trace")]
async fn is_primary(client: &Client) -> anyhow::Result<bool> {
    let row = client
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .map_err(errors::pg_err)
        .context("attempting: SELECT pg_is_in_recovery()")?;
    let in_recovery = row.get::<usize, bool>(0);
    let is_primary = !in_recovery;
    tracing::debug!(is_primary, in_recovery, "Determined node role");
    Ok(is_primary)
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize, Clone)]
pub struct AnalyzedNode {
    pub id: u32,
    pub cluster_id: u32,
    pub node_name: String,
    pub pg_version: String,
    pub ip_address: Ipv4Addr,
    pub role: Role,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<DbErrorKind>,
    /// Disk health check result (populated for all nodes when --check-disks is set).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_check: Option<DiskCheckOutcome>,
}

impl AnalyzedNode {
    pub(super) fn failed(node: &Node, role: Role, kind: DbErrorKind) -> Self {
        Self {
            id: node.id,
            cluster_id: node.cluster_id,
            node_name: node.name.clone(),
            pg_version: node.pg_version.clone(),
            ip_address: node.ip_address,
            role,
            errors: vec![kind],
            disk_check: None,
        }
    }

    pub fn env(&self) -> String {
        self.node_name.split('-').next().unwrap().to_owned()
    }

    pub fn cluster_name(&self) -> String {
        self.node_name
            .split('-')
            .take(3)
            .collect::<Vec<&str>>()
            .join("-")
    }
}

/*
All nodes:
    Timeline (SELECT timeline_id FROM pg_control_checkpoint())

    Uptime (optional, helpful in failover analysis)

    Current WAL LSN (pg_current_wal_lsn() or pg_last_wal_receive_lsn()/pg_last_wal_replay_lsn() depending on role)

    System identifier (pg_control_system()) -> helps validate all nodes belong to same cluster

    Connection status of replicas (pg_stat_replication from primary)?

If primary:
    pg_is_in_recovery() -> false

    pg_current_wal_lsn() -> to calculate replication lag

    SELECT pid, application_name, client_addr, state, sync_state, write_lag, flush_lag, replay_lag FROM pg_stat_replication

    This gives:

    Connected replicas

    Lag metrics

    Sync status (sync, async, etc.)

    IP mapping of replica clients

    Timeline ID (SELECT timeline_id FROM pg_control_checkpoint())

If replica:
    pg_is_in_recovery() -> true

    pg_last_wal_receive_lsn() and pg_last_wal_replay_lsn()

    pg_stat_wal_receiver:

    status, receive_start_lsn, received_tli, sender_host, sync_priority, sync_state

    Crucial for understanding who the replica is following

    Timeline ID (to detect split-brain or divergence)

    Lag calculation (if possible: difference between replica LSN and primary LSN)

    Can't be calculated unless you know the primary’s current WAL LSN
*/

use crate::v2::scan::health_check_replica::ReplicaHealthCheckResult;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Unknown,
    /// If the primary health check fails.
    UnknownPrimary,
    /// If the replica health check fails.
    UnknownReplica,
    /// Primary node.
    Primary {
        health: Box<PrimaryHealthCheckResult>,
    },
    /// Replica node.
    Replica {
        health: Box<ReplicaHealthCheckResult>,
    },
}

impl Role {
    /// How much a record with this role says about its node: health data ranks
    /// above a known role without health, which ranks above no role at all.
    pub fn informativeness(&self) -> u8 {
        match self {
            Role::Unknown => 0,
            Role::UnknownPrimary | Role::UnknownReplica => 1,
            Role::Primary { .. } | Role::Replica { .. } => 2,
        }
    }

    pub fn variant_name(&self) -> &'static str {
        match self {
            Role::Unknown => "Unknown",
            Role::UnknownPrimary => "UnknownPrimary",
            Role::UnknownReplica => "UnknownReplica",
            Role::Primary { .. } => "Primary",
            Role::Replica { .. } => "Replica",
        }
    }

    pub fn is_primary(&self) -> bool {
        matches!(self, Role::Primary { .. })
    }

    pub fn is_replica(&self) -> bool {
        matches!(self, Role::Replica { .. })
    }

    /// Returns the primary health data if this role is Primary, None otherwise.
    pub fn as_primary(&self) -> Option<&PrimaryHealthCheckResult> {
        match self {
            Role::Primary { health } => Some(health),
            Role::Unknown | Role::UnknownPrimary | Role::UnknownReplica | Role::Replica { .. } => {
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use pretty_assertions::assert_eq;

    use super::*;

    fn db001() -> Node {
        Node {
            id: 1,
            cluster_id: 33,
            name: "dev-pg-app001-db001".to_owned(),
            pg_version: "15.14".to_owned(),
            ip_address: Ipv4Addr::new(10, 81, 12, 151),
        }
    }

    fn disk_check_outcome() -> DiskCheckOutcome {
        DiskCheckOutcome::Failed {
            reason: "SSH connection failed".to_owned(),
        }
    }

    async fn reported_records(examination: JoinHandle<AnalyzedNode>) -> Vec<AnalyzedNode> {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let disk_check = tokio::spawn(async { disk_check_outcome() });

        report(&db001(), examination, Some(disk_check), &tx).await;
        drop(tx);

        let mut records = Vec::new();
        while let Some(record) = rx.recv().await {
            records.push(record);
        }
        records
    }

    #[tokio::test]
    async fn panicked_examination_is_reported_once_as_unknown_node() {
        let examination = tokio::spawn(async { panic!("examination panicked") });

        let records = reported_records(examination).await;

        assert_eq!(
            records,
            vec![AnalyzedNode {
                id: 1,
                cluster_id: 33,
                node_name: "dev-pg-app001-db001".to_owned(),
                pg_version: "15.14".to_owned(),
                ip_address: Ipv4Addr::new(10, 81, 12, 151),
                role: Role::Unknown,
                errors: vec![DbErrorKind::Other],
                disk_check: Some(disk_check_outcome()),
            }]
        );
    }

    #[tokio::test]
    async fn examination_result_is_reported_once_with_disk_check_attached() {
        let examined = AnalyzedNode::failed(
            &db001(),
            Role::UnknownReplica,
            DbErrorKind::ConnectionRefused,
        );
        let returned = examined.clone();

        let records = reported_records(tokio::spawn(async { returned })).await;

        assert_eq!(
            records,
            vec![AnalyzedNode {
                disk_check: Some(disk_check_outcome()),
                ..examined
            }]
        );
    }

    #[test]
    fn informativeness_ranks_health_above_known_role_above_unknown() {
        use crate::v2::tests_common::{PrimaryHealthBuilder, ReplicaHealthBuilder};

        let primary = Role::Primary {
            health: Box::new(PrimaryHealthBuilder::new().build()),
        };
        let replica = Role::Replica {
            health: Box::new(ReplicaHealthBuilder::new().build()),
        };

        assert!(
            Role::Unknown.informativeness() < Role::UnknownPrimary.informativeness(),
            "a known role outranks no role"
        );
        assert!(
            Role::UnknownPrimary.informativeness() < primary.informativeness(),
            "health data outranks a bare role"
        );
        assert_eq!(
            Role::UnknownPrimary.informativeness(),
            Role::UnknownReplica.informativeness()
        );
        assert_eq!(primary.informativeness(), replica.informativeness());
    }
}
