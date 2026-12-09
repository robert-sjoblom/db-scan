pub mod analyze;
pub mod capture;
pub mod cluster;
pub mod db;
pub mod node;
pub mod scan;
pub mod writer;

#[expect(clippy::cast_possible_truncation, reason = "it's a test")]
#[cfg(test)]
pub(crate) mod tests_common {
    use std::{collections::HashMap, net::Ipv4Addr};

    use chrono::{DateTime, Utc};

    use crate::v2::{
        cluster::Cluster,
        scan::{
            AnalyzedNode, Role,
            health_check_primary::{
                ArchiverStats, PgSyncSettings, PrimaryHealthCheckResult, ReplicationConnection,
                ReplicationSlot, ReplicationState,
            },
            health_check_replica::{LagInfo, ReplicaHealthCheckResult, WalReceiverInfo},
        },
    };

    pub mod healthy {
        static HEALTHY_CLUSTER_JSON: &str =
            include_str!("../tests/fixtures/healthy/NON_FAILOVER_CLUSTER.json");

        use crate::v2::cluster::Cluster;

        pub fn non_failover_cluster() -> Cluster {
            serde_json::from_str::<Cluster>(HEALTHY_CLUSTER_JSON).unwrap()
        }
    }

    /// Live split brains seen on 2026-09-30, anonymized to the `dev-pg-appNNN` scheme.
    /// Named by ADR-002 case-matrix row and the resolution each must yield.
    pub mod split_brain {
        use crate::v2::cluster::Cluster;

        static C_A_BOTH_JSON: &str = include_str!("../tests/fixtures/split_brain/C_A_BOTH.json");
        static C_B_LOWER_TIMELINE_HAS_QUORUM_JSON: &str =
            include_str!("../tests/fixtures/split_brain/C_B_LOWER_TIMELINE_HAS_QUORUM.json");

        /// Row C-a: db003 was re-pointed at the promoted db002 (TL=11) and the old
        /// primary db001 (TL=10) is an unfenced zombie with no follower.
        pub fn c_a_both() -> Cluster {
            serde_json::from_str::<Cluster>(C_A_BOTH_JSON).unwrap()
        }

        /// Row C-b/C-c: db002 promoted itself to TL=11 while isolated; db003 kept
        /// streaming from db001 (TL=10) past the fork, so db001 holds acknowledged
        /// writes db002 lacks.
        pub fn c_b_lower_timeline_has_quorum() -> Cluster {
            serde_json::from_str::<Cluster>(C_B_LOWER_TIMELINE_HAS_QUORUM_JSON).unwrap()
        }
    }

    pub struct PrimaryHealthBuilder {
        current_time: DateTime<Utc>,
        replication_count: usize,
        followers: Vec<String>,
        follower_state: ReplicationState,
        follower_reply_time: Option<DateTime<Utc>>,
        follower_reply_time_missing: bool,
        system_identfier: String,
        timeline_history: Option<String>,
        replay_lag: Option<String>,
        configuration: HashMap<String, String>,
        timeline_id: i32,
        archiver: ArchiverStats,
        replication_slots: Vec<ReplicationSlot>,
        sync_state: PgSyncSettings,
    }

    impl PrimaryHealthBuilder {
        pub fn new() -> Self {
            // archive_mode=on by default so check_archive doesn't flag every
            // test fixture as ArchivingDisabled. Tests that need the missing
            // case override via with_config.
            let mut configuration = HashMap::new();
            configuration.insert("archive_mode".to_owned(), "on".to_owned());
            configuration.insert("synchronous_commit".to_owned(), "on".to_owned());
            // db001's list: `ANY 1` over the other two nodes in application-name form.
            // Postgres rejects a zero count, so a primary with no live follower among
            // these names reports quorum unsatisfied. Tests that name their nodes
            // differently override via with_synchronous_standby_names.
            configuration.insert(
                "synchronous_standby_names".to_owned(),
                "ANY 1 ( dev_pg_app001_db002, dev_pg_app001_db003 )".to_owned(),
            );
            Self {
                current_time: DateTime::<Utc>::UNIX_EPOCH,
                replication_count: 0,
                followers: Vec::new(),
                follower_state: ReplicationState::Streaming,
                follower_reply_time: None,
                follower_reply_time_missing: false,
                system_identfier: "6968745321024393216".to_owned(),
                timeline_history: None,
                replay_lag: None,
                configuration,
                timeline_id: 11,
                archiver: ArchiverStats {
                    archived_count: 0,
                    failed_count: 0,
                    last_archived_wal: None,
                    last_archived_time: None,
                    last_failed_wal: None,
                    last_failed_time: None,
                },
                replication_slots: vec![],
                sync_state: PgSyncSettings::Quorum,
            }
        }

        pub fn with_sync_state(mut self, sync_state: PgSyncSettings) -> Self {
            self.sync_state = sync_state;
            self
        }

        pub fn with_replication(mut self, count: usize) -> Self {
            self.replication_count = count;
            self
        }

        /// Add `pg_stat_replication` rows with explicit `application_name`s
        /// matching given replica node names. Used by tests that need the
        /// flushing-liveness gate's primary side to corroborate.
        pub fn with_followers(mut self, followers: &[&str]) -> Self {
            self.followers = followers.iter().map(|s| (*s).to_owned()).collect();
            self
        }

        /// Override the `state` field on every generated `pg_stat_replication`
        /// row. Default is `Streaming`.
        pub fn with_follower_state(mut self, state: ReplicationState) -> Self {
            self.follower_state = state;
            self
        }

        /// Override `reply_time` on every generated `pg_stat_replication` row.
        /// Default is the wall clock, which the gate reads as fresh.
        pub fn with_follower_reply_time(mut self, reply_time: DateTime<Utc>) -> Self {
            self.follower_reply_time = Some(reply_time);
            self
        }

        /// NULL `reply_time` on every generated `pg_stat_replication` row.
        pub fn without_follower_reply_time(mut self) -> Self {
            self.follower_reply_time_missing = true;
            self
        }

        pub fn with_lag(mut self, lag: &str) -> Self {
            self.replay_lag = Some(lag.to_owned());
            self
        }

        pub fn with_config(mut self, configuration: HashMap<String, String>) -> Self {
            // Extend (not replace) so defaults like archive_mode=on persist
            // unless the caller explicitly overrides the same key.
            self.configuration.extend(configuration);
            self
        }

        pub fn with_archiver(mut self, archiver: ArchiverStats) -> Self {
            self.archiver = archiver;
            self
        }

        pub fn with_timeline(mut self, id: i32) -> Self {
            self.timeline_id = id;
            self
        }

        pub fn with_system_identifier(mut self, identifier: &str) -> Self {
            self.system_identfier = identifier.to_owned();
            self
        }

        pub fn with_timeline_history(mut self, timeline_history: &str) -> Self {
            self.timeline_history = Some(timeline_history.to_owned());
            self
        }

        pub fn with_synchronous_commit(mut self, value: &str) -> Self {
            self.configuration
                .insert("synchronous_commit".to_owned(), value.to_owned());
            self
        }

        pub fn with_synchronous_standby_names(mut self, value: &str) -> Self {
            self.configuration
                .insert("synchronous_standby_names".to_owned(), value.to_owned());
            self
        }

        pub fn build(self) -> PrimaryHealthCheckResult {
            let base_lsn = "48F/6957B540";
            let has_high_lag = self
                .replay_lag
                .as_ref()
                .is_some_and(|lag| parse_lag_seconds(lag).is_some_and(|seconds| seconds >= 5));

            let lagging_lsn = if has_high_lag {
                "48F/6357B540" // ~100MB behind
            } else {
                base_lsn
            };

            let app_names: Vec<String> = if self.followers.is_empty() {
                (0..self.replication_count)
                    .map(|i| format!("dev_pg_app001_db00{}", i + 2))
                    .collect()
            } else {
                self.followers
            };

            let replication: Vec<ReplicationConnection> = app_names
                .iter()
                .enumerate()
                .map(|(i, name)| ReplicationConnection {
                    pid: 1000 + i as i32,
                    usesysid: 0x4003,
                    usename: "replicator".to_owned(),
                    application_name: name.clone(),
                    client_addr: Some(format!("10.8{}.12.151", i + 2)),
                    client_hostname: None,
                    client_port: Some(63512 + i as i32),
                    backend_start: Utc::now(),
                    backend_xmin: Some("621647066".to_owned()),
                    state: self.follower_state.clone(),
                    sent_lsn: Some(base_lsn.to_owned()),
                    write_lsn: Some(lagging_lsn.to_owned()),
                    flush_lsn: Some(lagging_lsn.to_owned()),
                    replay_lsn: Some(lagging_lsn.to_owned()),
                    write_lag: Some("00:00:00.000354".to_owned()),
                    flush_lag: Some("00:00:00.000895".to_owned()),
                    replay_lag: self.replay_lag.clone(),
                    sync_priority: 1,
                    sync_state: self.sync_state.clone(),
                    reply_time: if self.follower_reply_time_missing {
                        None
                    } else {
                        Some(self.follower_reply_time.unwrap_or_else(Utc::now))
                    },
                })
                .collect();

            PrimaryHealthCheckResult {
                current_time: self.current_time,
                timeline_id: self.timeline_id,
                system_identifier: self.system_identfier,
                timeline_history: self.timeline_history,
                uptime: "26 days 14:39:06.703824".to_owned(),
                current_wal_lsn: base_lsn.to_owned(),
                configuration: self.configuration,
                replication,
                archiver: self.archiver,
                replication_slots: self.replication_slots,
            }
        }
    }

    impl Default for PrimaryHealthBuilder {
        fn default() -> Self {
            Self::new()
        }
    }

    fn parse_lag_seconds(lag: &str) -> Option<u64> {
        let parts: Vec<&str> = lag.split(':').collect();
        if parts.len() != 3 {
            return None;
        }
        let hours: u64 = parts[0].parse().ok()?;
        let minutes: u64 = parts[1].parse().ok()?;
        let seconds_parts: Vec<&str> = parts[2].split('.').collect();
        let seconds: u64 = seconds_parts[0].parse().ok()?;
        Some(hours * 3600 + minutes * 60 + seconds)
    }

    pub struct ReplicaHealthBuilder {
        current_time: DateTime<Utc>,
        timeline_id: i32,
        system_identifier: String,
        lag: LagInfo,
        sender_host: String,
        sender_port: i32,
        wal_receiver_status: String,
        last_msg_receipt_time: Option<DateTime<Utc>>,
        has_wal_receiver: bool,
        flushed_lsn: String,
        last_wal_replay_lsn: Option<String>,
        last_wal_receive_lsn: Option<String>,
    }

    impl ReplicaHealthBuilder {
        pub fn new() -> Self {
            Self {
                current_time: DateTime::<Utc>::UNIX_EPOCH,
                timeline_id: 11,
                system_identifier: "6968745321024393216".to_owned(),
                lag: LagInfo {
                    apply_lag_bytes: Some(0),
                    last_transaction_replay_at: Some(Utc::now()),
                },
                sender_host: "127.1.12.151".to_owned(),
                sender_port: 5432,
                wal_receiver_status: "streaming".to_owned(),
                last_msg_receipt_time: Some(Utc::now()),
                has_wal_receiver: true,
                flushed_lsn: "48F/6957B540".to_owned(),
                last_wal_replay_lsn: None,
                last_wal_receive_lsn: None,
            }
        }

        pub fn with_timeline(mut self, id: i32) -> Self {
            self.timeline_id = id;
            self
        }

        pub fn with_system_identifier(mut self, system_identifier: &str) -> Self {
            self.system_identifier = system_identifier.to_owned();
            self
        }

        pub fn with_sender_host(mut self, host: &str) -> Self {
            self.sender_host = host.to_owned();
            self
        }

        pub fn with_sender_port(mut self, port: i32) -> Self {
            self.sender_port = port;
            self
        }

        pub fn with_wal_receiver_status(mut self, status: &str) -> Self {
            self.wal_receiver_status = status.to_owned();
            self
        }

        pub fn with_last_msg_receipt_time(mut self, t: Option<DateTime<Utc>>) -> Self {
            self.last_msg_receipt_time = t;
            self
        }

        pub fn with_flushed_lsn(mut self, lsn: &str) -> Self {
            self.flushed_lsn = lsn.to_owned();
            self
        }

        pub fn with_last_wal_replay_lsn(mut self, lsn: &str) -> Self {
            self.last_wal_replay_lsn = Some(lsn.to_owned());
            self
        }

        pub fn with_last_wal_receive_lsn(mut self, lsn: &str) -> Self {
            self.last_wal_receive_lsn = Some(lsn.to_owned());
            self
        }

        pub fn without_wal_receiver(mut self) -> Self {
            self.has_wal_receiver = false;
            self
        }

        pub fn with_lag(mut self, lag: LagInfo) -> Self {
            self.lag = lag;
            self
        }

        pub fn build(self) -> ReplicaHealthCheckResult {
            let wal_receiver = if self.has_wal_receiver {
                Some(WalReceiverInfo {
                    pid: 4_053_449,
                    status: self.wal_receiver_status,
                    receive_start_lsn: "47F/67000000".to_owned(),
                    receive_start_tli: self.timeline_id,
                    written_lsn: "48F/6957B540".to_owned(),
                    flushed_lsn: self.flushed_lsn,
                    received_tli: self.timeline_id,
                    last_msg_send_time: Some(Utc::now()),
                    last_msg_receipt_time: self.last_msg_receipt_time,
                    latest_end_lsn: "48F/6957B540".to_owned(),
                    latest_end_time: Some(Utc::now()),
                    slot_name: None,
                    sender_host: self.sender_host,
                    sender_port: self.sender_port,
                    conninfo: "user=replicator host=127.1.12.151".to_owned(),
                })
            } else {
                None
            };

            ReplicaHealthCheckResult {
                current_time: self.current_time,
                timeline_id: self.timeline_id,
                system_identifier: self.system_identifier,
                wal_receiver,
                lag: self.lag,
                conflicts_by_db: HashMap::new(),
                configuration: HashMap::new(),
                last_wal_receive_lsn: self.last_wal_receive_lsn,
                last_wal_replay_lsn: self.last_wal_replay_lsn,
            }
        }
    }

    impl Default for ReplicaHealthBuilder {
        fn default() -> Self {
            Self::new()
        }
    }

    pub struct NodeBuilder {
        id: u32,
        cluster_id: u32,
        node_name: String,
        ip_address: Ipv4Addr,
        role: Role,
    }

    impl NodeBuilder {
        pub fn new(name: &str) -> Self {
            Self {
                id: 1,
                cluster_id: 33,
                node_name: name.to_owned(),
                ip_address: Ipv4Addr::new(10, 81, 12, 151),
                role: Role::Unknown,
            }
        }

        pub fn with_id(mut self, id: u32) -> Self {
            self.id = id;
            // PrimaryHealthBuilder generates client_addr as 10.8{i+2}.12.151
            // for replication slot index i (so first replica = 10.82.12.151).
            // Mirror the same convention here so make_node(2, _, Replica) gets
            // an IP that check_lag/check_quorum can match against pg_stat_replication.
            self.ip_address = Ipv4Addr::new(10, 80 + id as u8, 12, 151);
            self
        }

        pub fn with_ip(mut self, ip: Ipv4Addr) -> Self {
            self.ip_address = ip;
            self
        }

        pub fn with_primary(mut self, health: PrimaryHealthCheckResult) -> Self {
            self.role = Role::Primary {
                health: Box::new(health),
            };
            self
        }

        pub fn with_replica(mut self, health: ReplicaHealthCheckResult) -> Self {
            self.role = Role::Replica {
                health: Box::new(health),
            };
            self
        }

        pub fn with_unknown(mut self) -> Self {
            self.role = Role::Unknown;
            self
        }

        pub fn build(self) -> AnalyzedNode {
            AnalyzedNode {
                id: self.id,
                cluster_id: self.cluster_id,
                node_name: self.node_name,
                pg_version: "15.14".to_owned(),
                ip_address: self.ip_address,
                role: self.role,
                errors: vec![],
                disk_check: None,
            }
        }

        pub fn build_with_role(mut self, role: Role) -> AnalyzedNode {
            self.role = role;
            self.build()
        }
    }

    pub struct ClusterBuilder {
        id: u32,
        name: String,
        env: String,
        nodes: Vec<AnalyzedNode>,
    }

    impl ClusterBuilder {
        pub fn new(name: &str) -> Self {
            let env = name.split('-').next().unwrap_or("dev").to_owned();
            Self {
                id: 33,
                name: name.to_owned(),
                env,
                nodes: vec![],
            }
        }

        pub fn with_nodes(mut self, nodes: Vec<AnalyzedNode>) -> Self {
            self.nodes = nodes;
            self
        }

        pub fn build(self) -> Cluster {
            Cluster {
                id: self.id,
                name: self.name,
                env: self.env,
                nodes: self.nodes,
            }
        }
    }
}
