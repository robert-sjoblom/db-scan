# ADR-002: Split-Brain Resolution Refinement

## Status

Proposed (2026-05-19). Incorporates five rounds of agent review.

**Revision (2026-12-09):** the timeline-only fallthrough no longer ignores unconfirmed replication evidence. With no gated follower on either side, one-sided or unidentifiable streaming evidence for a lower-TL primary, or a `wal_receiver` flushed past the fork on the lower timeline, now yields `Indeterminate` + `Refuse` in place of the `HigherTimeline` pick (§1, fallthrough guard). This ships one slice of `DivergentReplicaWal` (§7): a replica that still has a `wal_receiver` row on a timeline other than the highest, placed by the furthest position it reports. A replica whose row is gone, or whose receiver has moved to another timeline, is not covered; the receiver-less wedged state (C-g) is still undetected and keeps its interim behaviour.

**Revision (2026-09-30):** wording corrected after the end-to-end verification pass of 2026-09-10 (report kept outside the repo) and the first two live split brains, now pinned as fixtures under `tests/fixtures/split_brain/`. Corrected: node identity (cluster assumptions, §1), the empty-`synchronous_standby_names` gate (§2), acknowledged-vs-committed (§7 and the concepts doc), the post-promotion equal-timeline window (case matrix), where the captured LSNs surface (§5), the standby-initiated heartbeat (§1), derived quorum text and visible `Conflicting` (§3, §4), the stable equal-timeline label (Consequences), and the interim C-g behaviour (matrix row C-g).

**Revision (2026-06-07):** §7 (Divergent-WAL) reworked. The original framing treated `DivergentReplicaWal` as a replica-rebuild pointer anchored to the higher-TL primary's fork; that is wrong in two ways — it mis-states the remediation direction and, in the genuinely dangerous case, isn't even observable with the data the original §5 collects. The finding is a **committed-write-divergence safety gate** (-> `Refuse`); the correct remediation is **keep the lower TL, discard/rebuild the higher TL**; and detecting the dangerous case reliably needs control-file evidence we do not yet capture. See the revised §7, the new case-matrix row C-g, and the `DivergentReplicaWal` deferral. We have **no captured run** of the dangerous state, so the precise trigger and the verdict-flip are deferred until designed from real data; §7 explains why no `Refuse`-only floor is shipped in the interim, and matrix row C-g states what the tool prints until detection lands.

## Context

> **Background:** for the domain model this ADR assumes — timeline forks, why "divergent" is branch-relative, why flushed-past-fork implies acknowledged writes, and the verdict-vs-safety split — see [docs/concepts/split-brain.md](../concepts/split-brain.md). This ADR records *decisions*; that doc explains the *concepts*.

`src/v2/analyze/split_brain.rs` resolves split-brain by comparing timelines and checking which primary a replica's `wal_receiver.sender_host` points at. The check is too permissive: a `sender_host` match alone counts as "following," even when the streaming connection is dead and the row is stale.

The tool is run **after** a failover, when the cluster has been left in a stable but degraded state. The class of incident this ADR addresses is **slow fencing**: the old primary was supposed to be demoted/shut down as part of the failover, but the fence didn't take (or hasn't taken yet by the time scans resume). The result is a zombie primary persisting alongside the new one, sometimes accepting writes, sometimes not, depending on whether any replica is still acking for it. Scans observe the residue, not the failover-in-flight.

### Operational definition of "true primary"

The true primary is the one whose **sync quorum is satisfied and that is actively committing**. Under `synchronous_standby_names = 'ANY 1 (A, B)'`, this can be the lower-TL primary if it still has a replica flushing for it and the higher-TL primary's quorum is unsatisfied (e.g. its only available replica is the other one, which is stuck on the old primary).

**Active flushing replica evidence on a lower-TL primary correctly identifies it as the true primary.** The existing `ReplicaOverridesTimeline` variant (proposed renamed to `LowerTimelineHasQuorum` — see §4) codifies this case. The problem is observation: a stale `wal_receiver` row pointing at a no-longer-serving primary looks identical to an actively-streaming one in the current code. The gate added below is the test that separates the two.

### Cluster assumptions

- 1 primary + 2 replicas per cluster (replicas A and B). The resolver assumes this topology; >2 replicas is out of scope for v1.
- `synchronous_standby_names = 'ANY 1 (A, B)'` — quorum is satisfiable by either replica alone
- `application_name` is **not** the node name — it's a separate namespace. Configuration management derives it from the node's FQDN: the first label, with hyphens replaced by underscores, e.g. `prod-pg-app001-db002.sto1.example.com` -> `prod_pg_app001_db002`. Any comparison between `application_name` and `node_name` must apply this transform first; a literal `==` never matches.
- `wal_sender_timeout = 5min` and `wal_receiver_timeout = 5min` (300_000 ms each) on every node. On an idle-but-healthy link the primary sends nothing at all: the standby replies every `wal_receiver_status_interval` (10 s), which resets the sender's keepalive timer, so the heartbeat that refreshes `last_msg_receipt_time` is the *standby-initiated* ping at `wal_receiver_timeout / 2` ≈ 150 s (`walreceiver.c`), answered by the primary.
- The scanning role needs superuser or `pg_read_server_files` for `pg_read_file` on the timeline history; today it runs as superuser.

## Case matrix

Three-node inventory: `db001` (was pre-failover primary), `db002` (was replica A, now promoted to new primary on TL=N+1), `db003` (was replica B, still a replica with state varying).

The resolver is invoked only when ≥2 primaries are observed. In post-failover steady state with slow fencing, that means `db001` is a zombie primary (`pg_is_in_recovery()=false` because the fence didn't take) alongside `db002` (true new primary). The interesting variation is in `db003`'s state.

Whether `db001` is actively committing depends entirely on whether `db003` is flushing for it: `synchronous_standby_names = 'ANY 1 (A, B)'` on `db001` is satisfiable by `db003`'s ack (A = `db002`, now the primary itself; B = `db003`). On `db002` (new primary), the same setting is unsatisfiable unless `db003` reattaches: A = itself can't be its own standby, and B = `db003` is stuck elsewhere.

| # | `db003`'s `wal_receiver` | `db003` flushing? | `db001` committing? | True primary (operational) | Verdict + findings |
|---|---|---|---|---|---|
| C-a | `sender_host=db002`, `status=streaming`, recent receipt | Yes, for `db002` | No (no replica acking it) | `db002` | `Both` (timeline + flushing replica agree) + `BidirectionalFlushingConfirmed(db002, db003)` + `PrimaryQuorumUnsatisfied(db001)` |
| C-b | `sender_host=db001`, `status=streaming`, recent receipt, `received_tli=N` | Yes, for `db001` | Yes | **`db001`** — flushing-replica evidence makes this correct under the operational definition | `LowerTimelineHasQuorum` + `BidirectionalFlushingConfirmed(db001, db003)` + `PrimaryQuorumUnsatisfied(db002)` |
| C-c | Same as C-b, but `db003`'s `flushed_lsn` is past the TL=N->N+1 fork LSN | Yes, for `db001` | Yes | **`db001`** (same as C-b) | C-b verdict (already keeps lower TL = correct direction). `DivergentReplicaWal(db003, …)` is **informational, not Refuse**: in this 3-node cluster `db002`'s only candidate acker is `db003`, and `db003` is observably acking `db001` on TL=N, so `db002` provably client-acknowledged nothing on TL=N+1 (`synchronous_commit=remote_apply` on this fleet; `on` suffices). Its fork holds no acknowledged transactions -> fencing `db002` is safe and the verdict is confident. |
| C-d | `sender_host=db001` but `status ≠ streaming` (`waiting`, `restarting`, ...), OR `last_msg_receipt_time` aged out | No — gate rejects | No (without `db003` acking, `db001` can't satisfy its quorum) | `db002` | `HigherTimeline` (no flushing replica anywhere) + `ReplicaWalReceiverStale(db003, db001)`. Guarded (§1): if `db003`'s `flushed_lsn` is past the fork on TL=N, or `db001` still lists a fresh streaming row, the pick is withheld -> `Indeterminate` + `Refuse`. |
| C-e | `sender_host=db002`, actively flushing for `db002`, but `db001`'s `pg_stat_replication` still has a stale row for `db003` (within `wal_sender_timeout` of disconnect) | Yes, for `db002` | No (`db001`'s claimed replica is actually elsewhere) | `db002` | `Both` (replica's `wal_receiver` is authoritative; `db001`'s stale `pg_stat_replication` row is filtered because the replica-side match fails first) + `BidirectionalFlushingConfirmed(db002, db003)` |
| C-f | `wal_receiver` absent, or `status=stopped/starting`, or blocked on `restore_command` (archive corruption) | No | No (without `db003`, `db001`'s quorum is unsatisfied) | `db002` | `HigherTimeline`; the replica-stuck condition is **not** surfaced today: `analyze()` returns as soon as it sees two primaries, so no per-node check (archive, streaming, lag) runs on a split-brain cluster. Known gap. A fresh streaming row still listed on `db001` withholds the pick (§1 guard). |
| **C-g** (the dangerous case) | `db003` flushed past the fork on TL=N **while acking `db001`**, but has since been re-pointed at `db002` (TL=N+1) and is **wedged** — it cannot roll forward (its committed TL=N tail past X diverges from TL=N+1) and likely cannot establish a `wal_receiver` at all | No, **now** (but it *did* ack TL=N writes past X earlier) | No, **now** (lost its acker) | **`db001`** — it holds acked writes that exist nowhere else | **Resolver mis-picks `HigherTimeline` -> `db002`**, because at scan time no replica is live-following anyone. Acting on that demotes `db001` and **destroys acknowledged transactions.** `DivergentReplicaWal(db003) -> Refuse` must override the pick. **Detectability gap:** a wedged replica with no `wal_receiver` exposes no `received_tli`/`flushed_lsn`, so the §5-as-original data cannot prove "past fork" — see §7's capture requirement. **Interim behaviour, until detection lands:** the tool prints `CONFLICTING/SplitBrain: keep db002 (TL=N+1, quorum unsatisfied), demote db001 (TL=N, quorum unsatisfied); no replica observed streaming` (zone suffixes omitted). The `CONFLICTING/` prefix and the two quorum clauses are the only warning that the pick rests on timeline alone; the demote instruction is the wrong one in this row. |

The design's correctness rests on four facts visible in the matrix:

1. C-b and C-c are correctly resolved by the renamed `LowerTimelineHasQuorum` variant once the gate has confirmed `db003` is actively flushing for `db001`. The lower-TL primary is the true one *because* a replica is genuinely flushing for it.
2. C-d, C-e, and the inactive subcases of C-f require the gate to *reject* stale/one-sided evidence that the current code accepts. This is what the gate adds.
3. The verdict in C-b/C-c is the same whether the higher-TL primary (`db002`) is quorum-satisfied or not — but flagging `PrimaryQuorumUnsatisfied(db002)` in the findings tells the operator "the failover hasn't completed: the new primary has no replicas yet."
4. C-g is the case the original design missed. The acked writes live on the **lower** TL, but at scan time the lower-TL primary has no *live* follower (its acker wandered off and wedged), so the resolver's live-follower logic falls through to `HigherTimeline` and picks the wrong primary. The only thing standing between that pick and acknowledged-data loss is `DivergentReplicaWal -> Refuse`. This is the load-bearing case for the finding — and the one we cannot yet reliably observe (§7). Until then, C-g renders as stated in its matrix row.

**Gate precedence is asymmetric, not symmetric AND:** the replica's `wal_receiver` is the authoritative side (it names exactly one sender). The primary's `pg_stat_replication` is corroborating only. If the replica-side gate fails for primary X, no amount of primary-side state on X can rescue the match. This is what makes C-e resolve cleanly — `db001`'s stale row is filtered because `db003`'s `wal_receiver` doesn't name `db001`. Rescuing a match is all that is denied: when no replica passes the gate for anyone, a fresh row on X still blocks a timeline-only pick *against* X (§1, fallthrough guard).

Cases the design does **not** attempt to disambiguate from a single scan: scans that overlap an in-progress failover, where streaming connections are still within `wal_sender_timeout` of disconnect. The tool is typically run in stable post-failover state where this isn't an issue; verdicts produced during such windows are capped at `BestEffort` and re-converge once `wal_sender_timeout` elapses.

**Equal timelines are possible right after a promotion.** `pg_control_checkpoint().timeline_id` reports the last *completed* checkpoint. Promotion writes only an end-of-recovery record and requests a checkpoint afterwards (`xlog.c`, `PerformRecoveryXLogAction`), so a freshly promoted primary serves TL=N+1 while still reporting TL=N. In that window both primaries report TL=N, resolution routes to the equal-timeline branch (`ReplicaFollowing` or `Indeterminate`) that the matrix does not otherwise cover, and the tool reads the *old* timeline's `.history`. The window's size on this fleet is unmeasured; sampling `pg_control_checkpoint().timeline_id` against `pg_walfile_name(pg_current_wal_lsn())` at the next promotion is the pending measurement. If it matters, the fix is to capture the serving timeline from `pg_walfile_name(pg_current_wal_lsn())` and prefer it, never to force a checkpoint from the scanner.

## Decision

### 1. Flushing-liveness gate

Replace the current `sender_host == primary.ip` match in `build_replica_following_map`. A replica counts as following a primary only when all of:

- **Replica side (authoritative):**
  - `wal_receiver.sender_host` matches the primary. The comparison is `==` against `primary.ip_address.to_string()`; in environments where `primary_conninfo` uses a hostname, this comparison fails. Out of scope for v1; flag as a known limitation. (Current production uses IPs.)
  - `wal_receiver.sender_port == 5432`
  - `wal_receiver.status == "streaming"`. The walreceiver's status vocabulary is `stopped`, `starting`, `streaming`, `waiting`, `restarting`, `stopping` (`walreceiver.c`); `catchup` is a `pg_stat_replication.state` on the primary side and never appears here. `waiting` and `restarting` are rejected as not live. (The resolver also accepts the impossible `catchup` string on this side; it is inert.)
  - `wal_receiver.last_msg_receipt_time` is within `freshness_threshold` of the *replica's own* `current_time`, captured in the same query (see below).

- **Primary side (corroborating, only checked if replica side passes):**
  - The primary's `pg_stat_replication` has a row whose `application_name` equals the replica's node name normalized to the fleet's `application_name` form (`node_name.split('.')[0].replace('-', '_')` — see cluster assumptions above; the two are different namespaces). `application_name == ""` is **rejected** as unmatchable (postgres default when client doesn't set one; matches indiscriminately otherwise).
  - The row's `state` ∈ {`"streaming"`, `"catchup"`}, and explicitly `state ≠ "backup"` (which is a `pg_basebackup` client, not a replication consumer).
  - The row's `reply_time` is within `freshness_threshold` of the *primary's own* `current_time`. `reply_time` is stamped by the standby's clock, so this half of the gate is an inter-node comparison exposed to skew between the two nodes; the replica-side half is intra-node.

If the replica side passes but the primary side does not, emit `PrimaryDoesNotSeeReplica(primary, replica)` as a finding and do not count the replica as following (avoids endorsing a one-sided claim).

**Fallthrough guard (added 2026-12-09).** When the timelines differ and no replica passes the gate for any primary, the resolver used to keep the higher timeline unconditionally. It now does so only when nothing observed suggests that a lower-TL primary may hold acknowledged writes. Any of the following -> `SplitBrainResolution::Indeterminate` + `Confidence::Refuse`, with `true_primary` the first candidate by name, carrying no evidence:

- `PrimaryDoesNotSeeReplica(primary, replica)` naming a lower-TL primary. The replica is freshly streaming from it by its own account, so it may be the one receiving commits; only the corroboration failed (`application_name` outside the fleet transform, `reply_time` skew).
- `ReplicaStreamingFromUnknownSender { replica, sender_host, sender_port, received_tli }`. The replica-side status and freshness checks pass, and `sender_host`/`sender_port` match no candidate's inventory IP on 5432 (hostname-form `primary_conninfo`, a VIP, a second interface, another port). Either primary could be behind it. With no primary to take the threshold from, freshness uses the widest threshold among the candidates. Exception: when the receiver's `received_tli` is the highest timeline, only the higher-TL primary's lineage produces that timeline, so the replica cannot be acknowledging for a lower one; the finding is still emitted and the pick stands.
- `PrimaryReportsUnconfirmedReplica { primary, application_name, client_addr, state }` naming a lower-TL primary. Its `pg_stat_replication` has a row that cannot be ruled out and that no replica confirmed, typically because the replica is unreachable to the scanner. The guard reads the row more widely than the gate does: `state` ∈ {`"streaming"`, `"catchup"`} or a state this build does not recognise, with `reply_time` within `freshness_threshold` or NULL. Only a `reply_time` older than the threshold rules a row out; no name match is required. Rows in `startup`, `stopping` or `backup` are not counted. A row whose `application_name` is a candidate primary's fleet name is skipped: a promoted standby lingers in its old primary's view until the walsender notices, and everything it flushed for that primary is in its own WAL, so the row says nothing about writes the other candidate lacks. The row can outlive its connection until `wal_sender_timeout` fires, so it never makes a follower and never yields a pick *for* that primary. While it cannot be ruled out the primary may have been acknowledging commits moments ago, which is enough to withhold a pick *against* it. Known limitation: `reply_time` is stamped by the standby's clock, so skew beyond the threshold ages a live row out and the guard misses it.
- `DivergentReplicaWal`. A replica's `wal_receiver`, live or stale and whatever sender it names, has `received_tli` on any timeline other than the highest (a lower-TL primary's, or a third lineage no candidate is on), and the furthest position the replica reports is strictly past the LSN at which the higher-TL primary's history left that timeline (§7). The furthest of `wal_receiver.flushed_lsn`, `pg_last_wal_replay_lsn()` and `pg_last_wal_receive_lsn()` is used, because `flushed_lsn` restarts from the requested start point when a walreceiver starts on a timeline and is then a lower bound; the finding carries the position used. At or before the fork does not block. Known false positive: a replica replaying the new timeline from archive while an old receiver row still shows the lower `received_tli` reports a replay position past the fork and is refused until the row is replaced.
- `ReplicaForkPositionUnknown { replica, received_tli, higher_timeline_primary, fork_lsn }`. The same receiver off the highest timeline, where the comparison cannot be made. Either the higher-TL primary's history records no fork from that timeline (`fork_lsn` absent: sibling timelines after a second promotion from a common ancestor, or no history returned), so the replica's timeline is no known ancestor of the higher one and the pick is unsupported; or no position, or the fork LSN itself, could be parsed. A missing fork LSN with no receiver off the highest timeline refuses nothing.

`PrimaryDoesNotSeeReplica` and `PrimaryReportsUnconfirmedReplica` naming the *higher*-TL primary side with the timeline and leave `HigherTimeline` standing (`Conflicting`); they only take the place of the `no replica observed streaming` clause (§4). A replica with no `wal_receiver` while no primary lists a fresh row is both the benign replica-is-down case and the wedged C-g case; that fallthrough is unchanged (matrix rows C-f, C-g). A replica whose walreceiver keeps restarting can therefore alternate between a refusal (row visible) and the timeline pick (row absent) from scan to scan; a refusal followed by a pick on re-scan is no confirmation of the pick. The guard applies to the different-timeline path only; the equal-timeline path is untouched.

**Freshness threshold derivation per primary:**

```
freshness_threshold = wal_sender_timeout_ms / 2 + 30_000 ms
```

For the fleet's `wal_sender_timeout = 5min` this yields ~180 s. The cadence it must exceed is the standby-initiated ping at `wal_receiver_timeout / 2` = 150 s (cluster assumptions), so the number is right only because both GUCs are 5min on every node: the derivation reads the primary's `wal_sender_timeout`, while the replica-side row's lifetime is governed by the standby's `wal_receiver_timeout`, which the scanner does not collect. Changing `wal_receiver_timeout` alone would mis-size the gate silently; collecting it and deriving the replica-side threshold from it is the follow-up. `wal_sender_timeout_ms` is parsed from each primary's `configuration["wal_sender_timeout"]`, which `pg_settings` returns as raw milliseconds with no unit suffix; default 60_000 ms if missing/malformed.

Note that `pg_stat_replication.reply_time` (primary side) and `wal_receiver.last_msg_receipt_time` (replica side) have asymmetric update cadences — the primary side (`reply_time`) updates on the standby's `wal_receiver_status_interval` (~10 s), the replica side (`last_msg_receipt_time`) on the standby-initiated ping and its reply (~150 s on this fleet). A symmetric threshold is generous on the primary side; this is acceptable for v1.

Rejected as gate inputs (kept available as findings only): raw `flush_lsn` freshness (zombie rows hold fresh values until `wal_sender_timeout` fires), `flush_lag` (stops updating on idle clusters), archive recency (under TL fork the two primaries write different filenames; they do not collide).

### 2. Sanity gates -> Refuse

Before resolving, check:

- **`pg_control_system().system_identifier` consistency** across ALL nodes (primaries and replicas). A replica with a foreign `system_identifier` indicates a reseed/restore from an unrelated cluster; this is escalation-worthy regardless of split-brain. Mismatch -> `Confidence::Refuse` with `SystemIdentifierMismatch(nodes)`.
- **`synchronous_commit` durability** on every candidate primary. The `ANY 1 (A, B)` no-divergence claim depends on the standby actually fsyncing before ack. Refuse if any primary has `synchronous_commit` ∈ {`local`, `off`, `remote_write`, empty}. `remote_write` is included because it does not wait for fsync on the standby. Valid values: `on`, `remote_apply` (this fleet runs `remote_apply`).
- **`synchronous_standby_names` must actually define a quorum** on every candidate primary. The `synchronous_commit` check above only holds if a standby is named at all: with SSN empty or unparseable, `SyncStandbysDefined()` is false and `synchronous_commit` fast-exits without waiting on any standby, regardless of its setting — so an isolated primary with `synchronous_commit=on` and no SSN acks locally and immediately, and the quorum-sync safety argument this ADR rests on does not hold. Empty/unparseable SSN on a candidate primary -> `Confidence::Refuse` with `SyncQuorumDisabled(primary)`. This is independent of the `synchronous_commit` check: a primary can pass that check and still fail this one.
- **Health data for every candidate primary.** A node that answers `pg_is_in_recovery()` = false and then fails its health check (`Role::UnknownPrimary`) is a candidate with unread timeline, followers and sync settings. One such candidate -> `Confidence::Refuse` with `PrimaryHealthUnavailable { node, cause }` per unread candidate and `SplitBrainResolution::Indeterminate`; the remaining candidates are left uncompared. `true_primary` is the first candidate by name and carries no evidence.
- **Expected node count.** The rules below assume one primary and two replicas. A split brain in a cluster with any other number of nodes -> `Confidence::Refuse` with `UnexpectedNodeCount { node_count }` and `SplitBrainResolution::Indeterminate`; the resolver is not run and the candidates are left uncompared. `true_primary` is the first candidate by name and carries no evidence.
- **At most two candidate primaries.** Every rule below weighs one primary against one other: the timeline comparison, the fork LSN and the single replica whose allegiance decides the pair. Verdicts over pairs do not compose into a verdict over three, since the winner of one pair says nothing about the acknowledged writes a third primary may hold. More than two primaries with health data -> `Confidence::Refuse` with `TooManyPrimaries { primaries }` and `SplitBrainResolution::Indeterminate`, checked before any timeline grouping. Every candidate is listed in name order; `true_primary` is the first by name and carries no evidence.

The last three gates are checked in that order: node count, then unread primary health, then more than two primaries. A refusal naming an unread primary can therefore become `3 primaries` once that node answers.

In addition to setting `Confidence::Refuse`, **replicas with a `system_identifier` not matching the cluster's reference sysid are excluded from §1 gate input** — their replication evidence is treated as not endorsing any candidate, and they do not contribute to `observed` in the `PrimaryQuorumUnsatisfied` derivation (§4). Exclusion happens **before** `build_replica_following_map`, so excluded replicas never appear as followers in the map.

The **reference sysid** is the sysid agreed by ≥ 2 candidate primaries (i.e. the majority class in the 1+2 topology, where 2 of 2 primaries must agree). If candidate primaries themselves disagree (e.g. db001 sysid=X, db002 sysid=Y, no majority class), **all replicas are excluded** and the resolution falls back to timeline-only with `Confidence::Refuse`.

The `SystemIdentifierMismatch { nodes }` finding's `nodes` payload names every node whose sysid differs from the reference (or, when there's no reference, every primary involved in the disagreement plus every replica).

Exclusion and Refuse are orthogonal: exclusion prevents a foreign-cluster replica from acting as the deciding vote in the default timeline-based pick; Refuse tells the operator not to act on that pick regardless.

Not Refuse-worthy:
- `synchronous_standby_names` inconsistency across primaries — detection deferred (see Out of scope). Not Refuse-worthy regardless: each primary evaluates its own SSN locally, so divergence cannot break the per-primary quorum reasoning the resolver depends on.

### 3. Confidence states

Add a `Confidence` field to `SplitBrainInfo`:

```rust
enum Confidence {
    BestEffort,    // single-pass scan; gate passed; verdict is internally consistent
    Conflicting,   // signals partially contradict (verdict still chosen)
    Refuse,        // sanity gate failed; verdict not actionable
}
```

`Verified` is deliberately omitted from v1. Promoting `BestEffort` to `Verified` requires a two-pass stability check (deferred — §6).

**`Refuse` vs `Indeterminate`:** these are different axes.
- `Confidence::Refuse` means *the tool declines to interpret the evidence* because a sanity gate failed. The `resolution` field still carries the timeline-based pick for completeness, but downstream consumers should treat it as not-actionable.
- `SplitBrainResolution::Indeterminate` (kept) means *the evidence itself is inconclusive* (e.g., equal timelines with no replica evidence). Confidence is then `BestEffort`.
- Both together mean the tool declines and has no pick worth carrying: the last three §2 gates and the §1 fallthrough guard return `Indeterminate` with `Refuse`.

**Rendering.** `Refuse` replaces the resolution text with `REFUSE/<gate>` (§4, item 1). `Conflicting` keeps the resolution text and prefixes it with `CONFLICTING/`, so a verdict the resolver found evidence against is distinguishable from a clean `BestEffort` one on the row itself, not only in `details_json`. `BestEffort` carries no marker.

**No primary designated.** A result that is `Indeterminate`, or `Refuse` whatever its resolution, designates no primary (`SplitBrainInfo::designates_primary`). `true_primary` is then only a label, and no output surface repeats it:
- PRIMARY lists every candidate in name order behind a `?`: `? db001@sto1/db002@sto2`. Each candidate keeps its own timeline superscript when timelines differ. A designated result keeps `db002@sto2 vs db001@sto1`, kept primary first.
- REPLICAS shows a gated follower as `db003@sto3->?`. A designated result keeps `db003@sto3->db002@sto2`.
- The `SPLIT BRAIN DETECTED` log event carries `candidates` and omits `true_primary`, `stale_primaries` and `resolution_detail`. Every event carries `resolution` (variant name) and `confidence`; a designated one adds `resolution_detail`, the full resolution with timelines, followers and `fork_lsn`.
- `details_json` has `"true_primary": null`, `"stale_primaries": []` and a `candidates` array in name order. A designated result has no `candidates` key. `resolution` is unchanged and may still describe the comparison a sanity gate refused; a consumer checks `true_primary` or `confidence` before reading it.

**`PrimaryQuorumUnsatisfied` and confidence.** The finding lowers confidence to `Conflicting` only when it names the *elected* primary: keeping a primary that cannot currently satisfy its quorum is shaky, but not a break of the safety model. The same finding on a stale primary is the evidence behind the pick and leaves `BestEffort` intact. Consequence: `HigherTimeline` verdicts are always `Conflicting`, because that variant fires only when no primary has a live follower, so the elected primary's own quorum is unsatisfied. That is the intended reading of a timeline-only pick. Since the §1 fallthrough guard the variant also requires that no unconfirmed evidence speaks for a lower-TL primary.

### 4. Findings list and variant rename

Add `findings: Vec<SplitBrainFinding>` to `SplitBrainInfo`. Order: sanity-gate failures, then contradictions, then corroboration. Cap at ~5 surfaced items.

**Rename `SplitBrainResolution::ReplicaOverridesTimeline` to `LowerTimelineHasQuorum`.** The new name describes the outcome (which primary won and why) rather than the mechanism (which signal beat which). Operators reading the verdict at 3 AM should not have to translate "replica overrides timeline" into "the new primary is quorum-blocked, fence the wrong thing and you lose."

v1 finding categories:

- `SystemIdentifierMismatch { nodes }` — sanity gate
- `SynchronousCommitWeakened { primary, value }` — sanity gate
- `SyncQuorumDisabled { primary }` — sanity gate
- `PrimaryHealthUnavailable { node, cause }` — sanity gate
- `UnexpectedNodeCount { node_count }` — sanity gate
- `TooManyPrimaries { primaries }` — sanity gate
- `ReplicaWalReceiverStale { replica, claimed_sender }` — gate rejected stale replica-side evidence
- `PrimaryDoesNotSeeReplica { primary, replica }` — one-sided claim rejected; withholds a timeline-only pick when it names a lower-TL primary (§1 guard)
- `ReplicaStreamingFromUnknownSender { replica, sender_host, sender_port, received_tli }` — live receiver whose sender matches no candidate (§1 guard)
- `PrimaryReportsUnconfirmedReplica { primary, application_name, client_addr, state }` — primary-side row that cannot be ruled out and that no replica confirmed (§1 guard)
- `ReplicaForkPositionUnknown { replica, received_tli, higher_timeline_primary, fork_lsn }` — receiver on a lower timeline that cannot be placed against the fork (§1 guard)
- `DivergentReplicaWal { replica_node, replica_received_tli, replica_flushed_lsn, fork_tli, fork_lsn }` — position past the fork on a lower timeline (§1 guard, §7); `fork_tli` is the timeline that ended at `fork_lsn`, `replica_flushed_lsn` the furthest position the replica reports
- `BidirectionalFlushingConfirmed { primary, replica }` — positive corroboration
- `ReplicaInCatchup { replica, primary }` — informational, gate passed
- `PrimaryQuorumUnsatisfied { primary, required, observed }` — derivation rule below

**Derivation rule for `PrimaryQuorumUnsatisfied`:**

1. Parse `synchronous_standby_names` on the primary into `{ method, count, members }` (e.g. `ANY 1 (A, B)` -> method=ANY, count=1, members={A, B}). An empty or unparseable list is a §2 `Refuse` (`SyncQuorumDisabled`), so this derivation only runs for primaries whose list parsed; it never has to guess a count.
2. Build the set of replicas that **bidirectionally-gate-pass** for this primary (full §1 gate, both sides), excluding replicas filtered by §2 (foreign sysid).
3. `observed = |members ∩ gated_followers|`.
4. Emit if `observed < count`.

**Required for `LowerTimelineHasQuorum`:** when the resolution is `LowerTimelineHasQuorum`, the higher-TL (stale) primary by definition has zero gated followers (that's the precondition for the variant firing), so `observed = 0 < count` always holds. Implementations MUST emit `PrimaryQuorumUnsatisfied` for the stale primary in this case — the short-string contract (item 3) renders this finding inline, and without it the verdict text degenerates to the paradox the rename was supposed to fix.

**Short-string contract for `format_reason`:**

Operator-facing output (`reason.short`) must surface enough information for incident triage. The following are mandated, not polish — without them the design has no operational effect even when the resolver is internally correct:

1. **`Confidence::Refuse` overrides the resolution variant in the short string.** Lead with `REFUSE/` and name the failed sanity gate (e.g. `REFUSE/SplitBrain: system_identifier mismatch (dev-pg-app001-db003.sto3.example.com)`, listing the full name of every node whose identifier differs from the reference, comma-separated). The resolution-variant text MUST NOT appear when Refuse fires, to prevent operators from acting on a winner pick that is not actionable. More than two primaries are all named: `REFUSE/SplitBrain: 3 primaries (db001@sto1, db002@sto2, db003@sto3); cannot resolve`. When every sanity gate passed and the §1 fallthrough guard refused, name the evidence instead: one clause per finding, closed with `; cannot resolve` (e.g. `REFUSE/SplitBrain: db001@sto1 reports db003@sto3 streaming, unconfirmed from the replica side; cannot resolve`). A `pg_stat_replication` client is shown by node name when its `application_name` belongs to a cluster node and by its raw `application_name` otherwise (`client 'pg_receivewal'`). **Carve-out (deferred 2026-06-07 — see §7):** `DivergentReplicaWal` was to surface inline even under Refuse, with a rebuild instruction. The rebuild instruction stays deferred; since 2026-12-09 the finding is emitted by the §1 fallthrough guard and surfaces as evidence only.
2. **`LowerTimelineHasQuorum` short string MUST name the action**, not the mechanism. Acceptable: `SplitBrain: keep db001@sto1 (lower TL=N, has quorum), fence db002@sto2 (TL=N+1, quorum unsatisfied)`. Not acceptable: `SplitBrain: replica overrides timeline (N < N+1)` — that phrasing is paradox-shaped and was the trigger for the rename in the first place.
3. **`PrimaryQuorumUnsatisfied` MUST appear inline in the short string** when present, since it explains why the higher-TL primary lost. Without it the verdict reads as a paradox. Each node named in the string carries a quorum clause *derived from the finding naming that node*: `quorum unsatisfied` when one exists, `has quorum` when none does. The writer MUST NOT assert a quorum state per variant; in particular `HigherTimeline` fires only when no primary has a live follower, so its elected primary reads `quorum unsatisfied`, never `has quorum`.
4. **`DivergentReplicaWal`, when present, MUST surface inline in the SplitBrain short string** and MUST set `Confidence::Refuse`. **(Revised 2026-06-07.)** The original text mandated a remediation string `rebuild <replica> from <true-primary>`. That is now deferred, for two reasons:
   - **Direction.** The correct remediation is to **keep the lower TL and discard/rebuild the higher TL** — the lower-TL primary holds the acknowledged writes; the higher-TL primary was isolated and (by the cluster's quorum-sync invariant) acknowledged nothing on its fork, though it may hold locally committed, unacknowledged transactions (§7). So the node to rebuild is the *higher-TL primary* (and the divergent replica re-points onto the lower-TL true primary), not "the replica, from whatever the resolver currently calls true-primary." The template only produces the right instruction once the resolver actually names the **lower-TL** node as `true_primary` — which today it does not in C-g (it mis-picks `HigherTimeline`). Emitting a rebuild *direction* before that verdict-flip exists would print a backwards, data-destroying instruction.
   - **Until then, surface evidence + `Refuse`, not an action.** Render the raw facts inline — e.g. `REFUSE/SplitBrain: db003@sto3 holds WAL up to <lsn> on TL=N, past the fork at <lsn>; acknowledged writes may exist only on TL=N; cannot resolve` — and stop. This still prevents the silent-corruption path (an operator who sees `Refuse` + "acked writes diverged" will not blindly `repmgr standby follow`), without asserting a remediation the tool cannot yet substantiate. The rebuild verb (tear down + basebackup, not pg_rewind; archive-vs-fresh is operator judgment) returns once the verdict-flip lands (§7).
5. **`SystemIdentifierMismatch` and `SynchronousCommitWeakened` are escalation-worthy** independent of the split-brain verdict; they should drive an alerting path distinct from routine SplitBrain rendering.
6. **`Confidence::Conflicting` is rendered as a `CONFLICTING/` prefix** on the otherwise unchanged resolution text (§3). Node names render in the PRIMARY column's `db002@sto3` form, so the same node reads the same way across the row.

Phrasing is implementation detail; the *minimum information content* listed above is spec.

**Action-text ownership.** The writer (`format_reason`) derives the short string from `SplitBrainInfo.resolution` and `SplitBrainInfo.findings` — no new fields on the resolver types are required. The variant->action mapping is:

| Resolution | Short-string template |
|---|---|
| `Both` | `SplitBrain: keep {true} (TL={hi}, {q}), demote {stale} (TL={lo}, {q})` |
| `LowerTimelineHasQuorum` | `SplitBrain: keep {true} (lower TL={lo}, {q}), fence {stale} (TL={hi}, {q})` |
| `HigherTimeline` | `SplitBrain: keep {true} (TL={hi}, {q}), demote {stale} (TL={lo}, {q}); no replica observed streaming` |
| `ReplicaFollowing` | `SplitBrain: keep {true} ({q}), demote {stale} ({q}); same TL` |
| `Indeterminate` | `SplitBrain: cannot determine true primary (insufficient evidence)` |

`{true}` and `{stale}` render as `db002@sto3`; the resolver produces no result with several stale primaries today (§2), and the writer handles one defensively by repeating the `{stale}` clause for each, comma-separated, with a timeline only where the node reported one; `{q}` is `has quorum` or `quorum unsatisfied`, derived per node from `PrimaryQuorumUnsatisfied` (item 3). `Conflicting` prefixes the whole string with `CONFLICTING/`; `Refuse` replaces it (item 1). `ReplicaFollowing` carries no timeline and the variants gain no fields, so it says `same TL` instead.

The closing clause of the `HigherTimeline` template states what the scan observed: no replica was seen streaming by its own `wal_receiver`, and no candidate primary lists a row the §1 guard counts (streaming, catchup or an unrecognised state, with `reply_time` fresh or NULL, naming no candidate primary). It makes no claim about a replica the scanner could not reach. When a `PrimaryDoesNotSeeReplica` or `PrimaryReportsUnconfirmedReplica` finding naming the elected primary, or a `ReplicaStreamingFromUnknownSender` finding for a receiver on the highest timeline, is present, its clause takes the place of `no replica observed streaming` (e.g. `...; db002@sto2 reports db003@sto3 streaming, unconfirmed from the replica side`).

Findings concatenation:
- `PrimaryQuorumUnsatisfied` is the source of each node's `{q}` clause and is consumed by the template above, not separately appended. `same TL` is a variant precondition; `no replica observed streaming` is derived from the absence of the §1 guard's findings (above).
- `DivergentReplicaWal` renders as evidence under `REFUSE/` (item 4). Its remediation text is deferred (§7). When it returns it must follow §7's corrected direction (keep lower TL / rebuild the higher-TL node), not the original "rebuild `<replica>` from `<true-primary>`".
- Other findings appear in `details_json`, not in `short`.

### 5. New data to collect

Additions to `HEALTH_CHECK_PRIMARY_QUERY`:

- `system_identifier` from `pg_control_system()`, cast to text: `(SELECT system_identifier::text FROM pg_control_system())` to avoid `bigint`->JSON safe-int issues.
- Timeline-history file contents for the current TL:

  ```sql
  (WITH cc AS (SELECT timeline_id FROM pg_control_checkpoint())
   SELECT CASE
     WHEN cc.timeline_id = 1 THEN NULL
     ELSE pg_read_file(
       'pg_wal/' || lpad(upper(to_hex(cc.timeline_id)), 8, '0') || '.history',
       0,
       (1024 * 1024)::bigint,
       true
     )
   END
   FROM cc)
  ```

  The CTE evaluates `pg_control_checkpoint()` once; calling it twice in the same CASE risked a (negligible but real) race during a TL bump where the filename and the existence check disagree. The 4-arg form `pg_read_file(path, offset, length, missing_ok)` returns NULL if the file doesn't exist (e.g. during a fresh promotion window between TL bump and history-file write); the 1-arg form throws and would abort the entire `jsonb_build_object`. The 1 MiB length cap is far more than any realistic history file (typically <1 KiB) but bounds memory allocation.

  The filename is 8-digit uppercase hex padded (postgres writes via `%08X`); decimal padding will silently miss TLs ≥ 10. Privileges: `pg_read_file` needs superuser or `pg_read_server_files` (cluster assumptions).

Additions to `HEALTH_CHECK_REPLICA_QUERY`:

- `system_identifier::text` from `pg_control_system()` — for cross-node sanity gate. (Replicas inherit `system_identifier` from their basebackup source; mismatch detects a replica reseeded from a foreign cluster.)
- **(Added 2026-06-07, for §7 capture-first.)** The replica's **absolute applied/received LSN**. We *already* capture the control-file timeline (`timeline_id` via `pg_control_checkpoint()`), but today the only LSN we keep is the *difference* `pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn())` stored as `lag.apply_lag_bytes` — the gap, not the positions. Add the absolute values:
  - `pg_last_wal_replay_lsn()` — applied position, from the replica's own recovery state (present even with no live receiver).
  - `pg_last_wal_receive_lsn()` — received/flushed position (the ack-relevant one under `synchronous_commit=on`).

  **(Validated 2026-09-10.)** Both functions return SQL **NULL**, never `0/0`, when their position is zero: `xlogfuncs.c` guards each (in REL_15_14 as well as PG17, the two majors this fleet runs) with `if (recptr == 0) PG_RETURN_NULL();` ahead of `PG_RETURN_LSN(recptr)`. `Option<String>` is therefore the right shape, and there is no zero-LSN sentinel to special-case.

  **The hazard is staleness, not nullity.** A zero pointer is only reachable before any walreceiver has run (receive) or anything has been replayed (replay) within the current postmaster's life. Every node in this fleet is built as a standby or promoted from one, so a zero pointer is rare, but NULL is observable: on a production primary restarted since its promotion, `pg_last_wal_receive_lsn() IS NULL` returned `t` while `pg_last_wal_replay_lsn()` still held a pre-restart value. The two fields do not behave alike across a postmaster restart; treat each as independently nullable. Promotion terminates the walreceiver *without* restarting the postmaster, so `receivedUpto` survives intact from the node's standby days. A non-NULL value is a high-water mark from some earlier point in the postmaster's life, **not** evidence of a live receiver or of where the node is now. Detection built on these fields must source freshness separately (`wal_receiver` presence, `last_msg_receipt_time`, `lag.last_transaction_replay_at` against `current_time`) and must never read a bare `Some(_)` as a current position.

  Measured once on a promoted primary that had not restarted since promotion (`pg_is_in_recovery() = f`): `pg_last_wal_replay_lsn()` and `pg_last_wal_receive_lsn()` both return `6FD/7C0000A0`, which is exactly the TL 21 -> 22 switch point in the `.history` captured from that cluster. Both pointers freeze at the promotion LSN -- a promoting standby finishes replaying what it received, so the two converge on the fork point and then stop advancing. Two consequences: a non-NULL `pg_last_wal_replay_lsn()` is **not** evidence that a node is a replica (`pg_is_in_recovery()` is what distinguishes), and on a promoted primary these fields report where it was promoted, not where it is. The measurement does not generalise across a postmaster restart (above).

  Terminology: this section's "control-file position" shorthand is loose. `pg_control_checkpoint().timeline_id` does come from the control file, but both LSNs are read from shared memory. In production the receive pointer was zeroed by a postmaster restart while the replay pointer survived the same restart holding a stale value, so only `receive` is reliably reset, and neither says where the node is now.

  Rationale: a timeline-wedged replica (matrix C-g) may have **no `wal_receiver` row**, so `received_tli`/`flushed_lsn` are unavailable — exactly the state we most need. The control-file `timeline_id` (already captured) plus an absolute applied LSN let us place the replica relative to a primary's fork LSN even with no live receiver. *Capture only* for now (§7): gather the evidence so the next real C-g is diagnosable; no detection is wired off it yet. Both positions are emitted, alongside the control-file timeline, in the replica's info-level `replica health check completed` event, so a default-verbosity scan records them; the raw payload is dumped only at debug level and would leave a real C-g undiagnosable (verification pass, 2026-09-10).

Other:

- No scan-start clock is plumbed into `resolve_split_brain()`: the gate compares each node's own `current_time`, captured in the same health-check query, against that node's timestamps (§1). An earlier draft called for passing the scan-start `DateTime<Utc>` through; the intra-node design supersedes it.

### 6. Two-pass stability check (deferred)

Future enhancement: re-scan after ≥ `wal_sender_timeout`. If primary set, timelines, follower map, and `pg_replication_slots.active` set are unchanged, promote `BestEffort` to `Verified`. Out of scope for this ADR.

### 7. Divergent-WAL detection — deferred; capture-first (revised 2026-06-07)

**Revision (2026-12-09):** one slice of this is now detected, as a Refuse-only floor inside the timeline-only fallthrough (§1, fallthrough guard): a replica that still has a `wal_receiver` row with `received_tli` off the highest timeline, placed by the furthest position it reports. A replica with no such row, or one whose receiver restarted on another timeline, is outside it. It runs only when no replica passed the gate for any primary, so the provably safe C-c never reaches it, which answers the over-caution objection below for that subset. The rest of this section stands: the receiver-less wedged state (C-g) is still unobservable, the verdict-flip toward the lower TL and the remediation text are still deferred, and capture-first remains the plan for them.

`DivergentReplicaWal { replica_node, replica_received_tli, replica_flushed_lsn, fork_tli, fork_lsn }` stays a defined finding variant, but its **detection, confidence handling, and remediation are deferred.** The original spec — emit when a replica's `received_tli` < highest primary TL and `flushed_lsn` is past the *higher-TL primary's* fork LSN, map to `Refuse`, render "rebuild from true-primary" — was wrong on several counts that review surfaced:

**What the finding actually means.** A replica's `flushed_lsn` past the fork on the lower timeline is *proof of acknowledged writes* on that timeline: under `synchronous_commit = on`, the lower-TL primary does not ack a client commit until the standby has flushed it (this fleet runs `remote_apply`, which is stronger; weakened `synchronous_commit` is a separate Refuse gate, §2). So the finding detects **committed-write divergence** — acknowledged transactions that exist on the lower TL and that the higher-TL primary lacks. It is a safety signal, not a "which replica do I rebuild" pointer.

**Correct remediation direction: keep the lower TL, discard/rebuild the higher TL.** The higher-TL primary was isolated (no acker) and, by the cluster's quorum-sync invariant, acknowledged nothing on its fork. That branch is not necessarily empty: postgres writes and flushes the commit record before it waits for the standby (`xact.c` calls `SyncRepWaitForLSN` after the record is durable, and `syncrep.c` warns on a cancelled wait that the transaction "has already committed locally"), so locally committed, unacknowledged transactions may exist and be visible to sessions on that node. No client was told they succeeded, which is what makes discarding the branch defensible; it is a decision, not a no-op. The lower-TL primary holds the acknowledged writes. So the node to rebuild is the *higher-TL primary*, and the divergent replica re-points onto the *lower-TL* true primary. The original "rebuild `<replica>` from `<true-primary>`" inverts this whenever the resolver names the higher-TL node as `true_primary`.

**It requires a verdict-flip, not just a finding.** The dangerous case (matrix row C-g) is when the lower-TL primary's acker has wandered off, so at scan time no replica is live-following anyone and the resolver falls through to `HigherTimeline` -> picks the higher TL -> demoting it destroys the acked writes. The finding must drive the verdict toward lower-TL-canonical (or, failing that, force `Refuse`), not ride along as a footnote on a `HigherTimeline` pick.

**The 3-node proof — and why `Refuse` hinges on observability.** In the split-brain scope there are exactly two candidate primaries and one replica (db003). db002's quorum can be satisfied *only* by db003 (a peer primary is not its standby; a primary is not its own). So "is db002's fork empty of acked writes?" reduces to "is db003 acking db002?" — and a replica is on one timeline at a time. Therefore:
- When db003's allegiance is **observable** (e.g. C-c: streaming db001 on TL=N), we can *prove* db002's fork is empty and give a **confident** "keep db001, fence db002" verdict — no Refuse.
- `Refuse` is correct only when db003's allegiance is **unprovable** — the wedged C-g state.

**Why detection is deferred (the data gap).** The original trigger reads `received_tli`/`flushed_lsn` from `pg_stat_wal_receiver`. But a timeline-wedged replica (C-g — the case that matters) likely has *no* `wal_receiver` at all: it cannot establish streaming past the fork. So the original trigger fires in the provably-*safe* case (C-c) and misses the *dangerous* one (C-g) — data-loss danger and `wal_receiver`-based detectability are **anti-correlated**. And we have **no captured run** of the wedged state, so we don't actually know what it exposes. Shipping the trigger now would add over-caution to safe cases and false confidence to the dangerous one, which is why no conservative "Refuse-only floor" is shipped in the interim.

**Decision: capture-first.** Collect db003's timeline and applied LSN from the **control file**, independent of `wal_receiver` (§5), so the wedged state becomes observable and the next real C-g is diagnosable; the positions reach the info-level completion event (§5), not only the debug payload. Defer the `DivergentReplicaWal` emission, its confidence mapping, and the verdict-flip until designed from a captured occurrence. The `DivergentReplicaWal` variant maps to `Confidence::Refuse` in `determine_confidence_level`; its only emitter is the §1 fallthrough guard, and the receiver-less detection stays unbuilt until it can be designed from real data.

## Out of scope

- Scoring/weighted-aggregation. Rejected during brainstorm.
- Multi-dimensional verdict (separate `committing`/`intended`/`divergent` fields). Single-winner is correct under the operational definition.
- repmgr metadata integration. Possible follow-up; would shift authority from postgres state to repmgr.
- In-flight-failover detection. The tool runs in stable state; transient-window scans are capped at `BestEffort`.
- Cross-cluster signals (Pacemaker, etcd, VIP state).
- Topologies with >2 replicas. Resolver assumes 1+2.
- Hostname-form `primary_conninfo`. Current production uses IPs; flag as known limitation. Such a replica never counts as a follower; while it is live it withholds a timeline-only pick (§1 guard).
- `SyncStandbyNamesDiverged` finding emission. Detecting *policy* divergence (method/count/effective member set) requires normalization, because in this cluster's topology each primary's SSN structurally excludes itself — so the naive string compare fires on every split-brain even when the policy is identical (`ANY 1 (db002, db003)` on db001 vs. `ANY 1 (db001, db003)` on db002 is the same policy, different strings). Revisit when an actual SSN-drift incident demonstrates the need; until then the cost of getting the comparison right exceeds the value of an informational-only finding.
- Visual/layout polish for the report (colorization, column ordering, table styling). The *information content* mandated by §4's short-string contract is in scope; how it's visually formatted is not.

## Consequences

- Verdicts previously expressed as authoritative are now explicitly `BestEffort` until two-pass stability lands.
- `LowerTimelineHasQuorum` (renamed from `ReplicaOverridesTimeline`) is harder to trigger: stale replica evidence that previously qualified is filtered by the gate. C-b and C-c (the legitimate cases) resolve correctly on fleet-shaped names since the identity fix; the first two live captures (2026-09-30, fixtures under `tests/fixtures/split_brain/`) exercise C-a and C-b/C-c end to end.
- The timeline-only fallthrough refuses more often (§1 guard). A scan taken while a lower-TL primary still lists a fresh row for a replica that has just dropped reads `REFUSE/` until the row ages out or disappears. A later `HigherTimeline` on re-scan means only that the evidence is no longer visible; it does not show the lower-TL primary acknowledged nothing in between (§1, C-g).
- Renaming `ReplicaOverridesTimeline` is a breaking API change for `SplitBrainResolution` consumers; the writer and any external readers must be updated in the same PR.
- Adding `system_identifier` and timeline-history collection makes `HEALTH_CHECK_PRIMARY_QUERY` modestly larger; the scanning role must be superuser or hold `pg_read_server_files`.
- Tests that assert full `SplitBrainInfo` literals (in `split_brain.rs` and `analyze.rs`) each need the new `confidence` and `findings` fields. Mechanical but not free.
- `Indeterminate` is preserved as an evidence-state outcome; no evidence-based single-pass tiebreaker is added. Under equal timelines the `true_primary`/`stale_primaries` split falls back to node-name order so the result is stable across runs on identical state. That order is only a label: the short string reads `cannot determine true primary` and no output surface presents the label as a pick (§3).
