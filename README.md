# db-scan

A PostgreSQL cluster health monitoring tool that scans, analyzes, and reports on the health status of PostgreSQL clusters with streaming replication.

This is a project that's tightly coupled to our current setup, so it's probably mostly useless to outsiders. That said, it's open source so do with it what thou wilst.

Large parts of this readme (but not the code) was AI-summarized. Tread carefully.

## Features

- **Cluster Health Detection**: Identifies healthy, degraded, critical, and unknown cluster states
- **Split-Brain Detection**: Detects and resolves split-brain scenarios using timeline and replica evidence
- **Replication Monitoring**: Tracks replication lag, replica status, and synchronization state
- **Failover Detection**: Identifies clusters that have experienced failover
- **Archive Failure Detection**: Detects when WAL archiving is enabled but has never succeeded
- **Disk Health Checks** (optional): SSHes into nodes and parses `dmesg` for I/O, filesystem, and block device errors
- **Watch Mode**: Continuously rescans unhealthy clusters at a configurable interval
- **Concurrent Scanning**: Parallel health checks across multiple clusters and nodes
- **Multiple Output Formats**: Terminal output (with colors) and CSV export
- **Structured Logging**: Full tracing support with spans and structured fields

## Installation

### Prerequisites

- Rust 1.70+ (for building from source)
- PostgreSQL credentials and SSL certificates
- Network access to PostgreSQL nodes
- A Database Portal that the tool can connect to to get an initial list of nodes to scan

### Database Portal API Requirements

The tool expects a REST API endpoint that returns PostgreSQL node information. The API must:

**Endpoint**: `GET <your-portal>/api/v1/nodes`

Configure the URL in your config file (`$XDG_CONFIG_HOME/db-scan/config.yml`):

```yaml
database_portal:
  url: https://your-api.com/api/v1/nodes
```

**Cache Behavior**:
- Responses are cached in `/tmp/nodes_response.json`
- Cache is valid for 24 hours
- Stale cache triggers automatic re-fetch

**Response Format**:
```json
{
  "items": [
    {
      "id": 1,
      "cluster_id": 33,
      "node_name": "dev-pg-app001-db001.sto1.example.com",
      "pg_version": "15.14",
      "ip_address": "127.1.12.151"
    },
    {
      "id": 2,
      "cluster_id": 33,
      "node_name": "dev-pg-app001-db002.sto2.example.com",
      "pg_version": "15.14",
      "ip_address": "127.2.12.151"
    }
  ],
  "count": 2
}
```

**Required Fields**:
- `items`: Array of node objects
- `count`: Total number of nodes returned
- Each node must have: `id`, `cluster_id`, `node_name`, `pg_version`, `ip_address`

**Node Naming Convention**:
Nodes must follow the naming pattern: `{env}-pg-{app}-{db}.{zone}.{domain}`
- Example: `dev-pg-app001-db001.sto1.example.com`
- The tool uses this pattern to extract environment, cluster name, and database number (GOOD FIRST PR IF YOU EXTRACT THIS INTO CONFIG)

### Build from Source

```bash
cargo build --release
```

The binary will be available at `target/release/db-scan`

### Optional Features

#### Disk health checks

Pass `--check-disks` at runtime (no feature flag needed). Requires `--ssh-user` or the `SSH_USER` env var.

```bash
db-scan --check-disks --ssh-user first_last
```

**How it works:**
- SSHes into every node and runs `dmesg -T`
- Parses output for I/O errors, filesystem errors (EXT4/XFS), and block device errors
- Errors are surfaced as **Degraded { DiskIoErrors }** or **Critical { FilesystemErrors }** cluster states

## Configuration

### Config File

By default, `db-scan` loads `~/.config/db-scan/config.yml` (respects `$XDG_CONFIG_HOME`). Use `--config <PATH>` to specify a different file, or `--no-config` to skip loading one entirely.

```yaml
postgres:
  user: myuser
  sslkey: /path/to/ssl.key
  sslcert: /path/to/ssl.crt
  sslrootcert: /path/to/ca.crt
  cert_clusters:
    - dev-pg-app002

defaults:
  user: postgres
  password: secret

ssh:
  user: first_last

display:
  log_level: info
  no_color: false

scan:
  max_concurrency: 256
  # Seconds (1-3600) one node gets for connect, role check and health check before it is reported as timed out.
  node_timeout_secs: 30

# Optional: upload each run's pipeline state to an internal postgres for
# building an analyzer test corpus. Off by default. See "Remote Capture" below.
capture:
  enabled: false
  postgres:
    hosts:
      - capture-db001.example.com
      - capture-db002.example.com
    port: 5432
    dbname: db_scan_captures
    user: capture_writer
```

All fields are optional. CLI flags and environment variables take precedence over the config file. `PGPASSWORD` is never read from the config file. Keys db-scan does not recognise are reported on stderr and ignored, so a config written for another release still loads.

Nodes outside `dev` always connect with the client certificate as `postgres.user`. A `dev` node does so only when its cluster is listed in `postgres.cert_clusters`; other `dev` nodes connect with `defaults.user` and `defaults.password`. The list defaults to empty.

### Environment Variables

```bash
export PGUSER="your-username"
export PGPASSWORD="your-password"
export PGSSLKEY="/path/to/ssl.key"
export PGSSLCERT="/path/to/ssl.crt"
export PGSSLROOTCERT="/path/to/ca.crt"
export RUST_LOG="info"  # or debug, trace, warn, error
```

### Command-Line Options

```bash
db-scan [OPTIONS]

Options:
  --config <PATH>                          Path to config file [default: $XDG_CONFIG_HOME/db-scan/config.yml]
  --no-config                              Skip loading the config file
  --pguser <PGUSER>                        PostgreSQL username
  --pgpassword <PGPASSWORD>                PostgreSQL password
  --pgsslkey <PGSSLKEY>                    Path to SSL key file
  --pgsslcert <PGSSLCERT>                  Path to SSL certificate file
  --pgsslrootcert <PGSSLROOTCERT>          Path to SSL root certificate file
  -c, --cluster <CLUSTER>                  Filter by cluster name (regex)
  -l, --log-level <LOG_LEVEL>              Log level [default: info]
  --show-healthy                           Show healthy clusters in output
  --show-failover                          Show clusters that have experienced failover
  --csv <PATH>                             Write results to CSV file
  --no-color                               Disable terminal colors
  --watch [<SECONDS>]                      Watch mode: rescan unhealthy clusters repeatedly [default interval: 60s]
  -s, --silence-tracing                    Suppress tracing output (useful with --watch)
  --check-disks                            Enable disk health checks via SSH on nodes
  --ssh-user <SSH_USER>                    SSH user for disk checks (e.g. "first_last") [env: SSH_USER]
  --max-concurrency <N>                    Max nodes scanned in parallel [default: 256] [env: DB_SCAN_MAX_CONCURRENCY]
  --default-user <USER>                    Default PostgreSQL user for non-cert auth [env: DEFAULT_USER]
  --default-pass <PASS>                    Default PostgreSQL password for non-cert auth [env: DEFAULT_PASS]
  -h, --help                               Print help
  -V, --version                            Print version
```

## Usage

### Basic Usage

```bash
# Scan all clusters
db-scan

# Filter by cluster name (regex)
db-scan --cluster 'prod-pg-app'
db-scan --cluster '.*-ts-.*'

# Show healthy clusters
db-scan --show-healthy

# Export to CSV
db-scan --csv results.csv

# Watch mode: rescan unhealthy clusters every 60 seconds
db-scan --watch --silence-tracing

# Watch mode with custom interval
db-scan --watch 30

# Include disk health checks via SSH
db-scan --check-disks --ssh-user first_last

# Increase logging verbosity
db-scan --log-level debug
```

### Output Format

Terminal output prints a stage-timings block followed by a cluster health table:

```
Node Discovery     0 ms
Scan             424 ms
Clustering       454 ms
Analysis         454 ms
Output           454 ms
────────────────────────
Total           1.78 s
STATUS   CLUSTER        PRIMARY                    REPLICAS              LAG DISK REASON
HEALTHY  dev-pg-app001  db001@sto1                 db002,db003           -   -    -
CRITICAL prod-pg-app123 db001@sto1⁷ vs db002@sto2⁸ db003@sto3->db001@sto1 -   -    SplitBrain: keep db001@sto1 (lower TL=7, has quorum), fence db002@sto2 (TL=8, quorum unsatisfied)

⁷ = timeline id
```

Notes on the format:
- `PRIMARY` and replica cells include the node's zone (`@sto1`).
- A chained replica shows its upstream: `db003@sto3->db001@sto1`.
- When split-brain is detected, the primary cell reads `<keep> vs <stale>` with superscript timeline markers; footnote keys appear below the table.
- When the split-brain cannot be resolved (`REFUSE/...` or `cannot determine true primary` in `REASON`), no node is singled out: the primary cell lists every candidate in name order behind a `?` (`? db001@sto1/db002@sto2`), a following replica shows `db003@sto3->?`, and `details_json` has `"true_primary": null` with the nodes under `candidates`. Check `true_primary` / `confidence` before reading `resolution`.
- `LAG` shows `-` when not applicable (no replica or no measurement), otherwise a byte count (e.g. `80MB`).
- `DISK` is only populated when `--check-disks` is enabled.

When the table would be empty, one line says why:

- `All N scanned cluster(s) healthy; nothing to display.` Every scanned cluster is healthy and hidden (see `--show-healthy`).
- `No clusters scanned.` The scan ran without any cluster to examine. The reason follows on stderr, for example `nothing scanned: no nodes matched --cluster 'prod-pg-app999'`.

### CSV Output

`--csv <PATH>` writes one row per displayed cluster, the same clusters the table shows:

```
scan_time,status,cluster,primary,replicas,lag_bytes,reason,details_json
2026-01-02T03:04:05Z,HEALTHY,dev-pg-app001,db001@sto1,"db002,db003",0,-,{}
```

- `scan_time` is when the output stage of the scan that produced the row started, which is the start of that scan, in UTC as RFC 3339 with seconds precision. Every row of one scan carries the same value. The column was added in front of the existing ones, so a consumer that reads columns by position has to shift by one; reading by header name is unaffected.
- Fields are encoded per RFC 4180: a field containing a comma, a double quote or a line break is quoted, and a double quote inside it is doubled. Two replicas (`db002,db003`), most `reason` texts and `details_json` are quoted for that reason, so read the file with a CSV parser instead of splitting on commas. Lines end with a line feed.
- `primary` and `replicas` hold the table's cell text without the timeline superscripts. `lag_bytes` is a plain byte count, empty when there is no measurement.
- The file is created, or truncated if it exists, once at startup and the header is written before the first scan. Running db-scan again with the same path starts a new file.
- Rows within a scan follow the table's order. They are written when the scan completes, each row in a single write with nothing held back in a buffer.
- In watch mode every scan appends its rows below the single header, each scan with its own `scan_time`, so an interrupted watch keeps every completed scan on disk. A scan with nothing to display appends nothing.
- A cluster that recovers during a watch stops appearing unless `--show-healthy` is set. A missing row therefore says nothing about recovery; only a `HEALTHY` row records it.
- If the file cannot be created at startup, `csv write failed: <path>: <cause>; continuing without CSV output` is printed on stderr and the scan runs without CSV output. If a row cannot be written later, `csv write failed: <path>: <cause>` is printed on stderr once for that scan, and watch mode keeps going. A row that fails is dropped and never written later, and whatever part of it reached the file is removed before the next row. Neither changes the exit code.

### Exit Codes

| Code | Meaning |
|------|---------|
| 0 | The scan completed and every scanned cluster is Healthy |
| 1 | The scan completed and at least one cluster is Degraded, Critical or Unknown, or no cluster was scanned |
| 2 | Configuration error |
| 3 | The scan could not run or failed (node list unavailable, pipeline error) |

A single scan that ends with code 1 says why on stderr: `N of M scanned cluster(s) not healthy` or `nothing scanned: ...`. Fatal errors are written to stderr as a single line, such as `scan failed: ...` or `config error: ...`, at every log level and with `--silence-tracing`. Portal entries that cannot be parsed are skipped and counted on stderr (`skipped N node(s) from the portal that could not be parsed`); when none can be parsed the scan fails with code 3. Invalid command-line syntax keeps the argument parser's own exit code. `self-update` exits 0 on success and 1 on failure. A failed capture upload or CSV write never changes the exit code.

### Watch Mode

Watch mode rescans the clusters that were unhealthy in the previous scan and ends with `All clusters healthy. Exiting watch mode.` (exit code 0) once every one of them has come back from a rescan classified Healthy.

- A watched cluster that a rescan does not return stays watched and is reported on stderr: `cluster prod-pg-app007 was not returned by the scan; still watching it`.
- If the first scan fails, watch mode exits with code 3. If a later rescan fails, the previous table stays on screen, the error is printed to stderr beneath it, the watched set is kept, and the scan is retried after the interval.
- Interrupting with Ctrl-C while clusters are still watched exits with code 1.

## Health States

### Healthy ✅
- One primary and two replicas online
- Replication lag < 5 seconds (80MB at 16MB/s WAL generation)
- All replicas streaming

### Degraded ⚠️
- **ReducedRedundancy**: A node is unreachable, or a replica accepted the connection and then failed its health check
- **HighReplicationLag**: Lag exceeds 5 second threshold
- **RebuildingReplica**: Replica is rebuilding (no WAL receiver)
- **ChainedReplica**: Cascading replication detected
- **DiskIoErrors**: I/O or block device errors detected in dmesg (requires `--check-disks`)

### Critical 🚨
- **NoPrimary**: No primary node found
- **SplitBrain**: Multiple primaries detected. A node that reports itself as primary and then fails its health check counts as one; the verdict is then `REFUSE/SplitBrain` and names that node. More than two primaries are never compared; the verdict names all of them (`REFUSE/SplitBrain: 3 primaries (db001@sto1, db002@sto2, db003@sto3); cannot resolve`)
- **WritesBlocked**: Primary with sync_commit=on but no replicas
- **WritesUnprotected**: Primary with sync_commit=off and no replicas
- **ArchiveFailure**: WAL archiving is enabled but has never successfully archived
- **FilesystemErrors**: Filesystem errors (EXT4/XFS) detected in dmesg (requires `--check-disks`)

### Unknown ❓
- **NoNodesReachable**: Cannot connect to any nodes
- **UnexpectedTopology**: The cluster does not have exactly 3 nodes (for example `UnexpectedTopology: 2 nodes, expected 3`). SplitBrain, NoNodesReachable, NoPrimary and PrimaryHealthCheckFailed take precedence when they apply; the remaining single-primary checks are skipped. In such a cluster NoPrimary, PrimaryHealthCheckFailed and NoNodesReachable carry the count (`NoPrimary (2 nodes, expected 3)`), and a split brain is left unresolved (`REFUSE/SplitBrain: 4 nodes, expected 3; cannot resolve`)
- **PrimaryHealthCheckFailed**: The only primary accepted the connection and then failed its health check

## Architecture

### Components

1. **Scanner** (`v2/scan/`): Connects to PostgreSQL nodes and executes health checks
2. **Cluster Builder** (`v2/cluster.rs`): Groups nodes into clusters by cluster id and emits every cluster, whatever its node count, once all nodes are scanned
3. **Analyzer** (`v2/analyze/`): Evaluates cluster health and detects issues
4. **Writer** (`v2/writer/`): Formats and outputs results (terminal, CSV)

### Data Flow

```
Nodes API -> Scanner -> Analyzed Nodes -> Cluster Builder -> Clusters -> Analyzer -> Health Status -> Writer -> Output
```

## Split-Brain Resolution

When multiple primaries are detected, the tool uses multiple strategies to determine the true primary:

1. **Timeline Analysis**: Higher timeline ID indicates more recent promotion
2. **Replica Evidence**: Which primary are the replicas following?
3. **Combined Evidence**: Both timeline and replica data agree
4. **Override Case**: Replicas override timeline (isolated failed promotion)

## Remote Capture

Optionally, each db-scan run can persist its full pipeline state to an internal postgres so production cluster scenarios accumulate as an analyzer test corpus. Off by default; opt in via config.

Design rationale and decisions: `docs/adr/003-remote-capture.md`.

### Enabling

Add a `capture:` block to the config:

```yaml
capture:
  enabled: true
  postgres:
    hosts:
      - capture-db001.example.com
      - capture-db002.example.com
    port: 5432
    dbname: db_scan_captures
    user: capture_writer
```

SSL certs are inherited from the top-level `postgres:` block; the password is taken from `PGPASSWORD`. `enabled` defaults to true when omitted; set it to false to keep the block in place without capturing. When the block is absent or `enabled: false`, capture is off and the pipeline stage degrades to pure forwarding.

List every node of the capture cluster under `hosts`. At the start of each scan db-scan tries them in order and writes to the first one that accepts writes, so after a failover the next run finds the new primary. All hosts share `port`, `dbname` and `user`. A single `host` key still works; when both are set, `host` is tried first.

### Destination schema (operator-owned)

db-scan does **not** create or migrate this table. The DDL below is the contract:

```sql
CREATE TABLE db_scan.db_scan_captures (
    id              BIGSERIAL    NOT NULL,
    run_id          UUID         NOT NULL,
    captured_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    binary_version  TEXT         NOT NULL,
    binary_git_sha  TEXT,
    hostname        TEXT         NOT NULL,
    blob            JSONB        NOT NULL,
    received_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT db_scan_captures_pkey PRIMARY KEY (id)
);
```

- One row per cluster scanned. All rows from a single run share a `run_id`.
- `hostname` is the cluster name (not the machine running db-scan).
- `blob` is the serialized `ClusterHealth` (the analyzer's per-cluster output).
- Requires PG15+ (`gen_random_uuid()`).

### Failure mode

Capture is best-effort. Finding no writable host, insert errors, and timeouts (5 s per host when connecting, 5 s for the insert) are logged and ignored — the diagnostic itself is never gated on capture health.

## Development

### Running Tests

```bash
cargo test
```

### Code Structure

```
src/
├── main.rs                    # Entry point
├── config.rs                  # CLI + config file merge
├── database_portal.rs         # Node API client
├── exit.rs                    # Process exit codes
├── logging.rs                 # Tracing setup
├── pipeline.rs                # Scan -> analyze -> write orchestration
├── timings.rs                 # Stage timing instrumentation
├── watch.rs                   # Watch-mode rescan decision
└── v2/
    ├── node.rs                # Node data structure
    ├── cluster.rs             # Cluster builder
    ├── db.rs                  # Database connection
    ├── db/
    │   └── db_error.rs        # Database error taxonomy
    ├── scan.rs                # Scan orchestration
    ├── scan/
    │   ├── health_check_primary.rs
    │   ├── health_check_replica.rs
    │   └── disk_check.rs      # SSH/dmesg disk checks
    ├── analyze.rs             # Health analysis entry point
    ├── analyze/
    │   ├── checks.rs          # Individual health checks
    │   ├── classify.rs        # Verdict classification
    │   └── split_brain.rs     # Split-brain resolution
    ├── writer.rs              # Output dispatch
    └── writer/
        ├── build.rs           # Build view rows from cluster state
        ├── view.rs            # Row/view data types
        ├── terminal.rs        # Terminal renderer
        ├── csv.rs             # CSV renderer
        └── units.rs           # Byte/duration formatting
```

## Logging

The tool uses structured logging with tracing. All logs include relevant context fields:

```rust
tracing::info!(
    node_name = %node.node_name,
    attempt = attempt,
    "successfully connected after retry"
);
```

Spans are used for major operations to provide hierarchical context.

## Support

lol, no