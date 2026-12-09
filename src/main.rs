use std::{
    collections::BTreeSet,
    io::Write as _,
    process::ExitCode,
    sync::Arc,
    time::{Duration, Instant},
};

use regex_lite::Regex;
use tokio::sync::mpsc::UnboundedSender;

use crate::{
    config::{CONFIG, get_config},
    exit::Exit,
    pipeline::{Pipeline, PipelineContext},
    timings::{Event, Stage},
    v2::{
        analyze::analyze_clusters,
        capture::capture,
        cluster::cluster_builder,
        db,
        node::Node,
        scan::scan_nodes,
        writer::{ClusterOutcome, CsvFile, ScanResult, Status, WriterOptions, write_results},
    },
    watch::WatchDecision,
};

mod config;
mod database_portal;
mod errors;
mod exit;
mod logging;
mod pipeline;
mod timings;
mod updater;
mod v2;
mod watch;

fn main() -> ExitCode {
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Install rustls default crypto provider");

    // Self-update fast path: bypass config validation (which requires PGPASSWORD etc).
    if std::env::args().nth(1).as_deref() == Some("self-update") {
        return match updater::update() {
            Ok(()) => Exit::Success,
            Err(e) => {
                eprintln!("self-update failed: {e:#}");
                Exit::SelfUpdateFailed
            }
        }
        .into();
    }
    let args = match config::load() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("config error: {e:#}");
            return Exit::Config.into();
        }
    };

    if args.print_config {
        println!("{args:#?}");
        return Exit::Success.into();
    }

    run(args).into()
}

#[tokio::main]
async fn run(args: config::DbScanConfig) -> Exit {
    if !args.silence_tracing {
        logging::setup(args.log_level.clone());
    }

    if args.check_disks && args.ssh_user.is_none() {
        tracing::warn!(
            "--check-disks enabled but ssh_user is not set (CLI --ssh-user, SSH_USER env, or ssh.user in config); disk checks will be skipped"
        );
    }

    v2::db::setup(&args);

    // Extract options before moving args
    let writer_options = Arc::new(WriterOptions {
        show_healthy: args.show_healthy,
        show_failover: args.show_failover,
        csv: args.csv.as_deref().and_then(open_csv),
        no_color: args.no_color,
    });
    let watch_interval = args.watch.map(Duration::from_secs);

    CONFIG.set(args).unwrap();

    // Best-effort version check; capped so a slow/unreachable GitHub doesn't stall scans.
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking(updater::nag_if_outdated),
    )
    .await;

    match watch_interval {
        Some(interval) => run_watch_mode(writer_options, interval).await,
        None => run_single_scan(writer_options).await,
    }
}

async fn run_single_scan(writer_options: Arc<WriterOptions>) -> Exit {
    let now = Instant::now();

    let (timings_tx, timings_rx) = tokio::sync::mpsc::unbounded_channel::<Event>();
    let timings_handle = tokio::spawn(timings::reporter(timings_rx));

    let result = run_scan(&timings_tx, Arc::clone(&writer_options), None).await;

    let _ = timings_tx.send(Event::Complete);
    drop(timings_tx);

    let elapsed = now.elapsed();
    tracing::info!(
        duration_ms = elapsed.as_millis(),
        duration_secs = elapsed.as_secs_f64(),
        "scan completed"
    );

    if let Ok(Some(s)) = timings_handle.await {
        print!("{s}");
    }

    if let Ok(scan_result) = &result {
        print!("{}", scan_result.output);
    }
    report_csv_failure(&writer_options);

    match result {
        Ok(scan_result) => {
            let exit = Exit::from_outcomes(&scan_result.outcomes);
            match exit {
                Exit::NothingScanned => {
                    eprintln!("{}", nothing_scanned_message(get_config().cluster.as_ref()));
                }
                Exit::Unhealthy => eprintln!("{}", unhealthy_message(&scan_result.outcomes)),
                Exit::Success | Exit::Config | Exit::ScanFailed | Exit::SelfUpdateFailed => {}
            }
            exit
        }
        Err(e) => {
            eprintln!("{}", scan_failed_message(&e));
            Exit::ScanFailed
        }
    }
}

/// Creates the CSV file for this run. A path that cannot be written is
/// reported and the run goes on without CSV output.
fn open_csv(path: &str) -> Option<CsvFile> {
    match CsvFile::create(path) {
        Ok(csv) => Some(csv),
        Err(failure) => {
            eprintln!("{failure}; continuing without CSV output");
            None
        }
    }
}

fn report_csv_failure(writer_options: &WriterOptions) {
    if let Some(failure) = writer_options.csv.as_ref().and_then(CsvFile::take_failure) {
        eprintln!("{failure}");
    }
}

const CLEAR_SCREEN: &str = "\x1B[2J\x1B[1;1H";

async fn run_watch_mode(writer_options: Arc<WriterOptions>, interval: Duration) -> Exit {
    let mut watched: Option<BTreeSet<String>> = None;
    let mut last_output = String::new();

    loop {
        // Timings are intentionally discarded in watch mode
        let (timings_tx, _) = tokio::sync::mpsc::unbounded_channel::<Event>();

        let outcomes =
            match run_scan(&timings_tx, Arc::clone(&writer_options), watched.as_ref()).await {
                Ok(scan_result) => {
                    // Cleared only when a new table replaces the old one, and
                    // flushed at once so stderr lines land below it. A failed
                    // scan leaves the previous table on screen.
                    print!("{CLEAR_SCREEN}{}", scan_result.output);
                    let _ = std::io::stdout().flush();
                    last_output = scan_result.output;
                    Ok(scan_result.outcomes)
                }
                Err(e) => Err(e),
            };
        report_csv_failure(&writer_options);

        match watch::decide(watched.as_ref(), outcomes) {
            WatchDecision::AllClear => {
                println!("\nAll clusters healthy. Exiting watch mode.");
                return Exit::Success;
            }
            WatchDecision::NothingScanned => {
                eprintln!("{}", nothing_scanned_message(get_config().cluster.as_ref()));
                return Exit::NothingScanned;
            }
            WatchDecision::Abort { error } => {
                eprintln!("{}", scan_failed_message(&error));
                return Exit::ScanFailed;
            }
            WatchDecision::Rescan {
                watched: next,
                missing,
            } => {
                for name in &missing {
                    eprintln!("{}", missing_cluster_message(name));
                }
                println!(
                    "\nRescanning {} cluster(s) in {} seconds...",
                    next.len(),
                    interval.as_secs()
                );
                watched = Some(next);
            }
            WatchDecision::Retry {
                watched: kept,
                error,
            } => {
                eprintln!("{}", scan_failed_message(&error));
                eprintln!(
                    "Still watching {} cluster(s). Retrying in {} seconds...",
                    kept.len(),
                    interval.as_secs()
                );
            }
        }

        // Wait for interval or Ctrl+C
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("\n\nInterrupted. Last scan state:");
                print!("{}", last_output);
                return Exit::Unhealthy;
            }
            () = tokio::time::sleep(interval) => {}
        }
    }
}

fn scan_failed_message(error: &anyhow::Error) -> String {
    format!("scan failed: {error:#}")
}

fn nothing_scanned_message(cluster_pattern: Option<&Regex>) -> String {
    match cluster_pattern {
        Some(pattern) => format!(
            "nothing scanned: no nodes matched --cluster '{}'",
            pattern.as_str()
        ),
        None => "nothing scanned: the node list is empty".to_owned(),
    }
}

fn unhealthy_message(outcomes: &[ClusterOutcome]) -> String {
    let unhealthy = outcomes
        .iter()
        .filter(|o| match o.status {
            Status::Healthy => false,
            Status::Unknown | Status::Degraded | Status::Critical => true,
        })
        .count();
    format!(
        "{unhealthy} of {} scanned cluster(s) not healthy",
        outcomes.len()
    )
}

fn missing_cluster_message(name: &str) -> String {
    format!("cluster {name} was not returned by the scan; still watching it")
}

async fn run_scan(
    timings_tx: &UnboundedSender<Event>,
    writer_options: Arc<WriterOptions>,
    watched: Option<&BTreeSet<String>>,
) -> anyhow::Result<ScanResult> {
    let cfg = get_config();

    // Set up capture DB connection before building the pipeline and moving args
    let capture_client = if let Some(pg_cfg) = &cfg.capture_cfg() {
        match db::connect_with(pg_cfg).await {
            Ok((client, conn)) => {
                tokio::spawn(async move {
                    if let Err(e) = conn.await {
                        tracing::error!(error = ?e, "capture connection closed");
                    }
                });
                Some(Arc::new(client))
            }
            Err(e) => {
                tracing::warn!(error = ?e, "capture setup failed; capture disabled");
                None
            }
        }
    } else {
        None
    };

    let pipeline_ctx = PipelineContext::new(timings_tx.clone(), writer_options, capture_client);

    // Clone filter for the spawned task (needs 'static)
    let watched = watched.cloned();

    Pipeline::new(pipeline_ctx)
        .source(Stage::DatabasePortal, move |_ctx, tx| {
            send_matching_nodes(database_portal::nodes(), cfg.cluster.as_ref(), watched, tx)
        })
        .stage(Stage::Scan, |ctx, rx, tx| {
            scan_nodes(Arc::clone(&ctx), rx, tx)
        })
        .stage(Stage::Clustering, |ctx, rx, tx| {
            cluster_builder(Arc::clone(&ctx), rx, tx)
        })
        .stage(Stage::Analyze, |ctx, rx, tx| {
            analyze_clusters(Arc::clone(&ctx), rx, tx)
        })
        .stage(Stage::Capture, |ctx, rx, tx| {
            capture(Arc::clone(&ctx), rx, tx)
        })
        .sink(Stage::Write, |ctx, rx| write_results(Arc::clone(&ctx), rx))
        .run()
        .await
}

/// Sends the nodes that pass the filters into the pipeline. A node list that
/// could not be obtained is an error; a list the filters reduce to nothing is
/// an empty, successful source.
async fn send_matching_nodes(
    nodes: impl Future<Output = anyhow::Result<Vec<Node>>>,
    cluster_pattern: Option<&Regex>,
    watched: Option<BTreeSet<String>>,
    tx: UnboundedSender<Node>,
) -> anyhow::Result<()> {
    let nodes = nodes.await?;

    for node in nodes
        .into_iter()
        .filter(|n| {
            let passes_cli_filter = match cluster_pattern {
                Some(re) => {
                    let matches = re.is_match(&n.cluster_name());
                    tracing::trace!(
                        cluster_name = %n.cluster_name(),
                        pattern = re.as_str(),
                        matches,
                        "cli filter"
                    );
                    matches
                }
                None => true,
            };
            if !passes_cli_filter {
                return false;
            }

            // Watch mode cluster filter (exact match)
            match &watched {
                Some(filter) => {
                    let matches = filter.contains(&n.cluster_name());
                    tracing::debug!(cluster_name = %n.cluster_name(), matches, "watch filter");
                    matches
                }
                None => true,
            }
        })
        .inspect(|n| {
            tracing::trace!(
                node_id = n.id,
                node_name = %n.name,
                cluster_id = n.cluster_id,
                "fetched node"
            );
        })
    {
        if tx.send(node).is_err() {
            tracing::warn!("receiver dropped, stopping node enumeration");
            break;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;

    fn node(name: &str) -> Node {
        Node {
            name: name.to_owned(),
            ..Node::fixture()
        }
    }

    fn drain(mut rx: tokio::sync::mpsc::UnboundedReceiver<Node>) -> Vec<String> {
        let mut names = Vec::new();
        while let Ok(node) = rx.try_recv() {
            names.push(node.name);
        }
        names
    }

    #[tokio::test]
    async fn node_list_failure_is_an_error() {
        let (tx, rx) = unbounded_channel();

        let error = send_matching_nodes(
            async { Err(anyhow::anyhow!("connection refused").context("fetch node list")) },
            None,
            None,
            tx,
        )
        .await
        .expect_err("a failed node list must fail the source");

        assert_eq!(
            scan_failed_message(&error),
            "scan failed: fetch node list: connection refused"
        );
        assert!(drain(rx).is_empty());
    }

    #[tokio::test]
    async fn filter_matching_nothing_is_an_empty_success() {
        let (tx, rx) = unbounded_channel();
        let pattern = Regex::new("prod-pg-app999").unwrap();

        send_matching_nodes(
            async { Ok(vec![node("prod-pg-app007-db001.sto1.example.com")]) },
            Some(&pattern),
            None,
            tx,
        )
        .await
        .expect("an empty match is a successful source");

        assert!(drain(rx).is_empty());
    }

    #[tokio::test]
    async fn watched_set_restricts_nodes_by_exact_cluster_name() {
        let (tx, rx) = unbounded_channel();
        let watched = BTreeSet::from(["prod-pg-app007".to_owned()]);

        send_matching_nodes(
            async {
                Ok(vec![
                    node("prod-pg-app007-db001.sto1.example.com"),
                    node("prod-pg-app0071-db001.sto1.example.com"),
                ])
            },
            None,
            Some(watched),
            tx,
        )
        .await
        .unwrap();

        assert_eq!(drain(rx), ["prod-pg-app007-db001.sto1.example.com"]);
    }

    #[test]
    fn unhealthy_message_counts_every_non_healthy_tier() {
        let outcomes: Vec<ClusterOutcome> = [
            Status::Healthy,
            Status::Degraded,
            Status::Critical,
            Status::Unknown,
        ]
        .into_iter()
        .map(|status| ClusterOutcome {
            name: "prod-pg-app001".to_owned(),
            status,
        })
        .collect();

        assert_eq!(
            unhealthy_message(&outcomes),
            "3 of 4 scanned cluster(s) not healthy"
        );
    }

    #[test]
    fn nothing_scanned_message_names_the_filter() {
        let pattern = Regex::new("prod-pg-app999").unwrap();

        assert_eq!(
            nothing_scanned_message(Some(&pattern)),
            "nothing scanned: no nodes matched --cluster 'prod-pg-app999'"
        );
        assert_eq!(
            nothing_scanned_message(None),
            "nothing scanned: the node list is empty"
        );
    }
}
