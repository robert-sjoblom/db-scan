mod build;
mod csv;
mod terminal;
pub mod units;
mod view;

use std::sync::Arc;

use tokio::sync::mpsc::UnboundedReceiver;

use crate::{pipeline::PipelineContext, v2::analyze::ClusterHealth};

pub(crate) use view::Status;

/// Output options for the writer.
#[derive(Debug, Default)]
pub struct WriterOptions {
    /// Show healthy clusters (default: false).
    pub show_healthy: bool,
    /// Show healthy clusters that have experienced failover (default: false).
    pub show_failover: bool,
    /// Path to write CSV output (optional).
    pub csv_path: Option<String>,
    /// Disable colors in terminal output.
    pub no_color: bool,
}

/// The classification one scanned cluster came back with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterOutcome {
    pub name: String,
    pub status: Status,
}

/// Result of a scan: the formatted output and what every scanned cluster
/// classified as, displayed or otherwise.
#[derive(Debug)]
pub struct ScanResult {
    /// Formatted terminal output string.
    pub output: String,
    /// One entry per cluster the scan returned.
    pub outcomes: Vec<ClusterOutcome>,
}

/// Collects `ClusterHealth` results, streams to CSV, returns scan result.
pub async fn write_results(
    ctx: Arc<PipelineContext>,
    mut analyze_rx: UnboundedReceiver<ClusterHealth>,
) -> ScanResult {
    let mut views: Vec<view::ClusterView> = Vec::new();
    let mut outcomes: Vec<ClusterOutcome> = Vec::new();

    let mut csv = csv::CsvWriter::new(ctx.writer_options.csv_path.as_deref());

    while let Some(health) = analyze_rx.recv().await {
        outcomes.push(outcome(&health));

        if should_display(&health, &ctx.writer_options) {
            let view = build::build_cluster_view(&health);
            csv.write_row(&view);
            views.push(view);
        }
    }

    csv.flush();

    views.sort();

    let output = terminal::render_table(&views, outcomes.len(), &ctx.writer_options);
    ScanResult { output, outcomes }
}

fn outcome(health: &ClusterHealth) -> ClusterOutcome {
    let status = match health {
        ClusterHealth::Healthy { .. } => Status::Healthy,
        ClusterHealth::Degraded { .. } => Status::Degraded,
        ClusterHealth::Critical { .. } => Status::Critical,
        ClusterHealth::Unknown { .. } => Status::Unknown,
    };
    ClusterOutcome {
        name: health.cluster().name().to_owned(),
        status,
    }
}

fn should_display(health: &ClusterHealth, options: &WriterOptions) -> bool {
    match health {
        ClusterHealth::Healthy { failover, .. } => {
            options.show_healthy || (*failover && options.show_failover)
        }
        ClusterHealth::Degraded { .. }
        | ClusterHealth::Critical { .. }
        | ClusterHealth::Unknown { .. } => true,
    }
}

#[cfg(test)]
pub(crate) fn render_for_tests(health: &ClusterHealth) -> String {
    let view = build::build_cluster_view(health);
    let options = WriterOptions {
        no_color: true,
        ..WriterOptions::default()
    };
    terminal::render_table(&[view], 1, &options)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::mpsc::unbounded_channel;

    use super::{
        ClusterOutcome, ScanResult, WriterOptions,
        units::{display_width, to_superscript},
        view::{ClusterView, NodeView, PrimaryView, ReasonView, RenderMode, ReplicasView, Status},
        write_results,
    };
    use crate::{
        pipeline::PipelineContext,
        timings::Event,
        v2::{
            analyze::{ClusterHealth, analyze_cluster},
            tests_common::{healthy, split_brain},
        },
    };

    async fn write(healths: Vec<ClusterHealth>) -> ScanResult {
        let (timings_tx, _) = unbounded_channel::<Event>();
        let ctx = Arc::new(PipelineContext::new(
            timings_tx,
            Arc::new(WriterOptions {
                no_color: true,
                ..WriterOptions::default()
            }),
            None,
        ));
        let (tx, rx) = unbounded_channel();
        for health in healths {
            tx.send(health).unwrap();
        }
        drop(tx);

        write_results(ctx, rx).await
    }

    #[tokio::test]
    async fn outcomes_include_hidden_healthy_clusters() {
        let healthy = analyze_cluster(healthy::non_failover_cluster());
        let critical = analyze_cluster(split_brain::c_a_both());
        let healthy_name = healthy.cluster().name().to_owned();
        let critical_name = critical.cluster().name().to_owned();

        let result = write(vec![healthy, critical]).await;

        assert_eq!(
            result.outcomes,
            [
                ClusterOutcome {
                    name: healthy_name,
                    status: Status::Healthy,
                },
                ClusterOutcome {
                    name: critical_name.clone(),
                    status: Status::Critical,
                },
            ]
        );
        assert!(result.output.contains(&critical_name), "{}", result.output);
        assert!(!result.output.contains("HEALTHY"), "{}", result.output);
    }

    #[tokio::test]
    async fn hidden_healthy_clusters_count_as_scanned() {
        let result = write(vec![analyze_cluster(healthy::non_failover_cluster())]).await;

        assert_eq!(result.outcomes.len(), 1);
        assert_eq!(
            result.output,
            "All 1 scanned cluster(s) healthy; nothing to display.\n"
        );
    }

    #[tokio::test]
    async fn no_results_reads_as_nothing_scanned() {
        let result = write(vec![]).await;

        assert!(result.outcomes.is_empty());
        assert_eq!(result.output, "No clusters scanned.\n");
    }

    #[test]
    fn test_to_superscript() {
        assert_eq!(to_superscript(0), "\u{2070}");
        assert_eq!(to_superscript(7), "\u{2077}");
        assert_eq!(to_superscript(10), "\u{b9}\u{2070}");
        assert_eq!(to_superscript(19), "\u{b9}\u{2079}");
    }

    #[test]
    fn test_format_node_sigils() {
        let n = NodeView {
            display: "db002@sto1".to_owned(),
            timeline: Some(7),
        };
        assert_eq!(n.render(RenderMode::WithSigils), "db002@sto1\u{2077}");

        let n = NodeView {
            display: "db002".to_owned(),
            timeline: Some(10),
        };
        assert_eq!(n.render(RenderMode::WithSigils), "db002\u{b9}\u{2070}");

        let n = NodeView {
            display: "db002".to_owned(),
            timeline: None,
        };
        assert_eq!(n.render(RenderMode::WithSigils), "db002");
    }

    #[test]
    fn test_display_width_with_sigils() {
        let n = NodeView {
            display: "db002".to_owned(),
            timeline: Some(7),
        };
        let s = n.render(RenderMode::WithSigils);
        assert_eq!(s.len(), 8); // byte count
        assert_eq!(display_width(&s), 6); // column count
        assert_eq!(display_width("db002"), 5);
        assert_eq!(display_width("db002\u{2077}*"), 7); // hypothetical, if * were added
    }

    #[test]
    fn test_output_row_ordering() {
        let make = |status: Status, name: &str| ClusterView {
            status,
            name: name.to_owned(),
            primary: PrimaryView::Single(NodeView {
                display: "db001".to_owned(),
                timeline: None,
            }),
            replicas: ReplicasView::None,
            lag_bytes: None,
            disk: "-".to_owned(),
            reason: ReasonView {
                short: "-".to_owned(),
                details_json: "{}".to_owned(),
            },
            failover: false,
        };

        let mut views = [
            make(Status::Critical, "cluster_a"),
            make(Status::Healthy, "cluster_z"),
            make(Status::Degraded, "cluster_b"),
            make(Status::Healthy, "cluster_a"),
            make(Status::Unknown, "cluster_c"),
            make(Status::Critical, "cluster_b"),
        ];

        views.sort();

        assert_eq!(views[0].status, Status::Healthy);
        assert_eq!(views[0].name, "cluster_a");

        assert_eq!(views[1].status, Status::Healthy);
        assert_eq!(views[1].name, "cluster_z");

        assert_eq!(views[2].status, Status::Unknown);
        assert_eq!(views[2].name, "cluster_c");

        assert_eq!(views[3].status, Status::Degraded);
        assert_eq!(views[3].name, "cluster_b");

        assert_eq!(views[4].status, Status::Critical);
        assert_eq!(views[4].name, "cluster_a");

        assert_eq!(views[5].status, Status::Critical);
        assert_eq!(views[5].name, "cluster_b");
    }
}
