//! Decides what watch mode does after each scan.

use std::collections::{BTreeMap, BTreeSet};

use crate::v2::writer::{ClusterOutcome, Status};

#[derive(Debug)]
pub(crate) enum WatchDecision {
    /// Every requested cluster came back and classified Healthy.
    AllClear,
    /// The first scan returned no clusters, so there is nothing to watch.
    NothingScanned,
    /// Rescan `watched` after the interval. `missing` is the part of it that
    /// was requested and absent from the results.
    Rescan {
        watched: BTreeSet<String>,
        missing: BTreeSet<String>,
    },
    /// A rescan failed. The watched set is unchanged and the scan is retried
    /// after the interval.
    Retry {
        watched: BTreeSet<String>,
        error: anyhow::Error,
    },
    /// The first scan failed.
    Abort { error: anyhow::Error },
}

/// `requested` is the set of cluster names the scan was restricted to, `None`
/// on the first iteration, which scans everything the filter allows.
///
/// A name counts as healthy only when every result carrying it is Healthy, so
/// two clusters sharing a name cannot clear each other.
pub(crate) fn decide(
    requested: Option<&BTreeSet<String>>,
    result: anyhow::Result<Vec<ClusterOutcome>>,
) -> WatchDecision {
    let outcomes = match (result, requested) {
        (Ok(outcomes), _) => outcomes,
        (Err(error), None) => return WatchDecision::Abort { error },
        (Err(error), Some(requested)) => {
            return WatchDecision::Retry {
                watched: requested.clone(),
                error,
            };
        }
    };

    let mut healthy_by_name: BTreeMap<&str, bool> = BTreeMap::new();
    for outcome in &outcomes {
        let healthy = match outcome.status {
            Status::Healthy => true,
            Status::Unknown | Status::Degraded | Status::Critical => false,
        };
        *healthy_by_name.entry(&outcome.name).or_insert(true) &= healthy;
    }

    let missing: BTreeSet<String> = requested
        .into_iter()
        .flatten()
        .filter(|name| !healthy_by_name.contains_key(name.as_str()))
        .cloned()
        .collect();

    if outcomes.is_empty() && missing.is_empty() {
        return WatchDecision::NothingScanned;
    }

    let watched: BTreeSet<String> = healthy_by_name
        .iter()
        .filter(|&(_, &healthy)| !healthy)
        .map(|(&name, _)| name.to_owned())
        .chain(missing.iter().cloned())
        .collect();

    if watched.is_empty() {
        WatchDecision::AllClear
    } else {
        WatchDecision::Rescan { watched, missing }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outcome(name: &str, status: Status) -> ClusterOutcome {
        ClusterOutcome {
            name: name.to_owned(),
            status,
        }
    }

    fn names(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|&n| n.to_owned()).collect()
    }

    #[test]
    fn first_scan_all_healthy_is_all_clear() {
        let decision = decide(
            None,
            Ok(vec![
                outcome("prod-pg-app001", Status::Healthy),
                outcome("prod-pg-app002", Status::Healthy),
            ]),
        );

        assert!(matches!(decision, WatchDecision::AllClear), "{decision:?}");
    }

    #[test]
    fn first_scan_watches_every_non_healthy_tier() {
        let decision = decide(
            None,
            Ok(vec![
                outcome("prod-pg-app001", Status::Healthy),
                outcome("prod-pg-app002", Status::Degraded),
                outcome("prod-pg-app003", Status::Critical),
                outcome("prod-pg-app004", Status::Unknown),
            ]),
        );

        let WatchDecision::Rescan { watched, missing } = decision else {
            panic!("expected Rescan, got {decision:?}");
        };
        assert_eq!(
            watched,
            names(&["prod-pg-app002", "prod-pg-app003", "prod-pg-app004"])
        );
        assert!(missing.is_empty());
    }

    #[test]
    fn first_scan_with_empty_results_is_nothing_scanned() {
        let decision = decide(None, Ok(vec![]));

        assert!(
            matches!(decision, WatchDecision::NothingScanned),
            "{decision:?}"
        );
    }

    #[test]
    fn first_scan_failure_aborts() {
        let decision = decide(None, Err(anyhow::anyhow!("node list unavailable")));

        assert!(
            matches!(decision, WatchDecision::Abort { .. }),
            "{decision:?}"
        );
    }

    #[test]
    fn rescan_all_requested_returned_healthy_is_all_clear() {
        let requested = names(&["prod-pg-app002", "prod-pg-app003"]);

        let decision = decide(
            Some(&requested),
            Ok(vec![
                outcome("prod-pg-app002", Status::Healthy),
                outcome("prod-pg-app003", Status::Healthy),
            ]),
        );

        assert!(matches!(decision, WatchDecision::AllClear), "{decision:?}");
    }

    #[test]
    fn rescan_keeps_the_cluster_that_is_still_unhealthy() {
        let requested = names(&["prod-pg-app002", "prod-pg-app003"]);

        let decision = decide(
            Some(&requested),
            Ok(vec![
                outcome("prod-pg-app002", Status::Healthy),
                outcome("prod-pg-app003", Status::Degraded),
            ]),
        );

        let WatchDecision::Rescan { watched, missing } = decision else {
            panic!("expected Rescan, got {decision:?}");
        };
        assert_eq!(watched, names(&["prod-pg-app003"]));
        assert!(missing.is_empty());
    }

    #[test]
    fn rescan_keeps_a_missing_cluster_and_reports_it() {
        let requested = names(&["prod-pg-app002", "prod-pg-app003"]);

        let decision = decide(
            Some(&requested),
            Ok(vec![outcome("prod-pg-app002", Status::Healthy)]),
        );

        let WatchDecision::Rescan { watched, missing } = decision else {
            panic!("expected Rescan, got {decision:?}");
        };
        assert_eq!(watched, names(&["prod-pg-app003"]));
        assert_eq!(missing, names(&["prod-pg-app003"]));
    }

    #[test]
    fn rescan_with_empty_results_keeps_everything_as_missing() {
        let requested = names(&["prod-pg-app002", "prod-pg-app003"]);

        let decision = decide(Some(&requested), Ok(vec![]));

        let WatchDecision::Rescan { watched, missing } = decision else {
            panic!("expected Rescan, got {decision:?}");
        };
        assert_eq!(watched, requested);
        assert_eq!(missing, requested);
    }

    #[test]
    fn rescan_watches_an_unrequested_unhealthy_cluster() {
        let requested = names(&["prod-pg-app002"]);

        let decision = decide(
            Some(&requested),
            Ok(vec![
                outcome("prod-pg-app002", Status::Healthy),
                outcome("prod-pg-app009", Status::Degraded),
            ]),
        );

        let WatchDecision::Rescan { watched, missing } = decision else {
            panic!("expected Rescan, got {decision:?}");
        };
        assert_eq!(watched, names(&["prod-pg-app009"]));
        assert!(missing.is_empty());
    }

    #[test]
    fn rescan_failure_retries_with_the_watched_set_unchanged() {
        let requested = names(&["prod-pg-app002", "prod-pg-app003"]);

        let decision = decide(
            Some(&requested),
            Err(anyhow::anyhow!("node list unavailable")),
        );

        let WatchDecision::Retry { watched, error } = decision else {
            panic!("expected Retry, got {decision:?}");
        };
        assert_eq!(watched, requested);
        assert_eq!(error.to_string(), "node list unavailable");
    }

    #[test]
    fn same_name_stays_watched_while_any_result_for_it_is_unhealthy() {
        let requested = names(&["prod-pg-app002"]);

        let decision = decide(
            Some(&requested),
            Ok(vec![
                outcome("prod-pg-app002", Status::Critical),
                outcome("prod-pg-app002", Status::Healthy),
            ]),
        );

        let WatchDecision::Rescan { watched, missing } = decision else {
            panic!("expected Rescan, got {decision:?}");
        };
        assert_eq!(watched, requested);
        assert!(missing.is_empty());
    }
}
