//! Process exit statuses, defined in one place.

use std::process::ExitCode;

use crate::v2::writer::{ClusterOutcome, Status};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exit {
    /// The scan completed and every scanned cluster is healthy. Also the
    /// success status of `self-update` and `--print-config`.
    Success,
    /// The scan completed and at least one cluster is Degraded, Critical or
    /// Unknown.
    Unhealthy,
    /// The scan completed without scanning any cluster, so there is no
    /// evidence that anything is healthy.
    NothingScanned,
    /// The configuration could not be loaded or is invalid.
    Config,
    /// The node list could not be obtained, or the pipeline failed.
    ScanFailed,
    SelfUpdateFailed,
}

impl Exit {
    pub(crate) const fn code(self) -> u8 {
        match self {
            Self::Success => 0,
            Self::Unhealthy | Self::NothingScanned | Self::SelfUpdateFailed => 1,
            Self::Config => 2,
            Self::ScanFailed => 3,
        }
    }

    pub(crate) fn from_outcomes(outcomes: &[ClusterOutcome]) -> Self {
        if outcomes.is_empty() {
            return Self::NothingScanned;
        }

        let all_healthy = outcomes.iter().all(|o| match o.status {
            Status::Healthy => true,
            Status::Unknown | Status::Degraded | Status::Critical => false,
        });

        if all_healthy {
            Self::Success
        } else {
            Self::Unhealthy
        }
    }
}

impl From<Exit> for ExitCode {
    fn from(exit: Exit) -> Self {
        ExitCode::from(exit.code())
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

    #[test]
    fn codes_follow_the_documented_scheme() {
        assert_eq!(Exit::Success.code(), 0);
        assert_eq!(Exit::Unhealthy.code(), 1);
        assert_eq!(Exit::NothingScanned.code(), 1);
        assert_eq!(Exit::SelfUpdateFailed.code(), 1);
        assert_eq!(Exit::Config.code(), 2);
        assert_eq!(Exit::ScanFailed.code(), 3);
    }

    #[test]
    fn all_healthy_scan_is_healthy() {
        let outcomes = [
            outcome("prod-pg-app001", Status::Healthy),
            outcome("prod-pg-app002", Status::Healthy),
        ];

        assert_eq!(Exit::from_outcomes(&outcomes), Exit::Success);
    }

    #[test]
    fn any_non_healthy_tier_is_unhealthy() {
        for status in [Status::Degraded, Status::Critical, Status::Unknown] {
            let outcomes = [
                outcome("prod-pg-app001", Status::Healthy),
                outcome("prod-pg-app002", status),
            ];

            assert_eq!(
                Exit::from_outcomes(&outcomes),
                Exit::Unhealthy,
                "{status:?}"
            );
        }
    }

    #[test]
    fn empty_scan_is_nothing_scanned() {
        assert_eq!(Exit::from_outcomes(&[]), Exit::NothingScanned);
    }
}
