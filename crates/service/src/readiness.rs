//! Readiness and liveness.
//!
//! The distinction is the whole point, and getting it backwards is a classic
//! self-inflicted outage:
//!
//! - **Readiness** answers "should traffic be sent here?". It checks the
//!   dependencies needed to serve, so a database outage removes the instance from
//!   the load balancer while the process stays up and recovers by itself.
//! - **Liveness** answers "is this process able to make progress?". It checks
//!   nothing external. If it checked the database, a database outage would fail
//!   liveness, Kubernetes would restart every pod, and the restarts would continue
//!   for the whole outage — turning a degradation into an outage that also loses
//!   in-flight work and cannot recover when the database returns.
//!
//! This module therefore has one function that checks dependencies and one that
//! does not, and the liveness function takes no arguments so that it cannot
//! accidentally be given a database.

use std::time::Duration;

use sqlx::PgPool;
use tracing::warn;

/// One dependency and how long readiness is willing to wait for it.
pub struct DependencyCheck {
    pub name: &'static str,
    pub pool: PgPool,
    pub timeout: Duration,
}

impl DependencyCheck {
    pub fn database(name: &'static str, pool: PgPool, timeout: Duration) -> DependencyCheck {
        DependencyCheck {
            name,
            pool,
            timeout,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckResult {
    pub name: &'static str,
    pub ready: bool,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadinessReport {
    pub ready: bool,
    pub checks: Vec<CheckResult>,
}

impl ReadinessReport {
    /// A one-line summary for a probe body. Deliberately short and free of
    /// connection strings or credentials.
    pub fn summary(&self) -> String {
        let failing: Vec<&str> = self
            .checks
            .iter()
            .filter(|c| !c.ready)
            .map(|c| c.name)
            .collect();
        if self.ready {
            "ready".to_owned()
        } else {
            format!("not ready: {}", failing.join(", "))
        }
    }
}

pub struct Readiness {
    checks: Vec<DependencyCheck>,
}

impl Readiness {
    pub fn new(checks: Vec<DependencyCheck>) -> Readiness {
        Readiness { checks }
    }

    /// Run every check. Each is bounded by its own timeout, so a hung dependency
    /// produces a failed readiness response in bounded time rather than a hung
    /// probe that Kubernetes reads as a failure only after its own timeout.
    pub async fn check(&self) -> ReadinessReport {
        let mut results = Vec::with_capacity(self.checks.len());
        for check in &self.checks {
            let result = match tokio::time::timeout(
                check.timeout,
                sqlx::query("SELECT 1").fetch_one(&check.pool),
            )
            .await
            {
                Ok(Ok(_)) => CheckResult {
                    name: check.name,
                    ready: true,
                    detail: "ok".to_owned(),
                },
                Ok(Err(error)) => {
                    warn!(dependency = check.name, error = %error, "readiness check failed");
                    CheckResult {
                        name: check.name,
                        ready: false,
                        // The class of failure, not the database's message: a
                        // probe body is served over the network.
                        detail: "unavailable".to_owned(),
                    }
                }
                Err(_) => {
                    warn!(dependency = check.name, "readiness check timed out");
                    CheckResult {
                        name: check.name,
                        ready: false,
                        detail: "timeout".to_owned(),
                    }
                }
            };
            results.push(result);
        }

        ReadinessReport {
            ready: results.iter().all(|r| r.ready),
            checks: results,
        }
    }
}

/// Liveness: the process can run code.
///
/// Takes no dependencies by design. See the module comment for why that is not an
/// oversight.
pub fn liveness() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn liveness_never_consults_a_dependency() {
        // The signature is the test: if this ever needs a pool to compile, liveness
        // has started depending on the database.
        assert!(liveness());
    }

    #[test]
    fn a_report_with_no_failing_checks_is_ready() {
        let report = ReadinessReport {
            ready: true,
            checks: vec![CheckResult {
                name: "postgres",
                ready: true,
                detail: "ok".to_owned(),
            }],
        };
        assert_eq!(report.summary(), "ready");
    }

    #[test]
    fn a_report_names_what_is_failing_and_nothing_else() {
        let report = ReadinessReport {
            ready: false,
            checks: vec![CheckResult {
                name: "postgres",
                ready: false,
                detail: "unavailable".to_owned(),
            }],
        };
        assert_eq!(report.summary(), "not ready: postgres");
    }
}
