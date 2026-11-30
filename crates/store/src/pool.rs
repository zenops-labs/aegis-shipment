//! The connection pool.
//!
//! Bounded and impatient, per `DATA_AND_MESSAGING.md` §6: max 10 connections and
//! a 2 s acquire timeout. The timeout matters as much as the size. Without it a
//! saturated pool turns into requests queued past their own deadline, which is a
//! latency spike that looks like a database problem and is not.

use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

pub const DEFAULT_MAX_CONNECTIONS: u32 = 10;
pub const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(2);

/// Connect as the runtime role. Readiness calls this, so it must fail rather
/// than hang when the database is unavailable.
pub async fn connect_runtime(database_url: &str) -> Result<PgPool, sqlx::Error> {
    connect_runtime_with_acquire_timeout(database_url, DEFAULT_ACQUIRE_TIMEOUT).await
}

/// Whether this DSN requires TLS.
///
/// Exists because the local database does not and RDS does, and the difference
/// is invisible from a successful local run. A DSN with no `sslmode` uses libpq's
/// `prefer`: it will use TLS if offered and fall back to plaintext otherwise. That
/// fallback is exactly the failure this guards against -- on RDS the connection
/// succeeds in plaintext and the deployment looks healthy while every credential
/// and row crosses the private network unencrypted, in breach of ADR-0008.
///
/// `postgres` and `postgresql` are both accepted because either is a valid libpq
/// scheme and rejecting one would be a trap for no benefit.
pub fn requires_tls(database_url: &str) -> bool {
    let lowered: String = database_url.to_ascii_lowercase();
    lowered.contains("sslmode=verify-full")
        || lowered.contains("sslmode=verify-ca")
        || lowered.contains("sslmode=require")
}

/// Refuse a plaintext database connection unless the operator says so.
///
/// Returns an error naming what to do, because a start-up crash with an
/// actionable message is the only way this gets fixed: a warning in a log that
/// nobody reads is how a production database ends up on plaintext.
///
/// The escape hatch is explicit and named for the lab, not for production: a
/// local Postgres has no TLS listener, so `AEGIS_ALLOW_PLAINTEXT_DB=1` is
/// required. Setting that variable in a deployed environment is a reviewable
/// change rather than an omission.
pub fn ensure_tls_or_refuse(database_url: &str) -> Result<(), String> {
    let allowed: bool = std::env::var("AEGIS_ALLOW_PLAINTEXT_DB")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    ensure_tls(database_url, allowed)
}

/// The decision itself, as a pure function of the DSN and the override flag.
///
/// Split out of [`ensure_tls_or_refuse`] so it can be tested without mutating
/// the process environment. The workspace forbids `unsafe`, and `set_var` is
/// unsafe in edition 2024 because it races with other threads reading the
/// environment -- so a test that arranged the flag through the environment
/// would either be rejected by the compiler or be a latent flake. A pure
/// function has neither problem, and it is the part with the logic.
pub fn ensure_tls(database_url: &str, allow_plaintext: bool) -> Result<(), String> {
    if requires_tls(database_url) {
        return Ok(());
    }

    let allowed: bool = allow_plaintext;

    if allowed {
        tracing::warn!(
            "database connection is PLAINTEXT; allowed only because \
             AEGIS_ALLOW_PLAINTEXT_DB is set. This must never be set in a \
             deployed environment."
        );
        return Ok(());
    }

    Err(
        "DATABASE_URL has no sslmode, so the connection would be plaintext. \
         Set `sslmode=verify-full` (RDS) or `sslmode=require`. For a local \
         database with no TLS listener, set AEGIS_ALLOW_PLAINTEXT_DB=1 explicitly."
            .to_owned(),
    )
}

pub async fn connect_runtime_with_acquire_timeout(
    database_url: &str,
    acquire_timeout: Duration,
) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(DEFAULT_MAX_CONNECTIONS)
        .acquire_timeout(acquire_timeout)
        // One statement at a time per connection keeps a slow query from holding
        // several pool slots and is the default; stated so it is not changed
        // without thought.
        .connect(database_url)
        .await
}

#[cfg(test)]
mod tests {
    //! Tests for the plaintext-database guard.
    //!
    //! These matter because the failure they prevent is invisible locally: a
    //! plaintext DSN works against a local Postgres AND silently works against
    //! RDS, with no TLS. No integration test catches that -- only an assertion
    //! about the connection string does.
    //!
    //! None of these touch the process environment. `ensure_tls` takes the
    //! override as a parameter precisely so the tests can exercise both branches
    //! without `set_var`, which the workspace forbids as unsafe.

    use super::{ensure_tls, requires_tls};

    /// Every form that means "encrypted" must be accepted. A guard that rejects
    /// a correct production DSN breaks the deployment it exists to protect.
    #[test]
    fn every_tls_mode_is_accepted() {
        for mode in ["require", "verify-ca", "verify-full"] {
            let dsn = format!("postgres://u:p@host:5432/db?sslmode={mode}");
            assert!(requires_tls(&dsn), "{mode} must count as TLS");
            assert!(ensure_tls(&dsn, false).is_ok(), "{mode} must be accepted");
        }
    }

    /// Case matters to nobody writing a DSN, so it must not matter here.
    #[test]
    fn sslmode_is_matched_case_insensitively() {
        assert!(requires_tls("postgres://u:p@host/db?sslmode=VERIFY-FULL"));
        assert!(requires_tls("postgresql://u:p@host/db?SSLMODE=Require"));
    }

    /// The defect this exists for: no sslmode means libpq falls back to
    /// plaintext, so it is refused.
    #[test]
    fn a_dsn_without_sslmode_is_refused() {
        let err: String = ensure_tls("postgres://u:p@host:5432/db", false)
            .err()
            .unwrap_or_else(|| String::from("a plaintext DSN must be refused"));
        assert!(
            err.contains("sslmode"),
            "the message must name the fix: {err}"
        );
        assert!(
            err.contains("AEGIS_ALLOW_PLAINTEXT_DB"),
            "the message must name the lab escape hatch: {err}"
        );
    }

    /// `disable` is an explicit request for plaintext. It must not slip through
    /// just because the string contains "ssl".
    #[test]
    fn explicit_disable_is_refused() {
        assert!(!requires_tls("postgres://u:p@host/db?sslmode=disable"));
        assert!(ensure_tls("postgres://u:p@host/db?sslmode=disable", false).is_err());
    }

    /// `prefer` is the dangerous one: TLS when offered, plaintext otherwise. On
    /// RDS it connects unencrypted and looks healthy.
    #[test]
    fn prefer_is_refused_because_it_falls_back_to_plaintext() {
        assert!(!requires_tls("postgres://u:p@host/db?sslmode=prefer"));
        assert!(ensure_tls("postgres://u:p@host/db?sslmode=prefer", false).is_err());
    }

    /// The lab escape hatch works, and the flag is the only way past.
    #[test]
    fn the_lab_escape_hatch_is_honoured() {
        assert!(
            ensure_tls("postgres://u:p@host:5432/db", true).is_ok(),
            "the documented escape hatch must work"
        );
    }

    /// The escape hatch must not weaken a correctly-encrypted DSN's checks.
    #[test]
    fn the_escape_hatch_does_not_affect_tls_dsns() {
        assert!(ensure_tls("postgres://u:p@host/db?sslmode=verify-full", true).is_ok());
    }
}
