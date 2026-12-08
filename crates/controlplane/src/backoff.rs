//! Crash-loop backoff: how long the controller waits before replacing the
//! crashed (`Failed`) pods of a deployment again.
//!
//! Without it, a container that can never start (wrong image, crash on
//! startup) is replaced every controller tick forever. With it:
//!
//! - the **first** crash is replaced immediately (so "kill a container" in
//!   the demo recovers right away),
//! - each further replacement waits twice as long as the one before:
//!   5 s, 10 s, 20 s, 40 s, then 60 s at most,
//! - after [`RESET_AFTER_MS`] without a crash, the deployment starts again
//!   from "replace immediately".
//!
//! This is the same idea as Kubernetes' `CrashLoopBackOff`.
//!
//! The state lives in the control plane's memory only. If the control plane
//! restarts, every deployment starts again from "replace immediately",
//! which is harmless.

use common::Timestamp;
use std::collections::{HashMap, HashSet};

/// Wait after the second replacement; doubles each time after that.
pub const BASE_DELAY_MS: u64 = 5_000;
/// The wait never grows beyond this.
pub const MAX_DELAY_MS: u64 = 60_000;
/// A deployment with no replacement for this long starts over.
pub const RESET_AFTER_MS: u64 = 120_000;

/// One deployment's crash history.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry {
    /// Replacements made in the current streak.
    restarts: u32,
    /// When the last replacement was made.
    last_restart: Timestamp,
    /// Crashed pods may not be replaced before this time.
    next_allowed: Timestamp,
}

/// Crash history of every deployment, keyed by deployment name.
#[derive(Clone, Debug, Default)]
pub struct CrashBackoff {
    entries: HashMap<String, Entry>,
}

impl CrashBackoff {
    /// How many milliseconds until `deployment`'s crashed pods may be
    /// replaced: `0` means "now".
    pub fn wait_ms(&self, deployment: &str, now: Timestamp) -> u64 {
        match self.entries.get(deployment) {
            Some(entry) if !is_stale(entry, now) => entry.next_allowed.saturating_sub(now),
            _ => 0,
        }
    }

    /// Records that `deployment`'s crashed pods were replaced at `now`, and
    /// sets how long to wait before the next replacement.
    pub fn record_restart(&mut self, deployment: &str, now: Timestamp) {
        let restarts = match self.entries.get(deployment) {
            Some(entry) if !is_stale(entry, now) => entry.restarts + 1,
            _ => 1, // First crash, or the last one was long ago.
        };
        self.entries.insert(
            deployment.to_string(),
            Entry {
                restarts,
                last_restart: now,
                next_allowed: now + delay_after(restarts),
            },
        );
    }

    /// Replacements made in `deployment`'s current crash streak.
    pub fn restarts(&self, deployment: &str, now: Timestamp) -> u32 {
        match self.entries.get(deployment) {
            Some(entry) if !is_stale(entry, now) => entry.restarts,
            _ => 0,
        }
    }

    /// Forgets deployments that no longer exist and streaks that are over,
    /// so the map doesn't grow forever.
    pub fn forget_old(&mut self, existing: &HashSet<&str>, now: Timestamp) {
        self.entries
            .retain(|name, entry| existing.contains(name.as_str()) && !is_stale(entry, now));
    }
}

/// How long to wait after the `restarts`-th replacement in a streak:
/// 0 after the first, then 5 s, 10 s, 20 s, 40 s, 60 s, 60 s, ...
pub fn delay_after(restarts: u32) -> u64 {
    if restarts <= 1 {
        return 0;
    }
    // 2^(restarts - 2), capped so the shift can't overflow.
    let factor = 1u64 << (restarts - 2).min(16);
    (BASE_DELAY_MS * factor).min(MAX_DELAY_MS)
}

/// True if the streak is over: no replacement for `RESET_AFTER_MS`.
fn is_stale(entry: &Entry, now: Timestamp) -> bool {
    now.saturating_sub(entry.last_restart) >= RESET_AFTER_MS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_double_up_to_the_maximum() {
        let delays: Vec<u64> = (1..=8).map(delay_after).collect();
        assert_eq!(
            delays,
            vec![0, 5_000, 10_000, 20_000, 40_000, 60_000, 60_000, 60_000]
        );
        assert_eq!(delay_after(1_000), MAX_DELAY_MS); // no overflow
    }

    #[test]
    fn unknown_deployment_may_restart_now() {
        let backoff = CrashBackoff::default();
        assert_eq!(backoff.wait_ms("web", 1_000), 0);
        assert_eq!(backoff.restarts("web", 1_000), 0);
    }

    #[test]
    fn first_crash_is_free_then_waits_grow() {
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        assert_eq!(backoff.wait_ms("web", 0), 0); // 1st: no wait

        backoff.record_restart("web", 1_000);
        assert_eq!(backoff.wait_ms("web", 1_000), 5_000); // 2nd: 5 s
        assert_eq!(backoff.wait_ms("web", 4_000), 2_000);
        assert_eq!(backoff.wait_ms("web", 6_000), 0);

        backoff.record_restart("web", 6_000);
        assert_eq!(backoff.wait_ms("web", 6_000), 10_000); // 3rd: 10 s
        assert_eq!(backoff.restarts("web", 6_000), 3);
    }

    #[test]
    fn a_quiet_period_resets_the_streak() {
        let mut backoff = CrashBackoff::default();
        for t in [0, 1_000, 2_000, 3_000] {
            backoff.record_restart("web", t);
        }
        assert_eq!(backoff.restarts("web", 3_000), 4);

        let later = 3_000 + RESET_AFTER_MS;
        assert_eq!(backoff.restarts("web", later), 0);
        assert_eq!(backoff.wait_ms("web", later), 0);
        backoff.record_restart("web", later);
        assert_eq!(backoff.restarts("web", later), 1);
        assert_eq!(backoff.wait_ms("web", later), 0);
    }

    #[test]
    fn deployments_are_independent() {
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        backoff.record_restart("web", 0);
        assert_eq!(backoff.wait_ms("web", 0), 5_000);
        assert_eq!(backoff.wait_ms("api", 0), 0);
    }

    #[test]
    fn forget_old_drops_deleted_deployments_and_finished_streaks() {
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        backoff.record_restart("gone", 0);
        backoff.record_restart("old", 0);
        backoff.record_restart("web", RESET_AFTER_MS - 1);

        let existing: HashSet<&str> = ["web", "old"].into();
        backoff.forget_old(&existing, RESET_AFTER_MS);
        assert_eq!(backoff.entries.len(), 1);
        assert!(backoff.entries.contains_key("web"));
    }
}
