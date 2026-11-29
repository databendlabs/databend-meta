// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Rate limiting of the warnings an authentication check writes about a peer.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::IpAddr;
use std::time::Duration;
use std::time::Instant;

/// How long a peer stays out of the log after being reported once.
pub(crate) const REPORT_INTERVAL: Duration = Duration::from_secs(10);

/// Remembers when each peer was last reported, so that a peer failing a check
/// on every request, such as a raft peer on every heartbeat, does not bury the
/// log under one line per request.
///
/// Entries that have aged out are dropped as they are passed over, which bounds
/// this by the peers seen in the last [`REPORT_INTERVAL`] rather than by the
/// peers ever seen. That distinction matters here: the check runs after the
/// connection is accepted, so who appears in this map is not up to us.
#[derive(Default)]
pub(crate) struct ReportLimiter {
    /// Keyed by address rather than by connection, so that a peer reconnecting
    /// cannot report itself again, and by IP rather than by socket, so that it
    /// cannot do so from a new port either.
    ///
    /// The `None` key is the one bucket for peers of unknown address.
    reported_at: HashMap<Option<IpAddr>, Instant>,
}

impl ReportLimiter {
    /// Whether `peer` should be reported at `now`, recording it if so.
    ///
    /// A peer that keeps failing is reported once per [`REPORT_INTERVAL`]: being
    /// suppressed does not refresh its entry, so its silence has an end.
    pub(crate) fn should_report(&mut self, peer: Option<IpAddr>, now: Instant) -> bool {
        self.reported_at
            .retain(|_, at| now.duration_since(*at) < REPORT_INTERVAL);

        match self.reported_at.entry(peer) {
            Entry::Occupied(_) => false,
            Entry::Vacant(slot) => {
                slot.insert(now);
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;
    use std::time::Duration;
    use std::time::Instant;

    use crate::report_limiter::REPORT_INTERVAL;
    use crate::report_limiter::ReportLimiter;

    /// A peer that keeps failing is reported once per interval, and one that
    /// has gone quiet for an interval is forgotten instead of remembered.
    #[test]
    fn test_report_limiter_reports_each_peer_once_per_interval() {
        let mut limiter = ReportLimiter::default();
        let start = Instant::now();
        let peer = Some(IpAddr::from([127, 0, 0, 1]));

        assert!(limiter.should_report(peer, start));
        assert!(!limiter.should_report(peer, start));

        // Each peer is silenced on its own account, not on another's.
        assert!(limiter.should_report(Some(IpAddr::from([127, 0, 0, 2])), start));
        assert!(limiter.should_report(None, start));

        // Being suppressed the whole way through does not extend the silence.
        assert!(!limiter.should_report(peer, start + REPORT_INTERVAL - Duration::from_millis(1)));
        assert!(limiter.should_report(peer, start + REPORT_INTERVAL));

        // The peers that aged out were dropped rather than accumulated.
        assert_eq!(limiter.reported_at.len(), 1);
    }
}
