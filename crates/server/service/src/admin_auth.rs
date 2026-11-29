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

//! The bearer token authenticating requests to the admin HTTP API.
//!
//! The admin HTTP server is part of the `databend-meta` binary, which is built
//! from the `databend` repository. This module holds the policy that server
//! applies, so that an admin token is checked, counted and logged the way the
//! raft secret and the gRPC password are.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

use databend_meta_raft_config::Secret;
use log::warn;

use crate::configs::AdminAuthConfig;
use crate::credential::secret_matches;
use crate::metrics::admin_metrics;
use crate::report_limiter::REPORT_INTERVAL;
use crate::report_limiter::ReportLimiter;

/// At most this many characters of a requested path reach the log.
///
/// The path is chosen by the caller, who is not to be trusted with the size of
/// a log line.
const LOGGED_PATH_LEN: usize = 128;

/// What [`AdminTokenChecker::check`] made of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminAuthDecision<'a> {
    /// The request presented the token configured under this name.
    Authenticated(&'a str),

    /// The request presented no accepted token, and is served because
    /// `strict` is off. Carries the reason: `missing` or `unaccepted`.
    Passed(&'static str),

    /// The request presented no accepted token, and is refused because
    /// `strict` is on. Carries the reason: `missing` or `unaccepted`.
    Refused(&'static str),
}

impl AdminAuthDecision<'_> {
    /// Whether the request may go on to its handler.
    pub fn is_allowed(&self) -> bool {
        !matches!(self, AdminAuthDecision::Refused(_))
    }
}

/// Checks the bearer token of every admin API request.
///
/// A request authenticates with `Authorization: Bearer <token>`. A request
/// without that header is `missing` a token; one whose header is not a bearer
/// credential, or holds a token that is not configured, has an `unaccepted`
/// one. A checker with no token configured accepts no token: in strict mode it
/// refuses everything. [`AdminConfig::validate`] refuses an empty list at
/// startup, but a caller that skips the check must not end up with a strict
/// server that authenticates nothing.
///
/// [`AdminConfig::validate`]: crate::configs::AdminConfig::validate
#[derive(Clone)]
pub struct AdminTokenChecker {
    /// Each accepted token under its configured name.
    tokens: Vec<(String, Secret)>,

    strict: bool,

    /// Shared, because an HTTP server may hand each connection its own clone
    /// of the checker: a limiter kept as a plain field would start empty every
    /// time and rate limit nothing.
    limiter: Arc<Mutex<ReportLimiter>>,
}

impl AdminTokenChecker {
    pub fn new(config: &AdminAuthConfig) -> Self {
        let tokens = config.tokens.iter();
        let tokens = tokens.map(|t| (t.name.clone(), t.token.clone()));

        Self {
            tokens: tokens.collect(),
            strict: config.strict,
            limiter: Default::default(),
        }
    }

    /// Decides one request, and counts and reports the decision.
    ///
    /// `authorization` is the raw value of the `Authorization` header, `None`
    /// when the request has none. `remote` and `path` are only reported, never
    /// decided on; `path` should come without the query string, which the
    /// caller is free to fill with anything.
    pub fn check(
        &self,
        authorization: Option<&[u8]>,
        remote: Option<SocketAddr>,
        path: &str,
    ) -> AdminAuthDecision<'_> {
        let reason = match authorization {
            None => "missing",
            Some(value) => match bearer_token(value).and_then(|token| self.accepted(token)) {
                Some(name) => {
                    admin_metrics::incr_authenticated(name);
                    return AdminAuthDecision::Authenticated(name);
                }
                None => "unaccepted",
            },
        };

        // Never log the presented value: a caller that sent the wrong token may
        // have sent a valid credential of something else.
        let peer = remote
            .map(|addr| addr.to_string())
            .unwrap_or_else(|| "unknown address".to_string());
        let path = truncated(path, LOGGED_PATH_LEN);

        if self.strict {
            admin_metrics::incr_unauthenticated_refused(reason);

            if self.should_report(remote) {
                warn!(
                    "admin token is {}: from:{} path:{}: refused because `admin_auth.strict` is on; \
                     further reports about this peer are suppressed for {:?}",
                    reason, peer, path, REPORT_INTERVAL
                );
            }

            return AdminAuthDecision::Refused(reason);
        }

        admin_metrics::incr_unauthenticated_passed(reason);

        if self.should_report(remote) {
            warn!(
                "admin token is {}: from:{} path:{}: accepted because `admin_auth.strict` is off; \
                 further reports about this peer are suppressed for {:?}",
                reason, peer, path, REPORT_INTERVAL
            );
        }

        AdminAuthDecision::Passed(reason)
    }

    /// The name of the configured token that `presented` is, if any.
    ///
    /// Every token is compared, each in constant time, and the loop does not
    /// stop at a match, so how long this takes does not depend on how much of
    /// a token a caller guessed right.
    fn accepted(&self, presented: &[u8]) -> Option<&str> {
        let mut accepted = None;
        for (name, token) in &self.tokens {
            if secret_matches(presented, token) {
                accepted = Some(name.as_str());
            }
        }
        accepted
    }

    /// Whether this refusal or pass is the one to log, or a repeat to suppress.
    ///
    /// The guard is dropped before the caller writes its line, so the lock is
    /// not held for as long as writing a line takes.
    fn should_report(&self, remote: Option<SocketAddr>) -> bool {
        self.limiter
            .lock()
            .unwrap()
            .should_report(remote.map(|addr| addr.ip()), Instant::now())
    }
}

/// The token of an `Authorization: Bearer <token>` header value, if it is one.
///
/// The scheme is matched case-insensitively, as HTTP authentication schemes
/// are. Any other scheme, `Basic` included, is not a bearer token.
fn bearer_token(value: &[u8]) -> Option<&[u8]> {
    let space = value.iter().position(|b| *b == b' ')?;
    let (scheme, token) = value.split_at(space);

    if !scheme.eq_ignore_ascii_case(b"Bearer") {
        return None;
    }

    let token = token.trim_ascii_start();
    if token.is_empty() {
        return None;
    }

    Some(token)
}

/// The first `max` characters of `s`.
fn truncated(s: &str, max: usize) -> &str {
    match s.char_indices().nth(max) {
        Some((end, _)) => &s[..end],
        None => s,
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use databend_meta_raft_config::Secret;

    use crate::admin_auth::AdminAuthDecision;
    use crate::admin_auth::AdminTokenChecker;
    use crate::admin_auth::bearer_token;
    use crate::admin_auth::truncated;
    use crate::configs::AdminAuthConfig;
    use crate::configs::AdminToken;

    const OPS_TOKEN: &str = "0123456789abcdef0123456789abcdef";
    const MONITORING_TOKEN: &str = "fedcba9876543210fedcba9876543210";

    fn checker(tokens: &[(&str, &str)], strict: bool) -> AdminTokenChecker {
        let tokens = tokens.iter().map(|(name, token)| AdminToken {
            name: name.to_string(),
            token: Secret::new(*token),
        });

        AdminTokenChecker::new(&AdminAuthConfig {
            tokens: tokens.collect(),
            strict,
        })
    }

    fn bearer(token: &str) -> Vec<u8> {
        format!("Bearer {}", token).into_bytes()
    }

    fn peer() -> Option<SocketAddr> {
        Some(SocketAddr::from(([127, 0, 0, 1], 41244)))
    }

    /// The value of `<metric>_total{<label>="<value>"}` in a fresh scrape, or 0
    /// when the series is absent because that counter has never fired.
    ///
    /// The registry is process wide and the tests of this binary run in
    /// parallel, so a total is a number any other test may have moved. What a
    /// test can assert on its own is that its own call moved it.
    fn scraped_counter(metric: &str, label: &str, value: &str) -> u64 {
        let scraped = crate::metrics::meta_metrics_to_prometheus_string();
        let prefix = format!("{}_total{{{}=\"{}\"}} ", metric, label, value);

        scraped
            .lines()
            .find_map(|line| line.strip_prefix(prefix.as_str()))
            .map_or(0, |value| value.parse().unwrap())
    }

    /// Every configured token authenticates, under its own name, whether
    /// strict or not: that is what carries a rotation, the new token being
    /// accepted before anyone sends it.
    #[test]
    fn test_every_configured_token_authenticates_under_its_name() {
        for strict in [true, false] {
            let checker = checker(
                &[
                    ("rotation-old", OPS_TOKEN),
                    ("rotation-new", MONITORING_TOKEN),
                ],
                strict,
            );

            for (name, token) in [
                ("rotation-old", OPS_TOKEN),
                ("rotation-new", MONITORING_TOKEN),
            ] {
                let header = bearer(token);
                let decision = checker.check(Some(&header), peer(), "/v1/metrics");

                assert_eq!(decision, AdminAuthDecision::Authenticated(name));
                assert!(decision.is_allowed());
            }
        }
    }

    #[test]
    fn test_strict_refuses_a_missing_or_unaccepted_token() {
        let checker = checker(&[("ops", OPS_TOKEN)], true);
        let wrong = bearer(MONITORING_TOKEN);
        let basic = format!("Basic {}", OPS_TOKEN).into_bytes();

        let cases: [(Option<&[u8]>, &str); 5] = [
            (None, "missing"),
            (Some(&wrong), "unaccepted"),
            (Some(&basic), "unaccepted"),
            (Some(b"Bearer"), "unaccepted"),
            (Some(OPS_TOKEN.as_bytes()), "unaccepted"),
        ];

        for (authorization, reason) in cases {
            let decision = checker.check(authorization, peer(), "/v1/ctrl/trigger_snapshot");

            assert_eq!(decision, AdminAuthDecision::Refused(reason));
            assert!(!decision.is_allowed());
        }
    }

    #[test]
    fn test_permissive_passes_a_missing_or_unaccepted_token() {
        let checker = checker(&[("ops", OPS_TOKEN)], false);
        let wrong = bearer(MONITORING_TOKEN);

        for (authorization, reason) in [(None, "missing"), (Some(wrong.as_slice()), "unaccepted")] {
            let decision = checker.check(authorization, peer(), "/v1/cluster/status");

            assert_eq!(decision, AdminAuthDecision::Passed(reason));
            assert!(decision.is_allowed());
        }
    }

    /// The same empty list under `strict` refuses everything. The check has to
    /// fail closed on its own: whether `AdminConfig::validate` ran is up to the
    /// caller, and a strict server that authenticates nothing is the one state
    /// this check exists to prevent.
    #[test]
    fn test_a_strict_checker_with_no_token_refuses_everything() {
        let checker = checker(&[], true);
        let any = bearer(OPS_TOKEN);

        for (authorization, reason) in [(None, "missing"), (Some(any.as_slice()), "unaccepted")] {
            let decision = checker.check(authorization, None, "/v1/metrics");
            assert_eq!(decision, AdminAuthDecision::Refused(reason));
        }
    }

    /// Counting authenticated requests by name is what tells an operator that
    /// a rotated-out token is no longer used.
    #[test]
    fn test_an_authenticated_request_is_counted_by_name() {
        const AUTHENTICATED: &str = "metasrv_admin_authenticated";
        let name = "test_an_authenticated_request_is_counted_by_name";
        let checker = checker(&[(name, OPS_TOKEN)], true);
        let before = scraped_counter(AUTHENTICATED, "name", name);

        checker.check(Some(&bearer(OPS_TOKEN)), peer(), "/v1/metrics");

        assert!(scraped_counter(AUTHENTICATED, "name", name) > before);
    }

    /// Counting what permissive mode lets through is what tells an operator
    /// when `strict` can be turned on, and counting refusals is what shows a
    /// caller left behind after it was.
    #[test]
    fn test_unauthenticated_requests_are_counted_by_reason() {
        const PASSED: &str = "metasrv_admin_unauthenticated_passed";
        const REFUSED: &str = "metasrv_admin_unauthenticated_refused";
        let wrong = bearer(MONITORING_TOKEN);

        for (strict, metric) in [(false, PASSED), (true, REFUSED)] {
            let checker = checker(&[("ops", OPS_TOKEN)], strict);

            for (authorization, reason) in
                [(None, "missing"), (Some(wrong.as_slice()), "unaccepted")]
            {
                let before = scraped_counter(metric, "reason", reason);

                checker.check(authorization, peer(), "/v1/metrics");

                assert!(
                    scraped_counter(metric, "reason", reason) > before,
                    "{} {} was not counted",
                    metric,
                    reason
                );
            }
        }
    }

    #[test]
    fn test_bearer_token_takes_the_token_of_a_bearer_credential() {
        let token = OPS_TOKEN.as_bytes();

        assert_eq!(bearer_token(&bearer(OPS_TOKEN)), Some(token));

        // The scheme is case-insensitive, and more than one space may follow it.
        let lowercase = format!("bearer {}", OPS_TOKEN).into_bytes();
        assert_eq!(bearer_token(&lowercase), Some(token));
        let spaced = format!("Bearer   {}", OPS_TOKEN).into_bytes();
        assert_eq!(bearer_token(&spaced), Some(token));

        let basic = format!("Basic {}", OPS_TOKEN).into_bytes();
        let glued = format!("Bearer{}", OPS_TOKEN).into_bytes();
        for not_bearer in [&basic[..], &glued, b"Bearer", b"Bearer ", b""] {
            assert_eq!(bearer_token(not_bearer), None, "{:?}", not_bearer);
        }
    }

    #[test]
    fn test_truncated_keeps_at_most_max_characters() {
        assert_eq!(truncated("/v1/metrics", 128), "/v1/metrics");
        assert_eq!(truncated("/v1/metrics", 3), "/v1");
        assert_eq!(truncated("/ééé", 2), "/é");
        assert_eq!(truncated("", 3), "");
    }
}
