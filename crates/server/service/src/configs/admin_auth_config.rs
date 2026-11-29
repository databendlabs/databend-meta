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

//! The authentication policy of the admin HTTP API.

use std::collections::HashSet;

use databend_meta_raft_config::MetaStartupError;
use databend_meta_raft_config::Secret;

use super::MetaServiceConfig;

/// The fewest characters an admin token may have.
///
/// Nothing limits how often a caller may guess, so a token has to be long
/// enough for guessing to be hopeless: 32 hex characters are 128 bits.
pub const ADMIN_TOKEN_MIN_LEN: usize = 32;

/// Authentication policy for the admin HTTP API.
///
/// A request authenticates by sending `Authorization: Bearer <token>`, where
/// `<token>` is one of [`tokens`](Self::tokens).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct AdminAuthConfig {
    /// The accepted tokens, each under a name of its own.
    ///
    /// Accepting more than one is what lets a token be rotated without
    /// downtime, and what lets each kind of caller be told apart in metrics.
    pub tokens: Vec<AdminToken>,

    /// Whether to refuse a request that presents no accepted token.
    ///
    /// When off, such a request is served, counted and warned about, which is
    /// how the callers are moved onto tokens without downtime.
    pub strict: bool,
}

/// One accepted admin token.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct AdminToken {
    /// Names the token in metrics and logs, which never show the token itself.
    pub name: String,

    /// The value a caller sends as `Authorization: Bearer <token>`.
    pub token: Secret,
}

impl AdminAuthConfig {
    /// Validates the token list, and that no token doubles as a credential of
    /// another port of this node.
    pub(super) fn validate(&self, service: &MetaServiceConfig) -> Result<(), MetaStartupError> {
        if self.tokens.is_empty() {
            return Err(invalid_config(
                "`admin_auth.tokens` must contain at least one token".to_string(),
            ));
        }

        let mut names = HashSet::with_capacity(self.tokens.len());
        for (i, token) in self.tokens.iter().enumerate() {
            token.validate()?;

            let inserted = names.insert(token.name.as_str());
            if !inserted {
                return Err(invalid_config(format!(
                    "admin token name `{}` is used more than once",
                    token.name
                )));
            }

            if let Some(earlier) = self.tokens[..i].iter().find(|t| t.token == token.token) {
                return Err(invalid_config(format!(
                    "admin tokens `{}` and `{}` hold the same value",
                    earlier.name, token.name
                )));
            }

            token.check_not_reused(service)?;
        }

        Ok(())
    }
}

impl AdminToken {
    fn validate(&self) -> Result<(), MetaStartupError> {
        if self.name.is_empty() {
            return Err(invalid_config(
                "admin token name must not be empty".to_string(),
            ));
        }

        // Sent verbatim as an HTTP header value, which cannot hold a control
        // character and renders a byte above 127 in ways HTTP has deprecated.
        // The space is excluded so that a token cannot gain or lose one at its
        // edges unnoticed. The rule is the one `raft_secret` follows.
        let token = self.token.expose();
        if !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(invalid_config(format!(
                "admin token `{}` must hold visible ASCII only, with no space: \
                 it is sent verbatim as an HTTP header value",
                self.name
            )));
        }

        if token.len() < ADMIN_TOKEN_MIN_LEN {
            return Err(invalid_config(format!(
                "admin token `{}` must have at least {} characters",
                self.name, ADMIN_TOKEN_MIN_LEN
            )));
        }

        Ok(())
    }

    /// Refuses a token that is also a gRPC password or a raft secret.
    ///
    /// Query nodes hold the gRPC password, so an admin token equal to it would
    /// be one that every query node already has, which is exactly the caller
    /// admin authentication exists to keep out. A raft secret is meant to stay
    /// on the meta nodes, while an admin token is handed to operators and
    /// monitoring.
    fn check_not_reused(&self, service: &MetaServiceConfig) -> Result<(), MetaStartupError> {
        let grpc_credentials = service.grpc.auth.iter().flat_map(|auth| &auth.credentials);
        let mut grpc_passwords = grpc_credentials.map(|credential| &credential.password);
        if grpc_passwords.any(|password| *password == self.token) {
            return Err(invalid_config(format!(
                "admin token `{}` is also a gRPC password: query nodes hold the \
                 gRPC password, so it would not keep them out of the admin API",
                self.name
            )));
        }

        let raft = &service.raft_config;
        let mut raft_secrets = raft.raft_secret.iter().chain(&raft.raft_accepted_secrets);
        if raft_secrets.any(|secret| *secret == self.token) {
            return Err(invalid_config(format!(
                "admin token `{}` is also a raft secret: the raft secret must \
                 stay on the meta nodes",
                self.name
            )));
        }

        Ok(())
    }
}

fn invalid_config(message: String) -> MetaStartupError {
    MetaStartupError::InvalidConfig(message)
}

#[cfg(test)]
mod tests {
    use databend_meta_raft_config::Secret;

    use crate::configs::AdminAuthConfig;
    use crate::configs::AdminConfig;
    use crate::configs::AdminToken;
    use crate::configs::GrpcAuthConfig;
    use crate::configs::GrpcCredential;
    use crate::configs::MetaServiceConfig;

    const OPS_TOKEN: &str = "0123456789abcdef0123456789abcdef";
    const MONITORING_TOKEN: &str = "fedcba9876543210fedcba9876543210";

    fn token(name: &str, value: &str) -> AdminToken {
        AdminToken {
            name: name.to_string(),
            token: Secret::new(value),
        }
    }

    fn admin_with(tokens: Vec<AdminToken>, strict: bool) -> AdminConfig {
        AdminConfig {
            auth: Some(AdminAuthConfig { tokens, strict }),
            ..Default::default()
        }
    }

    fn validate(admin: &AdminConfig) -> Result<(), String> {
        let service = MetaServiceConfig::default();
        admin.validate(&service).map_err(|e| e.to_string())
    }

    #[test]
    fn test_no_auth_table_is_valid() -> anyhow::Result<()> {
        AdminConfig::default().validate(&MetaServiceConfig::default())?;
        Ok(())
    }

    #[test]
    fn test_valid_tokens_pass_in_both_modes() -> anyhow::Result<()> {
        for strict in [false, true] {
            let tokens = vec![
                token("ops", OPS_TOKEN),
                token("monitoring", MONITORING_TOKEN),
            ];
            let admin = admin_with(tokens, strict);

            admin.validate(&MetaServiceConfig::default())?;
        }
        Ok(())
    }

    /// An empty list is refused in both modes: strict would refuse every
    /// request, and permissive would accept every request while claiming to
    /// authenticate.
    #[test]
    fn test_an_empty_token_list_is_refused() {
        for strict in [false, true] {
            let error = validate(&admin_with(vec![], strict)).unwrap_err();
            assert!(error.contains("at least one token"), "{}", error);
        }
    }

    #[test]
    fn test_names_must_be_present_and_unique() {
        let error = validate(&admin_with(vec![token("", OPS_TOKEN)], true)).unwrap_err();
        assert!(error.contains("name must not be empty"), "{}", error);

        let tokens = vec![token("ops", OPS_TOKEN), token("ops", MONITORING_TOKEN)];
        let error = validate(&admin_with(tokens, true)).unwrap_err();
        assert!(error.contains("`ops` is used more than once"), "{}", error);
    }

    /// Two names for one value would credit every request to the first of
    /// them, which defeats telling callers apart and rotating one of them.
    #[test]
    fn test_two_names_must_not_share_a_value() {
        let tokens = vec![token("ops", OPS_TOKEN), token("monitoring", OPS_TOKEN)];

        let error = validate(&admin_with(tokens, true)).unwrap_err();

        assert!(
            error.contains("`ops` and `monitoring` hold the same value"),
            "{}",
            error
        );
    }

    #[test]
    fn test_a_token_shorter_than_the_minimum_is_refused() {
        let short = &OPS_TOKEN[..31];

        for value in [short, ""] {
            let error = validate(&admin_with(vec![token("ops", value)], true)).unwrap_err();
            assert!(error.contains("at least 32 characters"), "{}", error);
        }
    }

    #[test]
    fn test_a_token_must_be_visible_ascii() {
        for value in [
            format!("{} ", OPS_TOKEN),
            format!("{}\n", OPS_TOKEN),
            format!("{}é", OPS_TOKEN),
        ] {
            let error = validate(&admin_with(vec![token("ops", &value)], true)).unwrap_err();
            assert!(error.contains("visible ASCII only"), "{}", error);
        }
    }

    /// The error names the token and never shows its value.
    #[test]
    fn test_errors_do_not_show_the_token() {
        let tokens = vec![token("ops", OPS_TOKEN), token("monitoring", OPS_TOKEN)];

        let error = validate(&admin_with(tokens, true)).unwrap_err();

        assert!(!error.contains(OPS_TOKEN), "{}", error);
    }

    #[test]
    fn test_a_token_must_not_be_a_grpc_password() {
        let mut service = MetaServiceConfig::default();
        service.grpc.auth = Some(GrpcAuthConfig {
            credentials: vec![GrpcCredential {
                username: "root".to_string(),
                password: Secret::new(OPS_TOKEN),
            }],
            strict: true,
        });
        let admin = admin_with(vec![token("ops", OPS_TOKEN)], true);

        let error = admin.validate(&service).unwrap_err().to_string();

        assert!(error.contains("is also a gRPC password"), "{}", error);
    }

    #[test]
    fn test_a_token_must_not_be_a_raft_secret() {
        let configs = [
            (Some(Secret::new(OPS_TOKEN)), vec![]),
            (None, vec![Secret::new(OPS_TOKEN)]),
        ];

        for (raft_secret, raft_accepted_secrets) in configs {
            let mut service = MetaServiceConfig::default();
            service.raft_config.raft_secret = raft_secret;
            service.raft_config.raft_accepted_secrets = raft_accepted_secrets;
            let admin = admin_with(vec![token("ops", OPS_TOKEN)], true);

            let error = admin.validate(&service).unwrap_err().to_string();

            assert!(error.contains("is also a raft secret"), "{}", error);
        }
    }

    /// The config is logged and dumped whole, so the token must not appear in
    /// either rendering.
    #[test]
    fn test_debug_and_serialize_redact_the_token() -> anyhow::Result<()> {
        let admin = admin_with(vec![token("ops", OPS_TOKEN)], true);

        let debug = format!("{:?}", admin);
        let serialized = serde_json::to_string(&admin)?;

        for rendered in [debug, serialized] {
            assert!(!rendered.contains(OPS_TOKEN), "{}", rendered);
            assert!(rendered.contains("***"), "{}", rendered);
            assert!(rendered.contains("ops"), "{}", rendered);
        }
        Ok(())
    }
}
