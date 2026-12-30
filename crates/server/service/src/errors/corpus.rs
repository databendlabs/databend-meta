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

//! Test cases for every error that can travel in a Raft Forward reply.

use anyerror::AnyError;
use databend_meta_types::raft_types::ChangeMembershipError;
use databend_meta_types::raft_types::ClientWriteError;
use databend_meta_types::raft_types::CommittedLeaderId;
use databend_meta_types::raft_types::Fatal;
use databend_meta_types::raft_types::ForwardToLeader;
use databend_meta_types::raft_types::StorageError;
use databend_meta_types::raft_types::new_log_id;
use databend_meta_types::testing::corpus::Cases;

use super::ConnectionError;
use super::InvalidArgument;
use super::InvalidReply;
use super::MetaAPIError;
use super::MetaDataError;
use super::MetaDataReadError;
use super::MetaNetworkError;

fn s(value: &str) -> String {
    value.to_string()
}

/// The errors a leader returns for a forwarded request: every variant of
/// [`MetaAPIError`], [`MetaDataError`] and [`MetaNetworkError`], and of the
/// openraft errors they carry.
pub fn meta_api_errors() -> Cases<MetaAPIError> {
    use openraft::error as oe;

    // A source that is an `AnyError` keeps `typ` empty, so no case depends on
    // the compiler's spelling of a type name.
    let source = || AnyError::error("source");
    let leader = ForwardToLeader::new(1, openraft::EmptyNode {});
    let learner = oe::LearnerNotFound { node_id: 5 };
    let signature = openraft::storage::SnapshotSignature {
        last_log_id: Some(new_log_id(1, 2, 3)),
        last_membership_log_id: Some(Box::new(new_log_id(1, 2, 1))),
    };

    let mut data_errors = vec![
        ("write", MetaDataError::WriteError(Fatal::Stopped)),
        (
            "write_request",
            MetaDataError::WriteRequestError(ClientWriteError::ForwardToLeader(leader.clone())),
        ),
        (
            "change_membership",
            MetaDataError::ChangeMembershipError(ChangeMembershipError::LearnerNotFound(learner)),
        ),
        (
            "read",
            MetaDataError::ReadError(MetaDataReadError::new("read kv", "not found", &source())),
        ),
    ];

    let storage_errors = [
        ("logs", StorageError::write_logs(source())),
        ("apply", StorageError::apply(new_log_id(1, 2, 3), source())),
        (
            "snapshot",
            StorageError::read_snapshot(Some(signature), source()),
        ),
    ];
    for (n, e) in storage_errors {
        data_errors.push((n, MetaDataError::WriteError(Fatal::StorageError(e))));
    }

    let precondition_failures = [
        oe::PreconditionFailed::CommittedLeaderIdMismatch {
            expected: CommittedLeaderId {
                term: 2,
                node_id: 1,
            },
            actual: Some(CommittedLeaderId {
                term: 3,
                node_id: 1,
            }),
        },
        oe::PreconditionFailed::LastLogIdMismatch {
            expected: Some(new_log_id(1, 2, 3)),
            actual: None,
        },
        oe::PreconditionFailed::LastMembershipLogIdMismatch {
            expected: None,
            actual: Some(new_log_id(1, 2, 4)),
        },
    ];
    let mut write_requests = vec![
        (
            "log_entry_discarded",
            ClientWriteError::LogEntryDiscarded(leader.clone()),
        ),
        (
            "change_membership",
            ClientWriteError::ChangeMembershipError(ChangeMembershipError::EmptyMembership(
                oe::EmptyMembership {},
            )),
        ),
    ];
    let names = [
        "precondition_failed/committed_leader_id",
        "precondition_failed/last_log_id",
        "precondition_failed/last_membership_log_id",
    ];
    for (n, e) in names.into_iter().zip(precondition_failures) {
        write_requests.push((n, ClientWriteError::PreconditionFailed(e)));
    }

    let membership_errors = [
        (
            "in_progress",
            ChangeMembershipError::InProgress(oe::InProgress {
                committed: Some(new_log_id(1, 2, 3)),
                membership_log_id: Some(new_log_id(1, 2, 4)),
            }),
        ),
        (
            "empty_membership",
            ChangeMembershipError::EmptyMembership(oe::EmptyMembership {}),
        ),
        (
            "unsupported_membership_transition",
            ChangeMembershipError::UnsupportedMembershipTransition(
                oe::UnsupportedMembershipTransition {
                    previous: s("{1}"),
                    proposed: s("{2}"),
                },
            ),
        ),
        (
            "uncommitted_leader_log",
            ChangeMembershipError::UncommittedLeaderLog(oe::UncommittedLeaderLog {
                committed: Some(new_log_id(1, 2, 3)),
                leader_log_id: new_log_id(2, 2, 5),
            }),
        ),
        (
            "node_metadata_changed",
            ChangeMembershipError::NodeMetadataChanged(oe::NodeMetadataChanged { node_id: 3 }),
        ),
        (
            "unproven_read_write_intersection",
            ChangeMembershipError::UnprovenReadWriteIntersection(
                oe::UnprovenReadWriteIntersection {
                    membership: s("{1,2}"),
                },
            ),
        ),
        (
            "write_voter_without_receive_logs",
            ChangeMembershipError::WriteVoterWithoutReceiveLogs(oe::WriteVoterWithoutReceiveLogs {
                node_id: 4,
            }),
        ),
        ("user_defined", ChangeMembershipError::UserDefined(source())),
    ];

    let network_errors = [
        (
            "connection",
            ConnectionError::new(source(), "connect").into(),
        ),
        (
            "get_node_addr",
            MetaNetworkError::GetNodeAddrError(s("no addr")),
        ),
        ("dns_parse", MetaNetworkError::DnsParseError(s("bad dns"))),
        ("tls_config", MetaNetworkError::TLSConfigError(source())),
        (
            "bad_address_format",
            MetaNetworkError::BadAddressFormat(source()),
        ),
        (
            "invalid_argument",
            InvalidArgument::new(source(), "arg").into(),
        ),
        (
            "invalid_reply",
            InvalidReply::new("reply", &source()).into(),
        ),
    ];

    let reasons = [
        ("leadership_transfer", ForwardToLeader {
            leader_id: Some(2),
            leader_node: Some(openraft::EmptyNode {}),
            reason: oe::ForwardReason::LeadershipTransfer,
        }),
        ("lease_expired", ForwardToLeader {
            leader_id: None,
            leader_node: None,
            reason: oe::ForwardReason::LeaseExpired,
        }),
    ];

    let mut cases = vec![
        (
            s("forward_to_leader/known"),
            MetaAPIError::ForwardToLeader(leader),
        ),
        (
            s("forward_to_leader/unknown"),
            MetaAPIError::ForwardToLeader(ForwardToLeader::empty()),
        ),
    ];
    for (n, e) in reasons {
        cases.push((
            format!("forward_to_leader/{n}"),
            MetaAPIError::ForwardToLeader(e),
        ));
    }
    cases.extend([
        (s("can_not_forward"), MetaAPIError::CanNotForward(source())),
        (
            s("remote_error"),
            MetaAPIError::RemoteError(MetaDataError::WriteError(Fatal::Panicked)),
        ),
    ]);
    for (n, e) in data_errors {
        let name = match &e {
            MetaDataError::WriteError(Fatal::StorageError(_)) => {
                format!("data_error/write/storage/{n}")
            }
            _ => format!("data_error/{n}"),
        };
        cases.push((name, MetaAPIError::DataError(e)));
    }
    for (n, e) in write_requests {
        let e = MetaDataError::WriteRequestError(e);
        cases.push((
            format!("data_error/write_request/{n}"),
            MetaAPIError::DataError(e),
        ));
    }
    for (n, e) in membership_errors {
        let e = MetaDataError::ChangeMembershipError(e);
        cases.push((
            format!("data_error/change_membership/{n}"),
            MetaAPIError::DataError(e),
        ));
    }
    for (n, e) in network_errors {
        cases.push((format!("network_error/{n}"), MetaAPIError::NetworkError(e)));
    }
    cases
}

/// Ensures a new error variant must be considered in [`meta_api_errors`].
#[allow(dead_code)]
fn covers_every_error_variant(api: &MetaAPIError, data: &MetaDataError, net: &MetaNetworkError) {
    use openraft::error as oe;

    match api {
        MetaAPIError::ForwardToLeader(f) => match f.reason {
            oe::ForwardReason::NotLeader
            | oe::ForwardReason::LeadershipTransfer
            | oe::ForwardReason::LeaseExpired => {}
        },
        MetaAPIError::CanNotForward(_)
        | MetaAPIError::NetworkError(_)
        | MetaAPIError::DataError(_)
        | MetaAPIError::RemoteError(_) => {}
    }
    match data {
        MetaDataError::WriteError(e) => match e {
            Fatal::StorageError(_) | Fatal::Panicked | Fatal::Stopped => {}
        },
        MetaDataError::WriteRequestError(e) => match e {
            ClientWriteError::ForwardToLeader(_)
            | ClientWriteError::LogEntryDiscarded(_)
            | ClientWriteError::ChangeMembershipError(_) => {}
            ClientWriteError::PreconditionFailed(p) => match p {
                oe::PreconditionFailed::CommittedLeaderIdMismatch { .. }
                | oe::PreconditionFailed::LastLogIdMismatch { .. }
                | oe::PreconditionFailed::LastMembershipLogIdMismatch { .. } => {}
            },
        },
        MetaDataError::ChangeMembershipError(e) => match e {
            ChangeMembershipError::InProgress(_)
            | ChangeMembershipError::EmptyMembership(_)
            | ChangeMembershipError::LearnerNotFound(_)
            | ChangeMembershipError::UnsupportedMembershipTransition(_)
            | ChangeMembershipError::UncommittedLeaderLog(_)
            | ChangeMembershipError::NodeMetadataChanged(_)
            | ChangeMembershipError::UnprovenReadWriteIntersection(_)
            | ChangeMembershipError::WriteVoterWithoutReceiveLogs(_)
            | ChangeMembershipError::UserDefined(_) => {}
        },
        MetaDataError::ReadError(_) => {}
    }
    match net {
        MetaNetworkError::ConnectionError(_)
        | MetaNetworkError::GetNodeAddrError(_)
        | MetaNetworkError::DnsParseError(_)
        | MetaNetworkError::TLSConfigError(_)
        | MetaNetworkError::BadAddressFormat(_)
        | MetaNetworkError::InvalidArgument(_)
        | MetaNetworkError::InvalidReply(_) => {}
    }
}
