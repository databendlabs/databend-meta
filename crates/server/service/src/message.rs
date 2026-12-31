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

//! The requests one meta node forwards to another, and their replies.
//!
//! The types of `RaftService.Forward` and `RaftService.KvReadV1` convert to
//! and from their copies in `databend-meta-raft-types`, which are what goes
//! over the wire: a change here does not change what a node of another
//! version receives. A client's `KvReadV1` request arrives as a copy in
//! `databend-meta-grpc-types` and converts to [`ReadRequest`].

use anyerror::AnyError;
use databend_meta_grpc_types as gt;
use databend_meta_raft_types as rft;
use databend_meta_raft_types::protobuf::RaftJsonReply;
use databend_meta_raft_types::protobuf::RaftJsonRequest;
use databend_meta_types::AppliedState;
use databend_meta_types::Change;
use databend_meta_types::Cmd;
use databend_meta_types::Endpoint;
use databend_meta_types::LogEntry;
use databend_meta_types::Operation;
use databend_meta_types::SeqV;
use databend_meta_types::UpsertKV;
use databend_meta_types::kv_transaction;
use databend_meta_types::node::Node;
use databend_meta_types::raft_types::NodeId;
use databend_meta_types::txn_request::UNKNOWN_OPERATION;

use crate::errors::InvalidArgument;
use crate::errors::MetaAPIError;
use crate::grpc_helper::GrpcHelper;
use crate::meta_node::request_handler_error::CanNotForwardError;
use crate::util::reply_to_api_result;

/// Role requested by a [`JoinRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinRole {
    Voter,
    Learner,
}

/// A node asks the leader to add it to the cluster.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct JoinRequest {
    pub node_id: NodeId,
    pub endpoint: Endpoint,

    /// Never sent.
    #[deprecated(note = "it is listening addr, not advertise addr")]
    pub grpc_api_addr: String,

    pub grpc_api_advertise_address: Option<String>,

    /// See [`Node::raft_tls_advertise_address`].
    ///
    /// A node built before this field existed sends no value, so a rolling
    /// upgrade joins with it `None`.
    pub raft_tls_advertise_address: Option<String>,

    /// Valid role: "voter", "learner".
    /// A learner node does not participate in voting.
    pub role: Option<String>,
}

impl JoinRequest {
    /// Build a request that asks the leader to store `node` under `node_id`.
    ///
    /// The advertised addresses come from one `Node` rather than one argument
    /// each, so that a node joins with the record it publishes elsewhere. The
    /// destructuring is exhaustive on purpose: an address added to `Node` later
    /// stops this from compiling until the join path carries it too.
    pub fn new(node_id: NodeId, node: Node) -> Self {
        let Node {
            name: _,
            endpoint,
            grpc_api_addr: _,
            grpc_api_advertise_address,
            raft_tls_advertise_address,
        } = node;

        Self {
            node_id,
            endpoint,
            grpc_api_advertise_address,
            raft_tls_advertise_address,
            ..Default::default()
        }
    }

    /// The node record this request asks the leader to store.
    pub fn node(&self) -> Node {
        Node::new(self.node_id, self.endpoint.clone())
            .with_grpc_advertise_address(self.grpc_api_advertise_address.clone())
            .with_raft_tls_advertise_address(self.raft_tls_advertise_address.clone())
    }

    pub fn with_role_voter(self) -> Self {
        self.with_role("voter")
    }

    pub fn with_role_learner(self) -> Self {
        self.with_role("learner")
    }

    fn with_role(mut self, role: impl ToString) -> Self {
        self.role = Some(role.to_string());
        self
    }

    pub fn role(&self) -> String {
        self.role.clone().unwrap_or_else(|| "voter".to_string())
    }

    /// Parse [`Self::role`] into a [`JoinRole`], defaulting `None` to [`JoinRole::Voter`].
    pub fn join_role(&self) -> Result<JoinRole, AnyError> {
        match self.role.as_deref().unwrap_or("voter") {
            "voter" => Ok(JoinRole::Voter),
            "learner" => Ok(JoinRole::Learner),
            other => Err(AnyError::error(format!(
                "invalid join role {:?}: expected \"voter\" or \"learner\"",
                other
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaveRequest {
    pub node_id: NodeId,
}

/// Get a single record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetKVReq {
    pub key: String,
}

impl GetKVReq {
    pub fn new(key: impl ToString) -> Self {
        Self {
            key: key.to_string(),
        }
    }
}

/// Get several records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MGetKVReq {
    pub keys: Vec<String>,
}

impl MGetKVReq {
    pub fn new<S: ToString>(keys: impl IntoIterator<Item = S>) -> Self {
        Self {
            keys: keys.into_iter().map(|x| x.to_string()).collect(),
        }
    }
}

/// List the records under a prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListKVReq {
    pub prefix: String,
}

impl ListKVReq {
    pub fn new(prefix: impl ToString) -> Self {
        Self {
            prefix: prefix.to_string(),
        }
    }
}

/// A client read, served as a stream of records by `KvReadV1`.
#[derive(Debug, Clone, PartialEq, Eq, derive_more::From, derive_more::TryInto)]
pub enum ReadRequest {
    GetKV(GetKVReq),
    MGetKV(MGetKVReq),
    ListKV(ListKVReq),
}

impl ReadRequest {
    pub fn type_name(&self) -> &'static str {
        match self {
            ReadRequest::GetKV(_) => "get",
            ReadRequest::MGetKV(_) => "mget",
            ReadRequest::ListKV(_) => "list",
        }
    }
}

/// Refuse an upsert with the deprecated `Operation::AsIs`.
///
/// `AppendV002` has no encoding for it, so a leader that proposed one could
/// replicate neither it nor any later entry, and would commit no more writes.
/// No client this version accepts sends it: clients stopped at 1.2.663.
#[allow(deprecated)]
pub(crate) fn refuse_as_is(upsert: &UpsertKV) -> Result<(), InvalidArgument> {
    if matches!(upsert.value, Operation::AsIs) {
        return Err(InvalidArgument::new(
            AnyError::error("Operation::AsIs is no longer supported"),
            format!("upsert of key {:?}", upsert.key),
        ));
    }
    Ok(())
}

/// Refuse a write a node forwards to the leader, if this version would
/// refuse it from a client: an upsert with `Operation::AsIs`, see
/// [`refuse_as_is()`], or a transaction with an operation this version does
/// not know, see [`TxnRequest::has_unknown_operation()`].
///
/// [`TxnRequest::has_unknown_operation()`]: databend_meta_types::txn_request::TxnRequest::has_unknown_operation
pub(crate) fn refuse_forwarded_write(entry: &LogEntry) -> Result<(), InvalidArgument> {
    match &entry.cmd {
        Cmd::UpsertKV(upsert) => refuse_as_is(upsert),
        Cmd::Transaction(txn) if txn.has_unknown_operation() => Err(InvalidArgument::new(
            AnyError::error(UNKNOWN_OPERATION),
            "forwarded transaction",
        )),
        _ => Ok(()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, derive_more::From, derive_more::TryInto)]
pub enum ForwardRequestBody {
    Ping,

    Join(JoinRequest),
    Leave(LeaveRequest),

    Write(LogEntry),

    GetKV(GetKVReq),
    MGetKV(MGetKVReq),
    ListKV(ListKVReq),
}

/// A request that is forwarded from one raft node to another
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardRequest<T> {
    /// Forward the request to leader if the node received this request is not leader.
    pub forward_to_leader: u64,

    pub body: T,
}

impl<T> ForwardRequest<T> {
    pub fn new(forward_to_leader: u64, body: T) -> Self {
        Self {
            forward_to_leader,
            body,
        }
    }

    pub fn decr_forward(&mut self) {
        self.forward_to_leader -= 1;
    }

    /// Return a new request that will be forwarded to the leader.
    ///
    /// If the max forward number is reached, it returns an error.
    pub fn next(&self) -> Result<Self, CanNotForwardError>
    where T: Clone {
        self.ensure_forwardable()?;

        let mut next = self.clone();
        next.decr_forward();

        Ok(next)
    }

    pub fn ensure_forwardable(&self) -> Result<(), CanNotForwardError> {
        if self.can_forward() {
            Ok(())
        } else {
            Err(CanNotForwardError(AnyError::error(
                "max number of forward reached",
            )))
        }
    }

    pub fn can_forward(&self) -> bool {
        self.forward_to_leader > 0
    }
}

/// The reply to an `UpsertKV`.
pub type UpsertKVReply = Change<Vec<u8>>;

/// The reply to a forwarded `GetKV`.
pub type GetKVReply = Option<SeqV>;

/// The reply to a forwarded `MGetKV`.
pub type MGetKVReply = Vec<Option<SeqV>>;

/// The reply to a forwarded `ListKV`.
pub type ListKVReply = Vec<(String, SeqV)>;

#[derive(Debug, Clone, PartialEq, Eq, derive_more::TryInto)]
#[allow(clippy::large_enum_variant)]
pub enum ForwardResponse {
    #[try_into(ignore)]
    Pong,

    Join(()),
    Leave(()),
    AppliedState(AppliedState),

    /// The reply of a leader of a version before 260312.0.0 to a forwarded
    /// `Cmd::Transaction`. This version decodes it and never sends it.
    LegacyTxnReply(LegacyTxnReply),

    GetKV(GetKVReply),
    MGetKV(MGetKVReply),
    ListKV(ListKVReply),
}

/// The reply to `Cmd::Transaction` of a leader of a version before 260312.0.0.
///
/// Those versions name the branch that ran by `success` and
/// `execution_path`, as `MetaService.Transaction` returns them, instead of by
/// its index, so the reply converts to no `kv_transaction::Reply` without the
/// request it answers. The follower passes it to the client as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyTxnReply {
    pub success: bool,
    pub responses: Vec<kv_transaction::OpResponse>,
    pub execution_path: String,
}

impl From<rft::TxnReply> for LegacyTxnReply {
    fn from(v: rft::TxnReply) -> Self {
        let rft::TxnReply {
            success,
            responses,
            execution_path,
        } = v;

        Self {
            success,
            responses: responses.into_iter().map(Into::into).collect(),
            execution_path,
        }
    }
}

impl From<LegacyTxnReply> for rft::TxnReply {
    fn from(v: LegacyTxnReply) -> Self {
        let LegacyTxnReply {
            success,
            responses,
            execution_path,
        } = v;

        Self {
            success,
            responses: responses.into_iter().map(Into::into).collect(),
            execution_path,
        }
    }
}

impl ForwardResponse {
    /// Decode the leader's reply to `RaftService.Forward`.
    pub fn from_raft_reply(reply: RaftJsonReply) -> Result<Self, MetaAPIError> {
        let resp: rft::ForwardResponse =
            reply_to_api_result::<_, rft::MetaAPIError>(&reply.data, &reply.error)?;
        Ok(resp.into())
    }
}

/// Encode the leader's reply to `RaftService.Forward` that carries error `e`.
pub fn forward_error_reply(e: MetaAPIError) -> RaftJsonReply {
    RaftJsonReply::err(&rft::MetaAPIError::from(e))
}

impl From<ForwardResponse> for RaftJsonReply {
    fn from(v: ForwardResponse) -> Self {
        RaftJsonReply::new(&rft::ForwardResponse::from(v))
    }
}

impl tonic::IntoRequest<RaftJsonRequest> for ForwardRequest<ForwardRequestBody> {
    fn into_request(self) -> tonic::Request<RaftJsonRequest> {
        let req = rft::ForwardRequest::<rft::ForwardRequestBody>::from(self);
        let mes = GrpcHelper::encode_raft_request(&req).expect("fail to serialize");
        tonic::Request::new(mes)
    }
}

impl tonic::IntoRequest<RaftJsonRequest> for ForwardRequest<ReadRequest> {
    fn into_request(self) -> tonic::Request<RaftJsonRequest> {
        let req = rft::ForwardRequest::<rft::ReadRequest>::from(self);
        let mes = GrpcHelper::encode_raft_request(&req).expect("fail to serialize");
        tonic::Request::new(mes)
    }
}

impl TryFrom<RaftJsonRequest> for ForwardRequest<ForwardRequestBody> {
    type Error = tonic::Status;

    fn try_from(mes: RaftJsonRequest) -> Result<Self, Self::Error> {
        let req: rft::ForwardRequest = serde_json::from_str(&mes.data)
            .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
        Ok(req.into())
    }
}

impl TryFrom<RaftJsonRequest> for ForwardRequest<ReadRequest> {
    type Error = tonic::Status;

    fn try_from(mes: RaftJsonRequest) -> Result<Self, Self::Error> {
        let req: rft::ForwardRequest<rft::ReadRequest> = serde_json::from_str(&mes.data)
            .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
        Ok(req.into())
    }
}

impl<B, R> From<ForwardRequest<B>> for rft::ForwardRequest<R>
where R: From<B>
{
    fn from(v: ForwardRequest<B>) -> Self {
        let ForwardRequest {
            forward_to_leader,
            body,
        } = v;

        Self {
            forward_to_leader,
            body: body.into(),
        }
    }
}

impl<B, R> From<rft::ForwardRequest<R>> for ForwardRequest<B>
where B: From<R>
{
    fn from(v: rft::ForwardRequest<R>) -> Self {
        let rft::ForwardRequest {
            forward_to_leader,
            body,
        } = v;

        Self {
            forward_to_leader,
            body: body.into(),
        }
    }
}

impl From<ForwardRequestBody> for rft::ForwardRequestBody {
    fn from(v: ForwardRequestBody) -> Self {
        match v {
            ForwardRequestBody::Ping => Self::Ping,
            ForwardRequestBody::Join(req) => Self::Join(req.into()),
            ForwardRequestBody::Leave(LeaveRequest { node_id }) => {
                Self::Leave(rft::LeaveRequest { node_id })
            }
            ForwardRequestBody::Write(entry) => Self::Write(entry.into()),
            ForwardRequestBody::GetKV(req) => Self::GetKV(req.into()),
            ForwardRequestBody::MGetKV(req) => Self::MGetKV(req.into()),
            ForwardRequestBody::ListKV(req) => Self::ListKV(req.into()),
        }
    }
}

impl From<rft::ForwardRequestBody> for ForwardRequestBody {
    fn from(v: rft::ForwardRequestBody) -> Self {
        use rft::ForwardRequestBody as B;

        match v {
            B::Ping => Self::Ping,
            B::Join(req) => Self::Join(req.into()),
            B::Leave(rft::LeaveRequest { node_id }) => Self::Leave(LeaveRequest { node_id }),
            B::Write(entry) => Self::Write(entry.into()),
            B::GetKV(req) => Self::GetKV(req.into()),
            B::MGetKV(req) => Self::MGetKV(req.into()),
            B::ListKV(req) => Self::ListKV(req.into()),
        }
    }
}

impl From<JoinRequest> for rft::JoinRequest {
    fn from(v: JoinRequest) -> Self {
        #[allow(deprecated)]
        let JoinRequest {
            node_id,
            endpoint,
            grpc_api_addr: _,
            grpc_api_advertise_address,
            raft_tls_advertise_address,
            role,
        } = v;

        Self {
            node_id,
            endpoint: endpoint.into(),
            grpc_api_advertise_address,
            raft_tls_advertise_address,
            role,
        }
    }
}

impl From<rft::JoinRequest> for JoinRequest {
    fn from(v: rft::JoinRequest) -> Self {
        let rft::JoinRequest {
            node_id,
            endpoint,
            grpc_api_advertise_address,
            raft_tls_advertise_address,
            role,
        } = v;

        Self {
            node_id,
            endpoint: endpoint.into(),
            grpc_api_advertise_address,
            raft_tls_advertise_address,
            role,
            ..Default::default()
        }
    }
}

impl From<ForwardResponse> for rft::ForwardResponse {
    fn from(v: ForwardResponse) -> Self {
        match v {
            ForwardResponse::Pong => Self::Pong,
            ForwardResponse::Join(()) => Self::Join(()),
            ForwardResponse::Leave(()) => Self::Leave(()),
            ForwardResponse::AppliedState(state) => Self::AppliedState(state.into()),
            ForwardResponse::LegacyTxnReply(reply) => {
                Self::AppliedState(rft::AppliedState::TxnReply(reply.into()))
            }
            ForwardResponse::GetKV(v) => Self::GetKV(v.map(Into::into)),
            ForwardResponse::MGetKV(vs) => {
                Self::MGetKV(vs.into_iter().map(|v| v.map(Into::into)).collect())
            }
            ForwardResponse::ListKV(kvs) => {
                Self::ListKV(kvs.into_iter().map(|(k, v)| (k, v.into())).collect())
            }
        }
    }
}

impl From<rft::ForwardResponse> for ForwardResponse {
    fn from(v: rft::ForwardResponse) -> Self {
        use rft::ForwardResponse as R;

        match v {
            R::Pong => Self::Pong,
            R::Join(()) => Self::Join(()),
            R::Leave(()) => Self::Leave(()),
            R::AppliedState(state) => match AppliedState::try_from(state) {
                Ok(state) => Self::AppliedState(state),
                Err(reply) => Self::LegacyTxnReply(reply.into()),
            },
            R::GetKV(v) => Self::GetKV(v.map(Into::into)),
            R::MGetKV(vs) => Self::MGetKV(vs.into_iter().map(|v| v.map(Into::into)).collect()),
            R::ListKV(kvs) => Self::ListKV(kvs.into_iter().map(|(k, v)| (k, v.into())).collect()),
        }
    }
}

impl From<ReadRequest> for rft::ReadRequest {
    fn from(v: ReadRequest) -> Self {
        match v {
            ReadRequest::GetKV(req) => Self::GetKV(req.into()),
            ReadRequest::MGetKV(req) => Self::MGetKV(req.into()),
            ReadRequest::ListKV(req) => Self::ListKV(req.into()),
        }
    }
}

impl From<rft::ReadRequest> for ReadRequest {
    fn from(v: rft::ReadRequest) -> Self {
        match v {
            rft::ReadRequest::GetKV(req) => Self::GetKV(req.into()),
            rft::ReadRequest::MGetKV(req) => Self::MGetKV(req.into()),
            rft::ReadRequest::ListKV(req) => Self::ListKV(req.into()),
        }
    }
}

impl From<gt::KvReadV1Request> for ReadRequest {
    fn from(v: gt::KvReadV1Request) -> Self {
        match v {
            gt::KvReadV1Request::GetKV(gt::GetKVReq { key }) => Self::GetKV(GetKVReq { key }),
            gt::KvReadV1Request::MGetKV(gt::MGetKVReq { keys }) => Self::MGetKV(MGetKVReq { keys }),
            gt::KvReadV1Request::ListKV(gt::ListKVReq { prefix }) => {
                Self::ListKV(ListKVReq { prefix })
            }
        }
    }
}

impl From<GetKVReq> for rft::GetKVReq {
    fn from(v: GetKVReq) -> Self {
        let GetKVReq { key } = v;
        Self { key }
    }
}

impl From<rft::GetKVReq> for GetKVReq {
    fn from(v: rft::GetKVReq) -> Self {
        let rft::GetKVReq { key } = v;
        Self { key }
    }
}

impl From<MGetKVReq> for rft::MGetKVReq {
    fn from(v: MGetKVReq) -> Self {
        let MGetKVReq { keys } = v;
        Self { keys }
    }
}

impl From<rft::MGetKVReq> for MGetKVReq {
    fn from(v: rft::MGetKVReq) -> Self {
        let rft::MGetKVReq { keys } = v;
        Self { keys }
    }
}

impl From<ListKVReq> for rft::ListKVReq {
    fn from(v: ListKVReq) -> Self {
        let ListKVReq { prefix } = v;
        Self { prefix }
    }
}

impl From<rft::ListKVReq> for ListKVReq {
    fn from(v: rft::ListKVReq) -> Self {
        let rft::ListKVReq { prefix } = v;
        Self { prefix }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_join_request_join_role() {
        let node = Node::new("1", Endpoint::new("127.0.0.1", 28004));

        assert_eq!(
            JoinRequest::new(1, node.clone()).join_role().unwrap(),
            JoinRole::Voter
        );
        assert_eq!(
            JoinRequest::new(1, node.clone())
                .with_role_voter()
                .join_role()
                .unwrap(),
            JoinRole::Voter
        );
        assert_eq!(
            JoinRequest::new(1, node.clone())
                .with_role_learner()
                .join_role()
                .unwrap(),
            JoinRole::Learner
        );

        let mut invalid = JoinRequest::new(1, node);
        invalid.role = Some("observer".to_string());
        let err = invalid.join_role().unwrap_err();
        assert!(err.to_string().contains("observer"), "{}", err);
    }
}
