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

use crate::UpsertKV;

/// `RaftRequest.data` of the legacy `MetaService.KvApi`.
///
/// Keeps the serde shape of the `MetaGrpcReq` of clients before 1.2.823,
/// which sent upserts through it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum KvApiRequest {
    UpsertKV(UpsertKV),
}

/// `RaftRequest.data` of `MetaService.KvReadV1`.
///
/// Copies the serde shape of `databend_meta_client::MetaGrpcReadReq`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum KvReadV1Request {
    GetKV(GetKVReq),
    MGetKV(MGetKVReq),
    ListKV(ListKVReq),
}

/// Copies the serde shape of `databend_meta_client::GetKVReq`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GetKVReq {
    pub key: String,
}

/// Copies the serde shape of `databend_meta_client::MGetKVReq`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MGetKVReq {
    pub keys: Vec<String>,
}

/// Copies the serde shape of `databend_meta_client::ListKVReq`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ListKVReq {
    pub prefix: String,
}
