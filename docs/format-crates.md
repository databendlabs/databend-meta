# Formats and their crates

databend-meta defines each format it reads or writes in crates apart from the
in-memory types, so a change to an in-memory type changes no format, except for
the parts of the raft JSON listed under "Exceptions" in the raft section, and
the JSON of the admin API.

## gRPC wire format (client ↔ server, `MetaService`)

`databend-meta-proto` (`crates/common/proto`) holds the protobuf messages and
the service definition of `MetaService`; `databend-meta-grpc-types`
(`crates/server/grpc-types`) holds the JSON carried inside them and the
conversions to the in-memory types.

- **Protobuf files:** `crates/common/proto/proto/meta.proto` holds
  `MetaService` and its messages, such as `TxnRequest`,
  `KvTransactionRequest`/`Reply`, `StreamItem`, `Watch*` and
  `RaftRequest`/`RaftReply`. `request.proto` holds `SeqV`, `KVMeta` and the
  `Txn*Request`/`Response` messages. Package `meta`.
- **Who uses the protobuf crate:** the client reaches it through
  `client/types`, and the server re-exports it as `databend_meta::protobuf`.
- **JSON in `grpc-types` (`gt::`):** the legacy `KvApi` request and reply, and
  the `KvReadV1` request.
- **Conversions in `grpc-types`:** `txn_request_from_pb`,
  `kv_transaction_from_pb`, `kv_transaction_reply_to_pb`, `txn_reply_to_pb`
  and `txn_reply_by_path`.
- **Conversions in `databend-meta-proto` (`src/proto_ext/`):** between the
  protobuf `SeqV`, `KvMeta`, `StreamItem` and `WatchResponse` and the
  in-memory records they carry. The client uses them too.
- **Pinned by:** `crates/server/service/testdata/golden/grpc_*.txt`. They
  pin the JSON, and `grpc_schema.txt` pins the protobuf schema: the number,
  label and type of each field, each enum value, and each RPC. No golden
  file pins the protobuf bytes of `MetaService`; the schema defines them.

## Raft format (node ↔ node, `RaftService`)

`databend-meta-raft-types` (`crates/server/raft-types`) holds both forms that
meta nodes send each other: the raft protobuf messages with `RaftService`, and
the raft JSON types.

- **Protobuf files:** `crates/server/raft-types/proto/raft.proto`,
  `log_entry.proto` and `raft_service.proto`. They define `RaftService`,
  `AppendV002`, `InstallSnapshotV004`, `VoteV001` and `TransferLeader`, plus
  `RaftJsonRequest`, `RaftJsonReply`, `RaftEmpty` and `RaftStreamItem`, the
  raft copies of the messages `RaftService` used to share with `MetaService`.
  Package `meta`, so the RPC paths stay `/meta.RaftService/*`.
- **Protobuf in code:** `databend_meta_raft_types::protobuf`, used as `rpb::`.
  Its conversions are in `src/proto_ext/`.
- **JSON (`rft::`):** the `Forward` request, reply and error, the forwarded
  `KvReadV1`, the legacy `AppendEntries` request, and `Commit.sys_data` of
  `InstallSnapshotV004`. The `Forward` reply also decodes
  `AppliedState::TxnReply`, which leaders before 260312.0.0 send for a
  transaction, and which this version never sends.
- **Exceptions:** two parts of the raft JSON keep openraft's serde for
  openraft's own types, so an upgrade of openraft can change the format
  without an edit to `raft-types`:
  - The legacy `AppendEntries` and `Vote` RPCs, and `InstallSnapshotV003`, keep
    it for openraft's request, reply, vote and error types. The
    `raft_legacy_*.txt` golden files pin those of `AppendEntries` and `Vote`;
    no golden file pins `InstallSnapshotV003`.
  - The `Forward` error keeps it for the `StorageError` of
    `Fatal::StorageError`: openraft keeps its fields private, so no copy can
    read them. Its other openraft errors are copies. `raft_forward_error.txt`
    pins them all.
- **Glue code:** `crates/server/service/src/` in `message.rs`, `network.rs`,
  `meta_service/raft_service_impl.rs` and `grpc_helper.rs`. The service converts
  its in-memory `MetaAPIError` to and from the `Forward` wire error in
  `errors/raft_conversion.rs`.
- **Pinned by:**
  - `crates/server/raft-types/testdata/golden/raft_*.txt` (protobuf bytes,
    legacy JSON, and in `raft_schema.txt` the protobuf schema)
  - `crates/server/service/testdata/golden/raft_*.txt` (`Forward` JSON)
  - `make test-raft-protocol-compat`, which runs current nodes against older
    releases.

## Admin API JSON

Databend's admin HTTP API (`databend-meta-admin`) returns two values of this
repository as they serialize. They have no copies of their own.

- **Node list:** `MetaHandle::handle_get_nodes()`, the JSON of the in-memory
  `Node` of `databend-meta-base`.
- **Status:** `MetaHandle::handle_get_status()`, the JSON of `MetaNodeStatus`
  in `crates/server/service/src/meta_node/meta_node_status.rs`, which holds
  `Node` and openraft's `LogId`.
- **Pinned by:** `crates/server/service/testdata/golden/admin_*.txt`, so a
  change to `Node`, or an openraft upgrade that changes `LogId`, shows there.

## In-memory types

`databend-meta-types` (`crates/server/types`) holds the types the server works
with in memory, and depends on no protobuf crate.

- **Types:**
  - `Cmd`, `LogEntry`, `AppliedState` and `SysData`
  - `kv_transaction::{Transaction, Reply, OpResponse}`
  - the legacy `txn_request::TxnRequest`, with its own copies of the
    `CombiningOperator` and `ConditionResult` enums
  - `raft_types`, the openraft type aliases.
- **Basic records:** `UpsertKV`, `Change`, `Node` and `MetaSpec` come from
  `databend-meta-base`. `SeqV` and `KVMeta` come from `state-machine-api`.
  `databend-meta-types` re-exports all of them.
- **No protobuf dependency:** `make proto-deps-lint` checks it.
- **Shared test cases:** `crates/server/types/src/testing/corpus.rs` provides
  the cases for the types in this crate. The cases for `Forward` errors live
  with the service errors.

## In-memory errors

- **Client:** Import `MetaError`, `MetaClientError`, `MetaHandshakeError`,
  `MetaNetworkError` and their sub-errors from `databend_meta_client::errors`.
  `IncompleteStream` belongs to `databend_meta_kvapi`, whose `KVApi` trait
  requires implementations to handle it.
- **Server:** Import `MetaAPIError` and its data errors from
  `databend_meta::errors`. That module also re-exports `MetaNetworkError` and
  its sub-errors from `databend_meta_base`, since both the service and
  `databend-meta-raft-config` use them. The service handles conversion from
  gRPC statuses; the base types do not depend on gRPC. `MetaNode::stop()`
  now returns `Result<i32, Infallible>`: it logs shutdown errors rather than
  returning them.

## Storage format (disk)

`databend-meta-storage-types` (`crates/server/storage-types`) holds the records
databend-meta writes to disk, and depends on no protobuf crate. The types that
wrap them are defined next to the code that writes them.

- **Used as:** `st::`. `make proto-deps-lint` checks it too.
- **Wrappers:**
  - an export line, and a record of the legacy sled layout:
    `RaftStoreEntry` and `SMEntry`, in
    `crates/server/store-compat/src/sled_compat/key_spaces.rs`
  - the data version header: `Header`, in
    `crates/server/raft-config/src/header.rs`
  - the user data of the WAL: `LogStoreMeta`, in
    `crates/server/raft-log/src/log_store_meta.rs`, which encodes itself.
- **Users:**
  - **WAL:** `crates/server/raft-log/src/codec_wrapper.rs`
  - **Snapshot:** `crates/server/snapshot-db/src/rotbl_meta_value_impl.rs` and
    `rotbl_sys_data_impl.rs`
  - **Export, import and sled compatibility:** `crates/server/store-compat/`,
    and `crates/server/sled-store/src/sled_serde_impl.rs`.
- **Pinned by:**
  - `crates/server/raft-log/testdata/golden/wal_*.txt`
  - `crates/server/snapshot-db/testdata/golden/snapshot_*.txt`
  - `crates/server/store-compat/testdata/golden/export_*.txt` and `sled_*.txt`
