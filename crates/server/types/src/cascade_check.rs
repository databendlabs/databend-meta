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

//! Rejects client requests that write the keys reserved for cascade links.
//!
//! Only the server writes and deletes keys under [`CASCADE_PREFIX`]. The server
//! checks a client's write request in its in-memory form, after converting it
//! and before proposing it, so a rejected request never enters the raft log.
//! Reads are not checked.

use anyerror::AnyError;
use databend_meta_base::cascade::CASCADE_PREFIX;

use crate::InvalidArgument;
use crate::UpsertKV;
use crate::kv_transaction;
use crate::txn_request;

/// Checks that a client request does not write the keys reserved for cascade links.
pub trait CheckCascade {
    /// Returns an error if this request writes or deletes a key under [`CASCADE_PREFIX`].
    fn check_cascade(&self) -> Result<(), InvalidArgument>;
}

impl CheckCascade for UpsertKV {
    fn check_cascade(&self) -> Result<(), InvalidArgument> {
        check_key("UpsertKV", &self.key)
    }
}

impl CheckCascade for txn_request::TxnOp {
    fn check_cascade(&self) -> Result<(), InvalidArgument> {
        use txn_request::txn_op::Request;

        let Some(request) = &self.request else {
            return Ok(());
        };

        match request {
            Request::Get(_) => Ok(()),
            Request::Put(p) => check_key("Put", &p.key),
            Request::Delete(d) => check_key("Delete", &d.key),
            Request::DeleteByPrefix(d) => check_delete_by_prefix(&d.prefix),
            Request::FetchIncreaseU64(f) => check_key("FetchIncreaseU64", &f.key),
            Request::PutSequential(p) => check_put_sequential(&p.prefix, &p.sequence_key),
        }
    }
}

impl CheckCascade for txn_request::TxnRequest {
    fn check_cascade(&self) -> Result<(), InvalidArgument> {
        let branch_ops = self.operations.iter().flat_map(|b| b.operations.iter());
        let ops = branch_ops
            .chain(self.if_then.iter())
            .chain(self.else_then.iter());
        for op in ops {
            op.check_cascade()?;
        }
        Ok(())
    }
}

impl CheckCascade for kv_transaction::Operation {
    fn check_cascade(&self) -> Result<(), InvalidArgument> {
        use kv_transaction::Operation;

        match self {
            Operation::Get(_) => Ok(()),
            Operation::Put(p) => check_key("Put", &p.target.key),
            Operation::Delete(d) => check_key("Delete", &d.target.key),
            Operation::DeleteByPrefix(d) => check_delete_by_prefix(&d.prefix),
            Operation::FetchIncreaseU64(f) => check_key("FetchIncreaseU64", &f.target.key),
            Operation::PutSequential(p) => check_put_sequential(&p.prefix, &p.sequence_key),
        }
    }
}

impl CheckCascade for kv_transaction::Transaction {
    fn check_cascade(&self) -> Result<(), InvalidArgument> {
        let ops = self.branches.iter().flat_map(|b| b.operations.iter());
        for op in ops {
            op.check_cascade()?;
        }
        Ok(())
    }
}

/// A generated key is `prefix` followed by digits and `_`, so it is reserved
/// only if `prefix` is.
fn check_put_sequential(prefix: &str, sequence_key: &str) -> Result<(), InvalidArgument> {
    check_key("PutSequential prefix", prefix)?;
    check_key("PutSequential sequence_key", sequence_key)
}

/// Rejects a write or a delete of a key under [`CASCADE_PREFIX`].
fn check_key(request: &str, key: &str) -> Result<(), InvalidArgument> {
    if !key.starts_with(CASCADE_PREFIX) {
        return Ok(());
    }
    Err(reserved(format!("{request} {key:?}")))
}

/// Rejects a DeleteByPrefix that can delete a key under [`CASCADE_PREFIX`]:
/// its `prefix` starts with [`CASCADE_PREFIX`], or is a prefix of it, such as `__fd_`.
fn check_delete_by_prefix(prefix: &str) -> Result<(), InvalidArgument> {
    let inside = prefix.starts_with(CASCADE_PREFIX);
    let covers = CASCADE_PREFIX.starts_with(prefix);
    if !inside && !covers {
        return Ok(());
    }
    Err(reserved(format!("DeleteByPrefix {prefix:?}")))
}

/// Builds the error for a client request that writes keys under [`CASCADE_PREFIX`].
fn reserved(request: String) -> InvalidArgument {
    let reason = format!("keys under {CASCADE_PREFIX} are reserved for cascade links");
    let source = AnyError::error(reason);
    InvalidArgument::new(source, request)
}

#[cfg(test)]
mod tests {
    use super::CheckCascade;
    use crate::UpsertKV;
    use crate::kv_transaction;
    use crate::txn_request::FetchIncreaseU64;
    use crate::txn_request::PutSequential;
    use crate::txn_request::TxnDeleteByPrefixRequest;
    use crate::txn_request::TxnOp;
    use crate::txn_request::TxnRequest;
    use crate::txn_request::txn_op::Request;

    fn b(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    fn op(request: Request) -> TxnOp {
        TxnOp {
            request: Some(request),
        }
    }

    fn fetch_add(key: &str) -> TxnOp {
        op(Request::FetchIncreaseU64(FetchIncreaseU64 {
            key: key.to_string(),
            match_seq: None,
            delta: 1,
            max_value: 0,
        }))
    }

    fn put_sequential(prefix: &str, sequence_key: &str) -> TxnOp {
        op(Request::PutSequential(PutSequential {
            prefix: prefix.to_string(),
            sequence_key: sequence_key.to_string(),
            value: b("v"),
            expires_at_ms: None,
            ttl_ms: None,
        }))
    }

    fn delete_by_prefix(prefix: &str) -> TxnOp {
        op(Request::DeleteByPrefix(TxnDeleteByPrefixRequest {
            prefix: prefix.to_string(),
        }))
    }

    /// The message of the error that `check_cascade()` returns for `request`.
    fn reserved(request: &str) -> String {
        format!(
            "InvalidArgument: {request} source: keys under __fd_cascade/ are reserved for cascade links"
        )
    }

    #[test]
    fn test_cascade_check_upsert_kv() {
        let cases = [
            (UpsertKV::update("a/b", b"v"), Ok(())),
            (UpsertKV::delete("a/b"), Ok(())),
            (UpsertKV::update("__fd_cascade", b"v"), Ok(())),
            (
                UpsertKV::update("__fd_cascade/1/a", b"v"),
                Err(reserved(r#"UpsertKV "__fd_cascade/1/a""#)),
            ),
            (
                UpsertKV::delete("__fd_cascade/1/a"),
                Err(reserved(r#"UpsertKV "__fd_cascade/1/a""#)),
            ),
        ];

        for (upsert, want) in cases {
            let got = upsert.check_cascade().map_err(|e| e.to_string());
            assert_eq!(got, want, "upsert: {upsert:?}");
        }
    }

    #[test]
    fn test_cascade_check_txn_op() {
        let cases = [
            (TxnOp { request: None }, Ok(())),
            (TxnOp::get("__fd_cascade/1/a"), Ok(())),
            (TxnOp::put("a/b", b("v")), Ok(())),
            (
                TxnOp::put("__fd_cascade/1/a", b("v")),
                Err(reserved(r#"Put "__fd_cascade/1/a""#)),
            ),
            (TxnOp::delete("a/b"), Ok(())),
            (
                TxnOp::delete("__fd_cascade/1/a"),
                Err(reserved(r#"Delete "__fd_cascade/1/a""#)),
            ),
            (fetch_add("a/b"), Ok(())),
            (
                fetch_add("__fd_cascade/1/a"),
                Err(reserved(r#"FetchIncreaseU64 "__fd_cascade/1/a""#)),
            ),
        ];

        for (op, want) in cases {
            let got = op.check_cascade().map_err(|e| e.to_string());
            assert_eq!(got, want, "op: {op:?}");
        }
    }

    #[test]
    fn test_cascade_check_put_sequential() {
        let cases = [
            (put_sequential("log/", "seq"), Ok(())),
            // The generated keys `__fd_cascade000_...` are not under `__fd_cascade/`.
            (put_sequential("__fd_cascade", "seq"), Ok(())),
            (
                put_sequential("__fd_cascade/log/", "seq"),
                Err(reserved(r#"PutSequential prefix "__fd_cascade/log/""#)),
            ),
            (
                put_sequential("log/", "__fd_cascade/seq"),
                Err(reserved(r#"PutSequential sequence_key "__fd_cascade/seq""#)),
            ),
        ];

        for (op, want) in cases {
            let got = op.check_cascade().map_err(|e| e.to_string());
            assert_eq!(got, want, "op: {op:?}");
        }
    }

    #[test]
    fn test_cascade_check_delete_by_prefix() {
        let cases = [
            ("a/", Ok(())),
            ("__fd_cascadex", Ok(())),
            (
                "__fd_cascade/1/",
                Err(reserved(r#"DeleteByPrefix "__fd_cascade/1/""#)),
            ),
            (
                "__fd_cascade/",
                Err(reserved(r#"DeleteByPrefix "__fd_cascade/""#)),
            ),
            (
                "__fd_cascade",
                Err(reserved(r#"DeleteByPrefix "__fd_cascade""#)),
            ),
            ("__fd_", Err(reserved(r#"DeleteByPrefix "__fd_""#))),
            ("", Err(reserved(r#"DeleteByPrefix """#))),
        ];

        for (prefix, want) in cases {
            let got = delete_by_prefix(prefix)
                .check_cascade()
                .map_err(|e| e.to_string());
            assert_eq!(got, want, "prefix: {prefix:?}");

            let got = kv_transaction::Operation::delete_by_prefix(prefix)
                .check_cascade()
                .map_err(|e| e.to_string());
            assert_eq!(got, want, "kv_transaction prefix: {prefix:?}");
        }
    }

    #[test]
    fn test_cascade_check_kv_transaction_op() {
        use kv_transaction::Operation;

        let cases = [
            (Operation::get("__fd_cascade/1/a"), Ok(())),
            (Operation::put("a/b", b("v")), Ok(())),
            (
                Operation::put("__fd_cascade/1/a", b("v")),
                Err(reserved(r#"Put "__fd_cascade/1/a""#)),
            ),
            (
                Operation::delete("__fd_cascade/1/a"),
                Err(reserved(r#"Delete "__fd_cascade/1/a""#)),
            ),
            (
                Operation::fetch_increase_u64("__fd_cascade/1/a", 1),
                Err(reserved(r#"FetchIncreaseU64 "__fd_cascade/1/a""#)),
            ),
            (Operation::put_sequential("__fd_cascade", "seq", b("v")), Ok(())),
            (
                Operation::put_sequential("__fd_cascade/log/", "seq", b("v")),
                Err(reserved(r#"PutSequential prefix "__fd_cascade/log/""#)),
            ),
        ];

        for (op, want) in cases {
            let got = op.check_cascade().map_err(|e| e.to_string());
            assert_eq!(got, want, "op: {op:?}");
        }
    }

    #[test]
    fn test_cascade_check_transactions() {
        let get = TxnOp::get("__fd_cascade/1/a");
        let put = TxnOp::put("a/b", b("v"));
        let reserved_put = TxnOp::put("__fd_cascade/1/a", b("v"));
        let rejected = Err(reserved(r#"Put "__fd_cascade/1/a""#));

        let branch = |ops: Vec<TxnOp>| crate::txn_request::ConditionalOperation {
            predicate: None,
            operations: ops,
        };

        let txn = TxnRequest {
            operations: vec![branch(vec![get.clone(), put.clone()])],
            else_then: vec![put.clone()],
            ..TxnRequest::new(vec![], vec![get.clone(), put.clone()])
        };
        let got = txn.check_cascade().map_err(|e| e.to_string());
        assert_eq!(got, Ok(()));

        let txn = TxnRequest {
            operations: vec![branch(vec![put.clone(), reserved_put.clone()])],
            ..TxnRequest::default()
        };
        let got = txn.check_cascade().map_err(|e| e.to_string());
        assert_eq!(got, rejected);

        let txn = TxnRequest::new(vec![], vec![reserved_put.clone()]);
        let got = txn.check_cascade().map_err(|e| e.to_string());
        assert_eq!(got, rejected);

        let txn = TxnRequest {
            else_then: vec![reserved_put],
            ..TxnRequest::default()
        };
        let got = txn.check_cascade().map_err(|e| e.to_string());
        assert_eq!(got, rejected);

        use kv_transaction::Branch;
        use kv_transaction::Operation;
        use kv_transaction::Transaction;

        let get = Operation::get("__fd_cascade/1/a");
        let put = Operation::put("a/b", b("v"));
        let reserved_put = Operation::put("__fd_cascade/1/a", b("v"));

        let txn = Transaction {
            branches: vec![Branch::else_().then([get.clone(), put])],
        };
        let got = txn.check_cascade().map_err(|e| e.to_string());
        assert_eq!(got, Ok(()));

        let txn = Transaction {
            branches: vec![
                Branch::else_().then([get.clone()]),
                Branch::else_().then([get, reserved_put]),
            ],
        };
        let got = txn.check_cascade().map_err(|e| e.to_string());
        assert_eq!(got, rejected);
    }
}
