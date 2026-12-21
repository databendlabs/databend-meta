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
            Request::PutSequential(p) => {
                check_put_sequential(&p.prefix, &p.sequence_key, Lookup::legacy(&p.owner))
            }
            Request::PutCascadeKey(p) => {
                check_put_cascade_key(Lookup::legacy(&p.target), Lookup::legacy(&p.owner))
            }
            Request::EnableCascade(e) => check_enable_cascade(Lookup::legacy(&e.owner)),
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
            Operation::PutSequential(p) => {
                let owner = p.owner.as_ref().and_then(Lookup::of);
                check_put_sequential(&p.prefix, &p.sequence_key, owner)
            }
            Operation::PutCascadeKey(p) => {
                check_put_cascade_key(Lookup::of(&p.target), Lookup::of(&p.owner))
            }
            Operation::EnableCascade(e) => check_enable_cascade(Lookup::of(&e.owner)),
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

/// A key and the seq it is pinned to, in either form of a request. `None`
/// is a `KeyLookup` missing from a legacy request.
struct Lookup<'a> {
    key: &'a str,
    match_seq: Option<u64>,
}

impl<'a> Lookup<'a> {
    fn legacy(k: &'a Option<txn_request::KeyLookup>) -> Option<Self> {
        k.as_ref().map(|k| Self {
            key: &k.key,
            match_seq: k.match_seq,
        })
    }

    fn of(k: &'a kv_transaction::operation::KeyLookup) -> Option<Self> {
        Some(Self {
            key: &k.key,
            match_seq: k.match_seq,
        })
    }
}

fn check_enable_cascade(owner: Option<Lookup>) -> Result<(), InvalidArgument> {
    let request = "EnableCascade";
    let owner = owner.ok_or_else(|| invalid(request, "owner is missing"))?;
    check_owner(request, &owner)
}

fn check_put_cascade_key(
    target: Option<Lookup>,
    owner: Option<Lookup>,
) -> Result<(), InvalidArgument> {
    let request = "PutCascadeKey";
    let target = target.ok_or_else(|| invalid(request, "target is missing"))?;
    let owner = owner.ok_or_else(|| invalid(request, "owner is missing"))?;

    if target.key.is_empty() {
        return Err(invalid(request, "target key is empty"));
    }
    check_key("PutCascadeKey target", target.key)?;
    check_owner(request, &owner)?;

    if target.key == owner.key {
        let reason = format!("target and owner are the same key {:?}", target.key);
        return Err(invalid(request, &reason));
    }
    Ok(())
}

/// An owner must exist, so it must have a key and cannot be asked to be absent.
fn check_owner(request: &str, owner: &Lookup) -> Result<(), InvalidArgument> {
    if owner.key.is_empty() {
        return Err(invalid(request, "owner key is empty"));
    }
    check_key(&format!("{request} owner"), owner.key)?;

    if owner.match_seq == Some(0) {
        let reason = format!(
            "owner {:?} with match_seq=0 must not exist, but an owner must exist",
            owner.key
        );
        return Err(invalid(request, &reason));
    }
    Ok(())
}

/// A generated key is `prefix` followed by digits and `_`, so it is reserved
/// only if `prefix` is. `owner`, if any, is checked as the owner of a
/// `PutCascadeKey`. The generated key cannot equal the owner: it ends with
/// the digits of a seq the counter has not produced yet.
fn check_put_sequential(
    prefix: &str,
    sequence_key: &str,
    owner: Option<Lookup>,
) -> Result<(), InvalidArgument> {
    check_key("PutSequential prefix", prefix)?;
    check_key("PutSequential sequence_key", sequence_key)?;
    if let Some(owner) = owner {
        check_owner("PutSequential", &owner)?;
    }
    Ok(())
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

fn invalid(request: &str, reason: &str) -> InvalidArgument {
    let source = AnyError::error(reason);
    InvalidArgument::new(source, request)
}

#[cfg(test)]
mod tests {
    use super::CheckCascade;
    use crate::UpsertKV;
    use crate::kv_transaction;
    use crate::txn_request::EnableCascade;
    use crate::txn_request::FetchIncreaseU64;
    use crate::txn_request::KeyLookup;
    use crate::txn_request::PutCascadeKey;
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
            owner: None,
        }))
    }

    fn put_sequential_owned(owner: Option<KeyLookup>) -> TxnOp {
        op(Request::PutSequential(PutSequential {
            prefix: "log/".to_string(),
            sequence_key: "seq".to_string(),
            value: b("v"),
            expires_at_ms: None,
            ttl_ms: None,
            owner,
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
    fn test_cascade_check_put_sequential_owner() {
        check_both(vec![
            (put_sequential_owned(None), Ok(())),
            (put_sequential_owned(lookup("o", None)), Ok(())),
            (put_sequential_owned(lookup("seq", Some(3))), Ok(())),
            (
                put_sequential_owned(lookup("", None)),
                Err(invalid("PutSequential", "owner key is empty")),
            ),
            (
                put_sequential_owned(lookup("__fd_cascade/1/o", None)),
                Err(reserved(r#"PutSequential owner "__fd_cascade/1/o""#)),
            ),
            (
                put_sequential_owned(lookup("o", Some(0))),
                Err(invalid(
                    "PutSequential",
                    r#"owner "o" with match_seq=0 must not exist, but an owner must exist"#,
                )),
            ),
        ]);
    }

    /// Both forms of a transaction name the same operations as cascade
    /// operations.
    #[test]
    fn test_cascade_is_cascade() {
        let cases = [
            (enable(lookup("o", None)), true),
            (put_cascade(lookup("t", None), lookup("o", None)), true),
            (put_sequential_owned(lookup("o", None)), true),
            (put_sequential_owned(None), false),
            (fetch_add("k"), false),
        ];

        for (op, want) in cases {
            assert_eq!(op.is_cascade(), want, "{op:?}");

            let kv_op = kv_transaction::Operation::from(op.clone());
            assert_eq!(kv_op.is_cascade(), want, "{kv_op:?}");

            let txn = TxnRequest::new(vec![], vec![fetch_add("c"), op.clone()]);
            assert_eq!(txn.has_cascade_operation(), want, "{txn:?}");

            let kv_txn = kv_transaction::Transaction {
                branches: vec![kv_transaction::Branch::else_().then([kv_op])],
            };
            assert_eq!(kv_txn.has_cascade_operation(), want);
        }
    }

    /// The message of the error that `check_cascade()` returns for an invalid
    /// cascade op.
    fn invalid(request: &str, reason: &str) -> String {
        format!("InvalidArgument: {request} source: {reason}")
    }

    fn lookup(key: &str, match_seq: Option<u64>) -> Option<KeyLookup> {
        Some(KeyLookup {
            key: key.to_string(),
            match_seq,
        })
    }

    fn enable(owner: Option<KeyLookup>) -> TxnOp {
        op(Request::EnableCascade(EnableCascade { owner }))
    }

    fn put_cascade(target: Option<KeyLookup>, owner: Option<KeyLookup>) -> TxnOp {
        op(Request::PutCascadeKey(PutCascadeKey {
            target,
            value: b("v"),
            meta: None,
            owner,
        }))
    }

    /// Each case is checked in the legacy form and, if it has every
    /// `KeyLookup`, in the `kv_transaction` form.
    fn check_both(cases: Vec<(TxnOp, Result<(), String>)>) {
        for (op, want) in cases {
            let got = op.check_cascade().map_err(|e| e.to_string());
            assert_eq!(got, want, "op: {op:?}");

            let missing = match &op.request {
                Some(Request::EnableCascade(e)) => e.owner.is_none(),
                Some(Request::PutCascadeKey(p)) => p.target.is_none() || p.owner.is_none(),
                _ => false,
            };
            if missing {
                continue;
            }

            let kv_op = kv_transaction::Operation::from(op);
            let got = kv_op.check_cascade().map_err(|e| e.to_string());
            assert_eq!(got, want, "kv_transaction op: {kv_op:?}");
        }
    }

    #[test]
    fn test_cascade_check_enable_cascade() {
        check_both(vec![
            (enable(lookup("o", None)), Ok(())),
            (enable(lookup("o", Some(3))), Ok(())),
            (
                enable(None),
                Err(invalid("EnableCascade", "owner is missing")),
            ),
            (
                enable(lookup("", None)),
                Err(invalid("EnableCascade", "owner key is empty")),
            ),
            (
                enable(lookup("__fd_cascade/1/o", None)),
                Err(reserved(r#"EnableCascade owner "__fd_cascade/1/o""#)),
            ),
            (
                enable(lookup("o", Some(0))),
                Err(invalid(
                    "EnableCascade",
                    r#"owner "o" with match_seq=0 must not exist, but an owner must exist"#,
                )),
            ),
        ]);
    }

    #[test]
    fn test_cascade_check_put_cascade_key() {
        let put_key = |k: &str, o: &str| put_cascade(lookup(k, None), lookup(o, None));

        check_both(vec![
            (put_key("a/b", "o"), Ok(())),
            (
                put_cascade(lookup("a/b", Some(0)), lookup("o", Some(3))),
                Ok(()),
            ),
            (
                put_cascade(None, lookup("o", None)),
                Err(invalid("PutCascadeKey", "target is missing")),
            ),
            (
                put_cascade(lookup("a/b", None), None),
                Err(invalid("PutCascadeKey", "owner is missing")),
            ),
            (
                put_key("", "o"),
                Err(invalid("PutCascadeKey", "target key is empty")),
            ),
            (
                put_key("a/b", ""),
                Err(invalid("PutCascadeKey", "owner key is empty")),
            ),
            (
                put_key("__fd_cascade/1/a", "o"),
                Err(reserved(r#"PutCascadeKey target "__fd_cascade/1/a""#)),
            ),
            (
                put_key("a/b", "__fd_cascade/1/o"),
                Err(reserved(r#"PutCascadeKey owner "__fd_cascade/1/o""#)),
            ),
            (
                put_key("a/b", "a/b"),
                Err(invalid(
                    "PutCascadeKey",
                    r#"target and owner are the same key "a/b""#,
                )),
            ),
            (
                put_cascade(lookup("a/b", None), lookup("o", Some(0))),
                Err(invalid(
                    "PutCascadeKey",
                    r#"owner "o" with match_seq=0 must not exist, but an owner must exist"#,
                )),
            ),
        ]);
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
            (
                Operation::put_sequential("__fd_cascade", "seq", b("v")),
                Ok(()),
            ),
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
