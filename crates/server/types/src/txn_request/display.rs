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

//! `Display` of the transaction types, the same text as the protobuf forms
//! print in logs.

use std::fmt;
use std::time::Duration;

use databend_meta_base::flexible_timestamp::flexible_timestamp_to_duration;
use display_more::DisplayOptionExt;
use display_more::DisplaySliceExt;
use display_more::DisplayUnixTimeStampExt;

use super::BooleanExpression;
use super::ConditionalOperation;
use super::EnableCascade;
use super::FetchIncreaseU64;
use super::KeyLookup;
use super::MetaSpec;
use super::PutCascadeKey;
use super::PutSequential;
use super::TxnCondition;
use super::TxnDeleteByPrefixRequest;
use super::TxnDeleteRequest;
use super::TxnGetRequest;
use super::TxnOp;
use super::TxnPutRequest;
use super::TxnRequest;
use super::boolean_expression::CombiningOperator;
use super::txn_condition::ConditionResult;
use super::txn_condition::Target;
use super::txn_op::Request;

impl fmt::Display for TxnRequest {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TxnRequest{{",)?;

        for op in self.operations.iter() {
            write!(f, "{{ {} }}, ", op)?;
        }

        write!(f, "if:{} ", self.condition.display_n(10),)?;
        write!(f, "then:{} ", self.if_then.display_n(10),)?;
        write!(f, "else:{}", self.else_then.display_n(10),)?;

        write!(f, "}}",)
    }
}

impl fmt::Display for ConditionalOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "if:({}) then:{}",
            self.predicate.display(),
            self.operations.display_n(10)
        )
    }
}

impl fmt::Display for BooleanExpression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // An unknown value prints as the default, as the protobuf getter reads it.
        let op = CombiningOperator::try_from(self.operator).unwrap_or_default();
        let op = match op {
            CombiningOperator::And => "AND",
            CombiningOperator::Or => "OR",
        };

        let mut printed = false;

        for expr in self.sub_expressions.iter() {
            if printed {
                write!(f, " {} ", op)?;
            }
            write!(f, "({})", expr)?;
            printed = true;
        }

        for cond in self.conditions.iter() {
            if printed {
                write!(f, " {} ", op)?;
            }
            write!(f, "{}", cond)?;
            printed = true;
        }
        Ok(())
    }
}

impl fmt::Display for TxnCondition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match ConditionResult::try_from(self.expected) {
            Ok(expect) => write!(f, "{} {} {}", self.key, expect, self.target.display()),
            Err(_) => write!(
                f,
                "{} unknown({}) {}",
                self.key,
                self.expected,
                self.target.display()
            ),
        }
    }
}

impl fmt::Display for ConditionResult {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let x = match self {
            ConditionResult::Eq => "==",
            ConditionResult::Gt => ">",
            ConditionResult::Ge => ">=",
            ConditionResult::Lt => "<",
            ConditionResult::Le => "<=",
            ConditionResult::Ne => "!=",
        };
        write!(f, "{}", x)
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Target::Value(_) => write!(f, "value(...)"),
            Target::Seq(seq) => write!(f, "seq({})", seq),
            Target::KeysWithPrefix(n) => write!(f, "keys_with_prefix({})", n),
        }
    }
}

impl fmt::Display for TxnOp {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.request.display())
    }
}

impl fmt::Display for Request {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Get(r) => write!(f, "Get({})", r),
            Self::Put(r) => write!(f, "Put({})", r),
            Self::Delete(r) => write!(f, "Delete({})", r),
            Self::DeleteByPrefix(r) => write!(f, "DeleteByPrefix({})", r),
            Self::FetchIncreaseU64(r) => write!(f, "FetchIncreaseU64({})", r),
            Self::PutSequential(r) => write!(f, "PutSequential({})", r),
            Self::PutCascadeKey(r) => write!(f, "PutCascadeKey({})", r),
            Self::EnableCascade(r) => write!(f, "EnableCascade({})", r),
        }
    }
}

impl fmt::Display for TxnGetRequest {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Get key={}", self.key)
    }
}

impl fmt::Display for TxnPutRequest {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Put key={}", self.key)?;
        if let Some(expire_at) = self.expire_at {
            write!(
                f,
                " expire_at: {}",
                Duration::from_millis(expire_at).display_unix_timestamp()
            )?;
        }
        if let Some(ttl_ms) = self.ttl_ms {
            write!(f, "  ttl: {:?}", Duration::from_millis(ttl_ms))?;
        }
        if let Some(match_seq) = self.match_seq {
            write!(f, " match_seq={}", match_seq)?;
        }
        Ok(())
    }
}

impl fmt::Display for TxnDeleteRequest {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Delete key={}", self.key)
    }
}

impl fmt::Display for TxnDeleteByPrefixRequest {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TxnDeleteByPrefixRequest prefix={}", self.prefix)
    }
}

impl fmt::Display for FetchIncreaseU64 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "FetchIncreaseU64 key={} max_value={} delta={}",
            self.key, self.max_value, self.delta
        )?;
        if let Some(match_seq) = self.match_seq {
            write!(f, " match_seq: {}", match_seq)?;
        }
        Ok(())
    }
}

impl fmt::Display for PutSequential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PutSequential{{ key={}{{next_seq({})}}",
            self.prefix, self.sequence_key
        )?;
        if let Some(expires_at_ms) = self.expires_at_ms {
            write!(
                f,
                ", expires_at_ms: {}",
                Duration::from_millis(expires_at_ms).display_unix_timestamp_short()
            )?;
        }
        if let Some(ttl_ms) = self.ttl_ms {
            write!(f, ", ttl: {:?}", Duration::from_millis(ttl_ms))?;
        }
        if let Some(owner) = &self.owner {
            write!(f, ", owner: {}", owner)?;
        }
        write!(f, " }}")?;
        Ok(())
    }
}

impl fmt::Display for KeyLookup {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.key)?;
        if let Some(match_seq) = self.match_seq {
            write!(f, "(match_seq={})", match_seq)?;
        }
        Ok(())
    }
}

impl fmt::Display for MetaSpec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut sep = "";
        if let Some(expire_at) = self.expire_at {
            let expire_at = flexible_timestamp_to_duration(expire_at);
            write!(f, "expire_at={}", expire_at.display_unix_timestamp_short())?;
            sep = " ";
        }
        if let Some(ttl_ms) = self.ttl_ms {
            write!(f, "{sep}ttl={:?}", Duration::from_millis(ttl_ms))?;
        }
        Ok(())
    }
}

impl fmt::Display for EnableCascade {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "EnableCascade key={}", self.owner.display())
    }
}

impl fmt::Display for PutCascadeKey {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "PutCascadeKey key={} owner={}",
            self.target.display(),
            self.owner.display()
        )?;
        if let Some(meta) = &self.meta {
            write!(f, " {}", meta)?;
        }
        Ok(())
    }
}
