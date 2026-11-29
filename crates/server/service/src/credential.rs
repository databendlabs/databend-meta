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

//! Comparing a credential a caller presented with a configured one.

use databend_meta_raft_config::Secret;
use sha2::Digest;
use sha2::Sha256;
use subtle::ConstantTimeEq;

/// Whether `presented` is the value of `expected`.
///
/// Both sides are hashed first, so the comparison runs in constant time over
/// two digests of the same length: how long it takes reveals neither where the
/// two values differ nor how long the expected one is.
pub(crate) fn secret_matches(presented: &[u8], expected: &Secret) -> bool {
    let presented = Sha256::digest(presented);
    let expected = Sha256::digest(expected.expose().as_bytes());
    bool::from(presented.ct_eq(&expected))
}

#[cfg(test)]
mod tests {
    use databend_meta_raft_config::Secret;

    use crate::credential::secret_matches;

    #[test]
    fn test_secret_matches_only_the_exact_value() {
        let expected = Secret::new("s3cr3t");

        assert!(secret_matches(b"s3cr3t", &expected));

        for presented in [&b"s3cr3"[..], b"s3cr3tt", b"S3CR3T", b""] {
            assert!(!secret_matches(presented, &expected), "{:?}", presented);
        }
    }
}
