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

//! Storage layout of cascade links.
//!
//! A cascade is a group of target keys that are deleted together with their
//! owner key. The server records every target with a link key under
//! [`CASCADE_PREFIX`], and only the server writes or deletes these keys.

/// The key prefix reserved for cascade links.
pub const CASCADE_PREFIX: &str = "__fd_cascade/";

/// Returns the key prefix of all links of one cascade: `__fd_cascade/<cascade_id>/`.
///
/// The id is in canonical decimal, and the trailing slash keeps the prefix of
/// id `1` from matching the links of id `12`.
pub fn cascade_prefix(cascade_id: u64) -> String {
    format!("{CASCADE_PREFIX}{cascade_id}/")
}

/// Returns the link key that records `target_key` in a cascade:
/// `__fd_cascade/<cascade_id>/<target_key>`.
///
/// `target_key` is appended unchanged, slashes included.
pub fn link_key(cascade_id: u64, target_key: &str) -> String {
    let prefix = cascade_prefix(cascade_id);
    format!("{prefix}{target_key}")
}

#[cfg(test)]
mod tests {
    use super::cascade_prefix;
    use super::link_key;

    #[test]
    fn test_cascade_link_key_keeps_target() {
        let key = link_key(812, "a/b//c ");
        assert_eq!(key, "__fd_cascade/812/a/b//c ");
    }

    #[test]
    fn test_cascade_prefix_boundary() {
        let prefix = cascade_prefix(1);
        assert_eq!(prefix, "__fd_cascade/1/");

        let key_of_1 = link_key(1, "2/a");
        assert!(key_of_1.starts_with(&prefix));

        let key_of_12 = link_key(12, "a");
        assert!(!key_of_12.starts_with(&prefix));
    }
}
