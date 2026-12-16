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

//! Key-range, value-conversion and wall-clock helpers for the state machine.

use std::time::Duration;
use std::time::SystemTime;

use seq_marked::SeqMarked;
use state_machine_api::MetaValue;
use state_machine_api::SeqV;
use state_machine_api::UserKey;

/// Return the right bound of the prefix, so that `p..right` will cover all strings with prefix `p`.
///
/// Return `None` when no right bound is needed, because every string not less than `p` starts
/// with `p`: `p` is empty or consists only of `U+10FFFF`, the greatest char. A caller then scans
/// `p..`.
pub fn prefix_right_bound(p: &str) -> Option<String> {
    let mut chars = p.chars().collect::<Vec<_>>();

    // Start from the end of the character list and look for the first character that is not \u{10FFFF}
    for i in (0..chars.len()).rev() {
        let code = chars[i] as u32;
        if code != 0x10FFFF {
            // Replace the char with the next char. U+D800..=U+DFFF are UTF-16 surrogates, which
            // are not chars, so the char after U+D7FF is U+E000. Keys compare by their UTF-8
            // bytes, which sort like code points, so every string with prefix "a\u{D7FF}" sorts
            // below "a\u{E000}".
            //
            // `char::from_u32(0xD800)` is `None`, and a `None` here would make a caller scan all
            // keys from `p` on: a `DeleteByPrefix` of "a\u{D7FF}" would delete "a\u{E000}" and
            // "b" as well.
            let next_code = if code == 0xD7FF { 0xE000 } else { code + 1 };
            chars[i] = char::from_u32(next_code).expect(
                "every char other than U+D7FF and U+10FFFF is followed by the next code point",
            );
            // Remove all characters after the incremented one
            chars.truncate(i + 1);
            return Some(chars.iter().collect());
        }
    }

    // If all characters are \u{10FFFF} or the string is empty, return None
    None
}

/// Convert internal data format [`SeqMarked<T>`] containing tombstone to a public API format [`SeqV`] without tombstone.
///
/// A tombstone is converted to None.
pub fn seq_marked_to_seqv(k: UserKey, marked: SeqMarked<MetaValue>) -> Option<(String, SeqV)> {
    let seqv = Into::<Option<SeqV>>::into(marked);
    seqv.map(|x| (k.to_string(), x))
}

pub(crate) fn since_epoch_millis() -> u64 {
    since_epoch().as_millis() as u64
}

pub(crate) fn since_epoch() -> Duration {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::prefix_right_bound;

    #[test]
    fn test_prefix_right_bound_last_unicode() {
        // Test with the highest possible Unicode character
        assert_eq!(prefix_right_bound("\u{10FFFF}"), None);
        assert_eq!(prefix_right_bound("\u{10FFFF}\u{10FFFF}"), None);
        assert_eq!(prefix_right_bound("a\u{10FFFF}"), Some(s("b")));
        assert_eq!(prefix_right_bound("a\u{10FFFF}\u{10FFFF}"), Some(s("b")));
        assert_eq!(prefix_right_bound("aa\u{10FFFF}"), Some(s("ab")));
        assert_eq!(prefix_right_bound("aa\u{10FFFF}\u{10FFFF}"), Some(s("ab")));
        assert_eq!(
            prefix_right_bound("aa\u{10FFFF}\u{10FFFF}\u{10FFFF}"),
            Some(s("ab"))
        );
    }

    #[test]
    fn test_next_string() {
        assert_eq!(Some(s("b")), prefix_right_bound("a"));
        assert_eq!(Some(s("{")), prefix_right_bound("z"));
        assert_eq!(Some(s("foo0")), prefix_right_bound("foo/"));
        assert_eq!(Some(s("foo💰")), prefix_right_bound("foo💯"));
    }

    #[test]
    fn test_prefix_right_bound_basic() {
        // Basic functionality test
        assert_eq!(prefix_right_bound("abc"), Some(s("abd"))); // typos:disable-line
    }

    #[test]
    fn test_prefix_right_bound_empty() {
        // Test with an empty string
        assert_eq!(prefix_right_bound(""), None);
    }

    #[test]
    fn test_prefix_right_bound_unicode() {
        // Test with Unicode characters
        assert_eq!(prefix_right_bound("😀"), Some(s("😁")));
    }

    #[test]
    fn test_prefix_right_bound_increment() {
        // Test the boundary condition where the last character increments to the next logical Unicode character
        assert_eq!(prefix_right_bound("a"), Some(s("b")));
        assert_eq!(prefix_right_bound("z"), Some(s("{"))); // Note: 'z' + 1 = '{' in ASCII
    }

    #[test]
    fn test_prefix_right_bound_non_ascii() {
        // Test with non-ASCII characters
        assert_eq!(prefix_right_bound("ñ"), Some(s("\u{00f2}")));
    }

    #[test]
    fn test_prefix_right_bound_complex_string() {
        // Test with strings that require more complex boundary adjustments
        assert_eq!(prefix_right_bound("hello!"), Some(s("hello\"")));
    }

    #[test]
    fn test_prefix_right_bound_surrogate_boundary() {
        // U+D800..=U+DFFF are UTF-16 surrogates, which are not chars: the char after U+D7FF is
        // U+E000.
        assert_eq!(prefix_right_bound("\u{D7FF}"), Some(s("\u{E000}")));
        assert_eq!(prefix_right_bound("a\u{D7FF}"), Some(s("a\u{E000}")));
        assert_eq!(
            prefix_right_bound("a\u{D7FF}\u{10FFFF}"),
            Some(s("a\u{E000}"))
        );
        assert_eq!(prefix_right_bound("\u{D7FE}"), Some(s("\u{D7FF}")));
        assert_eq!(prefix_right_bound("\u{E000}"), Some(s("\u{E001}")));
    }

    fn s(s: impl ToString) -> String {
        s.to_string()
    }

    mod proptests {
        use proptest::prelude::*;

        use super::prefix_right_bound;

        fn boundary_char() -> impl Strategy<Value = char> {
            prop_oneof![
                Just('\0'),
                Just('/'),
                Just('a'),
                Just('z'),
                Just('\u{007F}'),
                Just('\u{0080}'),
                Just('\u{D7FE}'),
                Just('\u{D7FF}'),
                Just('\u{E000}'),
                Just('\u{E001}'),
                Just('\u{FFFF}'),
                Just('😀'),
                Just('\u{10FFFE}'),
                Just('\u{10FFFF}'),
                any::<char>(),
            ]
        }

        fn boundary_string() -> impl Strategy<Value = String> {
            prop::collection::vec(boundary_char(), 0..=8).prop_map(|cs| cs.into_iter().collect())
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// Exactness theorem: for every UTF-8 prefix `p` and key `k`,
            /// `k.starts_with(&p)` iff `k` lies in `[p, prefix_right_bound(&p))`.
            #[test]
            fn prop_prefix_right_bound_exactness(
                p in boundary_string(),
                k in boundary_string(),
            ) {
                let in_range = match prefix_right_bound(&p) {
                    Some(right) => {
                        prop_assert!(p < right, "right bound must strictly exceed prefix");
                        k.as_str() >= p.as_str() && k.as_str() < right.as_str()
                    }
                    None => k.as_str() >= p.as_str(),
                };
                prop_assert_eq!(in_range, k.starts_with(&p));
            }
        }
    }
}
