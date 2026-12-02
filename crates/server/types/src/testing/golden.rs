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

//! Golden files that freeze an encoding.
//!
//! A golden file holds one line per case, `<name>: <encoded>`. [`check`]
//! encodes every case and compares the text with the file, which catches an
//! encoder change. It then decodes each value the file holds and encodes it
//! again, which must give the same text: this catches a decoder that can no
//! longer read what an earlier build wrote.
//!
//! The expected text changes only when the encoding is meant to change. After
//! such a change, rewrite the files by running the tests with
//! `UPDATE_GOLDEN=1`, and review the diff of the golden files.

use std::fmt::Write;
use std::fs;
use std::path::Path;

/// Set this environment variable to rewrite golden files instead of checking them.
pub const UPDATE_ENV: &str = "UPDATE_GOLDEN";

/// Check `cases` against the golden file at `path`.
///
/// `encode` must return a single line. `decode` parses what `encode` returned.
pub fn check<T>(
    path: impl AsRef<Path>,
    cases: &[(String, T)],
    encode: impl Fn(&T) -> String,
    decode: impl Fn(&str) -> Result<T, String>,
) {
    let path = path.as_ref();

    let mut got = String::new();
    for (name, value) in cases {
        let encoded = encode(value);
        assert!(
            !encoded.contains('\n'),
            "{}: case {name}: encoded value spans more than one line",
            path.display()
        );
        writeln!(got, "{name}: {encoded}").unwrap();
    }

    if std::env::var_os(UPDATE_ENV).is_some() {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir).unwrap();
        }
        fs::write(path, &got).unwrap();
    }

    let want = fs::read_to_string(path).unwrap_or_else(|e| {
        panic!(
            "{}: {e}; run with {UPDATE_ENV}=1 to create it",
            path.display()
        )
    });

    if want != got {
        panic!(
            "{}: the encoding changed. If the change is intended, rerun with {UPDATE_ENV}=1 \
             and review the golden file diff.\n{}",
            path.display(),
            line_diff(&want, &got)
        );
    }

    for line in want.lines() {
        let (name, encoded) = line
            .split_once(": ")
            .unwrap_or_else(|| panic!("{}: malformed line: {line}", path.display()));

        let decoded = decode(encoded)
            .unwrap_or_else(|e| panic!("{}: case {name}: decode: {e}", path.display()));

        assert_eq!(
            encode(&decoded),
            encoded,
            "{}: case {name}: decoding then encoding changes the value",
            path.display()
        );
    }
}

/// The lines that differ, as `-` for the golden file and `+` for the new encoding.
fn line_diff(want: &str, got: &str) -> String {
    let want: Vec<&str> = want.lines().collect();
    let got: Vec<&str> = got.lines().collect();

    let mut out = String::new();
    for i in 0..want.len().max(got.len()) {
        let w = want.get(i);
        let g = got.get(i);
        if w == g {
            continue;
        }
        if let Some(w) = w {
            writeln!(out, "- {w}").unwrap();
        }
        if let Some(g) = g {
            writeln!(out, "+ {g}").unwrap();
        }
    }
    out
}

/// Lowercase hex of `bytes`, for binary encodings.
pub fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(s, "{b:02x}").unwrap();
    }
    s
}

/// Parse what [`to_hex`] returned.
pub fn from_hex(s: &str) -> Result<Vec<u8>, String> {
    if !s.len().is_multiple_of(2) {
        return Err(format!("odd number of hex digits: {}", s.len()));
    }

    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(|e| format!("at {i}: {e}")))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hex_round_trip() {
        assert_eq!(to_hex(&[0x00, 0x0f, 0xa0, 0xff]), "000fa0ff");
        assert_eq!(from_hex("000fa0ff"), Ok(vec![0x00, 0x0f, 0xa0, 0xff]));
        assert!(from_hex("abc").is_err());
        assert!(from_hex("zz").is_err());
    }

    #[test]
    fn test_line_diff() {
        assert_eq!(line_diff("a\nb\n", "a\nc\nd\n"), "- b\n+ c\n+ d\n");
    }
}
