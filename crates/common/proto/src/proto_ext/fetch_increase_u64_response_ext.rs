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

use std::fmt;

use crate::protobuf as pb;

impl pb::FetchIncreaseU64Response {
    pub fn delta(&self) -> u64 {
        self.after.saturating_sub(self.before)
    }
}

impl fmt::Display for pb::FetchIncreaseU64Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "FetchIncreaseU64Response{{ key={} before=(seq={} {}), after=(seq={} {}), delta={} }}",
            self.key,
            self.before_seq,
            self.before,
            self.after_seq,
            self.after,
            self.delta()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resp(
        before_seq: u64,
        before: u64,
        after_seq: u64,
        after: u64,
    ) -> pb::FetchIncreaseU64Response {
        pb::FetchIncreaseU64Response {
            key: "k1".to_string(),
            before_seq,
            before,
            after_seq,
            after,
        }
    }

    #[test]
    fn test_fetch_increase_u64_response() {
        assert_eq!(resp(10, 100, 20, 200).delta(), 100);
    }

    #[test]
    fn test_display_fetch_increase_u64_response() {
        assert_eq!(
            resp(1, 3, 2, 4).to_string(),
            "FetchIncreaseU64Response{ key=k1 before=(seq=1 3), after=(seq=2 4), delta=1 }"
        );
    }
}
