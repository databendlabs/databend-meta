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

mod test_seq_num {
    use databend_meta_client_types::SeqNum;

    #[test]
    fn test_display() {
        assert_eq!(SeqNum(0).to_string(), "0");
        assert_eq!(SeqNum(42).to_string(), "42");
    }

    #[test]
    fn test_add() {
        assert_eq!((SeqNum(3) + 5).0, 8);
        assert_eq!((SeqNum(0) + 0).0, 0);
    }

    #[test]
    fn test_into_u64() {
        let v: u64 = SeqNum(99).into();
        assert_eq!(v, 99);
    }

    #[test]
    fn test_default() {
        assert_eq!(SeqNum::default().0, 0);
    }
}
