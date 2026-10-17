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
