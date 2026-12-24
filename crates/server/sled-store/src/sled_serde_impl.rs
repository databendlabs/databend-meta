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

//! [`SledSerde`] for the storage types that the legacy sled layout stores.
//! Each is the JSON of the type.

use databend_meta_storage_types as st;

use crate::SledSerde;

impl SledSerde for st::SeqV {}

impl SledSerde for st::SeqNum {}

impl SledSerde for st::Entry {}

impl SledSerde for st::Node {}

impl SledSerde for st::ExpireValue {}
