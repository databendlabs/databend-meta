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

use std::env;
use std::path::Path;
use std::path::PathBuf;

fn main() {
    let manifest_dir =
        env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR env variable unset");

    let proto_dir = Path::new(&manifest_dir).join("proto");
    let protos = [
        &Path::new(&proto_dir).join(Path::new("raft.proto")),
        &Path::new(&proto_dir).join(Path::new("log_entry.proto")),
        &Path::new(&proto_dir).join(Path::new("raft_service.proto")),
    ];

    for proto in protos.iter() {
        println!("cargo:rerun-if-changed={}", proto.to_str().unwrap());
    }

    println!("cargo:rerun-if-changed=build.rs");

    let mut config = prost_build::Config::new();
    config.protoc_arg("--experimental_allow_proto3_optional");

    // The golden test of the schema reads it.
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());

    // prost-build derives `Eq` and `Hash` itself for every message whose fields allow it.
    // It declines for a message that holds a `repeated` message field, directly or through
    // another message, so those messages still list `Eq` below. Listing `Eq` on any other
    // message collides with the derive prost-build already emits.
    tonic_prost_build::configure()
        .file_descriptor_set_path(out_dir.join("raft_descriptor.bin"))
        .type_attribute("RaftLogTxnRequest", "#[derive(Eq)]")
        .type_attribute("RaftLogKvTransactionRequest", "#[derive(Eq)]")
        .type_attribute("RaftLogConditionalOperation", "#[derive(Eq)]")
        .type_attribute("RaftLogBooleanExpression", "#[derive(Eq)]")
        .type_attribute("LogEntry", "#[derive(Eq)]")
        .type_attribute("LogEntry.cmd", "#[derive(Eq)]")
        .type_attribute("Membership", "#[derive(Eq)]")
        .type_attribute("AppendRequest", "#[derive(Eq)]")
        .compile_with_config(config, &protos, &[&proto_dir])
        .unwrap();
}
