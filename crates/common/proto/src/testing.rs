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

//! Test support for the crates that compile a protobuf schema.
//!
//! Enabled by the `testing` feature; not part of the public API.

use prost::Message;
use prost_types::DescriptorProto;
use prost_types::EnumDescriptorProto;
use prost_types::FileDescriptorSet;

/// Describe every field, enum value and RPC of an encoded
/// `FileDescriptorSet`, as one named line each, sorted by name.
///
/// A line holds what decides the encoding and the generated code: a field's
/// number, label and type, the message or enum it names, its `oneof`, and
/// whether it is a proto3 `optional`; an enum value's number; and an RPC's
/// request and reply, and whether each is a stream. A golden file of these
/// lines pins a schema, including the messages that no golden file of bytes
/// encodes.
pub fn schema_lines(encoded: &[u8]) -> Vec<(String, String)> {
    let set = FileDescriptorSet::decode(encoded).expect("an encoded FileDescriptorSet");

    let mut lines = vec![];
    for file in &set.file {
        let package = file.package();

        for m in &file.message_type {
            message_lines(&mut lines, package, m);
        }
        for e in &file.enum_type {
            enum_lines(&mut lines, package, e);
        }
        for service in &file.service {
            for rpc in &service.method {
                let stream = |yes: bool| if yes { "stream " } else { "" };
                lines.push((
                    format!("{package}.{}/{}", service.name(), rpc.name()),
                    format!(
                        "rpc ({}{}) returns ({}{})",
                        stream(rpc.client_streaming()),
                        rpc.input_type(),
                        stream(rpc.server_streaming()),
                        rpc.output_type()
                    ),
                ));
            }
        }
    }

    lines.sort();
    lines
}

fn message_lines(lines: &mut Vec<(String, String)>, scope: &str, m: &DescriptorProto) {
    let name = format!("{scope}.{}", m.name());

    for f in &m.field {
        let mut line = format!(
            "{} {} {}",
            f.number(),
            f.label().as_str_name(),
            f.r#type().as_str_name()
        );
        if !f.type_name().is_empty() {
            line += &format!(" {}", f.type_name());
        }
        // A proto3 `optional` field is in a `oneof` of its own, which the
        // schema does not name.
        if f.proto3_optional() {
            line += " proto3_optional";
        } else if let Some(i) = f.oneof_index {
            line += &format!(" oneof {}", m.oneof_decl[i as usize].name());
        }
        lines.push((format!("{name}.{}", f.name()), line));
    }

    for nested in &m.nested_type {
        message_lines(lines, &name, nested);
    }
    for e in &m.enum_type {
        enum_lines(lines, &name, e);
    }
}

fn enum_lines(lines: &mut Vec<(String, String)>, scope: &str, e: &EnumDescriptorProto) {
    let name = format!("{scope}.{}", e.name());

    for v in &e.value {
        lines.push((format!("{name}.{}", v.name()), v.number().to_string()));
    }
}
