/*
   Copyright The containerd Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

use std::{env, fs, path::PathBuf};

use ttrpc_codegen::{Codegen, Customize, ProtobufCustomize};

fn main() {
    let includes = &[
        "vendor/github.com/containerd/containerd/api/",
        "vendor/",
        "proto/",
    ];

    let mut config = tonic_prost_build::Config::new();
    // Tab-indented `filters[0]` in proto comments becomes a Markdown code block
    // that rustdoc tries to compile as a doc-test.
    config.disable_comments([
        ".containerd.services.content.v1.ListContentRequest.filters",
        ".containerd.services.content.v1.ListStatusesRequest.filters",
    ]);
    // Content data is passed through without copying.
    config.bytes([
        ".containerd.services.content.v1.ReadContentResponse.data",
        ".containerd.services.content.v1.WriteContentRequest.data",
    ]);

    tonic_prost_build::configure()
        .build_server(true)
        .compile_with_config(config, &["services/content/v1/content.proto"], includes)
        .expect("Failed to generate GRPC bindings");

    tonic_prost_build::configure()
        .build_server(true)
        .compile_protos(&["contentstore/admin/v1/admin.proto"], includes)
        .expect("Failed to generate admin bindings");

    ttrpc(includes);
}

/// Generates the TTRPC bindings: rust-protobuf messages and async services,
/// into `$OUT_DIR/ttrpc`.
fn ttrpc(includes: &[&str]) {
    let out = PathBuf::from(env::var("OUT_DIR").unwrap()).join("ttrpc");
    fs::create_dir_all(&out).unwrap();
    let mut codegen = Codegen::new();
    for include in includes {
        codegen.include(include);
    }
    codegen
        .inputs([
            "vendor/github.com/containerd/containerd/api/services/content/v1/content.proto",
            "proto/contentstore/admin/v1/admin.proto",
        ])
        .rust_protobuf()
        .rust_protobuf_customize(
            ProtobufCustomize::default()
                .gen_mod_rs(false)
                // Content data is passed through without copying.
                .tokio_bytes(true),
        )
        .customize(Customize {
            async_all: true,
            ..Default::default()
        })
        .out_dir(&out)
        .run()
        .expect("Failed to generate TTRPC bindings");

    // include! does not accept inner attributes or doc comments.
    for entry in fs::read_dir(&out).unwrap() {
        let path = entry.unwrap().path();
        let source = fs::read_to_string(&path).unwrap();
        let kept: Vec<&str> = source
            .lines()
            .filter(|l| !l.starts_with("#!") && !l.starts_with("//!"))
            .collect();
        fs::write(&path, kept.join("\n")).unwrap();
    }
}
