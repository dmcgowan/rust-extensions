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
}
