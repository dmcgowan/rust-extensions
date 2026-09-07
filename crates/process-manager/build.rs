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

//! Generates this crate's own bootstrap extension types.
//!
//! These are not upstream containerd protocols, which is why they are compiled
//! from this crate's own `proto/` rather than from a vendored copy.

fn main() {
    println!("cargo:rerun-if-changed=proto");

    protobuf_codegen::Codegen::new()
        .pure()
        .include("proto")
        .input("proto/containerd/process/v1/process.proto")
        .cargo_out_dir("process_proto")
        .run_from_script();
}
