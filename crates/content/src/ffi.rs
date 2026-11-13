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

//! The C interface of the shared library, `libcontainerd_content.so`, built
//! with `cargo rustc -p containerd-content --profile ffi --lib --crate-type
//! cdylib`: the ABI of `docs/plugin-abi.md`, for a library whose one plugin
//! is the content store, `io.containerd.content.v1.shared`.
//!
//! The library must be built with `panic = "unwind"`, as the `ffi` profile
//! does, so panics are caught and returned as errors; under `panic =
//! "abort"` a panic ends the process.

crate::export_plugins!("shared", [crate::library::ContentPlugin]);
