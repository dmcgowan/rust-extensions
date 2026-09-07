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

//! Shim socket addresses.

/// Returns the address in the form ttrpc-rust's transport expects.
///
/// containerd treats any address that does not begin with `unix://` as an
/// abstract socket, and forms the abstract name by prepending a NUL to the
/// *whole* address string, `@` included. ttrpc-rust instead strips a leading
/// `@` before handing the remainder to
/// [`std::os::linux::net::SocketAddrExt::from_abstract_name`], which prepends
/// the NUL itself.
///
/// The two therefore disagree by one `@`: for the containerd address `@foo`,
/// containerd binds the abstract name `@foo` while ttrpc-rust would connect to
/// `foo`. Adding a leading `@` cancels the one ttrpc-rust strips.
///
/// Filesystem addresses, which is what every in-tree shim uses, pass through
/// unchanged.
pub(crate) fn to_ttrpc_address(address: &str) -> String {
    if address.starts_with("unix://") {
        address.to_string()
    } else {
        format!("@{address}")
    }
}

/// Splits the `<protocol>+<address>` form containerd keeps in memory and
/// records for sandbox shims, e.g. `ttrpc+unix:///run/containerd/s/abc`.
///
/// Returns `None` if the value carries no protocol prefix.
pub fn split_protocol(value: &str) -> Option<(&str, &str)> {
    value.split_once('+')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filesystem_addresses_pass_through() {
        assert_eq!(
            to_ttrpc_address("unix:///run/containerd/s/abc"),
            "unix:///run/containerd/s/abc"
        );
    }

    #[test]
    fn abstract_addresses_keep_their_at_sign() {
        // containerd binds the abstract name "@foo" (NUL + "@foo"). ttrpc-rust
        // strips one leading '@', so it must be given "@@foo" to arrive at the
        // same name.
        assert_eq!(to_ttrpc_address("@foo"), "@@foo");
        // An address with no scheme and no '@' is abstract too.
        assert_eq!(to_ttrpc_address("foo"), "@foo");
    }

    #[test]
    fn splits_protocol_prefix() {
        assert_eq!(
            split_protocol("ttrpc+unix:///run/containerd/s/abc"),
            Some(("ttrpc", "unix:///run/containerd/s/abc"))
        );
        assert_eq!(split_protocol("unix:///run/containerd/s/abc"), None);
    }
}
