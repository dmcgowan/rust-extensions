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

//! containerd plugins served from a shared library, through the C ABI of
//! `docs/plugin-abi.md`.
//!
//! A plugin implements [`Plugin`] for one containerd plugin type, and
//! [`export_plugins!`](crate::export_plugins) exports the ABI's functions for
//! a library of such plugins. This module owns what every library shares:
//! the C functions, errors and panics, each plugin's runtime and
//! connections, and the log. It knows nothing of the plugins it serves.

pub mod abi;
mod connections;
pub mod log;

use std::{collections::BTreeMap, collections::HashMap, marker::PhantomData};

pub use connections::Connections;

/// The ABI version this module implements.
pub const ABI_VERSION: u32 = 1;

/// The protocol of every connection, as `describe` reports it.
pub const PROTOCOL: &str = "ttrpc";

/// The TTRPC services of a connection, by name.
pub type Services = HashMap<String, ::ttrpc::r#async::Service>;

/// What a plugin serves on one connection.
pub struct Served {
    /// The services of the connection.
    pub services: Services,
    /// The group of the connection: [`Connections::stop`] stops every
    /// connection of a group, such as those to a target the plugin stops
    /// serving.
    pub group: u64,
}

/// What a plugin is given when it is initialized.
pub struct Context {
    /// The plugin's runtime, which serves its connections.
    pub runtime: tokio::runtime::Handle,
    /// The plugin's connections.
    pub connections: Connections,
}

/// A plugin of one containerd plugin type, provided by a shared library.
pub trait Plugin: Send + Sync + Sized + 'static {
    /// The plugin's configuration: `root`, `state` and its options. A key
    /// it does not define must fail to deserialize.
    type Config: serde::de::DeserializeOwned;

    /// The containerd plugin type, such as `io.containerd.content.v1`.
    const TYPE: &'static str;

    /// The number of threads of the plugin's runtime, 0 for one per CPU.
    fn worker_threads(_config: &Self::Config) -> usize {
        0
    }

    /// Initializes a plugin.
    fn init(config: Self::Config, context: Context) -> Result<Self, tonic::Status>;

    /// The plugin's exports.
    fn exports(&self) -> BTreeMap<String, String>;

    /// The services of one connection to `target`.
    fn services(&self, target: &str) -> Result<Served, tonic::Status>;

    /// Releases the plugin's state, after its connections have ended.
    fn close(self) -> Result<(), tonic::Status>;
}

/// The plugins of a shared library, all with one ID.
pub struct Library {
    pub(crate) id: &'static str,
    pub(crate) plugins: &'static [&'static dyn Factory],
}

impl Library {
    /// A library of `plugins`, one for each type, with the ID `id`.
    pub const fn new(id: &'static str, plugins: &'static [&'static dyn Factory]) -> Self {
        Library { id, plugins }
    }
}

/// Initializes the plugin of one type, whatever its Rust type.
pub trait Factory: Sync {
    /// The containerd plugin type.
    fn plugin_type(&self) -> &'static str;

    /// Initializes a plugin from its configuration, a JSON object.
    fn init(&self, config: &str) -> Result<Box<dyn abi::Instance>, tonic::Status>;
}

/// The [`Factory`] of the plugin `P`.
pub struct Of<P>(PhantomData<fn() -> P>);

impl<P> Of<P> {
    /// The factory, for [`Library::new`].
    pub const NEW: Self = Of(PhantomData);
}

impl<P: Plugin> Factory for Of<P> {
    fn plugin_type(&self) -> &'static str {
        P::TYPE
    }

    fn init(&self, config: &str) -> Result<Box<dyn abi::Instance>, tonic::Status> {
        abi::Hosted::<P>::init(config).map(|h| Box::new(h) as Box<dyn abi::Instance>)
    }
}

/// Exports the C functions of the ABI for a library whose plugins have the
/// ID `$id`, one for each listed [`Plugin`]:
///
/// ```ignore
/// containerd_content::export_plugins!("shared", [ContentPlugin]);
/// ```
///
/// A library invokes it once: the functions have fixed names.
#[macro_export]
macro_rules! export_plugins {
    ($id:expr, [$($plugin:ty),+ $(,)?]) => {
        static __CONTAINERD_PLUGINS: $crate::plugin::Library = $crate::plugin::Library::new(
            $id,
            &[$(&$crate::plugin::Of::<$plugin>::NEW),+],
        );

        /// Returns the ABI version the library implements.
        #[unsafe(no_mangle)]
        pub extern "C" fn containerd_plugin_abi() -> u32 {
            $crate::plugin::ABI_VERSION
        }

        /// # Safety
        /// As `containerd_content::plugin::abi::describe`.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn containerd_plugin_describe(
            info: *mut ::std::ffi::c_char,
            info_len: *mut usize,
            err: *mut ::std::ffi::c_char,
            err_len: usize,
        ) -> ::std::ffi::c_int {
            unsafe { $crate::plugin::abi::describe(&__CONTAINERD_PLUGINS, info, info_len, err, err_len) }
        }

        /// # Safety
        /// As `containerd_content::plugin::abi::log`.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn containerd_plugin_log(
            log: isize,
            level: *const ::std::ffi::c_char,
            err: *mut ::std::ffi::c_char,
            err_len: usize,
        ) -> ::std::ffi::c_int {
            unsafe { $crate::plugin::abi::log(log, level, err, err_len) }
        }

        /// # Safety
        /// As `containerd_content::plugin::abi::init`.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn containerd_plugin_init(
            plugin_type: *const ::std::ffi::c_char,
            config: *const ::std::ffi::c_char,
            out: *mut *mut $crate::plugin::abi::ContainerdPlugin,
            exports: *mut ::std::ffi::c_char,
            exports_len: *mut usize,
            err: *mut ::std::ffi::c_char,
            err_len: usize,
        ) -> ::std::ffi::c_int {
            unsafe {
                $crate::plugin::abi::init(
                    &__CONTAINERD_PLUGINS,
                    plugin_type,
                    config,
                    out,
                    exports,
                    exports_len,
                    err,
                    err_len,
                )
            }
        }

        /// # Safety
        /// As `containerd_content::plugin::abi::connect`.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn containerd_plugin_connect(
            plugin: *const $crate::plugin::abi::ContainerdPlugin,
            conn: isize,
            target: *const ::std::ffi::c_char,
            err: *mut ::std::ffi::c_char,
            err_len: usize,
        ) -> ::std::ffi::c_int {
            unsafe { $crate::plugin::abi::connect(plugin, conn, target, err, err_len) }
        }

        /// # Safety
        /// As `containerd_content::plugin::abi::close`.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn containerd_plugin_close(
            plugin: *mut $crate::plugin::abi::ContainerdPlugin,
            err: *mut ::std::ffi::c_char,
            err_len: usize,
        ) -> ::std::ffi::c_int {
            unsafe { $crate::plugin::abi::close(plugin, err, err_len) }
        }
    };
}
