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

//! The ABI's functions, which [`export_plugins!`](crate::export_plugins)
//! exports under their C names.
//!
//! Every function returning `c_int` returns 0, or a gRPC status code with
//! its message in the caller's buffer, truncated and NUL-terminated. No
//! function unwinds into the caller: a panic returns Internal.
//!
//! # Safety
//!
//! Every function requires that:
//! - strings are NUL-terminated
//! - `err` points to `err_len` writable bytes, or `err_len` is 0
//! - a length pointer, such as `info_len`, points to a `usize` holding the
//!   size of the buffer before it, which points to that many writable bytes
//! - a plugin comes from `init` and has not been closed

use std::{
    collections::BTreeMap,
    ffi::{c_char, c_int, CStr},
    fs::File,
    os::fd::{FromRawFd, OwnedFd, RawFd},
    panic::{catch_unwind, AssertUnwindSafe},
};

use tokio::sync::oneshot;

use super::{
    connections::{Serving, STOP_TIMEOUT},
    Connections, Context, Library, Plugin,
};

/// A plugin, as handed to C.
pub struct ContainerdPlugin(Box<dyn Instance>);

/// A plugin initialized by its [`Factory`](super::Factory), whatever its
/// Rust type.
pub trait Instance: Send + Sync {
    /// The plugin's exports.
    fn exports(&self) -> BTreeMap<String, String>;

    /// Serves the plugin on `conn`.
    fn connect(&self, conn: OwnedFd, target: &str) -> Result<(), tonic::Status>;

    /// Stops the plugin's connections and releases it.
    fn close(self: Box<Self>) -> Result<(), tonic::Status>;
}

/// A plugin with its runtime and connections.
pub(crate) struct Hosted<P> {
    plugin: P,
    runtime: tokio::runtime::Runtime,
    connections: Connections,
}

impl<P: Plugin> Hosted<P> {
    pub(crate) fn init(config: &str) -> Result<Self, tonic::Status> {
        let config: P::Config = serde_json::from_str(config)
            .map_err(|e| tonic::Status::invalid_argument(format!("invalid config: {e}")))?;
        let mut runtime = tokio::runtime::Builder::new_multi_thread();
        runtime
            .enable_all()
            .thread_name("containerd-plugin")
            .on_thread_start(block_sigpipe);
        if P::worker_threads(&config) > 0 {
            runtime.worker_threads(P::worker_threads(&config));
        }
        let runtime = runtime
            .build()
            .map_err(|e| tonic::Status::internal(format!("starting the runtime: {e}")))?;
        let connections = Connections::default();
        let plugin = P::init(
            config,
            Context {
                runtime: runtime.handle().clone(),
                connections: connections.clone(),
            },
        )?;
        Ok(Hosted {
            plugin,
            runtime,
            connections,
        })
    }
}

impl<P: Plugin> Instance for Hosted<P> {
    fn exports(&self) -> BTreeMap<String, String> {
        self.plugin.exports()
    }

    fn connect(&self, conn: OwnedFd, target: &str) -> Result<(), tonic::Status> {
        let served = self.plugin.services(target)?;
        #[cfg(target_vendor = "apple")]
        no_sigpipe(&conn)?;
        let conn = std::os::unix::net::UnixStream::from(conn);
        conn.set_nonblocking(true)
            .map_err(|e| tonic::Status::invalid_argument(format!("connection: {e}")))?;
        let (stop, stopped) = oneshot::channel();
        let target = target.to_string();
        let task = self.runtime.spawn(async move {
            let conn = match tokio::net::UnixStream::from_std(conn) {
                Ok(conn) => conn,
                Err(e) => {
                    log::error!("serving {target:?}: {e}");
                    return;
                }
            };
            if let Err(e) = crate::ttrpc::serve_connection(served.services, conn, async {
                let _ = stopped.await;
            })
            .await
            {
                log::warn!("serving {target:?} failed: {e}");
            }
        });
        self.connections.add(served.group, Serving { stop, task });
        Ok(())
    }

    /// Runs on a thread of its own: blocking on the plugin's runtime, and
    /// shutting it down, fail on a thread which drives a runtime, as a Rust
    /// host's may.
    fn close(self: Box<Self>) -> Result<(), tonic::Status> {
        let Hosted {
            plugin,
            runtime,
            connections,
        } = *self;
        let closing = std::thread::Builder::new()
            .name("containerd-plugin-close".into())
            .spawn(move || {
                let stopped = runtime.block_on(connections.stop_all());
                let closed = plugin.close();
                runtime.shutdown_timeout(STOP_TIMEOUT);
                closed?;
                if !stopped {
                    return Err(tonic::Status::deadline_exceeded(
                        "connections did not stop in time",
                    ));
                }
                Ok(())
            })
            .map_err(|e| tonic::Status::internal(format!("closing: {e}")))?;
        closing
            .join()
            .unwrap_or_else(|_| Err(tonic::Status::internal("closing panicked")))
    }
}

/// Blocks `SIGPIPE` on the calling thread, so a write to a closed pipe or
/// socket fails with `EPIPE`. The Go runtime ends the process on a
/// `SIGPIPE` raised on a thread it did not create.
pub(crate) fn block_sigpipe() {
    use nix::sys::signal::{pthread_sigmask, SigSet, SigmaskHow, Signal};
    let mut set = SigSet::empty();
    set.add(Signal::SIGPIPE);
    if let Err(e) = pthread_sigmask(SigmaskHow::SIG_BLOCK, Some(&set), None) {
        log::error!("blocking SIGPIPE: {e}");
    }
}

/// Keeps writes to `conn` from raising `SIGPIPE`: macOS has no
/// `MSG_NOSIGNAL`.
#[cfg(target_vendor = "apple")]
fn no_sigpipe(conn: &OwnedFd) -> Result<(), tonic::Status> {
    use std::os::fd::AsRawFd;
    let on: nix::libc::c_int = 1;
    // SAFETY: conn is an open descriptor, and on lives for the call.
    let rc = unsafe {
        nix::libc::setsockopt(
            conn.as_raw_fd(),
            nix::libc::SOL_SOCKET,
            nix::libc::SO_NOSIGPIPE,
            (&on as *const nix::libc::c_int).cast(),
            std::mem::size_of_val(&on) as nix::libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(tonic::Status::invalid_argument(format!(
            "connection: {}",
            std::io::Error::last_os_error()
        )));
    }
    Ok(())
}

/// Writes `msg` to the caller's buffer, truncated and NUL-terminated.
///
/// # Safety
/// `err` must point to `err_len` writable bytes, or `err_len` must be 0.
unsafe fn set_error(err: *mut c_char, err_len: usize, msg: &str) {
    if err.is_null() || err_len == 0 {
        return;
    }
    let n = msg.len().min(err_len - 1);
    // SAFETY: the caller guarantees err_len bytes at err.
    unsafe {
        std::ptr::copy_nonoverlapping(msg.as_ptr(), err.cast::<u8>(), n);
        *err.add(n) = 0;
    }
}

/// Reads a NUL-terminated UTF-8 string.
///
/// # Safety
/// `s` must be NULL or point to a NUL-terminated string.
unsafe fn read_str<'a>(s: *const c_char, what: &str) -> Result<&'a str, tonic::Status> {
    if s.is_null() {
        return Err(tonic::Status::invalid_argument(format!("{what} is NULL")));
    }
    // SAFETY: the caller guarantees a NUL-terminated string.
    unsafe { CStr::from_ptr(s) }
        .to_str()
        .map_err(|_| tonic::Status::invalid_argument(format!("{what} is not UTF-8")))
}

/// Writes `value` to the caller's buffer `out` of `*out_len` bytes, setting
/// `*out_len` to its length. When it does not fit, returns OutOfRange and
/// sets `*out_len` to the length needed.
///
/// # Safety
/// `out_len` must point to a `usize`, and `out` to that many writable bytes.
unsafe fn write_out(
    value: &str,
    out: *mut c_char,
    out_len: *mut usize,
    what: &str,
) -> Result<(), tonic::Status> {
    if out_len.is_null() {
        return Err(tonic::Status::invalid_argument(format!(
            "{what} length is NULL"
        )));
    }
    // SAFETY: the caller guarantees out_len points to a usize.
    let capacity = unsafe { *out_len };
    // SAFETY: as above.
    unsafe { *out_len = value.len() };
    if value.len() > capacity || (!value.is_empty() && out.is_null()) {
        return Err(tonic::Status::out_of_range(format!(
            "{what} needs {} bytes",
            value.len()
        )));
    }
    // SAFETY: the caller guarantees capacity bytes at out.
    unsafe { std::ptr::copy_nonoverlapping(value.as_ptr(), out.cast::<u8>(), value.len()) };
    Ok(())
}

/// Takes ownership of a handle the host passed: on Linux and macOS, a file
/// descriptor.
fn take_handle(handle: isize) -> Result<OwnedFd, tonic::Status> {
    let fd = RawFd::try_from(handle)
        .ok()
        .filter(|fd| *fd >= 0)
        .ok_or_else(|| tonic::Status::invalid_argument("the handle is invalid"))?;
    // SAFETY: the host hands the descriptor over.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Runs `f`, turning errors and panics into a status code and a message.
///
/// # Safety
/// As `set_error`.
unsafe fn call(
    err: *mut c_char,
    err_len: usize,
    f: impl FnOnce() -> Result<(), tonic::Status>,
) -> c_int {
    let result = catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|panic| {
        let msg = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".into());
        Err(tonic::Status::internal(format!("panic: {msg}")))
    });
    match result {
        Ok(()) => 0,
        Err(status) => {
            // SAFETY: forwarded from the caller.
            unsafe { set_error(err, err_len, status.message()) };
            match status.code() {
                tonic::Code::Ok => tonic::Code::Unknown as c_int,
                code => code as c_int,
            }
        }
    }
}

/// `containerd_plugin_describe`: writes `{"id", "types", "protocol"}`.
///
/// # Safety
/// See the module.
pub unsafe fn describe(
    library: &Library,
    info: *mut c_char,
    info_len: *mut usize,
    err: *mut c_char,
    err_len: usize,
) -> c_int {
    // SAFETY: forwarded from the caller.
    unsafe {
        call(err, err_len, || {
            let description = serde_json::json!({
                "id": library.id,
                "types": library.plugins.iter().map(|p| p.plugin_type()).collect::<Vec<_>>(),
                "protocol": super::PROTOCOL,
            })
            .to_string();
            write_out(&description, info, info_len, "info")
        })
    }
}

/// `containerd_plugin_log`: sends the library's log to `log`, a pipe the
/// library owns from the call on.
///
/// # Safety
/// See the module.
pub unsafe fn log(log: isize, level: *const c_char, err: *mut c_char, err_len: usize) -> c_int {
    let file = take_handle(log).map(File::from);
    // SAFETY: forwarded from the caller.
    unsafe {
        call(err, err_len, || {
            let file = file?;
            let level = read_str(level, "level")?;
            super::log::set(file, level)
        })
    }
}

/// `containerd_plugin_init`: initializes the plugin of `plugin_type`.
///
/// # Safety
/// See the module.
#[allow(clippy::too_many_arguments)]
pub unsafe fn init(
    library: &Library,
    plugin_type: *const c_char,
    config: *const c_char,
    out: *mut *mut ContainerdPlugin,
    exports: *mut c_char,
    exports_len: *mut usize,
    err: *mut c_char,
    err_len: usize,
) -> c_int {
    // SAFETY: forwarded from the caller.
    unsafe {
        call(err, err_len, || {
            super::log::install_panic_hook();
            if out.is_null() {
                return Err(tonic::Status::invalid_argument("out is NULL"));
            }
            let plugin_type = read_str(plugin_type, "type")?;
            let config = read_str(config, "config")?;
            let factory = library
                .plugins
                .iter()
                .find(|p| p.plugin_type() == plugin_type)
                .ok_or_else(|| {
                    tonic::Status::not_found(format!("the library has no plugin of {plugin_type}"))
                })?;
            let instance = factory.init(config)?;
            let exported = serde_json::to_string(&instance.exports())
                .map_err(|e| tonic::Status::internal(format!("encoding exports: {e}")))?;
            if let Err(e) = write_out(&exported, exports, exports_len, "exports") {
                // Nothing stays initialized.
                if let Err(close) = instance.close() {
                    log::warn!("closing {plugin_type}: {}", close.message());
                }
                return Err(e);
            }
            *out = Box::into_raw(Box::new(ContainerdPlugin(instance)));
            Ok(())
        })
    }
}

/// `containerd_plugin_connect`: serves the plugin on `conn`, a connected
/// stream the library owns from the call on.
///
/// # Safety
/// See the module.
pub unsafe fn connect(
    plugin: *const ContainerdPlugin,
    conn: isize,
    target: *const c_char,
    err: *mut c_char,
    err_len: usize,
) -> c_int {
    let conn = take_handle(conn);
    // SAFETY: forwarded from the caller.
    unsafe {
        call(err, err_len, || {
            let conn = conn?;
            let plugin = plugin
                .as_ref()
                .ok_or_else(|| tonic::Status::invalid_argument("plugin is NULL"))?;
            let target = read_str(target, "target")?;
            plugin.0.connect(conn, target)
        })
    }
}

/// `containerd_plugin_close`: stops the plugin's connections and releases
/// it. The plugin is invalid afterwards, whether or not the call fails.
///
/// # Safety
/// See the module.
pub unsafe fn close(plugin: *mut ContainerdPlugin, err: *mut c_char, err_len: usize) -> c_int {
    // SAFETY: forwarded from the caller.
    unsafe {
        call(err, err_len, || {
            if plugin.is_null() {
                return Err(tonic::Status::invalid_argument("plugin is NULL"));
            }
            // SAFETY: the caller gives the plugin back.
            let plugin = Box::from_raw(plugin);
            plugin.0.close()
        })
    }
}
