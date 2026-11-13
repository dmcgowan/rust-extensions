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

//! Drives the ABI's functions with a library of test plugins: two types
//! sharing state, and one which panics.

#![cfg(unix)]

use std::{
    collections::{BTreeMap, HashMap},
    ffi::{c_char, CString},
    os::fd::IntoRawFd,
    ptr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

use containerd_content::{
    plugin::{
        abi::{self, ContainerdPlugin},
        Connections, Context, Library, Of, Plugin, Served,
    },
    ttrpc::api::{content::InfoRequest, content_ttrpc::ContentClient},
};
use serde::Deserialize;
use ttrpc::{context, r#async::Client};

/// State the library's two plugins share: created at the first init and
/// dropped at the last close.
struct Shared;

static SHARED: Mutex<(usize, Option<Arc<Shared>>)> = Mutex::new((0, None));
static CREATED: AtomicUsize = AtomicUsize::new(0);
static DROPPED: AtomicUsize = AtomicUsize::new(0);

impl Drop for Shared {
    fn drop(&mut self) {
        DROPPED.fetch_add(1, Ordering::SeqCst);
    }
}

fn acquire() -> Arc<Shared> {
    let mut shared = SHARED.lock().unwrap();
    shared.0 += 1;
    shared
        .1
        .get_or_insert_with(|| {
            CREATED.fetch_add(1, Ordering::SeqCst);
            Arc::new(Shared)
        })
        .clone()
}

fn release() {
    let mut shared = SHARED.lock().unwrap();
    shared.0 -= 1;
    if shared.0 == 0 {
        shared.1 = None;
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TestConfig {
    #[allow(dead_code)]
    root: String,
    #[serde(default)]
    #[allow(dead_code)]
    state: Option<String>,
}

/// A plugin of one of the library's two types. Its connections to target
/// "stoppable" form group 1.
struct Typed<const B: bool> {
    _shared: Arc<Shared>,
    connections: Connections,
}

/// The connections of the last plugin initialized, for tests to stop.
static LAST_CONNECTIONS: Mutex<Option<Connections>> = Mutex::new(None);

impl<const B: bool> Plugin for Typed<B> {
    type Config = TestConfig;

    const TYPE: &'static str = if B { "test.b.v1" } else { "test.a.v1" };

    fn worker_threads(_config: &TestConfig) -> usize {
        1
    }

    fn init(_config: TestConfig, context: Context) -> Result<Self, tonic::Status> {
        *LAST_CONNECTIONS.lock().unwrap() = Some(context.connections.clone());
        Ok(Typed {
            _shared: acquire(),
            connections: context.connections,
        })
    }

    fn exports(&self) -> BTreeMap<String, String> {
        BTreeMap::from([("type".into(), Self::TYPE.into())])
    }

    fn services(&self, target: &str) -> Result<Served, tonic::Status> {
        let _ = &self.connections;
        match target {
            "" => Ok(Served {
                services: HashMap::new(),
                group: 0,
            }),
            "stoppable" => Ok(Served {
                services: HashMap::new(),
                group: 1,
            }),
            "panic" => panic!("services of {target:?}"),
            _ => Err(tonic::Status::not_found(format!("no target {target:?}"))),
        }
    }

    fn close(self) -> Result<(), tonic::Status> {
        drop(self._shared);
        release();
        Ok(())
    }
}

/// A plugin whose init panics.
struct Panics;

impl Plugin for Panics {
    type Config = TestConfig;

    const TYPE: &'static str = "test.panics.v1";

    fn init(_config: TestConfig, _context: Context) -> Result<Self, tonic::Status> {
        panic!("init of {}", Self::TYPE)
    }

    fn exports(&self) -> BTreeMap<String, String> {
        BTreeMap::new()
    }

    fn services(&self, _target: &str) -> Result<Served, tonic::Status> {
        unreachable!()
    }

    fn close(self) -> Result<(), tonic::Status> {
        Ok(())
    }
}

static LIBRARY: Library = Library::new(
    "test",
    &[
        &Of::<Typed<false>>::NEW,
        &Of::<Typed<true>>::NEW,
        &Of::<Panics>::NEW,
    ],
);

/// Serializes the tests which count the shared state.
static SERIAL: Mutex<()> = Mutex::new(());

const INVALID_ARGUMENT: i32 = 3;
const NOT_FOUND: i32 = 5;
const INTERNAL: i32 = 13;

fn message(err: &[c_char]) -> String {
    unsafe { std::ffi::CStr::from_ptr(err.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

struct TestPlugin(*mut ContainerdPlugin);

unsafe impl Send for TestPlugin {}

fn init(plugin_type: &str) -> Result<(TestPlugin, serde_json::Value), (i32, String)> {
    let plugin_type = CString::new(plugin_type).unwrap();
    let config = CString::new(r#"{"root": "/nonexistent", "state": "/nonexistent"}"#).unwrap();
    let mut out = ptr::null_mut();
    let mut exports = [0 as c_char; 256];
    let mut len = exports.len();
    let mut err = [0 as c_char; 256];
    let rc = unsafe {
        abi::init(
            &LIBRARY,
            plugin_type.as_ptr(),
            config.as_ptr(),
            &mut out,
            exports.as_mut_ptr(),
            &mut len,
            err.as_mut_ptr(),
            err.len(),
        )
    };
    if rc != 0 {
        return Err((rc, message(&err)));
    }
    let exports: Vec<u8> = exports[..len].iter().map(|c| *c as u8).collect();
    Ok((TestPlugin(out), serde_json::from_slice(&exports).unwrap()))
}

fn connect(plugin: &TestPlugin, target: &str) -> Result<Client, (i32, String)> {
    let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    let target = CString::new(target).unwrap();
    let mut err = [0 as c_char; 256];
    let rc = unsafe {
        abi::connect(
            plugin.0,
            theirs.into_raw_fd() as isize,
            target.as_ptr(),
            err.as_mut_ptr(),
            err.len(),
        )
    };
    if rc != 0 {
        return Err((rc, message(&err)));
    }
    ours.set_nonblocking(true).unwrap();
    let ours = tokio::net::UnixStream::from_std(ours).unwrap();
    Ok(Client::new(ttrpc::r#async::transport::Socket::new(ours)))
}

fn close(plugin: TestPlugin) {
    let mut err = [0 as c_char; 256];
    let rc = unsafe { abi::close(plugin.0, err.as_mut_ptr(), err.len()) };
    assert_eq!(rc, 0, "close: {}", message(&err));
}

/// Whether the connection is still served: a call to a service it does not
/// serve gets a status back, and a closed connection gets none.
async fn served(client: &Client) -> bool {
    let err = ContentClient::new(client.clone())
        .info(context::with_timeout(0), &InfoRequest::new())
        .await
        .unwrap_err();
    matches!(err, ttrpc::Error::RpcStatus(_))
}

#[test]
fn describes_every_type() {
    let mut info = [0 as c_char; 256];
    let mut len = info.len();
    let rc = unsafe { abi::describe(&LIBRARY, info.as_mut_ptr(), &mut len, ptr::null_mut(), 0) };
    assert_eq!(rc, 0);
    let info: Vec<u8> = info[..len].iter().map(|c| *c as u8).collect();
    let info: serde_json::Value = serde_json::from_slice(&info).unwrap();
    assert_eq!(
        info,
        serde_json::json!({
            "id": "test",
            "types": ["test.a.v1", "test.b.v1", "test.panics.v1"],
            "protocol": "ttrpc",
        })
    );
}

#[test]
fn plugins_share_state_in_either_order() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for order in [["test.a.v1", "test.b.v1"], ["test.b.v1", "test.a.v1"]] {
        let (created, dropped) = (
            CREATED.load(Ordering::SeqCst),
            DROPPED.load(Ordering::SeqCst),
        );
        let (first, exports) = init(order[0]).unwrap();
        assert_eq!(exports, serde_json::json!({"type": order[0]}));
        let (second, _) = init(order[1]).unwrap();
        assert_eq!(CREATED.load(Ordering::SeqCst), created + 1, "{order:?}");
        close(first);
        assert_eq!(DROPPED.load(Ordering::SeqCst), dropped, "{order:?}");
        close(second);
        assert_eq!(DROPPED.load(Ordering::SeqCst), dropped + 1, "{order:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reports_unknown_types_and_panics() {
    assert_eq!(init("test.c.v1").err().unwrap().0, NOT_FOUND);
    let (rc, msg) = init("test.panics.v1").err().unwrap();
    assert_eq!(rc, INTERNAL, "{msg}");
    assert_eq!(msg, "panic: init of test.panics.v1");

    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (plugin, _) = init("test.a.v1").unwrap();
    let (rc, msg) = connect(&plugin, "panic").err().unwrap();
    assert_eq!(rc, INTERNAL, "{msg}");
    assert_eq!(msg, r#"panic: services of "panic""#);
    assert_eq!(connect(&plugin, "missing").err().unwrap().0, NOT_FOUND);
    close(plugin);

    let mut err = [0 as c_char; 64];
    let rc = unsafe { abi::close(ptr::null_mut(), err.as_mut_ptr(), err.len()) };
    assert_eq!(
        (rc, message(&err).as_str()),
        (INVALID_ARGUMENT, "plugin is NULL")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stops_connections_by_group_and_at_close() {
    let plugin = {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        init("test.a.v1").unwrap().0
    };
    let connections = LAST_CONNECTIONS.lock().unwrap().clone().unwrap();
    let root = connect(&plugin, "").unwrap();
    let stoppable = connect(&plugin, "stoppable").unwrap();
    assert!(served(&root).await);
    assert!(served(&stoppable).await);

    // The plugin stops a group: only its connections end.
    assert!(connections.stop(&[1]).await);
    assert!(!served(&stoppable).await);
    assert!(served(&root).await);

    // Closing the plugin ends the rest.
    tokio::task::spawn_blocking(move || {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        close(plugin)
    })
    .await
    .unwrap();
    assert!(!served(&root).await);
}
