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

//! Drives the content store through the C functions of its shared library,
//! as a process loading it would.

#![cfg(unix)]

use std::{
    ffi::{c_char, CString},
    os::fd::IntoRawFd,
    ptr,
};

use containerd_content::{
    ffi::{
        containerd_plugin_abi, containerd_plugin_close, containerd_plugin_connect,
        containerd_plugin_describe, containerd_plugin_init,
    },
    plugin::abi::ContainerdPlugin,
    ttrpc::api::{
        admin::{CreateEndpointRequest, DeleteEndpointRequest, GetEndpointRequest},
        admin_ttrpc::AdminClient,
        content::{InfoRequest, WriteAction, WriteContentRequest},
        content_ttrpc::ContentClient,
    },
    Digest,
};
use ttrpc::{context, r#async::Client};

const CONTENT: &str = "io.containerd.content.v1";

/// gRPC status codes the functions return.
const INVALID_ARGUMENT: i32 = 3;
const NOT_FOUND: i32 = 5;
const OUT_OF_RANGE: i32 = 11;
const UNAVAILABLE: i32 = 14;

#[derive(Debug)]
struct Plugin {
    plugin: *mut ContainerdPlugin,
    exports: serde_json::Value,
}

// The plugin is only used from the test's threads, one call at a time.
unsafe impl Send for Plugin {}

/// A failed call: its status code and message.
#[derive(Debug, PartialEq)]
struct Failure(i32, String);

fn message(err: &[c_char]) -> String {
    unsafe { std::ffi::CStr::from_ptr(err.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

impl Plugin {
    fn init_with(plugin_type: &str, config: &str, exports_len: usize) -> Result<Plugin, Failure> {
        let (plugin_type, config) = (
            CString::new(plugin_type).unwrap(),
            CString::new(config).unwrap(),
        );
        let mut out = ptr::null_mut();
        let mut exports = vec![0 as c_char; exports_len];
        let mut len = exports_len;
        let mut err = [0 as c_char; 256];
        let rc = unsafe {
            containerd_plugin_init(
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
            assert!(out.is_null());
            return Err(Failure(rc, message(&err)));
        }
        let exports: Vec<u8> = exports[..len].iter().map(|c| *c as u8).collect();
        Ok(Plugin {
            plugin: out,
            exports: serde_json::from_slice(&exports).unwrap(),
        })
    }

    fn init(config: &str) -> Result<Plugin, Failure> {
        Plugin::init_with(CONTENT, config, 4096)
    }

    /// Connects `target` to one end of a socket pair and returns a client on
    /// the other.
    fn connect(&self, target: &str) -> Result<Client, Failure> {
        let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
        let target = CString::new(target).unwrap();
        let mut err = [0 as c_char; 256];
        let rc = unsafe {
            containerd_plugin_connect(
                self.plugin,
                theirs.into_raw_fd() as isize,
                target.as_ptr(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        if rc != 0 {
            return Err(Failure(rc, message(&err)));
        }
        ours.set_nonblocking(true).unwrap();
        let ours = tokio::net::UnixStream::from_std(ours).unwrap();
        Ok(Client::new(ttrpc::r#async::transport::Socket::new(ours)))
    }

    /// Creates the endpoint at `path` through the root endpoint's Admin API,
    /// as a host of the library does.
    async fn create(&self, path: &str, admin: bool, limit_bytes: u64) -> ttrpc::Result<()> {
        let mut req = CreateEndpointRequest::new();
        req.path = path.into();
        req.admin = admin;
        req.limit_bytes = limit_bytes;
        AdminClient::new(self.connect("").unwrap())
            .create_endpoint(context::with_timeout(0), &req)
            .await
            .map(|_| ())
    }

    fn close(mut self) -> Result<(), Failure> {
        let mut err = [0 as c_char; 256];
        let rc = unsafe { containerd_plugin_close(self.plugin, err.as_mut_ptr(), err.len()) };
        self.plugin = ptr::null_mut();
        if rc == 0 {
            Ok(())
        } else {
            Err(Failure(rc, message(&err)))
        }
    }
}

impl Drop for Plugin {
    fn drop(&mut self) {
        if !self.plugin.is_null() {
            unsafe { containerd_plugin_close(self.plugin, ptr::null_mut(), 0) };
        }
    }
}

fn config(dir: &tempfile::TempDir) -> String {
    serde_json::json!({
        "root": dir.path().join("root"),
        "state": dir.path().join("state"),
        "worker_threads": 2,
    })
    .to_string()
}

async fn write(client: &ContentClient, data: &[u8]) -> ttrpc::Result<Digest> {
    let digest = Digest::of(data);
    let mut stream = client.write(context::with_timeout(0)).await?;
    let mut req = WriteContentRequest::new();
    req.action = WriteAction::COMMIT.into();
    req.ref_ = "ref".into();
    req.total = data.len() as i64;
    req.expected = digest.to_string();
    req.data = data.to_vec().into();
    stream.send(&req).await?;
    match stream.recv().await {
        // ttrpc-rust's client hands each message to its stream from a task
        // of its own, so the end of the stream can overtake the commit's
        // answer.
        Ok(_) | Err(ttrpc::Error::Eof) => Ok(digest),
        Err(e) => Err(e),
    }
}

async fn info(client: &ContentClient, digest: &Digest) -> ttrpc::Result<i64> {
    let mut req = InfoRequest::new();
    req.digest = digest.to_string();
    Ok(client.info(context::with_timeout(0), &req).await?.info.size)
}

fn code(err: ttrpc::Error) -> ttrpc::Code {
    match err {
        ttrpc::Error::RpcStatus(status) => status.code(),
        other => panic!("expected a status, got {other:?}"),
    }
}

fn describe(capacity: usize) -> (i32, usize, String) {
    let mut info = vec![0 as c_char; capacity];
    let mut len = capacity;
    let mut err = [0 as c_char; 256];
    let rc = unsafe {
        containerd_plugin_describe(info.as_mut_ptr(), &mut len, err.as_mut_ptr(), err.len())
    };
    let written: Vec<u8> = info[..len.min(capacity)].iter().map(|c| *c as u8).collect();
    (
        rc,
        len,
        if rc == 0 {
            String::from_utf8(written).unwrap()
        } else {
            message(&err)
        },
    )
}

#[test]
fn describes_the_content_plugin() {
    assert_eq!(containerd_plugin_abi(), 1);
    let (rc, len, info) = describe(256);
    assert_eq!(rc, 0, "{info}");
    let info: serde_json::Value = serde_json::from_str(&info).unwrap();
    assert_eq!(
        info,
        serde_json::json!({"id": "shared", "types": [CONTENT], "protocol": "ttrpc"})
    );
    // Too small: the length needed, and nothing written.
    let (rc, needed, _) = describe(4);
    assert_eq!((rc, needed), (OUT_OF_RANGE, len));
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_endpoints_on_socket_pairs() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = Plugin::init(&config(&dir)).unwrap();
    assert_eq!(
        plugin.exports,
        serde_json::json!({"blobs": dir.path().join("root/root/blobs")})
    );
    let root = ContentClient::new(plugin.connect("").unwrap());
    let digest = write(&root, b"from the library").await.unwrap();
    assert_eq!(info(&root, &digest).await.unwrap(), 16);
    // Reads go straight to the exported blobs directory.
    let blob = dir.path().join("root/root/blobs/sha256").join(digest.hex());
    assert_eq!(std::fs::read(blob).unwrap(), b"from the library");

    plugin.create("child", false, 0).await.unwrap();
    let child = ContentClient::new(plugin.connect("child").unwrap());
    // The child takes content from its parent.
    assert_eq!(info(&child, &digest).await.unwrap(), 16);

    let Err(Failure(rc, msg)) = plugin.connect("missing") else {
        panic!("connect(\"missing\") succeeded, want NotFound");
    };
    assert_eq!(rc, NOT_FOUND, "{msg}");
    assert_eq!(
        code(plugin.create("child", false, 0).await.unwrap_err()),
        ttrpc::Code::ALREADY_EXISTS
    );
    plugin.close().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_the_admin_api_of_admin_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = Plugin::init(&config(&dir)).unwrap();
    plugin.create("tenant", true, 4).await.unwrap();
    let conn = plugin.connect("tenant").unwrap();
    let admin = AdminClient::new(conn.clone());

    let mut req = CreateEndpointRequest::new();
    req.path = "inner".into();
    let created = admin
        .create_endpoint(context::with_timeout(0), &req)
        .await
        .unwrap();
    assert_eq!(created.path, "inner");
    assert_eq!(created.limit_ingests, 256);

    // The tenant's limit holds.
    let tenant = ContentClient::new(conn);
    assert_eq!(
        code(write(&tenant, b"too big").await.unwrap_err()),
        ttrpc::Code::RESOURCE_EXHAUSTED
    );

    // Tearing down an endpoint stops the connections serving it.
    let inner = ContentClient::new(plugin.connect("tenant/inner").unwrap());
    let mut req = DeleteEndpointRequest::new();
    req.path = "inner".into();
    admin
        .delete_endpoint(context::with_timeout(0), &req)
        .await
        .unwrap();
    assert!(info(&inner, &Digest::of(b"x")).await.is_err());
    let mut req = GetEndpointRequest::new();
    req.path = "inner".into();
    assert_eq!(
        code(
            admin
                .get_endpoint(context::with_timeout(0), &req)
                .await
                .unwrap_err()
        ),
        ttrpc::Code::NOT_FOUND
    );

    // An endpoint without Admin does not serve it. ttrpc-rust reports an
    // unknown service as an invalid argument.
    plugin.create("plain", false, 0).await.unwrap();
    let plain = AdminClient::new(plugin.connect("plain").unwrap());
    let err = plain
        .get_endpoint(context::with_timeout(0), &GetEndpointRequest::new())
        .await
        .unwrap_err();
    assert!(matches!(
        code(err),
        ttrpc::Code::INVALID_ARGUMENT | ttrpc::Code::UNIMPLEMENTED
    ));
}

#[test]
fn reports_failures_with_status_codes() {
    let dir = tempfile::tempdir().unwrap();
    let failures = [
        (CONTENT, "not json".to_string()),
        (CONTENT, r#"{"root": 1}"#.to_string()),
        (
            CONTENT,
            serde_json::json!({"root": dir.path(), "unknown": true}).to_string(),
        ),
    ];
    for (plugin_type, config) in failures {
        let Failure(rc, msg) = Plugin::init_with(plugin_type, &config, 4096).unwrap_err();
        assert_eq!(rc, INVALID_ARGUMENT, "init({config}): {msg}");
        assert!(msg.starts_with("invalid config"), "init({config}): {msg}");
    }
    let Failure(rc, msg) =
        Plugin::init_with("io.containerd.snapshotter.v1", &config(&dir), 4096).unwrap_err();
    assert_eq!(rc, NOT_FOUND, "{msg}");

    let plugin = Plugin::init(&config(&dir)).unwrap();
    // One process per store.
    let Failure(rc, msg) = Plugin::init(&config(&dir)).unwrap_err();
    assert_eq!(rc, UNAVAILABLE, "{msg}");
    assert!(msg.contains("in use"), "{msg}");

    let mut err = [0 as c_char; 8];
    let target = CString::new("").unwrap();
    let rc = unsafe {
        containerd_plugin_connect(
            plugin.plugin,
            -1,
            target.as_ptr(),
            err.as_mut_ptr(),
            err.len(),
        )
    };
    assert_eq!(rc, INVALID_ARGUMENT);
    // Truncated to the buffer.
    assert_eq!(message(&err), "the han");
}

#[test]
fn initializes_nothing_when_exports_do_not_fit() {
    let dir = tempfile::tempdir().unwrap();
    let Failure(rc, msg) = Plugin::init_with(CONTENT, &config(&dir), 4).unwrap_err();
    assert_eq!(rc, OUT_OF_RANGE, "{msg}");
    // The store was closed again, so it opens.
    Plugin::init(&config(&dir)).unwrap().close().unwrap();
}

#[test]
fn reopens_cleanly_after_close() {
    let dir = tempfile::tempdir().unwrap();
    Plugin::init(&config(&dir)).unwrap().close().unwrap();
    Plugin::init(&config(&dir)).unwrap().close().unwrap();
}
