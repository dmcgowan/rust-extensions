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

//! The library's log, through `containerd_plugin_log`. The log belongs to the
//! process, so this binary has one test.

#![cfg(unix)]

use std::{
    ffi::{c_char, CString},
    io::{BufRead, BufReader, Read},
    os::fd::{IntoRawFd, OwnedFd},
    sync::mpsc,
    time::Duration,
};

use containerd_content::ffi::containerd_plugin_log;

const INVALID_ARGUMENT: i32 = 3;
const FAILED_PRECONDITION: i32 = 9;

fn set_log(fd: isize, level: &str) -> (i32, String) {
    let level = CString::new(level).unwrap();
    let mut err = [0 as c_char; 256];
    let rc = unsafe { containerd_plugin_log(fd, level.as_ptr(), err.as_mut_ptr(), err.len()) };
    let msg = unsafe { std::ffi::CStr::from_ptr(err.as_ptr()) }
        .to_string_lossy()
        .into_owned();
    (rc, msg)
}

fn pipe() -> (std::fs::File, OwnedFd) {
    let (reader, writer) = nix::unistd::pipe().unwrap();
    (std::fs::File::from(reader), writer)
}

/// Logs `n` records on a thread of its own, and reports when it is done.
fn log_records(n: usize, text: &'static str) -> mpsc::Receiver<()> {
    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || {
        for i in 0..n {
            log::info!(target: "flood", "{text} {i}");
        }
        let _ = done.send(());
    });
    finished
}

#[test]
fn sends_json_records_to_the_host() {
    assert_eq!(set_log(-1, "info").0, INVALID_ARGUMENT);
    let (reader, writer) = pipe();
    let (rc, msg) = set_log(writer.into_raw_fd() as isize, "info");
    assert_eq!(rc, 0, "{msg}");
    let mut lines = BufReader::new(reader);

    // One JSON record a line, below the level dropped.
    log::debug!(target: "test", "below the level");
    log::warn!(target: "test", "one record\non one line");
    let mut line = String::new();
    lines.read_line(&mut line).unwrap();
    let record: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(record["level"], "warn", "{line}");
    assert_eq!(record["msg"], "one record\non one line", "{line}");
    assert_eq!(record["module"], "test", "{line}");
    assert!(record["time"].as_str().unwrap().ends_with('Z'), "{line}");

    // Only the first call takes effect, and a failed call closes its handle.
    let (mut other, writer) = pipe();
    let (rc, msg) = set_log(writer.into_raw_fd() as isize, "info");
    assert_eq!(
        (rc, msg.as_str()),
        (FAILED_PRECONDITION, "the log is already set")
    );
    assert_eq!(other.read_to_end(&mut Vec::new()).unwrap(), 0);

    // A panic on a library thread is logged.
    let _ = std::thread::Builder::new()
        .name("panics".into())
        .spawn(|| panic!("on purpose"))
        .unwrap()
        .join();
    line.clear();
    lines.read_line(&mut line).unwrap();
    let record: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(record["level"], "error", "{line}");
    let msg = record["msg"].as_str().unwrap();
    assert!(msg.starts_with(r#"thread "panics" panicked at "#), "{msg}");
    assert!(msg.ends_with(": on purpose"), "{msg}");

    // While the host does not read, logging blocks: the queue and the pipe
    // hold fewer records than this.
    let finished = log_records(20_000, "a record long enough to fill the pipe quickly");
    assert!(
        finished.recv_timeout(Duration::from_millis(500)).is_err(),
        "logging did not block while the host was not reading"
    );
    let mut read = 0;
    loop {
        line.clear();
        lines.read_line(&mut line).unwrap();
        let record: serde_json::Value = serde_json::from_str(&line).unwrap();
        if record["msg"].as_str().unwrap().ends_with(" 19999") {
            break;
        }
        read += 1;
    }
    assert_eq!(read, 19_999);
    finished.recv_timeout(Duration::from_secs(10)).unwrap();

    // Once the host closes its end, records are discarded without blocking.
    drop(lines);
    let finished = log_records(20_000, "discarded");
    finished
        .recv_timeout(Duration::from_secs(10))
        .expect("logging blocked after the host closed its end");
}
