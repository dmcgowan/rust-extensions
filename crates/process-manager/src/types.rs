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

//! Typed values for things the protocol carries as bare integers.
//!
//! The protocol passes signals, versions and exit statuses as `u32` or `i32`,
//! which means passing 9 where 137 is meant compiles fine. These types make
//! the two impossible to confuse.

use std::{fmt, time::SystemTime};

use containerd_shim_protos::{api_v3, protobuf::well_known_types::timestamp::Timestamp};

use crate::error::{Error, ErrorKind, Result};

/// Exit codes above this are the shell convention for "killed by signal N",
/// where N is the remainder.
const SIGNAL_EXIT_BASE: u32 = 128;

/// The bootstrap protocol version a program answered with.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ProtocolVersion {
    V2,
    V3,
}

impl ProtocolVersion {
    /// Interprets a bootstrap `version` field.
    pub(crate) fn from_wire(version: i32) -> Result<Self> {
        match version {
            2 => Ok(ProtocolVersion::V2),
            3 => Ok(ProtocolVersion::V3),
            other => Err(Error::new(
                ErrorKind::Unimplemented,
                format!("shim reported bootstrap version {other}, only 2 and 3 are supported"),
            )),
        }
    }

    pub fn as_i32(&self) -> i32 {
        match self {
            ProtocolVersion::V2 => 2,
            ProtocolVersion::V3 => 3,
        }
    }
}

impl fmt::Display for ProtocolVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{}", self.as_i32())
    }
}

/// A signal to deliver to a task.
///
/// Constructed from a name or a number so a caller does not have to remember
/// which platform numbers which.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Signal(u32);

impl Signal {
    pub const HUP: Signal = Signal(1);
    pub const INT: Signal = Signal(2);
    pub const QUIT: Signal = Signal(3);
    pub const KILL: Signal = Signal(9);
    pub const USR1: Signal = Signal(10);
    pub const USR2: Signal = Signal(12);
    pub const TERM: Signal = Signal(15);
    pub const CONT: Signal = Signal(18);
    pub const STOP: Signal = Signal(19);

    /// A signal by number.
    pub const fn from_raw(signal: u32) -> Self {
        Signal(signal)
    }

    pub const fn as_raw(&self) -> u32 {
        self.0
    }

    /// Parses `SIGTERM`, `TERM`, `term` or `15`.
    pub fn parse(input: &str) -> Result<Self> {
        let trimmed = input.trim();
        if let Ok(n) = trimmed.parse::<u32>() {
            return Ok(Signal(n));
        }
        let name = trimmed.trim_start_matches("SIG").trim_start_matches("sig");
        match name.to_ascii_uppercase().as_str() {
            "HUP" => Ok(Signal::HUP),
            "INT" => Ok(Signal::INT),
            "QUIT" => Ok(Signal::QUIT),
            "KILL" => Ok(Signal::KILL),
            "USR1" => Ok(Signal::USR1),
            "USR2" => Ok(Signal::USR2),
            "TERM" => Ok(Signal::TERM),
            "CONT" => Ok(Signal::CONT),
            "STOP" => Ok(Signal::STOP),
            _ => Err(Error::invalid(format!("unknown signal {input:?}"))),
        }
    }

    /// The conventional name, where there is one.
    pub fn name(&self) -> Option<&'static str> {
        Some(match self.0 {
            1 => "SIGHUP",
            2 => "SIGINT",
            3 => "SIGQUIT",
            9 => "SIGKILL",
            10 => "SIGUSR1",
            12 => "SIGUSR2",
            15 => "SIGTERM",
            18 => "SIGCONT",
            19 => "SIGSTOP",
            _ => return None,
        })
    }
}

impl fmt::Display for Signal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name() {
            Some(name) => f.write_str(name),
            None => write!(f, "signal {}", self.0),
        }
    }
}

impl std::str::FromStr for Signal {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        Signal::parse(s)
    }
}

/// How a task ended.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ExitStatus {
    pub code: u32,
    pub exited_at: Option<SystemTime>,
}

impl ExitStatus {
    pub(crate) fn new(code: u32, exited_at: Option<&Timestamp>) -> Self {
        ExitStatus {
            code,
            exited_at: exited_at.and_then(to_system_time),
        }
    }

    pub fn success(&self) -> bool {
        self.code == 0
    }

    /// The signal that killed it, if it was killed.
    ///
    /// A runtime reports a signalled exit as `128 + signal`, so this is a
    /// reading of the code rather than a separate field the protocol carries.
    pub fn signal(&self) -> Option<Signal> {
        // 128 itself is a valid ordinary exit code, and signal 0 is not a
        // signal, so the range starts one above.
        (self.code > SIGNAL_EXIT_BASE && self.code < SIGNAL_EXIT_BASE + 64)
            .then(|| Signal::from_raw(self.code - SIGNAL_EXIT_BASE))
    }
}

impl fmt::Display for ExitStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.signal() {
            Some(signal) => write!(f, "{} ({signal})", self.code),
            None => write!(f, "{}", self.code),
        }
    }
}

fn to_system_time(ts: &Timestamp) -> Option<SystemTime> {
    if ts.seconds == 0 && ts.nanos == 0 {
        return None;
    }
    let seconds = u64::try_from(ts.seconds).ok()?;
    let nanos = u32::try_from(ts.nanos).ok()?;
    Some(SystemTime::UNIX_EPOCH + std::time::Duration::new(seconds, nanos))
}

/// Where a task is in its lifecycle.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum TaskStatus {
    Created,
    Running,
    Stopped,
    Paused,
    Pausing,
    Unknown,
}

impl TaskStatus {
    pub(crate) fn from_wire(status: api_v3::Status) -> Self {
        match status {
            api_v3::Status::CREATED => TaskStatus::Created,
            api_v3::Status::RUNNING => TaskStatus::Running,
            api_v3::Status::STOPPED => TaskStatus::Stopped,
            api_v3::Status::PAUSED => TaskStatus::Paused,
            api_v3::Status::PAUSING => TaskStatus::Pausing,
            _ => TaskStatus::Unknown,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Created => "created",
            TaskStatus::Running => "running",
            TaskStatus::Stopped => "stopped",
            TaskStatus::Paused => "paused",
            TaskStatus::Pausing => "pausing",
            TaskStatus::Unknown => "unknown",
        }
    }
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A task's current state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskState {
    pub status: TaskStatus,
    pub pid: u32,
    /// Present once the task has stopped.
    pub exit: Option<ExitStatus>,
}

/// What a shim reported about itself when asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectInfo {
    pub shim_pid: u32,
    /// The task's init pid, once a task exists.
    pub task_pid: Option<u32>,
    pub version: String,
}

/// The mount types and transforms a shim performs itself.
///
/// A shim advertises this in its bootstrap result. Mounts it claims must be
/// passed through unresolved; a caller that realises them anyway hands the
/// shim a rootfs it was going to build for itself.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MountCapabilities {
    /// Base mount types, with any transform prefixes removed.
    pub types: Vec<String>,
    /// Transforms, named without the `/<mount-type>` suffix, so `format`
    /// covers `format/bind` and `format/mkdir/overlay` alike.
    pub transforms: Vec<String>,
}

impl MountCapabilities {
    /// Whether the shim realises this mount type itself.
    ///
    /// The type is matched after stripping transforms, so `format/mkdir/erofs`
    /// is handled if `erofs` is claimed and both `format` and `mkdir` are.
    pub fn handles(&self, mount_type: &str) -> bool {
        let mut parts: Vec<&str> = mount_type.split('/').collect();
        let Some(base) = parts.pop() else {
            return false;
        };
        if !self.types.iter().any(|t| t == base) {
            return false;
        }
        parts
            .iter()
            .all(|transform| self.transforms.iter().any(|t| t == transform))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signals_parse_from_name_or_number() {
        assert_eq!(Signal::parse("SIGTERM").unwrap(), Signal::TERM);
        assert_eq!(Signal::parse("TERM").unwrap(), Signal::TERM);
        assert_eq!(Signal::parse("term").unwrap(), Signal::TERM);
        assert_eq!(Signal::parse("15").unwrap(), Signal::TERM);
        assert_eq!(Signal::parse(" KILL ").unwrap(), Signal::KILL);
        // An unrecognised number is still a signal; the kernel knows more
        // names than this table does.
        assert_eq!(Signal::parse("64").unwrap().as_raw(), 64);
        assert!(Signal::parse("SIGNOPE").is_err());
    }

    #[test]
    fn exit_status_reads_the_signal_convention() {
        assert_eq!(
            ExitStatus::new(137, None).signal(),
            Some(Signal::KILL),
            "137 is the conventional SIGKILL exit"
        );
        assert_eq!(ExitStatus::new(143, None).signal(), Some(Signal::TERM));
        assert_eq!(ExitStatus::new(0, None).signal(), None);
        assert_eq!(ExitStatus::new(1, None).signal(), None);
        // 128 is a legitimate ordinary exit code, not "killed by signal 0".
        assert_eq!(ExitStatus::new(128, None).signal(), None);
        // So is anything past the end of the signal range.
        assert_eq!(ExitStatus::new(255, None).signal(), None);
    }

    #[test]
    fn exit_status_success_is_only_zero() {
        assert!(ExitStatus::new(0, None).success());
        assert!(!ExitStatus::new(1, None).success());
    }

    #[test]
    fn exit_status_displays_the_signal_name() {
        assert_eq!(ExitStatus::new(137, None).to_string(), "137 (SIGKILL)");
        assert_eq!(ExitStatus::new(2, None).to_string(), "2");
    }

    #[test]
    fn mount_capabilities_strip_transforms() {
        let caps = MountCapabilities {
            types: vec!["erofs".into(), "ext4".into()],
            transforms: vec!["format".into(), "mkdir".into()],
        };
        assert!(caps.handles("erofs"));
        assert!(caps.handles("format/ext4"));
        assert!(caps.handles("format/mkdir/erofs"));
        // The base type is not claimed.
        assert!(!caps.handles("overlay"));
        // The base type is claimed but a transform is not.
        assert!(!caps.handles("mkfs/erofs"));
    }

    #[test]
    fn shim_versions_reject_what_they_cannot_speak() {
        assert_eq!(ProtocolVersion::from_wire(2).unwrap(), ProtocolVersion::V2);
        assert_eq!(ProtocolVersion::from_wire(3).unwrap(), ProtocolVersion::V3);
        let err = ProtocolVersion::from_wire(4).unwrap_err();
        // Unimplemented rather than Internal: this is feature detection, and
        // a caller may reasonably fall back.
        assert_eq!(err.kind(), ErrorKind::Unimplemented);
    }

    #[test]
    fn task_status_maps_from_the_wire() {
        assert_eq!(
            TaskStatus::from_wire(api_v3::Status::RUNNING),
            TaskStatus::Running
        );
        assert_eq!(
            TaskStatus::from_wire(api_v3::Status::UNKNOWN),
            TaskStatus::Unknown
        );
    }
}
