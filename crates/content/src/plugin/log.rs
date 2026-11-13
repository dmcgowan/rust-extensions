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

//! The library's log: JSON records, one a line, written to a pipe the host
//! reads.

use std::{
    fs::File,
    io::Write,
    sync::{mpsc, Once},
    time::{SystemTime, UNIX_EPOCH},
};

/// Records queued for the writer. A full queue blocks the thread logging.
const QUEUE: usize = 1024;

/// Sends records at `level` and above to `file`, from a writer thread. Only
/// the first call in a process takes effect; a later one fails with
/// FailedPrecondition and closes `file`.
pub fn set(file: File, level: &str) -> Result<(), tonic::Status> {
    let level = parse_level(level)?;
    let (records, queue) = mpsc::sync_channel::<String>(QUEUE);
    // Set the logger first, so a failure leaves no writer behind.
    log::set_boxed_logger(Box::new(Logger { level, records }))
        .map_err(|_| tonic::Status::failed_precondition("the log is already set"))?;
    log::set_max_level(level);
    std::thread::Builder::new()
        .name("containerd-plugin-log".into())
        .spawn(move || write(file, queue))
        .map_err(|e| tonic::Status::internal(format!("starting the log writer: {e}")))?;
    install_panic_hook();
    Ok(())
}

/// Writes queued records to `file`. Once a write fails, as when the host
/// closed its end, records are discarded, so logging never blocks again.
fn write(file: File, queue: mpsc::Receiver<String>) {
    super::abi::block_sigpipe();
    let mut out = Some(file);
    for record in queue {
        if let Some(file) = &mut out
            && file.write_all(record.as_bytes()).is_err()
        {
            out = None;
        }
    }
}

fn parse_level(level: &str) -> Result<log::LevelFilter, tonic::Status> {
    Ok(match level {
        "error" => log::LevelFilter::Error,
        "warn" => log::LevelFilter::Warn,
        "info" => log::LevelFilter::Info,
        "debug" => log::LevelFilter::Debug,
        "trace" => log::LevelFilter::Trace,
        _ => {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid log level {level:?}"
            )));
        }
    })
}

fn level_name(level: log::Level) -> &'static str {
    match level {
        log::Level::Error => "error",
        log::Level::Warn => "warn",
        log::Level::Info => "info",
        log::Level::Debug => "debug",
        log::Level::Trace => "trace",
    }
}

struct Logger {
    level: log::LevelFilter,
    records: mpsc::SyncSender<String>,
}

impl log::Log for Logger {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= self.level
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            let _ = self.records.send(format_record(SystemTime::now(), record));
        }
    }

    fn flush(&self) {}
}

/// A record as a line of JSON.
fn format_record(time: SystemTime, record: &log::Record<'_>) -> String {
    let mut line = serde_json::json!({
        "time": rfc3339(time),
        "level": level_name(record.level()),
        "msg": record.args().to_string(),
        "module": record.target(),
    })
    .to_string();
    line.push('\n');
    line
}

/// `time` in RFC 3339, in UTC with nanoseconds.
fn rfc3339(time: SystemTime) -> String {
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = since.as_secs() as i64;
    let (days, of_day) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // The proleptic Gregorian date of a day count, after Howard Hinnant's
    // days_from_civil algorithms.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let mp = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:09}Z",
        of_day / 3600,
        of_day % 3600 / 60,
        of_day % 60,
        since.subsec_nanos()
    )
}

/// Logs panics on every thread at the error level, then runs the previous
/// hook.
pub(crate) fn install_panic_hook() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let message = info
                .payload()
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| info.payload().downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".into());
            let thread = std::thread::current();
            let location = info
                .location()
                .map(|l| format!(" at {}:{}", l.file(), l.line()))
                .unwrap_or_default();
            log::error!(
                "thread {:?} panicked{location}: {message}",
                thread.name().unwrap_or("unnamed")
            );
            previous(info);
        }));
    });
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn formats_times_in_rfc3339() {
        let cases = [
            (0, 0, "1970-01-01T00:00:00.000000000Z"),
            (951_782_400, 5, "2000-02-29T00:00:00.000000005Z"),
            (1_796_515_200, 123_456_789, "2026-12-06T00:00:00.123456789Z"),
            (4_107_542_399, 999_999_999, "2100-02-28T23:59:59.999999999Z"),
        ];
        for (secs, nanos, want) in cases {
            let time = UNIX_EPOCH + Duration::new(secs, nanos);
            assert_eq!(rfc3339(time), want, "rfc3339({secs}s {nanos}ns)");
        }
    }

    #[test]
    fn formats_a_record_as_one_line_of_json() {
        let line = format_record(
            UNIX_EPOCH,
            &log::Record::builder()
                .level(log::Level::Warn)
                .target("containerd_content::store")
                .args(format_args!("two\nlines \"quoted\""))
                .build(),
        );
        assert_eq!(line.matches('\n').count(), 1, "{line:?}");
        let record: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(
            record,
            serde_json::json!({
                "time": "1970-01-01T00:00:00.000000000Z",
                "level": "warn",
                "msg": "two\nlines \"quoted\"",
                "module": "containerd_content::store",
            })
        );
    }

    #[test]
    fn rejects_unknown_levels() {
        for level in ["error", "warn", "info", "debug", "trace"] {
            assert!(parse_level(level).is_ok(), "{level}");
        }
        for level in ["", "WARN", "warning", "off"] {
            assert_eq!(
                parse_level(level).unwrap_err().code(),
                tonic::Code::InvalidArgument,
                "{level:?}"
            );
        }
    }
}
