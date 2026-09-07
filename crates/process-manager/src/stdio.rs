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

//! Container stdio over FIFOs.
//!
//! A task's streams are named in its `Create` request as paths, and the shim
//! opens them itself. FIFOs are the conventional choice, and the only one that
//! works when the shim is a separate process.

use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

/// Paths for a task's three streams.
///
/// An empty path means the stream is not connected; the shim sends that
/// output nowhere.
#[derive(Debug, Clone, Default)]
pub struct Stdio {
    pub stdin: Option<PathBuf>,
    pub stdout: Option<PathBuf>,
    pub stderr: Option<PathBuf>,
    /// Allocates a pseudo-terminal, in which case the shim merges stderr into
    /// stdout and `stderr` must be unset.
    pub terminal: bool,
}

impl Stdio {
    /// Creates `stdout` and `stderr` FIFOs in `dir`, leaving stdin unset.
    pub fn output_fifos(dir: &Path) -> Result<Self> {
        Ok(Stdio {
            stdin: None,
            stdout: Some(make_fifo(dir, "stdout")?),
            stderr: Some(make_fifo(dir, "stderr")?),
            terminal: false,
        })
    }

    /// Creates all three FIFOs in `dir`.
    pub fn fifos(dir: &Path) -> Result<Self> {
        Ok(Stdio {
            stdin: Some(make_fifo(dir, "stdin")?),
            stdout: Some(make_fifo(dir, "stdout")?),
            stderr: Some(make_fifo(dir, "stderr")?),
            terminal: false,
        })
    }

    /// Opens this end of every configured stream.
    ///
    /// **Call this before `create`.** A shim opens each FIFO named in the
    /// request, and opening a FIFO for writing blocks until a reader exists,
    /// so a stream nobody has attached to will hang `create` rather than
    /// failing it.
    #[cfg(unix)]
    pub fn attach(&self) -> Result<Attached> {
        Ok(Attached {
            stdin: self.stdin.as_deref().map(FifoWriter::open).transpose()?,
            stdout: self.stdout.as_deref().map(FifoReader::open).transpose()?,
            stderr: self.stderr.as_deref().map(FifoReader::open).transpose()?,
        })
    }

    pub(crate) fn path(p: &Option<PathBuf>) -> String {
        p.as_ref()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default()
    }

    /// Validates the combination a shim will accept.
    pub(crate) fn validate(&self) -> Result<()> {
        if self.terminal && self.stderr.is_some() {
            return Err(Error::invalid(
                "stderr must be unset when a terminal is requested, because the \
                 shim merges it into stdout",
            ));
        }
        Ok(())
    }
}

#[cfg(unix)]
fn make_fifo(dir: &Path, name: &str) -> Result<PathBuf> {
    use nix::sys::stat::Mode;

    std::fs::create_dir_all(dir).map_err(|e| Error::io(dir, e))?;
    let path = dir.join(name);
    match nix::unistd::mkfifo(&path, Mode::from_bits_truncate(0o600)) {
        Ok(()) => Ok(path),
        Err(nix::errno::Errno::EEXIST) => Ok(path),
        Err(e) => Err(Error::io(path, std::io::Error::from(e))),
    }
}

#[cfg(not(unix))]
fn make_fifo(_dir: &Path, _name: &str) -> Result<PathBuf> {
    Err(Error::invalid("FIFO stdio is only supported on unix"))
}

/// The caller's end of a task's streams, from [`Stdio::attach`].
///
/// Holding these open is what keeps a shim from blocking when it opens the
/// other end, so keep the value alive for as long as the task runs.
#[cfg(unix)]
pub struct Attached {
    pub stdin: Option<FifoWriter>,
    pub stdout: Option<FifoReader>,
    pub stderr: Option<FifoReader>,
}

#[cfg(unix)]
impl Attached {
    /// Reads everything the task wrote to stdout, waiting `idle` for more.
    pub async fn stdout(&mut self, idle: std::time::Duration) -> Result<Vec<u8>> {
        match &mut self.stdout {
            Some(r) => r.read_to_end(idle).await,
            None => Ok(Vec::new()),
        }
    }

    /// Reads everything the task wrote to stderr, waiting `idle` for more.
    pub async fn stderr(&mut self, idle: std::time::Duration) -> Result<Vec<u8>> {
        match &mut self.stderr {
            Some(r) => r.read_to_end(idle).await,
            None => Ok(Vec::new()),
        }
    }

    /// Takes the stdout reader, for a caller that wants to stream rather than
    /// collect.
    ///
    /// The reader must still outlive the task: dropping it closes this end of
    /// the FIFO, and the shim's next write then fails.
    pub fn take_stdout(&mut self) -> Option<FifoReader> {
        self.stdout.take()
    }

    /// Takes the stderr reader.
    pub fn take_stderr(&mut self) -> Option<FifoReader> {
        self.stderr.take()
    }
}

/// Collects everything written to a FIFO until it is drained.
///
/// The FIFO is opened read-write. Opening read-only would either block until
/// the shim opens the write end, or, with `O_NONBLOCK`, report EOF straight
/// away because no writer exists yet. Keeping a write descriptor of our own
/// open avoids both, at the cost of never seeing a real EOF -- so reading
/// finishes on an idle timeout rather than on end of stream.
#[cfg(unix)]
pub struct FifoReader {
    receiver: tokio::net::unix::pipe::Receiver,
    buf: Vec<u8>,
}

#[cfg(unix)]
impl FifoReader {
    /// Opens `path` for reading. Does not block.
    pub fn open(path: &Path) -> Result<Self> {
        let receiver = tokio::net::unix::pipe::OpenOptions::new()
            .read_write(true)
            .open_receiver(path)
            .map_err(|e| Error::io(path, e))?;
        Ok(FifoReader {
            receiver,
            buf: Vec::new(),
        })
    }

    /// Reads until nothing more arrives for `idle`.
    ///
    /// A task's output has to be drained after it exits, because the shim may
    /// still be flushing when `Wait` returns. Stopping at the first quiet
    /// moment truncates that tail, so the timeout is the termination
    /// condition rather than a safety net.
    pub async fn read_to_end(&mut self, idle: std::time::Duration) -> Result<Vec<u8>> {
        use tokio::io::AsyncReadExt;

        let mut chunk = vec![0u8; 32 * 1024];
        loop {
            match tokio::time::timeout(idle, self.receiver.read(&mut chunk)).await {
                Ok(Ok(0)) => break,
                Ok(Ok(n)) => self.buf.extend_from_slice(&chunk[..n]),
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => break,
            }
        }
        Ok(std::mem::take(&mut self.buf))
    }
}

/// Streaming access, for a caller that wants output as it arrives rather than
/// collected at the end.
///
/// Note that this never reports end of stream. The FIFO is held open for
/// writing at this end, so a read blocks forever once the task has finished
/// instead of returning `Ok(0)`. A caller must stop on the task's exit rather
/// than on EOF.
#[cfg(unix)]
impl tokio::io::AsyncRead for FifoReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        // Anything already collected by `read_to_end` comes first, or a caller
        // that mixed the two would silently lose it.
        if !self.buf.is_empty() {
            let n = self.buf.len().min(buf.remaining());
            let head: Vec<u8> = self.buf.drain(..n).collect();
            buf.put_slice(&head);
            return std::task::Poll::Ready(Ok(()));
        }
        std::pin::Pin::new(&mut self.receiver).poll_read(cx, buf)
    }
}

/// Writes to a FIFO the shim reads from.
#[cfg(unix)]
pub struct FifoWriter {
    sender: tokio::net::unix::pipe::Sender,
}

#[cfg(unix)]
impl FifoWriter {
    /// Opens `path` for writing. Does not block waiting for a reader.
    pub fn open(path: &Path) -> Result<Self> {
        let sender = tokio::net::unix::pipe::OpenOptions::new()
            .read_write(true)
            .open_sender(path)
            .map_err(|e| Error::io(path, e))?;
        Ok(FifoWriter { sender })
    }

    pub async fn write_all(&mut self, data: &[u8]) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        self.sender.write_all(data).await?;
        self.sender.flush().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_fifos() {
        #[cfg(unix)]
        use std::os::unix::fs::FileTypeExt;

        let tmp = tempfile::tempdir().unwrap();
        let io = Stdio::fifos(tmp.path()).unwrap();

        for path in [&io.stdin, &io.stdout, &io.stderr] {
            let path = path.as_ref().unwrap();
            #[cfg(unix)]
            assert!(std::fs::metadata(path).unwrap().file_type().is_fifo());
        }
    }

    #[test]
    fn output_fifos_leave_stdin_unset() {
        let tmp = tempfile::tempdir().unwrap();
        let io = Stdio::output_fifos(tmp.path()).unwrap();
        assert!(io.stdin.is_none());
        assert_eq!(Stdio::path(&io.stdin), "");
        assert!(io.stdout.is_some());
    }

    #[test]
    fn a_terminal_cannot_have_a_separate_stderr() {
        let tmp = tempfile::tempdir().unwrap();
        let mut io = Stdio::fifos(tmp.path()).unwrap();
        io.terminal = true;
        assert!(io.validate().is_err());

        io.stderr = None;
        assert!(io.validate().is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reads_what_is_written() {
        let tmp = tempfile::tempdir().unwrap();
        let io = Stdio::output_fifos(tmp.path()).unwrap();
        let path = io.stdout.clone().unwrap();

        // Opening the reader must not block even though nothing has opened
        // the write end yet.
        let mut reader = FifoReader::open(&path).unwrap();
        let mut writer = FifoWriter::open(&path).unwrap();

        writer
            .write_all(b"hello from the container\n")
            .await
            .unwrap();
        let out = reader
            .read_to_end(std::time::Duration::from_millis(200))
            .await
            .unwrap();
        assert_eq!(out, b"hello from the container\n");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn drains_output_written_in_pieces() {
        // Output arriving in bursts must be collected whole; stopping at the
        // first gap would truncate it.
        let tmp = tempfile::tempdir().unwrap();
        let io = Stdio::output_fifos(tmp.path()).unwrap();
        let path = io.stdout.clone().unwrap();

        let mut reader = FifoReader::open(&path).unwrap();
        let mut writer = FifoWriter::open(&path).unwrap();

        tokio::spawn(async move {
            for i in 0..5 {
                writer
                    .write_all(format!("line {i}\n").as_bytes())
                    .await
                    .unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        });

        let out = reader
            .read_to_end(std::time::Duration::from_millis(300))
            .await
            .unwrap();
        let text = String::from_utf8(out).unwrap();
        for i in 0..5 {
            assert!(
                text.contains(&format!("line {i}")),
                "missing line {i} in {text:?}"
            );
        }
    }
}
