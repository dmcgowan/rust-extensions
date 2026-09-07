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

//! The on-disk bundle a shim is started against.

use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

/// The OCI runtime spec, relative to the bundle.
pub const CONFIG_FILE_NAME: &str = "config.json";

/// The FIFO a shim writes its log to, relative to the bundle.
pub const LOG_FILE_NAME: &str = "log";

/// Records the shim binary a bundle was started with, so it can be reattached
/// to or deleted later. Relative to the bundle.
pub const SHIM_BINARY_PATH_FILE_NAME: &str = "shim-binary-path";

/// Where to create a bundle and what to put in it.
#[derive(Debug, Clone)]
pub struct BundleOptions {
    /// Volatile state, conventionally under `/run`. Holds the bundle itself.
    pub state_dir: PathBuf,
    /// Persistent state, conventionally under `/var/lib`. Holds the work
    /// directory, which is symlinked into the bundle as `work`.
    pub root_dir: PathBuf,
    pub namespace: String,
    pub id: String,
    /// The OCI runtime spec, written to `config.json`.
    ///
    /// This must be present before the shim is started: a shim reads it during
    /// `start` to decide which shim process a container belongs to. The
    /// rootfs, by contrast, need not exist yet.
    pub config_json: Vec<u8>,
}

/// A bundle directory.
#[derive(Debug, Clone)]
pub struct Bundle {
    path: PathBuf,
    work_dir: PathBuf,
}

impl Bundle {
    /// Creates the bundle and work directories, writes `config.json`, and
    /// creates the log FIFO.
    pub fn create(opts: BundleOptions) -> Result<Self> {
        if opts.id.is_empty() || opts.id.contains('/') {
            return Err(Error::invalid(format!(
                "invalid container id {:?}",
                opts.id
            )));
        }

        let path = opts.state_dir.join(&opts.namespace).join(&opts.id);
        let work_dir = opts.root_dir.join(&opts.namespace).join(&opts.id);

        mkdir_all(opts.state_dir.join(&opts.namespace), 0o711)?;
        mkdir(&path, 0o700)?;

        let bundle = Bundle {
            path: path.clone(),
            work_dir: work_dir.clone(),
        };

        // Anything that fails from here on leaves a partial bundle behind, so
        // unwind it rather than leaking a directory into the state dir.
        match bundle.populate(&opts) {
            Ok(()) => Ok(bundle),
            Err(e) => {
                let _ = bundle.delete();
                Err(e)
            }
        }
    }

    fn populate(&self, opts: &BundleOptions) -> Result<()> {
        mkdir_all(self.rootfs(), 0o711)?;

        mkdir_all(opts.root_dir.join(&opts.namespace), 0o711)?;
        if self.work_dir.exists() {
            std::fs::remove_dir_all(&self.work_dir).map_err(|e| Error::io(&self.work_dir, e))?;
        }
        mkdir(&self.work_dir, 0o711)?;

        #[cfg(unix)]
        {
            let link = self.path.join("work");
            std::os::unix::fs::symlink(&self.work_dir, &link).map_err(|e| Error::io(&link, e))?;
        }

        let config = self.path.join(CONFIG_FILE_NAME);
        std::fs::write(&config, &opts.config_json).map_err(|e| Error::io(&config, e))?;

        self.create_log_fifo()?;
        Ok(())
    }

    /// Creates `<bundle>/log` as a FIFO.
    ///
    /// This must exist before the shim is spawned. The shim daemon opens it
    /// write-only and redirects its stderr there, which blocks until a reader
    /// appears; see [`Bundle::open_log`].
    #[cfg(unix)]
    fn create_log_fifo(&self) -> Result<()> {
        use nix::sys::stat::Mode;

        let path = self.log_fifo();
        match nix::unistd::mkfifo(&path, Mode::from_bits_truncate(0o700)) {
            Ok(()) => Ok(()),
            Err(nix::errno::Errno::EEXIST) => Ok(()),
            Err(e) => Err(Error::io(path, std::io::Error::from(e))),
        }
    }

    #[cfg(not(unix))]
    fn create_log_fifo(&self) -> Result<()> {
        Ok(())
    }

    /// Opens the log FIFO for reading.
    ///
    /// Opened read-write rather than read-only so the call does not block
    /// waiting for the shim to open the write end, and so the reader does not
    /// see EOF each time the shim closes it.
    ///
    /// The returned handle must be held for as long as the shim runs.
    #[cfg(unix)]
    pub fn open_log(&self) -> Result<std::fs::File> {
        use std::os::unix::fs::OpenOptionsExt;

        let path = self.log_fifo();
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc_o_nonblock())
            .open(&path)
            .map_err(|e| Error::io(path, e))
    }

    /// Loads an existing bundle.
    pub fn load(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let work_dir = std::fs::read_link(path.join("work")).unwrap_or_else(|_| path.join("work"));
        if !path.is_dir() {
            return Err(Error::io(
                &path,
                std::io::Error::from(std::io::ErrorKind::NotFound),
            ));
        }
        Ok(Bundle { path, work_dir })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn work_dir(&self) -> &Path {
        &self.work_dir
    }

    pub fn rootfs(&self) -> PathBuf {
        self.path.join("rootfs")
    }

    pub fn log_fifo(&self) -> PathBuf {
        self.path.join(LOG_FILE_NAME)
    }

    /// Records which shim binary this bundle was started with.
    pub fn write_shim_binary_path(&self, runtime: &Path) -> Result<()> {
        let path = self.path.join(SHIM_BINARY_PATH_FILE_NAME);
        std::fs::write(&path, runtime.as_os_str().as_encoded_bytes())
            .map_err(|e| Error::io(path, e))
    }

    /// Reads back the shim binary recorded by [`Bundle::write_shim_binary_path`].
    pub fn shim_binary_path(&self) -> Option<PathBuf> {
        std::fs::read(self.path.join(SHIM_BINARY_PATH_FILE_NAME))
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
    }

    /// Removes the bundle and its work directory.
    pub fn delete(&self) -> Result<()> {
        let mut first_err = None;
        for dir in [self.work_dir.as_path(), self.path.as_path()] {
            if let Err(e) = remove_dir_all_if_exists(dir) {
                first_err.get_or_insert(e);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

#[cfg(unix)]
fn libc_o_nonblock() -> i32 {
    // O_NONBLOCK, spelled out to avoid a libc dependency for one constant.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        0o4000
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        0o0004
    }
}

fn remove_dir_all_if_exists(dir: &Path) -> Result<()> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::io(dir, e)),
    }
}

fn mkdir(path: impl AsRef<Path>, mode: u32) -> Result<()> {
    let path = path.as_ref();
    let mut builder = std::fs::DirBuilder::new();
    set_mode(&mut builder, mode);
    builder.create(path).map_err(|e| Error::io(path, e))
}

fn mkdir_all(path: impl AsRef<Path>, mode: u32) -> Result<()> {
    let path = path.as_ref();
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    set_mode(&mut builder, mode);
    builder.create(path).map_err(|e| Error::io(path, e))
}

fn set_mode(builder: &mut std::fs::DirBuilder, mode: u32) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(mode);
    }
    #[cfg(not(unix))]
    {
        let _ = (builder, mode);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(tmp: &Path, id: &str) -> BundleOptions {
        BundleOptions {
            state_dir: tmp.join("state"),
            root_dir: tmp.join("root"),
            namespace: "default".into(),
            id: id.into(),
            config_json: br#"{"ociVersion":"1.0.0"}"#.to_vec(),
        }
    }

    #[test]
    fn creates_expected_layout() {
        let tmp = tempfile::tempdir().unwrap();
        let bundle = Bundle::create(opts(tmp.path(), "c1")).unwrap();

        assert_eq!(bundle.path(), tmp.path().join("state/default/c1"));
        assert!(bundle.rootfs().is_dir());
        assert!(bundle.path().join(CONFIG_FILE_NAME).is_file());
        assert_eq!(bundle.work_dir(), tmp.path().join("root/default/c1"));
        assert!(bundle.work_dir().is_dir());

        #[cfg(unix)]
        {
            assert_eq!(
                std::fs::read_link(bundle.path().join("work")).unwrap(),
                bundle.work_dir()
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn log_is_a_fifo_and_opens_without_blocking() {
        use std::os::unix::fs::FileTypeExt;

        let tmp = tempfile::tempdir().unwrap();
        let bundle = Bundle::create(opts(tmp.path(), "c1")).unwrap();

        let meta = std::fs::metadata(bundle.log_fifo()).unwrap();
        assert!(meta.file_type().is_fifo(), "log must be a FIFO");

        // Opening read-write must not block even though nothing has opened the
        // write end. A read-only open would hang here, which is exactly the
        // failure mode this guards against.
        let _log = bundle.open_log().unwrap();
    }

    #[test]
    fn rejects_bad_ids() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(Bundle::create(opts(tmp.path(), "")).is_err());
        assert!(Bundle::create(opts(tmp.path(), "a/b")).is_err());
    }

    #[test]
    fn delete_removes_both_directories() {
        let tmp = tempfile::tempdir().unwrap();
        let bundle = Bundle::create(opts(tmp.path(), "c1")).unwrap();
        bundle.delete().unwrap();
        assert!(!bundle.path().exists());
        assert!(!bundle.work_dir().exists());
        // Deleting twice is not an error.
        bundle.delete().unwrap();
    }

    #[test]
    fn records_shim_binary_path() {
        let tmp = tempfile::tempdir().unwrap();
        let bundle = Bundle::create(opts(tmp.path(), "c1")).unwrap();
        assert_eq!(bundle.shim_binary_path(), None);
        bundle
            .write_shim_binary_path(Path::new("/usr/bin/containerd-shim-nerdbox-v1"))
            .unwrap();
        assert_eq!(
            bundle.shim_binary_path(),
            Some(PathBuf::from("/usr/bin/containerd-shim-nerdbox-v1"))
        );
    }

    #[test]
    fn create_unwinds_on_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let mut o = opts(tmp.path(), "c1");
        // A file where the work directory's parent needs to be makes populate
        // fail after the bundle directory already exists.
        std::fs::create_dir_all(tmp.path().join("root")).unwrap();
        std::fs::write(tmp.path().join("root/default"), b"not a dir").unwrap();
        o.root_dir = tmp.path().join("root");

        assert!(Bundle::create(o).is_err());
        assert!(
            !tmp.path().join("state/default/c1").exists(),
            "partial bundle must not be left behind"
        );
    }
}
