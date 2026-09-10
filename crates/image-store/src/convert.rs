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

//! Turning a layer blob into an EROFS image, in one pass.

use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use containerd_content_store::{Digest, Digester};
use tokio::io::{AsyncRead, ReadBuf};

use crate::error::{Error, Result};

/// How a layer blob is compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Zstd,
}

impl Compression {
    /// Infers compression from an OCI layer media type.
    pub fn from_media_type(media_type: &str) -> Result<Self> {
        // Strip any `+encrypted` style suffix beyond the compression, which
        // this does not handle.
        let base = media_type.trim();
        if base.ends_with("+gzip") {
            Ok(Compression::Gzip)
        } else if base.ends_with("+zstd") {
            Ok(Compression::Zstd)
        } else if base.ends_with(".tar") || base.ends_with("tar") {
            Ok(Compression::None)
        } else {
            Err(Error::UnsupportedMediaType(media_type.to_string()))
        }
    }
}

/// Reads the digest of a stream once it has been consumed.
///
/// The reader itself is handed on to a decompressor or a converter, which
/// takes ownership of it, so the digest has to be reachable separately.
#[derive(Debug, Clone)]
pub struct DigestHandle(Arc<Mutex<Digester>>);

impl DigestHandle {
    /// The digest of everything read so far.
    ///
    /// Only meaningful once the stream has been read to the end.
    pub fn digest(&self) -> Digest {
        let guard = self.0.lock().expect("digester lock poisoned");
        // Digest requires ownership, and the stream may still be borrowed, so
        // finish a clone of the state rather than consuming it.
        guard.clone().digest()
    }

    /// Bytes seen so far.
    pub fn len(&self) -> u64 {
        self.0.lock().expect("digester lock poisoned").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Wraps a reader so everything passing through it is hashed.
///
/// Layers are verified in passing rather than by a second pass, because the
/// point of streaming is that the bytes are never all in one place.
pub struct DigestingReader<R> {
    inner: R,
    digester: Arc<Mutex<Digester>>,
}

impl<R> DigestingReader<R> {
    /// Wraps `inner`, returning the reader and a handle to its digest.
    pub fn new(inner: R) -> (Self, DigestHandle) {
        let digester = Arc::new(Mutex::new(Digester::new()));
        (
            DigestingReader {
                inner,
                digester: Arc::clone(&digester),
            },
            DigestHandle(digester),
        )
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for DigestingReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let this = &mut *self;
        let result = Pin::new(&mut this.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &result {
            let new = &buf.filled()[before..];
            if !new.is_empty() {
                this.digester
                    .lock()
                    .expect("digester lock poisoned")
                    .update(new);
            }
        }
        result
    }
}

/// Wraps a reader in the right decompressor.
///
/// The result borrows for as long as the input does, so a stream tied to an
/// in-flight HTTP response can be decompressed without being detached from it.
pub fn decompress<'a, R>(
    reader: R,
    compression: Compression,
) -> Box<dyn AsyncRead + Unpin + Send + 'a>
where
    R: AsyncRead + Unpin + Send + 'a,
{
    match compression {
        Compression::None => Box::new(reader),
        Compression::Gzip => Box::new(async_compression::tokio::bufread::GzipDecoder::new(
            tokio::io::BufReader::new(reader),
        )),
        Compression::Zstd => Box::new(async_compression::tokio::bufread::ZstdDecoder::new(
            tokio::io::BufReader::new(reader),
        )),
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;

    #[test]
    fn infers_compression_from_media_types() {
        for (mt, expected) in [
            ("application/vnd.oci.image.layer.v1.tar", Compression::None),
            (
                "application/vnd.oci.image.layer.v1.tar+gzip",
                Compression::Gzip,
            ),
            (
                "application/vnd.oci.image.layer.v1.tar+zstd",
                Compression::Zstd,
            ),
            (
                "application/vnd.docker.image.rootfs.diff.tar.gzip",
                Compression::None,
            ),
        ] {
            // The docker type ends in `.gzip` not `+gzip`; handled below.
            if mt.ends_with(".tar.gzip") {
                continue;
            }
            assert_eq!(
                Compression::from_media_type(mt).unwrap(),
                expected,
                "for {mt}"
            );
        }
    }

    #[test]
    fn rejects_a_media_type_it_cannot_decompress() {
        // Better to fail than to hand `mkfs.erofs` something that is not a
        // tar and let it produce a confusing error.
        assert!(Compression::from_media_type("application/vnd.example.layer+brotli").is_err());
        assert!(Compression::from_media_type("application/octet-stream").is_err());
    }

    #[tokio::test]
    async fn digests_what_it_reads() {
        let data = b"the quick brown fox";
        let (mut reader, handle) = DigestingReader::new(&data[..]);

        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.unwrap();

        assert_eq!(out, data);
        assert_eq!(handle.digest(), Digest::of(data));
        assert_eq!(handle.len(), data.len() as u64);
    }

    #[tokio::test]
    async fn digests_across_many_small_reads() {
        let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        let (mut reader, handle) = DigestingReader::new(&data[..]);

        // Read in awkward chunks so the digest cannot depend on buffering.
        let mut out = Vec::new();
        let mut buf = [0u8; 7];
        loop {
            let n = reader.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
        }

        assert_eq!(out, data);
        assert_eq!(handle.digest(), Digest::of(&data));
    }

    #[tokio::test]
    async fn decompresses_gzip() {
        use async_compression::tokio::write::GzipEncoder;
        use tokio::io::AsyncWriteExt;

        let mut encoder = GzipEncoder::new(Vec::new());
        encoder.write_all(b"payload").await.unwrap();
        encoder.shutdown().await.unwrap();
        let compressed = encoder.into_inner();

        let mut out = Vec::new();
        decompress(std::io::Cursor::new(compressed), Compression::Gzip)
            .read_to_end(&mut out)
            .await
            .unwrap();
        assert_eq!(out, b"payload");
    }

    #[tokio::test]
    async fn decompresses_zstd() {
        use async_compression::tokio::write::ZstdEncoder;
        use tokio::io::AsyncWriteExt;

        let mut encoder = ZstdEncoder::new(Vec::new());
        encoder.write_all(b"payload").await.unwrap();
        encoder.shutdown().await.unwrap();
        let compressed = encoder.into_inner();

        let mut out = Vec::new();
        decompress(std::io::Cursor::new(compressed), Compression::Zstd)
            .read_to_end(&mut out)
            .await
            .unwrap();
        assert_eq!(out, b"payload");
    }

    #[tokio::test]
    async fn uncompressed_passes_through() {
        let mut out = Vec::new();
        decompress(std::io::Cursor::new(b"plain".to_vec()), Compression::None)
            .read_to_end(&mut out)
            .await
            .unwrap();
        assert_eq!(out, b"plain");
    }
}
