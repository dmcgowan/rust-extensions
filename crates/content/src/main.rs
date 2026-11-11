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

//! Serves the content store to containerd as a proxy plugin.
//!
//! ```text
//! containerd-content --address <socket> --state <dir>
//! ```
//!
//! The root endpoint's blobs are in containerd's local layout under
//! `<dir>/root/blobs`, which containerd can read directly when configured
//! with `exports.blobs`.

use std::{path::PathBuf, sync::Arc};

/// Parses `--address <socket> --state <dir>`.
fn parse_args() -> Result<(String, PathBuf), Box<dyn std::error::Error>> {
    let usage = "usage: containerd-content --address <socket> --state <dir>";
    let (mut address, mut state) = (None, None);
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--address" => address = args.next(),
            "--state" => state = args.next().map(PathBuf::from),
            _ => return Err(usage.into()),
        }
    }
    match (address, state) {
        (Some(address), Some(state)) => Ok((address, state)),
        _ => Err(usage.into()),
    }
}

#[cfg(unix)]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use containerd_content::{
        endpoint::Endpoint,
        server,
        store::{Config, Store},
    };
    use tokio::net::UnixListener;
    use tokio_stream::wrappers::UnixListenerStream;

    simple_logger::SimpleLogger::new()
        .with_level(log::LevelFilter::Info)
        .init()?;

    let (socket, state) = parse_args()?;
    let store = Store::open(Config::new(state))?;
    let endpoint = Arc::new(Endpoint::new(store.clone(), store.root()));

    let _ = std::fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket)?;
    log::info!(
        "serving content on {socket}, blobs in {}",
        endpoint.holder().blobs_dir().display()
    );

    tonic::transport::Server::builder()
        .add_service(server(endpoint))
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

#[cfg(not(unix))]
fn main() {
    panic!("containerd-content only runs on unix");
}
