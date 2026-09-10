//! Pulls an image and prints what was stored.
//!
//! ```text
//! cargo run -p containerd-image-store --example pull -- alpine:3.19 /tmp/store
//! ```

use containerd_image_store::ImageStore;
use containerd_oci_registry::{Client, Reference};
use oci_spec::image::PlatformBuilder;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let reference = args.next().unwrap_or_else(|| "alpine:3.19".to_string());
    let root = args
        .next()
        .unwrap_or_else(|| "/tmp/image-store".to_string());

    let store = ImageStore::open(&root).await?;
    let client = Client::new()?;
    let reference = Reference::parse(&reference)?;
    let platform = PlatformBuilder::default()
        .os(oci_spec::image::Os::Linux)
        .architecture(oci_spec::image::Arch::Amd64)
        .build()?;

    println!("pulling {reference} ...");
    let started = std::time::Instant::now();
    let record = store.pull(&client, &reference, &platform).await?;

    println!("\nimage    {}  (converted manifest)", record.id);
    println!("platform {}", record.platform());
    println!("config   {}", record.config);
    println!(
        "source   {} / {}",
        record.source.manifest, record.source.config
    );
    println!("layers");
    for (i, layer) in record.layers.iter().enumerate() {
        println!("  [{i}] {:>10} erofs   {}", layer.size, layer.erofs);
    }

    if std::env::var("SHOW_MANIFEST").is_ok() {
        let bytes = store.content().read_all(&record.manifest).await?;
        println!(
            "\n--- converted manifest ---\n{}",
            String::from_utf8_lossy(&bytes)
        );
    }
    println!("\ntook {:?}", started.elapsed());

    if std::env::var("PRUNE").is_ok() {
        let before = store.content().list().await?.len();
        let removed = store.prune().await?;
        println!(
            "prune: {removed} removed, {} of {before} blobs kept",
            store.content().list().await?.len()
        );
    }
    Ok(())
}
