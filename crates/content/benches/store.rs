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

//! Benchmarks of the store's hot paths (design §17).

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use containerd_content::{
    store::{Config, EndpointSpec, Store, ROOT},
    Digest,
};
use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn unique(size: usize) -> Vec<u8> {
    let n = NEXT.fetch_add(1, Ordering::Relaxed).to_le_bytes();
    let mut data = vec![0u8; size];
    data[..8].copy_from_slice(&n);
    data
}

fn store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(Config::new(dir.path().join("state"))).unwrap();
    (dir, store)
}

fn commit(store: &Store, data: &[u8]) -> Digest {
    let root = store.root();
    let r#ref = format!("r{}", NEXT.fetch_add(1, Ordering::Relaxed));
    let mut w = store
        .writer(&root, &r#ref, Some(data.len() as u64), None)
        .unwrap();
    // containerd's proxy writes in chunks of 8 MiB.
    for chunk in data.chunks(8 << 20) {
        w.write(chunk).unwrap();
    }
    w.commit(data.len() as u64, None).unwrap()
}

fn write(c: &mut Criterion) {
    let (_dir, store) = store();
    let mut group = c.benchmark_group("write");
    for size in [4 << 10, 1 << 20, 64 << 20] {
        group.throughput(Throughput::Bytes(size as u64));
        group.sample_size(if size > 1 << 20 { 10 } else { 50 });
        group.bench_function(format!("{size}"), |b| {
            b.iter_batched(
                || unique(size),
                |data| commit(&store, &data),
                BatchSize::LargeInput,
            )
        });
    }
}

/// Operations measured per sample when each needs a commit to set up.
/// Commits sync to disk, so setting up as many operations as criterion asks
/// for would take far longer than measuring them.
const SETUP_CAP: u64 = 200;

/// Times `run` over at most SETUP_CAP inputs from `setup`, and scales the
/// time to `iters`.
fn capped<T>(iters: u64, mut setup: impl FnMut() -> T, mut run: impl FnMut(&T)) -> Duration {
    let n = iters.clamp(1, SETUP_CAP);
    let inputs: Vec<T> = (0..n).map(|_| setup()).collect();
    let start = Instant::now();
    for input in &inputs {
        run(input);
    }
    start.elapsed().mul_f64(iters as f64 / n as f64)
}

fn info(c: &mut Criterion) {
    let (_dir, store) = store();
    let root = store.root();
    let held = commit(&store, &unique(1024));
    let missing = Digest::of(b"missing");
    let child = store
        .create_endpoint(ROOT, "child", EndpointSpec::default())
        .unwrap();
    let child = store.holder(child.id()).unwrap();
    c.bench_function("info/hit", |b| b.iter(|| store.info(&root, &held).unwrap()));
    c.bench_function("info/miss", |b| {
        b.iter(|| store.info(&child, &missing).unwrap_err())
    });
    c.bench_function("info/take_from_scope", |b| {
        b.iter_custom(|iters| {
            capped(
                iters,
                || commit(&store, &unique(1024)),
                |d| {
                    store.info(&child, d).unwrap();
                },
            )
        })
    });
}

fn delete(c: &mut Criterion) {
    let (_dir, store) = store();
    let root = store.root();
    c.bench_function("delete", |b| {
        b.iter_custom(|iters| {
            let elapsed = capped(
                iters,
                || commit(&store, &unique(1024)),
                |d| store.delete(&root, d).unwrap(),
            );
            store.cleanup().unwrap();
            elapsed
        })
    });
    // Per blob a cleanup removes.
    c.bench_function("cleanup", |b| {
        b.iter_custom(|iters| {
            let n = iters.clamp(1, SETUP_CAP);
            for _ in 0..n {
                let d = commit(&store, &unique(1024));
                store.delete(&root, &d).unwrap();
            }
            let start = Instant::now();
            store.cleanup().unwrap();
            start.elapsed().mul_f64(iters as f64 / n as f64)
        })
    });
}

fn list(c: &mut Criterion) {
    let (_dir, store) = store();
    let root = store.root();
    for _ in 0..2_000 {
        commit(&store, &unique(256));
    }
    c.bench_function("list/2000", |b| b.iter(|| store.list(&root).unwrap()));
}

criterion_group!(benches, write, info, delete, list);
criterion_main!(benches);
