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

//! Measures the latency of operations which sync to disk: commit and
//! delete, with and without labels, and cleanup after them. Criterion's
//! benchmarks cover the rest.
//!
//! ```text
//! cargo run --release -p containerd-content --example latency -- <dir> [ops]
//! ```
//!
//! `<dir>` should be on the filesystem being measured; tmpfs ignores syncs.

use std::time::{Duration, Instant};

use containerd_content::store::{Config, Labels, Store};

fn main() {
    let dir = std::env::args().nth(1).expect("usage: latency <dir> [ops]");
    let n: u32 = std::env::args()
        .nth(2)
        .map(|s| s.parse().unwrap())
        .unwrap_or(50);
    let store = Store::open(Config::new(format!("{dir}/state"))).unwrap();
    let root = store.root();
    let labeled = Labels::from([("containerd.io/gc.root".into(), "now".into())]);
    let mut freed = 0;
    let mut cleanup = Duration::ZERO;
    for (name, labels) in [("", Labels::new()), ("labeled ", labeled)] {
        let (mut commits, mut deletes) = (Vec::new(), Vec::new());
        for i in 0..n {
            let data = format!("{name}{i}").repeat(512);
            let t = Instant::now();
            let mut w = store
                .writer(&root, &format!("{name}r{i}"), None, None)
                .unwrap();
            w.write(data.as_bytes()).unwrap();
            let d = w.commit_with_labels(0, None, &labels).unwrap();
            commits.push(t.elapsed());
            let t = Instant::now();
            store.delete(&root, &d).unwrap();
            deletes.push(t.elapsed());
        }
        let t = Instant::now();
        freed += store.cleanup().unwrap().blobs.len();
        cleanup += t.elapsed();
        println!(
            "{name}commit p50 {:?} p99 {:?}",
            p(&mut commits, 0.5),
            p(&mut commits, 0.99)
        );
        println!(
            "{name}delete p50 {:?} p99 {:?}",
            p(&mut deletes, 0.5),
            p(&mut deletes, 0.99)
        );
    }
    println!("cleanup of {freed} blobs {cleanup:?}");
}

fn p(v: &mut [Duration], q: f64) -> Duration {
    v.sort();
    v[((v.len() - 1) as f64 * q) as usize]
}
