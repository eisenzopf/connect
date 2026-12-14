//! Isolated directory comparison. Run each ignored test in its own release
//! test process under /usr/bin/time -l, with CONNECT_DIRECTORY_ENTRIES set
//! to 1000, 100000 or 1000000. The payload is an Arc, not a simulated call.
//! Timings isolate map lookup and copying. Neither includes packet handling.
#![allow(clippy::unwrap_used)]
use connect_media::directory::Directory;
use std::{collections::BTreeMap, hint::black_box, sync::Arc, time::Instant};

trait Index: Clone + Default {
    fn blank() -> Self {
        Self::default()
    }
    fn lookup(&self, key: &String) -> Option<&Arc<usize>>;
    fn install(&mut self, key: String, value: Arc<usize>);
}

impl Index for Directory<String, Arc<usize>> {
    fn blank() -> Self {
        Self::by_name(String::as_str)
    }
    fn lookup(&self, key: &String) -> Option<&Arc<usize>> {
        self.get(key)
    }
    fn install(&mut self, key: String, value: Arc<usize>) {
        self.insert(key, value);
    }
}

impl Index for BTreeMap<String, Arc<usize>> {
    fn lookup(&self, key: &String) -> Option<&Arc<usize>> {
        self.get(key)
    }
    fn install(&mut self, key: String, value: Arc<usize>) {
        self.insert(key, value);
    }
}

// Exercise ordinary UUID-shaped connection IDs and scoped digest-shaped
// replacement targets. The second family has a much longer common prefix.
fn key(i: usize) -> String {
    let id = (i as u128).wrapping_mul(0x9e3779b97f4a7c15e71d63214fb48c03);
    if i % 2 == 0 {
        format!("conn_{id:032x}")
    } else {
        format!("replace-target-{id:032x}{id:032x}")
    }
}

fn measure<T: Index>(name: &str) {
    let count = std::env::var("CONNECT_DIRECTORY_ENTRIES")
        .unwrap_or_else(|_| "1000".into())
        .parse::<usize>()
        .unwrap();
    assert!(matches!(count, 1_000 | 100_000 | 1_000_000));
    let mut writer = T::blank();
    for id in 0..count {
        writer.install(key(id), Arc::new(id));
    }
    let stale = Arc::new(writer.clone());
    let mut latest = stale.clone();
    let middle = key(count / 2);
    let before = stale.lookup(&middle).unwrap();
    let mut writes = Vec::new();
    for i in 0..7 {
        let next = Arc::new(count + i);
        let start = Instant::now();
        writer.install(middle.clone(), next.clone());
        latest = Arc::new(writer.clone());
        writes.push(start.elapsed().as_nanos());
        assert!(Arc::ptr_eq(latest.lookup(&middle).unwrap(), &next));
        assert!(!Arc::ptr_eq(latest.lookup(&middle).unwrap(), before));
    }
    assert_eq!(**before, count / 2);
    let probes = 8_192;
    let mut random = 2212_u64;
    let mut reads = Vec::new();
    for _ in 0..21 {
        let ids = (0..probes)
            .map(|_| {
                random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                key((random >> 16) as usize % count)
            })
            .collect::<Vec<_>>();
        let start = Instant::now();
        for id in &ids {
            black_box(latest.lookup(id).unwrap());
        }
        reads.push(start.elapsed().as_nanos() / probes);
    }
    reads.sort_unstable();
    writes.sort_unstable();
    println!(
        "map={name} entries={count} reads_ns_per_lookup_batch_p50={} p95={} publish_ns_median={} writes_ns={writes:?}",
        reads[10], reads[19], writes[3]
    );
    black_box((&writer, &stale, &latest));
}

#[test]
#[ignore = "isolated release measurement with the previous publication structure"]
fn ordered_map_baseline() {
    measure::<BTreeMap<String, Arc<usize>>>("btree");
}

#[test]
#[ignore = "isolated release measurement with a retained old reader"]
fn shared_directory() {
    measure::<Directory<String, Arc<usize>>>("directory");
}
