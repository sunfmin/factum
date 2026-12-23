//! The evidence ADR 0021 records, measured on the host it runs on:
//! `cargo run --release -p factum-sealed --example measure [dir]`.
//!
//! A file of 10,000 events; the median of 100 commits of one event each on
//! it; the median of 10 opens of it; then one work row renewed until a write
//! compacts the file, that write's time, and the file's size against the
//! bytes of what it holds. Last, 100 tables of 1,000 rows each, and the
//! median of 100 reads of one table's rows.

use std::time::{Duration, Instant as Clock};

use factum_core::{Instant, Position, RowOp, StreamId, Table, Uuid, Version, WorkKind};
use factum_sealed::SealedStore;

#[path = "../tests/drive/mod.rs"]
mod drive;
use drive::{KEY, claimed_row, event};
use factum_store::{Append, Batch, Store, Unit};
use serde_json::json;

/// Appends `n` events to a new stream, in one commit.
fn append(n: u64) -> Unit {
    let s = StreamId::new("order", Uuid::now_v7());
    Unit {
        appends: vec![Append {
            stream: s.clone(),
            expected: Version(0),
            events: (1..=n)
                .map(|v| {
                    event(
                        &s,
                        v,
                        json!({ "order": s.id, "total": v, "lines": ["tea", "cake"] }),
                    )
                })
                .collect(),
        }],
        ..Unit::default()
    }
}

fn median(mut d: Vec<Duration>) -> Duration {
    d.sort();
    d[d.len() / 2]
}

fn size(path: &std::path::Path) -> u64 {
    std::fs::metadata(path).unwrap().len()
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let dir = std::env::args()
        .nth(1)
        .map_or_else(std::env::temp_dir, Into::into);
    let path = dir.join(format!(
        "factum-sealed-measure-{}.sealed",
        std::process::id()
    ));
    let store = SealedStore::open(&path, KEY).unwrap();
    for _ in 0..99 {
        store.commit(append(100)).await.unwrap();
    }
    let mut commits = Vec::new();
    for _ in 0..100 {
        let t = Clock::now();
        store.commit(append(1)).await.unwrap();
        commits.push(t.elapsed());
    }
    println!("commit of 1 event on 10,000: median {:?}", median(commits));

    let opens = (0..10).map(|_| {
        let t = Clock::now();
        drop(SealedStore::open(&path, KEY).unwrap());
        t.elapsed()
    });
    let open = median(opens.collect());
    println!("open of {} bytes: median of 10 {open:?}", size(&path));

    let (id, lease) = claimed_row(&store, 300).await;
    let mut writes = Vec::new();
    for i in 1.. {
        let before = size(&path);
        let t = Clock::now();
        let renew = store.renew(WorkKind::Task, id, lease, Instant(0), Instant(i));
        assert!(renew.await.unwrap());
        let took = t.elapsed();
        if size(&path) < before {
            println!(
                "compaction: {took:?} for the write that did it (a write without: median {:?}); \
                 {before} bytes before, {} after",
                median(writes),
                size(&path)
            );
            break;
        }
        writes.push(took);
    }

    let log = store
        .read_log(Position::default(), usize::MAX)
        .await
        .unwrap();
    let work = store.work(WorkKind::Task, id).await.unwrap().unwrap();
    let held: usize = log
        .iter()
        .map(|e| serde_json::to_vec(e).unwrap().len())
        .sum::<usize>()
        + serde_json::to_vec(&work).unwrap().len();
    println!(
        "holds {} events and 1 work row, {held} bytes as JSON; the file is {} bytes",
        log.len(),
        size(&path)
    );

    rows(&store).await;
    drop(store);
    std::fs::remove_file(&path).unwrap();
    let mut lock = path.into_os_string();
    lock.push(".lock");
    std::fs::remove_file(lock).unwrap();
}

/// 100 tables of 1,000 rows each in one projection, then the median of 100
/// reads of one table's rows.
async fn rows(store: &SealedStore) {
    let names: Vec<String> = (0..100).map(|t| format!("t{t}")).collect();
    let tables: Vec<Table> = names.iter().map(|n| Table::new(n, &[])).collect();
    store.reset_projection("p", 1, "", &tables).await.unwrap();
    let at = store.checkpoint("p").await.unwrap().unwrap();
    for name in &names {
        let ops = (0..1000)
            .map(|k| RowOp::Put {
                table: name.clone(),
                key: format!("{k:04}"),
                row: json!({ "n": k }),
            })
            .collect();
        let batch = Batch {
            projection: "p".into(),
            from: at.clone(),
            to: Position::default(),
            ops,
            dead: Vec::new(),
            resolved: Vec::new(),
            stop: false,
        };
        store.apply_projection(batch).await.unwrap();
    }
    let mut reads = Vec::new();
    for _ in 0..100 {
        let t = Clock::now();
        let rows = store.rows("p", &at, "t50").await.unwrap();
        reads.push(t.elapsed());
        assert_eq!(rows.len(), 1000);
    }
    println!(
        "rows of one table of 1,000 among 100,000 rows in 100 tables: median of 100 {:?}",
        median(reads)
    );
}
