//! The SQLite store, held to the conformance suite: each scenario on its own
//! database file, each runner on its own connection to it. Each file starts
//! as factum wrote it before `work.taken_over`, a schema copied from that
//! release, never derived from the code here; the tests below hold such a
//! database, once opened, to the shape of a new one.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use factum::{Rejection, Store, StoreError, StreamId, Uuid};
use factum_conformance::{Backend, World, sub};
use factum_core::{fingerprint, schedule_key};
use factum_sqlite::SqliteStore;
use factum_store::{Answer, AnswerResult};
use rusqlite::Connection;
use serde_json::json;

/// The schema before the `work.taken_over` column, as released.
const BEFORE_14: &str = "
PRAGMA journal_mode = WAL;
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    stream TEXT NOT NULL,
    version INTEGER NOT NULL,
    kind TEXT NOT NULL,
    type_version INTEGER NOT NULL,
    data TEXT NOT NULL,
    meta TEXT NOT NULL,
    UNIQUE (stream, version)
);
CREATE TABLE IF NOT EXISTS answers (key TEXT PRIMARY KEY, answer TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS work (
    kind TEXT NOT NULL,
    id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    name TEXT NOT NULL,
    process TEXT,
    step TEXT,
    payload TEXT NOT NULL,
    due INTEGER NOT NULL,
    ordering_key TEXT,
    attempts INTEGER NOT NULL,
    lease TEXT,
    holder TEXT,
    lease_until INTEGER,
    claimed_at INTEGER,
    woken INTEGER,
    PRIMARY KEY (kind, id)
);
CREATE INDEX IF NOT EXISTS work_due ON work (kind, due);
CREATE INDEX IF NOT EXISTS work_name ON work (kind, name, ordering_key, seq);
CREATE TABLE IF NOT EXISTS paces (name TEXT, key TEXT, not_before INTEGER NOT NULL, PRIMARY KEY (name, key));
CREATE TABLE IF NOT EXISTS snapshots (stream TEXT PRIMARY KEY, version INTEGER NOT NULL, code TEXT NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS checkpoints (
    projection TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    schema TEXT NOT NULL,
    position INTEGER NOT NULL,
    stopped INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS projection_tables (projection TEXT, tbl TEXT, PRIMARY KEY (projection, tbl));
CREATE TABLE IF NOT EXISTS dead_letters (
    projection TEXT NOT NULL,
    position INTEGER NOT NULL,
    event TEXT NOT NULL,
    stream TEXT NOT NULL,
    version INTEGER NOT NULL,
    error TEXT NOT NULL
);
";

/// How factorium's host was repaired by hand on 2026-11-20.
const BY_HAND: &str = "ALTER TABLE work ADD COLUMN taken_over INTEGER NOT NULL DEFAULT 0";

static NEXT: AtomicU64 = AtomicU64::new(0);

fn new_path() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("factum-sqlite-schema-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{}.db", NEXT.fetch_add(1, Ordering::SeqCst)));
    let _ = std::fs::remove_file(&path);
    path
}

/// A database file as factum before #14 left it, then `extra`.
fn old_database(extra: &str) -> PathBuf {
    let path = new_path();
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(BEFORE_14).unwrap();
    conn.execute_batch(extra).unwrap();
    path
}

/// Every table's columns and every index's columns, and the data in `work`.
fn shape(path: &Path) -> Vec<String> {
    let conn = Connection::open(path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT m.type || ' ' || m.name || ': ' || group_concat(
                 p.name || ' ' || p.type || ' ' || p.\"notnull\" || ' ' || ifnull(p.dflt_value, '-') || ' ' || p.pk, ', ')
             FROM sqlite_master m, pragma_table_info(m.name) p
             WHERE m.type = 'table' AND m.name <> 'sqlite_sequence' GROUP BY m.name
             UNION ALL
             SELECT m.type || ' ' || m.name || ' on ' || m.tbl_name || ': ' || group_concat(ifnull(i.name, m.sql), ', ')
             FROM sqlite_master m, pragma_index_info(m.name) i
             WHERE m.type = 'index' GROUP BY m.name
             UNION ALL
             SELECT 'row ' || kind || ' ' || id || ' ' || taken_over FROM work
             ORDER BY 1",
        )
        .unwrap();
    stmt.query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

fn opened(path: &Path) -> Vec<String> {
    drop(SqliteStore::open(path).unwrap());
    shape(path)
}

#[test]
fn an_old_database_is_brought_to_the_schema_a_new_one_has() {
    let fresh = opened(&new_path());
    assert_eq!(opened(&old_database("")), fresh);
}

#[test]
fn a_database_given_taken_over_by_hand_opens_with_work_unchanged() {
    let path = old_database(&format!(
        "{BY_HAND}; INSERT INTO work (kind, id, seq, name, payload, due, attempts, taken_over)
         VALUES ('task', 'x', 1, 'pack', '{{}}', 0, 1, 1);"
    ));
    let work = |shape: Vec<String>| -> Vec<String> {
        let of_work = |l: &String| l.starts_with("table work:") || l.contains(" on work:");
        shape
            .into_iter()
            .filter(|l| of_work(l) || l.starts_with("row "))
            .collect()
    };
    let before = work(shape(&path));
    let once = opened(&path);
    assert_eq!(work(once.clone()), before);
    assert_eq!(opened(&path), once, "opening again changes nothing");
}

#[test]
fn a_database_with_kept_refusals_keeps_none_once_opened() {
    let refused = r#"{"fingerprint":"00000000-0000-0000-0000-000000000001","result":{"Rejected":{"code":"wait","message":"later"}}}"#;
    let applied = r#"{"fingerprint":"00000000-0000-0000-0000-000000000002","result":{"Applied":[{"stream":"order/x"}]}}"#;
    let path = old_database(&format!(
        "INSERT INTO answers (key, answer) VALUES ('r', '{refused}'), ('a', '{applied}');"
    ));
    drop(SqliteStore::open(&path).unwrap());
    // Nothing is kept per key beside the log: no answers table.
    assert!(!has_answers(&path));
}

/// Whether the database still has an `answers` table.
fn has_answers(path: &Path) -> bool {
    let conn = Connection::open(path).unwrap();
    let sql = "SELECT COUNT(*) > 0 FROM sqlite_master WHERE name = 'answers'";
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// Takes a database back to schema `version` with each answer kept as
/// factum before #40 kept it: a JSON copy, an applied one's events copied
/// whole; and no event's meta carrying a fingerprint (before #42).
fn with_copied_answers(path: &Path, version: u32, answers: &[(Uuid, Answer)]) {
    let conn = Connection::open(path).unwrap();
    if version < 4 {
        conn.execute_batch("DROP INDEX events_key").unwrap();
    }
    conn.execute_batch(&format!(
        "CREATE TABLE answers (key TEXT PRIMARY KEY, answer TEXT NOT NULL);
         PRAGMA user_version = {version};
         UPDATE events SET meta = json_remove(meta, '$.fingerprint');"
    ))
    .unwrap();
    for (key, answer) in answers {
        conn.execute(
            "INSERT INTO answers (key, answer) VALUES (?1, ?2)",
            rusqlite::params![key.to_string(), serde_json::to_string(answer).unwrap()],
        )
        .unwrap();
    }
}

/// Each row a schema version the copies were kept at: 3, as factum before
/// #40 left them; 5, as factorium's host had them, a binary from before #40
/// still writing after a later one had opened the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answers_kept_as_copies_answer_the_same_once_opened() {
    let mut failed = Vec::new();
    for version in [3, 5] {
        if tokio::spawn(copies_answer_the_same_once_opened(version))
            .await
            .is_err()
        {
            failed.push(version);
        }
    }
    assert!(failed.is_empty(), "copies kept at schema {failed:?}");
}

async fn copies_answer_the_same_once_opened(version: u32) {
    let w = World::new(&Sqlite);
    let e = w.engine("a");
    let o = factum_conformance::id();
    let placed = sub("order.place", json!({ "order": o, "total": 5 }));
    let first = e.submit(placed.clone()).await.unwrap();
    w.advance(factum_conformance::domain::EXPIRES_MS);
    e.settle().await.unwrap();
    let history = e.history(&StreamId::new("order", o)).await.unwrap();
    let scheduled = history.iter().find(|ev| ev.kind == "CommandScheduled");
    let expired = schedule_key(scheduled.unwrap().id);
    let print = |key: u128| Uuid::from_u128(key);
    let copies = [
        (
            placed.key,
            Answer {
                fingerprint: fingerprint(&placed.command, &placed.params),
                result: AnswerResult::Applied(first.events.clone()),
            },
        ),
        (
            expired,
            Answer {
                fingerprint: fingerprint("order.expire", &json!({ "order": o })),
                result: AnswerResult::Applied(
                    history
                        .iter()
                        .filter(|ev| ev.meta.key == Some(expired))
                        .cloned()
                        .collect(),
                ),
            },
        ),
        (
            print(2),
            Answer {
                fingerprint: print(2),
                result: AnswerResult::Applied(Vec::new()),
            },
        ),
        (
            print(3),
            Answer {
                fingerprint: print(3),
                result: AnswerResult::Rejected(Rejection::new("not_placed", "kept by a runner")),
            },
        ),
    ];
    let AnswerResult::Applied(cancelled) = &copies[1].1.result else {
        unreachable!()
    };
    assert_eq!(
        cancelled
            .iter()
            .map(|ev| ev.kind.as_str())
            .collect::<Vec<_>>(),
        ["OrderCancelled"]
    );
    with_copied_answers(w.store.path(), version, &copies);

    let opened = SqliteStore::open(w.store.path()).unwrap();
    for (key, copy) in &copies {
        let answer = opened.answer(*key).await.unwrap();
        // One that wrote no events, or a refusal, is no longer kept: its
        // key has no answer.
        let wrote = matches!(&copy.result, AnswerResult::Applied(e) if !e.is_empty());
        assert_eq!(answer.as_ref(), wrote.then_some(copy), "{key}");
    }
    let again = w.engine("again").submit(placed).await.unwrap();
    assert!(again.replayed);
    assert_eq!(again.events, first.events);
    // A submit since keeps no row either: its events are its answer.
    let next = sub(
        "order.place",
        json!({ "order": factum_conformance::id(), "total": 1 }),
    );
    assert!(
        !w.engine("next")
            .submit(next)
            .await
            .unwrap()
            .events
            .is_empty()
    );
    assert!(
        !has_answers(w.store.path()),
        "nothing is kept beside the log"
    );
}

/// Rows enough for 2,500 or so pages, for a schema step to delete.
const MANY_ANSWERS: &str =
    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 4000)
    INSERT INTO answers SELECT 'k' || i, json_object('pad', hex(randomblob(1000))) FROM n;";

/// The file's `auto_vacuum`, its pages and its free pages.
fn pages(path: &Path) -> (i64, i64, i64) {
    let conn = Connection::open(path).unwrap();
    let get = |p: &str| {
        conn.query_row(&format!("PRAGMA {p}"), [], |r| r.get(0))
            .unwrap()
    };
    (get("auto_vacuum"), get("page_count"), get("freelist_count"))
}

/// A file written before incremental auto_vacuum (ADR 0013) is made
/// incremental once, at open, by the one VACUUM that takes, which leaves
/// none of a step's deletes.
#[test]
fn a_file_written_before_44_is_vacuumed_once_at_open() {
    let path = old_database(MANY_ANSWERS);
    let (mode, before, _) = pages(&path);
    assert!(mode == 0 && before > 2000, "{mode} {before}");
    drop(SqliteStore::open(&path).unwrap());
    let (mode, after, free) = pages(&path);
    assert_eq!((mode, free), (2, 0), "incremental, no free page");
    assert!(after < 100, "{after} pages left of {before}");
}

/// What a schema step deletes in an incremental file is given back in
/// steps, one after a write, while the writes go on (ADR 0013).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pages_a_step_frees_are_given_back_while_writes_go_on() {
    let w = World::new(&Sqlite);
    let path = w.store.path().to_path_buf();
    // Back to schema 6, with the answers step 7 drops.
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(&format!(
        "CREATE TABLE answers (key TEXT PRIMARY KEY, answer TEXT NOT NULL);
         {MANY_ANSWERS} PRAGMA user_version = 6;"
    ))
    .unwrap();
    drop(conn);
    let (mode, before, _) = pages(&path);
    assert!(mode == 2 && before > 2000, "{mode} {before}");
    drop(SqliteStore::open(&path).unwrap());
    let (_, _, freed) = pages(&path);
    assert!(freed > 2000, "step 7 freed {freed} pages");
    let e = w.engine("a");
    let mut free = freed;
    for _ in 0..4 {
        let order = json!({ "order": factum_conformance::id(), "total": 5 });
        assert!(
            !e.submit(sub("order.place", order))
                .await
                .unwrap()
                .events
                .is_empty()
        );
        let (_, _, now) = pages(&path);
        assert!(
            now <= (free - 1000).max(0),
            "{now} free after a write, {free} before"
        );
        free = now;
    }
    drop((e, w));
    let (_, after, free) = pages(&path);
    assert!(
        free == 0 && after < before - 2000,
        "{after} pages ({free} free) of {before}"
    );
}

#[test]
fn a_database_of_a_newer_schema_is_refused_at_open() {
    let path = new_path();
    drop(SqliteStore::open(&path).unwrap());
    let known: u32 = Connection::open(&path)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    Connection::open(&path)
        .unwrap()
        .execute_batch(&format!("PRAGMA user_version = {}", known + 1))
        .unwrap();
    match SqliteStore::open(&path) {
        Err(e @ StoreError::NewerSchema { found, known: k }) => {
            assert_eq!((found, k), (known + 1, known));
            let said = e.to_string();
            assert!(
                said.contains(&found.to_string()) && said.contains(&k.to_string()),
                "{said}"
            );
        }
        Err(e) => panic!("refused with {e}, not NewerSchema"),
        Ok(_) => panic!("a newer schema was opened"),
    }
}

#[test]
fn a_file_that_is_no_database_is_refused_at_open_saying_why() {
    let path = new_path();
    std::fs::write(&path, "x".repeat(4096)).unwrap();
    match SqliteStore::open(&path) {
        Err(StoreError::Backend(said)) => {
            assert!(said.contains("not a database"), "{said}");
        }
        Err(e) => panic!("refused with {e}, not Backend"),
        Ok(_) => panic!("a file of no database was opened"),
    }
}

struct Sqlite;

impl Backend for Sqlite {
    type S = SqliteStore;
    fn open(&self) -> Arc<SqliteStore> {
        Arc::new(SqliteStore::open(old_database("")).unwrap())
    }
    fn reopen(&self, store: &Arc<SqliteStore>) -> Arc<SqliteStore> {
        Arc::new(SqliteStore::open(store.path()).unwrap())
    }
}

factum_conformance::suite!(Sqlite);
