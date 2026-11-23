//! ADB#3: a node holding FlowR's engine store (the system partition on a cluster)
//! archives a checkpoint close to its log's tip even when a space's journal table
//! has never been folded (its rows only in the MemWAL). Before the fix the journal's
//! `_meta` offset (0) held the floor at 0, no checkpoint point was ever written, and
//! every takeover replayed the whole log. A restore from the point brings back the
//! platform tables and the engine's runs with only the tail to replay.
//!
//! Own test binary: it sets `ADB_COLD_URI` for the process (a local directory
//! stands in for the bucket).

use std::time::Duration;

use adb_core::log::{Effect, PartitionId};
use adb_executor::{Engine, LocalEngine};
use adb_log::{LocalWal, Log, WalConfig};
use flowr_storage::engine::*;
use serde_json::{json, Value};

const LEASE: Duration = Duration::from_secs(30);

fn new_run(ns: &str) -> NewRun {
    NewRun {
        run_id: uuid::Uuid::now_v7(),
        namespace: ns.into(),
        flow: "f".into(),
        version: "1".into(),
        def_hash: "h".into(),
        parent_run_id: None,
        durability: Durability::Durable,
        debug: false,
        breakpoints: None,
        principal: json!({ "id": "u" }),
        trigger: "api".into(),
        input: json!({ "x": 1 }),
        deadline_at: None,
        dedupe_key: None,
    }
}

fn step(key: &str, n: u64) -> Record {
    Record::StepCompleted {
        step_key: key.into(),
        attempt: 0,
        output: json!({ "n": n }),
        context: Value::Null,
        class: StepClass::Pure,
        duration_us: 1000,
        directive: String::new(),
        input: Value::Null,
        at: None,
    }
}

fn user(id: &str) -> serde_json::Map<String, Value> {
    json!({ "id": id, "name": format!("user {id}") }).as_object().unwrap().clone()
}

/// The newest checkpoint point under `{cold}/p0/points`.
fn last_point(cold: &std::path::Path) -> Option<Value> {
    let dir = cold.join("p0/points");
    let mut names: Vec<_> = std::fs::read_dir(&dir).ok()?.flatten().map(|e| e.path()).collect();
    names.sort_by_key(|p| p.file_name().unwrap().to_string_lossy().split_once('-').map(|(_, f)| f.to_string()).unwrap_or_default());
    Some(serde_json::from_slice(&std::fs::read(names.last()?).unwrap()).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_journal_not_folded_does_not_hold_the_checkpoint_back() {
    let dir = tempfile::tempdir().unwrap();
    let cold = tempfile::tempdir().unwrap();
    std::env::set_var("ADB_COLD_URI", format!("file://{}", cold.path().display()));
    std::env::set_var("ADB_ARCHIVE_EVERY_SECS", "3600");

    let wal_cfg = WalConfig { dir: dir.path().join("p0"), segment_bytes: 4096, sync: Default::default() };
    let wal: adb_executor::EngineLog = std::sync::Arc::new(LocalWal::open(PartitionId(0), wal_cfg.clone()).unwrap());
    let log = std::sync::Arc::clone(&wal);
    let (engine, _) = LocalEngine::durable_on(dir.path(), wal).await.unwrap();

    // Platform rows, as FlowR's platform tables.
    engine.platform_write(Effect::TableCreate { table: "users".into(), columns: vec!["id".into(), "name".into()] }).await.unwrap();
    for i in 0..20 {
        engine.platform_write(Effect::TableInsert { table: "users".into(), rows: vec![user(&format!("u{i}"))] }).await.unwrap();
    }
    // Runs with journal rows (steps), well below the journal's compaction threshold:
    // the journal table is never folded, its rows stay in the MemWAL.
    let s = engine.engine_store("default").unwrap();
    let mut runs = Vec::new();
    for i in 0..5 {
        let run = new_run("p");
        let id = run.run_id;
        let t = NewTask::start(&run);
        s.start(run, t).await.unwrap();
        let (lease, _, epoch) = s.claim_runs(DEFAULT_POOL, "w", 1, LEASE).await.unwrap().remove(0);
        s.commit_step(id, epoch, StepCommit { records: vec![step("/a", i), step("/b", i + 1)], checkpoint: None, outbox: vec![] }).await.unwrap();
        s.release(id, epoch, RunPhase::Completed, RunOutcome::default(), &lease).await.unwrap();
        runs.push(id);
    }
    // Then engine records without journal rows (a worker polling), and memory writes.
    for _ in 0..10 {
        s.claim_runs(DEFAULT_POOL, "w", 1, LEASE).await.unwrap();
    }
    for i in 0..20 {
        engine.query(&format!(r#"STORE INTO EPISODIC (bid_id = "b{i}", n = {i}) NAMESPACE "p""#), None).await.unwrap();
    }
    let tip = log.last_offset().0;

    engine.archive_now().await.unwrap();
    let point = last_point(cold.path()).expect("a checkpoint point: the engine's unfolded journal must not hold the floor at 0");
    let floor = point["floor"].as_u64().unwrap();
    eprintln!("tip {tip}, point {point}");
    assert!(floor + 5 >= tip, "the checkpoint covers (nearly) the whole log: floor {floor}, tip {tip}");
    let node = &point["node"];
    assert!(node["platform"]["lineage"].is_string() && node["engine"]["lineage"].is_string(), "{node}");

    // A fresh node restored from the point alone: the runs, their steps and the
    // platform rows are back, with only the tail above the floor replayed.
    let journal_before: Vec<_> = futures::future::join_all(runs.iter().map(|r| s.read_from(*r, 0))).await.into_iter().map(|r| r.unwrap().len()).collect();
    drop(s);
    drop(engine);
    drop(log);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let fresh = tempfile::tempdir().unwrap();
    let cold_uri = format!("file://{}", cold.path().display());
    let stats = adb_executor::restore::restore_partition_from_object_storage(fresh.path(), &cold_uri, PartitionId(0), None).await.unwrap();
    eprintln!("restored {stats:?}");
    assert!(stats.platform_files > 0 && stats.engine_files > 0, "{stats:?}");
    assert!(stats.log_starts_at + 5 >= tip, "only the tail is replayed: {stats:?}, tip {tip}");

    let wal: adb_executor::EngineLog = std::sync::Arc::new(LocalWal::open(PartitionId(0), WalConfig { dir: fresh.path().join("p0"), ..wal_cfg }).unwrap());
    let (back, _) = LocalEngine::durable_on(fresh.path(), wal).await.unwrap();
    let users = back.platform().unwrap().query("users", None, 100).await.unwrap();
    assert_eq!(users.iter().map(|b| b.num_rows()).sum::<usize>(), 20);
    let s = back.engine_store("default").unwrap();
    for (r, n) in runs.iter().zip(journal_before) {
        assert!(s.get(*r).await.unwrap().is_some(), "run {r} is back");
        assert_eq!(s.read_from(*r, 0).await.unwrap().len(), n, "run {r}'s journal is back");
    }
}
