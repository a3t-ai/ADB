//! The system partition's takeover starts from its replica's warm reader (vc12 rolls:
//! a p64 takeover rebuilt the platform tables and FlowR's engine store from object
//! storage and replayed the log — over an hour with every A3T call failing). Node 1
//! owns every partition, node 2 is the replica and keeps a reader of the system
//! partition (platform tables + engine store) up. Node 1 is lost; node 2 takes the
//! system partition over from that reader: every platform row and every run is there,
//! with no full restore.
//!
//! Its own test binary: it sets `ADB_COLD_URI`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use adb_cluster::map::{Assignment, ControlCmd, NodeId, Partition, PartitionMap};
use adb_core::log::Effect;
use adb_executor::partitioned::PartitionedEngine;
use adb_executor::remote::{LocalPeers, Placement};
use adb_executor::Engine;
use flowr_storage::engine::*;
use serde_json::{json, Value};

struct Static {
    me: NodeId,
    map: RwLock<Arc<PartitionMap>>,
    leased: AtomicBool,
}

impl Placement for Static {
    fn me(&self) -> NodeId {
        self.me
    }
    fn map(&self) -> Arc<PartitionMap> {
        Arc::clone(&self.map.read().unwrap())
    }
    fn leased(&self) -> bool {
        self.leased.load(Ordering::SeqCst)
    }
}

const PARTITIONS: Partition = 4;
const LEASE: Duration = Duration::from_secs(30);

fn map(owner: NodeId, replica: NodeId, epoch: u64) -> PartitionMap {
    let mut m = PartitionMap::default();
    m.apply(&ControlCmd::Init { partitions: PARTITIONS }).unwrap();
    for n in 1..=3u64 {
        m.apply(&ControlCmd::Join { node: n, addr: format!("node{n}"), flight: None }).unwrap();
    }
    for p in m.all_partitions() {
        m.apply(&ControlCmd::Assign { partition: p, assignment: Assignment { owner: 1, replica: Some(2), epoch: 1 } }).unwrap();
        if epoch > 1 {
            m.apply(&ControlCmd::Assign { partition: p, assignment: Assignment { owner, replica: Some(replica), epoch } }).unwrap();
        }
    }
    m
}

fn new_run() -> NewRun {
    NewRun {
        run_id: uuid::Uuid::now_v7(),
        namespace: "p".into(),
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

fn user(i: usize) -> serde_json::Map<String, Value> {
    json!({ "id": format!("u{i}"), "name": format!("user {i}") }).as_object().unwrap().clone()
}

async fn users(node: &Arc<PartitionedEngine>, from: usize, to: usize) {
    for i in from..to {
        node.platform_write(Effect::TableInsert { table: "users".into(), rows: vec![user(i)] }).await.unwrap();
    }
}

async fn runs(node: &Arc<PartitionedEngine>, n: u64) -> Vec<uuid::Uuid> {
    let s = node.flowr_engine("default").expect("the system partition's owner has the engine store");
    let mut ids = Vec::new();
    for i in 0..n {
        let run = new_run();
        let id = run.run_id;
        let t = NewTask::start(&run);
        s.start(run, t).await.unwrap();
        let (lease, _, epoch) = s.claim_runs(DEFAULT_POOL, "w", 1, LEASE).await.unwrap().remove(0);
        s.commit_step(id, epoch, StepCommit { records: vec![step("/a", i), step("/b", i + 1)], checkpoint: None, outbox: vec![] }).await.unwrap();
        s.release(id, epoch, RunPhase::Completed, RunOutcome::default(), &lease).await.unwrap();
        ids.push(id);
    }
    ids
}

async fn user_count(node: &Arc<PartitionedEngine>) -> Option<usize> {
    let p = node.platform()?;
    Some(p.query("users", None, 1000).await.ok()?.iter().map(|b| b.num_rows()).sum())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_system_partitions_takeover_starts_from_its_replicas_reader() {
    let cold = tempfile::tempdir().unwrap();
    std::env::set_var("ADB_COLD_URI", format!("file://{}", cold.path().display()));
    std::env::set_var("ADB_CATALOG_TTL_MS", "0");
    std::env::set_var("ADB_ARCHIVE_EVERY_SECS", "3600");
    std::env::set_var("ADB_WAL_SEGMENT_MS", "3600000"); // segments only when asked
    let peers = LocalPeers::new();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let places: Vec<Arc<Static>> = (1..=3).map(|me| Arc::new(Static { me, map: RwLock::new(Arc::new(map(1, 2, 1))), leased: AtomicBool::new(true) })).collect();
    let mut nodes = Vec::new();
    for (i, place) in places.iter().enumerate() {
        let n = Box::pin(PartitionedEngine::open_cluster(dirs[i].path(), Arc::clone(place) as Arc<dyn Placement>, Arc::clone(&peers) as _)).await.unwrap();
        peers.add(&format!("node{}", i + 1), &n);
        nodes.push(n);
    }
    let sys = PARTITIONS;
    let owner = Box::pin(nodes[0].part(sys)).await.unwrap();

    // Platform rows and runs, checkpointed to object storage.
    nodes[0].platform_write(Effect::TableCreate { table: "users".into(), columns: vec!["id".into(), "name".into()] }).await.unwrap();
    users(&nodes[0], 0, 20).await;
    let mut ids = runs(&nodes[0], 5).await;
    Box::pin(owner.archive_now()).await.unwrap();

    // Node 2 (the replica) builds its reader of the system partition on its own.
    for _ in 0..400 {
        if nodes[1].has_reader(sys) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(nodes[1].has_reader(sys), "node 2 keeps a reader of the system partition");
    assert!(!nodes[2].has_reader(sys), "only the replica keeps one");

    // More writes: some shipped above the checkpoint, the last only on node 1 and in
    // node 2's memory.
    users(&nodes[0], 20, 30).await;
    ids.extend(runs(&nodes[0], 3).await);
    Box::pin(owner.ship_now()).await.unwrap();
    users(&nodes[0], 30, 35).await;
    ids.extend(runs(&nodes[0], 2).await);
    let journals: Vec<usize> = {
        let s = nodes[0].flowr_engine("default").unwrap();
        futures::future::join_all(ids.iter().map(|r| s.read_from(*r, 0))).await.into_iter().map(|r| r.unwrap().len()).collect()
    };
    drop(owner);

    // Node 1 is lost; node 2 owns everything at epoch 2.
    peers.remove("node1");
    for place in &places[1..] {
        *place.map.write().unwrap() = Arc::new(map(2, 3, 2));
    }
    let t0 = std::time::Instant::now();
    let mut got = None;
    for _ in 0..300 {
        got = user_count(&nodes[1]).await;
        if got == Some(35) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("system partition back on node 2 after {:?}", t0.elapsed());
    assert_eq!(got, Some(35), "every platform row, the unshipped ones too");
    assert!(nodes[1].takeovers_from_reader() >= 1, "the system partition's takeover started from node 2's reader");
    assert!(!nodes[1].has_reader(sys), "the reader became the partition");
    let s = nodes[1].flowr_engine("default").unwrap();
    for (r, n) in ids.iter().zip(journals) {
        assert!(s.get(*r).await.unwrap().is_some(), "run {r} is back");
        assert_eq!(s.read_from(*r, 0).await.unwrap().len(), n, "run {r}'s journal is back");
    }

    // The new owner takes platform writes and runs.
    users(&nodes[1], 35, 36).await;
    assert_eq!(user_count(&nodes[1]).await, Some(36));
    runs(&nodes[1], 1).await;
}
