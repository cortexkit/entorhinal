//! Run from the workspace root with a disposable copy, never the served store:
//! `ENTORHINAL_BENCH_DB=/absolute/path/store.db cargo test --workspace --locked memory_benchmark -- --ignored --nocapture`
//! Set `ENTORHINAL_BENCH_SEED=1` and name a nonexistent DB to create the synthetic
//! fixture, or set it to `only` to seed without timing. Reuse that file and its
//! adjacent `*.roots` folder for comparisons.

use std::{fs, hint::black_box, path::Path, sync::Barrier, thread, time::Instant};

use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use entorhinal_core::{catalog_use::Membership, RegisterRequest, RegistryStore};
use serde_json::{json, Value};

use crate::ProjectsHandler;

const RUNS: usize = 200;
const PROJECTS: usize = 50;
const AGENTS: usize = 70;
const PACKAGES: usize = 570;
const SESSIONS: usize = 200_000;
const OPEN: usize = 130;
const INCARNATION: &str = "memory-benchmark";

fn agent_id(i: usize) -> String {
    format!("agent_{i:016x}")
}

fn seed(store: &RegistryStore, db: &Path) {
    let roots = db.with_extension("roots");
    fs::create_dir(&roots).unwrap();
    for i in 0..PROJECTS {
        let root = roots.join(format!("project-{i}"));
        fs::create_dir(&root).unwrap();
        let root = RegistryStore::canonical_mutation_root(root.to_str().unwrap()).unwrap();
        store
            .register(RegisterRequest {
                project_id: Some(format!("pj-bench-{i}")),
                name: format!("Project {i}"),
                workspace_id: Some(format!("workspace-{}", i / 5)),
                roots: vec![root],
                ..Default::default()
            })
            .unwrap();
    }
    // Fixture-only rows: filling these tables in bulk keeps setup out
    // of the read timings, without adding SQL access outside RegistryStore.
    store.apply_entry("fixture.memory_benchmark", "{}", "fixture", None, |tx| {
        for i in 0..AGENTS {
            let id = agent_id(i);
            let name = format!("Fonso {i}");
            super::seed_agent(tx, &id, &name, None, false, false);
            if i < PROJECTS {
                tx.execute("UPDATE agent SET role='head',project_id=?1 WHERE agent_id=?2",
                    rusqlite::params![format!("pj-bench-{i}"), id])?;
            }
        }
        let publisher = "a".repeat(64);
        for i in 0..PACKAGES {
            let name = format!("@benchmark/ability-{i}");
            let pin = json!({
                "name": name, "version": "1.0.0", "kind": "ability", "root": true, "range": "=1.0.0",
                "manifest_sha256": format!("{i:064x}"), "archive_sha256": format!("{i:064x}"),
                "publisher_fingerprint": publisher
            });
            tx.execute("INSERT INTO catalog_install_lock(name,pin) VALUES(?1,?2)", [&name, &pin.to_string()])?;
            tx.execute("INSERT INTO catalog_install_pin(name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint,installed_by,set_at_ms)
                        VALUES(?1,'1.0.0','ability',?2,?2,?3,'person',1)",
                rusqlite::params![name, format!("{i:064x}"), publisher])?;
            let status = json!({"name":name,"version":"1.0.0","state":"available","sequence":1,
                "archive_sha256":pin["archive_sha256"],"publisher_key":publisher,
                "published_at":"2025-01-01T00:00:00Z"});
            tx.execute("INSERT INTO catalog_status(name,version,sequence,changed_at,published_at,signer_index,canonical,signature)
                        VALUES(?1,'1.0.0',1,'2025-01-01T00:00:00Z','2025-01-01T00:00:00Z',0,?2,'')",
                [&name, &status.to_string()])?;
        }
        tx.execute("WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i+1<?1)
            INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,ended_at_ms)
            SELECT 'launch',printf('launch-%08x',i),printf('agent_%016x',i%?3),'claude',printf('session-%08x',i),
                   printf('%s/project-%d',?4,i%?5),'orchestrator',i,CASE WHEN i>=?2 THEN i+1 END FROM n",
            rusqlite::params![SESSIONS as i64, OPEN as i64, AGENTS as i64, roots.to_str(), PROJECTS as i64])?;
        Ok(())
    }).unwrap();
    let fleet = store.agent_fleet_watch_snapshot(INCARNATION, None).unwrap();
    assert_eq!(fleet.fleet["agents"].as_array().unwrap().len(), AGENTS);
    assert_eq!(store.enumerate(None).unwrap().projects.len(), PROJECTS);
    assert_eq!(store.catalog_served_statuses().unwrap().len(), PACKAGES);
    let installed =
        serde_json::to_value(store.catalog_installed(Membership::Local(None)).unwrap()).unwrap();
    assert_eq!(installed["packages"].as_array().unwrap().len(), PACKAGES);
}

fn measure(threads: usize, operation: &str, work: impl Fn() + Sync) {
    let start = Barrier::new(threads);
    let mut samples = thread::scope(|scope| {
        let mut readers = Vec::new();
        for _ in 0..threads {
            let (work, start) = (&work, &start);
            readers.push(scope.spawn(move || {
                start.wait();
                (0..RUNS)
                    .map(|_| {
                        let at = Instant::now();
                        work();
                        at.elapsed().as_micros()
                    })
                    .collect::<Vec<_>>()
            }));
        }
        readers
            .into_iter()
            .flat_map(|reader| reader.join().unwrap())
            .collect::<Vec<_>>()
    });
    samples.sort_unstable();
    let p50 = samples[samples.len().div_ceil(2) - 1];
    let p95 = samples[(samples.len() * 95).div_ceil(100) - 1];
    println!("{threads:>7} | {operation:<24} | {p50:>8} | {p95:>8}");
}

fn print_sqlite(store: &RegistryStore, stage: &str) {
    for (i, [cache, schema, stmt]) in store
        .benchmark_sqlite_memory()
        .unwrap()
        .into_iter()
        .enumerate()
    {
        let label = if i == 0 {
            "writer".into()
        } else {
            format!("reader-{i}")
        };
        println!("SQLite {stage:<10} | {label:<8} | {cache:>8} | {schema:>8} | {stmt:>8}");
    }
}

#[test]
#[ignore = "manual latency and SQLite memory measurement, requires a disposable database"]
fn registry_memory_benchmark() {
    let path = std::env::var("ENTORHINAL_BENCH_DB").expect("set ENTORHINAL_BENCH_DB to a DB copy");
    let db = Path::new(&path);
    assert!(
        db.is_absolute(),
        "name the disposable database by absolute path"
    );
    let generate = std::env::var_os("ENTORHINAL_BENCH_SEED");
    assert_eq!(
        db.exists(),
        generate.is_none(),
        "seed a new path or benchmark an existing database copy"
    );
    let descriptor = StorageDescriptor {
        module_id: crate::MODULE_ID.into(),
        storage_namespace: crate::DEFAULT_STORAGE_NAMESPACE.into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite { path: path.clone() },
    };
    if let Some(generate) = generate {
        let store = RegistryStore::open(&descriptor).unwrap();
        seed(&store, db);
        if generate == "only" {
            return;
        }
    }
    let store = RegistryStore::open(&descriptor).unwrap();
    let runtime = crate::build_module_runtime().unwrap();
    let handler = ProjectsHandler::with_runtime(INCARNATION.into(), || 700);
    *handler.store.lock().unwrap() = Some(store.clone());
    println!("SQLite stage            | handle   |    cache |   schema |     stmt (bytes)");
    print_sqlite(&store, "opened");

    let fleet = store.agent_fleet_watch_snapshot(INCARNATION, None).unwrap();
    let ids = fleet.fleet["agents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["agentId"].as_str().unwrap())
        .collect::<Vec<_>>();
    // The served API accepts up to 64 Fonsos per call. Measure all chunks as
    // one sample so the result covers the complete fleet without changing it.
    let where_requests = ids
        .chunks(64)
        .map(|ids| json!({"agentIds":ids}))
        .collect::<Vec<_>>();
    println!(
        "{} Fonsos; {RUNS} samples per reader per operation; latencies in µs",
        ids.len()
    );
    println!("readers | operation                |      p50 |      p95");
    for threads in [1, 8] {
        measure(threads, "enumerate", || {
            black_box(store.enumerate(None).unwrap());
        });
        measure(threads, "fleet snapshot", || {
            black_box(store.agent_fleet_watch_snapshot(INCARNATION, None).unwrap());
        });
        measure(threads, "catalog_served_statuses", || {
            black_box(store.catalog_served_statuses().unwrap());
        });
        measure(threads, "where_many (all)", || {
            for params in &where_requests {
                black_box(handler.agent_where_many(params.clone()).unwrap());
            }
        });
        measure(threads, "catalog.installed", || {
            black_box(
                runtime
                    .block_on(handler.catalog_installed(
                        Value::Object(Default::default()),
                        tokio::time::Instant::now(),
                    ))
                    .unwrap(),
            );
        });
        print_sqlite(&store, &format!("after {threads}"));
    }
}
