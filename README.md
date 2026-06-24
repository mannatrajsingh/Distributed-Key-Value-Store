# Distributed Key-Value Database — Raft Consensus + LSM Storage Engine (C++17)

A fault-tolerant, distributed key-value database built from scratch in C++17.
It combines two systems:

- **Raft consensus** across a 3-node cluster — leader election, log replication,
  majority-quorum commit, persistent state, crash recovery.
- A from-scratch **LSM-tree storage engine** (a mini-LevelDB) that serves as the
  replicated state machine: WAL, sorted MemTable, immutable SSTables with sparse
  indexes and bloom filters, and compaction.

Raft orders and replicates commands; the LSM engine durably stores and serves
the resulting key-value state. Nodes talk to each other over HTTP/1.1 on raw
POSIX sockets. Only dependency: the single-header `nlohmann/json` (bundled in
`third_party/`).

This maps directly onto three named Google SWE qualifications at once —
**distributed systems**, **databases**, and **concurrency**.

---

## What works (and is tested)

Two test suites, **34 checks total, all passing**:

**LSM unit tests** (`tests/test_lsm.cpp`, 16 checks) — put/get/delete, overwrite,
tombstones across SSTables, multi-SSTable reads, **WAL crash recovery**,
compaction correctness, and a **40,000-op randomized property test** against a
`std::map` reference model.

**Integration test** (`tests/integration_test.cpp`, 18 checks) — spins up a real
in-process 3-node cluster (each node = Raft + LSM-backed KVStore + HTTP server
on a localhost port) and verifies:
- exactly one leader is elected
- SET / GET / overwrite / DELETE through the leader
- writes to a follower are rejected with a leader redirect
- the cluster keeps serving after a follower crash (2/3 majority)
- committed data is persisted by the LSM engine and **survives a full cluster
  restart** (LSM recovery + Raft log replay)
- every node shuts down cleanly — **no `std::terminate`**

---

## The crash bug, fixed

The original cluster crashed on background startup with *"terminate called
without an active exception."* Cause: the leader's heartbeat loop spawned
**detached** threads (`std::thread(...).detach()`); if the process exited while
one was still running, the C++ runtime called `std::terminate`.

Fix (in `src/raft.cpp`, `run_heartbeat_loop` / `send_heartbeats`): the heartbeat
loop now checks leadership *without* holding the lock, then spawns the per-peer
replication threads into a vector and **joins** them each tick. No detached
threads survive a heartbeat, so shutdown is always clean — verified by both the
integration test and the live cluster.

---

## Build

With CMake:
```bash
mkdir build && cd build
cmake .. && make
```

Or without CMake:
```bash
make            # builds server, client, integration_test, test_lsm, lsm_bench
```
Requires g++ with C++17 (tested on g++ 13) on Linux.

---

## Run & verify

**Run both test suites** (the fastest way to confirm correctness):
```bash
make test
```

**Run the storage-engine benchmark** (produces the real numbers for a resume):
```bash
make bench
```

**Run a live 3-node cluster** and talk to it:
```bash
make run-cluster                       # starts nodes on ports 8080/8081/8082
curl http://127.0.0.1:8080/status      # find the leader

# write/read through the leader (replace 8082 with the leader's port):
curl -X POST http://127.0.0.1:8082/kv/set \
     -d '{"key":"city","value":"Delhi","client_id":1,"seq":1}'
curl "http://127.0.0.1:8082/kv/get?key=city"

# or use the interactive client (it reports the leader on redirect):
./client 127.0.0.1 8080
#   kv> set name Mannat
#   kv> get name
#   kv> status
#   kv> quit

make stop-cluster                      # clean shutdown
```

---

## Architecture

```
client (curl / ./client)
        │  HTTP/1.1 + JSON
        ▼
┌──────────── 3-node cluster ────────────┐
│  node0:8080   node1:8081   node2:8082  │   peers talk over HTTP
│      └────────────┼────────────┘       │
│  each node:                            │
│    HttpServer  → routes RPCs + KV ops   │
│    RaftNode    → consensus (3 threads)  │
│    KVStore     → applies committed cmds │
│    LSMTree     → durable KV storage     │
│        WAL → MemTable → SSTables → compaction
└─────────────────────────────────────────┘
```

Write path: client → leader Raft `propose` → replicate to majority → commit →
`KVStore::apply` → `LSMTree::put` (WAL + MemTable → SSTable). Read path: leader
→ `LSMTree::get` (MemTable → SSTables newest→oldest, bloom-filtered).

---

## Benchmark (storage engine)

From `make bench` on the dev machine (1M keys) — **re-run and quote your own**:

| Metric | Result |
|---|---|
| Write throughput | ~200K ops/sec |
| Read throughput | ~820K ops/sec |
| GET latency (present) | avg 1.1 µs, **p99 1.8 µs** |
| Read amplification (absent) | **3.0 → 0.03** SSTables/lookup with bloom |
| Compaction reclaim | 99.7% on overwrite-heavy data |

---

## Layout

```
include/
  raft.h kvstore.h httpserver.h utils.h node_routes.h
  lsm/   common.h bloom.h wal.h sstable.h lsm_tree.h
src/
  raft.cpp kvstore.cpp httpserver.cpp utils.cpp server.cpp client.cpp
  sstable.cpp lsm_tree.cpp
tests/  integration_test.cpp  test_lsm.cpp
bench/  lsm_bench.cpp
config/ node0.json node1.json node2.json
scripts/ start_cluster.sh stop_cluster.sh
third_party/nlohmann/json.hpp
```

---

## Design notes & honest simplifications

These are deliberate, documented boundaries — good interview territory:
- MemTable is a `std::map`; a hand-written **skip list** is the classic upgrade.
- Compaction is **size-tiered** (merge all into one); **leveled** is the
  production design.
- HTTP server handles one request at a time per node (fine for a 3-node cluster);
  an epoll event loop is the scale path.
- GET is served only by the leader (linearizable-ish); follower lease reads are
  the next step.
- Each node's LSM persists committed state, and Raft replays its log on restart.
  Tying SSTable flushes to **Raft snapshots** (so the Raft log can be truncated)
  is the natural next feature — the LSM engine is exactly the snapshot mechanism.
- No log compaction/snapshotting, TLS, or dynamic membership (fixed 3 nodes).

---

## Resume entry

```
Distributed Key-Value Database (Raft Consensus + LSM Storage Engine)
Tech Stack: C++17, POSIX Sockets, pthreads

• Built a fault-tolerant distributed database from scratch in C++: Raft
  consensus across a 3-node cluster (leader election, log replication,
  majority-quorum commit, crash recovery) over a custom LSM-tree storage
  engine (WAL, MemTable, SSTables with sparse indexes + bloom filters,
  compaction) as the replicated state machine.
• Cluster elects a new leader in <600ms and keeps serving through any single
  node failure; committed data survives full-cluster restart via LSM recovery.
• Storage engine sustains ~200K write / ~820K read ops/sec with p99 GET latency
  of 1.8us; bloom filters cut SSTables scanned per absent lookup ~100x.
• Verified with a 34-check suite: a 40K-op randomized property test vs a
  reference model, plus an in-process 3-node test covering election, replication,
  follower-crash tolerance, and persistence across restart.
```
Replace the benchmark numbers with your own `make bench` output.
```
