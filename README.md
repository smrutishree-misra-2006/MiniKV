# MiniKV

A sharded, crash-recoverable in-memory key-value store with an HTTP interface, built from scratch in Python — inspired by the internals of systems like Redis and LevelDB.

Built to explore three core systems concepts in one project: **O(1) LRU caching**, **write-ahead-log (WAL) based crash recovery**, and **concurrency via key-space sharding**.

---

## Why this exists

Most "CRUD app" projects don't demonstrate systems-level thinking. MiniKV intentionally avoids using Redis, SQLite, or any existing KV library — every piece (LRU eviction, persistence, sharding, the HTTP layer, and the load tester) is implemented from first principles to show an understanding of the underlying tradeoffs.

## Features

- **O(1) get / put / delete** — `dict` + `OrderedDict` based LRU implementation
- **Crash-safe persistence** — every write is appended to a write-ahead log (WAL) and `fsync`'d to disk before being acknowledged; on restart, the store replays the WAL to recover state
- **Bounded recovery time** — periodic snapshotting compacts the WAL so restart time doesn't grow unboundedly with write volume
- **Sharded concurrency** — keys are hashed across N independent shards (each with its own lock + LRU + WAL), so operations on different keys can proceed in parallel instead of contending on a single global lock
- **HTTP interface** — `GET` / `PUT` / `DELETE` over a `ThreadingHTTPServer`, so the store can be load-tested like a real service
- **Built-in load tester** — a concurrent benchmarking script that reports real throughput and p50/p95/p99 latency

## Architecture

```mermaid
flowchart TD
    Client[HTTP Client] -->|GET/PUT/DELETE| Server[ThreadingHTTPServer]
    Server --> Router[Request Handler]
    Router -->|hash key| Shard0[Shard 0: MiniKV]
    Router -->|hash key| Shard1[Shard 1: MiniKV]
    Router -->|hash key| ShardN[Shard N: MiniKV]
    Shard0 --> WAL0[(WAL + Snapshot)]
    Shard1 --> WAL1[(WAL + Snapshot)]
    ShardN --> WALN[(WAL + Snapshot)]
```

Each shard is an independent `MiniKV` instance:

```
 ┌─────────────────────────────┐
 │           MiniKV            │
 │                              │
 │   OrderedDict (LRU order)    │
 │        ↑ get / put           │
 │        │                     │
 │   threading.Lock             │
 │        │                     │
 │   WAL.append() ──► wal.log   │  (fsync on every write)
 │        │                     │
 │   snapshot() ──► snapshot.json + truncate WAL
 └─────────────────────────────┘
```

### Write path
1. Acquire the shard's lock
2. Append the operation to the WAL, `fsync` to guarantee durability
3. Apply the change to the in-memory `OrderedDict`
4. If over capacity, evict the least-recently-used key

### Recovery path (on startup)
1. Load the last snapshot (if any) into memory
2. Replay every WAL entry written after that snapshot, in order
3. Re-apply LRU capacity limits

## Project structure

| File | Purpose |
|---|---|
| `kv_store.py` | Core `MiniKV` class — LRU cache + WAL persistence for a single shard |
| `sharded_kv.py` | `ShardedKV` — routes keys to shards via consistent hashing |
| `server.py` | HTTP server exposing the store over `GET`/`PUT`/`DELETE`/`/stats`/`/snapshot` |
| `load_test.py` | Concurrent load generator reporting throughput + latency percentiles |

## Usage

```bash
# Start the server (8 shards, 2000 keys capacity per shard)
python3 server.py --port 8000 --shards 8 --capacity 2000

# In another terminal:
curl -X PUT localhost:8000/key/hello -d '{"value":"world"}'
curl localhost:8000/key/hello
curl localhost:8000/stats
curl -X DELETE localhost:8000/key/hello

# Force a snapshot (compacts the WAL)
curl -X POST localhost:8000/snapshot
```

## Benchmark results

Run on a single machine, 20 concurrent client threads, 70/30 read/write mix, ~9 second run:

| Metric | Value |
|---|---|
| Throughput | 931 req/sec |
| p50 latency | 5.2 ms |
| p95 latency | 8.4 ms |
| p99 latency | 1020 ms |

```bash
python3 load_test.py --url http://localhost:8000 --threads 20 --duration 10 --write-ratio 0.3
```

**Finding:** p50/p95 latency is healthy, but p99 spikes sharply. Root cause: Python's GIL serializes thread execution under `ThreadingHTTPServer`, so under load, some requests queue behind CPU-bound work (JSON parsing, WAL fsync) even though the lock contention itself is low thanks to sharding. This points to `asyncio` (non-blocking I/O) or multiprocessing as the next architectural step for reducing tail latency — see Future Work.

## Design tradeoffs (interview talking points)

- **WAL `fsync` on every write** trades write throughput for durability — a production system might batch fsyncs or use `fdatasync`, accepting a small durability window for higher throughput.
- **Single lock per shard** is simple and correct but caps per-shard concurrency; more shards reduces contention probability but increases fixed overhead (more open file handles, more lock objects).
- **Hash-based sharding** doesn't support range queries or rebalancing without a consistent-hashing scheme; a real distributed version would need virtual nodes to handle shard count changes gracefully.
- **No replication** — this is a single-node design. A natural extension is leader-follower replication of the WAL to a standby node for high availability.

## Future work

- [ ] Switch the server to `asyncio` to reduce GIL-driven tail latency
- [ ] Add per-key TTL / expiry
- [ ] Batch WAL fsyncs for higher write throughput
- [ ] Add a Python client library wrapping the HTTP API
- [ ] Multi-node replication (leader-follower WAL shipping)

## License

MIT
