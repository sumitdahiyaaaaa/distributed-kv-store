# Distributed Key-Value Store

An educational systems-programming prototype exploring the connection between concurrent request handling, durable state, and asynchronous primary/follower replication. It uses Python's standard library; no external packages are required.

## Architecture

```mermaid
flowchart LR
  Client -->|HTTP PUT/GET/DELETE| Primary
  Primary --> Lock[Serialized write lock]
  Lock --> WAL[Durable JSONL log]
  WAL --> Memory[In-memory map]
  WAL -->|Ordered replay| Follower
  Follower --> FWAL[Follower log]
  FWAL --> Replica[Replica map]
```

- A threaded HTTP server receives concurrent requests.
- A single write lock serializes sequence allocation and state changes.
- A write-ahead log is flushed and fsynced before the in-memory update and acknowledgment.
- The primary periodically obtains the follower's sequence number and replays missing operations. Replication is asynchronous, not a quorum.
- Restart replays the log; an incomplete final record is truncated. Complete corrupt records fail rather than silently skipping data.

## Run on your computer

Python 3.10+ is recommended. Start a follower in one terminal:

```bash
python3 store.py --role follower --port 8002 --wal data/follower.jsonl
```

Start the primary in a second terminal:

```bash
python3 store.py --port 8001 --wal data/primary.jsonl --follower http://127.0.0.1:8002
```

Use a third terminal to exercise the API:

```bash
curl -X PUT http://127.0.0.1:8001/kv/example -H 'Content-Type: application/json' -d '{"value":"hello"}'
curl http://127.0.0.1:8001/kv/example
curl http://127.0.0.1:8001/status
# After replication catches up:
curl http://127.0.0.1:8002/kv/example
curl -X DELETE http://127.0.0.1:8001/kv/example
```

A successful PUT acknowledges a local durable write. A follower can return stale data until replay completes. DELETE is idempotent at the value level, but each accepted mutation receives a sequence number.

## Verify and benchmark

```bash
python3 -m unittest discover -s tests -v
python3 benchmark.py --count 300
```

Six tests cover recovery, interrupted log tails, 100 concurrent writes, CRUD over HTTP, follower catch-up and rejection of conflicting/out-of-order events. See `benchmark-results.txt` for a measured local run. The benchmark measures direct durable writes with 1, 4 and 8 worker threads and excludes HTTP and replication. The filesystem may be virtualized; these results are not production capacity estimates.

## Limitations and next steps

- Static single-primary configuration; no leader election, consensus or automatic failover.
- No authentication or encryption; local loopback only. Never expose as-is to a public network.
- No snapshotting, log compaction, checksums, persistent request IDs or multi-key transactions.
- The prototype assumes one process per WAL and a follower with the same history. Divergent histories are not safely reconciled.
- Network retries are best effort. No exactly-once guarantee and no synchronous follower acknowledgment.
- Next experiments: measure HTTP latency under load, simulate follower downtime and recovery, add checksums and snapshotting, and compare synchronous versus asynchronous replication.

## Learning and attribution

Initial implementation, sample workloads, documentation and automated tests were generated with AI assistance. Review and extend the code before representing any part as independent work. Suggested exercises: explain the ordering of fsync and state updates, reproduce follower lag, add a compare-and-set operation and write a test for concurrent contention.
