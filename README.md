# MiniRedis

A Redis-compatible (subset) in-memory database written in **core Java**, with no frameworks or external libraries.

`Java 17+` · `RESP protocol` · `Lock striping` · `Write-ahead log` · `Primary-replica replication`

## Features
- **Data types:** strings, lists, sets, hashes, sorted sets
- **Expiry:** TTL with lazy checks and a background cleaner
- **Concurrency:** 32 independently locked shards
- **Transactions:** `MULTI` / `EXEC` / `DISCARD`
- **Durability:** write-ahead log, crash recovery, `COMPACT`
- **Replication:** snapshot sync followed by a live write stream
- **Extras:** LRU eviction, password auth, `INFO` stats

## Architecture
```mermaid
flowchart TD
    C[Client] -->|RESP over TCP| S[DatabaseServer]
    S --> Se[Session: AUTH and MULTI]
    Se --> H[CommandHandler]
    H --> E[StorageEngine: 32 shards]
    H --> W[(Write-ahead log)]
    H --> R[ReplicationHub]
    R -->|snapshot + stream| F[Replica]
    T[TTLManager] --> E
```

## Quick start
| Task | Linux / macOS | Windows |
|---|---|---|
| Run tests | `./build.sh test` | `build.bat test` |
| Start server | `./build.sh server` | `build.bat server` |
| Benchmark | `./build.sh bench` | `build.bat bench` |

```
$ redis-cli -p 6379
127.0.0.1:6379> SET name miniredis EX 60
OK
127.0.0.1:6379> ZADD board 50 asha 90 ravi
(integer) 2
127.0.0.1:6379> ZRANGE board 0 -1 WITHSCORES
1) "asha"
2) "50"
3) "ravi"
4) "90"
```

### Replication
Build once with `./build.sh test`, then use two terminals:
```
java -cp out miniredis.server.DatabaseServer --port 6379
java -cp out miniredis.server.DatabaseServer --port 6380 --replicaof 127.0.0.1:6379
```

## Configuration
| Option | Default | Meaning |
|---|---|---|
| `--host` | `127.0.0.1` | Bind address (non-local needs a password) |
| `--port` | `6379` | TCP port |
| `--shards` | `32` | Number of lock stripes |
| `--wal` | `miniredis.wal` | Log file, or `none` |
| `--fsync` | `everysec` | `always`, `everysec` or `no` |
| `--maxkeys` | `0` | LRU key limit, `0` = unlimited |
| `--password` | empty | Enables `AUTH` |
| `--replicaof` | `none` | Primary as `host:port` |

## Commands
| Group | Commands |
|---|---|
| Strings | `SET` (NX, XX, EX, PX), `GET`, `INCR`, `DECR` |
| Keys | `DEL`, `EXISTS`, `TYPE`, `KEYS *`, `DBSIZE`, `FLUSHALL` |
| TTL | `EXPIRE`, `PEXPIRE`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LINDEX`, `LSET`, `LRANGE` |
| Sets | `SADD`, `SREM`, `SISMEMBER`, `SMEMBERS`, `SCARD` |
| Hashes | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HLEN` |
| Sorted sets | `ZADD`, `ZREM`, `ZSCORE`, `ZRANK`, `ZRANGE` (WITHSCORES), `ZCARD` |
| Transactions | `MULTI`, `EXEC`, `DISCARD` |
| Server | `PING`, `ECHO`, `QUIT`, `AUTH`, `INFO`, `COMPACT` |

## Design decisions
- **HashMap + `ReentrantLock` per shard**, not `ConcurrentHashMap`: commands like `INCR` are several steps that must be atomic.
- **Deadlock-free global operations:** all shard locks are always taken in the same order.
- **Circular buffer for lists:** amortised O(1) push and pop, O(1) index access.
- **Skip list with spans for sorted sets:** average O(log n) insert, delete and rank.
- **Deterministic replay:** expiry times are logged as absolute timestamps and expired keys as `DEL`.
- **No gap in replication:** a replica is registered while all shard locks are held, so no write falls between snapshot and stream.

## Project structure
```
src/miniredis/
  server/       TCP server, client sessions
  protocol/     RESP parser and replies
  commands/     command execution
  storage/      shards, ring buffer, skip list
  expiry/       TTL cleaner
  persistence/  write-ahead log
  replication/  primary and replica
  benchmark/    in-process benchmark
test/           tests in plain Java
```

## Benchmarks
`./build.sh bench` measures the engine in-process (no network or log), comparing 1 lock with 32. Add results from your own machine here:

| CPU / cores | Shards | Threads | Ops/sec | p99 (µs) |
|---|---|---|---|---|
| | | | | |

## Limitations
- Implements a subset of Redis. No TLS, `WATCH` or pub/sub.
- Replication is asynchronous, with no failover, and every reconnect does a full resync.
- `COMPACT` and replica snapshots pause writes while they run.
- Eviction limits key count, not bytes, and is approximate.
- With `--fsync everysec`, a power failure can lose about a second of writes.
