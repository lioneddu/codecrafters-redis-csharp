# Redis server in C#

[![progress-banner](https://backend.codecrafters.io/progress/redis/4574c451-4133-4869-8a77-12f6273a0b3b)](https://app.codecrafters.io/users/codecrafters-bot?r=2qF)
![.NET 9](https://img.shields.io/badge/.NET-9.0-512BD4)

A Redis-compatible server written from scratch in C#, on top of raw TCP sockets and the RESP protocol.
Built as part of the [CodeCrafters "Build Your Own Redis"](https://codecrafters.io/challenges/redis) challenge, including the optional extensions.

## Features

| Area | Supported |
|---|---|
| Strings | `GET`, `SET` (with `PX`/`EX` expiry), `INCR`, `KEYS`, `TYPE` |
| Lists | `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP`, blocking `BLPOP` |
| Streams | `XADD` (explicit and auto-generated IDs), `XRANGE`, `XREAD` with `BLOCK` |
| Sorted sets | `ZADD`, `ZRANK`, `ZRANGE`, `ZCARD`, `ZSCORE`, `ZREM` |
| Geospatial | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` (geohash + Haversine distance) |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` (optimistic locking) |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`, subscribe-mode restrictions |
| Security | `AUTH`, `ACL` (runtime password changes) |
| Replication | Master–replica handshake (`PING` → `REPLCONF` → `PSYNC`), command propagation, offset tracking, `WAIT` |
| Persistence | RDB snapshot loading at startup, AOF append + replay (manifest-based) |

## Architecture

```
src/
├── Server/      TcpListener accept loop, per-client handler, startup config
├── Resp/        RESP parser and response builder
├── Commands/    CommandDispatcher: routes each command to its handler
├── DataStore.cs           In-memory data structures (single lock, Redis-like serial execution)
├── ReplicationManager.cs  Master/replica roles, handshake, propagation, ACKs
├── PersistenceManager.cs  RDB parsing and AOF append/replay
└── PubSubManager.cs       Channel subscriptions and fan-out
```

**Request flow:** `RedisServer` accepts a socket → `ClientHandler` reads and parses RESP → `CommandDispatcher` executes against `DataStore` → response is RESP-encoded and written back. Write commands are appended to the AOF and propagated to replicas.

### Design decisions

- **One lock for the whole data store.** Real Redis executes commands on a single thread; a single lock gives the same serial semantics and avoids deadlocks between data structures, at the cost of parallelism.
- **Blocking commands with `SemaphoreSlim`.** `BLPOP` and `XREAD BLOCK` wait on a per-key semaphore that is signalled by the writing command, instead of polling.
- **Per-connection state object.** `MULTI` queue, auth status and subscribe mode live in a `ClientState` owned by the connection, keeping the dispatcher stateless.

### Known limitations

- Reads up to 1 KB per `Receive` and splits on `\r\n`: pipelined or fragmented requests are not framed correctly yet.
- One task per connection (thread-pool), not an event loop.
- No eviction policies, no cluster mode.

## Running locally

```sh
./your_program.sh --port 6379
redis-cli -p 6379 PING

# Start a replica
./your_program.sh --port 6380 --replicaof "localhost 6379"

# Persistence and authentication
./your_program.sh --dir /tmp/redis --dbfilename dump.rdb --appendonly yes --requirepass secret
```

## What I learned
- How a TCP server binds to a port and accepts connections
- What the Redis Protocol (RESP) is, and how to parse/encode messages
- How to handle multiple clients concurrently
- How to implement commands like PING, ECHO, SET, and GET
- How to manage a key-value store with automatic key expiry
- How leader–follower replication tracks offsets and acknowledges writes
- Reading a real binary file format (RDB) byte by byte
