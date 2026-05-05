# Build Your Own Redis with Go Implementation

[![Progress](https://backend.codecrafters.io/progress/redis/cb321edf-411c-424c-b611-58b371b92f3b)](https://app.codecrafters.io/users/codecrafters-bot?r=2qF)

A fully functional Redis server implementation built from scratch in Go, as part of the [CodeCrafters](https://codecrafters.io) "Build Your Own Redis" challenge.

---

## 🚀 Overview

This project implements a Redis-compatible server supporting the RESP (Redis Serialization Protocol), concurrent client handling, data persistence patterns, and master-replica replication , all written in Go without any Redis libraries.

---

## ✅ Completed Stages

### 🔌 Base
| Stage | Description |
|-------|-------------|
| ✅ | Bind to port 6379 |
| ✅ | Respond to PING |
| ✅ | Respond to multiple PINGs |
| ✅ | Handle concurrent clients |
| ✅ | Implement ECHO command |
| ✅ | Implement SET & GET commands |
| ✅ | Key expiry with PX option |

### 📋 Lists Extension
| Stage | Description |
|-------|-------------|
| ✅ | RPUSH — create a list and append elements |
| ✅ | LPUSH — prepend elements |
| ✅ | Append multiple elements |
| ✅ | LRANGE — list elements (positive indexes) |
| ✅ | LRANGE — list elements (negative indexes) |
| ✅ | LLEN — query list length |
| ✅ | LPOP — remove a single element |
| ✅ | LPOP — remove multiple elements |
| ✅ | BLPOP — blocking retrieval (block forever) |
| ✅ | BLPOP — blocking retrieval with timeout |

### 🌊 Streams Extension
| Stage | Description |
|-------|-------------|
| ✅ | TYPE command |
| ✅ | XADD — create a stream with explicit entry IDs |
| ✅ | XADD — validate entry IDs |
| ✅ | XADD — partially auto-generated IDs (`ms-*`) |
| ✅ | XADD — fully auto-generated IDs (`*`) |
| ✅ | XRANGE — query entries from stream |
| ✅ | XRANGE — query with `-` (start of stream) |
| ✅ | XRANGE — query with `+` (end of stream) |
| ✅ | XREAD — query single stream |
| ✅ | XREAD — query multiple streams |
| ✅ | XREAD BLOCK — blocking reads with timeout |
| ✅ | XREAD BLOCK — blocking reads without timeout |
| ✅ | XREAD BLOCK `$` — blocking reads from latest entry |

### 💳 Transactions Extension
| Stage | Description |
|-------|-------------|
| ✅ | INCR command |
| ✅ | MULTI — start a transaction |
| ✅ | EXEC — execute empty transaction |
| ✅ | EXEC — queue commands |
| ✅ | EXEC — execute queued commands |
| ✅ | DISCARD — abort a transaction |
| ✅ | Error handling within transactions |
| ✅ | Multiple concurrent transactions |
| ✅ | WATCH — optimistic locking (single key) |
| ✅ | WATCH — optimistic locking (multiple keys) |
| ✅ | WATCH — tracking key modifications via versioning |
| ✅ | UNWATCH command |

### 🔁 Replication Extension
| Stage | Description |
|-------|-------------|
| ✅ | Configure listening port (`--port` flag) |
| ✅ | INFO command — replication section |
| ✅ | INFO command on a replica |
| ✅ | Master replication ID and offset |
| ✅ | Replica handshake — PING |
| ✅ | Replica handshake — REPLCONF |
| ✅ | Replica handshake — PSYNC |
| ✅ | Master receives handshake from replica |
| ✅ | Empty RDB file transfer |
| ✅ | Single-replica command propagation |
| ✅ | Multi-replica command propagation |
| ✅ | Command processing on replica (no response to master) |

---

## 🔄 In Progress

### 🔁 Replication (continued)
| Stage | Description |
|-------|-------------|
| 🔄 | ACKs with no commands |
| 🔄 | ACKs with commands |
| 🔄 | WAIT with no replicas |
| 🔄 | WAIT with no commands |
| 🔄 | WAIT with multiple commands |

### 💾 RDB Persistence
| Stage | Description |
|-------|-------------|
| 🔄 | RDB file config |
| 🔄 | Read a key |
| 🔄 | Read a string value |
| 🔄 | Read multiple keys |
| 🔄 | Read multiple string values |
| 🔄 | Read value with expiry |

### 📡 Pub/Sub
| Stage | Description |
|-------|-------------|
| 🔄 | Subscribe to a channel |
| 🔄 | Subscribe to multiple channels |
| 🔄 | Enter subscribed mode |
| 🔄 | PING in subscribed mode |
| 🔄 | Publish a message |
| 🔄 | Deliver messages |
| 🔄 | Unsubscribe |

### 🏆 Sorted Sets
| Stage | Description |
|-------|-------------|
| 🔄 | ZADD — create a sorted set |
| 🔄 | ZADD — add members |
| 🔄 | ZRANK — retrieve member rank |
| 🔄 | ZRANGE — list sorted set members |
| 🔄 | ZRANGE — negative indexes |
| 🔄 | ZCARD — count members |
| 🔄 | ZSCORE — retrieve member score |
| 🔄 | ZREM — remove a member |

---
## 🏗️ Architecture

```
app/
├── main.go                  # Server entry point and connection handling
├── router.go                # Command routing and write propagation
├── storage.go               # Global state: db, mutexes, replicas, keyVersions
├── types.go                 # Structs: ValueType, ClientState, Command, StreamEntry
├── server_config.go         # Server configuration: port, role, replication ID
├── helpers.go               # Helper utilities and shared functions
├── resp.go                  # RESP protocol parsing and encoding
├── handlers_string.go       # PING, ECHO, SET, GET, TYPE, INCR, INFO, REPLCONF, PSYNC
├── handlers_list.go         # RPUSH, LPUSH, LRANGE, LLEN, LPOP, BLPOP
├── handlers_stream.go       # XADD, XRANGE, XREAD (blocking + non-blocking)
├── handlers_transaction.go  # MULTI, EXEC, DISCARD, WATCH, UNWATCH
├── propagation.go           # Master→Replica command propagation
├── handshake.go             # Replica handshake + listen to master
├── master.go                # Master-side replication logic
└── ack.go                   # REPLCONF GETACK / WAIT acknowledgment handling
```
---

## 🧠 Key Concepts Implemented

- **RESP Protocol** — parsing and encoding Redis Serialization Protocol
- **Concurrent clients** — goroutine per connection with mutex-protected shared state
- **Blocking commands** — Go channels for BLPOP and XREAD BLOCK coordination
- **Stream entry IDs** — millisecond timestamp + sequence number with auto-generation
- **Transactions** — command queuing with MULTI/EXEC, optimistic locking with WATCH using key versioning
- **Replication** — full master-replica handshake (PING → REPLCONF → PSYNC), RDB transfer, write command propagation over replication connection

---

## 🛠️ Running Locally

```bash
# Default port 6379
./your_program.sh

# Custom port
./your_program.sh --port 6380

# Run as replica
./your_program.sh --port 6380 --replicaof "localhost 6379"
```

---

## 📦 Tech Stack

- **Language:** Go 1.26
- **Protocol:** RESP2 (Redis Serialization Protocol v2)
- **Concurrency:** goroutines + sync.Mutex + Go channels
- **No external Redis libraries used**
