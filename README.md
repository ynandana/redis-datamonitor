# Redis Dashboard — DataMon

A real-time Redis monitoring and management dashboard built with **Quarkus** on the backend and a single-page HTML/JS frontend. It lets you watch every key-level Redis operation as it happens, inspect and edit data across all six Redis data types, and explore activity analytics — all through a WebSocket-driven live feed.

---

## Table of Contents

- [What It Does](#what-it-does)
- [Architecture Overview](#architecture-overview)
- [Technology Stack](#technology-stack)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Configuration Reference](#configuration-reference)
- [REST API Reference](#rest-api-reference)
- [WebSocket Protocol](#websocket-protocol)
- [Frontend Guide](#frontend-guide)
- [How It All Fits Together](#how-it-all-fits-together)

---

## What It Does

| Capability | Detail |
|---|---|
| **Live key-event stream** | Every Redis write (SET, HSET, LPUSH, SADD, ZADD, XADD, DEL, EXPIRE, …) is pushed to the browser in real time via WebSocket |
| **Key inspector** | Click any key in the live list to view its full value — strings, hashes, lists, sets, sorted sets, and streams each rendered in a purpose-built table |
| **Write forms** | Create or update any Redis data type through form fields; templates for common patterns (counters, sessions, leaderboards, sensor streams) |
| **TTL management** | Set or remove expiry on any key without leaving the viewer |
| **Analytics dashboard** | Session event counter, ops/min estimate, keys-by-type bar chart, sparkline activity graph, top-operations chart |
| **Raw message log** | Full WebSocket frame log with JSON syntax highlighting, filter-by-keyword, and one-click copy |
| **Auto-configuration** | The backend automatically enables `notify-keyspace-events` in Redis at startup and refreshes the setting every 2 minutes |

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────┐
│                    Browser                          │
│                                                     │
│  client/index.html                                  │
│  ┌─────────────┐   WebSocket (ws://host/be2redis)   │
│  │  Live Feed  │◄──────────────────────────────┐   │
│  │  Key List   │                               │   │
│  │  Viewer     │   HTTP REST (/api/redis/*)    │   │
│  │  Write Form ├──────────────────────────────►│   │
│  │  Analytics  │◄──────────────────────────────┘   │
│  └─────────────┘                                    │
└─────────────────────────────────────────────────────┘
                          │
              ┌───────────┴───────────┐
              │   Quarkus Backend     │
              │   (port 8080)         │
              │                       │
              │  /be2redis            │  ← WebSocket endpoint
              │  /api/redis/*         │  ← JAX-RS REST endpoints
              │  /defaultconfig/      │  ← Vert.x diagnostic endpoint
              └───────────┬───────────┘
                          │  Jedis (two connections)
              ┌───────────┴───────────┐
              │       Redis           │
              │  (default: 6379)      │
              │                       │
              │  keyspace events ────►│ psubscribe __keyspace@*__:*
              │  data commands  ◄─────│ GET/SET/HGET/... 
              └───────────────────────┘
```

The backend maintains **two separate Jedis connections** to Redis:

1. **Command connection** (via `JedisPooled`) — used by the REST API to read and write data. Short-lived: opened per request and returned to the pool immediately.
2. **Subscriber connection** (blocking `psubscribe`) — dedicated daemon thread listening on `__keyspace@*__:*`. Every time Redis fires a keyspace notification, this thread broadcasts the event JSON to all connected WebSocket sessions.

---

## Technology Stack

| Layer | Technology |
|---|---|
| Backend runtime | [Quarkus 3.15](https://quarkus.io/) |
| HTTP + WebSocket server | Quarkus Vert.x HTTP (`quarkus-vertx-http`, `quarkus-websockets`) |
| REST framework | Quarkus REST + Jackson (`quarkus-rest`, `quarkus-rest-jackson`) |
| Redis client | [Jedis 5.1](https://github.com/redis/jedis) |
| Configuration | SmallRye Config / MicroProfile Config (`@ConfigMapping`) |
| Frontend | Vanilla HTML + CSS + JavaScript (zero build step, zero dependencies) |
| Java version | 17+ |

---

## Project Structure

```
datamon/
├── client/
│   └── index.html                  # Single-file frontend (dashboard UI)
│
├── src/main/java/datamon/redis/
│   │
│   ├── Main.java                   # Standalone Redis smoke-test (not the Quarkus entry point)
│   │
│   ├── config/
│   │   └── RedisConfig.java        # Plain config POJO (env/system-property reader)
│   │
│   ├── model/
│   │   ├── EventDto.java
│   │   ├── CreateGroupRequest.java
│   │   ├── CreateTickerRequest.java
│   │   └── TickerEvent.java
│   │
│   ├── rest/
│   │   └── ErrorMapper.java        # JAX-RS exception → HTTP response mapper
│   │
│   └── service/
│       ├── RedisSettings.java      # @ConfigMapping interface (redis.* properties)
│       ├── RedisClientConfig.java  # Jedis config factory (auth + timeout modes)
│       ├── RedisKeyspaceConfigurator.java  # Auto-sets notify-keyspace-events in Redis
│       ├── DefaultConfig.java      # GET /defaultconfig/ diagnostic endpoint
│       ├── RedisResource.java      # JAX-RS REST CRUD for all Redis data types
│       │
│       └── websocket/
│           ├── Be2RedisWebSocketEndpoint.java   # WebSocket endpoint (/be2redis)
│           └── RedisKeyspaceNotifier.java       # Subscriber + broadcast engine
│
└── src/main/resources/
    └── application.properties      # Runtime configuration (CORS, Redis defaults)
```

---

## Getting Started

### Prerequisites

- Java 17+
- Maven 3.9+
- A running Redis instance (local or remote)

### 1 — Configure Redis connection

Edit `src/main/resources/application.properties` (or export environment variables — see [Configuration Reference](#configuration-reference)):

```properties
# Required only if Redis is not at localhost:6379
redis.host=localhost
redis.port=6379

# Optional: leave blank for no-auth Redis
redis.password=
redis.username=
```

### 2 — Build and run

```bash
# Development mode (live reload)
mvn quarkus:dev

# Production build
mvn package
java -jar target/datamon-demo-dev.jar
```

The server starts on **http://localhost:8080**.

### 3 — Open the dashboard

Open `client/index.html` directly in your browser (double-click it in your file manager, or use `File → Open` in the browser). The server field defaults to `localhost:8080`. Click **Connect**.

> **Tip:** If you open the file directly from disk (`file://`) rather than serving it from the backend, CORS must be enabled on the backend — which it is by default via `application.properties`. If you ever serve the HTML from the same origin as the backend (e.g., by moving it to `src/main/resources/META-INF/resources/`), CORS is not needed.

### 4 — Verify auto-configuration

The backend automatically runs `CONFIG SET notify-keyspace-events KEA` at startup and every 2 minutes. You can also check the status manually:

```
GET http://localhost:8080/defaultconfig/
```

---

## Configuration Reference

All properties can be overridden without rebuilding, in priority order:

| Priority | Mechanism | Example |
|---|---|---|
| 1 (highest) | CLI argument | `--redis.host=myhost` |
| 2 | JVM system property | `-Dredis.host=myhost` |
| 3 | Environment variable | `REDIS_HOST=myhost` |
| 4 (lowest) | `application.properties` | `redis.host=myhost` |

### All properties

| Property | Env variable | Default | Description |
|---|---|---|---|
| `redis.host` | `REDIS_HOST` | `localhost` | Redis server hostname |
| `redis.port` | `REDIS_PORT` | `6379` | Redis server port |
| `redis.password` | `REDIS_PASSWORD` | *(empty)* | Redis password; omit for no-auth |
| `redis.username` | `REDIS_USERNAME` | *(empty)* | Redis ACL username (Redis 6+ only) |
| `redis.timeout-ms` | `REDIS_TIMEOUT_MS` | `2000` | TCP connect + command socket timeout |
| `quarkus.http.cors` | — | `true` | Enable CORS (required when UI is served from a different origin) |
| `quarkus.http.cors.origins` | — | `*` | Allowed origins |
| `quarkus.http.cors.methods` | — | `GET,POST,PUT,DELETE,OPTIONS` | Allowed HTTP methods |
| `quarkus.http.cors.headers` | — | `Content-Type,Accept,Authorization` | Allowed request headers |

### Authentication modes

| Scenario | Properties to set |
|---|---|
| No auth (default) | Neither `redis.password` nor `redis.username` |
| Password-only (`AUTH <password>`) | `redis.password` only |
| ACL user + password (`AUTH <user> <pass>`) | Both `redis.password` and `redis.username` |

---

## REST API Reference

Base path: `http://localhost:8080/api/redis`

All request and response bodies are JSON. Error responses have the shape `{ "error": "<message>" }`.

### Keys

| Method | Path | Description |
|---|---|---|
| `GET` | `/keys?pattern=*` | Scan up to 200 keys matching a glob pattern |
| `GET` | `/key/{key}` | Get a key's type, TTL, and full value |
| `DELETE` | `/key/{key}` | Delete a key |
| `POST` | `/key/{key}/expire` | Set TTL — body: `{ "seconds": 60 }` |

### String

| Method | Path | Body | Description |
|---|---|---|---|
| `POST` | `/string` | `{ "key": "k", "value": "v", "ttl": 60 }` | `SET` / `SETEX` — omit `ttl` for no expiry |

### Hash

| Method | Path | Body / Params | Description |
|---|---|---|---|
| `POST` | `/hash` | `{ "key": "k", "fields": { "f": "v" } }` | `HSET` one or more fields |
| `DELETE` | `/hash/{key}/{field}` | — | `HDEL` a single field |

### List

| Method | Path | Body / Params | Description |
|---|---|---|---|
| `POST` | `/list` | `{ "key": "k", "values": ["a","b"], "direction": "right" }` | `RPUSH` (right) or `LPUSH` (left) |
| `DELETE` | `/list/{key}/pop?direction=right` | — | `RPOP` or `LPOP` |

### Set

| Method | Path | Body / Params | Description |
|---|---|---|---|
| `POST` | `/set` | `{ "key": "k", "members": ["a","b"] }` | `SADD` |
| `DELETE` | `/set/{key}/{member}` | — | `SREM` |

### Sorted Set

| Method | Path | Body / Params | Description |
|---|---|---|---|
| `POST` | `/zset` | `{ "key": "k", "members": [{ "score": 1.0, "member": "a" }] }` | `ZADD` |
| `DELETE` | `/zset/{key}/{member}` | — | `ZREM` |

### Stream

| Method | Path | Body | Description |
|---|---|---|---|
| `POST` | `/stream` | `{ "key": "k", "fields": { "f": "v" } }` | `XADD` with auto-generated ID; response: `{ "id": "1234-0" }` |

---

## WebSocket Protocol

Connect to: `ws://localhost:8080/be2redis`

The WebSocket is **server-push only** — the backend sends JSON frames to the browser; the browser does not send anything on this socket (writes go through the REST API).

### Message types

#### `connected` — sent once on open

```json
{
  "type": "connected",
  "pattern": null,
  "channel": null,
  "event": null,
  "key": "WebSocket connected. Listening for Redis keyspace notifications.",
  "emittedAt": "2026-06-09T10:00:00.123456789Z"
}
```

#### `redis-key-event` — sent for every Redis keyspace notification

```json
{
  "type": "redis-key-event",
  "pattern": "__keyspace@*__:*",
  "channel": "__keyspace@0__:user:profile:42",
  "event": "hset",
  "key": "user:profile:42",
  "emittedAt": "2026-06-09T10:00:01.987654321Z"
}
```

The `event` field contains the Redis command name in lowercase (e.g. `set`, `hset`, `lpush`, `del`, `expired`). The `key` field is the bare Redis key name extracted from the channel.

#### `redis-subscriber-error` — sent if the subscriber thread fails

```json
{
  "type": "redis-subscriber-error",
  "pattern": null,
  "channel": null,
  "event": null,
  "key": "Failed to subscribe to Redis keyspace notifications: Connection refused",
  "emittedAt": "2026-06-09T10:00:00.000000000Z"
}
```

---

## Frontend Guide

The entire UI lives in the single file `client/index.html` — no build tools, no npm, no bundler.

### Panel layout

```
┌──────────────┬──────────────────────────┬───────────────┐
│  Key List    │     Center Panel          │  Live Events  │
│              │  ┌──────┬───────┬───────┐ │               │
│  Live list   │  │Viewer│ Write │Analyt.│ │  Event feed   │
│  of Redis    │  └──────┴───────┴───────┘ │  (newest      │
│  keys seen   │                           │   at bottom)  │
│  this session│  Key viewer / write form  │               │
└──────────────┴──────────────────────────┴───────────────┘
```

### Tabs

| Tab | Description |
|---|---|
| **Viewer** | Displays the selected key's type, TTL, and value. Each data type gets its own rendering (string → pre block, hash/list/set/zset → table, stream → ID + fields table). Includes Refresh, Set TTL, and Delete actions. |
| **Write** | Form to create or overwrite any key. Type selector (String / Hash / List / Set / Sorted Set / Stream) switches the relevant input fields. Pre-filled templates (e.g. *User*, *Leaderboard*, *Sensor*) let you write realistic test data in one click. |
| **Analytics** | Session stats (total keys seen, total events, ops/min), keys-by-type bar chart, 20-tick activity sparkline, top-8 operations bar chart. |
| **Raw** | Ring-buffered log of every WebSocket frame received (last 200). Filterable by keyword. Each entry shows type badge, event chip, key name, timestamp, and a copy-to-clipboard button. Expandable to show the full JSON payload with syntax highlighting. |

### Key list behaviour

- Populated **entirely from WebSocket events** — no REST scan on load.
- Capped at 500 entries; when full the oldest-seen key is evicted.
- Keys with destructive commands (`del`, `expired`, `rename_from`) are removed automatically.
- Each entry shows the Redis data type badge and the most recent command (e.g. `hset`).
- Clicking a key opens it in the Viewer tab and fetches its current value via the REST API.

### Batch message processing

Incoming WebSocket frames are queued and drained in 80 ms batches so a flood of rapid-fire Redis events never blocks the browser's main thread. At most 25 new rows are appended to the live event log per batch; the log is trimmed to 300 rows.

---

## How It All Fits Together

Here is the complete end-to-end flow when you write a key from the dashboard:

```
1. User fills in Write form and clicks "SET Key"
         │
         ▼
2. Browser calls POST http://localhost:8080/api/redis/string
   { "key": "counter:pageviews", "value": "0" }
         │
         ▼
3. RedisResource.setString() opens a JedisPooled connection
   and calls jedis.set("counter:pageviews", "0")
         │
         ▼
4. Redis executes SET, then fires a keyspace notification on
   the pub/sub channel __keyspace@0__:counter:pageviews
   with message "set"
         │
         ▼
5. RedisKeyspaceNotifier's blocking psubscribe thread receives
   the notification and broadcasts the JSON event to every
   connected WebSocket session
         │
         ▼
6. Browser WebSocket onmessage fires; frame is queued
         │
         ▼
7. 80 ms batch timer drains the queue:
   - keyMap updated with key="counter:pageviews", type="string"
   - Live Events log appended
   - Key List re-rendered (key appears immediately)
   - Analytics counters updated
```

The key never has to be "searched for" or polled — it appears in the key list the moment Redis confirms the write.
