# Idempotent Webhook Ingestor — Implementation Plan

## Overview

A single-binary Go HTTP service that ingests at-least-once webhook events, deduplicates them by `(source, event_id)`, and stores them in a CSV file. In-memory cache (with locks) provides low-latency reads and deduplication checks without hitting disk on every request. A token-bucket rate limiter (time.Ticker) protects against burst overload.

---

## 1. File & Package Structure

```
navana_tech_round/
├── main.go                  # HTTP server bootstrap, routes
├── handler/
│   ├── ingest.go            # POST /v1/events
│   └── fetch.go             # GET /v1/events/{source}/{event_id}
├── store/
│   ├── csv_store.go         # CSV read/write (persistence layer)
│   └── cache.go             # In-memory cache + per-key locking
├── model/
│   └── event.go             # EventRecord struct, hashing helpers
├── ratelimit/
│   └── limiter.go           # Token-bucket rate limiter (time.Ticker)
├── data/
│   └── events.csv           # Auto-created at startup (gitignored)
└── client/
    └── test_client.go       # Standalone test script
```

---

## 2. Data Model

```go
// model/event.go

type EventRecord struct {
    Source      string          `json:"source"`
    EventID     string          `json:"event_id"`
    EventType   string          `json:"event_type"`
    OccurredAt  string          `json:"occurred_at"`
    Payload     json.RawMessage `json:"payload"`
    PayloadHash string          `json:"payload_hash"` // SHA-256 of canonical payload JSON
    ReceivedAt  string          `json:"received_at"`  // server time of first ingestion
    Status      string          `json:"status"`       // "ok"
}
```

**Payload hash** — SHA-256 of the raw `payload` bytes (after JSON marshal to canonical form). Used to detect exact-duplicate vs. conflict.

**CSV columns (header row):**
```
source,event_id,event_type,occurred_at,payload_hash,payload,received_at,status
```

Composite cache key: `source + ":" + event_id`

---

## 3. Storage Layer

### 3a. CSV Store (`store/csv_store.go`)

- **On startup**: read entire CSV into memory, populate the cache. If file doesn't exist, create it with header row.
- **On write**: append one row to the CSV file (O(1), no rewrite of existing rows).
- **No update needed**: events are immutable once stored; conflict and duplicate decisions are made before writing.
- Use `encoding/csv` from stdlib. Wrap all file I/O with a `sync.Mutex` (file-level mutex) to prevent concurrent partial writes.

### 3b. In-Memory Cache (`store/cache.go`)

```
type Cache struct {
    mu      sync.RWMutex
    records map[string]*EventRecord   // key = "source:event_id"
    keyLocks *keyedMutex              // per-key fine-grained locks
}
```

**Two-level locking:**

| Lock | Purpose |
|---|---|
| `sync.RWMutex` (cache-level) | Protects map reads/writes |
| Per-key mutex (`keyedMutex`) | Serialises concurrent requests for the *same* `(source, event_id)` |

**keyedMutex** — a `sync.Map` where each entry is a `*sync.Mutex`. Created on first access, ensures that two goroutines racing on the same key execute check-then-write atomically, preventing double inserts.

**Flow for a write request:**

```
1. Acquire per-key lock for (source, event_id)
2. RLock cache → check if key exists
   a. Exists + same hash  → release, return 200 DUPLICATE
   b. Exists + diff hash  → release, return 409 CONFLICT
   c. Not found           → release RLock
3. Write to CSV (file mutex)
4. Lock cache (write) → insert record → unlock
5. Release per-key lock
6. Return 201 CREATED
```

This prevents the TOCTOU race where two identical requests both pass the "not found" check before either writes.

---

## 4. Rate Limiter (`ratelimit/limiter.go`)

Token-bucket implemented with `time.Ticker`:

```go
type RateLimiter struct {
    tokens  chan struct{}
    ticker  *time.Ticker
    quit    chan struct{}
}

// Constructor: capacity = burst size, rate = tokens/sec refill
func New(ratePerSec, burstSize int) *RateLimiter
```

- A background goroutine reads from `ticker.C` and sends one token into the buffered `tokens` channel (up to `burstSize` capacity).
- Handlers call `limiter.Allow()` which does a **non-blocking** receive from `tokens`.
- If no token available → **429 Too Many Requests** immediately (no queuing, preserves low latency).

**Default config:** 100 req/s rate, burst of 200.

---

## 5. API Design

### POST /v1/events

**Request:**
```json
{
  "source":      "partner_a",
  "event_id":    "evt_123",
  "event_type":  "user.updated",
  "occurred_at": "2026-01-15T12:34:56Z",
  "payload":     { "any": "json" }
}
```

**Responses:**

| HTTP | Body `status` | Meaning |
|---|---|---|
| 201 | `"created"` | First time seen, persisted |
| 200 | `"duplicate"` | Same (source, event_id, payload) — no-op |
| 409 | `"conflict"` | Same (source, event_id), different payload |
| 400 | `"invalid_request"` | Missing required field |
| 422 | `"invalid_occurred_at"` | Non-RFC3339 timestamp |
| 429 | `"rate_limited"` | Token bucket exhausted |

**Response envelope (all cases):**
```json
{
  "status": "created",
  "event": { ...EventRecord... }
}
```
For 4xx, `"event"` is omitted and `"error"` is included instead.

---

### GET /v1/events/{source}/{event_id}

**200 response:**
```json
{
  "status": "ok",
  "event": {
    "source": "partner_a",
    "event_id": "evt_123",
    "event_type": "user.updated",
    "occurred_at": "2026-01-15T12:34:56Z",
    "payload": { "any": "json" },
    "payload_hash": "abc123...",
    "received_at": "2026-01-15T12:35:00Z",
    "status": "ok"
  }
}
```

**404 response:**
```json
{
  "status": "not_found",
  "error": "event not found: partner_a / evt_123"
}
```

Served directly from in-memory cache (no disk read after startup). Uses `RLock` only.

---

## 6. Concurrency Correctness

| Scenario | Handled by |
|---|---|
| Two goroutines, same event, both see "not found" | Per-key mutex serialises check + write |
| Many readers of cache | `sync.RWMutex` allows parallel reads |
| Concurrent CSV writes | File-level `sync.Mutex` |
| Burst of duplicate requests | Per-key lock + cache hit returns fast 200 |
| Burst of distinct events | Parallel — different keys don't contend |

---

## 7. Startup Sequence

```
1. Parse config (port, data dir, rate limit params)
2. Ensure data/events.csv exists (create with header if not)
3. Load CSV → populate in-memory cache
4. Start rate limiter background goroutine
5. Register routes: POST /v1/events, GET /v1/events/{source}/{event_id}
6. ListenAndServe
```

---

## 8. Client Test Script (`client/test_client.go`)

A standalone `main` package (run with `go run client/test_client.go`).

**Test cases (run in order):**

1. **Normal insert** — POST a new event → expect 201
2. **Exact duplicate** — POST same event again → expect 200 `duplicate`
3. **Conflict** — POST same `(source, event_id)` with different payload → expect 409
4. **Fetch** — GET the stored event → expect 200 with full record
5. **Fetch missing** — GET unknown event → expect 404
6. **Burst mode** — spawn N goroutines (default 50) all POSTing the same event concurrently, collect all status codes, assert only one 201 and rest are 200 `duplicate` (no 500s, no duplicates in storage)

Output: a table showing test name, expected status, actual status, PASS/FAIL.

---

## 9. Key Design Decisions & Trade-offs

| Decision | Rationale |
|---|---|
| CSV over SQLite/BoltDB | Spec says CSV; human-readable, zero deps |
| Append-only CSV | Avoids full rewrite on each write; events are immutable |
| Load entire CSV at startup | Enables O(1) in-memory lookups; fine for single-instance |
| Per-key mutex (not global write lock) | Different keys don't contend; only same-key races are serialised |
| Non-blocking rate limiter (429 fast) | Preserves low-latency contract; no goroutine pile-up |
| SHA-256 of canonical payload | Deterministic conflict detection regardless of key order in JSON |
| No external dependencies | `net/http`, `encoding/csv`, `crypto/sha256`, `sync` — all stdlib |

---

## 10. Implementation Order

1. `model/event.go` — struct + hash function
2. `store/csv_store.go` — load + append
3. `store/cache.go` — cache struct + keyedMutex
4. `ratelimit/limiter.go` — token bucket
5. `handler/ingest.go` — POST logic
6. `handler/fetch.go` — GET logic
7. `main.go` — wiring
8. `client/test_client.go` — test script
