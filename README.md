# Idempotent Webhook Ingestor

A lightweight HTTP API that ingests webhook events from external partners with **idempotency**, **concurrency safety**, and **file-backed persistence** — built in Go with zero external dependencies.

---

## Features

- **Idempotent ingestion** — duplicate events (same `source` + `event_id`) are detected and short-circuited; conflicting payloads return a clear error
- **Concurrency safe** — per-key mutexes prevent race conditions under burst traffic
- **File-backed storage** — events persist to a CSV file and survive process restarts
- **In-memory cache** — O(1) lookups after startup; no disk reads per request
- **Rate limiting** — token-bucket limiter (time.Ticker) returns 429 immediately when the bucket is exhausted

---

## API

### `POST /v1/events`

Ingest a new webhook event.

**Request body**
```json
{
  "source":      "partner_a",
  "event_id":    "evt_123",
  "event_type":  "user.updated",
  "occurred_at": "2026-01-15T12:34:56Z",
  "payload":     { "any": "json" }
}
```

**Responses**

| Status | `status` field  | Meaning |
|--------|-----------------|---------|
| 201    | `created`       | First time seen, persisted |
| 200    | `duplicate`     | Same `(source, event_id, payload)` — no-op |
| 409    | `conflict`      | Same `(source, event_id)`, different payload |
| 400    | `invalid_request` | Missing required field or bad JSON |
| 422    | `invalid_occurred_at` | Timestamp not RFC3339 |
| 429    | `rate_limited`  | Token bucket exhausted |

---

### `GET /v1/events/{source}/{event_id}`

Fetch a stored event by its composite key.

**200 response**
```json
{
  "status": "ok",
  "event": {
    "source":       "partner_a",
    "event_id":     "evt_123",
    "event_type":   "user.updated",
    "occurred_at":  "2026-01-15T12:34:56Z",
    "payload":      { "any": "json" },
    "payload_hash": "6a19bdf0...",
    "received_at":  "2026-01-15T12:35:00Z",
    "status":       "ok"
  }
}
```

**404 response**
```json
{
  "status": "not_found",
  "error":  "event not found: partner_a / evt_123"
}
```

---

## Project Structure

```
.
├── main.go                  # Server bootstrap and route wiring
├── model/event.go           # EventRecord struct, IngestRequest, payload hashing
├── store/
│   ├── csv_store.go         # Append-only CSV persistence
│   └── cache.go             # In-memory cache with RWMutex + per-key locking
├── ratelimit/limiter.go     # Token-bucket rate limiter (time.Ticker)
├── handler/
│   ├── ingest.go            # POST /v1/events
│   └── fetch.go             # GET /v1/events/{source}/{event_id}
├── client/test_client.go    # Test script (8 cases + burst mode)
└── data/events.csv          # Persisted events (auto-created, git-ignored)
```

---

## Running

**Requirements:** Go 1.22+

```bash
# Start the server (default: port 8080, data dir: ./data)
go run main.go

# Override defaults
PORT=9090 DATA_DIR=/tmp/events go run main.go
```

---

## Testing

```bash
# Run the test client (server must be running)
go run client/test_client.go

# Point at a different server
SERVER_URL=http://localhost:9090 go run client/test_client.go
```

The test script covers:

1. Normal insert → 201
2. Exact duplicate → 200 `duplicate`
3. Conflict (same key, different payload) → 409
4. Fetch existing event → 200
5. Fetch missing event → 404
6. Missing required field → 400
7. Invalid `occurred_at` → 422
8. Burst mode — 50 concurrent POSTs for the same event → exactly 1 created, rest duplicate

---

## Concurrency Model

| Layer | Mechanism | Purpose |
|-------|-----------|---------|
| Cache reads | `sync.RWMutex` (read lock) | Parallel reads without contention |
| Cache writes | `sync.RWMutex` (write lock) | Exclusive map mutation |
| Same-key races | Per-key `sync.Mutex` (keyedMutex) | Serialises check-then-write for the same `(source, event_id)` |
| CSV writes | `sync.Mutex` (file-level) | Prevents interleaved rows |

---

## Storage

Events are stored as rows in `data/events.csv`:

```
source,event_id,event_type,occurred_at,payload_hash,payload,received_at,status
partner_a,evt_123,user.updated,2026-01-15T12:34:56Z,6a19bdf0...,"{...}",2026-01-15T12:35:00Z,ok
```

The file is append-only. On startup the entire CSV is loaded into the in-memory cache — subsequent reads never touch disk.
