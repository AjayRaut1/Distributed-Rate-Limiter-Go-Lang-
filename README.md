# Distributed Rate Limiter

A production-style **Token Bucket rate limiter** built in Go, using **Redis** as shared distributed state across multiple server instances. Handles high-concurrency correctly via atomic Lua scripts executed on Redis, validated under simulated high-traffic workloads using goroutines and channels.

---

## Project Structure

```
rate-limiter/
├── limiter/
│   └── limiter.go        # Core token bucket logic — Lua script + Redis
├── server/
│   └── main.go           # HTTP server wrapping the rate limiter (port 8080)
├── loadtest.go           # Concurrency test — 20 goroutines with channel starting gun
├── go.mod
├── go.sum
└── README.md
```

---

## How It Works

### Algorithm — Token Bucket

Each client gets a **bucket** stored as a Redis Hash with two fields:
- `tokens` — how many requests the client can still make right now
- `last_refill` — nanosecond timestamp of last token calculation

```
Incoming request for clientID
         │
         ▼
  Read bucket from Redis
  {tokens, last_refill}
         │
         ▼
  elapsed = now - last_refill
  earned  = floor(elapsed / refillInterval)
  tokens  = min(capacity, tokens + earned)
         │
         ├── tokens >= 1 ?
         │       YES → consume token, return 200 OK
         │       NO  → return 429 Too Many Requests
         │
         ▼
  Write updated {tokens, last_refill} back to Redis
  Set TTL for auto-cleanup
```

**Key properties:**
- Allows bursting up to `capacity` requests immediately (bucket starts full)
- Steady-state rate = `capacity / (capacity × refillInterval)` = 1 token per `refillInterval`
- Clients that slow down naturally accumulate tokens back (up to capacity)

### Why Lua Script for Atomicity

The read-modify-write above is three operations. If done naively:

```
Goroutine A reads tokens=5
Goroutine B reads tokens=5       ← both see 5, both think they can proceed
Goroutine A writes tokens=4
Goroutine B writes tokens=4      ← should be 3! race condition = double-spend
```

The fix: wrap everything in a **Lua script**. Redis executes Lua atomically — no other command can run between the read and write. This is the same guarantee as a database transaction.

```go
var tokenBucketScript = redis.NewScript(`
  local bucket = redis.call("HMGET", key, "tokens", "last_refill")
  -- ... refill calculation ...
  -- ... consume or reject ...
  redis.call("HMSET", key, "tokens", tokens, "last_refill", last_refill)
  redis.call("EXPIRE", key, ttl)
  return allowed   -- 1 or 0
`)
```

### Why Redis for Distributed State

Without Redis, each Go server instance tracks limits in memory:

```
Client → Load Balancer → Server 1 (counter: 3/5)
                      → Server 2 (counter: 3/5)   ← client sends 3 here too = 6 total, limit bypassed
```

With Redis as shared state:

```
Client Requests
      │
      ▼
 Load Balancer
  ┌────┴────┐
  │         │
Go srv 1  Go srv 2    ← both read/write the SAME Redis key
  └────┬────┘
       │
     Redis
  token_bucket:{clientID}
  {tokens: 2, last_refill: 1745123456789}
```

One source of truth — limit is enforced correctly regardless of which server instance handles the request.

### Client Identity

Rate limiting is keyed by **IP address** (port stripped via `net.SplitHostPort`).

```go
ip, _, err := net.SplitHostPort(r.RemoteAddr)
```

`r.RemoteAddr` alone includes the ephemeral TCP port (e.g. `127.0.0.1:52819`) — which changes every connection, making every request look like a new client. Stripping to IP-only means all connections from the same host correctly share one bucket.

In production this would be replaced with an API key, user ID, or JWT subject claim.

---

## Prerequisites

| Tool   | Version | Install |
|--------|---------|---------|
| Go     | 1.22+   | https://go.dev/dl/ |
| Docker | any     | https://docs.docker.com/get-docker/ |

---

## Setup & Run

### Step 1 — Start Redis

```bash
docker run -d --name redis-rl -p 6379:6379 redis:alpine

# Verify
docker exec -it redis-rl redis-cli ping
# Expected: PONG
```

### Step 2 — Install dependencies

```bash
cd rate-limiter
go mod tidy
```

### Step 3 — Start the HTTP server

```bash
go run .\server\main.go
```

Expected output:
```
Redis connected
Server running on http://localhost:8080
Rate limit: bucket capacity=5, refill 1 token/500ms
```

Leave this terminal running.

---

## Testing & Verification

### Test 1 — Burst (proves token bucket capacity)

Open a new terminal:

```powershell
for ($i=1; $i -le 8; $i++) {
  $r = try { (Invoke-WebRequest http://localhost:8080/api -UseBasicParsing).StatusCode }
       catch { $_.Exception.Response.StatusCode.value__ }
  Write-Host "Request $i : $r"
}
```

Expected:
```
Request 1 : 200   ← token consumed (4 left)
Request 2 : 200   ← token consumed (3 left)
Request 3 : 200   ← token consumed (2 left)
Request 4 : 200   ← token consumed (1 left)
Request 5 : 200   ← token consumed (0 left)
Request 6 : 429   ← bucket empty, blocked
Request 7 : 429   ← bucket empty, blocked
Request 8 : 429   ← bucket empty, blocked
```

What this proves: bucket starts full, drains on each request, blocks when empty.

### Test 2 — Token Refill (proves refill mechanism)

Immediately after Test 1 (bucket is empty):

```powershell
Start-Sleep -Seconds 3     # wait 3s = 6 tokens refilled (1 per 500ms, capped at 5)
Invoke-RestMethod http://localhost:8080/api
# Expected: "request allowed"
```

What this proves: tokens accumulate over time and allow requests again.

### Test 3 — Concurrency (proves goroutines + atomicity)

```bash
go run .\loadtest.go
```

Expected:
```
=== Concurrent Goroutine Test (20 requests at once) ===
Firing 20 requests simultaneously via goroutines + channel starting gun

  goroutine-00: ✗ BLOCKED (429)
  goroutine-02: ✓ ALLOWED (200)
  goroutine-03: ✓ ALLOWED (200)
  goroutine-10: ✓ ALLOWED (200)
  goroutine-12: ✓ ALLOWED (200)
  goroutine-17: ✓ ALLOWED (200)
  ... (15 blocked)

Result: 5 allowed, 15 blocked
Expected: 5 allowed, 15 blocked (bucket capacity = 5)
```

What this proves: under true concurrent load, exactly 5 requests pass (bucket capacity) and 15 are blocked. The Lua script's atomicity prevents race conditions — no double-spending of tokens.

The `ready` channel acts as a starting gun — all 20 goroutines are spawned and waiting, then released simultaneously with `close(ready)`.

### Test 4 — Steady-State Rate (proves continuous refill)

```powershell
for ($i=1; $i -le 10; $i++) {
  Start-Sleep -Milliseconds 600
  $r = try { (Invoke-WebRequest http://localhost:8080/api -UseBasicParsing).StatusCode }
       catch { $_.Exception.Response.StatusCode.value__ }
  Write-Host "Request $i : $r"
}
```

Expected: all 10 × 200

What this proves: waiting 600ms between each request (refill interval is 500ms) means one token is always available — steady-state rate of ~1.6 req/s is sustained indefinitely.

### Test 5 — Inspect Redis State Live

While the server is running, exhaust the bucket (Test 1), then immediately:

```bash
docker exec -it redis-rl redis-cli
```

Inside redis-cli:
```
KEYS token_bucket:*
# 1) "token_bucket:::1"   (IPv6 loopback) or "token_bucket:127.0.0.1"

HGETALL token_bucket:::1
# 1) "tokens"
# 2) "0"                        ← bucket empty after burst
# 3) "last_refill"
# 4) "1745123456789000000"      ← nanosecond timestamp

# Run again after 2 seconds to see tokens increase
HGETALL token_bucket:::1
# 2) "4"                        ← 4 tokens refilled (2s / 500ms = 4)
```

---

## Configuration

All config is in `server/main.go`:

```go
// capacity=5: max burst of 5 requests at once
// 500ms: 1 token refills every 500ms = steady-state 2 req/s
rl = limiter.NewRateLimiter("localhost:6379", 5, 500*time.Millisecond)
```

| Parameter | Current Value | Meaning |
|-----------|--------------|---------|
| capacity | 5 | Max tokens in bucket (burst size) |
| refillInterval | 500ms | Time to earn 1 token back |
| Steady-state rate | 2 req/s | 1000ms / 500ms |
| Redis addr | localhost:6379 | Change for remote Redis |

---

## Tech Stack

| Technology | Role |
|---|---|
| Go | HTTP server, goroutines for concurrency |
| Redis | Distributed shared state (token bucket per client) |
| Lua (via go-redis) | Atomic read-modify-write on Redis — prevents race conditions |
| Docker | Redis deployment |
| `sync.WaitGroup` | Goroutine synchronization in load test |
| Channels | Starting gun pattern — synchronizes goroutine release |

---

## Key Concepts Reference

| Concept | What it means in this project |
|---|---|
| Token Bucket | Bucket holds N tokens. Each request consumes 1. Tokens refill at fixed rate. Allows bursting. |
| Atomic Lua Script | Redis executes script as single operation — safe under concurrent access from multiple goroutines or servers |
| Distributed State | Redis is external and shared — all Go instances enforce the same limit |
| Goroutines | Lightweight Go threads. 20 goroutines simulate 20 concurrent users hitting the server at once |
| Channel (starting gun) | `close(ready)` unblocks all waiting goroutines simultaneously — ensures true concurrency in tests |
| WaitGroup | `wg.Wait()` blocks until all goroutines complete — collects all results before printing |
| IP extraction | `net.SplitHostPort` strips TCP port — same IP always maps to same bucket |
| TTL | Redis key auto-expires after idle period — prevents memory leak from inactive clients |