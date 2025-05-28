# connpool — Design Document

## 1. Overview

`connpool` is a generic, production-grade connection pool for Java 17+. The `Pool<C>` type works
with any connection type `C` via a `ConnectionFactory<C>` and a `ConnectionClose<C>`. The caller
supplies how to create and validate a connection; the pool handles the full lifecycle.

---

## 2. Acquire Lifecycle

```
Acquire(timeoutMs)
       │
       ▼
┌─────────────────────────────────────┐
│  lock                               │
│  idle list non-empty?               │
│  YES → pop (LIFO) → health check    │
│        OK  → unlock → return conn   │
│        FAIL→ discard, retry idle    │
│  NO  → numOpen < maxOpen?           │
│        YES → numOpen++, unlock      │
│              factory() (no lock)    │
│              OK  → return conn      │
│              FAIL→ numOpen--, backoff, retry │
│        NO  → enqueue waiter chan    │
│              unlock                 │
│              block on chan          │
│              timeout → dequeue, ErrAcquireTimeout │
└─────────────────────────────────────┘
```

## 3. Release Lifecycle

```
Release(conn)
       │
       ▼
┌─────────────────────────────────────┐
│  unhealthy OR pool closing?         │
│  YES → closeFunc(conn), numOpen--   │
│        if idle < minIdle → warmer   │
│  NO  → wait queue non-empty?        │
│        YES → deliver to head waiter │
│        NO  → push idle (LIFO)       │
│              idle > maxIdle?        │
│              YES → discard tail     │
└─────────────────────────────────────┘
```

## 4. Connection Lifecycle

```
 created
    │
    ▼
 idle ──── acquire ──► in-use
    │                     │
    │◄──── release ────────┘
    │
    ├── idleTimeout exceeded → evict + close
    └── maxLifetime+jitter exceeded → evict + close
```

## 5. Key Design Decisions

### 5.1 LIFO Idle List

Most-recently-returned connections are borrowed first. Recently-used connections are most likely
still warm (TCP keepalive active, OS buffers warm). FIFO would return the oldest idle connection,
which may have already been closed by the server.

### 5.2 Wait Queue (FIFO)

When `numOpen >= maxOpen`, callers are parked in a FIFO `LinkedBlockingDeque<WaitEntry>`.
FIFO prevents starvation — the oldest waiter always gets the next released connection.
Each waiter holds a `SynchronousQueue<PooledConn<C>>` that it blocks on. Context timeout
removes the entry and throws `AcquireTimeoutException`.

### 5.3 Max Lifetime Jitter

Without jitter, all connections created at startup expire simultaneously → thundering herd on
the database (all TCP handshakes at once). Each `PooledConn` draws a random offset in
`[0, maxLifetimeJitter)` at creation time, spreading expirations across the jitter window.

### 5.4 Exponential Backoff on Factory Failures

When the target service is down, a naive pool hammers the factory in a tight loop, worsening the
outage. This library backs off exponentially (base × 2^attempt + jitter), capped at `backoffMax`,
up to `maxFactoryRetries` attempts.

### 5.5 Generic Type Parameter

`Pool<C>` uses Java generics — fully type-safe at compile time, no unchecked casts. Works for any
`C`: JDBC connections, gRPC channels, Redis clients, raw TCP sockets.

---

## 6. Configuration Reference

| Parameter            | Default  | Description                                              |
|----------------------|----------|----------------------------------------------------------|
| `minIdle`            | 2        | Minimum idle connections maintained at all times         |
| `maxIdle`            | 10       | Maximum idle connections kept in the pool                |
| `maxOpen`            | 20       | Maximum total open connections (idle + in-use)           |
| `acquireTimeout`     | 30s      | Max time `acquire()` will wait before throwing           |
| `idleTimeout`        | 10 min   | Max time a connection may sit idle before eviction       |
| `maxLifetime`        | 30 min   | Max total age of a connection before forced rotation     |
| `maxLifetimeJitter`  | 60s      | Random spread added to `maxLifetime` per connection      |
| `sweepInterval`      | 30s      | How often the eviction sweeper runs                      |
| `backoffBase`        | 50ms     | Initial retry delay on factory failure                   |
| `backoffMax`         | 30s      | Maximum retry delay (cap)                                |
| `backoffMultiplier`  | 2.0      | Exponential growth factor per retry                      |
| `maxFactoryRetries`  | 10       | Max factory retries before propagating error             |
| `healthCheck`        | null     | Optional `Predicate<C>` validated on every borrow        |
| `maxHealthRetries`   | 3        | Max idle connections tried before creating a new one     |
| `pingInterval`       | null     | If set, background goroutine pings idle connections      |

---

## 7. Prometheus Metrics

| Metric                                    | Type      | Description                               |
|-------------------------------------------|-----------|-------------------------------------------|
| `pool_connections_total`                  | Gauge     | Total open connections (idle + in-use)    |
| `pool_connections_idle`                   | Gauge     | Idle connections in the pool              |
| `pool_connections_inuse`                  | Gauge     | Connections currently borrowed            |
| `pool_acquire_duration_seconds`           | Histogram | Time from acquire() call to return        |
| `pool_wait_total`                         | Counter   | Acquire calls that waited in the queue    |
| `pool_wait_duration_seconds`              | Histogram | Time spent in the wait queue              |
| `pool_connections_closed_idle_timeout`    | Counter   | Connections closed due to idle timeout    |
| `pool_connections_closed_max_lifetime`    | Counter   | Connections closed due to max lifetime    |
| `pool_factory_errors_total`               | Counter   | Factory function failures                 |
| `pool_health_check_failures_total`        | Counter   | Health check failures on borrow           |
