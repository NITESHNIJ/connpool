# connpool

A generic, production-grade connection pool for Java 17+.

## Features

- `Pool<C>` works with any connection type via `ConnectionFactory<C>` — JDBC, gRPC, Redis, raw TCP
- Context-aware `acquire(timeoutMs)` with FIFO wait queue and deadline cancellation
- LIFO idle list (most-recently-used connections borrowed first — TCP warmth preserved)
- Min/max idle management with background pre-warming and post-discard replenishment
- Idle timeout + max lifetime eviction with **per-connection jitter** (no thundering herd)
- Pluggable health checks on borrow + optional background pinger
- Exponential backoff on factory failures — prevents connection storms on recovery
- 10 Prometheus metrics: gauges, histograms, counters for full observability
- HTTP admin endpoint: `/pool/stats` (JSON) and `/metrics` (Prometheus text)

## Quick Start

```java
PoolConfig<Socket> config = PoolConfig
    .builder(
        (timeoutMs) -> new Socket("db.host", 5432),
        (s) -> s.close()
    )
    .minIdle(2)
    .maxIdle(10)
    .maxOpen(20)
    .acquireTimeout(Duration.ofSeconds(30))
    .idleTimeout(Duration.ofMinutes(10))
    .maxLifetime(Duration.ofMinutes(30))
    .healthCheck(s -> !s.isClosed())
    .build();

Pool<Socket> pool = new PoolBuilder<>(config).build();

// acquire and use
PooledConn<Socket> conn = pool.acquire(5000);
try {
    Socket s = conn.get();
    // ... use s ...
} catch (IOException e) {
    conn.markUnhealthy(); // pool will discard on release
} finally {
    conn.release();       // returns to pool (or closes if unhealthy)
}

// stats
System.out.println(pool.stats());

// graceful shutdown
pool.close();
```

## Configuration Reference

| Parameter            | Default  | Description                                              |
|----------------------|----------|----------------------------------------------------------|
| `minIdle`            | 2        | Minimum idle connections pre-warmed at startup           |
| `maxIdle`            | 10       | Maximum idle connections kept in pool                    |
| `maxOpen`            | 20       | Maximum total open connections (idle + in-use)           |
| `acquireTimeout`     | 30s      | Max time `acquire()` blocks before `AcquireTimeoutException` |
| `idleTimeout`        | 10 min   | Max idle time before eviction                            |
| `maxLifetime`        | 30 min   | Max connection age before forced rotation                |
| `maxLifetimeJitter`  | 60s      | Per-connection random spread on `maxLifetime`            |
| `sweepInterval`      | 30s      | Eviction sweep frequency                                 |
| `backoffBase`        | 50ms     | Initial retry delay on factory failure                   |
| `backoffMax`         | 30s      | Maximum retry delay cap                                  |
| `backoffMultiplier`  | 2.0      | Exponential growth factor                                |
| `maxFactoryRetries`  | 10       | Max factory retries before propagating error             |
| `healthCheck`        | null     | Optional `Predicate<C>` — validated on every borrow      |
| `maxHealthRetries`   | 3        | Max idle conns tried before creating new one             |
| `pingInterval`       | null     | If set, background pinger validates idle conns           |

## Prometheus Metrics

Add `PoolMetrics` and expose via `/metrics`:

```java
PoolMetrics<Socket> metrics = new PoolMetrics<>(pool, "mypool");
metrics.register();
pool.setMetrics(metrics);

// On scrape: metrics.collect() syncs gauges from pool state
```

### Grafana Dashboard JSON snippet

```json
{
  "panels": [
    { "title": "Open Connections",  "targets": [{"expr": "pool_connections_total{pool=\"mypool\"}"}] },
    { "title": "Idle",              "targets": [{"expr": "pool_connections_idle{pool=\"mypool\"}"}] },
    { "title": "In-Use",            "targets": [{"expr": "pool_connections_inuse{pool=\"mypool\"}"}] },
    { "title": "Acquire p99 (ms)",  "targets": [{"expr": "histogram_quantile(0.99, pool_acquire_duration_seconds_bucket{pool=\"mypool\"}) * 1000"}] },
    { "title": "Wait Queue Depth",  "targets": [{"expr": "pool_wait_total{pool=\"mypool\"}"}] },
    { "title": "Factory Errors",    "targets": [{"expr": "rate(pool_factory_errors_total{pool=\"mypool\"}[1m])"}] }
  ]
}
```

## Building

```bash
mvn clean test         # run all tests
mvn clean package      # build jar
```

## Design

See [DESIGN.md](DESIGN.md) for the acquire/release lifecycle diagrams and key decision rationale.

See [BENCHMARKS.md](BENCHMARKS.md) for throughput numbers and comparison vs no-pool baseline.
