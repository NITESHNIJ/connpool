package com.niteshnij.connpool;

import io.prometheus.client.*;

/**
 * Prometheus metrics collector for a {@link Pool}.
 *
 * <p>Registers 10 metrics covering connections, acquire latency,
 * wait queue, eviction, and factory errors.
 *
 * <p>Usage:
 * <pre>{@code
 * Pool<MyConn> pool = new PoolBuilder<>(config).build();
 * PoolMetrics<MyConn> metrics = new PoolMetrics<>(pool, "mypool");
 * metrics.register();
 * }</pre>
 */
public final class PoolMetrics<C> {

    private final Pool<C> pool;
    private final String  poolName;

    // --- gauges ---
    private final Gauge gTotal;
    private final Gauge gIdle;
    private final Gauge gInUse;

    // --- histograms ---
    private final Histogram hAcquireDuration;
    private final Histogram hWaitDuration;

    // --- counters ---
    private final Counter cWaitTotal;
    private final Counter cClosedIdleTimeout;
    private final Counter cClosedMaxLifetime;
    private final Counter cFactoryErrors;
    private final Counter cHealthCheckFailures;

    // snapshot of last-seen counter values, for delta computation
    private long lastWaitCount           = 0;
    private long lastClosedIdleTimeout   = 0;
    private long lastClosedMaxLifetime   = 0;
    private long lastFactoryErrors       = 0;
    private long lastHealthCheckFailures = 0;

    public PoolMetrics(Pool<C> pool, String poolName) {
        this.pool     = pool;
        this.poolName = poolName;

        String[] labelNames = {"pool"};
        String[] labelValues = {poolName};

        gTotal = Gauge.build()
            .name("pool_connections_total")
            .help("Total open connections (idle + in-use)")
            .labelNames(labelNames)
            .create();

        gIdle = Gauge.build()
            .name("pool_connections_idle")
            .help("Idle connections in the pool")
            .labelNames(labelNames)
            .create();

        gInUse = Gauge.build()
            .name("pool_connections_inuse")
            .help("Connections currently borrowed by callers")
            .labelNames(labelNames)
            .create();

        hAcquireDuration = Histogram.build()
            .name("pool_acquire_duration_seconds")
            .help("Time from acquire() call to connection returned")
            .labelNames(labelNames)
            .buckets(0.0001, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5)
            .create();

        hWaitDuration = Histogram.build()
            .name("pool_wait_duration_seconds")
            .help("Time spent waiting in the wait queue")
            .labelNames(labelNames)
            .buckets(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0)
            .create();

        cWaitTotal = Counter.build()
            .name("pool_wait_total")
            .help("Acquire() calls that waited in the wait queue")
            .labelNames(labelNames)
            .create();

        cClosedIdleTimeout = Counter.build()
            .name("pool_connections_closed_idle_timeout")
            .help("Connections closed due to idle timeout")
            .labelNames(labelNames)
            .create();

        cClosedMaxLifetime = Counter.build()
            .name("pool_connections_closed_max_lifetime")
            .help("Connections closed due to max lifetime rotation")
            .labelNames(labelNames)
            .create();

        cFactoryErrors = Counter.build()
            .name("pool_factory_errors_total")
            .help("Factory function failures")
            .labelNames(labelNames)
            .create();

        cHealthCheckFailures = Counter.build()
            .name("pool_health_check_failures_total")
            .help("Health check failures on borrow")
            .labelNames(labelNames)
            .create();
    }

    /** Register all metrics with the default Prometheus registry. */
    public void register() {
        gTotal.register();
        gIdle.register();
        gInUse.register();
        hAcquireDuration.register();
        hWaitDuration.register();
        cWaitTotal.register();
        cClosedIdleTimeout.register();
        cClosedMaxLifetime.register();
        cFactoryErrors.register();
        cHealthCheckFailures.register();
    }

    /**
     * Snapshot pool stats into Prometheus metrics. Call this from a scrape endpoint
     * or on a push schedule. Gauges are set; counters are incremented by delta.
     */
    public void collect() {
        PoolStats s = pool.stats();
        String name = poolName;

        gTotal.labels(name).set(s.getNumOpen());
        gIdle.labels(name).set(s.getNumIdle());
        gInUse.labels(name).set(s.getNumInUse());

        long deltaWait = s.getWaitCount() - lastWaitCount;
        if (deltaWait > 0) { cWaitTotal.labels(name).inc(deltaWait); lastWaitCount = s.getWaitCount(); }

        long deltaIdleClosed = s.getClosedIdleTimeout() - lastClosedIdleTimeout;
        if (deltaIdleClosed > 0) { cClosedIdleTimeout.labels(name).inc(deltaIdleClosed); lastClosedIdleTimeout = s.getClosedIdleTimeout(); }

        long deltaLifetimeClosed = s.getClosedMaxLifetime() - lastClosedMaxLifetime;
        if (deltaLifetimeClosed > 0) { cClosedMaxLifetime.labels(name).inc(deltaLifetimeClosed); lastClosedMaxLifetime = s.getClosedMaxLifetime(); }

        long deltaFactoryErr = s.getFactoryErrors() - lastFactoryErrors;
        if (deltaFactoryErr > 0) { cFactoryErrors.labels(name).inc(deltaFactoryErr); lastFactoryErrors = s.getFactoryErrors(); }

        long deltaHealthErr = s.getHealthCheckFailures() - lastHealthCheckFailures;
        if (deltaHealthErr > 0) { cHealthCheckFailures.labels(name).inc(deltaHealthErr); lastHealthCheckFailures = s.getHealthCheckFailures(); }
    }

    /** Record an acquire duration observation (called by Pool internals or wrapper). */
    public void recordAcquire(double durationSeconds) {
        hAcquireDuration.labels(poolName).observe(durationSeconds);
    }

    /** Record a wait-queue duration observation. */
    public void recordWait(double durationSeconds) {
        hWaitDuration.labels(poolName).observe(durationSeconds);
    }
}
