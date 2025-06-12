package com.niteshnij.connpool;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Validates idle timeout eviction: connections idle longer than idleTimeout are closed.
 */
class IdleTimeoutTest {

    private static final AtomicInteger CLOSED = new AtomicInteger(0);

    @Test
    void idleTimeout_evictsStaleConnections() throws InterruptedException {
        CLOSED.set(0);

        PoolConfig<String> cfg = PoolConfig
            .builder(
                (t) -> "conn-" + System.nanoTime(),
                (c) -> CLOSED.incrementAndGet()
            )
            .minIdle(0)
            .maxIdle(5)
            .maxOpen(5)
            .acquireTimeout(Duration.ofSeconds(2))
            .idleTimeout(Duration.ofMillis(100))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofMillis(50))
            .build();

        Pool<String> pool = new PoolBuilder<>(cfg).build();

        // acquire and immediately release 3 connections
        for (int i = 0; i < 3; i++) {
            pool.acquire(500).release();
        }

        PoolStats before = pool.stats();
        assertEquals(3, before.getNumIdle());
        assertEquals(0, before.getNumInUse());

        // sleep past idleTimeout + 2 sweep intervals
        Thread.sleep(350);

        PoolStats after = pool.stats();
        assertEquals(0, after.getNumIdle(), "All idle connections should have been evicted");
        assertEquals(3, after.getClosedIdleTimeout(), "Eviction counter must match");
        assertEquals(3, CLOSED.get(), "closeFunc must have been called for each evicted connection");

        pool.close();
    }
}
