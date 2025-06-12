package com.niteshnij.connpool;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Validates max lifetime rotation: connections older than maxLifetime+jitter are evicted.
 */
class MaxLifetimeTest {

    @Test
    void maxLifetime_evictsOldConnections() throws InterruptedException {
        AtomicInteger closed = new AtomicInteger(0);

        PoolConfig<String> cfg = PoolConfig
            .builder(
                (t) -> "conn-" + System.nanoTime(),
                (c) -> closed.incrementAndGet()
            )
            .minIdle(0)
            .maxIdle(5)
            .maxOpen(5)
            .acquireTimeout(Duration.ofSeconds(2))
            .idleTimeout(Duration.ofMinutes(10))   // long — should not trigger
            .maxLifetime(Duration.ofMillis(100))
            .maxLifetimeJitter(Duration.ZERO)       // no jitter for deterministic test
            .sweepInterval(Duration.ofMillis(50))
            .build();

        Pool<String> pool = new PoolBuilder<>(cfg).build();

        // create 3 connections and put them back idle
        for (int i = 0; i < 3; i++) pool.acquire(500).release();
        assertEquals(3, pool.stats().getNumIdle());

        // wait past maxLifetime + 2 sweep cycles
        Thread.sleep(350);

        PoolStats s = pool.stats();
        assertEquals(0, s.getNumIdle(), "All connections should be evicted by max lifetime");
        assertEquals(3, s.getClosedMaxLifetime());
        assertEquals(3, closed.get());

        pool.close();
    }
}
