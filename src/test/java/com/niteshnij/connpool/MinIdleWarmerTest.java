package com.niteshnij.connpool;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies that the min-idle warmer replenishes connections after eviction.
 */
class MinIdleWarmerTest {

    @Test
    void minIdle_restoredAfterEviction() throws InterruptedException {
        AtomicInteger created = new AtomicInteger(0);

        PoolConfig<String> cfg = PoolConfig
            .builder(
                (t) -> { created.incrementAndGet(); return "conn-" + created.get(); },
                (c) -> {}
            )
            .minIdle(3)
            .maxIdle(5)
            .maxOpen(10)
            .acquireTimeout(Duration.ofSeconds(2))
            .idleTimeout(Duration.ofMillis(80))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofMillis(40))
            .build();

        Pool<String> pool = new PoolBuilder<>(cfg).build();

        // allow pre-warm to complete
        Thread.sleep(200);
        assertEquals(3, pool.stats().getNumIdle(), "Pre-warm should have created minIdle=3 connections");

        // wait for idle timeout to evict them all, then warmer to replenish
        Thread.sleep(600);

        PoolStats s = pool.stats();
        assertEquals(3, s.getNumIdle(), "Warmer should have restored idle count to minIdle=3");

        pool.close();
    }

    @Test
    void minIdle_prewarmOnNew() throws InterruptedException {
        PoolConfig<String> cfg = PoolConfig
            .builder(
                (t) -> "conn",
                (c) -> {}
            )
            .minIdle(4)
            .maxIdle(10)
            .maxOpen(10)
            .acquireTimeout(Duration.ofSeconds(2))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            .build();

        Pool<String> pool = new PoolBuilder<>(cfg).build();
        Thread.sleep(200);

        assertEquals(4, pool.stats().getNumIdle(), "Pre-warm should create minIdle connections on pool creation");
        pool.close();
    }

    @Test
    void minIdle_replenishAfterDiscard() throws InterruptedException {
        PoolConfig<String> cfg = PoolConfig
            .builder(
                (t) -> "conn",
                (c) -> {}
            )
            .minIdle(2)
            .maxIdle(5)
            .maxOpen(10)
            .acquireTimeout(Duration.ofSeconds(2))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            .build();

        Pool<String> pool = new PoolBuilder<>(cfg).build();
        Thread.sleep(200); // let pre-warm settle
        assertEquals(2, pool.stats().getNumIdle());

        // acquire both, mark unhealthy — discard on release
        PooledConn<String> c1 = pool.acquire(500);
        PooledConn<String> c2 = pool.acquire(500);
        c1.markUnhealthy();
        c2.markUnhealthy();
        c1.release();
        c2.release();

        // warmer should kick in asynchronously
        Thread.sleep(300);
        assertEquals(2, pool.stats().getNumIdle(),
            "Warmer should replenish idle after unhealthy discard");

        pool.close();
    }
}
