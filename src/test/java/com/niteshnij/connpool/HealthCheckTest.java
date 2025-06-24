package com.niteshnij.connpool;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests health check behavior: validate-on-borrow, MarkUnhealthy, background pinger.
 */
class HealthCheckTest {

    @Test
    void poisonedConnection_transparentlyReplaced() throws Exception {
        AtomicInteger id = new AtomicInteger(0);
        AtomicBoolean poisonNext = new AtomicBoolean(false);

        // factory creates a unique id per connection
        PoolConfig<Integer> cfg = PoolConfig
            .builder(
                (t) -> id.incrementAndGet(),
                (c) -> {}
            )
            .minIdle(0)
            .maxIdle(5)
            .maxOpen(5)
            .acquireTimeout(Duration.ofSeconds(2))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            // health check: a connection with id==poison is "bad"
            .healthCheck(c -> !poisonNext.get())
            .maxHealthRetries(3)
            .build();

        Pool<Integer> pool = new PoolBuilder<>(cfg).build();

        // first acquire — healthy
        PooledConn<Integer> c1 = pool.acquire(500);
        int firstId = c1.get();
        c1.release();

        // poison the health check so next borrow from idle fails
        poisonNext.set(true);

        // acquire — should discard unhealthy idle conn and create a new one
        PooledConn<Integer> c2 = pool.acquire(500);
        int secondId = c2.get();
        c2.release();

        // secondId should be a newly created connection (id > firstId)
        assertTrue(secondId > firstId,
            "Pool should have created a new conn after health-check failure, got id=" + secondId);

        PoolStats s = pool.stats();
        assertTrue(s.getHealthCheckFailures() >= 1);

        pool.close();
    }

    @Test
    void markUnhealthy_closedOnRelease() {
        PoolConfig<String> cfg = PoolConfig
            .builder(
                (t) -> "conn",
                (c) -> {}
            )
            .minIdle(0).maxIdle(5).maxOpen(5)
            .acquireTimeout(Duration.ofSeconds(1))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            .build();

        Pool<String> pool = new PoolBuilder<>(cfg).build();
        PooledConn<String> conn = pool.acquire(500);
        conn.markUnhealthy();
        conn.release();

        assertEquals(0, pool.stats().getNumOpen(), "Unhealthy conn should be closed and numOpen=0");
        pool.close();
    }

    @Test
    void backgroundPinger_removesDeadConnections() throws InterruptedException {
        AtomicBoolean dead = new AtomicBoolean(false);

        PoolConfig<String> cfg = PoolConfig
            .builder(
                (t) -> "conn",
                (c) -> {}
            )
            .minIdle(0).maxIdle(3).maxOpen(3)
            .acquireTimeout(Duration.ofSeconds(2))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            .healthCheck(c -> !dead.get())
            .pingInterval(Duration.ofMillis(50))
            .build();

        Pool<String> pool = new PoolBuilder<>(cfg).build();

        for (int i = 0; i < 3; i++) pool.acquire(500).release();
        assertEquals(3, pool.stats().getNumIdle());

        // mark all connections as dead
        dead.set(true);
        Thread.sleep(300); // allow pinger to run a few cycles

        assertEquals(0, pool.stats().getNumIdle(),
            "Pinger should have removed all dead idle connections");

        pool.close();
    }
}
