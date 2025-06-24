package com.niteshnij.connpool;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies exponential backoff when the factory fails intermittently.
 */
class FactoryBackoffTest {

    @Test
    void factory_failsThenSucceeds_backoffApplied() throws Exception {
        AtomicInteger attempts = new AtomicInteger(0);
        int failTimes = 3;

        PoolConfig<String> cfg = PoolConfig
            .builder(
                (t) -> {
                    int n = attempts.incrementAndGet();
                    if (n <= failTimes) throw new RuntimeException("simulated failure #" + n);
                    return "conn-" + n;
                },
                (c) -> {}
            )
            .minIdle(0).maxIdle(5).maxOpen(5)
            .acquireTimeout(Duration.ofSeconds(10))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            .backoffBase(Duration.ofMillis(10))
            .backoffMax(Duration.ofMillis(100))
            .backoffMultiplier(2.0)
            .maxFactoryRetries(5)
            .build();

        Pool<String> pool = new PoolBuilder<>(cfg).build();

        long start = System.currentTimeMillis();
        PooledConn<String> conn = pool.acquire(5000);
        long elapsed = System.currentTimeMillis() - start;

        assertNotNull(conn);
        assertNotNull(conn.get());
        assertTrue(attempts.get() > failTimes, "Factory must have been retried past failures");

        // Should have waited at least backoffBase * failTimes ms due to backoff
        assertTrue(elapsed >= 10, "Should have backed off for at least one base delay");

        assertEquals(failTimes, pool.stats().getFactoryErrors());

        conn.release();
        pool.close();
    }

    @Test
    void factory_alwaysFails_throwsAfterMaxRetries() {
        PoolConfig<String> cfg = PoolConfig
            .builder(
                (t) -> { throw new RuntimeException("always fails"); },
                (c) -> {}
            )
            .minIdle(0).maxIdle(5).maxOpen(5)
            .acquireTimeout(Duration.ofSeconds(5))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            .backoffBase(Duration.ofMillis(5))
            .backoffMax(Duration.ofMillis(20))
            .backoffMultiplier(2.0)
            .maxFactoryRetries(3)
            .build();

        Pool<String> pool = new PoolBuilder<>(cfg).build();
        assertThrows(PoolException.class, () -> pool.acquire(2000),
            "Should throw after max retries exhausted");
        pool.close();
    }

    @Test
    void exponentialBackoff_delayGrowth() {
        ExponentialBackoff backoff = new ExponentialBackoff(
            Duration.ofMillis(50), Duration.ofSeconds(10), 2.0);

        long prev = 0;
        for (int i = 0; i < 6; i++) {
            long ms = backoff.next().toMillis();
            assertTrue(ms >= prev || ms == Duration.ofSeconds(10).toMillis(),
                "Each delay should be >= previous or capped at max");
            prev = ms;
        }
    }
}
