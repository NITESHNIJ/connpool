package com.niteshnij.connpool;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies the full acquire → use → release lifecycle in a single thread.
 */
class SingleThreadLifecycleTest {

    private static final AtomicInteger ID = new AtomicInteger(0);

    static class FakeConn {
        final int id = ID.incrementAndGet();
        boolean closed = false;
    }

    private Pool<FakeConn> buildPool(int minIdle, int maxIdle, int maxOpen) {
        PoolConfig<FakeConn> cfg = PoolConfig
            .builder(
                (t) -> new FakeConn(),
                (c) -> c.closed = true
            )
            .minIdle(minIdle)
            .maxIdle(maxIdle)
            .maxOpen(maxOpen)
            .acquireTimeout(java.time.Duration.ofSeconds(2))
            .idleTimeout(java.time.Duration.ofMinutes(10))
            .maxLifetime(java.time.Duration.ofMinutes(30))
            .sweepInterval(java.time.Duration.ofSeconds(60))
            .build();
        return new PoolBuilder<>(cfg).build();
    }

    @Test
    void acquireAndRelease_updatesStats() {
        Pool<FakeConn> pool = buildPool(0, 5, 10);

        PoolStats before = pool.stats();
        assertEquals(0, before.getNumOpen());
        assertEquals(0, before.getNumInUse());
        assertEquals(0, before.getNumIdle());

        PooledConn<FakeConn> conn = pool.acquire(1000);
        assertNotNull(conn);
        assertNotNull(conn.get());

        PoolStats during = pool.stats();
        assertEquals(1, during.getNumOpen());
        assertEquals(1, during.getNumInUse());
        assertEquals(0, during.getNumIdle());

        conn.release();

        PoolStats after = pool.stats();
        assertEquals(1, after.getNumOpen());
        assertEquals(0, after.getNumInUse());
        assertEquals(1, after.getNumIdle());
        assertEquals(1, after.getTotalAcquired());
        assertEquals(1, after.getTotalReleased());

        pool.close();
    }

    @Test
    void multipleAcquireRelease_singleThread() {
        Pool<FakeConn> pool = buildPool(0, 3, 5);

        for (int i = 0; i < 10; i++) {
            PooledConn<FakeConn> c = pool.acquire(500);
            assertNotNull(c.get());
            c.release();
        }

        PoolStats s = pool.stats();
        assertEquals(10, s.getTotalAcquired());
        assertEquals(10, s.getTotalReleased());
        // pool reuses connections — numOpen should be 1
        assertEquals(1, s.getNumOpen());
        assertEquals(0, s.getNumInUse());
        assertEquals(1, s.getNumIdle());

        pool.close();
    }

    @Test
    void markUnhealthy_discardsOnRelease() {
        Pool<FakeConn> pool = buildPool(0, 5, 5);

        PooledConn<FakeConn> conn = pool.acquire(500);
        FakeConn raw = conn.get();
        assertFalse(raw.closed);

        conn.markUnhealthy();
        conn.release();

        assertTrue(raw.closed, "Unhealthy connection must be closed on release");

        PoolStats s = pool.stats();
        assertEquals(0, s.getNumOpen());
        assertEquals(0, s.getNumIdle());

        pool.close();
    }

    @Test
    void closePool_rejectsNewAcquires() {
        Pool<FakeConn> pool = buildPool(0, 5, 5);
        pool.close();
        assertThrows(PoolClosedException.class, () -> pool.acquire(500));
    }

    @Test
    void minIdle_preWarmsConnections() throws InterruptedException {
        Pool<FakeConn> pool = buildPool(3, 5, 10);
        // give pre-warm a moment to complete
        Thread.sleep(200);
        PoolStats s = pool.stats();
        assertEquals(3, s.getNumIdle(), "Pre-warm should create minIdle connections");
        pool.close();
    }
}
