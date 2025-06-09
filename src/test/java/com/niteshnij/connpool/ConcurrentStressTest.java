package com.niteshnij.connpool;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Stress test: 100 threads each performing 1000 acquire/release cycles.
 * Verifies no connection leaks, correct counters, and no deadlocks.
 */
class ConcurrentStressTest {

    static class FakeConn {
        private static final AtomicInteger ID = new AtomicInteger(0);
        final int id = ID.incrementAndGet();
    }

    private Pool<FakeConn> buildPool(int maxOpen) {
        PoolConfig<FakeConn> cfg = PoolConfig
            .builder(
                (t) -> new FakeConn(),
                (c) -> {}
            )
            .minIdle(0)
            .maxIdle(maxOpen)
            .maxOpen(maxOpen)
            .acquireTimeout(java.time.Duration.ofSeconds(10))
            .idleTimeout(java.time.Duration.ofMinutes(5))
            .maxLifetime(java.time.Duration.ofMinutes(30))
            .sweepInterval(java.time.Duration.ofSeconds(60))
            .build();
        return new PoolBuilder<>(cfg).build();
    }

    @Test
    void concurrentAcquireRelease_noLeaks() throws Exception {
        int threads    = 100;
        int iterations = 1000;
        Pool<FakeConn> pool = buildPool(20);

        CyclicBarrier barrier = new CyclicBarrier(threads);
        AtomicLong acquired = new AtomicLong(0);
        List<Future<?>> futures = new ArrayList<>();

        ExecutorService exec = Executors.newFixedThreadPool(threads);
        for (int i = 0; i < threads; i++) {
            futures.add(exec.submit(() -> {
                try {
                    barrier.await(); // all start at the same time
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                for (int j = 0; j < iterations; j++) {
                    PooledConn<FakeConn> conn = pool.acquire(5000);
                    assertNotNull(conn.get());
                    acquired.incrementAndGet();
                    // simulate some work
                    Thread.yield();
                    conn.release();
                }
                return null;
            }));
        }

        exec.shutdown();
        exec.awaitTermination(60, TimeUnit.SECONDS);

        for (Future<?> f : futures) {
            f.get(); // re-throws any assertion or exception from worker threads
        }

        PoolStats s = pool.stats();
        assertEquals(threads * iterations, acquired.get());
        assertEquals(threads * iterations, s.getTotalAcquired());
        assertEquals(threads * iterations, s.getTotalReleased());
        assertEquals(0, s.getNumInUse(),  "No connections should be in-use after all threads finish");
        assertEquals(s.getNumOpen(), s.getNumIdle(), "All open connections must be idle");
        assertEquals(0, s.getWaitQueueDepth());

        pool.close();

        PoolStats closed = pool.stats();
        assertEquals(0, closed.getNumOpen());
        assertEquals(0, closed.getNumIdle());
    }

    @Test
    void concurrentAcquireRelease_underContention() throws Exception {
        // More threads than maxOpen — forces heavy wait-queue usage
        int threads    = 50;
        int maxOpen    = 5;
        int iterations = 200;
        Pool<FakeConn> pool = buildPool(maxOpen);

        CyclicBarrier barrier = new CyclicBarrier(threads);
        ExecutorService exec  = Executors.newFixedThreadPool(threads);
        List<Future<?>> futs  = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futs.add(exec.submit(() -> {
                try { barrier.await(); } catch (Exception e) { throw new RuntimeException(e); }
                for (int j = 0; j < iterations; j++) {
                    PooledConn<FakeConn> conn = pool.acquire(5000);
                    assertNotNull(conn.get());
                    Thread.yield();
                    conn.release();
                }
                return null;
            }));
        }

        exec.shutdown();
        exec.awaitTermination(60, TimeUnit.SECONDS);
        for (Future<?> f : futs) f.get();

        PoolStats s = pool.stats();
        assertTrue(s.getWaitCount() > 0, "Should have had contention — wait queue should have been used");
        assertEquals(0, s.getNumInUse());
        assertTrue(s.getNumOpen() <= maxOpen);

        pool.close();
    }
}
