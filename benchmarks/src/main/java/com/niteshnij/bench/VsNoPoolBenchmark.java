package com.niteshnij.bench;

import com.niteshnij.connpool.*;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Compares pool vs no-pool (create new connection per operation) at 50 concurrent threads.
 *
 * This is the core justification for connection pooling. The "no-pool" baseline
 * simulates the cost of creating a new connection on every request (factory overhead).
 */
public class VsNoPoolBenchmark {

    static final int THREADS   = 50;
    static final int OPS       = 50_000;
    static final int POOL_SIZE = 10;

    public static void main(String[] args) throws Exception {
        System.out.println("=== Pool vs No-Pool Benchmark ===");
        System.out.printf("%d threads, %d total operations, pool size = %d%n%n", THREADS, OPS, POOL_SIZE);

        long noPoolNs   = benchmarkNoPool();
        long pooledNs   = benchmarkPooled();

        double noPoolOps  = (double) OPS / noPoolNs * 1e9;
        double pooledOps  = (double) OPS / pooledNs  * 1e9;
        double improvement = (pooledOps - noPoolOps) / noPoolOps * 100;

        System.out.printf("No-pool baseline: %.0f ops/sec (%.2f µs/op)%n",
            noPoolOps, noPoolNs / 1000.0 / OPS);
        System.out.printf("With pool:        %.0f ops/sec (%.2f µs/op)%n",
            pooledOps, pooledNs / 1000.0 / OPS);
        System.out.printf("Improvement:      +%.1f%%%n", improvement);
    }

    static long benchmarkNoPool() throws Exception {
        AtomicLong counter = new AtomicLong(0);
        ExecutorService exec = Executors.newFixedThreadPool(THREADS);
        CyclicBarrier barrier = new CyclicBarrier(THREADS);

        long start = System.nanoTime();
        for (int i = 0; i < THREADS; i++) {
            exec.submit(() -> {
                try { barrier.await(); } catch (Exception e) { return; }
                for (int j = 0; j < OPS / THREADS; j++) {
                    // simulate connection creation cost: ~1µs object allocation
                    FakeExpensiveConn conn = new FakeExpensiveConn();
                    conn.use();
                    conn.close();
                    counter.incrementAndGet();
                }
            });
        }
        exec.shutdown();
        exec.awaitTermination(60, TimeUnit.SECONDS);
        return System.nanoTime() - start;
    }

    static long benchmarkPooled() throws Exception {
        PoolConfig<FakeExpensiveConn> cfg = PoolConfig
            .builder(
                (t) -> new FakeExpensiveConn(),
                (c) -> c.close()
            )
            .minIdle(POOL_SIZE / 2)
            .maxIdle(POOL_SIZE)
            .maxOpen(POOL_SIZE)
            .acquireTimeout(Duration.ofSeconds(10))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            .build();

        Pool<FakeExpensiveConn> pool = new PoolBuilder<>(cfg).build();
        Thread.sleep(100); // pre-warm

        ExecutorService exec = Executors.newFixedThreadPool(THREADS);
        CyclicBarrier barrier = new CyclicBarrier(THREADS);
        AtomicLong counter = new AtomicLong(0);

        long start = System.nanoTime();
        for (int i = 0; i < THREADS; i++) {
            exec.submit(() -> {
                try { barrier.await(); } catch (Exception e) { return; }
                for (int j = 0; j < OPS / THREADS; j++) {
                    PooledConn<FakeExpensiveConn> conn = pool.acquire(5000);
                    conn.get().use();
                    conn.release();
                    counter.incrementAndGet();
                }
            });
        }
        exec.shutdown();
        exec.awaitTermination(60, TimeUnit.SECONDS);
        long elapsed = System.nanoTime() - start;

        pool.close();
        return elapsed;
    }

    static class FakeExpensiveConn {
        // simulate allocation overhead (in real life: TCP handshake + TLS + auth)
        final byte[] payload = new byte[1024];
        boolean closed = false;

        void use()  { if (closed) throw new IllegalStateException("Using closed conn"); }
        void close() { closed = true; }
    }
}
