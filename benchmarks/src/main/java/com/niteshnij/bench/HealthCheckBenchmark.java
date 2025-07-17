package com.niteshnij.bench;

import com.niteshnij.connpool.*;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Measures per-borrow overhead of health checks vs no health check.
 */
public class HealthCheckBenchmark {

    static final int THREADS = 16;
    static final int OPS     = 100_000;

    public static void main(String[] args) throws Exception {
        System.out.println("=== Health Check Overhead Benchmark ===");

        long noCheckNs  = bench(false);
        long withCheckNs = bench(true);

        double noCheckOps   = (double) OPS / noCheckNs * 1e9;
        double withCheckOps = (double) OPS / withCheckNs * 1e9;
        double overhead     = (noCheckOps - withCheckOps) / noCheckOps * 100;

        System.out.printf("No health check:   %.0f ops/sec (%.2f µs/op)%n",
            noCheckOps, noCheckNs / 1000.0 / OPS);
        System.out.printf("With health check: %.0f ops/sec (%.2f µs/op)%n",
            withCheckOps, withCheckNs / 1000.0 / OPS);
        System.out.printf("Health check overhead: %.1f%% throughput reduction%n", overhead);
    }

    static long bench(boolean withHealthCheck) throws Exception {
        PoolConfig.Builder<Object> builder = PoolConfig
            .builder(
                (t) -> new Object(),
                (c) -> {}
            )
            .minIdle(0).maxIdle(THREADS).maxOpen(THREADS)
            .acquireTimeout(Duration.ofSeconds(10))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60));

        if (withHealthCheck) {
            builder.healthCheck(c -> true); // trivial check — overhead is the call itself
        }

        Pool<Object> pool = new PoolBuilder<>(builder.build()).build();

        ExecutorService exec = Executors.newFixedThreadPool(THREADS);
        CyclicBarrier barrier = new CyclicBarrier(THREADS);
        AtomicLong counter = new AtomicLong(0);

        long start = System.nanoTime();
        for (int i = 0; i < THREADS; i++) {
            exec.submit(() -> {
                try { barrier.await(); } catch (Exception e) { return; }
                for (int j = 0; j < OPS / THREADS; j++) {
                    PooledConn<Object> c = pool.acquire(5000);
                    c.release();
                    counter.incrementAndGet();
                }
            });
        }
        exec.shutdown();
        exec.awaitTermination(30, TimeUnit.SECONDS);
        long elapsed = System.nanoTime() - start;

        pool.close();
        return elapsed;
    }
}
