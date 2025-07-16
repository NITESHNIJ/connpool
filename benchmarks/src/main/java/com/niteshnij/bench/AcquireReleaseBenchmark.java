package com.niteshnij.bench;

import com.niteshnij.connpool.*;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Throughput benchmark: Acquire/Release loop at N concurrent threads.
 * Sweeps pool sizes 1 to 64 and reports ops/sec.
 *
 * Run: mvn exec:java -Dexec.mainClass=com.niteshnij.bench.AcquireReleaseBenchmark
 */
public class AcquireReleaseBenchmark {

    static final int   WARMUP_OPS   = 10_000;
    static final int   MEASURE_OPS  = 100_000;
    static final int[] POOL_SIZES   = {1, 2, 4, 8, 16, 32, 64};
    static final int[] THREAD_COUNTS = {1, 2, 4, 8, 16, 32, 64};

    public static void main(String[] args) throws Exception {
        System.out.printf("%-12s %-12s %-18s %-18s%n",
            "Threads", "PoolSize", "Throughput(op/s)", "AvgLatency(µs)");
        System.out.println("-".repeat(64));

        for (int threads : THREAD_COUNTS) {
            for (int poolSize : POOL_SIZES) {
                long result = benchmark(threads, poolSize);
                // result is ns/op; convert
                double opsPerSec = 1e9 / result;
                double avgLatencyUs = result / 1000.0;
                System.out.printf("%-12d %-12d %-18.0f %-18.2f%n",
                    threads, poolSize, opsPerSec, avgLatencyUs);
            }
        }
    }

    static long benchmark(int numThreads, int poolSize) throws Exception {
        Pool<FakeConn> pool = buildPool(poolSize);

        // warm up
        runAll(pool, numThreads, WARMUP_OPS);

        // measure
        long startNs = System.nanoTime();
        long ops = runAll(pool, numThreads, MEASURE_OPS);
        long elapsedNs = System.nanoTime() - startNs;

        pool.close();
        return elapsedNs / Math.max(ops, 1);
    }

    static long runAll(Pool<FakeConn> pool, int numThreads, int totalOps) throws Exception {
        int opsPerThread = Math.max(1, totalOps / numThreads);
        ExecutorService exec = Executors.newFixedThreadPool(numThreads);
        CyclicBarrier barrier = new CyclicBarrier(numThreads);
        AtomicLong totalCompleted = new AtomicLong(0);

        for (int i = 0; i < numThreads; i++) {
            exec.submit(() -> {
                try { barrier.await(); } catch (Exception e) { return; }
                for (int j = 0; j < opsPerThread; j++) {
                    PooledConn<FakeConn> c = pool.acquire(5000);
                    Thread.yield(); // simulate minimal work
                    c.release();
                    totalCompleted.incrementAndGet();
                }
            });
        }

        exec.shutdown();
        exec.awaitTermination(60, TimeUnit.SECONDS);
        return totalCompleted.get();
    }

    static Pool<FakeConn> buildPool(int maxOpen) {
        PoolConfig<FakeConn> cfg = PoolConfig
            .builder(
                (t) -> new FakeConn(),
                (c) -> {}
            )
            .minIdle(0)
            .maxIdle(maxOpen)
            .maxOpen(maxOpen)
            .acquireTimeout(Duration.ofSeconds(10))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            .build();
        return new PoolBuilder<>(cfg).build();
    }

    static class FakeConn {}
}
