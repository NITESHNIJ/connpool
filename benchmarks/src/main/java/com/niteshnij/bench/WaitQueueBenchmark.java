package com.niteshnij.bench;

import com.niteshnij.connpool.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Measures wait-queue latency when pool is fully saturated.
 * All connections in use; callers must queue and wait.
 * Records p50/p95/p99 wait latency at 1000 waiters.
 */
public class WaitQueueBenchmark {

    static final int POOL_SIZE   = 5;
    static final int WAITERS     = 100;
    static final int HOLD_MS     = 5;   // how long each borrower holds the connection

    public static void main(String[] args) throws Exception {
        System.out.println("=== Wait Queue Latency Benchmark ===");
        System.out.printf("Pool size: %d, Concurrent waiters: %d, Hold time: %dms%n%n",
            POOL_SIZE, WAITERS, HOLD_MS);

        List<Long> latenciesUs = Collections.synchronizedList(new ArrayList<>());

        PoolConfig<Object> cfg = PoolConfig
            .builder(
                (t) -> new Object(),
                (c) -> {}
            )
            .minIdle(0)
            .maxIdle(POOL_SIZE)
            .maxOpen(POOL_SIZE)
            .acquireTimeout(Duration.ofSeconds(30))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(30))
            .sweepInterval(Duration.ofSeconds(60))
            .build();

        Pool<Object> pool = new PoolBuilder<>(cfg).build();

        ExecutorService exec = Executors.newFixedThreadPool(WAITERS);
        CyclicBarrier barrier = new CyclicBarrier(WAITERS);

        for (int i = 0; i < WAITERS; i++) {
            exec.submit(() -> {
                try { barrier.await(); } catch (Exception e) { return; }
                long start = System.nanoTime();
                PooledConn<Object> conn = pool.acquire(10_000);
                long waitUs = (System.nanoTime() - start) / 1_000;
                latenciesUs.add(waitUs);
                try { Thread.sleep(HOLD_MS); } catch (InterruptedException ignored) {}
                conn.release();
            });
        }

        exec.shutdown();
        exec.awaitTermination(60, TimeUnit.SECONDS);
        pool.close();

        Collections.sort(latenciesUs);
        System.out.printf("Samples: %d%n", latenciesUs.size());
        System.out.printf("p50 wait: %d µs%n", percentile(latenciesUs, 50));
        System.out.printf("p95 wait: %d µs%n", percentile(latenciesUs, 95));
        System.out.printf("p99 wait: %d µs%n", percentile(latenciesUs, 99));
        System.out.printf("max wait: %d µs%n", latenciesUs.get(latenciesUs.size() - 1));
    }

    static long percentile(List<Long> sorted, int pct) {
        int idx = (int) Math.ceil(pct / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(idx, sorted.size() - 1)));
    }
}
