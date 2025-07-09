package com.niteshnij.example;

import com.niteshnij.connpool.*;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Example: simulated gRPC channel pool.
 *
 * <p>In a real project, replace FakeChannel with ManagedChannel from io.grpc.
 * This demo shows connection reuse across 1000 "RPC" calls and prints pool stats.
 */
public class GrpcPoolExample {

    /** Simulates a gRPC ManagedChannel. Replace with real ManagedChannel in production. */
    static class FakeChannel {
        private static final AtomicLong ID_SEQ = new AtomicLong(0);
        final long id = ID_SEQ.incrementAndGet();
        volatile boolean shutdown = false;

        String call(String method) {
            if (shutdown) throw new RuntimeException("Channel is shut down");
            return "OK:" + method + "@channel-" + id;
        }

        void shutdown() { shutdown = true; }
    }

    public static void main(String[] args) throws Exception {
        PoolConfig<FakeChannel> config = PoolConfig
            .builder(
                (t) -> new FakeChannel(),
                (ch) -> ch.shutdown()
            )
            .minIdle(2)
            .maxIdle(5)
            .maxOpen(10)
            .acquireTimeout(Duration.ofSeconds(5))
            .idleTimeout(Duration.ofMinutes(10))
            .maxLifetime(Duration.ofMinutes(30))
            .healthCheck(ch -> !ch.shutdown)
            .build();

        Pool<FakeChannel> pool = new PoolBuilder<>(config).build();
        Thread.sleep(100);

        int totalRpcs = 1000;
        int concurrency = 20;
        ExecutorService exec = Executors.newFixedThreadPool(concurrency);
        CyclicBarrier barrier = new CyclicBarrier(concurrency);
        AtomicLong successes = new AtomicLong(0);

        for (int i = 0; i < concurrency; i++) {
            final int threadId = i;
            exec.submit(() -> {
                try { barrier.await(); } catch (Exception e) { return; }
                for (int j = 0; j < totalRpcs / concurrency; j++) {
                    PooledConn<FakeChannel> conn = pool.acquire(3000);
                    try {
                        String result = conn.get().call("SayHello/thread-" + threadId);
                        if (result.startsWith("OK:")) successes.incrementAndGet();
                    } finally {
                        conn.release();
                    }
                }
            });
        }

        exec.shutdown();
        exec.awaitTermination(30, TimeUnit.SECONDS);

        PoolStats s = pool.stats();
        System.out.printf("gRPC pool example — %d RPCs, %d successes%n", totalRpcs, successes.get());
        System.out.printf("Connections ever created: %d (pool reused existing ones)%n", s.getTotalCreated());
        System.out.printf("Pool stats: %s%n", s);

        pool.close();
    }
}
