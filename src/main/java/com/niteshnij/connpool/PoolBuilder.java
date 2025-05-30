package com.niteshnij.connpool;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

/**
 * Constructs and initialises a {@link Pool}. Pre-warms minIdle connections
 * concurrently and starts the background eviction sweeper.
 */
public final class PoolBuilder<C> {

    private static final Logger log = LoggerFactory.getLogger(PoolBuilder.class);

    private final PoolConfig<C> config;

    public PoolBuilder(PoolConfig<C> config) {
        this.config = config;
    }

    /**
     * Validate config, create the Pool, pre-warm minIdle connections, start eviction.
     *
     * @throws PoolException if pre-warming fails fatally
     */
    public Pool<C> build() {
        Pool<C> pool = new Pool<>(config);

        preWarm(pool);
        Eviction.start(pool);

        if (config.getPingInterval() != null) {
            HealthPinger.start(pool);
        }

        return pool;
    }

    private void preWarm(Pool<C> pool) {
        int target = config.getMinIdle();
        if (target <= 0) return;

        // bound concurrent factory calls with a semaphore-like structure
        int threads = Math.min(target, Runtime.getRuntime().availableProcessors() * 2);
        ExecutorService exec = Executors.newFixedThreadPool(threads, r -> {
            Thread t = new Thread(r, "connpool-prewarm");
            t.setDaemon(true);
            return t;
        });

        List<Future<PooledConn<C>>> futures = new ArrayList<>(target);
        long timeoutMs = config.getAcquireTimeout().toMillis();

        for (int i = 0; i < target; i++) {
            futures.add(exec.submit(() -> pool.createConn(timeoutMs)));
        }

        exec.shutdown();

        for (Future<PooledConn<C>> f : futures) {
            try {
                PooledConn<C> conn = f.get(timeoutMs, TimeUnit.MILLISECONDS);
                pool.lock.lock();
                try {
                    pool.idleList.addFirst(conn);
                    pool.numOpen++;
                } finally {
                    pool.lock.unlock();
                }
            } catch (Exception e) {
                log.warn("Pre-warm factory error: {}", e.getMessage());
                pool.factoryErrors.incrementAndGet();
                // non-fatal — pool can still serve requests; it will open conns lazily
            }
        }

        log.debug("Pre-warm complete: {} idle connections ready", pool.idleList.size());
    }
}
