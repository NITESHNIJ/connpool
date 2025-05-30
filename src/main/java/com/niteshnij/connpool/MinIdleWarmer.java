package com.niteshnij.connpool;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Opens connections to restore idle count to {@code minIdle} after eviction or discard.
 */
public final class MinIdleWarmer {

    private static final Logger log = LoggerFactory.getLogger(MinIdleWarmer.class);

    private MinIdleWarmer() {}

    public static <C> void replenish(Pool<C> pool) {
        if (pool.closing.get()) return;

        int needed;
        pool.lock.lock();
        try {
            needed = pool.config.getMinIdle() - pool.idleList.size();
            if (needed <= 0) return;
            // reserve numOpen slots optimistically
            int canOpen = pool.config.getMaxOpen() - pool.numOpen;
            needed = Math.min(needed, canOpen);
            if (needed <= 0) return;
            pool.numOpen += needed;
        } finally {
            pool.lock.unlock();
        }

        final int toOpen = needed;
        Thread t = new Thread(() -> {
            long timeoutMs = pool.config.getAcquireTimeout().toMillis();
            for (int i = 0; i < toOpen; i++) {
                if (pool.closing.get()) break;
                try {
                    PooledConn<C> conn = pool.createConn(timeoutMs);
                    pool.lock.lock();
                    try {
                        pool.idleList.addFirst(conn);
                    } finally {
                        pool.lock.unlock();
                    }
                } catch (Exception e) {
                    log.warn("MinIdleWarmer factory error: {}", e.getMessage());
                    pool.lock.lock();
                    try { pool.numOpen--; } finally { pool.lock.unlock(); }
                    pool.factoryErrors.incrementAndGet();
                }
            }
        }, "connpool-warmer");
        t.setDaemon(true);
        t.start();
    }
}
