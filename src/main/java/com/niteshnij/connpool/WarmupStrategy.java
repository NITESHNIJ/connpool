package com.niteshnij.connpool;

/**
 * Encapsulates strategies for how to warm the pool after pool creation or connection loss.
 * Currently a namespace for static helpers; can be extended to support adaptive sizing.
 */
final class WarmupStrategy {

    private WarmupStrategy() {}

    /**
     * Triggered on Release when a connection is discarded (unhealthy or lifetime-expired)
     * and idle count falls below minIdle. Spawns a daemon thread to replenish.
     */
    static <C> void onDiscardedRelease(Pool<C> pool) {
        if (pool.closing.get()) return;
        pool.lock.lock();
        try {
            int idleCount = pool.idleList.size();
            if (idleCount >= pool.config.getMinIdle()) return;
        } finally {
            pool.lock.unlock();
        }
        MinIdleWarmer.replenish(pool);
    }
}
