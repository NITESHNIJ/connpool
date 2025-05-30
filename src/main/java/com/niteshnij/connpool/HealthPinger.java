package com.niteshnij.connpool;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

/**
 * Optional background goroutine that pings idle connections on a schedule.
 * Removes dead connections before they are ever returned to a caller.
 */
public final class HealthPinger {

    private static final Logger log = LoggerFactory.getLogger(HealthPinger.class);

    private HealthPinger() {}

    public static <C> void start(Pool<C> pool) {
        if (pool.config.getHealthCheck() == null) return;
        long intervalMs = pool.config.getPingInterval().toMillis();

        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "connpool-pinger");
            t.setDaemon(true);
            return t;
        });
        sched.scheduleAtFixedRate(() -> ping(pool), intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        pool.pingScheduler = sched;
    }

    private static <C> void ping(Pool<C> pool) {
        if (pool.closing.get()) return;

        List<PooledConn<C>> snapshot = new ArrayList<>();
        pool.lock.lock();
        try {
            snapshot.addAll(pool.idleList);
        } finally {
            pool.lock.unlock();
        }

        for (PooledConn<C> conn : snapshot) {
            try {
                boolean ok = pool.config.getHealthCheck().test(conn.get());
                if (!ok) {
                    pool.healthCheckFailures.incrementAndGet();
                    removeAndClose(pool, conn);
                }
            } catch (Exception e) {
                pool.healthCheckFailures.incrementAndGet();
                removeAndClose(pool, conn);
            }
        }
    }

    private static <C> void removeAndClose(Pool<C> pool, PooledConn<C> conn) {
        pool.lock.lock();
        boolean removed;
        try {
            removed = pool.idleList.remove(conn);
            if (removed) pool.numOpen--;
        } finally {
            pool.lock.unlock();
        }
        if (removed) {
            pool.closeQuietly(conn.get());
            MinIdleWarmer.replenish(pool);
        }
    }
}
