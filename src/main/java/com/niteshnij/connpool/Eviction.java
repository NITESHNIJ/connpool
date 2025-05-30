package com.niteshnij.connpool;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;

/**
 * Background eviction sweeper. Walks the idle list and closes connections that have exceeded
 * their idle timeout or max lifetime. After eviction, signals the min-idle warmer.
 */
public final class Eviction {

    private static final Logger log = LoggerFactory.getLogger(Eviction.class);

    private Eviction() {}

    public static <C> void start(Pool<C> pool) {
        long intervalMs = pool.config.getSweepInterval().toMillis();
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "connpool-evict");
            t.setDaemon(true);
            return t;
        });
        sched.scheduleAtFixedRate(() -> sweep(pool), intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        pool.evictionScheduler = sched;
    }

    static <C> void sweep(Pool<C> pool) {
        if (pool.closing.get()) return;

        long now               = System.nanoTime();
        long idleTimeoutNanos  = pool.config.getIdleTimeout().toNanos();

        List<PooledConn<C>> toClose = new ArrayList<>();

        pool.lock.lock();
        try {
            // walk from tail (LRU — least recently used) toward head
            Iterator<PooledConn<C>> it = ((ArrayDeque<PooledConn<C>>) pool.idleList).descendingIterator();
            while (it.hasNext()) {
                PooledConn<C> conn = it.next();
                boolean idleExpired    = (now - conn.getLastReturnedAtNanos()) > idleTimeoutNanos;
                boolean lifetimeExpired = now > conn.getLifetimeDeadlineNanos();
                if (idleExpired || lifetimeExpired) {
                    it.remove();
                    pool.numOpen--;
                    toClose.add(conn);
                    if (idleExpired)    pool.closedIdleTimeout.incrementAndGet();
                    if (lifetimeExpired) pool.closedMaxLifetime.incrementAndGet();
                }
            }
        } finally {
            pool.lock.unlock();
        }

        for (PooledConn<C> conn : toClose) {
            pool.closeQuietly(conn.get());
            log.debug("Evicted connection (age={}ms)", (now - conn.getCreatedAtNanos()) / 1_000_000);
        }

        // signal warmer to top up minIdle
        if (!toClose.isEmpty()) {
            MinIdleWarmer.replenish(pool);
        }
    }
}
