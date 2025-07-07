package com.niteshnij.connpool;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Generic, production-grade connection pool.
 *
 * <p>Supports:
 * <ul>
 *   <li>Context-aware acquire with timeout</li>
 *   <li>LIFO idle list for connection warmth</li>
 *   <li>Min/max idle management</li>
 *   <li>Idle timeout + max lifetime eviction (with jitter)</li>
 *   <li>Pluggable health checks</li>
 *   <li>Exponential backoff on factory failures</li>
 *   <li>FIFO wait queue when pool is saturated</li>
 *   <li>Prometheus metrics</li>
 * </ul>
 *
 * @param <C> the connection type
 */
public class Pool<C> {

    private static final Logger log = LoggerFactory.getLogger(Pool.class);

    // --- configuration (immutable after construction) ---
    final PoolConfig<C> config;

    // --- state guarded by lock ---
    final ReentrantLock lock = new ReentrantLock();

    // LIFO idle list — most-recently-returned is at the front (peek/push front)
    final Deque<PooledConn<C>> idleList = new ArrayDeque<>();

    int numOpen  = 0;
    int numInUse = 0;

    // flag set during Close()
    final AtomicBoolean closing = new AtomicBoolean(false);

    // --- statistics counters (thread-safe, updated under lock or atomically) ---
    final AtomicLong totalAcquired       = new AtomicLong(0);
    final AtomicLong totalReleased       = new AtomicLong(0);
    final AtomicLong totalCreated        = new AtomicLong(0);
    final AtomicLong totalClosed         = new AtomicLong(0);
    final AtomicLong closedIdleTimeout   = new AtomicLong(0);
    final AtomicLong closedMaxLifetime   = new AtomicLong(0);
    final AtomicLong factoryErrors       = new AtomicLong(0);
    final AtomicLong healthCheckFailures = new AtomicLong(0);
    final AtomicLong waitCount           = new AtomicLong(0);

    // scheduler refs — set by PoolBuilder, shutdown in close()
    ScheduledExecutorService evictionScheduler;
    ScheduledExecutorService pingScheduler;

    // FIFO wait queue for saturated-pool callers (guarded by lock)
    final WaitQueue<C> waitQueue = new WaitQueue<>();

    // optional metrics — set after construction via Pool.setMetrics()
    volatile PoolMetrics<C> metrics;

    Pool(PoolConfig<C> config) {
        this.config = config;
    }

    /** Attach a metrics collector. Call before first acquire(). */
    public void setMetrics(PoolMetrics<C> m) { this.metrics = m; }

    // --- public API stubs (implemented in subsequent commits) ---

    /**
     * Acquire a connection, blocking up to {@code timeoutMs} milliseconds.
     *
     * @throws AcquireTimeoutException if no connection becomes available within the timeout
     * @throws PoolClosedException     if the pool has been closed
     * @throws PoolException           on factory or other internal error
     */
    public PooledConn<C> acquire(long timeoutMs) {
        if (closing.get()) throw new PoolClosedException();
        long acquireStartNanos = System.nanoTime();

        // fast path: try the idle list first (LIFO, most-recently-returned first)
        int healthAttempts = 0;
        lock.lock();
        try {
            while (!idleList.isEmpty()) {
                PooledConn<C> conn = idleList.pollFirst();
                numInUse++;

                // health check (if configured)
                if (config.getHealthCheck() != null) {
                    lock.unlock();
                    boolean healthy;
                    try {
                        healthy = config.getHealthCheck().test(conn.get());
                    } catch (Exception ex) {
                        healthy = false;
                    } finally {
                        // re-acquire before next iteration
                    }
                    lock.lock();
                    if (!healthy) {
                        healthCheckFailures.incrementAndGet();
                        numInUse--;
                        numOpen--;
                        lock.unlock();
                        closeQuietly(conn.get());
                        lock.lock();
                        if (++healthAttempts >= config.getMaxHealthRetries()) break;
                        continue;
                    }
                }

                totalAcquired.incrementAndGet();
                recordAcquireDuration(acquireStartNanos);
                return conn;
            }
        } finally {
            lock.unlock();
        }

        // no idle connection — slow path and blocked path
        PooledConn<C> conn = acquireSlowPath(timeoutMs);
        recordAcquireDuration(acquireStartNanos);
        return conn;
    }

    PooledConn<C> acquireSlowPath(long timeoutMs) {
        lock.lock();
        boolean canCreate;
        try {
            canCreate = (numOpen < config.getMaxOpen());
            if (canCreate) numOpen++;
        } finally {
            lock.unlock();
        }

        if (canCreate) {
            ExponentialBackoff backoff = new ExponentialBackoff(config);
            long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
            int retries = 0;
            while (true) {
                try {
                    long remaining = Math.max(1, (deadline - System.nanoTime()) / 1_000_000);
                    PooledConn<C> conn = createConn(remaining);
                    lock.lock();
                    try { numInUse++; } finally { lock.unlock(); }
                    totalAcquired.incrementAndGet();
                    return conn;
                } catch (Exception e) {
                    factoryErrors.incrementAndGet();
                    if (++retries > config.getMaxFactoryRetries()
                            || System.nanoTime() >= deadline) {
                        lock.lock();
                        try { numOpen--; } finally { lock.unlock(); }
                        throw new PoolException("Factory failed after " + retries + " retries", e);
                    }
                    Duration delay = backoff.next();
                    try {
                        long sleepMs = Math.min(delay.toMillis(),
                            (deadline - System.nanoTime()) / 1_000_000);
                        if (sleepMs > 0) Thread.sleep(sleepMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        lock.lock();
                        try { numOpen--; } finally { lock.unlock(); }
                        throw new PoolException("Acquire interrupted during backoff", ie);
                    }
                }
            }
        }

        return acquireBlocked(timeoutMs);
    }

    @SuppressWarnings("unchecked")
    PooledConn<C> acquireBlocked(long timeoutMs) {
        WaitQueue.Entry<C> entry;
        long waitStartNanos = System.nanoTime();
        lock.lock();
        try {
            entry = waitQueue.enqueue();
            waitCount.incrementAndGet();
        } finally {
            lock.unlock();
        }

        try {
            Object result = entry.ch().poll(timeoutMs, java.util.concurrent.TimeUnit.MILLISECONDS);
            // record wait duration regardless of outcome
            PoolMetrics<C> m = metrics;
            if (m != null) m.recordWait((System.nanoTime() - waitStartNanos) / 1e9);
            if (result == null) {
                // timed out — remove ourselves from the queue
                lock.lock();
                try { waitQueue.remove(entry); } finally { lock.unlock(); }
                throw new AcquireTimeoutException(timeoutMs);
            }
            if (result == WaitQueue.POOL_CLOSED) {
                throw new PoolClosedException();
            }
            totalAcquired.incrementAndGet();
            return (PooledConn<C>) result;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            lock.lock();
            try { waitQueue.remove(entry); } finally { lock.unlock(); }
            throw new PoolException("Acquire interrupted", ie);
        }
    }

    /**
     * Return a connection to the pool. Called by {@link PooledConn#release()}.
     * Thread-safe. Never throws.
     */
    public void release(PooledConn<C> conn) {
        totalReleased.incrementAndGet();

        // discard if unhealthy or pool is closing
        if (conn.isUnhealthy() || closing.get()) {
            lock.lock();
            try {
                numOpen--;
                numInUse--;
            } finally {
                lock.unlock();
            }
            closeQuietly(conn.get());
            WarmupStrategy.onDiscardedRelease(this);
            return;
        }

        conn.touchReturnTime();

        lock.lock();
        try {
            numInUse--;
            // deliver directly to the oldest waiter if any
            if (!waitQueue.isEmpty()) {
                WaitQueue.Entry<C> head = waitQueue.poll();
                // numOpen stays the same — we're handing off ownership
                try {
                    head.ch().put(conn);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    // waiter was interrupted — just put it back in idle
                    idleList.addFirst(conn);
                }
                return;
            }
            // push to front of idle list (LIFO)
            idleList.addFirst(conn);
            // discard excess if over maxIdle
            while (idleList.size() > config.getMaxIdle()) {
                PooledConn<C> excess = idleList.pollLast();
                numOpen--;
                lock.unlock();
                closeQuietly(excess.get());
                lock.lock();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Drain the pool — close all idle connections and signal all waiting callers.
     * In-use connections are closed when they are returned via release().
     */
    public void close() {
        if (!closing.compareAndSet(false, true)) return; // already closed

        // shut down background threads
        if (evictionScheduler != null) evictionScheduler.shutdownNow();
        if (pingScheduler     != null) pingScheduler.shutdownNow();

        // drain idle list and close all idle connections
        java.util.List<PooledConn<C>> toClose = new java.util.ArrayList<>();
        lock.lock();
        try {
            toClose.addAll(idleList);
            idleList.clear();
            numOpen -= toClose.size();

            // signal all waiting callers with POOL_CLOSED sentinel
            WaitQueue.Entry<C> waiter;
            while ((waiter = waitQueue.poll()) != null) {
                try { waiter.ch().put(WaitQueue.POOL_CLOSED); }
                catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
            }
        } finally {
            lock.unlock();
        }

        for (PooledConn<C> conn : toClose) {
            closeQuietly(conn.get());
        }
    }

    /**
     * Returns an immutable snapshot of pool state. Thread-safe.
     */
    public PoolStats stats() {
        lock.lock();
        try {
            return new PoolStats(
                numOpen, idleList.size(), numInUse,
                waitQueue.size(),
                totalAcquired.get(), totalReleased.get(),
                totalCreated.get(), totalClosed.get(),
                closedIdleTimeout.get(), closedMaxLifetime.get(),
                factoryErrors.get(), healthCheckFailures.get(),
                waitCount.get()
            );
        } finally {
            lock.unlock();
        }
    }

    // --- internal helpers ---

    private void recordAcquireDuration(long startNanos) {
        PoolMetrics<C> m = metrics;
        if (m != null) m.recordAcquire((System.nanoTime() - startNanos) / 1e9);
    }

    /** Create and wrap a raw connection (called outside the lock). */
    PooledConn<C> createConn(long timeoutMs) throws Exception {
        C raw = config.getFactory().create(timeoutMs);
        long now    = System.nanoTime();
        long jitter = config.getMaxLifetimeJitter().isZero() ? 0
                    : (long)(Math.random() * config.getMaxLifetimeJitter().toNanos());
        long deadline = now + config.getMaxLifetime().toNanos() + jitter;
        totalCreated.incrementAndGet();
        return new PooledConn<>(raw, now, deadline, this);
    }

    /** Close raw connection, ignoring exceptions. */
    void closeQuietly(C raw) {
        try {
            config.getCloseFunc().close(raw);
        } catch (Exception e) {
            log.warn("Error closing connection: {}", e.getMessage());
        }
        totalClosed.incrementAndGet();
    }
}
