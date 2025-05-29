package com.niteshnij.connpool;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Wraps a raw connection with pool lifecycle metadata.
 * Callers never instantiate this directly — they receive it from {@link Pool#acquire}.
 *
 * @param <C> the connection type
 */
public final class PooledConn<C> {

    private final C value;
    private final long createdAtNanos;
    // random jitter added to maxLifetime, drawn at creation time
    private final long lifetimeDeadlineNanos;
    private volatile long lastReturnedAtNanos;

    private final AtomicBoolean unhealthy = new AtomicBoolean(false);

    // back-reference so callers can use conn.release() instead of pool.release(conn)
    private final Pool<C> pool;

    PooledConn(C value, long createdAtNanos, long lifetimeDeadlineNanos, Pool<C> pool) {
        this.value                 = value;
        this.createdAtNanos        = createdAtNanos;
        this.lifetimeDeadlineNanos = lifetimeDeadlineNanos;
        this.lastReturnedAtNanos   = createdAtNanos;
        this.pool                  = pool;
    }

    /** The raw connection value. */
    public C get() { return value; }

    /** Mark this connection as unhealthy; {@link #release()} will discard it. */
    public void markUnhealthy() { unhealthy.set(true); }

    public boolean isUnhealthy() { return unhealthy.get(); }

    /** Return this connection to the pool (or close it if unhealthy). */
    public void release() { pool.release(this); }

    // --- internal accessors used by pool internals ---

    long getCreatedAtNanos()        { return createdAtNanos; }
    long getLifetimeDeadlineNanos() { return lifetimeDeadlineNanos; }
    long getLastReturnedAtNanos()   { return lastReturnedAtNanos; }

    void touchReturnTime() { this.lastReturnedAtNanos = System.nanoTime(); }
}
