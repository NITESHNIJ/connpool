package com.niteshnij.connpool;

import java.time.Duration;

/**
 * Stateful exponential-backoff calculator.
 *
 * <p>Usage: create one per acquire attempt; call {@link #next()} to get the
 * sleep duration before the next retry; stop when maxRetries exceeded or
 * the caller's timeout expires.
 *
 * <pre>{@code
 * var backoff = new ExponentialBackoff(config);
 * for (int attempt = 0; attempt < config.getMaxFactoryRetries(); attempt++) {
 *     try { return factory.create(remainingMs); }
 *     catch (Exception e) {
 *         Thread.sleep(backoff.next().toMillis());
 *     }
 * }
 * }</pre>
 */
public final class ExponentialBackoff {

    private final long    baseNanos;
    private final long    maxNanos;
    private final double  multiplier;
    private       int     attempt = 0;

    public ExponentialBackoff(PoolConfig<?> config) {
        this.baseNanos  = config.getBackoffBase().toNanos();
        this.maxNanos   = config.getBackoffMax().toNanos();
        this.multiplier = config.getBackoffMultiplier();
    }

    ExponentialBackoff(Duration base, Duration max, double multiplier) {
        this.baseNanos  = base.toNanos();
        this.maxNanos   = max.toNanos();
        this.multiplier = multiplier;
    }

    /**
     * Returns the next delay duration and advances the attempt counter.
     * Adds random jitter in [0, currentDelay).
     */
    public Duration next() {
        long delay = (long)(baseNanos * Math.pow(multiplier, attempt));
        delay = Math.min(delay, maxNanos);
        // jitter: add random fraction of current delay
        long jitter = (long)(Math.random() * delay);
        delay = Math.min(delay + jitter, maxNanos);
        attempt++;
        return Duration.ofNanos(delay);
    }

    public void reset() { attempt = 0; }

    public int getAttempt() { return attempt; }
}
