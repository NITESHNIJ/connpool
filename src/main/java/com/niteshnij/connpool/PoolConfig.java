package com.niteshnij.connpool;

import java.time.Duration;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Immutable configuration for a {@link Pool}. Construct via {@link Builder}.
 *
 * @param <C> the connection type
 */
public final class PoolConfig<C> {

    // --- sizing ---
    private final int minIdle;
    private final int maxIdle;
    private final int maxOpen;

    // --- timeouts ---
    private final Duration acquireTimeout;
    private final Duration idleTimeout;
    private final Duration maxLifetime;
    private final Duration maxLifetimeJitter;
    private final Duration sweepInterval;

    // --- backoff ---
    private final Duration backoffBase;
    private final Duration backoffMax;
    private final double  backoffMultiplier;
    private final int     maxFactoryRetries;

    // --- health ---
    private final Predicate<C> healthCheck;  // null = no check
    private final int          maxHealthRetries;
    private final Duration     pingInterval; // null = no background ping

    // --- factory / close ---
    private final ConnectionFactory<C> factory;
    private final ConnectionClose<C>   closeFunc;

    private PoolConfig(Builder<C> b) {
        this.minIdle            = b.minIdle;
        this.maxIdle            = b.maxIdle;
        this.maxOpen            = b.maxOpen;
        this.acquireTimeout     = b.acquireTimeout;
        this.idleTimeout        = b.idleTimeout;
        this.maxLifetime        = b.maxLifetime;
        this.maxLifetimeJitter  = b.maxLifetimeJitter;
        this.sweepInterval      = b.sweepInterval;
        this.backoffBase        = b.backoffBase;
        this.backoffMax         = b.backoffMax;
        this.backoffMultiplier  = b.backoffMultiplier;
        this.maxFactoryRetries  = b.maxFactoryRetries;
        this.healthCheck        = b.healthCheck;
        this.maxHealthRetries   = b.maxHealthRetries;
        this.pingInterval       = b.pingInterval;
        this.factory            = b.factory;
        this.closeFunc          = b.closeFunc;
    }

    // --- getters ---
    public int             getMinIdle()           { return minIdle; }
    public int             getMaxIdle()           { return maxIdle; }
    public int             getMaxOpen()           { return maxOpen; }
    public Duration        getAcquireTimeout()    { return acquireTimeout; }
    public Duration        getIdleTimeout()       { return idleTimeout; }
    public Duration        getMaxLifetime()       { return maxLifetime; }
    public Duration        getMaxLifetimeJitter() { return maxLifetimeJitter; }
    public Duration        getSweepInterval()     { return sweepInterval; }
    public Duration        getBackoffBase()       { return backoffBase; }
    public Duration        getBackoffMax()        { return backoffMax; }
    public double          getBackoffMultiplier() { return backoffMultiplier; }
    public int             getMaxFactoryRetries() { return maxFactoryRetries; }
    public Predicate<C>    getHealthCheck()       { return healthCheck; }
    public int             getMaxHealthRetries()  { return maxHealthRetries; }
    public Duration        getPingInterval()      { return pingInterval; }
    public ConnectionFactory<C> getFactory()      { return factory; }
    public ConnectionClose<C>   getCloseFunc()    { return closeFunc; }

    // -------------------------------------------------------------------------

    public static <C> Builder<C> builder(ConnectionFactory<C> factory,
                                         ConnectionClose<C>   closeFunc) {
        return new Builder<>(factory, closeFunc);
    }

    public static final class Builder<C> {

        // required
        private final ConnectionFactory<C> factory;
        private final ConnectionClose<C>   closeFunc;

        // sizing — defaults
        private int      minIdle   = 2;
        private int      maxIdle   = 10;
        private int      maxOpen   = 20;

        // timeouts — defaults
        private Duration acquireTimeout    = Duration.ofSeconds(30);
        private Duration idleTimeout       = Duration.ofMinutes(10);
        private Duration maxLifetime       = Duration.ofMinutes(30);
        private Duration maxLifetimeJitter = Duration.ofSeconds(60);
        private Duration sweepInterval     = Duration.ofSeconds(30);

        // backoff — defaults
        private Duration backoffBase       = Duration.ofMillis(50);
        private Duration backoffMax        = Duration.ofSeconds(30);
        private double   backoffMultiplier = 2.0;
        private int      maxFactoryRetries = 10;

        // health — defaults (no check)
        private Predicate<C> healthCheck      = null;
        private int          maxHealthRetries = 3;
        private Duration     pingInterval     = null;

        private Builder(ConnectionFactory<C> factory, ConnectionClose<C> closeFunc) {
            if (factory == null)   throw new IllegalArgumentException("factory must not be null");
            if (closeFunc == null) throw new IllegalArgumentException("closeFunc must not be null");
            this.factory   = factory;
            this.closeFunc = closeFunc;
        }

        public Builder<C> minIdle(int v)                  { this.minIdle = v;            return this; }
        public Builder<C> maxIdle(int v)                  { this.maxIdle = v;            return this; }
        public Builder<C> maxOpen(int v)                  { this.maxOpen = v;            return this; }
        public Builder<C> acquireTimeout(Duration v)      { this.acquireTimeout = v;     return this; }
        public Builder<C> idleTimeout(Duration v)         { this.idleTimeout = v;        return this; }
        public Builder<C> maxLifetime(Duration v)         { this.maxLifetime = v;        return this; }
        public Builder<C> maxLifetimeJitter(Duration v)   { this.maxLifetimeJitter = v;  return this; }
        public Builder<C> sweepInterval(Duration v)       { this.sweepInterval = v;      return this; }
        public Builder<C> backoffBase(Duration v)         { this.backoffBase = v;        return this; }
        public Builder<C> backoffMax(Duration v)          { this.backoffMax = v;         return this; }
        public Builder<C> backoffMultiplier(double v)     { this.backoffMultiplier = v;  return this; }
        public Builder<C> maxFactoryRetries(int v)        { this.maxFactoryRetries = v;  return this; }
        public Builder<C> healthCheck(Predicate<C> fn)    { this.healthCheck = fn;       return this; }
        public Builder<C> maxHealthRetries(int v)         { this.maxHealthRetries = v;   return this; }
        public Builder<C> pingInterval(Duration v)        { this.pingInterval = v;       return this; }

        public PoolConfig<C> build() {
            if (minIdle < 0)        throw new IllegalArgumentException("minIdle must be >= 0");
            if (maxIdle < minIdle)  throw new IllegalArgumentException("maxIdle must be >= minIdle");
            if (maxOpen < maxIdle)  throw new IllegalArgumentException("maxOpen must be >= maxIdle");
            return new PoolConfig<>(this);
        }
    }
}
