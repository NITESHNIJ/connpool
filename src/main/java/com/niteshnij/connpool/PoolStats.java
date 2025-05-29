package com.niteshnij.connpool;

/**
 * Immutable snapshot of pool state, returned by {@link Pool#stats()}.
 */
public final class PoolStats {
    private final int  numOpen;
    private final int  numIdle;
    private final int  numInUse;
    private final int  waitQueueDepth;
    private final long totalAcquired;
    private final long totalReleased;
    private final long totalCreated;
    private final long totalClosed;
    private final long closedIdleTimeout;
    private final long closedMaxLifetime;
    private final long factoryErrors;
    private final long healthCheckFailures;
    private final long waitCount;

    public PoolStats(int numOpen, int numIdle, int numInUse, int waitQueueDepth,
                     long totalAcquired, long totalReleased, long totalCreated,
                     long totalClosed, long closedIdleTimeout, long closedMaxLifetime,
                     long factoryErrors, long healthCheckFailures, long waitCount) {
        this.numOpen             = numOpen;
        this.numIdle             = numIdle;
        this.numInUse            = numInUse;
        this.waitQueueDepth      = waitQueueDepth;
        this.totalAcquired       = totalAcquired;
        this.totalReleased       = totalReleased;
        this.totalCreated        = totalCreated;
        this.totalClosed         = totalClosed;
        this.closedIdleTimeout   = closedIdleTimeout;
        this.closedMaxLifetime   = closedMaxLifetime;
        this.factoryErrors       = factoryErrors;
        this.healthCheckFailures = healthCheckFailures;
        this.waitCount           = waitCount;
    }

    public int  getNumOpen()             { return numOpen; }
    public int  getNumIdle()             { return numIdle; }
    public int  getNumInUse()            { return numInUse; }
    public int  getWaitQueueDepth()      { return waitQueueDepth; }
    public long getTotalAcquired()       { return totalAcquired; }
    public long getTotalReleased()       { return totalReleased; }
    public long getTotalCreated()        { return totalCreated; }
    public long getTotalClosed()         { return totalClosed; }
    public long getClosedIdleTimeout()   { return closedIdleTimeout; }
    public long getClosedMaxLifetime()   { return closedMaxLifetime; }
    public long getFactoryErrors()       { return factoryErrors; }
    public long getHealthCheckFailures() { return healthCheckFailures; }
    public long getWaitCount()           { return waitCount; }

    @Override
    public String toString() {
        return "PoolStats{open=" + numOpen + ", idle=" + numIdle +
               ", inUse=" + numInUse + ", waiting=" + waitQueueDepth + "}";
    }
}
