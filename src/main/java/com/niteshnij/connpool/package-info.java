/**
 * connpool — A generic, production-grade connection pool for Java 17+.
 *
 * <h2>Core Types</h2>
 * <ul>
 *   <li>{@link com.niteshnij.connpool.Pool} — the pool itself; acquire/release/close/stats</li>
 *   <li>{@link com.niteshnij.connpool.PoolBuilder} — constructs and initialises a Pool</li>
 *   <li>{@link com.niteshnij.connpool.PoolConfig} — immutable configuration (built via Builder)</li>
 *   <li>{@link com.niteshnij.connpool.PooledConn} — wraps a borrowed connection; call release() when done</li>
 *   <li>{@link com.niteshnij.connpool.PoolStats} — immutable stat snapshot from pool.stats()</li>
 * </ul>
 *
 * <h2>Interfaces</h2>
 * <ul>
 *   <li>{@link com.niteshnij.connpool.ConnectionFactory} — creates a new connection</li>
 *   <li>{@link com.niteshnij.connpool.ConnectionClose} — closes a connection</li>
 * </ul>
 *
 * <h2>Observability</h2>
 * <ul>
 *   <li>{@link com.niteshnij.connpool.PoolMetrics} — Prometheus metrics (10 signals)</li>
 *   <li>{@link com.niteshnij.connpool.PoolAdminHandler} — HTTP admin: /pool/stats + /metrics</li>
 * </ul>
 *
 * <h2>Exceptions</h2>
 * <ul>
 *   <li>{@link com.niteshnij.connpool.AcquireTimeoutException} — no conn available within timeout</li>
 *   <li>{@link com.niteshnij.connpool.PoolClosedException} — pool has been closed</li>
 *   <li>{@link com.niteshnij.connpool.PoolException} — base exception for pool errors</li>
 * </ul>
 */
package com.niteshnij.connpool;
