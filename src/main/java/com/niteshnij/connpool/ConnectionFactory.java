package com.niteshnij.connpool;

/**
 * Creates a new connection. Called by the pool when a new connection is needed.
 *
 * @param <C> the connection type
 */
@FunctionalInterface
public interface ConnectionFactory<C> {
    /**
     * @param timeoutMs how long the factory may block, in milliseconds
     * @return a new, ready-to-use connection
     * @throws Exception if the connection cannot be created
     */
    C create(long timeoutMs) throws Exception;
}
