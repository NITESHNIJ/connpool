package com.niteshnij.connpool;

/**
 * Closes a connection. Called when the pool discards a connection.
 *
 * @param <C> the connection type
 */
@FunctionalInterface
public interface ConnectionClose<C> {
    void close(C conn) throws Exception;
}
