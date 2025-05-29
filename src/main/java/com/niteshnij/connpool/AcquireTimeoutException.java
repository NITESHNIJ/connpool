package com.niteshnij.connpool;

public class AcquireTimeoutException extends PoolException {
    public AcquireTimeoutException(long timeoutMs) {
        super("Acquire timed out after " + timeoutMs + " ms");
    }
}
