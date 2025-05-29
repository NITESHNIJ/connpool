package com.niteshnij.connpool;

public class PoolClosedException extends PoolException {
    public PoolClosedException() { super("Pool is closed"); }
}
