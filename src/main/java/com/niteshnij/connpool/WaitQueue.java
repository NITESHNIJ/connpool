package com.niteshnij.connpool;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.SynchronousQueue;

/**
 * FIFO wait queue for callers blocked in {@link Pool#acquire} when the pool is saturated.
 * Each entry is a {@link SynchronousQueue} on which the waiter blocks.
 * The releasing thread delivers the connection directly on the head entry's channel.
 */
public final class WaitQueue<C> {

    record Entry<C>(SynchronousQueue<Object> ch) {}

    // sentinel used by release/close to signal the waiter
    static final Object POOL_CLOSED = new Object();

    private final Deque<Entry<C>> queue = new ArrayDeque<>();

    /** Enqueue a waiter and return its entry (caller will block on entry.ch()). */
    Entry<C> enqueue() {
        Entry<C> e = new Entry<>(new SynchronousQueue<>());
        queue.addLast(e);
        return e;
    }

    /** Remove a specific entry (used on timeout/interrupt). Returns true if it was present. */
    boolean remove(Entry<C> e) {
        return queue.remove(e);
    }

    /** Peek at the head without removing. */
    Entry<C> peek() { return queue.peekFirst(); }

    /** Remove and return the head entry. */
    Entry<C> poll() { return queue.pollFirst(); }

    boolean isEmpty() { return queue.isEmpty(); }

    int size() { return queue.size(); }
}
