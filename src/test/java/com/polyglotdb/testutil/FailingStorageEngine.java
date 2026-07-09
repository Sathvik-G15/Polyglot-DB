package com.polyglotdb.testutil;

import com.polyglotdb.core.EngineMetrics;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test double that fails for a configurable number of calls, then delegates to a real StorageEngine.
 * Used to test retry and at-least-once delivery semantics.
 *
 * <p>After the configured number of failures, all operations are delegated to the wrapped engine.
 *
 * <p>Thread-safe for concurrent access from multiple threads.
 */
public class FailingStorageEngine implements StorageEngine {

    private final StorageEngine delegate;
    private final int failForCalls;
    private final AtomicInteger callCount = new AtomicInteger(0);
    private volatile boolean closed = false;

    /**
     * Creates a failing storage engine.
     *
     * @param delegate       the real engine to delegate to after failures exhausted
     * @param failForCalls   number of calls that will throw before succeeding
     * @throws IllegalArgumentException if delegate is null or failForCalls is negative
     */
    public FailingStorageEngine(StorageEngine delegate, int failForCalls) {
        if (delegate == null) {
            throw new IllegalArgumentException("delegate must not be null");
        }
        if (failForCalls < 0) {
            throw new IllegalArgumentException("failForCalls must not be negative");
        }
        this.delegate = delegate;
        this.failForCalls = failForCalls;
    }

    /**
     * Returns the total number of calls made to this engine.
     *
     * @return call count
     */
    public int getCallCount() {
        return callCount.get();
    }

    private void throwIfShouldFail() throws StorageException {
        if (closed) {
            throw new StorageException("engine is closed");
        }
        if (callCount.incrementAndGet() <= failForCalls) {
            throw new StorageException("simulated transient failure");
        }
    }

    @Override
    public void put(String key, byte[] value) throws StorageException {
        throwIfShouldFail();
        delegate.put(key, value);
    }

    @Override
    public byte[] get(String key) throws StorageException {
        if (closed) {
            throw new StorageException("engine is closed");
        }
        callCount.incrementAndGet();
        return delegate.get(key);
    }

    @Override
    public void delete(String key) throws StorageException {
        throwIfShouldFail();
        delegate.delete(key);
    }

    @Override
    public void close() throws StorageException {
        closed = true;
        delegate.close();
    }

    @Override
    public EngineType getType() {
        return delegate.getType();
    }

    @Override
    public EngineMetrics getMetrics() {
        return delegate.getMetrics();
    }

    @Override
    public boolean isHealthy() {
        return !closed && delegate.isHealthy();
    }

    @Override
    public void flush() throws StorageException {
        if (closed) {
            throw new StorageException("engine is closed");
        }
        delegate.flush();
    }
}