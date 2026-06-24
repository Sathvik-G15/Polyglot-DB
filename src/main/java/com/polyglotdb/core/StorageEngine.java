package com.polyglotdb.core;

public interface StorageEngine {
    
    void put(String key, byte[] value) throws StorageException;
    
    byte[] get(String key) throws StorageException;
    
    void delete(String key) throws StorageException;
    
    void close() throws StorageException;
    
    EngineType getType();
    
    EngineMetrics getMetrics();
    
    boolean isHealthy();
}