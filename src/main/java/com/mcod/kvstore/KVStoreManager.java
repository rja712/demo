package com.mcod.kvstore;

import com.mcod.kvstore.storage.DataStore;
import com.mcod.kvstore.worker.ExpiryWorker;

import java.util.Optional;
import java.util.concurrent.locks.Lock;

public class KVStoreManager {

    private static final KVStoreManager INSTANCE = new KVStoreManager();
    private static volatile boolean shutdown;

    private final DataStore dataStore;
    private final ExpiryWorker expiryWorker;


    private KVStoreManager() {
        dataStore = new DataStore();
        expiryWorker = new ExpiryWorker(dataStore);
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown, "kvstore-shutdown-hook"));
    }

    public static KVStoreManager getInstance() {
        return INSTANCE;
    }

    private static void validateRunning() {
        if (shutdown) {
            throw new IllegalStateException("store is shut down");
        }
    }

    public Optional<String> get(String key) {
        validateRunning();
        return dataStore.get(key);
    }

    public void set(String key, String value, Long ttlSeconds) {
        validateRunning();
        dataStore.set(key, value, ttlSeconds);
    }

    public boolean delete(String key) {
        validateRunning();
        return dataStore.delete(key);
    }

    public int size() {
        return dataStore.size();
    }

    public void shutdown() {
        Lock writeLock = dataStore.getLock().writeLock();
        writeLock.lock();
        try {
            shutdown = true;
        } finally {
            writeLock.unlock();
        }
        expiryWorker.stop();
    }
}
