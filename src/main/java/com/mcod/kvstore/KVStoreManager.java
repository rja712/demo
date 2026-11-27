package com.mcod.kvstore;

import com.mcod.kvstore.storage.DataStore;
import com.mcod.kvstore.storage.IsolationLevel;
import com.mcod.kvstore.storage.Transaction;
import com.mcod.kvstore.storage.TransactionManager;
import com.mcod.kvstore.worker.ExpiryWorker;

import java.util.Optional;
import java.util.function.Function;

public class KVStoreManager {

    private static final KVStoreManager INSTANCE = new KVStoreManager(IsolationLevel.READ_COMMITTED);

    private final DataStore dataStore;
    private final TransactionManager transactionManager;
    private final ExpiryWorker expiryWorker;

    private KVStoreManager(IsolationLevel isolationLevel) {
        dataStore = new DataStore();
        transactionManager = new TransactionManager(dataStore, isolationLevel);
        expiryWorker = new ExpiryWorker(dataStore);
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown, "kvstore-shutdown-hook"));
    }

    public static KVStoreManager getInstance() {
        return INSTANCE;
    }

    public Optional<String> get(String key) {
        return dataStore.get(key);
    }

    public void set(String key, String value, Long ttlSeconds) {
        dataStore.set(key, value, ttlSeconds);
    }

    public boolean delete(String key) {
        return dataStore.delete(key);
    }

    public int size() {
        return dataStore.size();
    }

    public <R> R initiateTransaction(Function<Transaction, R> work) {
        return transactionManager.run(work);
    }

    public void shutdown() {
        dataStore.shutdown();
        expiryWorker.stop();
    }
}
