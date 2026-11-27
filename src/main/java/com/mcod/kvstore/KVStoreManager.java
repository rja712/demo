package com.mcod.kvstore;

import com.mcod.kvstore.storage.DataStore;
import com.mcod.kvstore.storage.IsolationLevel;
import com.mcod.kvstore.storage.ReadCommittedTransaction;
import com.mcod.kvstore.storage.ReadUncommittedTransaction;
import com.mcod.kvstore.storage.RepeatableReadTransaction;
import com.mcod.kvstore.storage.SerializableTransaction;
import com.mcod.kvstore.storage.Transaction;
import com.mcod.kvstore.worker.ExpiryWorker;

import java.util.Optional;
import java.util.function.Function;
import java.util.concurrent.locks.Lock;

public class KVStoreManager {

    private static final KVStoreManager INSTANCE = new KVStoreManager(IsolationLevel.READ_COMMITTED);
    private static volatile boolean shutdown;

    private final DataStore dataStore;
    private final ExpiryWorker expiryWorker;
    private final IsolationLevel isolationLevel;


    private KVStoreManager(IsolationLevel isolationLevel) {
        this.isolationLevel = isolationLevel;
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

    public <R> R initiateTransaction(Function<Transaction, R> work) {
        validateRunning();

        Transaction transaction = createTransaction();
        try {
            R result = work.apply(transaction);
            validateRunning();
            transaction.commit();
            return result;
        } catch (RuntimeException error) {
            transaction.rollback();
            throw error;
        }
    }

    private Transaction createTransaction() {
        return switch (isolationLevel) {
            case READ_UNCOMMITTED -> new ReadUncommittedTransaction(dataStore);
            case READ_COMMITTED -> new ReadCommittedTransaction(dataStore);
            case REPEATABLE_READ -> new RepeatableReadTransaction(dataStore);
            case SERIALIZABLE -> new SerializableTransaction(dataStore);
        };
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
