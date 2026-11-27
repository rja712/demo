package com.mcod.kvstore.storage;

import com.mcod.kvstore.model.ValueEntry;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class DataStore {
    private final ConcurrentHashMap<String, ValueEntry> map = new ConcurrentHashMap<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final Lock sharedLock = lock.readLock();
    private final Lock exclusiveLock = lock.writeLock();
    private boolean isShutDown;

    static void validateKey(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (key.isEmpty()) {
            throw new IllegalArgumentException("key must not be empty");
        }
    }

    private void validateRunning() {
        if (isShutDown) {
            throw new IllegalStateException("store is shut down");
        }
    }

    public Optional<String> get(String key) {
        validateKey(key);

        sharedLock.lock();
        try {
            validateRunning();
            ValueEntry entry = map.get(key);
            if (entry == null) {
                System.out.println("GET key=" + key + " result=not found");
                return Optional.empty();
            }
            if (entry.isExpired()) {
                map.remove(key, entry);
                System.out.println("GET key=" + key + " result=expired and removed");
                return Optional.empty();
            }

            System.out.println("GET key=" + key + " result=found");
            return Optional.of(entry.value());
        } finally {
            sharedLock.unlock();
        }
    }

    public ValueEntry set(String key, String value, Long ttlSeconds) {
        validateKey(key);
        ValueEntry entry = ValueEntry.create(value, ttlSeconds);

        sharedLock.lock();
        try {
            validateRunning();
            map.put(key, entry);
            System.out.println("SET key=" + key + " ttlSeconds=" + ttlSeconds);
            return entry;
        } finally {
            sharedLock.unlock();
        }
    }

    public boolean delete(String key) {
        validateKey(key);

        sharedLock.lock();
        try {
            validateRunning();
            ValueEntry entry = map.remove(key);
            if (entry == null) {
                System.out.println("DELETE key=" + key + " result=not found");
                return false;
            }
            if (entry.isExpired()) {
                System.out.println("DELETE key=" + key + " result=already expired");
                return false;
            }

            System.out.println("DELETE key=" + key + " result=deleted");
            return true;
        } finally {
            sharedLock.unlock();
        }
    }

    public int size() {
        return map.size();
    }

    public void shutdown() {
        exclusiveLock.lock();
        try {
            isShutDown = true;
        } finally {
            exclusiveLock.unlock();
        }
    }

    public void evictExpiredEntries() {
        sharedLock.lock();
        try {
            for (Map.Entry<String, ValueEntry> mapEntry : map.entrySet()) {
                String key = mapEntry.getKey();
                ValueEntry entry = mapEntry.getValue();
                if (entry.isExpired()) {
                    boolean removed = map.remove(key, entry);
                    if (removed) {
                        System.out.println("EXPIRY key=" + key + " removed");
                    }
                }
            }
        } finally {
            sharedLock.unlock();
        }
    }

    ValueEntry getEntry(String key) {
        validateKey(key);

        sharedLock.lock();
        try {
            validateRunning();
            return map.get(key);
        } finally {
            sharedLock.unlock();
        }
    }

    void commitTransaction(Map<String, ValueEntry> changes) {
        exclusiveLock.lock();
        try {
            validateRunning();
            applyChanges(changes);
        } finally {
            exclusiveLock.unlock();
        }
    }

    void commitIfUnchanged(Map<String, ValueEntry> rememberedReads, Map<String, ValueEntry> changes) {
        exclusiveLock.lock();
        try {
            validateRunning();
            for (String key : rememberedReads.keySet()) {
                ValueEntry seenEntry = rememberedReads.get(key);
                ValueEntry currentEntry = map.get(key);
                if (currentEntry != seenEntry) {
                    throw new TransactionConflictException("key changed during transaction: " + key);
                }
            }
            applyChanges(changes);
        } finally {
            exclusiveLock.unlock();
        }
    }

    void undo(String key, ValueEntry oldEntry, ValueEntry newEntry) {
        exclusiveLock.lock();
        try {
            ValueEntry currentEntry = map.get(key);
            if (currentEntry != newEntry) {
                System.out.println("UNDO key=" + key + " result=skipped, someone changed it after us");
                return;
            }

            if (oldEntry == null) {
                map.remove(key);
            } else {
                map.put(key, oldEntry);
            }
            System.out.println("UNDO key=" + key + " result=restored");
        } finally {
            exclusiveLock.unlock();
        }
    }

    private void applyChanges(Map<String, ValueEntry> changes) {
        for (String key : changes.keySet()) {
            ValueEntry change = changes.get(key);
            if (change == Transaction.DELETE_MARKER) {
                map.remove(key);
            } else {
                map.put(key, change);
            }
        }
        System.out.println("COMMIT changes=" + changes.size());
    }
}
