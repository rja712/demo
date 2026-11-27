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

    static void validateKey(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (key.isEmpty()) {
            throw new IllegalArgumentException("key must not be empty");
        }
    }

    public ConcurrentHashMap<String, ValueEntry> getMap() {
        return map;
    }

    public ReentrantReadWriteLock getLock() {
        return lock;
    }

    public Optional<String> get(String key) {

        validateKey(key);

        Lock readLock = lock.readLock();
        readLock.lock();
        try {
            ValueEntry entry = map.get(key);
            if (entry == null) {
                System.out.println("GET key=" + key + " result=not found");
                return Optional.empty();
            }

            long now = System.currentTimeMillis();
            if (entry.isExpired(now)) {
                map.remove(key, entry);
                System.out.println("GET key=" + key + " result=expired and removed");
                return Optional.empty();
            }

            System.out.println("GET key=" + key + " result=found");
            return Optional.of(entry.value());
        } finally {
            readLock.unlock();
        }
    }

    public ValueEntry set(String key, String value, Long ttlSeconds) {
        validateKey(key);

        ValueEntry entry = new ValueEntry(value, ttlSeconds);

        Lock readLock = lock.readLock();
        readLock.lock();
        try {
            map.put(key, entry);
            System.out.println("SET key=" + key + " ttlSeconds=" + ttlSeconds);
        } finally {
            readLock.unlock();
        }
        return entry;
    }

    public boolean delete(String key) {
        validateKey(key);

        Lock readLock = lock.readLock();
        readLock.lock();
        try {
            ValueEntry entry = map.remove(key);
            if (entry == null) {
                System.out.println("DELETE key=" + key + " result=not found");
                return false;
            }

            long now = System.currentTimeMillis();
            if (entry.isExpired(now)) {
                System.out.println("DELETE key=" + key + " result=already expired");
                return false;
            }

            System.out.println("DELETE key=" + key + " result=deleted");
            return true;
        } finally {
            readLock.unlock();
        }
    }

    public void evictExpiredEntries() {
        if (map.isEmpty()) {
            return;
        }

        Lock readLock = lock.readLock();
        readLock.lock();
        try {
            long now = System.currentTimeMillis();
            map.entrySet().stream()
                    .filter(mapEntry -> mapEntry.getValue().isExpired(now))
                    .forEach(mapEntry -> {
                        if (map.remove(mapEntry.getKey(), mapEntry.getValue())) {
                            System.out.println("EXPIRY key=" + mapEntry.getKey() + " removed");
                        }
                    });
        } finally {
            readLock.unlock();
        }
    }


    void commitTransaction(Map<String, ValueEntry> changes) {
        Lock writeLock = lock.writeLock();
        writeLock.lock();
        try {
            changes.forEach((key, entry) -> {
                if (entry == Transaction.DELETE_MARKER) {
                    map.remove(key);
                } else {
                    map.put(key, entry);
                }
            });
            System.out.println("COMMIT changes=" + changes.size());
        } finally {
            writeLock.unlock();
        }
    }

    void commitIfUnchanged(Map<String, Optional<ValueEntry>> reads, Map<String, ValueEntry> changes) {
        Lock writeLock = lock.writeLock();
        writeLock.lock();
        try {
            reads.forEach((key, seen) -> {
                ValueEntry current = map.get(key);
                if (current != seen.orElse(null)) {
                    throw new TransactionConflictException("key changed during transaction: " + key);
                }
            });
            commitTransaction(changes);
        } finally {
            writeLock.unlock();
        }
    }

    public int size() {
        return map.size();
    }
}
