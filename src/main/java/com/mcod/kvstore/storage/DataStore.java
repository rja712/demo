package com.mcod.kvstore.storage;

import com.mcod.kvstore.model.ValueEntry;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class DataStore {
    private static final long MAX_TTL_SECONDS = 315_360_000L;
    private static final long MILLIS_PER_SECOND = 1000L;

    private final ConcurrentHashMap<String, ValueEntry> map = new ConcurrentHashMap<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    private static void validateKey(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (key.isEmpty()) {
            throw new IllegalArgumentException("key must not be empty");
        }
    }

    private static void validateValue(String value) {
        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }
    }

    private static void validateTtl(Long ttlSeconds) {
        if (ttlSeconds == null) {
            return;
        }

        boolean isTooSmall = ttlSeconds <= 0;
        boolean isTooBig = ttlSeconds > MAX_TTL_SECONDS;
        if (isTooSmall || isTooBig) {
            throw new IllegalArgumentException("ttlSeconds must be between 1 and " + MAX_TTL_SECONDS);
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

    public void set(String key, String value, Long ttlSeconds) {

        validateKey(key);
        validateValue(value);
        validateTtl(ttlSeconds);

        long expiresAtMillis = ValueEntry.NO_EXPIRY;
        if (ttlSeconds != null) {
            long ttlMillis = ttlSeconds * MILLIS_PER_SECOND;
            expiresAtMillis = System.currentTimeMillis() + ttlMillis;
        }

        Lock readLock = lock.readLock();
        readLock.lock();
        try {
            map.put(key, new ValueEntry(value, expiresAtMillis));
            System.out.println("SET key=" + key + " ttlSeconds=" + ttlSeconds);
        } finally {
            readLock.unlock();
        }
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

    public int size() {
        return map.size();
    }
}
