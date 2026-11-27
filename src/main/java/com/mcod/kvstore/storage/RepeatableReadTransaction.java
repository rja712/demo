package com.mcod.kvstore.storage;

import com.mcod.kvstore.model.ValueEntry;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

public class RepeatableReadTransaction implements Transaction {

    private final DataStore dataStore;
    private final LinkedHashMap<String, ValueEntry> changes = new LinkedHashMap<>();
    private final Map<String, Optional<String>> touched = new HashMap<>();
    private boolean finished;

    public RepeatableReadTransaction(DataStore dataStore) {
        this.dataStore = dataStore;
    }

    @Override
    public void set(String key, String value, Long ttlSeconds) {
        validateActive();

        DataStore.validateKey(key);

        changes.put(key, new ValueEntry(value, ttlSeconds));
    }

    @Override
    public Optional<String> get(String key) {
        validateActive();

        ValueEntry change = changes.get(key);
        if (change == null) {
            return readOnce(key);
        }
        if (change == DELETE_MARKER) {
            return Optional.empty();
        }

        long now = System.currentTimeMillis();
        if (change.isExpired(now)) {
            return Optional.empty();
        }

        return Optional.of(change.value());
    }

    private Optional<String> readOnce(String key) {
        if (touched.containsKey(key)) {
            return touched.get(key);
        }

        Optional<String> value = dataStore.get(key);
        touched.put(key, value);
        return value;
    }

    @Override
    public boolean delete(String key) {
        validateActive();

        boolean existed = get(key).isPresent();
        changes.put(key, DELETE_MARKER);
        return existed;
    }

    @Override
    public void commit() {
        validateActive();
        finished = true;
        dataStore.commitTransaction(changes);
    }

    @Override
    public void rollback() {
        finished = true;
        changes.clear();
        touched.clear();
    }

    private void validateActive() {
        if (finished) {
            throw new IllegalStateException("transaction is already finished");
        }
    }
}
