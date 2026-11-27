package com.mcod.kvstore.storage;

import com.mcod.kvstore.model.ValueEntry;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

public class SerializableTransaction implements Transaction {

    private final DataStore dataStore;
    private final LinkedHashMap<String, ValueEntry> changes = new LinkedHashMap<>();
    private final Map<String, ValueEntry> rememberedReads = new HashMap<>();
    private boolean finished;

    public SerializableTransaction(DataStore dataStore) {
        this.dataStore = dataStore;
    }

    @Override
    public void set(String key, String value, Long ttlSeconds) {
        validateActive();
        DataStore.validateKey(key);

        changes.put(key, ValueEntry.create(value, ttlSeconds));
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
        if (change.isExpired()) {
            return Optional.empty();
        }
        return Optional.of(change.value());
    }

    private Optional<String> readOnce(String key) {
        if (!rememberedReads.containsKey(key)) {
            rememberedReads.put(key, dataStore.getEntry(key));
        }

        ValueEntry entry = rememberedReads.get(key);
        if (entry == null) {
            return Optional.empty();
        }
        if (entry.isExpired()) {
            return Optional.empty();
        }
        return Optional.of(entry.value());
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
        dataStore.commitIfUnchanged(rememberedReads, changes);
    }

    @Override
    public void rollback() {
        finished = true;
        changes.clear();
        rememberedReads.clear();
    }

    private void validateActive() {
        if (finished) {
            throw new IllegalStateException("transaction is already finished");
        }
    }
}
