package com.mcod.kvstore.storage;

import com.mcod.kvstore.model.ValueEntry;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public class ReadUncommittedTransaction implements Transaction {

    private final DataStore dataStore;
    private final Map<String, Optional<ValueEntry>> originals = new HashMap<>();
    private final Map<String, Optional<ValueEntry>> written = new HashMap<>();
    private boolean finished;

    public ReadUncommittedTransaction(DataStore dataStore) {
        this.dataStore = dataStore;
    }

    @Override
    public void set(String key, String value, Long ttlSeconds) {
        validateActive();

        rememberOriginal(key);
        ValueEntry entry = dataStore.set(key, value, ttlSeconds);
        written.put(key, Optional.of(entry));
    }

    @Override
    public Optional<String> get(String key) {
        validateActive();

        return dataStore.get(key);
    }

    @Override
    public boolean delete(String key) {
        validateActive();

        rememberOriginal(key);
        written.put(key, Optional.empty());
        return dataStore.delete(key);
    }

    @Override
    public void commit() {
        validateActive();
        finished = true;
    }

    @Override
    public void rollback() {
        finished = true;
        originals.forEach(this::undo);
    }

    private void undo(String key, Optional<ValueEntry> original) {
        ConcurrentHashMap<String, ValueEntry> map = dataStore.getMap();
        Optional<ValueEntry> mine = written.get(key);

        if (mine.isEmpty()) {
            original.ifPresent(entry -> map.putIfAbsent(key, entry));
        } else if (original.isPresent()) {
            map.replace(key, mine.get(), original.get());
        } else {
            map.remove(key, mine.get());
        }
    }

    private void rememberOriginal(String key) {
        DataStore.validateKey(key);

        Optional<ValueEntry> original = Optional.ofNullable(dataStore.getMap().get(key));
        originals.putIfAbsent(key, original);
    }

    private void validateActive() {
        if (finished) {
            throw new IllegalStateException("transaction is already finished");
        }
    }
}
