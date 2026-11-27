package com.mcod.kvstore.storage;

import com.mcod.kvstore.model.ValueEntry;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class ReadUncommittedTransaction implements Transaction {

    private final DataStore dataStore;
    private final List<UndoRecord> undoLog = new ArrayList<>();
    private boolean finished;

    public ReadUncommittedTransaction(DataStore dataStore) {
        this.dataStore = dataStore;
    }

    @Override
    public void set(String key, String value, Long ttlSeconds) {
        validateActive();

        ValueEntry oldEntry = dataStore.getEntry(key);
        ValueEntry newEntry = dataStore.set(key, value, ttlSeconds);
        undoLog.add(new UndoRecord(key, oldEntry, newEntry));
    }

    @Override
    public Optional<String> get(String key) {
        validateActive();

        return dataStore.get(key);
    }

    @Override
    public boolean delete(String key) {
        validateActive();

        ValueEntry oldEntry = dataStore.getEntry(key);
        boolean existed = dataStore.delete(key);
        undoLog.add(new UndoRecord(key, oldEntry, null));
        return existed;
    }

    @Override
    public void commit() {
        validateActive();
        finished = true;
        undoLog.clear();
    }

    @Override
    public void rollback() {
        finished = true;
        for (int i = undoLog.size() - 1; i >= 0; i = i - 1) {
            UndoRecord record = undoLog.get(i);
            dataStore.undo(record.key(), record.oldEntry(), record.newEntry());
        }
        undoLog.clear();
    }

    private void validateActive() {
        if (finished) {
            throw new IllegalStateException("transaction is already finished");
        }
    }

    private record UndoRecord(String key, ValueEntry oldEntry, ValueEntry newEntry) {
    }
}
