package com.mcod.kvstore.storage;

import com.mcod.kvstore.model.ValueEntry;

import java.util.Optional;

public interface Transaction {
    ValueEntry DELETE_MARKER = new ValueEntry(null, ValueEntry.NO_EXPIRY);

    void set(String key, String value, Long ttlSeconds);

    Optional<String> get(String key);

    boolean delete(String key);

    void commit();

    void rollback();
}
