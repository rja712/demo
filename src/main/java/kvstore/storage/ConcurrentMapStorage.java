package kvstore.storage;

import kvstore.model.ValueEntry;

import java.util.concurrent.ConcurrentHashMap;

public class ConcurrentMapStorage<V> {

    private static final ConcurrentMapStorage<?> INSTANCE = new ConcurrentMapStorage<>();

    private final ConcurrentHashMap<String, ValueEntry<V>> map = new ConcurrentHashMap<>();

    private ConcurrentMapStorage() {
    }

    @SuppressWarnings("unchecked")
    public static <V> ConcurrentMapStorage<V> getInstance() {
        return (ConcurrentMapStorage<V>) INSTANCE;
    }

    public ConcurrentHashMap<String, ValueEntry<V>> getMap() {
        return map;
    }
}
