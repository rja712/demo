package kvstore;

import java.util.Map;

public class InMemoryKeyValueStore {

    private static volatile InMemoryKeyValueStore instance;

    private final Map<String, String> storage;

    private InMemoryKeyValueStore(Map<String, String> storage) {
        this.storage = storage;
    }

    public static synchronized void initialize(Map<String, String> storage) {
        instance = new InMemoryKeyValueStore(storage);
    }

    public static InMemoryKeyValueStore getInstance() {
        return instance;
    }

    public void set(String key, String value) {
    }

    public String get(String key) {
        return null;
    }

    public void delete(String key) {
    }
}
