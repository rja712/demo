package kvstore.storage;

import kvstore.model.ValueEntry;

import java.util.concurrent.ConcurrentHashMap;

public class ConcurrentMapStorage {

    private static volatile ConcurrentMapStorage instance;

    private final ConcurrentHashMap<String, ValueEntry<String>> map = new ConcurrentHashMap<>();

    private ConcurrentMapStorage() {
    }

    public static ConcurrentMapStorage getInstance() {
        if (instance == null) {
            synchronized (ConcurrentMapStorage.class) {
                if (instance == null) {
                    instance = new ConcurrentMapStorage();
                }
            }
        }
        return instance;
    }

    public ConcurrentHashMap<String, ValueEntry<String>> getMap() {
        return map;
    }
}
