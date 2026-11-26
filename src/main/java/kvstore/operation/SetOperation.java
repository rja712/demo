package kvstore.operation;

import kvstore.model.StringValueEntry;
import kvstore.storage.ConcurrentMapStorage;

public class SetOperation {

    private final ConcurrentMapStorage storage;

    public SetOperation(ConcurrentMapStorage storage) {
        this.storage = storage;
    }

    public void execute(String key, String value) {
        storage.getMap().put(key, new StringValueEntry(value));
    }
}
