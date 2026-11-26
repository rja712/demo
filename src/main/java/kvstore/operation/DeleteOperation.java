package kvstore.operation;

import kvstore.storage.ConcurrentMapStorage;

public class DeleteOperation {

    private final ConcurrentMapStorage storage;

    public DeleteOperation(ConcurrentMapStorage storage) {
        this.storage = storage;
    }

    public boolean execute(String key) {
        return storage.getMap().remove(key) != null;
    }
}
