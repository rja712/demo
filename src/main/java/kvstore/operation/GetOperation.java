package kvstore.operation;

import kvstore.model.ValueEntry;
import kvstore.storage.ConcurrentMapStorage;

public class GetOperation {

    private final ConcurrentMapStorage storage;

    public GetOperation(ConcurrentMapStorage storage) {
        this.storage = storage;
    }

    public String execute(String key) {
        ValueEntry<String> entry = storage.getMap().get(key);
        return entry == null ? null : entry.getValue();
    }
}
