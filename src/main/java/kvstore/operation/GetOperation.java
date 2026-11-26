package kvstore.operation;

import kvstore.lock.StoreLock;
import kvstore.model.ValueEntry;
import kvstore.storage.ConcurrentMapStorage;

public class GetOperation<V> {

    private final ConcurrentMapStorage<V> storage;
    private final StoreLock lock = StoreLock.getInstance();

    public GetOperation(ConcurrentMapStorage<V> storage) {
        this.storage = storage;
    }

    public V execute(String key) {
        System.out.println("[" + Thread.currentThread().getName() + "] " + "GET attempt key=" + key);
        lock.readLock(key).lock();
        try {
            System.out.println("[" + Thread.currentThread().getName() + "] " + "GET read lock acquired key=" + key);

            ValueEntry<V> entry = storage.getMap().get(key);
            V result = entry == null || entry.isExpired() ? null : entry.getValue();

            String reason = entry == null ? "missing" : entry.isExpired() ? "expired" : "found";

            System.out.println("[" + Thread.currentThread().getName() + "] " + "GET done key=" + key + " result=" + result + " (" + reason + ")");
            return result;

        } finally {
            lock.readLock(key).unlock();
            System.out.println("[" + Thread.currentThread().getName() + "] " + "GET read lock released key=" + key);
        }
    }
}
