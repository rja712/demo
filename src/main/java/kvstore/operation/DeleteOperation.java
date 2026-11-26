package kvstore.operation;

import kvstore.lock.StoreLock;
import kvstore.model.ValueEntry;
import kvstore.storage.ConcurrentMapStorage;

public class DeleteOperation<V> {

    private final ConcurrentMapStorage<V> storage;
    private final StoreLock lock = StoreLock.getInstance();

    public DeleteOperation(ConcurrentMapStorage<V> storage) {
        this.storage = storage;
    }

    public boolean execute(String key) {
        System.out.println("[" + Thread.currentThread().getName() + "] " + "DELETE attempt key=" + key);
        lock.writeLock(key).lock();
        try {
            System.out.println("[" + Thread.currentThread().getName() + "] " + "DELETE write lock acquired key=" + key);
            ValueEntry<V> entry = storage.getMap().remove(key);
            boolean removed = entry != null && !entry.isExpired();
            System.out.println("[" + Thread.currentThread().getName() + "] " + "DELETE done key=" + key + " removed=" + removed + (entry == null ? " (missing)" : entry.isExpired() ? " (was expired)" : " value=" + entry.getValue()));
            return removed;
        } finally {
            lock.writeLock(key).unlock();
            System.out.println("[" + Thread.currentThread().getName() + "] " + "DELETE write lock released key=" + key);
        }
    }
}
