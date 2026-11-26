package kvstore.operation;

import kvstore.lock.StoreLock;
import kvstore.model.ValueEntry;
import kvstore.storage.ConcurrentMapStorage;

public class SetOperation<V> {

    private final ConcurrentMapStorage<V> storage;
    private final StoreLock lock = StoreLock.getInstance();

    public SetOperation(ConcurrentMapStorage<V> storage) {
        this.storage = storage;
    }

    public void execute(String key, ValueEntry<V> entry) {
        System.out.println("[" + Thread.currentThread().getName() + "] " + "SET attempt key=" + key + " value=" + entry.getValue() + " expiresAtMillis=" + entry.getExpiresAtMillis());

        lock.writeLock(key).lock();
        try {

            System.out.println("[" + Thread.currentThread().getName() + "] " + "SET write lock acquired key=" + key);

            ValueEntry<V> previous = storage.getMap().put(key, entry);
            System.out.println("[" + Thread.currentThread().getName() + "] " + "SET done key=" + key + " created=" + entry.getValue() + (previous == null ? " (new key)" : " replaced=" + previous.getValue()));
        } finally {
            lock.writeLock(key).unlock();
            System.out.println("[" + Thread.currentThread().getName() + "] " + "SET write lock released key=" + key);
        }
    }
}
