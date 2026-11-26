package kvstore.lock;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class StoreLock {

    private static final int STRIPES = 64;

    private static final StoreLock INSTANCE = new StoreLock();

    private final ReentrantReadWriteLock[] locks = new ReentrantReadWriteLock[STRIPES];

    private StoreLock() {
        for (int i = 0; i < STRIPES; i++) {
            locks[i] = new ReentrantReadWriteLock();
        }
    }

    public static StoreLock getInstance() {
        return INSTANCE;
    }

    public Lock readLock(String key) {
        return locks[stripe(key)].readLock();
    }

    public Lock writeLock(String key) {
        return locks[stripe(key)].writeLock();
    }

    public boolean tryReadLockAll(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        int acquired = 0;
        try {
            while (acquired < STRIPES) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0 || !locks[acquired].readLock().tryLock(remaining, TimeUnit.NANOSECONDS)) {
                    unlockReadFirst(acquired);
                    return false;
                }
                acquired++;
            }
            return true;
        } catch (InterruptedException e) {
            unlockReadFirst(acquired);
            throw e;
        }
    }

    public void unlockReadAll() {
        unlockReadFirst(STRIPES);
    }

    private void unlockReadFirst(int count) {
        for (int i = 0; i < count; i++) {
            locks[i].readLock().unlock();
        }
    }

    private int stripe(String key) {
        return (key.hashCode() & 0x7fffffff) % STRIPES;
    }
}
