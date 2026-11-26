package kvstore.lock;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class StoreLock {

    private static final StoreLock INSTANCE = new StoreLock();

    private final ConcurrentHashMap<String, ReentrantReadWriteLock> locks = new ConcurrentHashMap<>();
    private final List<Lock> heldByShutdown = new ArrayList<>();

    private StoreLock() {
    }

    public static StoreLock getInstance() {
        return INSTANCE;
    }

    public Lock readLock(String key) {
        return lockFor(key).readLock();
    }

    public Lock writeLock(String key) {
        return lockFor(key).writeLock();
    }

    public boolean tryReadLockAll(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        try {
            for (ReentrantReadWriteLock lock : locks.values()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0 || !lock.readLock().tryLock(remaining, TimeUnit.NANOSECONDS)) {
                    unlockReadAll();
                    return false;
                }
                heldByShutdown.add(lock.readLock());
            }
            return true;
        } catch (InterruptedException e) {
            unlockReadAll();
            throw e;
        }
    }

    public void unlockReadAll() {
        for (Lock lock : heldByShutdown) {
            lock.unlock();
        }
        heldByShutdown.clear();
    }

    private ReentrantReadWriteLock lockFor(String key) {
        return locks.computeIfAbsent(key, k -> new ReentrantReadWriteLock());
    }
}
