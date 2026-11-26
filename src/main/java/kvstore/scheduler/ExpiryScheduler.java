package kvstore.scheduler;

import kvstore.lock.StoreLock;
import kvstore.model.ValueEntry;
import kvstore.storage.ConcurrentMapStorage;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class ExpiryScheduler {

    private static final long INTERVAL_SECONDS = 1;

    private final ConcurrentMapStorage<?> storage;
    private final StoreLock lock = StoreLock.getInstance();
    private ScheduledExecutorService executor;

    public ExpiryScheduler(ConcurrentMapStorage<?> storage) {
        this.storage = storage;
    }

    public synchronized void start() {
        if (executor != null) {
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "kvstore-expiry-scheduler");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::clearExpired, INTERVAL_SECONDS, INTERVAL_SECONDS, TimeUnit.SECONDS);
        System.out.println("[" + Thread.currentThread().getName() + "] " + "SCHEDULER started intervalSeconds=" + INTERVAL_SECONDS);
    }

    public synchronized void stop() {
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
            System.out.println("[" + Thread.currentThread().getName() + "] " + "SCHEDULER stopped");
        }
    }

    private void clearExpired() {
        try {
            System.out.println("[" + Thread.currentThread().getName() + "] " + "SCHEDULER sweep attempt");
            sweep(storage);
        } catch (RuntimeException e) {
            System.out.println("[" + Thread.currentThread().getName() + "] " + "SCHEDULER sweep failed " + e);
        }
    }

    private <V> void sweep(ConcurrentMapStorage<V> target) {
        List<String> removed = new ArrayList<>();
        for (Map.Entry<String, ValueEntry<V>> e : target.getMap().entrySet()) {
            if (!e.getValue().isExpired()) {
                continue;
            }
            String key = e.getKey();
            lock.writeLock(key).lock();
            try {
                if (target.getMap().remove(key, e.getValue())) {
                    removed.add(key);
                }
            } finally {
                lock.writeLock(key).unlock();
            }
        }
        System.out.println("[" + Thread.currentThread().getName() + "] " + "SCHEDULER sweep done removed=" + removed.size() + " keys=" + removed
                + " remaining=" + target.getMap().size());
    }
}
