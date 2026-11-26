package kvstore;

import kvstore.lock.StoreLock;
import kvstore.model.ValueEntry;
import kvstore.operation.DeleteOperation;
import kvstore.operation.GetOperation;
import kvstore.operation.SetOperation;
import kvstore.scheduler.ExpiryScheduler;
import kvstore.storage.ConcurrentMapStorage;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class InMemoryKeyValueStore<V> {

    private static final long SHUTDOWN_TIMEOUT_SECONDS = 5;

    private static volatile InMemoryKeyValueStore<?> instance;

    private final SetOperation<V> setOperation;
    private final GetOperation<V> getOperation;
    private final DeleteOperation<V> deleteOperation;
    private final ExpiryScheduler expiryScheduler;
    private final StoreLock lock = StoreLock.getInstance();
    private final AtomicBoolean shutdown = new AtomicBoolean(false);

    private InMemoryKeyValueStore() {
        ConcurrentMapStorage<V> storage = ConcurrentMapStorage.getInstance();
        this.setOperation = new SetOperation<>(storage);
        this.getOperation = new GetOperation<>(storage);
        this.deleteOperation = new DeleteOperation<>(storage);
        this.expiryScheduler = new ExpiryScheduler(storage);
        this.expiryScheduler.start();
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown, "kvstore-shutdown-hook"));
    }

    public static synchronized <V> void initialize() {
        if (instance != null) {
            throw new IllegalStateException("InMemoryKeyValueStore is already initialized");
        }
        System.out.println("[" + Thread.currentThread().getName() + "] " + "STORE initializing");
        instance = new InMemoryKeyValueStore<V>();
        System.out.println("[" + Thread.currentThread().getName() + "] " + "STORE initialized");
    }

    @SuppressWarnings("unchecked")
    public static <V> InMemoryKeyValueStore<V> getInstance() {
        InMemoryKeyValueStore<V> store = (InMemoryKeyValueStore<V>) instance;
        if (store == null) {
            throw new IllegalStateException("InMemoryKeyValueStore is not initialized");
        }
        return store;
    }

    public void set(String key, ValueEntry<V> entry) {
        ensureRunning();
        setOperation.execute(key, entry);
    }

    public V get(String key) {
        ensureRunning();
        return getOperation.execute(key);
    }

    public boolean delete(String key) {
        ensureRunning();
        return deleteOperation.execute(key);
    }

    public void shutdown() {
        if (!shutdown.compareAndSet(false, true)) {
            return;
        }
        System.out.println("[" + Thread.currentThread().getName() + "] " + "STORE shutdown requested");
        boolean acquired = false;
        try {
            acquired = lock.tryReadLockAll(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            expiryScheduler.stop();
        } finally {
            if (acquired) {
                lock.unlockReadAll();
            }
            System.out.println("[" + Thread.currentThread().getName() + "] " + "STORE shutdown complete lockAcquired=" + acquired);
        }
    }

    private void ensureRunning() {
        if (shutdown.get()) {
            throw new IllegalStateException("InMemoryKeyValueStore is shut down");
        }
    }
}
