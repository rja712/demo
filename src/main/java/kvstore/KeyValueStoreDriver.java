package kvstore;

import kvstore.model.StringValueEntry;
import kvstore.storage.ConcurrentMapStorage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class KeyValueStoreDriver {

    private static final int THREADS = 3;
    private static final int ITERATIONS = 8;
    private static final int KEYS_PER_THREAD = 4;
    private static final int TTL_KEYS = 3;
    private static final String SHARED_KEY = "shared";

    private static final AtomicInteger failures = new AtomicInteger();
    private static final AtomicInteger operations = new AtomicInteger();

    public static void main(String[] args) throws Exception {
        InMemoryKeyValueStore.<String>initialize();
        InMemoryKeyValueStore<String> store = InMemoryKeyValueStore.getInstance();

        Set<String> sharedValues = Set.of("value-0", "value-1", "value-2");
        List<Map<String, String>> models = new ArrayList<>();
        for (int t = 0; t < THREADS; t++) {
            models.add(new HashMap<>());
        }

        ExecutorService pool = Executors.newFixedThreadPool(THREADS, namedThreads());
        CountDownLatch ready = new CountDownLatch(THREADS);
        CountDownLatch go = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(THREADS);

        for (int t = 0; t < THREADS; t++) {
            final int id = t;
            pool.submit(() -> {
                ready.countDown();
                try {
                    go.await();
                    runWorker(id, store, models.get(id), sharedValues);
                } catch (Throwable e) {
                    fail("thread " + id + " threw " + e);
                } finally {
                    done.countDown();
                }
            });
        }

        ready.await();
        long start = System.nanoTime();
        go.countDown();
        done.await();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        pool.shutdown();

        verifyFinalState(store, models);
        verifyTtlCleanup(store);

        store.shutdown();

        System.out.println("[" + Thread.currentThread().getName() + "] " + "operations=" + operations.get() + " elapsedMs=" + elapsedMs);
        if (failures.get() == 0) {
            System.out.println("[" + Thread.currentThread().getName() + "] " + "RESULT: PASS");
        } else {
            System.out.println("[" + Thread.currentThread().getName() + "] " + "RESULT: FAIL failures=" + failures.get());
            System.exit(1);
        }
    }

    private static void runWorker(int id, InMemoryKeyValueStore<String> store, Map<String, String> model,
                                  Set<String> sharedValues) {
        Random random = new Random(id);
        for (int i = 0; i < ITERATIONS; i++) {
            String key = "t" + id + "-k" + random.nextInt(KEYS_PER_THREAD);
            int action = random.nextInt(3);

            if (action == 0) {
                String value = "v" + id + "-" + i;
                store.set(key, new StringValueEntry(value));
                model.put(key, value);
                check(value.equals(store.get(key)), "get after set mismatch for " + key);
            } else if (action == 1) {
                check(java.util.Objects.equals(model.get(key), store.get(key)), "get mismatch for " + key);
            } else {
                boolean existed = model.remove(key) != null;
                check(store.delete(key) == existed, "delete result mismatch for " + key);
                check(store.get(key) == null, "get after delete should be null for " + key);
            }

            store.set(SHARED_KEY, new StringValueEntry("value-" + id));
            String shared = store.get(SHARED_KEY);
            check(shared != null && sharedValues.contains(shared), "shared key has unexpected value " + shared);

            operations.addAndGet(4);
        }
    }

    private static void verifyFinalState(InMemoryKeyValueStore<String> store, List<Map<String, String>> models) {
        for (int t = 0; t < THREADS; t++) {
            for (int k = 0; k < KEYS_PER_THREAD; k++) {
                String key = "t" + t + "-k" + k;
                check(java.util.Objects.equals(models.get(t).get(key), store.get(key)),
                        "final state mismatch for " + key);
            }
        }
        check(store.get(SHARED_KEY) != null, "shared key should exist");
    }

    private static void verifyTtlCleanup(InMemoryKeyValueStore<String> store) throws InterruptedException {
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < TTL_KEYS; i++) {
            String key = "ttl-" + i;
            keys.add(key);
            store.set(key, new StringValueEntry("x", 1));
        }
        store.set("permanent", new StringValueEntry("keep"));

        for (String key : keys) {
            check("x".equals(store.get(key)), "ttl key should be readable before expiry: " + key);
        }

        Thread.sleep(3500);

        ConcurrentMapStorage<String> storage = ConcurrentMapStorage.getInstance();
        for (String key : keys) {
            check(store.get(key) == null, "expired key still readable: " + key);
            check(!storage.getMap().containsKey(key), "expired key not physically cleared by scheduler: " + key);
        }
        check("keep".equals(store.get("permanent")), "non-expiring key was wrongly cleared");
    }

    private static java.util.concurrent.ThreadFactory namedThreads() {
        AtomicInteger counter = new AtomicInteger();
        return runnable -> new Thread(runnable, "worker-" + counter.getAndIncrement());
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            fail(message);
        }
    }

    private static void fail(String message) {
        failures.incrementAndGet();
        System.out.println("[" + Thread.currentThread().getName() + "] " + "FAILURE: " + message);
    }
}
