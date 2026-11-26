package com.mcod.kvstore;

import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.*;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DataStoreManagerTest {
    private static final int CLIENTS = 10;
    private static final int OPERATIONS_PER_CLIENT = 2000;
    private static final int KEYS_PER_CLIENT = 4;
    private static final String SHARED_KEY = "shared";

    private final KVStoreManager manager = KVStoreManager.getInstance();

    @Test
    void basicSetGetDelete() {
        assertEquals(Optional.empty(), manager.get("a"));
        manager.set("a", "1", null);
        assertEquals(Optional.of("1"), manager.get("a"));
        manager.set("a", "2", null);
        assertEquals(Optional.of("2"), manager.get("a"));
        assertTrue(manager.delete("a"));
        assertFalse(manager.delete("a"));
        assertEquals(Optional.empty(), manager.get("a"));
    }

    @Test
    void invalidInputIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> manager.set(null, "v", null));
        assertThrows(IllegalArgumentException.class, () -> manager.set("", "v", null));
        assertThrows(IllegalArgumentException.class, () -> manager.set("k", null, null));
        assertThrows(IllegalArgumentException.class, () -> manager.set("k", "v", 0L));
        assertThrows(IllegalArgumentException.class, () -> manager.set("k", "v", -5L));
        assertThrows(IllegalArgumentException.class, () -> manager.get(""));
        assertThrows(IllegalArgumentException.class, () -> manager.delete(null));
    }

    @Test
    void concurrentClientsMatchTheirOwnModel() throws InterruptedException {
        ConcurrentLinkedQueue<String> problems = new ConcurrentLinkedQueue<>();
        List<Thread> threads = IntStream.range(0, CLIENTS)
                .mapToObj(id -> new Thread(new Client(id, manager, problems), "client-" + id))
                .collect(Collectors.toList());
        threads.forEach(Thread::start);
        for (Thread thread : threads) {
            thread.join();
        }
        assertEquals(List.of(), List.copyOf(problems));
    }

    @Test
    void ttlKeysAreReadableThenGoneAndSweptAway() throws InterruptedException {
        int baseline = manager.size();
        manager.set("short-a", "a", 1L);
        manager.set("short-b", "b", 1L);
        manager.set("forever", "f", null);
        manager.set("replaced", "old", 1L);
        manager.set("replaced", "new", null);

        assertEquals(Optional.of("a"), manager.get("short-a"));
        assertEquals(Optional.of("b"), manager.get("short-b"));

        Thread.sleep(2100);

        assertTrue(waitForSize(baseline + 2), "sweeper should have removed the expired keys, size=" + manager.size());
        assertEquals(Optional.empty(), manager.get("short-a"));
        assertFalse(manager.delete("short-b"));
        assertEquals(Optional.of("f"), manager.get("forever"));
        assertEquals(Optional.of("new"), manager.get("replaced"));
    }

    @Test
    @Order(Integer.MAX_VALUE)
    void operationsAfterShutdownAreRejected() {
        manager.set("k", "v", null);

        manager.shutdown();
        manager.shutdown();

        IllegalStateException error = assertThrows(IllegalStateException.class, () -> manager.get("k"));
        assertEquals("store is shut down", error.getMessage());
        assertThrows(IllegalStateException.class, () -> manager.set("k", "v", null));
        assertThrows(IllegalStateException.class, () -> manager.set("k", "v", 5L));
        assertThrows(IllegalStateException.class, () -> manager.delete("k"));
    }

    private boolean waitForSize(int expected) throws InterruptedException {
        for (int waited = 0; waited <= 3000; waited = waited + 50) {
            if (manager.size() == expected) {
                return true;
            }
            Thread.sleep(50);
        }
        return false;
    }

    private static class Client implements Runnable {
        private final int id;
        private final KVStoreManager manager;
        private final ConcurrentLinkedQueue<String> problems;
        private final Random random;
        private final Map<String, String> model = new HashMap<>();
        private int counter;

        Client(int id, KVStoreManager manager, ConcurrentLinkedQueue<String> problems) {
            this.id = id;
            this.manager = manager;
            this.problems = problems;
            this.random = new Random(id);
        }

        @Override
        public void run() {
            try {
                for (int i = 0; i < OPERATIONS_PER_CLIENT; i = i + 1) {
                    runOwnOperation();
                    runSharedOperation();
                }
                checkFinalState();
            } catch (Throwable error) {
                problems.add("client " + id + " crashed: " + error);
            }
        }

        private void runOwnOperation() {
            String key = "t" + id + "-k" + random.nextInt(KEYS_PER_CLIENT);
            int action = random.nextInt(3);
            if (action == 0) {
                counter = counter + 1;
                String value = "v" + id + "-" + counter;
                manager.set(key, value, null);
                model.put(key, value);
                expectSame(key, model.get(key), manager.get(key));
            } else if (action == 1) {
                expectSame(key, model.get(key), manager.get(key));
            } else {
                boolean existed = model.remove(key) != null;
                if (manager.delete(key) != existed) {
                    problems.add("delete result mismatch for " + key);
                }
                expectSame(key, null, manager.get(key));
            }
        }

        private void runSharedOperation() {
            manager.set(SHARED_KEY, "value-" + id, null);
            manager.get(SHARED_KEY)
                    .filter(value -> !value.startsWith("value-"))
                    .ifPresent(value -> problems.add("shared key has unexpected value " + value));
        }

        private void checkFinalState() {
            IntStream.range(0, KEYS_PER_CLIENT)
                    .mapToObj(k -> "t" + id + "-k" + k)
                    .forEach(key -> expectSame(key, model.get(key), manager.get(key)));
        }

        private void expectSame(String key, String expected, Optional<String> actual) {
            boolean same = Optional.ofNullable(expected).equals(actual);
            if (!same) {
                problems.add("get mismatch for " + key + ": expected " + expected + " but got " + actual);
            }
        }
    }
}
