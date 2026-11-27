package com.mcod.kvstore.worker;

import com.mcod.kvstore.storage.DataStore;

public class ExpiryWorker {
    private static final long INTERVAL_MILLIS = 1000;
    private static final long STOP_TIMEOUT_MILLIS = 5000;

    private final DataStore dataStore;
    private final Thread expiryWorkerThread;

    public ExpiryWorker(DataStore dataStore) {
        this.dataStore = dataStore;
        expiryWorkerThread = new Thread(this::runUntilStopped, "kvstore-expiry-worker");
        expiryWorkerThread.setDaemon(true);
        expiryWorkerThread.start();
    }

    private void runUntilStopped() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(INTERVAL_MILLIS);
                dataStore.evictExpiredEntries();
            } catch (InterruptedException e) {
                return;
            } catch (Throwable error) {
                System.err.println("expiry cleanup failed: " + error);
            }
        }
    }

    public void stop() {
        expiryWorkerThread.interrupt();
        try {
            expiryWorkerThread.join(STOP_TIMEOUT_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
