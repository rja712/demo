package kvstore.lifecycle;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

public class ShutdownManager {

    private static volatile ShutdownManager instance;

    private final List<Runnable> tasks = new CopyOnWriteArrayList<>();
    private final AtomicBoolean hookRegistered = new AtomicBoolean(false);

    private ShutdownManager() {
    }

    public static ShutdownManager getInstance() {
        if (instance == null) {
            synchronized (ShutdownManager.class) {
                if (instance == null) {
                    instance = new ShutdownManager();
                }
            }
        }
        return instance;
    }

    public void register(Runnable task) {
        tasks.add(task);
        if (hookRegistered.compareAndSet(false, true)) {
            Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown, "kvstore-shutdown-hook"));
        }
    }

    public void shutdown() {
    }
}
