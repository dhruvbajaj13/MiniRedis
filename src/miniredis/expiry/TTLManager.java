package miniredis.expiry;

import miniredis.storage.StorageEngine;
import java.util.concurrent.*;

/** Background cleanup for expired keys that nobody reads again. */
public final class TTLManager implements AutoCloseable {
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "ttl-cleaner");
        t.setDaemon(true);
        return t;
    });

    public TTLManager(StorageEngine engine, long intervalMillis) {
        timer.scheduleWithFixedDelay(() -> {
            try {
                engine.removeExpired(1000);
            } catch (RuntimeException e) {
                System.err.println("TTL cleanup failed: " + e.getMessage()); // keep the schedule alive
            }
        }, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS);
    }

    @Override public void close() { timer.shutdownNow(); }
}
