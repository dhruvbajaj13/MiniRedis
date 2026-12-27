package miniredis.storage;

import java.util.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

/** Lock striping: each shard has its own lock, so different shards run in parallel. */
public final class StorageEngine {
    private final Shard[] shards;
    private volatile Consumer<String> expiryListener = k -> {};
    private volatile boolean expiryEnabled = true;
    private final int maxKeys;
    private volatile Thread applier; // non-null on a replica
    private final LongAdder expired = new LongAdder();
    private final LongAdder evicted = new LongAdder();

    public StorageEngine(int shardCount) { this(shardCount, 0); }

    /** maxKeys 0 means unlimited. The limit is split across shards, so LRU is approximate. */
    public StorageEngine(int shardCount, int maxKeys) {
        this.maxKeys = maxKeys;
        if (shardCount < 1) throw new IllegalArgumentException("shardCount must be >= 1");
        shards = new Shard[shardCount];
        for (int i = 0; i < shardCount; i++) shards[i] = new Shard(this);
    }

    /** Runs the action atomically on the shard that owns the key. */
    public <T> T withKey(String key, Function<Shard, T> action) {
        int h = key.hashCode();
        Shard s = shards[Math.floorMod(h ^ (h >>> 16), shards.length)];
        s.lock.lock();
        try {
            return action.apply(s);
        } finally {
            s.lock.unlock();
        }
    }

    int shardCapacity() {
        // Eviction is off during replay: the log already records each evicted key as DEL.
        return maxKeys <= 0 || !expiryEnabled || isReplica() ? 0 : Math.max(1, maxKeys / shards.length);
    }

    void notifyEvicted(String key) {
        evicted.increment();
        expiryListener.accept(key);
    }

    public long expiredCount() { return expired.sum(); }

    public long evictedCount() { return evicted.sum(); }

    public void forEachEntry(BiConsumer<String, Entry> action) {
        withAllLocks(() -> {
            for (Shard s : shards) s.forEachLive(action);
            return null;
        });
    }

    public List<String> keys() {
        return withAllLocks(() -> {
            List<String> out = new ArrayList<>();
            for (Shard s : shards) s.collectKeys(out);
            return out;
        });
    }

    /** afterClear runs while all locks are still held, so no write can slip in between. */
    public void flushAll(Runnable afterClear) {
        withAllLocks(() -> {
            for (Shard s : shards) s.clear();
            afterClear.run();
            return null;
        });
    }

    // Locks are always taken in index order, which rules out deadlock.
    public <T> T withAllLocks(java.util.function.Supplier<T> action) {
        for (Shard s : shards) s.lock.lock();
        try {
            return action.get();
        } finally {
            for (Shard s : shards) s.lock.unlock();
        }
    }

    public void removeExpired(int perShardLimit) {
        if (!expiryEnabled || isReplica()) return;
        for (Shard s : shards) {
            s.lock.lock();
            try {
                s.removeExpired(System.currentTimeMillis(), perShardLimit, this::notifyExpired);
            } finally {
                s.lock.unlock();
            }
        }
    }

    public void setReplica(Thread applierThread) { applier = applierThread; }

    public boolean isReplica() { return applier != null; }

    boolean isApplier() { return Thread.currentThread() == applier; }

    public boolean isExpiryEnabled() { return expiryEnabled; }

    boolean isExpired(Entry e) {
        return expiryEnabled && e.expireAt != 0 && e.expireAt <= System.currentTimeMillis();
    }

    void notifyExpired(String key) {
        expired.increment();
        expiryListener.accept(key);
    }

    public void setExpiryListener(Consumer<String> listener) { expiryListener = listener; }

    /** Turned off during WAL replay so that history replays exactly as it happened. */
    public void setExpiryEnabled(boolean enabled) { expiryEnabled = enabled; }
}
