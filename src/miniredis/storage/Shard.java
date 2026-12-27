package miniredis.storage;

import java.util.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/** One slice of the key space. Every method must be called while holding {@link #lock}. */
public final class Shard {
    final ReentrantLock lock = new ReentrantLock();
    private final LinkedHashMap<String, Entry> map = new LinkedHashMap<>(16, 0.75f, true); // LRU order
    private final TreeSet<Expiry> expiries = new TreeSet<>(); // soonest first
    private final StorageEngine engine;

    private record Expiry(long at, String key) implements Comparable<Expiry> {
        public int compareTo(Expiry o) {
            int c = Long.compare(at, o.at);
            return c != 0 ? c : key.compareTo(o.key);
        }
    }

    Shard(StorageEngine engine) { this.engine = engine; }

    /** Lazy expiry: a dead key is removed the moment someone touches it. */
    public Entry get(String key) {
        Entry e = map.get(key);
        if (e != null && engine.isExpired(e)) {
            // A replica only hides expired keys; the primary decides when they are deleted.
            if (engine.isReplica()) return engine.isApplier() ? e : null;
            remove(key);
            engine.notifyExpired(key);
            return null;
        }
        return e;
    }

    /** Stores a new value and clears any old expiry. */
    public Entry put(String key, Object value) {
        remove(key);
        evictIfFull();
        Entry e = new Entry(value);
        map.put(key, e);
        return e;
    }

    private void evictIfFull() {
        int cap = engine.shardCapacity();
        while (cap > 0 && map.size() >= cap) {
            String eldest = map.keySet().iterator().next();
            remove(eldest);
            engine.notifyEvicted(eldest);
        }
    }

    void forEachLive(BiConsumer<String, Entry> action) {
        long now = System.currentTimeMillis();
        map.forEach((k, e) -> { if (e.expireAt == 0 || e.expireAt > now) action.accept(k, e); });
    }

    public boolean remove(String key) {
        Entry old = map.remove(key);
        if (old == null) return false;
        if (old.expireAt != 0) expiries.remove(new Expiry(old.expireAt, key));
        return true;
    }

    public void setExpiry(String key, long at) {
        Entry e = map.get(key);
        if (e == null) return;
        if (e.expireAt != 0) expiries.remove(new Expiry(e.expireAt, key));
        e.expireAt = at;
        if (at != 0) expiries.add(new Expiry(at, key));
    }

    void removeExpired(long now, int limit, Consumer<String> onRemoved) {
        while (limit-- > 0 && !expiries.isEmpty() && expiries.first().at() <= now) {
            String key = expiries.first().key();
            remove(key);
            onRemoved.accept(key);
        }
    }

    void collectKeys(List<String> out) {
        long now = System.currentTimeMillis();
        map.forEach((k, e) -> { if (e.expireAt == 0 || e.expireAt > now) out.add(k); });
    }

    void clear() {
        map.clear();
        expiries.clear();
    }
}
