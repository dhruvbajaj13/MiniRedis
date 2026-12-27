package miniredis.storage;

/** A stored value: String, RingDeque or Set, plus an optional expiry. */
public final class Entry {
    public Object value;
    long expireAt; // epoch millis, 0 = never

    Entry(Object value) { this.value = value; }

    public long expireAt() { return expireAt; }
}
