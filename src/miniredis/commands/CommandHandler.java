package miniredis.commands;

import miniredis.persistence.WALManager;
import miniredis.protocol.Resp;
import miniredis.storage.*;
import miniredis.storage.SortedSet;

import miniredis.replication.ReplicationHub;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

/**
 * Executes commands. Writes are logged while the shard lock is held,
 * so the log order for a key matches the order it was applied in memory.
 */
public final class CommandHandler implements AutoCloseable {
    private static final String WRONG_TYPE = "WRONGTYPE Operation against a key holding the wrong kind of value";
    private static final String NOT_INT = "ERR value is not an integer or out of range";

    private final StorageEngine engine;
    private WALManager wal; // null while replaying, or when persistence is off

    private List<List<String>> transactionLog; // only touched while all shard locks are held
    private final LongAdder commands = new LongAdder();
    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final long started = System.currentTimeMillis();

    private static final Set<String> KNOWN = Set.of(("PING ECHO COMMAND CONFIG SET GET DEL EXISTS INCR DECR "
            + "EXPIRE PEXPIRE PEXPIREAT TTL PTTL PERSIST TYPE LPUSH RPUSH LPOP RPOP LLEN LINDEX LSET LRANGE "
            + "SADD SREM SISMEMBER SMEMBERS SCARD KEYS DBSIZE FLUSHALL HSET HGET HDEL HGETALL HLEN "
            + "ZADD ZREM ZSCORE ZRANK ZRANGE ZCARD INFO COMPACT").split(" "));

    private final ReplicationHub replication = new ReplicationHub();
    private volatile boolean linkUp;

    public CommandHandler(StorageEngine engine) {
        this.engine = engine;
        engine.setExpiryListener(key -> log("DEL", key));
    }

    private static final Set<String> WRITES = Set.of(("SET DEL INCR DECR EXPIRE PEXPIRE PEXPIREAT PERSIST "
            + "LPUSH RPUSH LPOP RPOP LSET SADD SREM FLUSHALL HSET HDEL ZADD ZREM COMPACT").split(" "));

    public static boolean isWrite(String name) { return WRITES.contains(name.toUpperCase(Locale.ROOT)); }

    public boolean isReplica() { return engine.isReplica(); }

    public void becomeReplica(Thread applier) { engine.setReplica(applier); }

    public void setLinkUp(boolean up) { linkUp = up; }

    /** Sends a snapshot and then every later write to one replica. Blocks until it disconnects. */
    public void serveReplica(Socket socket, OutputStream out) throws IOException {
        ReplicationHub.Follower follower = engine.withAllLocks(() -> {
            StringBuilder sb = new StringBuilder(Resp.array(List.of("MULTI")));
            sb.append(Resp.array(List.of("FLUSHALL")));
            engine.forEachEntry((key, e) -> snapshot(key, e, c -> sb.append(Resp.array(c))));
            sb.append(Resp.array(List.of("EXEC")));
            return replication.register(socket, Resp.bytes(sb.toString()));
        });
        replication.stream(follower, out);
    }

    public static boolean isKnown(String name) { return KNOWN.contains(name.toUpperCase(Locale.ROOT)); }

    /** Runs the commands with no other client in between, logged as one unit. No rollback, as in Redis. */
    public String executeTransaction(List<List<String>> queued) {
        return engine.withAllLocks(() -> {
            StringBuilder reply = new StringBuilder("*").append(queued.size()).append("\r\n");
            transactionLog = new ArrayList<>();
            try {
                for (List<String> c : queued) reply.append(execute(c));
                if (!transactionLog.isEmpty()) {
                    if (replication.hasFollowers()) {
                        StringBuilder group = new StringBuilder(Resp.array(List.of("MULTI")));
                        transactionLog.forEach(c -> group.append(Resp.array(c)));
                        replication.publish(Resp.bytes(group.append(Resp.array(List.of("EXEC"))).toString()));
                    }
                    if (wal != null) wal.appendTransaction(transactionLog);
                }
                return reply.toString();
            } catch (UncheckedIOException e) {
                return Resp.error("ERR persistence failure: " + e.getCause().getMessage());
            } finally {
                transactionLog = null;
            }
        });
    }

    public void enablePersistence(Path file, WALManager.Sync sync) throws IOException {
        engine.setExpiryEnabled(false);
        wal = new WALManager(file, sync, cmd -> {
            String reply = execute(cmd);
            if (reply.startsWith("-")) throw new IllegalStateException("WAL replay failed: " + reply.trim());
        });
        engine.setExpiryEnabled(true);
    }

    private static final class CommandError extends RuntimeException {
        CommandError(String message) { super(message, null, false, false); }
    }

    public String execute(List<String> args) {
        if (args.isEmpty()) return Resp.error("ERR empty command");
        String name = args.get(0).toUpperCase(Locale.ROOT);
        commands.increment();
        try {
            return dispatch(name, args);
        } catch (CommandError e) {
            return Resp.error(e.getMessage());
        } catch (UncheckedIOException e) {
            return Resp.error("ERR persistence failure: " + e.getCause().getMessage());
        }
    }

    private String dispatch(String name, List<String> a) {
        switch (name) {
            case "PING":
                return a.size() > 1 ? Resp.bulk(a.get(1)) : Resp.simple("PONG");
            case "ECHO":
                arity(a, 2, 2);
                return Resp.bulk(a.get(1));
            case "COMMAND", "CONFIG": // probed by redis-cli and redis-benchmark
                return Resp.array(List.of());
            case "SET":
                return set(a);
            case "GET":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    String v = value(s, a.get(1), String.class);
                    (v == null ? misses : hits).increment();
                    return Resp.bulk(v);
                });
            case "DEL", "EXISTS": {
                arity(a, 2, Integer.MAX_VALUE);
                boolean delete = name.equals("DEL");
                long n = 0;
                for (String key : a.subList(1, a.size())) {
                    n += engine.withKey(key, s -> {
                        if (s.get(key) == null) return 0;
                        if (delete) {
                            log("DEL", key);
                            s.remove(key);
                        }
                        return 1;
                    });
                }
                return Resp.integer(n);
            }
            case "INCR", "DECR":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    String key = a.get(1);
                    String old = value(s, key, String.class);
                    long next;
                    try {
                        next = Math.addExact(old == null ? 0 : parseLong(old), name.equals("INCR") ? 1 : -1);
                    } catch (ArithmeticException e) {
                        throw new CommandError("ERR increment or decrement would overflow");
                    }
                    log(a);
                    Entry e = s.get(key);
                    if (e == null) s.put(key, Long.toString(next));
                    else e.value = Long.toString(next); // keeps the TTL
                    return Resp.integer(next);
                });
            case "EXPIRE", "PEXPIRE", "PEXPIREAT":
                arity(a, 3, 3);
                long at = deadline(name.equals("EXPIRE") ? "EX" : name.equals("PEXPIRE") ? "PX" : "PXAT",
                        parseLong(a.get(2)));
                return onKey(a, s -> {
                    String key = a.get(1);
                    if (s.get(key) == null) return Resp.integer(0);
                    if (engine.isExpiryEnabled() && !engine.isReplica() && at <= System.currentTimeMillis()) {
                        log("DEL", key);
                        s.remove(key);
                    } else {
                        log("PEXPIREAT", key, Long.toString(at));
                        s.setExpiry(key, at);
                    }
                    return Resp.integer(1);
                });
            case "TTL", "PTTL":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    Entry e = s.get(a.get(1));
                    if (e == null) return Resp.integer(-2);
                    if (e.expireAt() == 0) return Resp.integer(-1);
                    long ms = Math.max(0, e.expireAt() - System.currentTimeMillis());
                    return Resp.integer(name.equals("PTTL") ? ms : (ms + 500) / 1000);
                });
            case "PERSIST":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    Entry e = s.get(a.get(1));
                    if (e == null || e.expireAt() == 0) return Resp.integer(0);
                    log(a);
                    s.setExpiry(a.get(1), 0);
                    return Resp.integer(1);
                });
            case "TYPE":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    Entry e = s.get(a.get(1));
                    if (e == null) return Resp.simple("none");
                    return Resp.simple(typeName(e.value));
                });
            case "LPUSH", "RPUSH":
                arity(a, 3, Integer.MAX_VALUE);
                return onKey(a, s -> {
                    RingDeque list = value(s, a.get(1), RingDeque.class);
                    log(a);
                    if (list == null) s.put(a.get(1), list = new RingDeque());
                    for (String v : a.subList(2, a.size())) {
                        if (name.equals("LPUSH")) list.addFirst(v);
                        else list.addLast(v);
                    }
                    return Resp.integer(list.size());
                });
            case "LPOP", "RPOP":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    RingDeque list = value(s, a.get(1), RingDeque.class);
                    if (list == null) return Resp.NIL;
                    log(a);
                    String v = name.equals("LPOP") ? list.removeFirst() : list.removeLast();
                    if (list.size() == 0) s.remove(a.get(1));
                    return Resp.bulk(v);
                });
            case "LLEN":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    RingDeque list = value(s, a.get(1), RingDeque.class);
                    return Resp.integer(list == null ? 0 : list.size());
                });
            case "LINDEX": {
                arity(a, 3, 3);
                long raw = parseLong(a.get(2));
                return onKey(a, s -> {
                    RingDeque list = value(s, a.get(1), RingDeque.class);
                    if (list == null) return Resp.NIL;
                    long i = raw < 0 ? raw + list.size() : raw;
                    return i < 0 || i >= list.size() ? Resp.NIL : Resp.bulk(list.get((int) i));
                });
            }
            case "LSET": {
                arity(a, 4, 4);
                long raw = parseLong(a.get(2));
                return onKey(a, s -> {
                    RingDeque list = value(s, a.get(1), RingDeque.class);
                    if (list == null) throw new CommandError("ERR no such key");
                    long i = raw < 0 ? raw + list.size() : raw;
                    if (i < 0 || i >= list.size()) throw new CommandError("ERR index out of range");
                    log(a);
                    list.set((int) i, a.get(3));
                    return Resp.OK;
                });
            }
            case "LRANGE": {
                arity(a, 4, 4);
                long start = parseLong(a.get(2)), stop = parseLong(a.get(3));
                return onKey(a, s -> {
                    RingDeque list = value(s, a.get(1), RingDeque.class);
                    List<String> out = new ArrayList<>();
                    if (list != null) {
                        long from = Math.max(0, start < 0 ? start + list.size() : start);
                        long to = Math.min(list.size() - 1L, stop < 0 ? stop + list.size() : stop);
                        for (long i = from; i <= to; i++) out.add(list.get((int) i));
                    }
                    return Resp.array(out);
                });
            }
            case "SADD", "SREM":
                arity(a, 3, Integer.MAX_VALUE);
                return onKey(a, s -> {
                    Set<String> set = setAt(s, a.get(1));
                    boolean add = name.equals("SADD");
                    if (set == null && !add) return Resp.integer(0);
                    log(a);
                    if (set == null) s.put(a.get(1), set = new HashSet<>());
                    int changed = 0;
                    for (String v : a.subList(2, a.size())) {
                        if (add ? set.add(v) : set.remove(v)) changed++;
                    }
                    if (set.isEmpty()) s.remove(a.get(1));
                    return Resp.integer(changed);
                });
            case "SISMEMBER":
                arity(a, 3, 3);
                return onKey(a, s -> {
                    Set<String> set = setAt(s, a.get(1));
                    return Resp.integer(set != null && set.contains(a.get(2)) ? 1 : 0);
                });
            case "SMEMBERS", "SCARD":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    Set<String> set = setAt(s, a.get(1));
                    if (name.equals("SCARD")) return Resp.integer(set == null ? 0 : set.size());
                    return Resp.array(set == null ? List.of() : set);
                });
            case "HSET":
                arity(a, 4, Integer.MAX_VALUE);
                if (a.size() % 2 != 0) throw new CommandError("ERR wrong number of arguments");
                return onKey(a, s -> {
                    Map<String, String> hash = hashAt(s, a.get(1));
                    log(a);
                    if (hash == null) s.put(a.get(1), hash = new HashMap<>());
                    int added = 0;
                    for (int i = 2; i < a.size(); i += 2) {
                        if (hash.put(a.get(i), a.get(i + 1)) == null) added++;
                    }
                    return Resp.integer(added);
                });
            case "HGET":
                arity(a, 3, 3);
                return onKey(a, s -> {
                    Map<String, String> hash = hashAt(s, a.get(1));
                    return Resp.bulk(hash == null ? null : hash.get(a.get(2)));
                });
            case "HDEL":
                arity(a, 3, Integer.MAX_VALUE);
                return onKey(a, s -> {
                    Map<String, String> hash = hashAt(s, a.get(1));
                    if (hash == null) return Resp.integer(0);
                    log(a);
                    int removed = 0;
                    for (String field : a.subList(2, a.size())) if (hash.remove(field) != null) removed++;
                    if (hash.isEmpty()) s.remove(a.get(1));
                    return Resp.integer(removed);
                });
            case "HGETALL", "HLEN":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    Map<String, String> hash = hashAt(s, a.get(1));
                    if (name.equals("HLEN")) return Resp.integer(hash == null ? 0 : hash.size());
                    List<String> out = new ArrayList<>();
                    if (hash != null) hash.forEach((k, v) -> { out.add(k); out.add(v); });
                    return Resp.array(out);
                });
            case "ZADD": {
                arity(a, 4, Integer.MAX_VALUE);
                if (a.size() % 2 != 0) throw new CommandError("ERR syntax error");
                double[] scores = new double[(a.size() - 2) / 2];
                for (int i = 0; i < scores.length; i++) scores[i] = parseScore(a.get(2 + 2 * i));
                return onKey(a, s -> {
                    SortedSet z = value(s, a.get(1), SortedSet.class);
                    log(a);
                    if (z == null) s.put(a.get(1), z = new SortedSet());
                    int added = 0;
                    for (int i = 0; i < scores.length; i++) if (z.add(a.get(3 + 2 * i), scores[i])) added++;
                    return Resp.integer(added);
                });
            }
            case "ZREM":
                arity(a, 3, Integer.MAX_VALUE);
                return onKey(a, s -> {
                    SortedSet z = value(s, a.get(1), SortedSet.class);
                    if (z == null) return Resp.integer(0);
                    log(a);
                    int removed = 0;
                    for (String m : a.subList(2, a.size())) if (z.remove(m)) removed++;
                    if (z.size() == 0) s.remove(a.get(1));
                    return Resp.integer(removed);
                });
            case "ZSCORE", "ZRANK":
                arity(a, 3, 3);
                return onKey(a, s -> {
                    SortedSet z = value(s, a.get(1), SortedSet.class);
                    if (z == null || z.score(a.get(2)) == null) return Resp.NIL;
                    return name.equals("ZRANK") ? Resp.integer(z.rank(a.get(2)))
                            : Resp.bulk(formatScore(z.score(a.get(2))));
                });
            case "ZCARD":
                arity(a, 2, 2);
                return onKey(a, s -> {
                    SortedSet z = value(s, a.get(1), SortedSet.class);
                    return Resp.integer(z == null ? 0 : z.size());
                });
            case "ZRANGE": {
                arity(a, 4, 5);
                long start = parseLong(a.get(2)), stop = parseLong(a.get(3));
                boolean withScores = a.size() == 5;
                if (withScores && !a.get(4).equalsIgnoreCase("WITHSCORES")) throw new CommandError("ERR syntax error");
                return onKey(a, s -> {
                    SortedSet z = value(s, a.get(1), SortedSet.class);
                    List<String> out = new ArrayList<>();
                    if (z != null) {
                        long from = Math.max(0, start < 0 ? start + z.size() : start);
                        long to = Math.min(z.size() - 1L, stop < 0 ? stop + z.size() : stop);
                        if (from <= to) z.range((int) from, (int) to, (m, score) -> {
                            out.add(m);
                            if (withScores) out.add(formatScore(score));
                        });
                    }
                    return Resp.array(out);
                });
            }
            case "INFO":
                return Resp.bulk("uptime_seconds:" + (System.currentTimeMillis() - started) / 1000
                        + "\r\nrole:" + (engine.isReplica() ? "replica" : "primary")
                        + "\r\nconnected_replicas:" + replication.count()
                        + "\r\nprimary_link:" + (engine.isReplica() ? (linkUp ? "up" : "down") : "none")
                        + "\r\ncommands_processed:" + commands.sum()
                        + "\r\nkeys:" + engine.keys().size()
                        + "\r\nkeyspace_hits:" + hits.sum()
                        + "\r\nkeyspace_misses:" + misses.sum()
                        + "\r\nexpired_keys:" + engine.expiredCount()
                        + "\r\nevicted_keys:" + engine.evictedCount() + "\r\n");
            case "COMPACT":
                arity(a, 1, 1);
                compact();
                return Resp.OK;
            case "KEYS":
                arity(a, 2, 2);
                if (!a.get(1).equals("*")) throw new CommandError("ERR only KEYS * is supported");
                return Resp.array(engine.keys());
            case "DBSIZE":
                arity(a, 1, 1);
                return Resp.integer(engine.keys().size());
            case "FLUSHALL":
                arity(a, 1, 1);
                engine.flushAll(() -> log("FLUSHALL"));
                return Resp.OK;
            default:
                throw new CommandError("ERR unknown command '" + name + "'");
        }
    }

    private void compact() {
        if (wal == null) throw new CommandError("ERR persistence is disabled");
        engine.withAllLocks(() -> {
            if (transactionLog != null) throw new CommandError("ERR COMPACT is not allowed in MULTI");
            try {
                wal.rewrite(out -> engine.forEachEntry((key, e) -> snapshot(key, e, out)));
            } catch (IOException ex) {
                throw new UncheckedIOException(ex);
            }
            return null;
        });
    }

    @SuppressWarnings("unchecked")
    private static void snapshot(String key, Entry e, Consumer<List<String>> out) {
        Object v = e.value;
        if (v instanceof String str) {
            out.accept(List.of("SET", key, str));
        } else {
            List<String> items = new ArrayList<>();
            String command;
            if (v instanceof RingDeque list) {
                command = "RPUSH";
                for (int i = 0; i < list.size(); i++) items.add(list.get(i));
            } else if (v instanceof SortedSet z) {
                command = "ZADD";
                z.range(0, z.size() - 1, (m, score) -> { items.add(formatScore(score)); items.add(m); });
            } else if (v instanceof Map<?, ?> hash) {
                command = "HSET";
                hash.forEach((k, val) -> { items.add((String) k); items.add((String) val); });
            } else {
                command = "SADD";
                items.addAll((Set<String>) v);
            }
            // Chunk by count and size so each record stays within the parser's limits.
            int step = command.equals("HSET") || command.equals("ZADD") ? 2 : 1;
            List<String> chunk = new ArrayList<>(List.of(command, key));
            long chars = 0;
            for (int i = 0; i < items.size(); i += step) {
                for (String item : items.subList(i, i + step)) {
                    chunk.add(item);
                    chars += item.length();
                }
                if (chunk.size() >= 500 || chars >= 4_000_000 || i + step >= items.size()) {
                    out.accept(chunk);
                    chunk = new ArrayList<>(List.of(command, key));
                    chars = 0;
                }
            }
        }
        if (e.expireAt() != 0) out.accept(List.of("PEXPIREAT", key, Long.toString(e.expireAt())));
    }

    private static String typeName(Object v) {
        if (v instanceof String) return "string";
        if (v instanceof RingDeque) return "list";
        if (v instanceof SortedSet) return "zset";
        return v instanceof Map ? "hash" : "set";
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> hashAt(Shard s, String key) {
        return (Map<String, String>) value(s, key, Map.class);
    }

    private static double parseScore(String s) {
        if (s.equalsIgnoreCase("inf") || s.equalsIgnoreCase("+inf")) return Double.POSITIVE_INFINITY;
        if (s.equalsIgnoreCase("-inf")) return Double.NEGATIVE_INFINITY;
        if (!s.matches("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)([eE][+-]?\\d+)?")) {
            throw new CommandError("ERR value is not a valid float");
        }
        return Double.parseDouble(s) + 0.0; // turns -0.0 into 0.0
    }

    private static String formatScore(double d) {
        if (Double.isInfinite(d)) return d > 0 ? "inf" : "-inf";
        return d == Math.rint(d) && Math.abs(d) < 1e15 ? Long.toString((long) d) : Double.toString(d);
    }

    /** SET key value [NX|XX] [EX s | PX ms | PXAT epochMs] */
    private String set(List<String> a) {
        arity(a, 3, 6);
        boolean nx = false, xx = false;
        long at = 0;
        for (int i = 3; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            if (opt.equals("NX")) nx = true;
            else if (opt.equals("XX")) xx = true;
            else if ((opt.equals("EX") || opt.equals("PX") || opt.equals("PXAT")) && at == 0 && i + 1 < a.size()) {
                long n = parseLong(a.get(++i));
                if (n <= 0) throw new CommandError("ERR invalid expire time");
                at = deadline(opt, n);
            } else throw new CommandError("ERR syntax error");
        }
        if (nx && xx) throw new CommandError("ERR syntax error");
        boolean onlyNew = nx, onlyExisting = xx;
        long expireAt = at;
        return onKey(a, s -> {
            String key = a.get(1);
            boolean exists = s.get(key) != null;
            if ((onlyNew && exists) || (onlyExisting && !exists)) return Resp.NIL;
            if (expireAt == 0) log("SET", key, a.get(2));
            else log("SET", key, a.get(2), "PXAT", Long.toString(expireAt));
            s.put(key, a.get(2));
            if (expireAt != 0) s.setExpiry(key, expireAt);
            return Resp.OK;
        });
    }

    // Relative times become absolute so a restart does not extend a key's life.
    private static long deadline(String unit, long n) {
        try {
            if (unit.equals("PXAT")) return Math.max(1, n);
            long ms = unit.equals("EX") ? Math.multiplyExact(n, 1000L) : n;
            return Math.max(1, Math.addExact(System.currentTimeMillis(), ms));
        } catch (ArithmeticException e) {
            throw new CommandError("ERR invalid expire time");
        }
    }

    private String onKey(List<String> a, java.util.function.Function<Shard, String> action) {
        return engine.withKey(a.get(1), action);
    }

    private static <T> T value(Shard s, String key, Class<T> type) {
        Entry e = s.get(key);
        if (e == null) return null;
        if (!type.isInstance(e.value)) throw new CommandError(WRONG_TYPE);
        return type.cast(e.value);
    }

    @SuppressWarnings("unchecked")
    private static Set<String> setAt(Shard s, String key) {
        return (Set<String>) value(s, key, Set.class);
    }

    private static long parseLong(String s) {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            throw new CommandError(NOT_INT);
        }
    }

    private static void arity(List<String> a, int min, int max) {
        if (a.size() < min || a.size() > max) throw new CommandError("ERR wrong number of arguments");
    }

    private void log(List<String> command) {
        if (transactionLog != null) {
            transactionLog.add(List.copyOf(command));
            return;
        }
        if (wal != null) wal.append(command);
        if (replication.hasFollowers()) replication.publish(Resp.bytes(Resp.array(command)));
    }

    private void log(String... command) { log(Arrays.asList(command)); }

    @Override public void close() throws IOException {
        if (wal != null) wal.close();
    }
}
