package miniredis;

import miniredis.commands.CommandHandler;
import miniredis.expiry.TTLManager;
import miniredis.persistence.WALManager;
import miniredis.replication.ReplicaClient;
import miniredis.server.DatabaseServer;
import miniredis.server.Session;
import miniredis.storage.*;
import miniredis.storage.SortedSet;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public final class MiniRedisTest {
    private static int passed;

    private static void check(Object expected, Object actual) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionError("expected [" + expected + "] but got [" + actual + "]");
        }
        passed++;
    }

    private static String run(CommandHandler db, String line) {
        return db.execute(Arrays.asList(line.split(" ")));
    }

    public static void main(String[] args) throws Exception {
        ringDeque();
        commands();
        ttl();
        recovery();
        concurrency();
        tcp();
        sortedSet();
        hashesAndLru();
        transactions();
        compaction();
        replication();
        System.out.println("All " + passed + " checks passed");
    }

    private static void ringDeque() {
        RingDeque d = new RingDeque();
        ArrayList<String> model = new ArrayList<>();
        Random r = new Random(42);
        for (int i = 0; i < 20_000; i++) {
            int op = r.nextInt(5);
            String v = "v" + i;
            if (op == 0) { d.addFirst(v); model.add(0, v); }
            else if (op == 1 || op == 4) { d.addLast(v); model.add(v); }
            else if (!model.isEmpty() && op == 2) check(model.remove(0), d.removeFirst());
            else if (!model.isEmpty()) check(model.remove(model.size() - 1), d.removeLast());
            if (!model.isEmpty()) {
                int j = r.nextInt(model.size());
                check(model.get(j), d.get(j));
            }
        }
    }

    private static void commands() {
        CommandHandler db = new CommandHandler(new StorageEngine(32));
        check("+OK\r\n", run(db, "SET a 1"));
        check("$1\r\n1\r\n", run(db, "GET a"));
        check("$-1\r\n", run(db, "SET a 2 NX"));
        check(":2\r\n", run(db, "INCR a"));
        check(":3\r\n", run(db, "RPUSH l b c d"));
        check(":4\r\n", run(db, "LPUSH l a"));
        check("$1\r\nd\r\n", run(db, "LINDEX l -1"));
        check("+OK\r\n", run(db, "LSET l 0 z"));
        check("*2\r\n$1\r\nz\r\n$1\r\nb\r\n", run(db, "LRANGE l 0 1"));
        check(true, run(db, "GET l").startsWith("-WRONGTYPE"));
        check(":2\r\n", run(db, "SADD s x y x"));
        check(":1\r\n", run(db, "SISMEMBER s x"));
        check(":3\r\n", run(db, "DBSIZE"));
        check(":2\r\n", run(db, "DEL a l missing"));
        check(true, run(db, "NOPE").startsWith("-ERR"));
    }

    private static void ttl() throws Exception {
        CommandHandler db;
        StorageEngine engine = new StorageEngine(4);
        db = new CommandHandler(engine);
        run(db, "SET lazy v PX 30");
        check(true, run(db, "PTTL lazy").startsWith(":"));
        Thread.sleep(60);
        check("$-1\r\n", run(db, "GET lazy"));
        try (TTLManager cleaner = new TTLManager(engine, 10)) {
            run(db, "SET active v PX 20");
            Thread.sleep(150);
            check(0, engine.keys().size());
        }
        run(db, "SET p v EX 100");
        check(":1\r\n", run(db, "PERSIST p"));
        check(":-1\r\n", run(db, "TTL p"));
    }

    private static CommandHandler open(Path wal) throws IOException {
        CommandHandler db = new CommandHandler(new StorageEngine(8));
        db.enablePersistence(wal, WALManager.Sync.ALWAYS);
        return db;
    }

    private static void recovery() throws Exception {
        Path wal = Files.createTempFile("miniredis", ".wal");
        try {
            try (CommandHandler db = open(wal)) {
                run(db, "SET a 1");
                run(db, "INCR a");
                run(db, "RPUSH l x y");
                run(db, "LPOP l");
                run(db, "SADD s m");
                run(db, "SET gone v PX 20");
                run(db, "RPUSH old x");
                run(db, "PEXPIRE old 20");
                Thread.sleep(40);
                run(db, "RPUSH old fresh"); // new list, the expired one must not come back
            }
            Files.writeString(wal, "*3\r\n$3\r\nSET\r\n$1\r\nb", StandardOpenOption.APPEND); // crash mid-write
            try (CommandHandler db = open(wal)) {
                check("$1\r\n2\r\n", run(db, "GET a"));
                check("*1\r\n$1\r\ny\r\n", run(db, "LRANGE l 0 -1"));
                check(":1\r\n", run(db, "SCARD s"));
                check("$-1\r\n", run(db, "GET gone"));
                check("*1\r\n$5\r\nfresh\r\n", run(db, "LRANGE old 0 -1"));
                run(db, "SET after ok");
            }
            try (CommandHandler db = open(wal)) {
                check("$2\r\nok\r\n", run(db, "GET after"));
            }
        } finally {
            Files.deleteIfExists(wal);
        }
    }

    private static void concurrency() throws Exception {
        CommandHandler db = new CommandHandler(new StorageEngine(32));
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < 16; t++) {
            threads.add(new Thread(() -> {
                for (int i = 0; i < 5_000; i++) {
                    run(db, "INCR counter");
                    run(db, "RPUSH list x");
                }
            }));
        }
        threads.forEach(Thread::start);
        for (Thread t : threads) t.join();
        check("$5\r\n80000\r\n", run(db, "GET counter"));
        check(":80000\r\n", run(db, "LLEN list"));
    }

    private static void tcp() throws Exception {
        DatabaseServer server = new DatabaseServer("127.0.0.1", 0, new CommandHandler(new StorageEngine(4)));
        Thread t = new Thread(server::serve);
        t.start();
        try (Socket s = new Socket("127.0.0.1", server.port())) {
            s.setSoTimeout(3000);
            s.getOutputStream().write("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\nGET k\r\nQUIT\r\n"
                    .getBytes(StandardCharsets.ISO_8859_1));
            String reply = new String(s.getInputStream().readAllBytes(), StandardCharsets.ISO_8859_1);
            check("+OK\r\n$1\r\nv\r\n+OK\r\n", reply);
        } finally {
            server.close();
            t.join();
        }
    }

    private static void sortedSet() {
        SortedSet z = new SortedSet();
        Map<String, Double> model = new HashMap<>();
        Random r = new Random(7);
        for (int i = 0; i < 5_000; i++) {
            String m = "m" + r.nextInt(200);
            if (r.nextInt(3) == 0) check(model.remove(m) != null, z.remove(m));
            else {
                double score = r.nextInt(50);
                check(model.put(m, score) == null, z.add(m, score));
            }
            List<String> sorted = new ArrayList<>(model.keySet());
            sorted.sort(Comparator.<String, Double>comparing(model::get).thenComparing(x -> x));
            if (sorted.isEmpty()) continue;
            int from = r.nextInt(sorted.size());
            List<String> got = new ArrayList<>();
            z.range(from, sorted.size() - 1, (member, score) -> got.add(member));
            check(sorted.subList(from, sorted.size()), got);
            check(from, z.rank(sorted.get(from)));
        }
    }

    private static void hashesAndLru() {
        CommandHandler db = new CommandHandler(new StorageEngine(1, 2));
        check(":2\r\n", run(db, "HSET h a 1 b 2"));
        check("$1\r\n2\r\n", run(db, "HGET h b"));
        run(db, "SET x 1");
        run(db, "HGET h a"); // h is now the most recently used
        run(db, "SET y 1");
        check(":1\r\n", run(db, "EXISTS h"));
        check(":0\r\n", run(db, "EXISTS x"));
    }

    private static void transactions() throws Exception {
        Path wal = Files.createTempFile("miniredis", ".wal");
        try {
            try (CommandHandler db = open(wal)) {
                Session s = new Session(db, "pw");
                check(true, s.execute(List.of("GET", "a")).startsWith("-NOAUTH"));
                s.execute(List.of("AUTH", "pw"));
                s.execute(List.of("MULTI"));
                check("+QUEUED\r\n", s.execute(List.of("SET", "a", "1")));
                s.execute(List.of("INCR", "a"));
                check("*2\r\n+OK\r\n:2\r\n", s.execute(List.of("EXEC")));
                s.execute(List.of("MULTI"));
                s.execute(List.of("BOGUS"));
                check(true, s.execute(List.of("EXEC")).startsWith("-EXECABORT"));
            }
            // a transaction cut off before EXEC must be ignored entirely
            Files.writeString(wal, "*1\r\n$5\r\nMULTI\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n9\r\n",
                    StandardOpenOption.APPEND);
            try (CommandHandler db = open(wal)) {
                check("$1\r\n2\r\n", run(db, "GET a"));
            }
        } finally {
            Files.deleteIfExists(wal);
        }
    }

    private static void compaction() throws Exception {
        Path wal = Files.createTempFile("miniredis", ".wal");
        try {
            try (CommandHandler db = open(wal)) {
                for (int i = 0; i < 1000; i++) run(db, "INCR n");
                for (int i = 0; i < 600; i++) run(db, "RPUSH l v" + i);
                run(db, "HSET h f v");
                run(db, "SADD s m");
                run(db, "ZADD z 2 b 1.5 a");
                run(db, "EXPIRE h 100");
                long before = Files.size(wal);
                check("+OK\r\n", run(db, "COMPACT"));
                check(true, Files.size(wal) < before);
                run(db, "INCR n");
            }
            try (CommandHandler db = open(wal)) {
                check("$4\r\n1001\r\n", run(db, "GET n"));
                check(":600\r\n", run(db, "LLEN l"));
                check(":100\r\n", run(db, "TTL h"));
                check(":1\r\n", run(db, "SCARD s"));
                check("*4\r\n$1\r\na\r\n$3\r\n1.5\r\n$1\r\nb\r\n$1\r\n2\r\n",
                        run(db, "ZRANGE z 0 -1 WITHSCORES"));
            }
        } finally {
            Files.deleteIfExists(wal);
        }
    }

    private static void await(CommandHandler db, String command, String expected) throws Exception {
        long end = System.currentTimeMillis() + 5000;
        while (!run(db, command).equals(expected) && System.currentTimeMillis() < end) Thread.sleep(10);
        check(expected, run(db, command));
    }

    private static void replication() throws Exception {
        CommandHandler primary = new CommandHandler(new StorageEngine(8));
        DatabaseServer server = new DatabaseServer("127.0.0.1", 0, primary, "pw");
        Thread t = new Thread(server::serve);
        t.start();
        run(primary, "SET before 1");
        run(primary, "ZADD z 1 a");
        CommandHandler copy = new CommandHandler(new StorageEngine(4));
        try (ReplicaClient client = new ReplicaClient("127.0.0.1", server.port(), "pw", copy)) {
            await(copy, "GET before", "$1\r\n1\r\n"); // from the snapshot
            run(primary, "INCR before");
            await(copy, "GET before", "$1\r\n2\r\n"); // from the stream
            primary.executeTransaction(List.of(List.of("SET", "t", "1"), List.of("DEL", "z")));
            await(copy, "EXISTS t z", ":1\r\n");
            run(primary, "SET temp v PX 50");
            Thread.sleep(100);
            run(primary, "GET temp"); // primary expires it and sends DEL
            run(primary, "SET marker 1");
            await(copy, "EXISTS marker temp", ":1\r\n");
            check(true, new Session(copy, null).execute(List.of("SET", "x", "1")).startsWith("-READONLY"));
        } finally {
            server.close();
            t.join();
        }
    }
}
