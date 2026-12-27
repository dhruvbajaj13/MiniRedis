package miniredis.benchmark;

import miniredis.commands.CommandHandler;
import miniredis.storage.StorageEngine;

import java.util.*;
import java.util.concurrent.*;

/** In-process benchmark (no network): 80% GET, 20% SET, comparing 1 lock with 32. */
public final class Benchmark {
    private static final int KEYS = 100_000;
    private static final int OPS_PER_THREAD = 300_000;

    public static void main(String[] args) throws Exception {
        for (int shards : new int[]{1, 32}) run(shards, 4, false); // JIT warm-up
        System.out.printf("%-7s %-8s %12s %9s %9s %9s%n", "shards", "threads", "ops/sec", "p50 us", "p95 us", "p99 us");
        for (int threads : new int[]{1, 4, 8, 16}) {
            for (int shards : new int[]{1, 32}) run(shards, threads, true);
        }
    }

    private static void run(int shards, int threads, boolean print) throws Exception {
        CommandHandler db = new CommandHandler(new StorageEngine(shards));
        String[] keys = new String[KEYS];
        for (int i = 0; i < KEYS; i++) {
            keys[i] = "key:" + i;
            db.execute(List.of("SET", keys[i], "value"));
        }
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<long[]>> results = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            results.add(pool.submit(() -> {
                long[] latency = new long[OPS_PER_THREAD];
                ThreadLocalRandom random = ThreadLocalRandom.current();
                go.await();
                for (int i = 0; i < OPS_PER_THREAD; i++) {
                    String key = keys[random.nextInt(KEYS)];
                    List<String> cmd = random.nextInt(10) < 8 ? List.of("GET", key) : List.of("SET", key, "v");
                    long start = System.nanoTime();
                    db.execute(cmd);
                    latency[i] = System.nanoTime() - start;
                }
                return latency;
            }));
        }
        long start = System.nanoTime();
        go.countDown();
        long[] all = new long[threads * OPS_PER_THREAD];
        int n = 0;
        for (Future<long[]> f : results) {
            long[] part = f.get();
            System.arraycopy(part, 0, all, n, part.length);
            n += part.length;
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        pool.shutdown();
        if (!print) return;
        Arrays.sort(all);
        System.out.printf("%-7d %-8d %12.0f %9.2f %9.2f %9.2f%n", shards, threads, n / seconds,
                all[n / 2] / 1e3, all[(int) (n * 0.95)] / 1e3, all[(int) (n * 0.99)] / 1e3);
    }
}
