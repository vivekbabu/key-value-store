package dev.jkv.bench;

import dev.jkv.Jkv;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.SyncPolicy;
import dev.jkv.api.Txn;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Performance benchmarking harness for jkv (§11.6).
 * Measures throughput, commit latency percentiles, sync policies, and recovery times.
 */
public final class BenchmarkRunner {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=========================================================================");
        System.out.println("                   jkv PERFORMANCE BENCHMARK SUITE                       ");
        System.out.println("=========================================================================");
        System.out.println("JVM Version:  " + System.getProperty("java.version") + " (" + System.getProperty("java.vendor") + ")");
        System.out.println("OS:           " + System.getProperty("os.name") + " " + System.getProperty("os.arch"));
        System.out.println("Max Heap:     " + (Runtime.getRuntime().maxMemory() / (1024 * 1024)) + " MB");
        System.out.println("Available Cores: " + Runtime.getRuntime().availableProcessors());
        System.out.println("=========================================================================\n");

        Path benchDir = Files.createTempDirectory("jkv_bench_");

        try {
            // 1. Single-Threaded Throughput
            benchmarkSingleThreadedThroughput(benchDir);

            // 2. Multi-threaded Commit Latency & Throughput across Sync Policies
            benchmarkMultiThreadedLatency(benchDir);

            // 3. Recovery Time vs WAL Size
            benchmarkRecoveryTime(benchDir);

            // 4. Memory per key estimation
            benchmarkMemoryPerKey();

        } finally {
            deleteRecursively(benchDir.toFile());
        }
    }

    private static void benchmarkSingleThreadedThroughput(Path root) {
        System.out.println("--- 1. Single-Threaded GET / SET Throughput (Warmup: 50,000 ops, Measure: 200,000 ops) ---");
        Path dir = root.resolve("st_bench");
        JkvOptions options = JkvOptions.builder().dataDir(dir).syncPolicy(SyncPolicy.OS_BUFFER).build();

        try (Kv kv = Jkv.open(options)) {
            // Warmup
            for (int i = 0; i < 50_000; i++) {
                kv.set(b("k_" + (i % 10_000)), b("v_" + i));
            }

            // Benchmark SET
            int setOps = 200_000;
            long startSet = System.nanoTime();
            for (int i = 0; i < setOps; i++) {
                kv.set(b("bench_k_" + i), b("bench_val_" + i));
            }
            long endSet = System.nanoTime();
            double setDurationSec = (endSet - startSet) / 1_000_000_000.0;
            double setThroughput = setOps / setDurationSec;
            System.out.printf("  SET Throughput (OS_BUFFER): %,.0f ops/sec (%.2f ms total)\n", setThroughput, setDurationSec * 1000);

            // Benchmark GET
            int getOps = 200_000;
            long startGet = System.nanoTime();
            for (int i = 0; i < getOps; i++) {
                kv.get(b("bench_k_" + (i % setOps)));
            }
            long endGet = System.nanoTime();
            double getDurationSec = (endGet - startGet) / 1_000_000_000.0;
            double getThroughput = getOps / getDurationSec;
            System.out.printf("  GET Throughput:             %,.0f ops/sec (%.2f ms total)\n\n", getThroughput, getDurationSec * 1000);
        }
    }

    private static void benchmarkMultiThreadedLatency(Path root) throws Exception {
        System.out.println("--- 2. Multi-Threaded Commit Latency & Throughput (1, 8, 64 threads across Sync Policies) ---");
        System.out.printf("%-12s | %-8s | %-12s | %-10s | %-10s | %-10s\n",
                "SyncPolicy", "Threads", "Throughput", "p50 (µs)", "p90 (µs)", "p99 (µs)");
        System.out.println("-------------+----------+--------------+------------+------------+------------");

        int[] threadCounts = {1, 8, 64};
        SyncPolicy[] policies = {SyncPolicy.NONE, SyncPolicy.OS_BUFFER, SyncPolicy.FSYNC};

        for (SyncPolicy policy : policies) {
            for (int threads : threadCounts) {
                Path dir = root.resolve("lat_" + policy + "_" + threads);
                JkvOptions options = JkvOptions.builder()
                        .dataDir(dir)
                        .syncPolicy(policy)
                        .groupCommitWindowMicros(500)
                        .build();

                try (Kv kv = Jkv.open(options)) {
                    int opsPerThread = (policy == SyncPolicy.FSYNC && threads == 64) ? 200 : (policy == SyncPolicy.FSYNC ? 500 : 2000);
                    int totalOps = threads * opsPerThread;

                    ExecutorService executor = Executors.newFixedThreadPool(threads);
                    ConcurrentLinkedQueue<Long> latenciesMicros = new ConcurrentLinkedQueue<>();
                    List<Callable<Void>> tasks = new ArrayList<>();

                    long startTime = System.nanoTime();
                    for (int t = 0; t < threads; t++) {
                        final int threadId = t;
                        tasks.add(() -> {
                            for (int i = 0; i < opsPerThread; i++) {
                                byte[] k = b("th_" + threadId + "_k_" + i);
                                byte[] v = b("val_" + i);
                                long t0 = System.nanoTime();
                                try (Txn txn = kv.begin()) {
                                    txn.set(k, v);
                                    txn.commit();
                                }
                                long t1 = System.nanoTime();
                                latenciesMicros.add((t1 - t0) / 1000);
                            }
                            return null;
                        });
                    }

                    List<Future<Void>> futures = executor.invokeAll(tasks);
                    for (Future<Void> f : futures) f.get();
                    long endTime = System.nanoTime();
                    executor.shutdown();

                    double totalSec = (endTime - startTime) / 1_000_000_000.0;
                    double throughput = totalOps / totalSec;

                    List<Long> sorted = new ArrayList<>(latenciesMicros);
                    Collections.sort(sorted);
                    long p50 = sorted.get((int) (sorted.size() * 0.50));
                    long p90 = sorted.get((int) (sorted.size() * 0.90));
                    long p99 = sorted.get((int) (sorted.size() * 0.99));

                    System.out.printf("%-12s | %-8d | %,8.0f op/s | %10d | %10d | %10d\n",
                            policy, threads, throughput, p50, p90, p99);
                }
            }
        }
        System.out.println();
    }

    private static void benchmarkRecoveryTime(Path root) {
        System.out.println("--- 3. Recovery Time vs Un-checkpointed WAL Size ---");
        int[] logCounts = {500, 2_500, 10_000};

        for (int count : logCounts) {
            Path dir = root.resolve("rec_" + count);
            JkvOptions options = JkvOptions.builder().dataDir(dir).syncPolicy(SyncPolicy.OS_BUFFER).build();

            // Populate WAL
            try (Kv kv = Jkv.open(options)) {
                for (int i = 0; i < count; i++) {
                    kv.set(b("rec_k_" + i), b("rec_val_" + i));
                }
            }

            // Measure Recovery
            long start = System.nanoTime();
            try (Kv kv = Jkv.open(options)) {
                kv.get(b("rec_k_0"));
            }
            long end = System.nanoTime();
            double durationMs = (end - start) / 1_000_000.0;
            System.out.printf("  Replaying %,6d WAL records: Recovery Time = %.2f ms\n", count, durationMs);
        }
        System.out.println();
    }

    private static void benchmarkMemoryPerKey() {
        System.out.println("--- 4. Memory Footprint Estimation ---");
        System.gc();
        long memBefore = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();

        int numKeys = 100_000;
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            for (int i = 0; i < numKeys; i++) {
                kv.set(b("k_" + i), b("v_" + i));
            }
            System.gc();
            long memAfter = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
            long usedBytes = memAfter - memBefore;
            double bytesPerKey = (double) usedBytes / numKeys;
            System.out.printf("  %,d keys indexed in ConcurrentSkipListMap + Version nodes: ~%.1f bytes / key\n\n",
                    numKeys, bytesPerKey);
        }
    }

    private static void deleteRecursively(File file) {
        if (file.isDirectory()) {
            File[] children = file.listFiles();
            if (children != null) {
                for (File child : children) deleteRecursively(child);
            }
        }
        file.delete();
    }
}
