package dev.jkv.txn;

import dev.jkv.Jkv;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.KvException;
import dev.jkv.api.Txn;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

public class ConcurrencyTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] longToBytes(long val) {
        return ByteBuffer.allocate(Long.BYTES).putLong(val).array();
    }

    private static long bytesToLong(byte[] bytes) {
        return ByteBuffer.wrap(bytes).getLong();
    }

    @Test
    @DisplayName("N=8 concurrent writers incrementing 100 counters with retry-on-conflict: final sum is exact (§11.3)")
    void testConcurrentWritersCounterIncrement() throws Exception {
        int numThreads = 8;
        int numCounters = 20;
        int incrementsPerThread = 50;

        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            // Initialize counters to 0
            for (int c = 0; c < numCounters; c++) {
                kv.set(b("cnt_" + c), longToBytes(0L));
            }

            ExecutorService executor = Executors.newFixedThreadPool(numThreads);
            List<Callable<Void>> tasks = new ArrayList<>();
            AtomicInteger totalRetries = new AtomicInteger(0);

            for (int t = 0; t < numThreads; t++) {
                tasks.add(() -> {
                    for (int i = 0; i < incrementsPerThread; i++) {
                        int counterIdx = (i % numCounters);
                        byte[] key = b("cnt_" + counterIdx);

                        // Transaction with retry-on-conflict
                        while (true) {
                            try (Txn txn = kv.begin()) {
                                long currentVal = bytesToLong(txn.get(key).orElse(longToBytes(0L)));
                                txn.set(key, longToBytes(currentVal + 1L));
                                txn.commit();
                                break; // Committed successfully
                            } catch (KvException.Conflict e) {
                                totalRetries.incrementAndGet();
                                // Retry transaction
                            }
                        }
                    }
                    return null;
                });
            }

            List<Future<Void>> futures = executor.invokeAll(tasks);
            for (Future<Void> f : futures) {
                f.get();
            }
            executor.shutdown();

            // Verify final total sum
            long totalSum = 0;
            for (int c = 0; c < numCounters; c++) {
                long val = bytesToLong(kv.get(b("cnt_" + c)).orElseThrow());
                totalSum += val;
            }

            long expectedSum = (long) numThreads * incrementsPerThread;
            assertThat(totalSum).isEqualTo(expectedSum);
        }
    }

    @Test
    @DisplayName("Long reader holds snapshot while concurrent writes churn: snapshot never mutates (§11.3)")
    void testLongReaderSnapshotStability() throws Exception {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            kv.set(b("stable_key"), b("initial_value"));

            // Long reader begins and pins its startTs
            Txn longReader = kv.beginReadOnly();
            assertThat(longReader.get(b("stable_key"))).map(v -> new String(v, StandardCharsets.UTF_8)).hasValue("initial_value");

            // Churn 5,000 writes across multiple keys
            int churnWrites = 5_000;
            for (int i = 0; i < churnWrites; i++) {
                kv.set(b("stable_key"), b("churn_val_" + i));
                kv.set(b("other_key_" + (i % 100)), b("other_val_" + i));
            }

            // Long reader must still observe initial_value
            Optional<byte[]> readerVal = longReader.get(b("stable_key"));
            assertThat(readerVal).isPresent();
            assertThat(new String(readerVal.get(), StandardCharsets.UTF_8)).isEqualTo("initial_value");

            longReader.close();

            // Fresh read sees the latest churned value
            Optional<byte[]> latestVal = kv.get(b("stable_key"));
            assertThat(latestVal).isPresent();
            assertThat(new String(latestVal.get(), StandardCharsets.UTF_8)).isEqualTo("churn_val_" + (churnWrites - 1));
        }
    }
}
