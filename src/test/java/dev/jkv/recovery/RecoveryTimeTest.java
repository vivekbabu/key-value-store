package dev.jkv.recovery;

import dev.jkv.Jkv;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.SyncPolicy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

public class RecoveryTimeTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Startup time scales with post-checkpoint WAL bytes, not total historical writes (§11.5)")
    void testRecoveryTimeScalesWithPostCheckpointWal(@TempDir Path dir1, @TempDir Path dir2) {
        // Workload 1: Small history (500 writes), checkpoint, 50 post-checkpoint writes
        JkvOptions opt1 = JkvOptions.builder().dataDir(dir1).syncPolicy(SyncPolicy.OS_BUFFER).build();
        try (Kv kv = Jkv.open(opt1)) {
            for (int i = 0; i < 500; i++) {
                kv.set(b("k_" + i), b("val_" + i));
            }
            kv.checkpoint();
            for (int i = 0; i < 50; i++) {
                kv.set(b("post_k_" + i), b("post_val_" + i));
            }
        }

        // Workload 2: 10x larger history (5,000 writes), checkpoint, 50 post-checkpoint writes
        JkvOptions opt2 = JkvOptions.builder().dataDir(dir2).syncPolicy(SyncPolicy.OS_BUFFER).build();
        try (Kv kv = Jkv.open(opt2)) {
            for (int i = 0; i < 5000; i++) {
                kv.set(b("k_" + i), b("val_" + i));
            }
            kv.checkpoint();
            for (int i = 0; i < 50; i++) {
                kv.set(b("post_k_" + i), b("post_val_" + i));
            }
        }

        // Measure recovery time for Workload 1
        long start1 = System.nanoTime();
        try (Kv kv = Jkv.open(opt1)) {
            assertThat(kv.get(b("post_k_0"))).isPresent();
        }
        long duration1 = System.nanoTime() - start1;

        // Measure recovery time for Workload 2 (10x total history)
        long start2 = System.nanoTime();
        try (Kv kv = Jkv.open(opt2)) {
            assertThat(kv.get(b("post_k_0"))).isPresent();
        }
        long duration2 = System.nanoTime() - start2;

        // Both only have 50 log records to replay after checkpoint, so recovery durations are comparable
        // We assert that duration2 does not take 10x longer (e.g. bounded within 5x margin of variation)
        long duration1Ms = duration1 / 1_000_000;
        long duration2Ms = duration2 / 1_000_000;

        assertThat(duration2Ms).isLessThanOrEqualTo(Math.max(duration1Ms * 5 + 50, 500L));
    }
}
