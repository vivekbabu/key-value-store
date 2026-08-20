package dev.jkv.gc;

import dev.jkv.Jkv;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.Txn;
import dev.jkv.store.KeySlice;
import dev.jkv.store.Version;
import dev.jkv.store.VersionChain;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

public class VersionGcTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String s(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Version GC prunes superseded versions older than watermark without corrupting active readers (§7)")
    void testVersionGcPruningSafety() {
        try (Jkv kv = Jkv.open(JkvOptions.inMemory())) {
            // Write version 1 at ts=1
            kv.set(b("key1"), b("v1"));

            // Long reader T_reader takes snapshot at ts=1
            Txn reader = kv.beginReadOnly();
            assertThat(reader.get(b("key1"))).map(VersionGcTest::s).hasValue("v1");

            // Subsequent writes create new versions
            kv.set(b("key1"), b("v2")); // ts=2
            kv.set(b("key1"), b("v3")); // ts=3
            kv.set(b("key1"), b("v4")); // ts=4

            // Current watermark is pinned to ts=1 because reader is active
            long reclaimedWithReaderActive = kv.runGc();
            // Since watermark=1, v1 must NOT be pruned (reader still needs it)
            assertThat(reclaimedWithReaderActive).isEqualTo(0);
            assertThat(reader.get(b("key1"))).map(VersionGcTest::s).hasValue("v1");

            // Reader closes; watermark advances to ts=4
            reader.close();

            // Run GC again: v1 and v2 and v3 (whose endTs <= 4) can now be safely pruned, retaining only v4
            long reclaimedAfterClose = kv.runGc();
            assertThat(reclaimedAfterClose).isGreaterThanOrEqualTo(2);

            VersionChain chain = kv.getMemStore().get(KeySlice.of(b("key1")));
            List<Version> remainingVersions = chain.dump();
            assertThat(remainingVersions).hasSize(1);
            assertThat(remainingVersions.get(0).getValue()).containsExactly(b("v4"));
        }
    }

    @Test
    @DisplayName("GC safely reclaims fully tombstoned chains from the index (§7)")
    void testFullyTombstonedChainReclamation() {
        try (Jkv kv = Jkv.open(JkvOptions.inMemory())) {
            kv.set(b("temp_key"), b("temp_val"));
            assertThat(kv.getMemStore().keyCount()).isEqualTo(1);

            // Delete key (inserts tombstone)
            kv.delete(b("temp_key"));

            // Run GC when no transactions are active
            kv.runGc();

            // Key should be cleanly removed from the skip list index
            assertThat(kv.getMemStore().keyCount()).isEqualTo(0);
            assertThat(kv.get(b("temp_key"))).isEmpty();
        }
    }

    @Test
    @DisplayName("Oldest active snapshot age metric reflects long-running transactions")
    void testOldestActiveSnapshotAgeMetric() throws InterruptedException {
        try (Jkv kv = Jkv.open(JkvOptions.inMemory())) {
            assertThat(kv.stats().oldestActiveSnapshotAgeMillis()).isEqualTo(0L);

            Txn longTxn = kv.begin();
            Thread.sleep(50);

            assertThat(kv.stats().oldestActiveSnapshotAgeMillis()).isGreaterThanOrEqualTo(40L);

            longTxn.close();
            assertThat(kv.stats().oldestActiveSnapshotAgeMillis()).isEqualTo(0L);
        }
    }
}
