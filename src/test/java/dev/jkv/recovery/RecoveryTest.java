package dev.jkv.recovery;

import dev.jkv.Jkv;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.Txn;
import dev.jkv.store.KeySlice;
import dev.jkv.store.Version;
import dev.jkv.wal.Lsn;
import dev.jkv.wal.WalRecord;
import dev.jkv.wal.WalWriter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

public class RecoveryTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String s(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Example D (§16): Durability across restarts - committed transaction survives crash")
    void testCommittedTxnDurabilityAfterCrash(@TempDir Path tempDir) {
        JkvOptions options = JkvOptions.builder().dataDir(tempDir).build();

        // 1. Initial process writes and commits
        try (Kv kv = Jkv.open(options)) {
            try (Txn t = kv.begin()) {
                t.set(b("k"), b("v"));
                t.commit();
            }
        }

        // 2. Reopen store and assert write is present
        try (Jkv kv = Jkv.open(options)) {
            Optional<byte[]> val = kv.get(b("k"));
            assertThat(val).map(RecoveryTest::s).hasValue("v");

            RecoveryManager.RecoveryStats stats = kv.getRecoveryStats();
            assertThat(stats).isNotNull();
            assertThat(stats.loserTxnCount()).isEqualTo(0);
            assertThat(stats.undoRecordsApplied()).isEqualTo(0);
        }
    }

    @Test
    @DisplayName("Example E (§16): ARIES Recovery discards loser transaction and undoes uncommitted writes")
    void testLoserTransactionUndoneOnRecovery(@TempDir Path tempDir) throws IOException {
        JkvOptions options = JkvOptions.builder().dataDir(tempDir).build();

        // Step 1: T1 commits "committed"
        try (Kv kv = Jkv.open(options)) {
            try (Txn t1 = kv.begin()) {
                t1.set(b("k"), b("committed"));
                t1.commit();
            }
        }

        // Step 2: Simulate crash while T2 is in-flight by appending T2's UPDATE directly to WAL without COMMIT
        try (WalWriter writer = new WalWriter(tempDir, options)) {
            long lsn = writer.appendRecord(l ->
                    WalRecord.createUpdate(l, 2L, Lsn.NULL_LSN, b("k"), b("committed"), b("in-flight")));
            writer.forceFsync();
        }

        // Step 3: Reopen store -> Recovery executes Analysis, Redo, Undo
        try (Jkv kv = Jkv.open(options)) {
            Optional<byte[]> val = kv.get(b("k"));
            assertThat(val).map(RecoveryTest::s).hasValue("committed");

            RecoveryManager.RecoveryStats stats = kv.getRecoveryStats();
            assertThat(stats).isNotNull();
            assertThat(stats.loserTxnCount()).isEqualTo(1);
            assertThat(stats.undoRecordsApplied()).isGreaterThanOrEqualTo(1);

            // Exactly one live version survives in the chain
            List<Version> versions = kv.getMemStore().get(KeySlice.of(b("k"))).dump();
            assertThat(versions).isNotEmpty();
            assertThat(versions.get(0).getValue()).containsExactly(b("committed"));
        }
    }

    @Test
    @DisplayName("Recovery is idempotent: reopening the store twice yields identical state")
    void testRecoveryIdempotence(@TempDir Path tempDir) {
        JkvOptions options = JkvOptions.builder().dataDir(tempDir).build();

        try (Kv kv = Jkv.open(options)) {
            kv.set(b("a"), b("1"));
            kv.set(b("b"), b("2"));
            kv.set(b("c"), b("3"));
        }

        // First reopen
        try (Kv kv1 = Jkv.open(options)) {
            assertThat(kv1.get(b("a"))).map(RecoveryTest::s).hasValue("1");
            assertThat(kv1.get(b("b"))).map(RecoveryTest::s).hasValue("2");
            assertThat(kv1.get(b("c"))).map(RecoveryTest::s).hasValue("3");
        }

        // Second reopen
        try (Kv kv2 = Jkv.open(options)) {
            assertThat(kv2.get(b("a"))).map(RecoveryTest::s).hasValue("1");
            assertThat(kv2.get(b("b"))).map(RecoveryTest::s).hasValue("2");
            assertThat(kv2.get(b("c"))).map(RecoveryTest::s).hasValue("3");
        }
    }

    @Test
    @DisplayName("Fuzzy checkpoint truncates WAL and restores state seamlessly")
    void testCheckpointAndRecovery(@TempDir Path tempDir) {
        JkvOptions options = JkvOptions.builder().dataDir(tempDir).build();

        try (Kv kv = Jkv.open(options)) {
            for (int i = 0; i < 50; i++) {
                kv.set(b("key_" + i), b("val_" + i));
            }
            // Trigger checkpoint
            kv.checkpoint();

            // Additional writes after checkpoint
            kv.set(b("key_post_cp"), b("post_cp_value"));
        }

        // Reopen after checkpoint + post-checkpoint WAL
        try (Kv kv = Jkv.open(options)) {
            for (int i = 0; i < 50; i++) {
                assertThat(kv.get(b("key_" + i))).map(RecoveryTest::s).hasValue("val_" + i);
            }
            assertThat(kv.get(b("key_post_cp"))).map(RecoveryTest::s).hasValue("post_cp_value");
        }
    }
}
