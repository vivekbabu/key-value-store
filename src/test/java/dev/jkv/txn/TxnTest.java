package dev.jkv.txn;

import dev.jkv.Jkv;
import dev.jkv.api.Entry;
import dev.jkv.api.IsolationLevel;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.KvException;
import dev.jkv.api.Txn;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TxnTest {

    private static byte[] b(String str) {
        return str.getBytes(StandardCharsets.UTF_8);
    }

    private static String s(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Auto-commit operations execute single-statement transactions")
    void testAutoCommitOperations() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            assertThat(kv.get(b("k1"))).isEmpty();
            assertThat(kv.exists(b("k1"))).isFalse();

            kv.set(b("k1"), b("v1"));
            assertThat(kv.get(b("k1"))).map(TxnTest::s).hasValue("v1");
            assertThat(kv.exists(b("k1"))).isTrue();

            boolean deleted = kv.delete(b("k1"));
            assertThat(deleted).isTrue();
            assertThat(kv.get(b("k1"))).isEmpty();
            assertThat(kv.exists(b("k1"))).isFalse();

            // Deleting a non-existent key returns false
            boolean deletedAgain = kv.delete(b("k1"));
            assertThat(deletedAgain).isFalse();
        }
    }

    @Test
    @DisplayName("Read-your-own-writes inside an open transaction")
    void testReadYourOwnWrites() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            kv.set(b("k1"), b("initial"));

            try (Txn t = kv.begin()) {
                assertThat(t.get(b("k1"))).map(TxnTest::s).hasValue("initial");

                // Update within txn
                t.set(b("k1"), b("updated"));
                assertThat(t.get(b("k1"))).map(TxnTest::s).hasValue("updated");

                // Insert new key within txn
                t.set(b("k2"), b("v2"));
                assertThat(t.get(b("k2"))).map(TxnTest::s).hasValue("v2");
                assertThat(t.exists(b("k2"))).isTrue();

                // Delete k1 within txn
                boolean del = t.delete(b("k1"));
                assertThat(del).isTrue();
                assertThat(t.get(b("k1"))).isEmpty();
                assertThat(t.exists(b("k1"))).isFalse();

                // Outside readers still see initial state until commit
                assertThat(kv.get(b("k1"))).map(TxnTest::s).hasValue("initial");
                assertThat(kv.get(b("k2"))).isEmpty();

                t.commit();
            }

            // Post-commit, store reflects committed writes
            assertThat(kv.get(b("k1"))).isEmpty();
            assertThat(kv.get(b("k2"))).map(TxnTest::s).hasValue("v2");
        }
    }

    @Test
    @DisplayName("Snapshot isolation provides repeatable reads")
    void testSnapshotIsolationRepeatableRead() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            kv.set(b("k1"), b("v1"));

            Txn tReader = kv.begin();
            assertThat(tReader.get(b("k1"))).map(TxnTest::s).hasValue("v1");

            // Concurrent transaction mutates k1 and commits
            try (Txn tWriter = kv.begin()) {
                tWriter.set(b("k1"), b("v2"));
                tWriter.commit();
            }

            // tReader snapshot is pinned to its startTs, so it still sees "v1"
            assertThat(tReader.get(b("k1"))).map(TxnTest::s).hasValue("v1");
            tReader.close();

            // A new transaction sees the updated "v2"
            try (Txn tNew = kv.begin()) {
                assertThat(tNew.get(b("k1"))).map(TxnTest::s).hasValue("v2");
            }
        }
    }

    @Test
    @DisplayName("First-committer-wins detects write conflict under Snapshot Isolation")
    void testFirstCommitterWins() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            kv.set(b("k1"), b("base"));

            Txn t1 = kv.begin();
            Txn t2 = kv.begin();

            t1.set(b("k1"), b("v1"));
            t2.set(b("k1"), b("v2"));

            // T1 commits successfully
            t1.commit();

            // T2 attempt to commit must fail with Conflict exception
            assertThatThrownBy(t2::commit)
                    .isInstanceOf(KvException.Conflict.class)
                    .satisfies(ex -> {
                        KvException.Conflict conflict = (KvException.Conflict) ex;
                        assertThat(conflict.getConflictingKey()).containsExactly(b("k1"));
                        assertThat(conflict.getWinnerCommitTs()).isGreaterThan(0L);
                    });

            t2.close();

            // Final value is T1's write
            assertThat(kv.get(b("k1"))).map(TxnTest::s).hasValue("v1");
        }
    }

    @Test
    @DisplayName("Rollback discards all uncommitted local writes")
    void testRollback() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            kv.set(b("k1"), b("v1"));

            try (Txn t = kv.begin()) {
                t.set(b("k1"), b("mutated"));
                t.set(b("k2"), b("newVal"));
                t.rollback();
            }

            assertThat(kv.get(b("k1"))).map(TxnTest::s).hasValue("v1");
            assertThat(kv.get(b("k2"))).isEmpty();
        }
    }

    @Test
    @DisplayName("Nested savepoints support arbitrary rollback and release")
    void testSavepoints() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            try (Txn t = kv.begin()) {
                t.set(b("a"), b("1"));
                t.savepoint("s1");

                t.set(b("a"), b("2"));
                t.set(b("b"), b("3"));
                t.savepoint("s2");

                t.set(b("a"), b("3"));
                t.set(b("c"), b("4"));

                // Rollback to s2 reverts changes after s2 (a=2, b=3, c is absent)
                t.rollbackTo("s2");
                assertThat(t.get(b("a"))).map(TxnTest::s).hasValue("2");
                assertThat(t.get(b("b"))).map(TxnTest::s).hasValue("3");
                assertThat(t.get(b("c"))).isEmpty();

                // Rollback to s1 reverts changes after s1 (a=1, b is absent)
                t.rollbackTo("s1");
                assertThat(t.get(b("a"))).map(TxnTest::s).hasValue("1");
                assertThat(t.get(b("b"))).isEmpty();

                // s2 was invalidated by rollbackTo(s1)
                assertThatThrownBy(() -> t.rollbackTo("s2"))
                        .isInstanceOf(IllegalArgumentException.class);

                t.commit();
            }

            assertThat(kv.get(b("a"))).map(TxnTest::s).hasValue("1");
            assertThat(kv.get(b("b"))).isEmpty();
        }
    }

    @Test
    @DisplayName("Enforces maxKeyBytes and maxValueBytes limits")
    void testSizeLimits() {
        JkvOptions customOptions = JkvOptions.builder()
                .inMemoryOnly(true)
                .maxKeyBytes(10)
                .maxValueBytes(20)
                .build();

        try (Kv kv = Jkv.open(customOptions)) {
            // Legal sizes
            kv.set(new byte[10], new byte[20]);

            // Exceed key limit
            assertThatThrownBy(() -> kv.set(new byte[11], new byte[5]))
                    .isInstanceOf(KvException.ValueTooLarge.class);

            // Exceed value limit
            assertThatThrownBy(() -> kv.set(new byte[5], new byte[21]))
                    .isInstanceOf(KvException.ValueTooLarge.class);
        }
    }

    @Test
    @DisplayName("Read-only transactions reject write operations")
    void testReadOnlyTxn() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            kv.set(b("k1"), b("v1"));

            try (Txn ro = kv.beginReadOnly()) {
                assertThat(ro.isReadOnly()).isTrue();
                assertThat(ro.get(b("k1"))).map(TxnTest::s).hasValue("v1");

                assertThatThrownBy(() -> ro.set(b("k1"), b("v2")))
                        .isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> ro.delete(b("k1")))
                        .isInstanceOf(IllegalStateException.class);
            }
        }
    }

    @Test
    @DisplayName("Range scan merges local uncommitted writes with snapshot")
    void testScanWithLocalWrites() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            kv.set(b("a"), b("1"));
            kv.set(b("b"), b("2"));
            kv.set(b("d"), b("4"));

            try (Txn t = kv.begin()) {
                t.set(b("b"), b("2_mod"));
                t.set(b("c"), b("3_new"));
                t.delete(b("d"));

                Iterator<Entry> scan = t.scan(b("a"), b("z"));
                List<Entry> entries = new ArrayList<>();
                while (scan.hasNext()) {
                    entries.add(scan.next());
                }

                assertThat(entries).hasSize(3);
                assertThat(s(entries.get(0).key())).isEqualTo("a");
                assertThat(s(entries.get(0).value())).isEqualTo("1");

                assertThat(s(entries.get(1).key())).isEqualTo("b");
                assertThat(s(entries.get(1).value())).isEqualTo("2_mod");

                assertThat(s(entries.get(2).key())).isEqualTo("c");
                assertThat(s(entries.get(2).value())).isEqualTo("3_new");
            }
        }
    }
}
