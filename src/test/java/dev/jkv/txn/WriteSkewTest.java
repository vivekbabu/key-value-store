package dev.jkv.txn;

import dev.jkv.Jkv;
import dev.jkv.api.IsolationLevel;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.KvException;
import dev.jkv.api.Txn;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Demonstrates the classic Write Skew anomaly under Snapshot Isolation (SI)
 * and its prevention under Serializable Snapshot Isolation (SSI) via Cahill's algorithm.
 *
 * <p>Scenario: Bank account balance with invariant: balance(X) + balance(Y) >= 0.</p>
 * <p>Initial state: X = 100, Y = 100 (Total = 200).</p>
 * <p>T1 wants to withdraw 150 from X (checks X+Y >= 150 -> ok, sets X = -50).</p>
 * <p>T2 concurrently wants to withdraw 150 from Y (checks X+Y >= 150 -> ok, sets Y = -50).</p>
 */
public class WriteSkewTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] longToBytes(long v) {
        return ByteBuffer.allocate(Long.BYTES).putLong(v).array();
    }

    private static long bytesToLong(byte[] bytes) {
        return ByteBuffer.wrap(bytes).getLong();
    }

    @Test
    @DisplayName("Write Skew anomaly occurs under Snapshot Isolation (SI)")
    void testWriteSkewPermittedUnderSnapshotIsolation() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            // Initial state: X=100, Y=100 (Invariant: X + Y >= 0)
            kv.set(b("X"), longToBytes(100L));
            kv.set(b("Y"), longToBytes(100L));

            // T1 begins under SNAPSHOT isolation
            Txn t1 = kv.begin(IsolationLevel.SNAPSHOT);
            long x1 = bytesToLong(t1.get(b("X")).orElseThrow());
            long y1 = bytesToLong(t1.get(b("Y")).orElseThrow());
            // T1 checks invariant: 100 + 100 >= 150 -> passes, withdraws 150 from X
            t1.set(b("X"), longToBytes(x1 - 150L)); // X becomes -50

            // T2 begins concurrently under SNAPSHOT isolation
            Txn t2 = kv.begin(IsolationLevel.SNAPSHOT);
            long x2 = bytesToLong(t2.get(b("X")).orElseThrow());
            long y2 = bytesToLong(t2.get(b("Y")).orElseThrow());
            // T2 checks invariant: 100 + 100 >= 150 -> passes, withdraws 150 from Y
            t2.set(b("Y"), longToBytes(y2 - 150L)); // Y becomes -50

            // Both transactions commit without write conflict because their write sets are disjoint!
            // (T1 wrote X, T2 wrote Y)
            t1.commit();
            t2.commit();

            // Check resulting state:
            long finalX = bytesToLong(kv.get(b("X")).orElseThrow());
            long finalY = bytesToLong(kv.get(b("Y")).orElseThrow());
            long total = finalX + finalY;

            // Invariant X + Y >= 0 is VIOLATED under SI (Total = -100)
            assertThat(finalX).isEqualTo(-50L);
            assertThat(finalY).isEqualTo(-50L);
            assertThat(total).isEqualTo(-100L);
            assertThat(total).isLessThan(0L);
        }
    }

    @Test
    @DisplayName("Write Skew anomaly is PREVENTED under Serializable Snapshot Isolation (SSI)")
    void testWriteSkewPreventedUnderSerializableSnapshotIsolation() {
        try (Kv kv = Jkv.open(JkvOptions.inMemory())) {
            // Initial state: X=100, Y=100 (Invariant: X + Y >= 0)
            kv.set(b("X"), longToBytes(100L));
            kv.set(b("Y"), longToBytes(100L));

            // T1 begins under SERIALIZABLE (SSI)
            Txn t1 = kv.begin(IsolationLevel.SERIALIZABLE);
            long x1 = bytesToLong(t1.get(b("X")).orElseThrow());
            long y1 = bytesToLong(t1.get(b("Y")).orElseThrow());
            t1.set(b("X"), longToBytes(x1 - 150L));

            // T2 begins concurrently under SERIALIZABLE (SSI)
            Txn t2 = kv.begin(IsolationLevel.SERIALIZABLE);
            long x2 = bytesToLong(t2.get(b("X")).orElseThrow());
            long y2 = bytesToLong(t2.get(b("Y")).orElseThrow());
            t2.set(b("Y"), longToBytes(y2 - 150L));

            // T1 commits first
            t1.commit();

            // T2 commit MUST fail under SSI because dangerous rw-antidependency cycle is detected!
            assertThatThrownBy(t2::commit)
                    .isInstanceOf(KvException.Conflict.class);

            t2.close();

            // Verify invariant is preserved in the store
            long finalX = bytesToLong(kv.get(b("X")).orElseThrow());
            long finalY = bytesToLong(kv.get(b("Y")).orElseThrow());
            long total = finalX + finalY;

            assertThat(finalX).isEqualTo(-50L);
            assertThat(finalY).isEqualTo(100L);
            assertThat(total).isEqualTo(50L);
            assertThat(total).isGreaterThanOrEqualTo(0L); // Invariant HOLDS!
        }
    }
}
