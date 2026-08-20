package dev.jkv.wal;

import dev.jkv.api.KvException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class WalRecordTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Round-trip serialization and deserialization for all WAL record types")
    void testRecordTypeRoundTrips() {
        long lsn = Lsn.of(1, 100);

        // 1. BEGIN
        WalRecord begin = WalRecord.createBegin(lsn, 10L, Lsn.NULL_LSN, 50L);
        WalRecord readBegin = WalRecord.readFrom(ByteBuffer.wrap(begin.toByteArray()));
        assertThat(readBegin).isNotNull();
        assertThat(readBegin.type()).isEqualTo(RecordType.BEGIN);
        assertThat(readBegin.txnId()).isEqualTo(10L);

        // 2. UPDATE (insert)
        WalRecord updateInsert = WalRecord.createUpdate(lsn, 10L, Lsn.NULL_LSN, b("key1"), null, b("val1"));
        WalRecord readInsert = WalRecord.readFrom(ByteBuffer.wrap(updateInsert.toByteArray()));
        assertThat(readInsert.type()).isEqualTo(RecordType.UPDATE);
        var insertPayload = readInsert.parseUpdatePayload();
        assertThat(insertPayload.key()).containsExactly(b("key1"));
        assertThat(insertPayload.beforeImage()).isNull();
        assertThat(insertPayload.afterImage()).containsExactly(b("val1"));

        // 3. UPDATE (modify with before-image)
        WalRecord updateMod = WalRecord.createUpdate(lsn, 10L, lsn - 50, b("key1"), b("oldVal"), b("newVal"));
        WalRecord readMod = WalRecord.readFrom(ByteBuffer.wrap(updateMod.toByteArray()));
        var modPayload = readMod.parseUpdatePayload();
        assertThat(modPayload.key()).containsExactly(b("key1"));
        assertThat(modPayload.beforeImage()).containsExactly(b("oldVal"));
        assertThat(modPayload.afterImage()).containsExactly(b("newVal"));

        // 4. UPDATE (tombstone delete: after-image == null)
        WalRecord updateDel = WalRecord.createUpdate(lsn, 10L, lsn - 50, b("key1"), b("val1"), null);
        WalRecord readDel = WalRecord.readFrom(ByteBuffer.wrap(updateDel.toByteArray()));
        var delPayload = readDel.parseUpdatePayload();
        assertThat(delPayload.key()).containsExactly(b("key1"));
        assertThat(delPayload.beforeImage()).containsExactly(b("val1"));
        assertThat(delPayload.afterImage()).isNull();

        // 5. COMMIT
        WalRecord commit = WalRecord.createCommit(lsn, 10L, lsn - 20, 105L);
        WalRecord readCommit = WalRecord.readFrom(ByteBuffer.wrap(commit.toByteArray()));
        assertThat(readCommit.type()).isEqualTo(RecordType.COMMIT);
        assertThat(readCommit.parseCommitPayload()).isEqualTo(105L);

        // 6. ABORT
        WalRecord abort = WalRecord.createAbort(lsn, 10L, lsn - 20);
        WalRecord readAbort = WalRecord.readFrom(ByteBuffer.wrap(abort.toByteArray()));
        assertThat(readAbort.type()).isEqualTo(RecordType.ABORT);

        // 7. CLR
        WalRecord clr = WalRecord.createClr(lsn, 10L, lsn - 20, 42L, b("key1"), b("undoneVal"));
        WalRecord readClr = WalRecord.readFrom(ByteBuffer.wrap(clr.toByteArray()));
        assertThat(readClr.type()).isEqualTo(RecordType.CLR);
        var clrPayload = readClr.parseClrPayload();
        assertThat(clrPayload.undoNextLsn()).isEqualTo(42L);
        assertThat(clrPayload.key()).containsExactly(b("key1"));
        assertThat(clrPayload.redoImage()).containsExactly(b("undoneVal"));

        // 8. CHECKPOINT_BEGIN
        List<WalRecord.ActiveTxnInfo> txns = List.of(
                new WalRecord.ActiveTxnInfo(1L, 100L, 500L, 600L),
                new WalRecord.ActiveTxnInfo(2L, 105L, 550L, 650L)
        );
        WalRecord cpBegin = WalRecord.createCheckpointBegin(lsn, 100L, txns);
        WalRecord readCpBegin = WalRecord.readFrom(ByteBuffer.wrap(cpBegin.toByteArray()));
        assertThat(readCpBegin.type()).isEqualTo(RecordType.CHECKPOINT_BEGIN);
        var cpBeginPayload = readCpBegin.parseCheckpointBeginPayload();
        assertThat(cpBeginPayload.watermark()).isEqualTo(100L);
        assertThat(cpBeginPayload.activeTxns()).hasSize(2);
        assertThat(cpBeginPayload.activeTxns().get(0).txnId()).isEqualTo(1L);

        // 9. CHECKPOINT_END
        WalRecord cpEnd = WalRecord.createCheckpointEnd(lsn, 888L);
        WalRecord readCpEnd = WalRecord.readFrom(ByteBuffer.wrap(cpEnd.toByteArray()));
        assertThat(readCpEnd.type()).isEqualTo(RecordType.CHECKPOINT_END);
        assertThat(readCpEnd.parseCheckpointEndPayload()).isEqualTo(888L);

        // 10. SEGMENT_HEADER
        WalRecord segHdr = WalRecord.createSegmentHeader(lsn, 2L, 9999L);
        WalRecord readSegHdr = WalRecord.readFrom(ByteBuffer.wrap(segHdr.toByteArray()));
        assertThat(readSegHdr.type()).isEqualTo(RecordType.SEGMENT_HEADER);
        var segPayload = readSegHdr.parseSegmentHeaderPayload();
        assertThat(segPayload.magic()).isEqualTo(WalRecord.SEGMENT_HEADER_MAGIC);
        assertThat(segPayload.segmentNumber()).isEqualTo(2L);
    }

    @Test
    @DisplayName("CRC32C verification catches bit flips in header or payload")
    void testCrcBitFlipDetection() {
        WalRecord record = WalRecord.createUpdate(Lsn.of(1, 100), 1L, Lsn.NULL_LSN, b("k"), null, b("v"));
        byte[] bytes = record.toByteArray();

        // Flip a byte in the payload
        bytes[35] = (byte) (bytes[35] ^ 0xFF);

        assertThatThrownBy(() -> WalRecord.readFrom(ByteBuffer.wrap(bytes)))
                .isInstanceOf(KvException.CorruptLog.class)
                .hasMessageContaining("CRC32C mismatch");
    }

    @Test
    @DisplayName("Handles zero-length and large payloads")
    void testZeroAndLargePayloads() {
        // Zero-length value
        WalRecord zeroVal = WalRecord.createUpdate(Lsn.of(1, 0), 1L, Lsn.NULL_LSN, b("k"), null, new byte[0]);
        WalRecord readZero = WalRecord.readFrom(ByteBuffer.wrap(zeroVal.toByteArray()));
        assertThat(readZero.parseUpdatePayload().afterImage()).isEmpty();

        // 1 MiB value
        byte[] largeVal = new byte[1024 * 1024];
        largeVal[500] = 42;
        WalRecord largeRec = WalRecord.createUpdate(Lsn.of(1, 0), 1L, Lsn.NULL_LSN, b("k"), null, largeVal);
        WalRecord readLarge = WalRecord.readFrom(ByteBuffer.wrap(largeRec.toByteArray()));
        assertThat(readLarge.parseUpdatePayload().afterImage()).isEqualTo(largeVal);
    }
}
