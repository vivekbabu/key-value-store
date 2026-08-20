package dev.jkv.wal;

import dev.jkv.api.JkvOptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class TornWriteTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("WalReader cleanly handles torn writes when last record is truncated at every byte offset")
    void testTornWriteTruncationAtEveryByteOffset(@TempDir Path tempDir) throws IOException {
        JkvOptions options = JkvOptions.builder().dataDir(tempDir).build();

        // 1. Write a sequence of 3 complete transactions
        try (WalWriter writer = new WalWriter(tempDir, options)) {
            writer.appendRecord(lsn -> WalRecord.createUpdate(lsn, 1L, Lsn.NULL_LSN, b("k1"), null, b("v1")));
            writer.appendRecord(lsn -> WalRecord.createCommit(lsn, 1L, Lsn.NULL_LSN, 10L));

            writer.appendRecord(lsn -> WalRecord.createUpdate(lsn, 2L, Lsn.NULL_LSN, b("k2"), null, b("v2")));
            writer.appendRecord(lsn -> WalRecord.createCommit(lsn, 2L, Lsn.NULL_LSN, 20L));

            writer.forceFsync();
        }

        Path seg1 = tempDir.resolve("wal").resolve(Lsn.segmentFileName(1));
        long baseSize = Files.size(seg1);

        // 2. Append a 4th record that will be subjected to partial torn writes
        long lastRecordLsn;
        int lastRecordTotalSize;
        try (WalWriter writer = new WalWriter(tempDir, options)) {
            lastRecordLsn = writer.appendRecord(lsn ->
                    WalRecord.createUpdate(lsn, 3L, Lsn.NULL_LSN, b("k3_long_key"), null, b("v3_long_value_for_torn_write_test")));
            writer.forceFsync();
        }

        long fullSize = Files.size(seg1);
        lastRecordTotalSize = (int) (fullSize - baseSize);
        assertThat(lastRecordTotalSize).isGreaterThan(WalRecord.HEADER_SIZE + WalRecord.CRC_SIZE);

        // 3. For EVERY byte offset from 1 to lastRecordTotalSize - 1, truncate the file and assert clean read
        for (int cut = 0; cut < lastRecordTotalSize; cut++) {
            long truncateSize = baseSize + cut;

            // Truncate file to simulate crash mid-write
            try (FileChannel fc = FileChannel.open(seg1, StandardOpenOption.WRITE)) {
                fc.truncate(truncateSize);
                fc.force(false);
            }

            // WalReader must cleanly read the first 2 transactions (plus SEGMENT_HEADER) without crashing or erroring
            try (WalReader reader = new WalReader(tempDir)) {
                List<WalRecord> records = reader.readAll();
                // 1 SEGMENT_HEADER + (UPDATE, COMMIT) * 2 = 5 records
                assertThat(records).hasSize(5);
                assertThat(records.get(1).type()).isEqualTo(RecordType.UPDATE);
                assertThat(records.get(2).type()).isEqualTo(RecordType.COMMIT);
                assertThat(records.get(3).type()).isEqualTo(RecordType.UPDATE);
                assertThat(records.get(4).type()).isEqualTo(RecordType.COMMIT);
            }
        }
    }
}
