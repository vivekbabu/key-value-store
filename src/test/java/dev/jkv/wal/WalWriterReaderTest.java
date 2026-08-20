package dev.jkv.wal;

import dev.jkv.api.JkvOptions;
import dev.jkv.api.SyncPolicy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class WalWriterReaderTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("WalWriter rolls segments when configured segment size is reached")
    void testSegmentRolling(@TempDir Path tempDir) throws IOException {
        // Small segment size to trigger rolls
        JkvOptions options = JkvOptions.builder()
                .dataDir(tempDir)
                .walSegmentBytes(512)
                .build();

        try (WalWriter writer = new WalWriter(tempDir, options)) {
            for (int i = 0; i < 20; i++) {
                final int idx = i;
                writer.appendRecord(lsn ->
                        WalRecord.createUpdate(lsn, idx, Lsn.NULL_LSN, b("key_" + idx), null, b("value_" + idx + "_padding_data_to_fill_segments")));
            }
            writer.sync(SyncPolicy.FSYNC);
            assertThat(writer.getCurrentSegmentNumber()).isGreaterThan(1);
        }

        // WalReader reads across all segment files sequentially
        try (WalReader reader = new WalReader(tempDir)) {
            List<WalRecord> all = reader.readAll();
            // Headers + 20 updates
            List<WalRecord> updates = all.stream().filter(r -> r.type() == RecordType.UPDATE).toList();
            assertThat(updates).hasSize(20);
            for (int i = 0; i < 20; i++) {
                assertThat(updates.get(i).txnId()).isEqualTo(i);
            }
        }
    }
}
