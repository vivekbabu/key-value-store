package dev.jkv.recovery;

import dev.jkv.api.KvException;
import dev.jkv.store.KeySlice;
import dev.jkv.store.MemStore;
import dev.jkv.store.Version;
import dev.jkv.store.VersionChain;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32C;

/**
 * Binary format and disk serializer/deserializer for database snapshot files (§5.4).
 *
 * <p>Snapshot File Format:</p>
 * <pre>
 * Offset  Size  Field         Notes
 * 0       4     magic         0x4A4B5653 ("JKVS")
 * 4       1     version       Snapshot format version (1)
 * 5       8     snapshotLsn   LSN of CHECKPOINT_BEGIN
 * 13      8     watermark     Watermark at checkpoint time
 * 21      4     keyCount      Number of serialized key entries
 * 25      ...   entries       Sequential key entries
 * [end]   4     crc32c        CRC32C checksum covering entire file up to CRC field
 * </pre>
 *
 * <p>Entry layout: keyLen(4) + key + beginTs(8) + valLen(4, -1 for tombstone) + [val]</p>
 */
public final class SnapshotFile {

    public static final int MAGIC = 0x4A4B5653; // "JKVS"
    public static final byte FORMAT_VERSION = 1;

    public record SnapshotEntry(byte[] key, long beginTs, byte[] value) {}

    public record SnapshotData(long snapshotLsn, long watermark, List<SnapshotEntry> entries) {}

    private SnapshotFile() {}

    /**
     * Atomically writes a snapshot file to {@code snap/<lsn>.snap} using a temporary file.
     */
    public static void writeSnapshot(Path snapDir, long snapshotLsn, long watermark, MemStore memStore) throws IOException {
        Files.createDirectories(snapDir);
        Path tmpFile = snapDir.resolve(String.format("%016d.snap.tmp", snapshotLsn));
        Path finalFile = snapDir.resolve(String.format("%016d.snap", snapshotLsn));

        List<SnapshotEntry> entriesToSerialize = new ArrayList<>();
        for (Map.Entry<KeySlice, VersionChain> entry : memStore.rawIndex().entrySet()) {
            VersionChain chain = entry.getValue();
            // Find newest version visible at watermark (beginTs <= watermark)
            Version v = chain.findVisible(watermark, 0L);
            if (v != null && !v.isTombstone()) {
                entriesToSerialize.add(new SnapshotEntry(entry.getKey().toByteArray(), v.getBeginTs(), v.getValue()));
            }
        }

        try (FileChannel fc = FileChannel.open(tmpFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {

            // Header size: 4 + 1 + 8 + 8 + 4 = 25 bytes
            int estimatedSize = 25;
            for (SnapshotEntry e : entriesToSerialize) {
                estimatedSize += 4 + e.key().length + 8 + 4 + (e.value() != null ? e.value().length : 0);
            }
            estimatedSize += 4; // CRC

            ByteBuffer buf = ByteBuffer.allocate(estimatedSize).order(ByteOrder.LITTLE_ENDIAN);
            buf.putInt(MAGIC);
            buf.put(FORMAT_VERSION);
            buf.putLong(snapshotLsn);
            buf.putLong(watermark);
            buf.putInt(entriesToSerialize.size());

            for (SnapshotEntry e : entriesToSerialize) {
                buf.putInt(e.key().length);
                buf.put(e.key());
                buf.putLong(e.beginTs());
                if (e.value() == null) {
                    buf.putInt(-1);
                } else {
                    buf.putInt(e.value().length);
                    buf.put(e.value());
                }
            }

            int endPos = buf.position();
            CRC32C crc = new CRC32C();
            ByteBuffer slice = buf.duplicate();
            slice.position(0);
            slice.limit(endPos);
            crc.update(slice);
            int computedCrc = (int) crc.getValue();

            buf.putInt(computedCrc);
            buf.flip();

            while (buf.hasRemaining()) {
                fc.write(buf);
            }
            fc.force(false);
        }

        // Atomic rename from .snap.tmp to .snap
        Files.move(tmpFile, finalFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    /**
     * Reads and validates a snapshot file.
     */
    public static SnapshotData readSnapshot(Path snapFile) throws IOException {
        if (!Files.exists(snapFile)) {
            return null;
        }

        byte[] allBytes = Files.readAllBytes(snapFile);
        if (allBytes.length < 29) { // 25 bytes header + 4 bytes CRC
            throw new KvException.CorruptLog("Snapshot file is too small: " + snapFile);
        }

        ByteBuffer buf = ByteBuffer.wrap(allBytes).order(ByteOrder.LITTLE_ENDIAN);
        int magic = buf.getInt();
        if (magic != MAGIC) {
            throw new KvException.CorruptLog(String.format("Invalid snapshot magic: 0x%08X", magic));
        }
        byte ver = buf.get();
        if (ver > FORMAT_VERSION) {
            throw new KvException.CorruptLog("Unsupported snapshot version: " + ver);
        }
        long snapshotLsn = buf.getLong();
        long watermark = buf.getLong();
        int keyCount = buf.getInt();

        List<SnapshotEntry> entries = new ArrayList<>(keyCount);
        for (int i = 0; i < keyCount; i++) {
            int keyLen = buf.getInt();
            byte[] key = new byte[keyLen];
            buf.get(key);
            long beginTs = buf.getLong();
            int valLen = buf.getInt();
            byte[] val = null;
            if (valLen >= 0) {
                val = new byte[valLen];
                buf.get(val);
            }
            entries.add(new SnapshotEntry(key, beginTs, val));
        }

        int endPos = buf.position();
        int storedCrc = buf.getInt();

        CRC32C crc = new CRC32C();
        ByteBuffer slice = ByteBuffer.wrap(allBytes, 0, endPos);
        crc.update(slice);
        int computedCrc = (int) crc.getValue();

        if (computedCrc != storedCrc) {
            throw new KvException.CorruptLog(String.format(
                    "Snapshot CRC mismatch in %s: expected=0x%08X, actual=0x%08X",
                    snapFile.getFileName(), computedCrc, storedCrc
            ));
        }

        return new SnapshotData(snapshotLsn, watermark, entries);
    }
}
