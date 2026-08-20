package dev.jkv.wal;

import dev.jkv.api.KvException;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32C;

/**
 * In-memory representation and binary codec for Write-Ahead Log (WAL) records (§5.3).
 *
 * <p>Physical Record Layout (Little-Endian):</p>
 * <pre>
 * Offset  Size   Field       Notes
 * 0       4      length      Payload length N (excludes 32-byte header and 4-byte CRC)
 * 4       1      type        RecordType byte code
 * 5       1      version     Format version (currently 1)
 * 6       2      flags       bit 0 = compressed, rest 0
 * 8       8      lsn         64-bit monotonic LSN
 * 16      8      txnId       Transaction ID (0 for non-transactional / system records)
 * 24      8      prevLsn     Previous LSN for the same transaction, or NULL_LSN
 * 32      N      payload     Type-specific binary payload
 * 32+N    4      crc32c      CRC32C checksum over bytes [0, 32+N)
 * </pre>
 * <p>Total disk size = 36 + N bytes.</p>
 */
public final class WalRecord {

    public static final int HEADER_SIZE = 32;
    public static final int CRC_SIZE = 4;
    public static final byte CURRENT_FORMAT_VERSION = 1;
    public static final int SEGMENT_HEADER_MAGIC = 0x4A4B5657; // "JKVW"

    private final int length;
    private final RecordType type;
    private final byte version;
    private final short flags;
    private final long lsn;
    private final long txnId;
    private final long prevLsn;
    private final byte[] payload;
    private final int crc32c;

    public WalRecord(int length,
                     RecordType type,
                     byte version,
                     short flags,
                     long lsn,
                     long txnId,
                     long prevLsn,
                     byte[] payload,
                     int crc32c) {
        this.length = length;
        this.type = Objects.requireNonNull(type, "type cannot be null");
        this.version = version;
        this.flags = flags;
        this.lsn = lsn;
        this.txnId = txnId;
        this.prevLsn = prevLsn;
        this.payload = payload != null ? payload : new byte[0];
        this.crc32c = crc32c;
    }

    public int totalSize() {
        return HEADER_SIZE + payload.length + CRC_SIZE;
    }

    public int length() {
        return length;
    }

    public RecordType type() {
        return type;
    }

    public byte version() {
        return version;
    }

    public short flags() {
        return flags;
    }

    public long lsn() {
        return lsn;
    }

    public long txnId() {
        return txnId;
    }

    public long prevLsn() {
        return prevLsn;
    }

    public byte[] payload() {
        return payload.clone();
    }

    public byte[] payloadUnsafe() {
        return payload;
    }

    public int crc32c() {
        return crc32c;
    }

    /**
     * Serializes this record into the given ByteBuffer at current position.
     */
    public void writeTo(ByteBuffer buffer) {
        ByteOrder originalOrder = buffer.order();
        buffer.order(ByteOrder.LITTLE_ENDIAN);
        int startPos = buffer.position();

        buffer.putInt(payload.length);
        buffer.put(type.getCode());
        buffer.put(version);
        buffer.putShort(flags);
        buffer.putLong(lsn);
        buffer.putLong(txnId);
        buffer.putLong(prevLsn);
        buffer.put(payload);

        int endPos = buffer.position();
        CRC32C crc = new CRC32C();
        // Compute CRC over bytes [startPos, endPos)
        ByteBuffer slice = buffer.duplicate();
        slice.position(startPos);
        slice.limit(endPos);
        crc.update(slice);
        int computedCrc = (int) crc.getValue();

        buffer.putInt(computedCrc);
        buffer.order(originalOrder);
    }

    /**
     * Encodes this record to a newly allocated byte array.
     */
    public byte[] toByteArray() {
        ByteBuffer buf = ByteBuffer.allocate(totalSize()).order(ByteOrder.LITTLE_ENDIAN);
        writeTo(buf);
        return buf.array();
    }

    /**
     * Decodes a record from a ByteBuffer, verifying CRC32C.
     */
    public static WalRecord readFrom(ByteBuffer buffer) {
        if (buffer.remaining() < HEADER_SIZE + CRC_SIZE) {
            return null; // Not enough bytes for header + CRC
        }

        ByteOrder originalOrder = buffer.order();
        buffer.order(ByteOrder.LITTLE_ENDIAN);
        int startPos = buffer.position();

        int payloadLen = buffer.getInt();
        if (payloadLen < 0 || payloadLen > 64 * 1024 * 1024) {
            buffer.position(startPos);
            buffer.order(originalOrder);
            throw new KvException.CorruptLog("Invalid WAL record payload length: " + payloadLen);
        }

        if (buffer.remaining() < (HEADER_SIZE - 4) + payloadLen + CRC_SIZE) {
            buffer.position(startPos); // rewind
            buffer.order(originalOrder);
            return null; // Incomplete record (partial write)
        }

        byte typeCode = buffer.get();
        RecordType type = RecordType.fromCode(typeCode);
        byte version = buffer.get();
        if (version > CURRENT_FORMAT_VERSION) {
            buffer.position(startPos);
            buffer.order(originalOrder);
            throw new KvException.CorruptLog(String.format("Unsupported WAL version %d (current=%d)", version, CURRENT_FORMAT_VERSION));
        }
        short flags = buffer.getShort();
        long lsn = buffer.getLong();
        long txnId = buffer.getLong();
        long prevLsn = buffer.getLong();

        byte[] payload = new byte[payloadLen];
        buffer.get(payload);

        int endPos = buffer.position();
        int storedCrc = buffer.getInt();

        // Verify CRC32C
        CRC32C crc = new CRC32C();
        ByteBuffer slice = buffer.duplicate();
        slice.position(startPos);
        slice.limit(endPos);
        crc.update(slice);
        int computedCrc = (int) crc.getValue();

        buffer.order(originalOrder);

        if (computedCrc != storedCrc) {
            buffer.position(startPos);
            throw new KvException.CorruptLog(String.format(
                    "CRC32C mismatch in WAL record at LSN %d: expected=0x%08X, actual=0x%08X",
                    lsn, computedCrc, storedCrc
            ));
        }

        return new WalRecord(payloadLen, type, version, flags, lsn, txnId, prevLsn, payload, storedCrc);
    }

    // ==========================================
    // Payload Creators & Parsers
    // ==========================================

    public static WalRecord createBegin(long lsn, long txnId, long prevLsn, long startTs) {
        ByteBuffer buf = ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        buf.putLong(startTs);
        return new WalRecord(Long.BYTES, RecordType.BEGIN, CURRENT_FORMAT_VERSION, (short) 0, lsn, txnId, prevLsn, buf.array(), 0);
    }

    public static WalRecord createUpdate(long lsn, long txnId, long prevLsn, byte[] key, byte[] beforeImage, byte[] afterImage) {
        int beforeLen = beforeImage != null ? beforeImage.length : -1;
        int afterLen = afterImage != null ? afterImage.length : -1;

        int payloadLen = 4 + key.length + 4 + (beforeLen >= 0 ? beforeLen : 0) + 4 + (afterLen >= 0 ? afterLen : 0);
        ByteBuffer buf = ByteBuffer.allocate(payloadLen).order(ByteOrder.LITTLE_ENDIAN);
        buf.putInt(key.length);
        buf.put(key);
        buf.putInt(beforeLen);
        if (beforeLen >= 0) {
            buf.put(beforeImage);
        }
        buf.putInt(afterLen);
        if (afterLen >= 0) {
            buf.put(afterImage);
        }

        return new WalRecord(payloadLen, RecordType.UPDATE, CURRENT_FORMAT_VERSION, (short) 0, lsn, txnId, prevLsn, buf.array(), 0);
    }

    public static WalRecord createCommit(long lsn, long txnId, long prevLsn, long commitTs) {
        ByteBuffer buf = ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        buf.putLong(commitTs);
        return new WalRecord(Long.BYTES, RecordType.COMMIT, CURRENT_FORMAT_VERSION, (short) 0, lsn, txnId, prevLsn, buf.array(), 0);
    }

    public static WalRecord createAbort(long lsn, long txnId, long prevLsn) {
        return new WalRecord(0, RecordType.ABORT, CURRENT_FORMAT_VERSION, (short) 0, lsn, txnId, prevLsn, new byte[0], 0);
    }

    public static WalRecord createClr(long lsn, long txnId, long prevLsn, long undoNextLsn, byte[] key, byte[] redoImage) {
        int redoLen = redoImage != null ? redoImage.length : -1;
        int payloadLen = 8 + 4 + key.length + 4 + (redoLen >= 0 ? redoLen : 0);
        ByteBuffer buf = ByteBuffer.allocate(payloadLen).order(ByteOrder.LITTLE_ENDIAN);
        buf.putLong(undoNextLsn);
        buf.putInt(key.length);
        buf.put(key);
        buf.putInt(redoLen);
        if (redoLen >= 0) {
            buf.put(redoImage);
        }
        return new WalRecord(payloadLen, RecordType.CLR, CURRENT_FORMAT_VERSION, (short) 0, lsn, txnId, prevLsn, buf.array(), 0);
    }

    public record ActiveTxnInfo(long txnId, long startTs, long firstLsn, long lastLsn) {}

    public static WalRecord createCheckpointBegin(long lsn, long watermark, List<ActiveTxnInfo> activeTxns) {
        int payloadLen = 8 + 4 + (activeTxns.size() * 32);
        ByteBuffer buf = ByteBuffer.allocate(payloadLen).order(ByteOrder.LITTLE_ENDIAN);
        buf.putLong(watermark);
        buf.putInt(activeTxns.size());
        for (ActiveTxnInfo info : activeTxns) {
            buf.putLong(info.txnId());
            buf.putLong(info.startTs());
            buf.putLong(info.firstLsn());
            buf.putLong(info.lastLsn());
        }
        return new WalRecord(payloadLen, RecordType.CHECKPOINT_BEGIN, CURRENT_FORMAT_VERSION, (short) 0, lsn, 0L, Lsn.NULL_LSN, buf.array(), 0);
    }

    public static WalRecord createCheckpointEnd(long lsn, long checkpointBeginLsn) {
        ByteBuffer buf = ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        buf.putLong(checkpointBeginLsn);
        return new WalRecord(Long.BYTES, RecordType.CHECKPOINT_END, CURRENT_FORMAT_VERSION, (short) 0, lsn, 0L, Lsn.NULL_LSN, buf.array(), 0);
    }

    public static WalRecord createSegmentHeader(long lsn, long segmentNumber, long prevSegmentLastLsn) {
        ByteBuffer buf = ByteBuffer.allocate(4 + 8 + 8).order(ByteOrder.LITTLE_ENDIAN);
        buf.putInt(SEGMENT_HEADER_MAGIC);
        buf.putLong(segmentNumber);
        buf.putLong(prevSegmentLastLsn);
        return new WalRecord(buf.capacity(), RecordType.SEGMENT_HEADER, CURRENT_FORMAT_VERSION, (short) 0, lsn, 0L, Lsn.NULL_LSN, buf.array(), 0);
    }

    // ==========================================
    // Parsers
    // ==========================================

    public record UpdatePayload(byte[] key, byte[] beforeImage, byte[] afterImage) {}

    public UpdatePayload parseUpdatePayload() {
        ByteBuffer buf = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        int keyLen = buf.getInt();
        byte[] key = new byte[keyLen];
        buf.get(key);

        int beforeLen = buf.getInt();
        byte[] beforeImage = null;
        if (beforeLen >= 0) {
            beforeImage = new byte[beforeLen];
            buf.get(beforeImage);
        }

        int afterLen = buf.getInt();
        byte[] afterImage = null;
        if (afterLen >= 0) {
            afterImage = new byte[afterLen];
            buf.get(afterImage);
        }

        return new UpdatePayload(key, beforeImage, afterImage);
    }

    public long parseCommitPayload() {
        ByteBuffer buf = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        return buf.getLong();
    }

    public record ClrPayload(long undoNextLsn, byte[] key, byte[] redoImage) {}

    public ClrPayload parseClrPayload() {
        ByteBuffer buf = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        long undoNextLsn = buf.getLong();
        int keyLen = buf.getInt();
        byte[] key = new byte[keyLen];
        buf.get(key);

        int redoLen = buf.getInt();
        byte[] redoImage = null;
        if (redoLen >= 0) {
            redoImage = new byte[redoLen];
            buf.get(redoImage);
        }
        return new ClrPayload(undoNextLsn, key, redoImage);
    }

    public record CheckpointBeginPayload(long watermark, List<ActiveTxnInfo> activeTxns) {}

    public CheckpointBeginPayload parseCheckpointBeginPayload() {
        ByteBuffer buf = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        long watermark = buf.getLong();
        int count = buf.getInt();
        List<ActiveTxnInfo> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long txnId = buf.getLong();
            long startTs = buf.getLong();
            long firstLsn = buf.getLong();
            long lastLsn = buf.getLong();
            list.add(new ActiveTxnInfo(txnId, startTs, firstLsn, lastLsn));
        }
        return new CheckpointBeginPayload(watermark, list);
    }

    public long parseCheckpointEndPayload() {
        ByteBuffer buf = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        return buf.getLong();
    }

    public record SegmentHeaderPayload(int magic, long segmentNumber, long prevSegmentLastLsn) {}

    public SegmentHeaderPayload parseSegmentHeaderPayload() {
        ByteBuffer buf = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        int magic = buf.getInt();
        long segNum = buf.getLong();
        long prevLsn = buf.getLong();
        return new SegmentHeaderPayload(magic, segNum, prevLsn);
    }
}
