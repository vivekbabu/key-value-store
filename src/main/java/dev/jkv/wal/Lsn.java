package dev.jkv.wal;

/**
 * Utilities and constants for 64-bit Log Sequence Numbers (LSN) (§5.3).
 *
 * <p>LSN representation:</p>
 * <ul>
 *   <li>High 32 bits: Segment file number (1-based, e.g. 1, 2, 3...)</li>
 *   <li>Low 32 bits: Byte offset within the segment file</li>
 * </ul>
 */
public final class Lsn {

    public static final long NULL_LSN = -1L;

    private Lsn() {}

    public static long of(int segmentNumber, int fileOffset) {
        if (segmentNumber < 0) {
            throw new IllegalArgumentException("segmentNumber cannot be negative: " + segmentNumber);
        }
        if (fileOffset < 0) {
            throw new IllegalArgumentException("fileOffset cannot be negative: " + fileOffset);
        }
        return (((long) segmentNumber) << 32) | (fileOffset & 0xFFFFFFFFL);
    }

    public static int segmentNumber(long lsn) {
        if (lsn == NULL_LSN) return 0;
        return (int) (lsn >>> 32);
    }

    public static int fileOffset(long lsn) {
        if (lsn == NULL_LSN) return 0;
        return (int) (lsn & 0xFFFFFFFFL);
    }

    public static String segmentFileName(int segmentNumber) {
        return String.format("%012d.log", segmentNumber);
    }

    public static String format(long lsn) {
        if (lsn == NULL_LSN) return "NULL_LSN";
        return String.format("LSN(seg=%d, off=%d)", segmentNumber(lsn), fileOffset(lsn));
    }
}
