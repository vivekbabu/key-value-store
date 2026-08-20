package dev.jkv.wal;

/**
 * Enumeration of all WAL record types (§5.3).
 */
public enum RecordType {
    BEGIN((byte) 1),
    UPDATE((byte) 2),
    COMMIT((byte) 3),
    ABORT((byte) 4),
    CLR((byte) 5),
    CHECKPOINT_BEGIN((byte) 6),
    CHECKPOINT_END((byte) 7),
    SEGMENT_HEADER((byte) 8);

    private final byte code;

    RecordType(byte code) {
        this.code = code;
    }

    public byte getCode() {
        return code;
    }

    public static RecordType fromCode(byte code) {
        return switch (code) {
            case 1 -> BEGIN;
            case 2 -> UPDATE;
            case 3 -> COMMIT;
            case 4 -> ABORT;
            case 5 -> CLR;
            case 6 -> CHECKPOINT_BEGIN;
            case 7 -> CHECKPOINT_END;
            case 8 -> SEGMENT_HEADER;
            default -> throw new IllegalArgumentException("Unknown WAL record type code: " + code);
        };
    }
}
