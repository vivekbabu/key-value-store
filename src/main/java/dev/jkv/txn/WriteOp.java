package dev.jkv.txn;

import dev.jkv.store.KeySlice;

import java.util.Arrays;
import java.util.Objects;

/**
 * Represents an uncommitted local write operation (insert, update, or tombstone delete)
 * within a transaction's write set.
 */
public record WriteOp(
        KeySlice key,
        byte[] value,        // null indicates a tombstone (DELETE)
        byte[] beforeImage   // value prior to this transaction's writes, for WAL undo logging
) {
    public WriteOp {
        Objects.requireNonNull(key, "key cannot be null");
        value = value != null ? value.clone() : null;
        beforeImage = beforeImage != null ? beforeImage.clone() : null;
    }

    public boolean isTombstone() {
        return value == null;
    }

    @Override
    public byte[] value() {
        return value != null ? value.clone() : null;
    }

    public byte[] valueUnsafe() {
        return value;
    }

    @Override
    public byte[] beforeImage() {
        return beforeImage != null ? beforeImage.clone() : null;
    }

    public byte[] beforeImageUnsafe() {
        return beforeImage;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof WriteOp writeOp)) return false;
        return Objects.equals(key, writeOp.key) &&
                Arrays.equals(value, writeOp.value) &&
                Arrays.equals(beforeImage, writeOp.beforeImage);
    }

    @Override
    public int hashCode() {
        int result = Objects.hashCode(key);
        result = 31 * result + Arrays.hashCode(value);
        result = 31 * result + Arrays.hashCode(beforeImage);
        return result;
    }
}
