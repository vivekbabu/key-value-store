package dev.jkv.api;

import java.util.Arrays;
import java.util.Objects;

/**
 * An immutable key-value entry snapshot returned during range scans.
 */
public record Entry(byte[] key, byte[] value) {

    public Entry {
        Objects.requireNonNull(key, "key cannot be null");
        Objects.requireNonNull(value, "value cannot be null");
        // Defensive copy on entry construction to preserve immutability
        key = key.clone();
        value = value.clone();
    }

    @Override
    public byte[] key() {
        return key.clone();
    }

    @Override
    public byte[] value() {
        return value.clone();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Entry entry)) return false;
        return Arrays.equals(key, entry.key) && Arrays.equals(value, entry.value);
    }

    @Override
    public int hashCode() {
        int result = Arrays.hashCode(key);
        result = 31 * result + Arrays.hashCode(value);
        return result;
    }

    @Override
    public String toString() {
        return "Entry[key=" + Arrays.toString(key) + ", valueLen=" + value.length + "]";
    }
}
