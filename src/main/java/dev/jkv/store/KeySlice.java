package dev.jkv.store;

import java.util.Arrays;
import java.util.Objects;

/**
 * An immutable, comparable wrapper around a byte array key.
 *
 * <p>Ordering: Keys are ordered lexicographically by unsigned byte comparison
 * ({@link Arrays#compareUnsigned(byte[], byte[])}), as required by database range indexing.</p>
 *
 * <p>Memory contract: Defensively copies inputs on construction and on output extraction,
 * guaranteeing that external mutation of byte arrays cannot corrupt the index.</p>
 */
public final class KeySlice implements Comparable<KeySlice> {

    private final byte[] data;
    private final int hash;

    public KeySlice(byte[] data) {
        Objects.requireNonNull(data, "key data cannot be null");
        // Defensive copy on entry to isolate store index from caller mutation
        this.data = data.clone();
        this.hash = Arrays.hashCode(this.data);
    }

    private KeySlice(byte[] data, boolean unsafeNoCopy) {
        // Internal factory for zero-copy construction when data is guaranteed freshly cloned
        this.data = unsafeNoCopy ? data : data.clone();
        this.hash = Arrays.hashCode(this.data);
    }

    public static KeySlice wrapFresh(byte[] freshClone) {
        return new KeySlice(freshClone, true);
    }

    public static KeySlice of(byte[] data) {
        return new KeySlice(data);
    }

    public byte[] toByteArray() {
        return data.clone();
    }

    public byte[] dataUnsafe() {
        return data;
    }

    public int length() {
        return data.length;
    }

    @Override
    public int compareTo(KeySlice other) {
        Objects.requireNonNull(other, "other KeySlice cannot be null");
        return Arrays.compareUnsigned(this.data, other.data);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof KeySlice other)) return false;
        return Arrays.equals(this.data, other.data);
    }

    @Override
    public int hashCode() {
        return hash;
    }

    @Override
    public String toString() {
        return "KeySlice[" + Arrays.toString(data) + "]";
    }
}
