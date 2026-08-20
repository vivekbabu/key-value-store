package dev.jkv.store;

import dev.jkv.api.Entry;

import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * In-memory MVCC index backed by a {@link ConcurrentSkipListMap}.
 *
 * <p>Why ConcurrentSkipListMap (§6):</p>
 * <p>Provides lock-free, concurrent, ordered lexicographical key traversal for range scans
 * ({@link #scan(KeySlice, KeySlice, long, long)}) with O(log N) point operations. While it incurs
 * higher per-node pointer overhead than an Adaptive Radix Tree (ART) or hash index, it provides
 * bulletproof lock-free concurrent reads and updates without custom native memory management.</p>
 */
public final class MemStore {

    private final ConcurrentSkipListMap<KeySlice, VersionChain> index;

    public MemStore() {
        this.index = new ConcurrentSkipListMap<>();
    }

    public VersionChain get(KeySlice key) {
        return index.get(key);
    }

    public VersionChain getOrCreate(KeySlice key) {
        return index.computeIfAbsent(key, k -> new VersionChain());
    }

    /**
     * Point get: retrieves the visible value for the key at the given snapshot.
     */
    public Optional<byte[]> get(KeySlice key, long startTs, long txnId) {
        VersionChain chain = index.get(key);
        if (chain == null) {
            return Optional.empty();
        }
        Version v = chain.findVisible(startTs, txnId);
        if (v == null || v.isTombstone()) {
            return Optional.empty();
        }
        return Optional.of(v.getValue());
    }

    /**
     * Point exists: checks visibility without allocating a copy of the value bytes.
     */
    public boolean exists(KeySlice key, long startTs, long txnId) {
        VersionChain chain = index.get(key);
        if (chain == null) {
            return false;
        }
        Version v = chain.findVisible(startTs, txnId);
        return v != null && !v.isTombstone();
    }

    /**
     * Atomically installs a committed version into the key's version chain.
     */
    public Version install(KeySlice key, byte[] value, long commitTs) {
        VersionChain chain = getOrCreate(key);
        return chain.installCommitted(value, commitTs);
    }

    /**
     * Returns an ordered lazy iterator over entries in [from, toExclusive) visible to {@code (startTs, txnId)}.
     */
    public Iterator<Entry> scan(KeySlice from, KeySlice toExclusive, long startTs, long txnId) {
        if (from != null && toExclusive != null && from.compareTo(toExclusive) > 0) {
            return Collections.emptyIterator();
        }

        ConcurrentNavigableMap<KeySlice, VersionChain> subMap;
        if (from != null && toExclusive != null) {
            subMap = index.subMap(from, true, toExclusive, false);
        } else if (from != null) {
            subMap = index.tailMap(from, true);
        } else if (toExclusive != null) {
            subMap = index.headMap(toExclusive, false);
        } else {
            subMap = index;
        }

        return new LazyScanIterator(subMap.entrySet().iterator(), startTs, txnId);
    }

    /**
     * Safe removal of a key when its chain is completely tombstoned <= watermark (§7).
     * Uses double-checked CAS to ensure no concurrent insert is lost.
     */
    public boolean removeIfFullyTombstoned(KeySlice key, long watermark) {
        VersionChain chain = index.get(key);
        if (chain != null && chain.isFullyTombstoned(watermark)) {
            // Remove from skip list if mapping is unchanged
            return index.remove(key, chain);
        }
        return false;
    }

    public int keyCount() {
        return index.size();
    }

    public ConcurrentSkipListMap<KeySlice, VersionChain> rawIndex() {
        return index;
    }

    public void clear() {
        index.clear();
    }

    /**
     * Lazy iterator evaluating MVCC visibility per key during range traversal.
     */
    private static final class LazyScanIterator implements Iterator<Entry> {
        private final Iterator<Map.Entry<KeySlice, VersionChain>> inner;
        private final long startTs;
        private final long txnId;
        private Entry nextEntry;

        private LazyScanIterator(Iterator<Map.Entry<KeySlice, VersionChain>> inner, long startTs, long txnId) {
            this.inner = inner;
            this.startTs = startTs;
            this.txnId = txnId;
            advance();
        }

        private void advance() {
            nextEntry = null;
            while (inner.hasNext()) {
                Map.Entry<KeySlice, VersionChain> e = inner.next();
                Version v = e.getValue().findVisible(startTs, txnId);
                if (v != null && !v.isTombstone()) {
                    nextEntry = new Entry(e.getKey().toByteArray(), v.getValue());
                    return;
                }
            }
        }

        @Override
        public boolean hasNext() {
            return nextEntry != null;
        }

        @Override
        public Entry next() {
            if (nextEntry == null) {
                throw new NoSuchElementException("No more visible entries in range scan");
            }
            Entry result = nextEntry;
            advance();
            return result;
        }
    }
}
