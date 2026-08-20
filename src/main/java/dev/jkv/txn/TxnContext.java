package dev.jkv.txn;

import dev.jkv.api.Entry;
import dev.jkv.api.IsolationLevel;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.KvException;
import dev.jkv.api.Txn;
import dev.jkv.store.KeySlice;
import dev.jkv.store.MemStore;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Concrete implementation of the {@link Txn} interface, managing uncommitted write sets,
 * savepoints, snapshot isolation visibility, and transactional lifecycle.
 */
public final class TxnContext implements Txn {

    private final long txnId;
    private final long startTs;
    private volatile long commitTs = -1L;
    private final IsolationLevel isolationLevel;
    private final boolean readOnly;
    private final MemStore memStore;
    private final TxnManager txnManager;
    private final ConflictDetector conflictDetector;
    private final JkvOptions options;

    // Uncommitted local write operations: preserves insertion order for WAL logging
    private final LinkedHashMap<KeySlice, WriteOp> writeSet = new LinkedHashMap<>();

    // Read set tracked under Serializable Snapshot Isolation (SSI)
    private final Set<KeySlice> readSet = new HashSet<>();

    // Savepoint stack
    private final Deque<SavepointRecord> savepoints = new ArrayDeque<>();

    private final AtomicBoolean committed = new AtomicBoolean(false);
    private final AtomicBoolean aborted = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private long firstLsn = -1L;
    private long lastLsn = -1L;

    public TxnContext(long txnId,
                      long startTs,
                      IsolationLevel isolationLevel,
                      boolean readOnly,
                      MemStore memStore,
                      TxnManager txnManager,
                      ConflictDetector conflictDetector,
                      JkvOptions options) {
        this.txnId = txnId;
        this.startTs = startTs;
        this.isolationLevel = Objects.requireNonNull(isolationLevel, "isolationLevel cannot be null");
        this.readOnly = readOnly;
        this.memStore = Objects.requireNonNull(memStore, "memStore cannot be null");
        this.txnManager = Objects.requireNonNull(txnManager, "txnManager cannot be null");
        this.conflictDetector = Objects.requireNonNull(conflictDetector, "conflictDetector cannot be null");
        this.options = Objects.requireNonNull(options, "options cannot be null");

        if (isolationLevel == IsolationLevel.SERIALIZABLE && !readOnly) {
            conflictDetector.registerSsiTxn(txnId, startTs);
        }
    }

    private void checkOpen() {
        if (closed.get() || committed.get() || aborted.get()) {
            throw new KvException.TxnClosed("Transaction " + txnId + " is already closed/completed");
        }
    }

    private void validateKey(byte[] key) {
        Objects.requireNonNull(key, "key cannot be null");
        if (key.length > options.maxKeyBytes()) {
            throw new KvException.ValueTooLarge(
                    String.format("Key size %d bytes exceeds max allowed %d bytes", key.length, options.maxKeyBytes())
            );
        }
    }

    private void validateValue(byte[] value) {
        Objects.requireNonNull(value, "value cannot be null");
        if (value.length > options.maxValueBytes()) {
            throw new KvException.ValueTooLarge(
                    String.format("Value size %d bytes exceeds max allowed %d bytes", value.length, options.maxValueBytes())
            );
        }
    }

    @Override
    public Optional<byte[]> get(byte[] key) {
        checkOpen();
        validateKey(key);
        KeySlice slice = KeySlice.of(key);

        // 1. Read-your-own-writes check against uncommitted local writeSet
        WriteOp localOp = writeSet.get(slice);
        if (localOp != null) {
            if (localOp.isTombstone()) {
                return Optional.empty();
            }
            return Optional.of(localOp.value());
        }

        // 2. Fall back to MemStore MVCC snapshot lookup
        if (isolationLevel == IsolationLevel.SERIALIZABLE) {
            readSet.add(slice);
            conflictDetector.recordSsiRead(txnId, slice, startTs);
        }
        return memStore.get(slice, startTs, txnId);
    }

    @Override
    public void set(byte[] key, byte[] value) {
        checkOpen();
        if (readOnly) {
            throw new IllegalStateException("Cannot perform write operations in a read-only transaction");
        }
        validateKey(key);
        validateValue(value);

        KeySlice slice = KeySlice.of(key);
        // Find existing before-image for undo logging if not already captured
        byte[] beforeImage = null;
        WriteOp existingOp = writeSet.get(slice);
        if (existingOp != null) {
            beforeImage = existingOp.beforeImage();
        } else {
            Optional<byte[]> existingVal = memStore.get(slice, startTs, txnId);
            if (existingVal.isPresent()) {
                beforeImage = existingVal.get();
            }
        }

        writeSet.put(slice, new WriteOp(slice, value, beforeImage));
    }

    @Override
    public boolean delete(byte[] key) {
        checkOpen();
        if (readOnly) {
            throw new IllegalStateException("Cannot perform write operations in a read-only transaction");
        }
        validateKey(key);
        KeySlice slice = KeySlice.of(key);

        boolean wasVisible = false;
        byte[] beforeImage = null;
        WriteOp existingOp = writeSet.get(slice);
        if (existingOp != null) {
            wasVisible = !existingOp.isTombstone();
            beforeImage = existingOp.beforeImage();
        } else {
            Optional<byte[]> existingVal = memStore.get(slice, startTs, txnId);
            if (existingVal.isPresent()) {
                wasVisible = true;
                beforeImage = existingVal.get();
            }
        }

        writeSet.put(slice, new WriteOp(slice, null, beforeImage));
        return wasVisible;
    }

    @Override
    public boolean exists(byte[] key) {
        checkOpen();
        validateKey(key);
        KeySlice slice = KeySlice.of(key);

        WriteOp localOp = writeSet.get(slice);
        if (localOp != null) {
            return !localOp.isTombstone();
        }

        if (isolationLevel == IsolationLevel.SERIALIZABLE) {
            readSet.add(slice);
            conflictDetector.recordSsiRead(txnId, slice, startTs);
        }
        return memStore.exists(slice, startTs, txnId);
    }

    @Override
    public Iterator<Entry> scan(byte[] from, byte[] toExclusive) {
        checkOpen();
        KeySlice fromSlice = from != null ? KeySlice.of(from) : null;
        KeySlice toSlice = toExclusive != null ? KeySlice.of(toExclusive) : null;

        if (fromSlice != null && toSlice != null && fromSlice.compareTo(toSlice) > 0) {
            return Collections.emptyIterator();
        }

        Iterator<Entry> memStoreIterator = memStore.scan(fromSlice, toSlice, startTs, txnId);

        // Filter and sort relevant uncommitted local writes
        TreeMap<KeySlice, WriteOp> localRangeWrites = new TreeMap<>();
        for (Map.Entry<KeySlice, WriteOp> entry : writeSet.entrySet()) {
            KeySlice k = entry.getKey();
            if (fromSlice != null && k.compareTo(fromSlice) < 0) {
                continue;
            }
            if (toSlice != null && k.compareTo(toSlice) >= 0) {
                continue;
            }
            localRangeWrites.put(k, entry.getValue());
        }

        if (localRangeWrites.isEmpty()) {
            return memStoreIterator;
        }

        return new MergingScanIterator(memStoreIterator, localRangeWrites.entrySet().iterator());
    }

    @Override
    public void savepoint(String name) {
        checkOpen();
        if (readOnly) {
            throw new IllegalStateException("Savepoints are not permitted in read-only transactions");
        }
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Savepoint name cannot be null or blank");
        }
        // Take a defensive snapshot of the current writeSet
        savepoints.push(new SavepointRecord(name, new LinkedHashMap<>(writeSet)));
    }

    @Override
    public void rollbackTo(String name) {
        checkOpen();
        if (readOnly) {
            throw new IllegalStateException("Savepoints are not supported in read-only transactions");
        }
        if (name == null) {
            throw new IllegalArgumentException("Savepoint name cannot be null");
        }

        SavepointRecord target = null;
        while (!savepoints.isEmpty()) {
            SavepointRecord top = savepoints.pop();
            if (top.name().equals(name)) {
                target = top;
                break;
            }
        }

        if (target == null) {
            throw new IllegalArgumentException("Savepoint not found or already invalidated: " + name);
        }

        // Restore writeSet to snapshot state
        writeSet.clear();
        writeSet.putAll(target.writeSetSnapshot());
    }

    @Override
    public void release(String name) {
        checkOpen();
        if (readOnly) {
            throw new IllegalStateException("Savepoints are not supported in read-only transactions");
        }
        if (name == null) {
            throw new IllegalArgumentException("Savepoint name cannot be null");
        }

        boolean found = false;
        while (!savepoints.isEmpty()) {
            SavepointRecord top = savepoints.pop();
            if (top.name().equals(name)) {
                found = true;
                break;
            }
        }

        if (!found) {
            throw new IllegalArgumentException("Savepoint not found or already invalidated: " + name);
        }
    }

    @Override
    public void commit() {
        checkOpen();
        txnManager.commit(this);
        committed.set(true);
        closed.set(true);
    }

    @Override
    public void rollback() {
        if (committed.get() || aborted.get()) {
            return;
        }
        txnManager.rollback(this);
        aborted.set(true);
        closed.set(true);
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            if (!committed.get() && !aborted.get()) {
                txnManager.rollback(this);
                aborted.set(true);
            }
        }
    }

    @Override
    public long getTxnId() {
        return txnId;
    }

    @Override
    public long getStartTs() {
        return startTs;
    }

    @Override
    public long getCommitTs() {
        return commitTs;
    }

    public void setCommitTs(long commitTs) {
        this.commitTs = commitTs;
    }

    @Override
    public IsolationLevel getIsolationLevel() {
        return isolationLevel;
    }

    @Override
    public boolean isReadOnly() {
        return readOnly;
    }

    @Override
    public boolean isCommitted() {
        return committed.get();
    }

    @Override
    public boolean isAborted() {
        return aborted.get();
    }

    public Map<KeySlice, WriteOp> getWriteSet() {
        return Collections.unmodifiableMap(writeSet);
    }

    public Set<KeySlice> getReadSet() {
        return Collections.unmodifiableSet(readSet);
    }

    public long getFirstLsn() {
        return firstLsn;
    }

    public void setFirstLsn(long firstLsn) {
        this.firstLsn = firstLsn;
    }

    public long getLastLsn() {
        return lastLsn;
    }

    public void setLastLsn(long lastLsn) {
        this.lastLsn = lastLsn;
    }

    private record SavepointRecord(String name, LinkedHashMap<KeySlice, WriteOp> writeSetSnapshot) { }

    /**
     * Lazy 2-way sorted merge iterator combining underlying MemStore scan with local uncommitted writes.
     */
    private static final class MergingScanIterator implements Iterator<Entry> {
        private final Iterator<Entry> memStoreIterator;
        private final Iterator<Map.Entry<KeySlice, WriteOp>> localIterator;
        private Entry currentMemStoreEntry;
        private Map.Entry<KeySlice, WriteOp> currentLocalEntry;
        private Entry nextToYield;

        MergingScanIterator(Iterator<Entry> memStoreIterator,
                            Iterator<Map.Entry<KeySlice, WriteOp>> localIterator) {
            this.memStoreIterator = memStoreIterator;
            this.localIterator = localIterator;
            this.currentMemStoreEntry = memStoreIterator.hasNext() ? memStoreIterator.next() : null;
            this.currentLocalEntry = localIterator.hasNext() ? localIterator.next() : null;
            advance();
        }

        private void advance() {
            nextToYield = null;
            while (currentMemStoreEntry != null || currentLocalEntry != null) {
                if (currentMemStoreEntry != null && currentLocalEntry != null) {
                    KeySlice memKey = KeySlice.of(currentMemStoreEntry.key());
                    KeySlice localKey = currentLocalEntry.getKey();
                    int cmp = memKey.compareTo(localKey);
                    if (cmp < 0) {
                        // MemStore entry is smaller
                        nextToYield = currentMemStoreEntry;
                        currentMemStoreEntry = memStoreIterator.hasNext() ? memStoreIterator.next() : null;
                        return;
                    } else if (cmp == 0) {
                        // Same key: local write overrides MemStore entry
                        WriteOp op = currentLocalEntry.getValue();
                        currentMemStoreEntry = memStoreIterator.hasNext() ? memStoreIterator.next() : null;
                        currentLocalEntry = localIterator.hasNext() ? localIterator.next() : null;
                        if (!op.isTombstone()) {
                            nextToYield = new Entry(op.key().toByteArray(), op.value());
                            return;
                        }
                    } else {
                        // Local entry is smaller
                        WriteOp op = currentLocalEntry.getValue();
                        currentLocalEntry = localIterator.hasNext() ? localIterator.next() : null;
                        if (!op.isTombstone()) {
                            nextToYield = new Entry(op.key().toByteArray(), op.value());
                            return;
                        }
                    }
                } else if (currentMemStoreEntry != null) {
                    nextToYield = currentMemStoreEntry;
                    currentMemStoreEntry = memStoreIterator.hasNext() ? memStoreIterator.next() : null;
                    return;
                } else {
                    WriteOp op = currentLocalEntry.getValue();
                    currentLocalEntry = localIterator.hasNext() ? localIterator.next() : null;
                    if (!op.isTombstone()) {
                        nextToYield = new Entry(op.key().toByteArray(), op.value());
                        return;
                    }
                }
            }
        }

        @Override
        public boolean hasNext() {
            return nextToYield != null;
        }

        @Override
        public Entry next() {
            if (nextToYield == null) {
                throw new NoSuchElementException("No more entries in merged scan");
            }
            Entry res = nextToYield;
            advance();
            return res;
        }
    }
}
