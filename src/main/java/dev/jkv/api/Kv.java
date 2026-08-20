package dev.jkv.api;

import java.util.Iterator;
import java.util.Optional;

/**
 * Primary interface for the jkv transactional key-value store.
 * Supports auto-commit single-key operations and explicit multi-statement transactions.
 */
public interface Kv extends AutoCloseable {

    /**
     * Auto-commit point get: returns the value visible to a fresh snapshot at this instant.
     *
     * @param key Non-null byte array key
     * @return Optional containing a defensive copy of the value, or empty if absent/deleted
     */
    Optional<byte[]> get(byte[] key);

    /**
     * Auto-commit point set: creates a new version in a single-statement transaction and fsyncs.
     *
     * @param key Non-null byte array key (<= maxKeyBytes)
     * @param value Non-null byte array value (<= maxValueBytes)
     */
    void set(byte[] key, byte[] value);

    /**
     * Auto-commit point delete: writes a tombstone in a single-statement transaction and fsyncs.
     *
     * @param key Non-null byte array key
     * @return true if a live version was visible and deleted; false otherwise
     */
    boolean delete(byte[] key);

    /**
     * Auto-commit range scan: returns an ordered lazy iterator over entries in [from, toExclusive).
     *
     * @param from Inclusive start key, or null for unbounded start
     * @param toExclusive Exclusive end key, or null for unbounded end
     * @return Lazy iterator yielding {@link Entry} instances
     */
    Iterator<Entry> scan(byte[] from, byte[] toExclusive);

    /**
     * Auto-commit exists check: returns true if visible live version exists without allocating value bytes.
     *
     * @param key Non-null byte array key
     * @return true if live version exists; false otherwise
     */
    boolean exists(byte[] key);

    /**
     * Begins an explicit transaction with default isolation level (Snapshot Isolation).
     *
     * @return Active transaction context
     */
    Txn begin();

    /**
     * Begins an explicit transaction with specified isolation level.
     *
     * @param level IsolationLevel.SNAPSHOT or IsolationLevel.SERIALIZABLE
     * @return Active transaction context
     */
    Txn begin(IsolationLevel level);

    /**
     * Begins a read-only transaction. Never writes WAL records, never conflicts, never blocks writers.
     *
     * @return Read-only transaction context
     */
    Txn beginReadOnly();

    /**
     * Begins a point-in-time read-only transaction as of historical timestamp {@code snapshotTs}.
     *
     * @param snapshotTs Historical snapshot timestamp
     * @return Read-only transaction context
     */
    Txn beginAt(long snapshotTs);

    /**
     * Triggers a non-blocking fuzzy checkpoint.
     */
    void checkpoint();

    /**
     * Captures a point-in-time snapshot of runtime metrics and counters.
     *
     * @return Current store stats
     */
    Stats stats();

    /**
     * Closes the store, flushes background queues, and releases file locks.
     */
    @Override
    void close();
}
