package dev.jkv.api;

import java.util.Iterator;
import java.util.Optional;

/**
 * A transactional context supporting ACID operations, MVCC read-your-own-writes,
 * savepoints, and configurable isolation levels (Snapshot Isolation or Serializable Snapshot Isolation).
 */
public interface Txn extends AutoCloseable {

    /**
     * Retrieves the value for the given key visible to this transaction's snapshot,
     * including uncommitted writes performed within this transaction.
     *
     * @param key Non-null byte array key (<= maxKeyBytes)
     * @return Optional containing a defensive copy of the value, or empty if absent/deleted
     * @throws IllegalArgumentException if key is null
     * @throws KvException.ValueTooLarge if key exceeds maxKeyBytes
     * @throws KvException.TxnClosed if transaction has already completed
     */
    Optional<byte[]> get(byte[] key);

    /**
     * Sets a key to the given value in this transaction's write set.
     * Blind write: does not require reading the key first.
     *
     * @param key Non-null byte array key (<= maxKeyBytes)
     * @param value Non-null byte array value (<= maxValueBytes). Empty byte[0] is legal.
     * @throws IllegalArgumentException if key or value is null
     * @throws KvException.ValueTooLarge if key or value exceeds configured bounds
     * @throws KvException.TxnClosed if transaction has already completed
     * @throws IllegalStateException if this is a read-only transaction
     */
    void set(byte[] key, byte[] value);

    /**
     * Marks the key as deleted (tombstone) in this transaction's write set.
     *
     * @param key Non-null byte array key
     * @return true if a live version was visible to this transaction prior to deletion; false otherwise
     * @throws IllegalArgumentException if key is null
     * @throws KvException.ValueTooLarge if key exceeds maxKeyBytes
     * @throws KvException.TxnClosed if transaction has already completed
     * @throws IllegalStateException if this is a read-only transaction
     */
    boolean delete(byte[] key);

    /**
     * Returns an ordered lazy iterator over entries visible to this transaction within [from, toExclusive).
     *
     * @param from Inclusive start key, or null for unbounded start
     * @param toExclusive Exclusive end key, or null for unbounded end
     * @return Lazy iterator yielding {@link Entry} instances
     * @throws KvException.TxnClosed if transaction has already completed
     */
    Iterator<Entry> scan(byte[] from, byte[] toExclusive);

    /**
     * Checks if a live key exists in this transaction's snapshot without allocating value bytes.
     *
     * @param key Non-null byte array key
     * @return true if visible and not tombstoned; false otherwise
     * @throws IllegalArgumentException if key is null
     * @throws KvException.TxnClosed if transaction has already completed
     */
    boolean exists(byte[] key);

    /**
     * Creates a named savepoint at the current position in the transaction's write set.
     *
     * @param name Non-null unique name for the savepoint
     * @throws IllegalArgumentException if name is null or blank
     * @throws KvException.TxnClosed if transaction has already completed
     */
    void savepoint(String name);

    /**
     * Rolls back all local writes made after the named savepoint, and invalidates any savepoints
     * established after it.
     *
     * @param name Non-null existing savepoint name
     * @throws IllegalArgumentException if name is not found
     * @throws KvException.TxnClosed if transaction has already completed
     */
    void rollbackTo(String name);

    /**
     * Releases the named savepoint and all savepoints created after it without rolling back writes.
     *
     * @param name Non-null existing savepoint name
     * @throws IllegalArgumentException if name is not found
     * @throws KvException.TxnClosed if transaction has already completed
     */
    void release(String name);

    /**
     * Atomically commits this transaction's write set to the WAL and makes it visible in memory.
     *
     * @throws KvException.Conflict if concurrent conflicting write detected
     * @throws KvException.TxnClosed if already completed
     */
    void commit();

    /**
     * Rolls back this transaction, discarding all writes without durable trace beyond an ABORT log record.
     *
     * @throws KvException.TxnClosed if already completed
     */
    void rollback();

    /**
     * Transaction ID.
     */
    long getTxnId();

    /**
     * Snapshot start timestamp.
     */
    long getStartTs();

    /**
     * Commit timestamp, or -1 if not yet committed.
     */
    long getCommitTs();

    /**
     * Isolation level of this transaction.
     */
    IsolationLevel getIsolationLevel();

    /**
     * True if transaction is read-only.
     */
    boolean isReadOnly();

    /**
     * True if transaction has committed.
     */
    boolean isCommitted();

    /**
     * True if transaction has aborted / rolled back.
     */
    boolean isAborted();

    /**
     * Closes the transaction. If not yet committed or rolled back, aborts it.
     * Idempotent if already committed or aborted.
     */
    @Override
    void close();
}
