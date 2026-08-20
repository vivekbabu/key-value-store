package dev.jkv.txn;

import dev.jkv.api.IsolationLevel;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.KvException;
import dev.jkv.api.Txn;
import dev.jkv.store.KeySlice;
import dev.jkv.store.MemStore;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Orchestrates transaction lifecycles, concurrency validation, commit sequencing, and watermark updates (§5.2).
 */
public final class TxnManager {

    private final TimestampOracle oracle;
    private final Watermark watermark;
    private final ConflictDetector conflictDetector;
    private final MemStore memStore;
    private final JkvOptions options;

    // Serialization point for commit validation and installation (§6)
    private final ReentrantLock commitLock = new ReentrantLock();

    // Pluggable durability hooks for WAL & Group Commit (L3 integration)
    private volatile WalAppendHook walHook;

    private final AtomicLong txnIdGenerator = new AtomicLong(1L);
    private final ConcurrentHashMap<Long, TxnContext> activeTxns = new ConcurrentHashMap<>();

    // Observability counters
    private final LongAdder commitCounter = new LongAdder();
    private final LongAdder abortCounter = new LongAdder();
    private final LongAdder conflictCounter = new LongAdder();

    public interface WalAppendHook {
        long appendAndSync(TxnContext txn, long commitTs);
        void appendAbort(TxnContext txn);
    }

    public TxnManager(TimestampOracle oracle,
                      Watermark watermark,
                      ConflictDetector conflictDetector,
                      MemStore memStore,
                      JkvOptions options) {
        this.oracle = Objects.requireNonNull(oracle, "oracle cannot be null");
        this.watermark = Objects.requireNonNull(watermark, "watermark cannot be null");
        this.conflictDetector = Objects.requireNonNull(conflictDetector, "conflictDetector cannot be null");
        this.memStore = Objects.requireNonNull(memStore, "memStore cannot be null");
        this.options = Objects.requireNonNull(options, "options cannot be null");
    }

    public void setWalHook(WalAppendHook walHook) {
        this.walHook = walHook;
    }

    /**
     * Begins a new transaction with the specified isolation level.
     */
    public Txn begin(IsolationLevel level, boolean readOnly) {
        long txnId = txnIdGenerator.getAndIncrement();
        long startTs = oracle.get();

        watermark.register(startTs, System.currentTimeMillis());

        TxnContext ctx = new TxnContext(
                txnId,
                startTs,
                level,
                readOnly,
                memStore,
                this,
                conflictDetector,
                options
        );

        activeTxns.put(txnId, ctx);
        return ctx;
    }

    /**
     * Begins a point-in-time read-only transaction at {@code snapshotTs}.
     */
    public Txn beginAt(long snapshotTs) {
        long txnId = txnIdGenerator.getAndIncrement();
        watermark.register(snapshotTs, System.currentTimeMillis());

        TxnContext ctx = new TxnContext(
                txnId,
                snapshotTs,
                IsolationLevel.SNAPSHOT,
                true,
                memStore,
                this,
                conflictDetector,
                options
        );

        activeTxns.put(txnId, ctx);
        return ctx;
    }

    /**
     * Exact 7-Step Commit Protocol (§5.2):
     *
     * 1. If write set is empty (or read-only), return immediately (no log, no timestamp).
     * 2. Validate: check first-committer-wins and SSI anti-dependencies.
     * 3. Acquire commitTs from TimestampOracle.
     * 4. Append UPDATE records and COMMIT record to WAL.
     * 5. Wait for durability: group committer confirms durableLsn >= myCommitLsn.
     * 6. Install/stamp versions into MemStore version chains with commitTs.
     * 7. Publish: remove from active transactions table, advance watermark.
     */
    public void commit(TxnContext txn) {
        Map<KeySlice, WriteOp> writeSet = txn.getWriteSet();

        // Step 1: Empty write set / Read-only commit optimization
        if (writeSet.isEmpty() || txn.isReadOnly()) {
            cleanupOnCommit(txn, txn.getStartTs());
            commitCounter.increment();
            return;
        }

        commitLock.lock();
        long commitTs = -1L;
        try {
            // Step 2: Validate against concurrent commits and SSI anti-dependencies
            conflictDetector.validate(txn.getTxnId(), txn.getStartTs(), writeSet.keySet(), txn.getIsolationLevel());

            // Step 3: Acquire monotonic commit timestamp
            commitTs = oracle.nextCommitTs();
            txn.setCommitTs(commitTs);

            // Steps 4 & 5: Append to WAL and wait for durability
            if (walHook != null) {
                walHook.appendAndSync(txn, commitTs);
            }

            // Step 6: Install versions into MemStore chains (Linearization point of visibility)
            for (Map.Entry<KeySlice, WriteOp> entry : writeSet.entrySet()) {
                KeySlice key = entry.getKey();
                WriteOp op = entry.getValue();
                memStore.install(key, op.valueUnsafe(), commitTs);
            }

            commitCounter.increment();
            cleanupOnCommit(txn, commitTs);
        } catch (KvException.Conflict e) {
            conflictCounter.increment();
            cleanupOnAbort(txn);
            throw e;
        } catch (Throwable t) {
            abortCounter.increment();
            cleanupOnAbort(txn);
            throw t;
        } finally {
            commitLock.unlock();
        }
    }

    /**
     * Rolls back an open transaction.
     */
    public void rollback(TxnContext txn) {
        try {
            if (walHook != null && !txn.getWriteSet().isEmpty() && !txn.isReadOnly()) {
                walHook.appendAbort(txn);
            }
        } finally {
            abortCounter.increment();
            cleanupOnAbort(txn);
        }
    }

    private void cleanupOnCommit(TxnContext txn, long commitTs) {
        activeTxns.remove(txn.getTxnId());
        watermark.deregister(txn.getStartTs());
        conflictDetector.markSsiCommitted(txn.getTxnId(), commitTs);
    }

    private void cleanupOnAbort(TxnContext txn) {
        activeTxns.remove(txn.getTxnId());
        watermark.deregister(txn.getStartTs());
        conflictDetector.unregisterSsiTxn(txn.getTxnId());
    }

    public TimestampOracle getOracle() {
        return oracle;
    }

    public Watermark getWatermark() {
        return watermark;
    }

    public ConflictDetector getConflictDetector() {
        return conflictDetector;
    }

    public MemStore getMemStore() {
        return memStore;
    }

    public Map<Long, TxnContext> getActiveTxns() {
        return activeTxns;
    }

    public long getCommitCount() {
        return commitCounter.sum();
    }

    public long getAbortCount() {
        return abortCounter.sum();
    }

    public long getConflictCount() {
        return conflictCounter.sum();
    }
}
