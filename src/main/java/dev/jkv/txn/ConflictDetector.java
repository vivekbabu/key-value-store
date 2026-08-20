package dev.jkv.txn;

import dev.jkv.api.IsolationLevel;
import dev.jkv.api.KvException;
import dev.jkv.store.KeySlice;
import dev.jkv.store.MemStore;
import dev.jkv.store.Version;
import dev.jkv.store.VersionChain;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Validates transaction concurrency and detects conflicts under Snapshot Isolation (SI)
 * and Serializable Snapshot Isolation (SSI) via Cahill's algorithm (§3.3).
 *
 * <p>Snapshot Isolation (SI) Validation:</p>
 * <p>Enforces First-Committer-Wins: for each key in the committing transaction's write set,
 * validates that no version with {@code beginTs > txn.startTs} has committed.</p>
 *
 * <p>Serializable Snapshot Isolation (SSI) Validation:</p>
 * <p>Tracks read-write anti-dependency edges ({@code T1 --rw--> T2}). When a dangerous
 * structure (two consecutive rw-antidependency edges: {@code Tin --rw--> Tmid --rw--> Tout})
 * is detected, one of the transactions is aborted with a {@link KvException.Conflict}.</p>
 */
public final class ConflictDetector {

    private final MemStore memStore;

    // SSI tracking structures: Key -> (TxnId -> SsiTxnState)
    private final ConcurrentHashMap<KeySlice, ConcurrentHashMap<Long, SsiTxnState>> siReadLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, SsiTxnState> ssiTxns = new ConcurrentHashMap<>();

    public ConflictDetector(MemStore memStore) {
        this.memStore = memStore;
    }

    /**
     * Registers an active SSI transaction.
     */
    public void registerSsiTxn(long txnId, long startTs) {
        ssiTxns.put(txnId, new SsiTxnState(txnId, startTs));
    }

    /**
     * Records a key read by an SSI transaction, establishing SIREAD locks and checking for incoming edges.
     */
    public void recordSsiRead(long txnId, KeySlice key, long startTs) {
        SsiTxnState state = ssiTxns.get(txnId);
        if (state == null) {
            return;
        }
        state.readSet.add(key);

        // Register SIREAD lock on this key
        siReadLocks.computeIfAbsent(key, k -> new ConcurrentHashMap<>()).put(txnId, state);

        // Check if there is already a version committed after startTs (rw-edge to concurrent committer)
        VersionChain chain = memStore.get(key);
        if (chain != null) {
            Version committedAfter = chain.findCommittedAfter(startTs);
            if (committedAfter != null) {
                // Outgoing rw-edge: state --rw--> (committer)
                state.outConflict.set(true);
                if (state.inConflict.get()) {
                    state.mustAbort.set(true);
                }
            }
        }
    }

    /**
     * Validates an in-flight transaction before acquiring commit timestamp.
     *
     * @param txnId Transaction ID
     * @param startTs Snapshot start timestamp
     * @param writeKeys Set of keys modified in this transaction
     * @param isolationLevel Isolation level (SI or SSI)
     * @throws KvException.Conflict if a conflict or dangerous structure is detected
     */
    public void validate(long txnId, long startTs, Set<KeySlice> writeKeys, IsolationLevel isolationLevel) {
        // 1. SI Validation: First-Committer-Wins check on write set
        for (KeySlice key : writeKeys) {
            VersionChain chain = memStore.get(key);
            if (chain != null) {
                Version newer = chain.findCommittedAfter(startTs);
                if (newer != null) {
                    throw new KvException.Conflict(key.toByteArray(), newer.getBeginTs());
                }
            }
        }

        // 2. SSI Validation: check dangerous structures under SSI
        if (isolationLevel == IsolationLevel.SERIALIZABLE) {
            SsiTxnState myState = ssiTxns.get(txnId);
            if (myState != null) {
                if (myState.mustAbort.get() || (myState.inConflict.get() && myState.outConflict.get())) {
                    KeySlice sampleKey = writeKeys.isEmpty() ? null : writeKeys.iterator().next();
                    byte[] keyBytes = sampleKey != null ? sampleKey.toByteArray() : new byte[0];
                    throw new KvException.Conflict("Serializable conflict detected (dangerous rw-antidependency cycle)", keyBytes, startTs);
                }

                // Check active SIREAD locks on keys we are writing
                for (KeySlice key : writeKeys) {
                    Map<Long, SsiTxnState> readers = siReadLocks.get(key);
                    if (readers != null) {
                        for (SsiTxnState reader : readers.values()) {
                            if (reader.txnId != txnId && reader.startTs <= startTs) {
                                // rw-edge: reader --rw--> this(writer)
                                reader.outConflict.set(true);
                                myState.inConflict.set(true);

                                if (reader.inConflict.get()) {
                                    reader.mustAbort.set(true);
                                }
                                if (myState.outConflict.get() || (myState.inConflict.get() && myState.outConflict.get())) {
                                    myState.mustAbort.set(true);
                                    throw new KvException.Conflict("Serializable conflict detected (dangerous rw-antidependency cycle)", key.toByteArray(), startTs);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * Marks an SSI transaction as committed, retaining SIREAD locks until watermark advances.
     */
    public void markSsiCommitted(long txnId, long commitTs) {
        SsiTxnState state = ssiTxns.get(txnId);
        if (state != null) {
            state.committedTs = commitTs;
            state.isCommitted.set(true);
        }
    }

    /**
     * Cleans up SSI tracking state when a transaction aborts or is pruned past watermark.
     */
    public void unregisterSsiTxn(long txnId) {
        SsiTxnState state = ssiTxns.remove(txnId);
        if (state != null) {
            for (KeySlice key : state.readSet) {
                Map<Long, SsiTxnState> readers = siReadLocks.get(key);
                if (readers != null) {
                    readers.remove(txnId);
                    if (readers.isEmpty()) {
                        siReadLocks.remove(key, readers);
                    }
                }
            }
        }
    }

    /**
     * Prunes SSI transaction states older than the given watermark.
     */
    public void pruneSsi(long watermark) {
        for (SsiTxnState state : ssiTxns.values()) {
            if (state.isCommitted.get() && state.committedTs <= watermark) {
                unregisterSsiTxn(state.txnId);
            }
        }
    }

    /**
     * Internal tracking state for an SSI transaction.
     */
    private static final class SsiTxnState {
        final long txnId;
        final long startTs;
        volatile long committedTs = -1L;
        final AtomicBoolean isCommitted = new AtomicBoolean(false);
        final Set<KeySlice> readSet = ConcurrentHashMap.newKeySet();
        final AtomicBoolean inConflict = new AtomicBoolean(false);   // Tin --rw--> Tmid
        final AtomicBoolean outConflict = new AtomicBoolean(false);  // Tmid --rw--> Tout
        final AtomicBoolean mustAbort = new AtomicBoolean(false);

        SsiTxnState(long txnId, long startTs) {
            this.txnId = txnId;
            this.startTs = startTs;
        }
    }
}
