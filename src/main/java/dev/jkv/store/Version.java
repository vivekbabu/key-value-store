package dev.jkv.store;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;

/**
 * An immutable-payload MVCC version node in a key's lock-free version chain.
 *
 * <p>Shared mutable fields & publication mechanism (§6):</p>
 * <ul>
 *   <li>{@code value}: {@code final} byte array, safely published via constructor and memory barriers. {@code null} denotes a tombstone.</li>
 *   <li>{@code beginTs}: {@code final} commit timestamp of the writer, or {@link #TXN_MARKER} if uncommitted.</li>
 *   <li>{@code endTs}: {@code volatile} long, modified via {@link #VH_END_TS} CAS. Represents the commit timestamp of the version that superseded this one; {@link #INF} if currently live.</li>
 *   <li>{@code writerTxnId}: {@code final} transaction ID of the writer (0 for committed recovery/system writes).</li>
 *   <li>{@code next}: {@code volatile} reference to the next older version in the chain, modified via {@link #VH_NEXT} CAS during GC pruning.</li>
 * </ul>
 */
public final class Version {

    public static final long TXN_MARKER = -1L;
    public static final long INF = Long.MAX_VALUE;

    public static final VarHandle VH_NEXT;
    public static final VarHandle VH_END_TS;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            VH_NEXT = lookup.findVarHandle(Version.class, "next", Version.class);
            VH_END_TS = lookup.findVarHandle(Version.class, "endTs", long.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    final byte[] value;        // null == tombstone; defensively copied or owned
    final long beginTs;        // commit timestamp of the writer, or TXN_MARKER
    volatile long endTs;       // commit ts of the version that superseded it; INF if live
    final long writerTxnId;    // set while uncommitted, for read-your-own-writes
    volatile Version next;     // older version in chain

    public Version(byte[] value, long beginTs, long endTs, long writerTxnId, Version next) {
        this.value = value != null ? value.clone() : null;
        this.beginTs = beginTs;
        this.endTs = endTs;
        this.writerTxnId = writerTxnId;
        this.next = next;
    }

    public Version(byte[] value, long beginTs, long endTs, long writerTxnId) {
        this(value, beginTs, endTs, writerTxnId, null);
    }

    /**
     * Pure visibility evaluation (§5.1).
     *
     * <p>Truth Table:</p>
     * <pre>
     *  Clause 1: My own uncommitted write
     *  | writerTxnId == txnId | endTs == INF | Clause 1 Result |
     *  | -------------------- | ------------ | --------------- |
     *  | true                 | true         | TRUE (Visible)  |
     *  | true                 | false        | FALSE (Overwritten within txn/rolled back) |
     *  | false                | *            | FALSE (Proceed to Clause 2) |
     *
     *  Clause 2: Committed before my snapshot and not superseded as of startTs
     *  | beginTs != TXN_MARKER | beginTs <= startTs | endTs > startTs | Clause 2 Result |
     *  | --------------------- | ------------------ | --------------- | --------------- |
     *  | false (uncommitted)   | *                  | *               | FALSE (Dirty)   |
     *  | true                  | false (future)     | *               | FALSE (Future)  |
     *  | true                  | true               | false (superseded) | FALSE (Dead) |
     *  | true                  | true               | true (live at startTs) | TRUE (Visible) |
     * </pre>
     *
     * <p>Why {@code beginTs <= startTs}: If a transaction committed at timestamp equal to {@code startTs},
     * its writes are part of the state as of {@code startTs}. A strict {@code <} would miss writes committed at {@code startTs}.</p>
     *
     * <p>Why {@code endTs > startTs}: A version is alive at {@code startTs} if its superseding version committed
     * strictly after {@code startTs}. If {@code endTs == startTs}, the newer version took effect at {@code startTs},
     * meaning this older version was already dead as of {@code startTs}. A {@code >=} comparison would cause both
     * this version and the new version to be considered live simultaneously, violating single-version visibility.</p>
     *
     * @param v Version to test
     * @param startTs Snapshot timestamp of reader
     * @param txnId Transaction ID of reader
     * @return true if visible to the snapshot; false otherwise
     */
    public static boolean visible(Version v, long startTs, long txnId) {
        if (v == null) {
            return false;
        }
        // Clause 1: uncommitted write by the calling transaction itself
        if (v.writerTxnId != 0 && v.writerTxnId == txnId && v.endTs == INF) {
            return true;
        }
        // Clause 2: committed prior to or at snapshot startTs, and not superseded by startTs
        return v.beginTs != TXN_MARKER
                && v.beginTs <= startTs
                && v.endTs > startTs;
    }

    public boolean isTombstone() {
        return value == null;
    }

    public byte[] getValue() {
        return value != null ? value.clone() : null;
    }

    public byte[] getValueUnsafe() {
        return value;
    }

    public long getBeginTs() {
        return beginTs;
    }

    public long getEndTs() {
        return endTs;
    }

    public long getWriterTxnId() {
        return writerTxnId;
    }

    public Version getNext() {
        return next;
    }

    /**
     * Atomically updates endTs using volatile CAS.
     */
    public boolean casEndTs(long expectedEndTs, long newEndTs) {
        return VH_END_TS.compareAndSet(this, expectedEndTs, newEndTs);
    }

    /**
     * Atomically unlinks next version using volatile CAS during GC.
     */
    public boolean casNext(Version expectedNext, Version newNext) {
        return VH_NEXT.compareAndSet(this, expectedNext, newNext);
    }

    @Override
    public String toString() {
        return "Version[begin=" + (beginTs == TXN_MARKER ? "TXN_MARKER" : beginTs) +
                ", end=" + (endTs == INF ? "INF" : endTs) +
                ", writerTxn=" + writerTxnId +
                ", isTombstone=" + isTombstone() + "]";
    }
}
