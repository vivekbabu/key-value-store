package dev.jkv.store;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * A lock-free singly-linked list of {@link Version} nodes for a single key, ordered newest to oldest.
 *
 * <p>Concurrency & Memory Model (§6):</p>
 * <ul>
 *   <li>The head pointer {@link #head} is modified exclusively via {@link #VH_HEAD} CAS loops.</li>
 *   <li>GC unlinks older versions by CAS on {@link Version#next}.</li>
 *   <li>Superseded versions have their {@link Version#endTs} updated via CAS from {@link Version#INF} to commitTs.</li>
 * </ul>
 */
public final class VersionChain {

    private static final VarHandle VH_HEAD;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            VH_HEAD = lookup.findVarHandle(VersionChain.class, "head", Version.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private volatile Version head;

    public VersionChain() {
        this.head = null;
    }

    public VersionChain(Version initialHead) {
        this.head = initialHead;
    }

    public Version getHead() {
        return head;
    }

    public boolean casHead(Version expected, Version update) {
        return VH_HEAD.compareAndSet(this, expected, update);
    }

    /**
     * Atomically installs a new committed version as the head of the chain and marks
     * the previously active head as superseded at {@code commitTs}.
     *
     * @param value Byte array value or null for tombstone
     * @param commitTs Monotonic commit timestamp
     * @return The installed Version node
     */
    public Version installCommitted(byte[] value, long commitTs) {
        while (true) {
            Version oldHead = this.head;
            Version newVersion = new Version(value, commitTs, Version.INF, 0L, oldHead);
            if (casHead(oldHead, newVersion)) {
                // If there was a previous head that was live (endTs == INF), mark it superseded
                if (oldHead != null) {
                    oldHead.casEndTs(Version.INF, commitTs);
                }
                return newVersion;
            }
        }
    }

    /**
     * Traverses the chain from newest to oldest, returning the first version visible to
     * the transaction with snapshot {@code startTs} and {@code txnId}.
     *
     * @param startTs Reader's snapshot timestamp
     * @param txnId Reader's transaction ID (0 for pure snapshots)
     * @return The visible {@link Version}, or {@code null} if no version is visible
     */
    public Version findVisible(long startTs, long txnId) {
        Version curr = this.head;
        while (curr != null) {
            if (Version.visible(curr, startTs, txnId)) {
                return curr;
            }
            curr = curr.next;
        }
        return null;
    }

    /**
     * Inspects the latest committed version to check if a conflicting write committed after {@code startTs}.
     *
     * @param startTs Reader's snapshot timestamp
     * @return The conflicting Version if one exists with beginTs > startTs; null otherwise
     */
    public Version findCommittedAfter(long startTs) {
        Version curr = this.head;
        while (curr != null) {
            if (curr.beginTs != Version.TXN_MARKER && curr.beginTs > startTs) {
                return curr;
            }
            curr = curr.next;
        }
        return null;
    }

    /**
     * Prunes versions older than the given {@code watermark}.
     *
     * <p>Pruning Rule (§7):
     * Retains all versions with {@code beginTs > watermark}.
     * The first (newest) version encountered with {@code beginTs <= watermark} is the
     * active version visible to any reader at or after the watermark. Its {@code next} pointer
     * is CAS'd to {@code null}, reclaiming all older superseded versions.</p>
     *
     * @param watermark Minimum active startTs across the system
     * @return Number of versions reclaimed
     */
    public int prune(long watermark) {
        Version curr = this.head;
        while (curr != null) {
            // If this version was committed at or before watermark, it is the boundary version
            if (curr.beginTs != Version.TXN_MARKER && curr.beginTs <= watermark) {
                // All versions strictly behind curr are older than watermark and can be unlinked
                Version toReclaim = curr.next;
                if (toReclaim != null) {
                    if (curr.casNext(toReclaim, null)) {
                        int count = 0;
                        while (toReclaim != null) {
                            count++;
                            toReclaim = toReclaim.next;
                        }
                        return count;
                    }
                }
                return 0;
            }
            curr = curr.next;
        }
        return 0;
    }

    /**
     * Returns true if the chain currently has no live versions visible at or after {@code watermark}
     * (i.e. the head version is a tombstone and was committed <= watermark).
     */
    public boolean isFullyTombstoned(long watermark) {
        Version curr = this.head;
        return curr != null && curr.isTombstone() && curr.beginTs != Version.TXN_MARKER && curr.beginTs <= watermark && curr.next == null;
    }

    /**
     * Returns an immutable list of all versions currently in the chain (for REPL DUMP and diagnostics).
     */
    public List<Version> dump() {
        List<Version> list = new ArrayList<>();
        Version curr = this.head;
        while (curr != null) {
            list.add(curr);
            curr = curr.next;
        }
        return Collections.unmodifiableList(list);
    }
}
