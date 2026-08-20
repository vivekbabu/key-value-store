package dev.jkv.api;

/**
 * An immutable observability snapshot of the store's runtime counters and metrics.
 */
public record Stats(
        long commits,
        long aborts,
        long conflicts,
        long bytesLogged,
        long fsyncs,
        long gcReclaimedVersions,
        long oldestActiveSnapshotAgeMillis,
        int activeTransactionsCount,
        long totalKeys,
        long walSegmentsCount
) {
    @Override
    public String toString() {
        return String.format(
                "Stats[commits=%d, aborts=%d, conflicts=%d, bytesLogged=%d, fsyncs=%d, " +
                "gcReclaimed=%d, oldestSnapshotAgeMs=%d, activeTxns=%d, keys=%d, walSegments=%d]",
                commits, aborts, conflicts, bytesLogged, fsyncs,
                gcReclaimedVersions, oldestActiveSnapshotAgeMillis, activeTransactionsCount, totalKeys, walSegmentsCount
        );
    }
}
