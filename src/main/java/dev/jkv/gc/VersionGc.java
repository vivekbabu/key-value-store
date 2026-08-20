package dev.jkv.gc;

import dev.jkv.api.JkvOptions;
import dev.jkv.store.KeySlice;
import dev.jkv.store.MemStore;
import dev.jkv.store.VersionChain;
import dev.jkv.txn.ConflictDetector;
import dev.jkv.txn.TimestampOracle;
import dev.jkv.txn.Watermark;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

/**
 * Background garbage collector pruning superseded MVCC versions older than the system watermark (§7).
 *
 * <p>Pruning Invariant (§7):</p>
 * <p>For any version chain, all versions with {@code endTs <= watermark} are reclaimed, except the
 * single newest version visible at the watermark boundary. Readers holding snapshots at or above
 * the watermark will never read pruned versions.</p>
 */
public final class VersionGc implements AutoCloseable {

    private final MemStore memStore;
    private final Watermark watermark;
    private final TimestampOracle oracle;
    private final ConflictDetector conflictDetector;
    private final JkvOptions options;

    private final LongAdder reclaimedCounter = new LongAdder();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread gcThread;

    public VersionGc(MemStore memStore,
                     Watermark watermark,
                     TimestampOracle oracle,
                     ConflictDetector conflictDetector,
                     JkvOptions options) {
        this.memStore = Objects.requireNonNull(memStore, "memStore cannot be null");
        this.watermark = Objects.requireNonNull(watermark, "watermark cannot be null");
        this.oracle = Objects.requireNonNull(oracle, "oracle cannot be null");
        this.conflictDetector = Objects.requireNonNull(conflictDetector, "conflictDetector cannot be null");
        this.options = Objects.requireNonNull(options, "options cannot be null");

        this.gcThread = Thread.ofPlatform()
                .name("jkv-version-gc")
                .daemon(true)
                .start(this::runLoop);
    }

    /**
     * Executes a single GC cycle across all version chains.
     *
     * @return Number of versions reclaimed in this cycle
     */
    public long runGcCycle() {
        long wm = watermark.getWatermark(oracle.get());
        conflictDetector.pruneSsi(wm);

        long cycleReclaimed = 0;
        for (Map.Entry<KeySlice, VersionChain> entry : memStore.rawIndex().entrySet()) {
            KeySlice key = entry.getKey();
            VersionChain chain = entry.getValue();

            int pruned = chain.prune(wm);
            if (pruned > 0) {
                cycleReclaimed += pruned;
                reclaimedCounter.add(pruned);
            }

            // Safe removal of fully-tombstoned chains
            if (chain.isFullyTombstoned(wm)) {
                memStore.removeIfFullyTombstoned(key, wm);
            }
        }
        return cycleReclaimed;
    }

    private void runLoop() {
        while (running.get()) {
            try {
                Thread.sleep(options.gcIntervalMs());
                if (!running.get()) break;
                runGcCycle();
            } catch (InterruptedException e) {
                if (!running.get()) break;
            } catch (Exception ignored) {}
        }
    }

    public long getReclaimedVersionCount() {
        return reclaimedCounter.sum();
    }

    @Override
    public void close() {
        if (running.compareAndSet(true, false)) {
            gcThread.interrupt();
            try {
                gcThread.join(3000);
            } catch (InterruptedException ignored) {}
        }
    }
}
