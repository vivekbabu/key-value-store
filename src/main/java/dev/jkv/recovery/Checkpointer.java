package dev.jkv.recovery;

import dev.jkv.api.JkvOptions;
import dev.jkv.api.KvException;
import dev.jkv.api.SyncPolicy;
import dev.jkv.store.MemStore;
import dev.jkv.wal.Lsn;
import dev.jkv.wal.WalRecord;
import dev.jkv.wal.WalWriter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Executes non-blocking fuzzy checkpoints and safe WAL log truncation (§5.4).
 */
public final class Checkpointer implements AutoCloseable {

    private final Path dataDir;
    private final Path snapDir;
    private final WalWriter walWriter;
    private final MemStore memStore;
    private final JkvOptions options;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread backgroundThread;

    public interface ActiveTxnSupplier {
        List<WalRecord.ActiveTxnInfo> getActiveTxns();
    }

    private final ActiveTxnSupplier activeTxnSupplier;

    public Checkpointer(Path dataDir,
                        WalWriter walWriter,
                        MemStore memStore,
                        JkvOptions options,
                        ActiveTxnSupplier activeTxnSupplier) {
        this.dataDir = Objects.requireNonNull(dataDir, "dataDir cannot be null");
        this.snapDir = dataDir.resolve("snap");
        this.walWriter = Objects.requireNonNull(walWriter, "walWriter cannot be null");
        this.memStore = Objects.requireNonNull(memStore, "memStore cannot be null");
        this.options = Objects.requireNonNull(options, "options cannot be null");
        this.activeTxnSupplier = Objects.requireNonNull(activeTxnSupplier, "activeTxnSupplier cannot be null");

        this.backgroundThread = Thread.ofPlatform()
                .name("jkv-checkpointer")
                .daemon(true)
                .start(this::runPeriodicCheckpoints);
    }

    /**
     * Executes a complete fuzzy checkpoint sequence (§5.4).
     *
     * @param watermark Current system watermark
     * @return The LSN of the created CHECKPOINT_BEGIN
     */
    public synchronized long checkpoint(long watermark) throws IOException {
        List<WalRecord.ActiveTxnInfo> activeTxns = activeTxnSupplier.getActiveTxns();

        // 1. Log CHECKPOINT_BEGIN
        long cpBeginLsn = walWriter.appendRecord(lsn ->
                WalRecord.createCheckpointBegin(lsn, watermark, activeTxns));

        // 2 & 3. Write snapshot and atomic rename
        SnapshotFile.writeSnapshot(snapDir, cpBeginLsn, watermark, memStore);

        // 4. Log CHECKPOINT_END and force WAL
        walWriter.appendRecord(lsn ->
                WalRecord.createCheckpointEnd(lsn, cpBeginLsn));
        walWriter.sync(SyncPolicy.FSYNC);

        // 5. Safe log truncation and old snapshot cleanup
        // Compute redoLsn: minimum firstLsn among active transactions at checkpoint, or cpBeginLsn
        long redoLsn = cpBeginLsn;
        for (WalRecord.ActiveTxnInfo info : activeTxns) {
            if (info.firstLsn() != Lsn.NULL_LSN && info.firstLsn() < redoLsn) {
                redoLsn = info.firstLsn();
            }
        }

        truncateOldWalSegments(redoLsn);
        cleanOldSnapshots(cpBeginLsn);

        return cpBeginLsn;
    }

    private void truncateOldWalSegments(long redoLsn) {
        int keepFromSegment = Lsn.segmentNumber(redoLsn);
        Path walDir = dataDir.resolve("wal");
        if (!Files.exists(walDir)) return;

        try (var stream = Files.list(walDir)) {
            var files = stream.filter(p -> p.toString().endsWith(".log")).toList();
            for (Path f : files) {
                String name = f.getFileName().toString();
                try {
                    int segNum = Integer.parseInt(name.replace(".log", ""));
                    // Delete segments strictly below the segment containing redoLsn
                    if (segNum < keepFromSegment) {
                        Files.deleteIfExists(f);
                    }
                } catch (Exception ignored) {}
            }
        } catch (IOException ignored) {}
    }

    private void cleanOldSnapshots(long currentSnapshotLsn) {
        if (!Files.exists(snapDir)) return;

        try (var stream = Files.list(snapDir)) {
            var files = stream.filter(p -> p.toString().endsWith(".snap")).toList();
            for (Path f : files) {
                String name = f.getFileName().toString();
                try {
                    long lsn = Long.parseLong(name.replace(".snap", ""));
                    if (lsn < currentSnapshotLsn) {
                        Files.deleteIfExists(f);
                    }
                } catch (Exception ignored) {}
            }
        } catch (IOException ignored) {}
    }

    private void runPeriodicCheckpoints() {
        while (running.get()) {
            try {
                Thread.sleep(options.checkpointIntervalMs());
                if (!running.get()) break;
                checkpoint(0L); // Watermark is supplied by manager
            } catch (InterruptedException e) {
                if (!running.get()) break;
            } catch (Exception ignored) {}
        }
    }

    @Override
    public void close() {
        if (running.compareAndSet(true, false)) {
            backgroundThread.interrupt();
            try {
                backgroundThread.join(3000);
            } catch (InterruptedException ignored) {}
        }
    }
}
