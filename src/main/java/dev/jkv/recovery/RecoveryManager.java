package dev.jkv.recovery;

import dev.jkv.api.KvException;
import dev.jkv.api.SyncPolicy;
import dev.jkv.store.KeySlice;
import dev.jkv.store.MemStore;
import dev.jkv.wal.Lsn;
import dev.jkv.wal.RecordType;
import dev.jkv.wal.WalReader;
import dev.jkv.wal.WalRecord;
import dev.jkv.wal.WalWriter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

/**
 * Executes Three-Pass ARIES Recovery (§5.4):
 *
 * <ol>
 *   <li><b>Analysis Pass:</b> Scans forward from the last checkpoint to rebuild the Active Transaction Table (ATT)
 *       and identify in-flight loser transactions.</li>
 *   <li><b>Redo Pass (Repeating History):</b> Loads the newest snapshot and replays all log records (including losers)
 *       from redoLsn forward, restoring the exact pre-crash state.</li>
 *   <li><b>Undo Pass:</b> Traverses loser transactions backwards, applying before-images and writing Compensation Log Records (CLRs)
 *       with undoNextLSN so crash during recovery is completely safe and idempotent.</li>
 * </ol>
 */
public final class RecoveryManager {

    private final Path dataDir;
    private final MemStore memStore;

    public record RecoveryStats(
            long redoRecordsApplied,
            long undoRecordsApplied,
            int loserTxnCount,
            long recoveredCommitTs
    ) {}

    public static final class TxnRecoveryState {
        final long txnId;
        long startTs;
        long firstLsn;
        long lastLsn;
        final List<WalRecord> txnRecords = new ArrayList<>();

        public TxnRecoveryState(long txnId, long startTs, long firstLsn, long lastLsn) {
            this.txnId = txnId;
            this.startTs = startTs;
            this.firstLsn = firstLsn;
            this.lastLsn = lastLsn;
        }

        public long lastLsn() {
            return lastLsn;
        }
    }

    public RecoveryManager(Path dataDir, MemStore memStore) {
        this.dataDir = dataDir;
        this.memStore = memStore;
    }

    public RecoveryStats recover(WalWriter walWriter) throws IOException {
        Path snapDir = dataDir.resolve("snap");
        Path walDir = dataDir.resolve("wal");

        // 1. Find newest valid snapshot
        Path latestSnapPath = findLatestSnapshot(snapDir);
        SnapshotFile.SnapshotData snapshotData = null;
        long checkpointBeginLsn = Lsn.NULL_LSN;
        long redoLsn = Lsn.NULL_LSN;

        if (latestSnapPath != null) {
            snapshotData = SnapshotFile.readSnapshot(latestSnapPath);
            if (snapshotData != null) {
                checkpointBeginLsn = snapshotData.snapshotLsn();
                redoLsn = checkpointBeginLsn;
            }
        }

        // ==========================================
        // PASS 1: Analysis Pass
        // ==========================================
        Map<Long, TxnRecoveryState> att = new HashMap<>();
        Map<Long, Long> committedTxnTimestamps = new HashMap<>();
        Map<Long, WalRecord> recordByLsn = new HashMap<>();
        long maxObservedTs = 0L;

        if (Files.exists(walDir)) {
            try (WalReader reader = new WalReader(dataDir)) {
                while (reader.hasNext()) {
                    WalRecord record = reader.next();
                    recordByLsn.put(record.lsn(), record);

                    switch (record.type()) {
                        case CHECKPOINT_BEGIN -> {
                            var payload = record.parseCheckpointBeginPayload();
                            for (WalRecord.ActiveTxnInfo info : payload.activeTxns()) {
                                att.putIfAbsent(info.txnId(), new TxnRecoveryState(info.txnId(), info.startTs(), info.firstLsn(), info.lastLsn()));
                            }
                            if (redoLsn == Lsn.NULL_LSN || record.lsn() < redoLsn) {
                                redoLsn = record.lsn();
                            }
                        }
                        case BEGIN -> {
                            long startTs = 0L;
                            if (record.payloadUnsafe().length >= 8) {
                                startTs = record.parseCommitPayload();
                            }
                            att.put(record.txnId(), new TxnRecoveryState(record.txnId(), startTs, record.lsn(), record.lsn()));
                        }
                        case UPDATE -> {
                            TxnRecoveryState state = att.computeIfAbsent(record.txnId(),
                                    id -> new TxnRecoveryState(id, 0L, record.lsn(), record.lsn()));
                            state.lastLsn = record.lsn();
                            state.txnRecords.add(record);
                        }
                        case CLR -> {
                            TxnRecoveryState state = att.get(record.txnId());
                            if (state != null) {
                                state.lastLsn = record.lsn();
                                state.txnRecords.add(record);
                            }
                        }
                        case COMMIT -> {
                            long commitTs = record.parseCommitPayload();
                            committedTxnTimestamps.put(record.txnId(), commitTs);
                            maxObservedTs = Math.max(maxObservedTs, commitTs);
                            att.remove(record.txnId());
                        }
                        case ABORT -> {
                            att.remove(record.txnId());
                        }
                        default -> {}
                    }
                }
            }
        }

        // ==========================================
        // PASS 2: Redo Pass (Repeating History)
        // ==========================================
        long redoCount = 0;

        // Load snapshot base state
        if (snapshotData != null) {
            for (SnapshotFile.SnapshotEntry entry : snapshotData.entries()) {
                memStore.install(KeySlice.of(entry.key()), entry.value(), entry.beginTs());
                maxObservedTs = Math.max(maxObservedTs, entry.beginTs());
            }
        }

        // Replay WAL records from redoLsn forward
        if (Files.exists(walDir)) {
            try (WalReader reader = new WalReader(dataDir, redoLsn)) {
                while (reader.hasNext()) {
                    WalRecord record = reader.next();
                    if (record.type() == RecordType.UPDATE) {
                        var payload = record.parseUpdatePayload();
                        Long commitTs = committedTxnTimestamps.get(record.txnId());
                        long effectiveTs = commitTs != null ? commitTs : record.lsn();
                        memStore.install(KeySlice.of(payload.key()), payload.afterImage(), effectiveTs);
                        redoCount++;
                    } else if (record.type() == RecordType.CLR) {
                        var payload = record.parseClrPayload();
                        memStore.install(KeySlice.of(payload.key()), payload.redoImage(), record.lsn());
                        redoCount++;
                    }
                }
            }
        }

        // ==========================================
        // PASS 3: Undo Pass (Rollback Losers + CLRs)
        // ==========================================
        long undoCount = 0;
        int loserCount = att.size();

        PriorityQueue<TxnRecoveryState> loserPq = new PriorityQueue<>(
                Comparator.comparingLong(TxnRecoveryState::lastLsn).reversed()
        );
        loserPq.addAll(att.values());

        while (!loserPq.isEmpty()) {
            TxnRecoveryState loser = loserPq.poll();
            if (loser.lastLsn == Lsn.NULL_LSN) {
                // Txn is fully undone; write ABORT log record
                if (walWriter != null) {
                    walWriter.appendRecord(lsn -> WalRecord.createAbort(lsn, loser.txnId, Lsn.NULL_LSN));
                }
                continue;
            }

            WalRecord record = recordByLsn.get(loser.lastLsn);
            if (record == null) {
                continue;
            }

            if (record.type() == RecordType.UPDATE) {
                var payload = record.parseUpdatePayload();
                // Revert to before-image in MemStore
                memStore.install(KeySlice.of(payload.key()), payload.beforeImage(), record.lsn() + 1);
                undoCount++;

                // Write CLR with undoNextLsn = record.prevLsn()
                long prevLsn = record.prevLsn();
                if (walWriter != null) {
                    long clrLsn = walWriter.appendRecord(lsn ->
                            WalRecord.createClr(lsn, loser.txnId, loser.lastLsn, prevLsn, payload.key(), payload.beforeImage()));
                    loser.lastLsn = prevLsn;
                } else {
                    loser.lastLsn = prevLsn;
                }

                if (loser.lastLsn != Lsn.NULL_LSN) {
                    loserPq.add(loser);
                } else {
                    if (walWriter != null) {
                        walWriter.appendRecord(lsn -> WalRecord.createAbort(lsn, loser.txnId, Lsn.NULL_LSN));
                    }
                }
            } else if (record.type() == RecordType.CLR) {
                var clrPayload = record.parseClrPayload();
                loser.lastLsn = clrPayload.undoNextLsn();
                if (loser.lastLsn != Lsn.NULL_LSN) {
                    loserPq.add(loser);
                } else {
                    if (walWriter != null) {
                        walWriter.appendRecord(lsn -> WalRecord.createAbort(lsn, loser.txnId, Lsn.NULL_LSN));
                    }
                }
            } else {
                loser.lastLsn = record.prevLsn();
                if (loser.lastLsn != Lsn.NULL_LSN) {
                    loserPq.add(loser);
                }
            }
        }

        if (walWriter != null) {
            walWriter.sync(SyncPolicy.FSYNC);
        }

        return new RecoveryStats(redoCount, undoCount, loserCount, maxObservedTs);
    }

    private Path findLatestSnapshot(Path snapDir) {
        if (!Files.exists(snapDir)) {
            return null;
        }
        try (var stream = Files.list(snapDir)) {
            return stream.filter(p -> p.toString().endsWith(".snap"))
                    .max(Comparator.comparing(Path::getFileName))
                    .orElse(null);
        } catch (IOException e) {
            return null;
        }
    }
}
