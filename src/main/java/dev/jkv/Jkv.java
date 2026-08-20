package dev.jkv;

import dev.jkv.api.Entry;
import dev.jkv.api.IsolationLevel;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.KvException;
import dev.jkv.api.Stats;
import dev.jkv.api.Txn;
import dev.jkv.gc.VersionGc;
import dev.jkv.recovery.Checkpointer;
import dev.jkv.recovery.RecoveryManager;
import dev.jkv.store.KeySlice;
import dev.jkv.store.MemStore;
import dev.jkv.txn.ConflictDetector;
import dev.jkv.txn.TimestampOracle;
import dev.jkv.txn.TxnContext;
import dev.jkv.txn.TxnManager;
import dev.jkv.txn.Watermark;
import dev.jkv.txn.WriteOp;
import dev.jkv.wal.GroupCommitter;
import dev.jkv.wal.WalRecord;
import dev.jkv.wal.WalWriter;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Main entry point and lifecycle bootstrap for the jkv transactional storage engine.
 */
public final class Jkv implements Kv {

    private final JkvOptions options;
    private final MemStore memStore;
    private final TimestampOracle oracle;
    private final Watermark watermark;
    private final ConflictDetector conflictDetector;
    private final TxnManager txnManager;

    private final WalWriter walWriter;
    private final GroupCommitter groupCommitter;
    private final Checkpointer checkpointer;
    private final VersionGc versionGc;
    private final RecoveryManager.RecoveryStats recoveryStats;

    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final FileChannel lockChannel;
    private final FileLock fileLock;

    private Jkv(JkvOptions options,
                MemStore memStore,
                TimestampOracle oracle,
                Watermark watermark,
                ConflictDetector conflictDetector,
                TxnManager txnManager,
                WalWriter walWriter,
                GroupCommitter groupCommitter,
                Checkpointer checkpointer,
                VersionGc versionGc,
                RecoveryManager.RecoveryStats recoveryStats,
                FileChannel lockChannel,
                FileLock fileLock) {
        this.options = options;
        this.memStore = memStore;
        this.oracle = oracle;
        this.watermark = watermark;
        this.conflictDetector = conflictDetector;
        this.txnManager = txnManager;
        this.walWriter = walWriter;
        this.groupCommitter = groupCommitter;
        this.checkpointer = checkpointer;
        this.versionGc = versionGc;
        this.recoveryStats = recoveryStats;
        this.lockChannel = lockChannel;
        this.fileLock = fileLock;
    }

    public static Jkv open(Path dataDir) {
        return open(JkvOptions.forPath(dataDir));
    }

    public static Jkv open(JkvOptions options) {
        Objects.requireNonNull(options, "options cannot be null");

        FileChannel lockChannel = null;
        FileLock fileLock = null;

        if (!options.inMemoryOnly() && options.dataDir() != null) {
            try {
                Files.createDirectories(options.dataDir());
                Path lockFilePath = options.dataDir().resolve("jkv.lock");
                lockChannel = FileChannel.open(lockFilePath,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.READ,
                        StandardOpenOption.WRITE);
                fileLock = lockChannel.tryLock();
                if (fileLock == null) {
                    lockChannel.close();
                    throw new KvException.IoFailure("Data directory is locked by another jkv process: " + options.dataDir());
                }
            } catch (IOException e) {
                if (lockChannel != null) {
                    try { lockChannel.close(); } catch (IOException ignored) {}
                }
                throw new KvException.IoFailure("Failed to acquire exclusive lock on data directory: " + options.dataDir(), e);
            }
        }

        MemStore memStore = new MemStore();
        TimestampOracle oracle = new TimestampOracle();
        Watermark watermark = new Watermark();
        ConflictDetector conflictDetector = new ConflictDetector(memStore);
        TxnManager txnManager = new TxnManager(oracle, watermark, conflictDetector, memStore, options);

        WalWriter walWriter = null;
        GroupCommitter groupCommitter = null;
        Checkpointer checkpointer = null;
        RecoveryManager.RecoveryStats recoveryStats = null;

        if (!options.inMemoryOnly() && options.dataDir() != null) {
            try {
                // Initialize WAL Writer
                walWriter = new WalWriter(options.dataDir(), options);

                // Run 3-Pass ARIES Recovery
                RecoveryManager recoveryManager = new RecoveryManager(options.dataDir(), memStore);
                recoveryStats = recoveryManager.recover(walWriter);

                // Advance oracle timestamp based on recovered log history
                if (recoveryStats != null) {
                    oracle.advanceTo(recoveryStats.recoveredCommitTs());
                }

                // Initialize Group Committer
                groupCommitter = new GroupCommitter(walWriter, options);

                // Hook group committer into transaction manager
                final GroupCommitter committerRef = groupCommitter;
                txnManager.setWalHook(new TxnManager.WalAppendHook() {
                    @Override
                    public long appendAndSync(TxnContext txn, long commitTs) {
                        List<GroupCommitter.LogItem> items = new ArrayList<>();
                        for (Map.Entry<KeySlice, WriteOp> entry : txn.getWriteSet().entrySet()) {
                            KeySlice key = entry.getKey();
                            WriteOp op = entry.getValue();
                            items.add(new GroupCommitter.LogItem(key.toByteArray(), op.beforeImageUnsafe(), op.valueUnsafe()));
                        }
                        long commitLsn = committerRef.submitCommit(txn.getTxnId(), commitTs, txn.getLastLsn(), items);
                        txn.setLastLsn(commitLsn);
                        return commitLsn;
                    }

                    @Override
                    public void appendAbort(TxnContext txn) {
                        committerRef.submitAbort(txn.getTxnId(), txn.getLastLsn());
                    }
                });

                // Initialize Checkpointer
                checkpointer = new Checkpointer(options.dataDir(), walWriter, memStore, options, () -> {
                    List<WalRecord.ActiveTxnInfo> list = new ArrayList<>();
                    for (TxnContext ctx : txnManager.getActiveTxns().values()) {
                        list.add(new WalRecord.ActiveTxnInfo(ctx.getTxnId(), ctx.getStartTs(), ctx.getFirstLsn(), ctx.getLastLsn()));
                    }
                    return list;
                });

            } catch (IOException e) {
                if (fileLock != null) {
                    try { fileLock.release(); } catch (Exception ignored) {}
                }
                if (lockChannel != null) {
                    try { lockChannel.close(); } catch (Exception ignored) {}
                }
                throw new KvException.RecoveryFailed("Failed to initialize or recover jkv store at " + options.dataDir(), e);
            }
        }

        // Initialize Version GC
        VersionGc versionGc = new VersionGc(memStore, watermark, oracle, conflictDetector, options);

        return new Jkv(options, memStore, oracle, watermark, conflictDetector, txnManager,
                walWriter, groupCommitter, checkpointer, versionGc, recoveryStats, lockChannel, fileLock);
    }

    private void checkNotClosed() {
        if (closed.get()) {
            throw new KvException.StoreClosed("jkv store instance is closed");
        }
    }

    @Override
    public Optional<byte[]> get(byte[] key) {
        checkNotClosed();
        try (Txn t = beginReadOnly()) {
            return t.get(key);
        }
    }

    @Override
    public void set(byte[] key, byte[] value) {
        checkNotClosed();
        try (Txn t = begin(options.defaultIsolation())) {
            t.set(key, value);
            t.commit();
        }
    }

    @Override
    public boolean delete(byte[] key) {
        checkNotClosed();
        try (Txn t = begin(options.defaultIsolation())) {
            boolean result = t.delete(key);
            t.commit();
            return result;
        }
    }

    @Override
    public Iterator<Entry> scan(byte[] from, byte[] toExclusive) {
        checkNotClosed();
        long snapshotTs = oracle.get();
        KeySlice fromSlice = from != null ? KeySlice.of(from) : null;
        KeySlice toSlice = toExclusive != null ? KeySlice.of(toExclusive) : null;
        return memStore.scan(fromSlice, toSlice, snapshotTs, 0L);
    }

    @Override
    public boolean exists(byte[] key) {
        checkNotClosed();
        try (Txn t = beginReadOnly()) {
            return t.exists(key);
        }
    }

    @Override
    public Txn begin() {
        return begin(options.defaultIsolation());
    }

    @Override
    public Txn begin(IsolationLevel level) {
        checkNotClosed();
        return txnManager.begin(level, false);
    }

    @Override
    public Txn beginReadOnly() {
        checkNotClosed();
        return txnManager.begin(IsolationLevel.SNAPSHOT, true);
    }

    @Override
    public Txn beginAt(long snapshotTs) {
        checkNotClosed();
        return txnManager.beginAt(snapshotTs);
    }

    @Override
    public void checkpoint() {
        checkNotClosed();
        if (checkpointer != null) {
            try {
                long wm = watermark.getWatermark(oracle.get());
                checkpointer.checkpoint(wm);
            } catch (IOException e) {
                throw new KvException.IoFailure("Manual checkpoint failed", e);
            }
        }
    }

    public long runGc() {
        checkNotClosed();
        return versionGc.runGcCycle();
    }

    @Override
    public Stats stats() {
        long bytesLogged = walWriter != null ? walWriter.getBytesLogged() : 0L;
        long fsyncs = walWriter != null ? walWriter.getFsyncCount() : 0L;
        long segments = walWriter != null ? walWriter.getCurrentSegmentNumber() : 0L;
        long reclaimed = versionGc != null ? versionGc.getReclaimedVersionCount() : 0L;

        return new Stats(
                txnManager.getCommitCount(),
                txnManager.getAbortCount(),
                txnManager.getConflictCount(),
                bytesLogged,
                fsyncs,
                reclaimed,
                watermark.oldestActiveSnapshotAgeMillis(System.currentTimeMillis()),
                txnManager.getActiveTxns().size(),
                memStore.keyCount(),
                segments
        );
    }

    public RecoveryManager.RecoveryStats getRecoveryStats() {
        return recoveryStats;
    }

    public TxnManager getTxnManager() {
        return txnManager;
    }

    public MemStore getMemStore() {
        return memStore;
    }

    public TimestampOracle getOracle() {
        return oracle;
    }

    public Watermark getWatermark() {
        return watermark;
    }

    public WalWriter getWalWriter() {
        return walWriter;
    }

    public VersionGc getVersionGc() {
        return versionGc;
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            // 1. Abort active transactions
            for (TxnContext txn : txnManager.getActiveTxns().values()) {
                try {
                    txn.close();
                } catch (Exception ignored) {}
            }

            // 2. Close GC background thread
            if (versionGc != null) {
                versionGc.close();
            }

            // 3. Close checkpointer background thread
            if (checkpointer != null) {
                checkpointer.close();
            }

            // 4. Close group committer
            if (groupCommitter != null) {
                groupCommitter.close();
            }

            // 5. Close WAL writer
            if (walWriter != null) {
                try {
                    walWriter.close();
                } catch (IOException ignored) {}
            }

            // 6. Release advisory file lock
            if (fileLock != null && fileLock.isValid()) {
                try {
                    fileLock.release();
                } catch (IOException ignored) {}
            }
            if (lockChannel != null && lockChannel.isOpen()) {
                try {
                    lockChannel.close();
                } catch (IOException ignored) {}
            }
        }
    }
}
