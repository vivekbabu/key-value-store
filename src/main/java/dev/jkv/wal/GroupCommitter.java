package dev.jkv.wal;

import dev.jkv.api.JkvOptions;
import dev.jkv.api.KvException;
import dev.jkv.api.SyncPolicy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Dedicated group committer background thread batching WAL appends and fsyncs (§5.3).
 *
 * <p>Concurrency & Virtual Threads (§6):</p>
 * <p>Runs on a dedicated OS platform thread ({@code Thread.ofPlatform()}) rather than a virtual thread,
 * because {@link java.nio.channels.FileChannel#force(boolean)} blocks at the OS syscall boundary and can
 * pin virtual thread carrier workers. Calling transactions (which may run on virtual or platform threads)
 * enqueue their commit intents into a lock-free queue and await completion on a lightweight future.</p>
 *
 * <p>Batching Window & Starvation Prevention (§5.3):</p>
 * <p>The committer loops draining all available pending commits up to a maximum batch size. If the queue
 * is empty, it waits up to {@code groupCommitWindowMicros} before issuing the batch write and single fsync.
 * This yields high throughput under heavy concurrency while bounding latency to under a few milliseconds.</p>
 */
public final class GroupCommitter implements AutoCloseable {

    private final WalWriter walWriter;
    private final JkvOptions options;

    private final BlockingQueue<CommitLogTask> commitQueue = new LinkedBlockingQueue<>();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicBoolean poisoned = new AtomicBoolean(false);
    private volatile Throwable poisonCause;

    private final Thread committerThread;

    public record LogItem(byte[] key, byte[] beforeImage, byte[] afterImage) {}

    public record CommitLogTask(
            long txnId,
            long commitTs,
            long prevLsn,
            boolean isAbort,
            List<LogItem> items,
            CompletableFuture<Long> future
    ) {}

    public GroupCommitter(WalWriter walWriter, JkvOptions options) {
        this.walWriter = Objects.requireNonNull(walWriter, "walWriter cannot be null");
        this.options = Objects.requireNonNull(options, "options cannot be null");

        this.committerThread = Thread.ofPlatform()
                .name("jkv-group-committer")
                .daemon(true)
                .start(this::runLoop);
    }

    public long submitCommit(long txnId, long commitTs, long prevLsn, List<LogItem> items) {
        checkNotPoisoned();
        CompletableFuture<Long> future = new CompletableFuture<>();
        commitQueue.add(new CommitLogTask(txnId, commitTs, prevLsn, false, items, future));

        try {
            return future.get();
        } catch (Exception e) {
            checkNotPoisoned();
            if (e.getCause() instanceof KvException kvEx) {
                throw kvEx;
            }
            throw new KvException.IoFailure("Group commit failed for transaction " + txnId, e);
        }
    }

    public void submitAbort(long txnId, long prevLsn) {
        if (poisoned.get()) {
            return;
        }
        CompletableFuture<Long> future = new CompletableFuture<>();
        commitQueue.add(new CommitLogTask(txnId, -1L, prevLsn, true, List.of(), future));
        try {
            future.get(5, TimeUnit.SECONDS);
        } catch (Exception ignored) {}
    }

    private void checkNotPoisoned() {
        if (poisoned.get()) {
            throw new KvException.IoFailure("WAL is poisoned due to earlier disk write failure", poisonCause);
        }
    }

    private void runLoop() {
        List<CommitLogTask> batch = new ArrayList<>(256);

        while (running.get() || !commitQueue.isEmpty()) {
            try {
                batch.clear();
                CommitLogTask first = commitQueue.poll(options.groupCommitWindowMicros(), TimeUnit.MICROSECONDS);
                if (first != null) {
                    batch.add(first);
                    commitQueue.drainTo(batch, 255);
                }

                if (batch.isEmpty()) {
                    continue;
                }

                processBatch(batch);

            } catch (InterruptedException e) {
                if (!running.get()) break;
            } catch (Throwable t) {
                failStop(t, batch);
            }
        }
    }

    private void processBatch(List<CommitLogTask> batch) throws IOException {
        for (CommitLogTask req : batch) {
            if (req.isAbort()) {
                long abortLsn = walWriter.appendRecord(lsn ->
                        WalRecord.createAbort(lsn, req.txnId(), req.prevLsn()));
                req.future().complete(abortLsn);
                continue;
            }

            long prevLsn = req.prevLsn();

            // Append UPDATE records for every modified key
            for (LogItem item : req.items()) {
                byte[] keyBytes = item.key();
                byte[] beforeImg = item.beforeImage();
                byte[] afterImg = item.afterImage();
                long currentPrev = prevLsn;

                long updateLsn = walWriter.appendRecord(lsn ->
                        WalRecord.createUpdate(lsn, req.txnId(), currentPrev, keyBytes, beforeImg, afterImg));
                prevLsn = updateLsn;
            }

            // Append COMMIT record
            long lastPrev = prevLsn;
            long commitLsn = walWriter.appendRecord(lsn ->
                    WalRecord.createCommit(lsn, req.txnId(), lastPrev, req.commitTs()));

            req.future().complete(commitLsn);
        }

        // Single fsync for the entire batch
        walWriter.sync(options.syncPolicy());
    }

    private void failStop(Throwable cause, List<CommitLogTask> currentBatch) {
        poisoned.set(true);
        poisonCause = cause;

        KvException.IoFailure failure = new KvException.IoFailure("WAL failure encountered; fail-stopping engine", cause);
        for (CommitLogTask req : currentBatch) {
            req.future().completeExceptionally(failure);
        }

        CommitLogTask queued;
        while ((queued = commitQueue.poll()) != null) {
            queued.future().completeExceptionally(failure);
        }
    }

    @Override
    public void close() {
        if (running.compareAndSet(true, false)) {
            committerThread.interrupt();
            try {
                committerThread.join(3000);
            } catch (InterruptedException ignored) {}
        }
    }

    public boolean isPoisoned() {
        return poisoned.get();
    }
}
