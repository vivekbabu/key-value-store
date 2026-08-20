package dev.jkv.wal;

import dev.jkv.api.JkvOptions;
import dev.jkv.api.KvException;
import dev.jkv.api.SyncPolicy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Manages physical Write-Ahead Log segment files, appends, rolling, and LSN generation (§5.3).
 */
public final class WalWriter implements AutoCloseable {

    private final Path walDir;
    private final JkvOptions options;

    private int currentSegmentNumber;
    private FileChannel currentChannel;
    private int currentFileOffset;
    private long lastWrittenLsn = Lsn.NULL_LSN;

    private final LongAdder bytesLoggedCounter = new LongAdder();
    private final LongAdder fsyncCounter = new LongAdder();

    public WalWriter(Path dataDir, JkvOptions options) throws IOException {
        this.options = Objects.requireNonNull(options, "options cannot be null");
        this.walDir = dataDir.resolve("wal");
        Files.createDirectories(walDir);
        initLatestSegment();
    }

    private void initLatestSegment() throws IOException {
        int highestSeg = 1;
        try (var stream = Files.list(walDir)) {
            var files = stream.filter(p -> p.toString().endsWith(".log")).toList();
            for (Path f : files) {
                String name = f.getFileName().toString();
                try {
                    int segNum = Integer.parseInt(name.replace(".log", ""));
                    if (segNum > highestSeg) {
                        highestSeg = segNum;
                    }
                } catch (NumberFormatException ignored) {}
            }
        }
        openSegment(highestSeg);
    }

    private void openSegment(int segmentNumber) throws IOException {
        this.currentSegmentNumber = segmentNumber;
        Path segPath = walDir.resolve(Lsn.segmentFileName(segmentNumber));
        boolean exists = Files.exists(segPath) && Files.size(segPath) > 0;

        this.currentChannel = FileChannel.open(segPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);

        if (exists) {
            this.currentFileOffset = (int) currentChannel.size();
            currentChannel.position(this.currentFileOffset);
        } else {
            this.currentFileOffset = 0;
            // Write SEGMENT_HEADER at offset 0
            WalRecord header = WalRecord.createSegmentHeader(
                    Lsn.of(currentSegmentNumber, 0),
                    currentSegmentNumber,
                    lastWrittenLsn
            );
            writeRecordDirect(header);
        }
    }

    public synchronized void rollSegment() throws IOException {
        if (currentChannel != null) {
            currentChannel.force(false);
            currentChannel.close();
        }
        openSegment(currentSegmentNumber + 1);
    }

    /**
     * Appends a record to the WAL segment, rolling if necessary, and returns its assigned LSN.
     */
    public synchronized long appendRecord(RecordFactory factory) throws IOException {
        int estimatedSize = factory.estimatedTotalSize();
        if (currentFileOffset + estimatedSize > options.walSegmentBytes()) {
            rollSegment();
        }

        long lsn = Lsn.of(currentSegmentNumber, currentFileOffset);
        WalRecord record = factory.create(lsn);
        writeRecordDirect(record);
        this.lastWrittenLsn = lsn;
        return lsn;
    }

    private void writeRecordDirect(WalRecord record) throws IOException {
        byte[] bytes = record.toByteArray();
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        while (buf.hasRemaining()) {
            currentChannel.write(buf);
        }
        currentFileOffset += bytes.length;
        bytesLoggedCounter.add(bytes.length);
    }

    /**
     * Synchronizes file channel buffers to disk according to the configured SyncPolicy.
     */
    public synchronized void sync(SyncPolicy syncPolicy) throws IOException {
        if (syncPolicy == SyncPolicy.FSYNC) {
            currentChannel.force(false);
            fsyncCounter.increment();
        }
    }

    public synchronized void forceFsync() throws IOException {
        currentChannel.force(false);
        fsyncCounter.increment();
    }

    public synchronized long getLastWrittenLsn() {
        return lastWrittenLsn;
    }

    public int getCurrentSegmentNumber() {
        return currentSegmentNumber;
    }

    public long getBytesLogged() {
        return bytesLoggedCounter.sum();
    }

    public long getFsyncCount() {
        return fsyncCounter.sum();
    }

    public Path getWalDir() {
        return walDir;
    }

    @Override
    public synchronized void close() throws IOException {
        if (currentChannel != null && currentChannel.isOpen()) {
            try {
                currentChannel.force(false);
            } catch (Exception ignored) {}
            currentChannel.close();
        }
    }

    @FunctionalInterface
    public interface RecordFactory {
        WalRecord create(long lsn);
        default int estimatedTotalSize() {
            return 256;
        }
    }
}
