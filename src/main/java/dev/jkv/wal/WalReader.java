package dev.jkv.wal;

import dev.jkv.api.KvException;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.zip.CRC32C;

/**
 * Sequential reader over WAL segment files supporting CRC validation and torn-tail handling (§5.3).
 */
public final class WalReader implements Iterator<WalRecord>, AutoCloseable {

    private final Path walDir;
    private final List<Integer> segmentNumbers;
    private int currentSegmentIndex = 0;
    private FileChannel currentChannel;
    private int currentSegmentNum = 0;
    private final long startLsn;

    private WalRecord nextRecord;
    private boolean closed = false;

    public WalReader(Path dataDir) throws IOException {
        this(dataDir, Lsn.NULL_LSN);
    }

    public WalReader(Path dataDir, long startLsn) throws IOException {
        this.walDir = dataDir.resolve("wal");
        this.startLsn = startLsn;
        this.segmentNumbers = discoverSegments();
        positionToStart();
        advance();
    }

    private List<Integer> discoverSegments() throws IOException {
        if (!Files.exists(walDir)) {
            return List.of();
        }
        List<Integer> list = new ArrayList<>();
        try (var stream = Files.list(walDir)) {
            var files = stream.filter(p -> p.toString().endsWith(".log")).toList();
            for (Path f : files) {
                String name = f.getFileName().toString();
                try {
                    int num = Integer.parseInt(name.replace(".log", ""));
                    list.add(num);
                } catch (NumberFormatException ignored) {}
            }
        }
        list.sort(Comparator.naturalOrder());
        return list;
    }

    private void positionToStart() throws IOException {
        if (segmentNumbers.isEmpty()) {
            return;
        }

        int targetSeg = startLsn == Lsn.NULL_LSN ? segmentNumbers.get(0) : Lsn.segmentNumber(startLsn);
        int targetOffset = startLsn == Lsn.NULL_LSN ? 0 : Lsn.fileOffset(startLsn);

        for (int i = 0; i < segmentNumbers.size(); i++) {
            int segNum = segmentNumbers.get(i);
            if (segNum >= targetSeg) {
                currentSegmentIndex = i;
                openSegment(segNum);
                if (segNum == targetSeg && targetOffset > 0) {
                    currentChannel.position(targetOffset);
                }
                return;
            }
        }
    }

    private void openSegment(int segNum) throws IOException {
        closeCurrentChannel();
        currentSegmentNum = segNum;
        Path path = walDir.resolve(Lsn.segmentFileName(segNum));
        if (Files.exists(path)) {
            currentChannel = FileChannel.open(path, StandardOpenOption.READ);
        }
    }

    private void closeCurrentChannel() throws IOException {
        if (currentChannel != null && currentChannel.isOpen()) {
            currentChannel.close();
            currentChannel = null;
        }
    }

    private void advance() {
        nextRecord = null;
        while (!closed && nextRecord == null) {
            if (currentChannel == null) {
                if (currentSegmentIndex < segmentNumbers.size()) {
                    try {
                        openSegment(segmentNumbers.get(currentSegmentIndex++));
                    } catch (IOException e) {
                        throw new KvException.IoFailure("Failed to open WAL segment", e);
                    }
                } else {
                    closed = true;
                    return;
                }
            }

            try {
                long filePos = currentChannel.position();
                long fileSize = currentChannel.size();
                long remainingBytes = fileSize - filePos;

                if (remainingBytes < WalRecord.HEADER_SIZE + WalRecord.CRC_SIZE) {
                    // Reached end of current segment file
                    currentSegmentIndex++;
                    if (currentSegmentIndex < segmentNumbers.size()) {
                        openSegment(segmentNumbers.get(currentSegmentIndex));
                        continue;
                    } else {
                        // End of latest segment; clean stop
                        closed = true;
                        return;
                    }
                }

                // Read header (32 bytes)
                ByteBuffer headerBuf = ByteBuffer.allocate(WalRecord.HEADER_SIZE).order(ByteOrder.LITTLE_ENDIAN);
                while (headerBuf.hasRemaining()) {
                    if (currentChannel.read(headerBuf) == -1) break;
                }
                headerBuf.flip();

                if (headerBuf.remaining() < WalRecord.HEADER_SIZE) {
                    handleTornTail();
                    return;
                }

                int payloadLen = headerBuf.getInt();
                if (payloadLen < 0 || payloadLen > 64 * 1024 * 1024) {
                    handleTornTailOrCorrupt("Invalid WAL record payload length: " + payloadLen);
                    return;
                }

                int totalRecordSize = WalRecord.HEADER_SIZE + payloadLen + WalRecord.CRC_SIZE;
                if (remainingBytes < totalRecordSize) {
                    // Record was cut off mid-write before crash
                    handleTornTail();
                    return;
                }

                byte typeCode = headerBuf.get();
                RecordType type;
                try {
                    type = RecordType.fromCode(typeCode);
                } catch (IllegalArgumentException e) {
                    handleTornTailOrCorrupt("Unknown record type code: " + typeCode);
                    return;
                }

                byte version = headerBuf.get();
                short flags = headerBuf.getShort();
                long lsn = headerBuf.getLong();
                long txnId = headerBuf.getLong();
                long prevLsn = headerBuf.getLong();

                // Read payload + CRC
                ByteBuffer restBuf = ByteBuffer.allocate(payloadLen + WalRecord.CRC_SIZE).order(ByteOrder.LITTLE_ENDIAN);
                while (restBuf.hasRemaining()) {
                    if (currentChannel.read(restBuf) == -1) break;
                }
                restBuf.flip();

                if (restBuf.remaining() < payloadLen + WalRecord.CRC_SIZE) {
                    handleTornTail();
                    return;
                }

                byte[] payload = new byte[payloadLen];
                restBuf.get(payload);
                int storedCrc = restBuf.getInt();

                // Verify CRC32C over [0, 32+N)
                CRC32C crc = new CRC32C();
                crc.update(headerBuf.array());
                crc.update(payload);
                int computedCrc = (int) crc.getValue();

                if (computedCrc != storedCrc) {
                    handleTornTailOrCorrupt(String.format(
                            "CRC32C checksum mismatch at LSN %d (stored=0x%08X, computed=0x%08X)",
                            lsn, storedCrc, computedCrc
                    ));
                    return;
                }

                nextRecord = new WalRecord(payloadLen, type, version, flags, lsn, txnId, prevLsn, payload, storedCrc);

            } catch (IOException e) {
                throw new KvException.IoFailure("Failed reading WAL record", e);
            }
        }
    }

    private boolean isLatestSegment() {
        return currentSegmentIndex >= segmentNumbers.size() - 1;
    }

    private void handleTornTail() {
        if (isLatestSegment()) {
            // Clean stop at torn write tail of latest segment
            closed = true;
            nextRecord = null;
        } else {
            throw new KvException.CorruptLog("Premature end-of-file in non-terminal WAL segment " + currentSegmentNum);
        }
    }

    private void handleTornTailOrCorrupt(String errorMsg) {
        if (isLatestSegment()) {
            // If corruption occurs at the tail of the latest segment, treat as torn write
            closed = true;
            nextRecord = null;
        } else {
            throw new KvException.CorruptLog(errorMsg);
        }
    }

    @Override
    public boolean hasNext() {
        return nextRecord != null;
    }

    @Override
    public WalRecord next() {
        if (nextRecord == null) {
            throw new NoSuchElementException("No more WAL records");
        }
        WalRecord cur = nextRecord;
        advance();
        return cur;
    }

    public List<WalRecord> readAll() {
        List<WalRecord> list = new ArrayList<>();
        while (hasNext()) {
            list.add(next());
        }
        return list;
    }

    @Override
    public void close() {
        closed = true;
        try {
            closeCurrentChannel();
        } catch (IOException ignored) {}
    }
}
