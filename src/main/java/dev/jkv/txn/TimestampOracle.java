package dev.jkv.txn;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Generates strictly monotonic commit timestamps and logical snapshot timestamps.
 *
 * <p>Why startTs does not increment (§5.2):</p>
 * <p>A reader takes a snapshot of the database state as of the current instant. Querying
 * {@link #get()} is a single volatile read on the atomic counter. Incrementing on every read
 * would create severe multi-core cache-line bouncing (atomic RMW) among read-only transactions,
 * bottlenecking throughput and burning 64-bit integer timestamp space unnecessarily.</p>
 *
 * <p>Monotonicity Guarantee (§5.2):</p>
 * <p>The entire MVCC model relies on commit timestamps being strictly monotonic: if transaction
 * B acquires its commitTs after transaction A acquired its commitTs, then {@code B.commitTs > A.commitTs}.
 * Combined with the happens-before edge of atomic CAS on version chain heads and {@link Watermark},
 * any transaction starting with {@code startTs >= A.commitTs} is guaranteed to observe A's writes.</p>
 */
public final class TimestampOracle {

    private final AtomicLong counter;

    public TimestampOracle() {
        this(0L);
    }

    public TimestampOracle(long initialTimestamp) {
        if (initialTimestamp < 0) {
            throw new IllegalArgumentException("initialTimestamp cannot be negative: " + initialTimestamp);
        }
        this.counter = new AtomicLong(initialTimestamp);
    }

    /**
     * Reads the current logical timestamp without incrementing (for reader startTs).
     */
    public long get() {
        return counter.get();
    }

    /**
     * Atomically increments and returns the next monotonic commit timestamp.
     */
    public long nextCommitTs() {
        long next = counter.incrementAndGet();
        if (next == Long.MAX_VALUE) {
            throw new IllegalStateException("Logical timestamp counter exhausted (Long.MAX_VALUE reached)");
        }
        return next;
    }

    /**
     * Advances the counter to at least {@code timestamp} (used during recovery).
     */
    public void advanceTo(long timestamp) {
        counter.accumulateAndGet(timestamp, Math::max);
    }
}
