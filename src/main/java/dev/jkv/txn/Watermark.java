package dev.jkv.txn;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tracks the low watermark of active transaction snapshot timestamps across the system.
 *
 * <p>Data structure (§7):</p>
 * <p>Uses a {@link ConcurrentSkipListMap} mapping {@code startTs -> AtomicInteger} (reference count).
 * Querying the lowest active timestamp is an O(1) peek at {@link ConcurrentSkipListMap#firstKey()},
 * and registration/deregistration is O(log A) where A is the number of distinct active snapshot timestamps.</p>
 */
public final class Watermark {

    private final ConcurrentSkipListMap<Long, AtomicInteger> activeSnapshots = new ConcurrentSkipListMap<>();
    private final ConcurrentHashMap<Long, Long> snapshotStartTimes = new ConcurrentHashMap<>();

    /**
     * Registers an active transaction's snapshot start timestamp and wall-clock start time.
     */
    public void register(long startTs, long wallClockMs) {
        activeSnapshots.compute(startTs, (ts, count) -> {
            if (count == null) {
                return new AtomicInteger(1);
            }
            count.incrementAndGet();
            return count;
        });
        snapshotStartTimes.putIfAbsent(startTs, wallClockMs);
    }

    /**
     * Deregisters a transaction when it commits or aborts.
     */
    public void deregister(long startTs) {
        activeSnapshots.computeIfPresent(startTs, (ts, count) -> {
            if (count.decrementAndGet() <= 0) {
                snapshotStartTimes.remove(startTs);
                return null; // removes key from ConcurrentSkipListMap
            }
            return count;
        });
    }

    /**
     * Returns the minimum active start timestamp, or {@code fallbackCurrentTs} if no transactions are active.
     */
    public long getWatermark(long fallbackCurrentTs) {
        try {
            Long lowest = activeSnapshots.firstKey();
            return lowest != null ? lowest : fallbackCurrentTs;
        } catch (Exception e) {
            return fallbackCurrentTs;
        }
    }

    /**
     * Computes the age in milliseconds of the oldest active snapshot relative to {@code currentWallClockMs}.
     * Returns 0 if no transactions are active.
     */
    public long oldestActiveSnapshotAgeMillis(long currentWallClockMs) {
        try {
            Long lowest = activeSnapshots.firstKey();
            if (lowest == null) {
                return 0L;
            }
            Long startTime = snapshotStartTimes.get(lowest);
            if (startTime == null) {
                return 0L;
            }
            long age = currentWallClockMs - startTime;
            return Math.max(0L, age);
        } catch (Exception e) {
            return 0L;
        }
    }

    public int activeSnapshotCount() {
        return activeSnapshots.size();
    }
}
