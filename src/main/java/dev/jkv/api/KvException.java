package dev.jkv.api;

import java.io.Serial;
import java.util.Arrays;

/**
 * Sealed exception hierarchy for jkv storage operations, conflicts, and failures.
 * Each subclass defines whether the calling transaction is retryable and whether
 * the underlying store instance remains usable.
 */
public abstract sealed class KvException extends RuntimeException {
    @Serial
    private static final long serialVersionUID = 1L;

    private final boolean retryable;
    private final boolean storeUsable;

    protected KvException(String message, boolean retryable, boolean storeUsable) {
        super(message);
        this.retryable = retryable;
        this.storeUsable = storeUsable;
    }

    protected KvException(String message, Throwable cause, boolean retryable, boolean storeUsable) {
        super(message, cause);
        this.retryable = retryable;
        this.storeUsable = storeUsable;
    }

    public boolean isRetryable() {
        return retryable;
    }

    public boolean isStoreUsable() {
        return storeUsable;
    }

    /**
     * Thrown when a transaction cannot commit due to first-committer-wins conflict (under SI)
     * or a dangerous rw-anti-dependency cycle (under SSI).
     * The transaction can be retried cleanly from the beginning.
     */
    public static final class Conflict extends KvException {
        @Serial
        private static final long serialVersionUID = 1L;
        private final byte[] conflictingKey;
        private final long winnerCommitTs;

        public Conflict(byte[] conflictingKey, long winnerCommitTs) {
            super(String.format("Write conflict on key %s; winning transaction committed at ts=%d",
                    Arrays.toString(conflictingKey), winnerCommitTs), true, true);
            this.conflictingKey = conflictingKey != null ? conflictingKey.clone() : new byte[0];
            this.winnerCommitTs = winnerCommitTs;
        }

        public Conflict(String message, byte[] conflictingKey, long winnerCommitTs) {
            super(message, true, true);
            this.conflictingKey = conflictingKey != null ? conflictingKey.clone() : new byte[0];
            this.winnerCommitTs = winnerCommitTs;
        }

        public byte[] getConflictingKey() {
            return conflictingKey.clone();
        }

        public long getWinnerCommitTs() {
            return winnerCommitTs;
        }
    }

    /**
     * Thrown when an operation is attempted on a closed or aborted transaction.
     */
    public static final class TxnClosed extends KvException {
        @Serial
        private static final long serialVersionUID = 1L;

        public TxnClosed(String message) {
            super(message, false, true);
        }
    }

    /**
     * Thrown when a key or value exceeds the configured size bounds.
     */
    public static final class ValueTooLarge extends KvException {
        @Serial
        private static final long serialVersionUID = 1L;

        public ValueTooLarge(String message) {
            super(message, false, true);
        }
    }

    /**
     * Thrown when a WAL record or snapshot has a corrupted CRC or invalid binary format.
     * The store is poisoned and closed to prevent propagating corrupt state.
     */
    public static final class CorruptLog extends KvException {
        @Serial
        private static final long serialVersionUID = 1L;

        public CorruptLog(String message) {
            super(message, false, false);
        }

        public CorruptLog(String message, Throwable cause) {
            super(message, cause, false, false);
        }
    }

    /**
     * Thrown when an I/O operation fails (e.g. disk write failure, fsync failure).
     * WAL write failures fail-stop the store into a poisoned state.
     */
    public static final class IoFailure extends KvException {
        @Serial
        private static final long serialVersionUID = 1L;

        public IoFailure(String message, Throwable cause) {
            super(message, cause, false, false);
        }

        public IoFailure(String message) {
            super(message, false, false);
        }
    }

    /**
     * Thrown when operations are invoked on a store that has been closed.
     */
    public static final class StoreClosed extends KvException {
        @Serial
        private static final long serialVersionUID = 1L;

        public StoreClosed(String message) {
            super(message, false, false);
        }
    }

    /**
     * Thrown when recovery from WAL/snapshots fails.
     */
    public static final class RecoveryFailed extends KvException {
        @Serial
        private static final long serialVersionUID = 1L;

        public RecoveryFailed(String message, Throwable cause) {
            super(message, cause, false, false);
        }

        public RecoveryFailed(String message) {
            super(message, false, false);
        }
    }
}
