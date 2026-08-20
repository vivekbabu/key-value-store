package dev.jkv.api;

import java.nio.file.Path;
import java.util.Objects;

/**
 * Immutable configuration for a jkv store instance.
 * Constructed via {@link JkvOptions.Builder}.
 */
public final class JkvOptions {

    public static final int DEFAULT_MAX_KEY_BYTES = 4 * 1024;              // 4 KiB
    public static final int DEFAULT_MAX_VALUE_BYTES = 16 * 1024 * 1024;    // 16 MiB
    public static final long DEFAULT_WAL_SEGMENT_BYTES = 64L * 1024 * 1024;// 64 MiB
    public static final long DEFAULT_CHECKPOINT_INTERVAL_MS = 60_000L;     // 60 seconds
    public static final long DEFAULT_CHECKPOINT_WAL_BYTES = 32L * 1024 * 1024; // 32 MiB
    public static final long DEFAULT_GC_INTERVAL_MS = 1_000L;              // 1 second
    public static final long DEFAULT_GROUP_COMMIT_WINDOW_MICROS = 1_000L;  // 1 millisecond
    public static final SyncPolicy DEFAULT_SYNC_POLICY = SyncPolicy.FSYNC;
    public static final IsolationLevel DEFAULT_ISOLATION_LEVEL = IsolationLevel.SNAPSHOT;

    private final Path dataDir;
    private final SyncPolicy syncPolicy;
    private final long walSegmentBytes;
    private final long checkpointIntervalMs;
    private final long checkpointWalBytes;
    private final long gcIntervalMs;
    private final IsolationLevel defaultIsolation;
    private final int maxKeyBytes;
    private final int maxValueBytes;
    private final long groupCommitWindowMicros;
    private final boolean inMemoryOnly;

    private JkvOptions(Builder builder) {
        this.dataDir = builder.dataDir;
        this.syncPolicy = builder.syncPolicy;
        this.walSegmentBytes = builder.walSegmentBytes;
        this.checkpointIntervalMs = builder.checkpointIntervalMs;
        this.checkpointWalBytes = builder.checkpointWalBytes;
        this.gcIntervalMs = builder.gcIntervalMs;
        this.defaultIsolation = builder.defaultIsolation;
        this.maxKeyBytes = builder.maxKeyBytes;
        this.maxValueBytes = builder.maxValueBytes;
        this.groupCommitWindowMicros = builder.groupCommitWindowMicros;
        this.inMemoryOnly = builder.inMemoryOnly;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static JkvOptions forPath(Path dataDir) {
        return builder().dataDir(dataDir).build();
    }

    public static JkvOptions inMemory() {
        return builder().inMemoryOnly(true).build();
    }

    public Path dataDir() {
        return dataDir;
    }

    public SyncPolicy syncPolicy() {
        return syncPolicy;
    }

    public long walSegmentBytes() {
        return walSegmentBytes;
    }

    public long checkpointIntervalMs() {
        return checkpointIntervalMs;
    }

    public long checkpointWalBytes() {
        return checkpointWalBytes;
    }

    public long gcIntervalMs() {
        return gcIntervalMs;
    }

    public IsolationLevel defaultIsolation() {
        return defaultIsolation;
    }

    public int maxKeyBytes() {
        return maxKeyBytes;
    }

    public int maxValueBytes() {
        return maxValueBytes;
    }

    public long groupCommitWindowMicros() {
        return groupCommitWindowMicros;
    }

    public boolean inMemoryOnly() {
        return inMemoryOnly;
    }

    public static final class Builder {
        private Path dataDir;
        private SyncPolicy syncPolicy = DEFAULT_SYNC_POLICY;
        private long walSegmentBytes = DEFAULT_WAL_SEGMENT_BYTES;
        private long checkpointIntervalMs = DEFAULT_CHECKPOINT_INTERVAL_MS;
        private long checkpointWalBytes = DEFAULT_CHECKPOINT_WAL_BYTES;
        private long gcIntervalMs = DEFAULT_GC_INTERVAL_MS;
        private IsolationLevel defaultIsolation = DEFAULT_ISOLATION_LEVEL;
        private int maxKeyBytes = DEFAULT_MAX_KEY_BYTES;
        private int maxValueBytes = DEFAULT_MAX_VALUE_BYTES;
        private long groupCommitWindowMicros = DEFAULT_GROUP_COMMIT_WINDOW_MICROS;
        private boolean inMemoryOnly = false;

        public Builder dataDir(Path dataDir) {
            this.dataDir = dataDir;
            return this;
        }

        public Builder syncPolicy(SyncPolicy syncPolicy) {
            this.syncPolicy = Objects.requireNonNull(syncPolicy, "syncPolicy cannot be null");
            return this;
        }

        public Builder walSegmentBytes(long walSegmentBytes) {
            if (walSegmentBytes <= 0) {
                throw new IllegalArgumentException("walSegmentBytes must be positive: " + walSegmentBytes);
            }
            this.walSegmentBytes = walSegmentBytes;
            return this;
        }

        public Builder checkpointIntervalMs(long checkpointIntervalMs) {
            if (checkpointIntervalMs <= 0) {
                throw new IllegalArgumentException("checkpointIntervalMs must be positive");
            }
            this.checkpointIntervalMs = checkpointIntervalMs;
            return this;
        }

        public Builder checkpointWalBytes(long checkpointWalBytes) {
            if (checkpointWalBytes <= 0) {
                throw new IllegalArgumentException("checkpointWalBytes must be positive");
            }
            this.checkpointWalBytes = checkpointWalBytes;
            return this;
        }

        public Builder gcIntervalMs(long gcIntervalMs) {
            if (gcIntervalMs <= 0) {
                throw new IllegalArgumentException("gcIntervalMs must be positive");
            }
            this.gcIntervalMs = gcIntervalMs;
            return this;
        }

        public Builder defaultIsolation(IsolationLevel defaultIsolation) {
            this.defaultIsolation = Objects.requireNonNull(defaultIsolation, "defaultIsolation cannot be null");
            return this;
        }

        public Builder maxKeyBytes(int maxKeyBytes) {
            if (maxKeyBytes <= 0) {
                throw new IllegalArgumentException("maxKeyBytes must be positive");
            }
            this.maxKeyBytes = maxKeyBytes;
            return this;
        }

        public Builder maxValueBytes(int maxValueBytes) {
            if (maxValueBytes <= 0) {
                throw new IllegalArgumentException("maxValueBytes must be positive");
            }
            this.maxValueBytes = maxValueBytes;
            return this;
        }

        public Builder groupCommitWindowMicros(long groupCommitWindowMicros) {
            if (groupCommitWindowMicros < 0) {
                throw new IllegalArgumentException("groupCommitWindowMicros cannot be negative");
            }
            this.groupCommitWindowMicros = groupCommitWindowMicros;
            return this;
        }

        public Builder inMemoryOnly(boolean inMemoryOnly) {
            this.inMemoryOnly = inMemoryOnly;
            return this;
        }

        public JkvOptions build() {
            if (!inMemoryOnly && dataDir == null) {
                throw new IllegalArgumentException("dataDir must be set unless inMemoryOnly is enabled");
            }
            return new JkvOptions(this);
        }
    }
}
