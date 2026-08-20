package dev.jkv.api;

/**
 * Durability guarantee policies for transaction commits in the Write-Ahead Log (WAL).
 */
public enum SyncPolicy {
    /**
     * Group commit forces the FileChannel metadata and data to disk via fsync (force(false))
     * before commit() returns. Guarantees durability across OS crashes and power losses.
     */
    FSYNC,

    /**
     * Writes WAL records to the operating system buffer cache (write() syscall), but does not
     * explicitly invoke fsync. Survives JVM crashes, but un-flushed writes may be lost on OS crash or power cut.
     */
    OS_BUFFER,

    /**
     * Retains records in in-memory write buffers without forcing disk write on every commit.
     * Fastest throughput, lowest durability.
     */
    NONE
}
