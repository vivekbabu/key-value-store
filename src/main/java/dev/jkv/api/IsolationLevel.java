package dev.jkv.api;

/**
 * Supported transaction isolation levels in jkv.
 */
public enum IsolationLevel {
    /**
     * Snapshot Isolation (SI): A transaction observes state as of its start timestamp.
     * Concurrent modifications to the same key are resolved by first-committer-wins.
     * Prevents dirty reads, non-repeatable reads, phantoms, and lost updates; permits write skew.
     */
    SNAPSHOT,

    /**
     * Serializable Snapshot Isolation (SSI): Implements Cahill's algorithm by tracking
     * rw-anti-dependency conflicts at runtime to abort transactions that form dangerous structures.
     * Prevents all anomalies including write skew, providing full serializability.
     */
    SERIALIZABLE
}
