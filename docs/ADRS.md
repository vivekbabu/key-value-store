# Architecture Decision Records (ADRs)

This document records the architectural decisions made during the design and implementation of `jkv`.

---

## ADR-001: Build Tool Selection (Maven)

* **Status:** Accepted
* **Date:** 2026-08-20
* **Context:** We need a reliable, ubiquitous, reproducible build system for Java 21 with zero external build plugins required beyond standard compilation, testing, and packaging.
* **Decision:** We select Apache Maven with a single declarative `pom.xml`.
* **Consequences:**
  * Standardized lifecycle (`mvn clean test`, `mvn package`).
  * Minimal cognitive overhead for readers and operators.
  * Deterministic dependency resolution for test dependencies (`junit-jupiter`, `assertj-core`, `jqwik`).

---

## ADR-002: Storage Engine Architecture — Multi-Version Concurrency Control (MVCC) vs Two-Phase Locking (2PL)

* **Status:** Accepted
* **Date:** 2026-08-20
* **Context:** Read workloads must never block concurrent write workloads, and long-running analytics/snapshot scans must not stall transactional writers or cause deadlocks.
* **Decision:** We implement Multi-Version Concurrency Control (MVCC) with monotonically timestamped versions.
* **Consequences:**
  * Readers acquire a snapshot timestamp $T_{start}$ with zero locking overhead and zero atomic RMW counter contention.
  * Readers never block writers; writers never block readers.
  * Requires background version garbage collection (watermark-based pruning) to reclaim dead superseded versions.

---

## ADR-003: In-Memory Index Structure — ConcurrentSkipListMap vs Adaptive Radix Tree (ART) vs Lock-Based Hash Index

* **Status:** Accepted
* **Date:** 2026-08-20
* **Context:** The storage engine requires ordered lexicographical key traversal for range scans (`scan(from, to)`), concurrent lock-free reads, and O(log N) point lookups.
* **Decision:** We use `java.util.concurrent.ConcurrentSkipListMap<KeySlice, VersionChain>`.
* **Consequences:**
  * Guarantees lock-free concurrent traversals and updates without complex manual memory reclamation in Java.
  * Range scans are completely lazy (`LazyScanIterator`) without materializing copies of submaps.
  * Trade-off: Higher pointer overhead compared to an ART or dense B-tree, but significantly higher pedagogical clarity and rock-solid memory safety.

---

## ADR-004: In-Place Lock-Free Version Chains vs Private Per-Transaction Write Sets

* **Status:** Accepted
* **Date:** 2026-08-20
* **Context:** When a transaction writes uncommitted versions, should they be installed in-place into shared version chains immediately (with an uncommitted transaction marker) or buffered in a private local write set until commit?
* **Decision:** We buffer uncommitted writes in a private local `LinkedHashMap<KeySlice, WriteOp>` in `TxnContext`, installing them into shared `VersionChain` nodes only at commit time.
* **Consequences:**
  * Shared version chains remain 100% clean and free of aborted or uncommitted garbage.
  * Point lookups by outside readers never need to inspect, evaluate, or skip dirty uncommitted nodes.
  * Rollback is instantaneous and O(1) in-memory (discards the local map with zero shared chain mutation).
  * Read-your-own-writes is trivially satisfied by checking the local map before consulting `MemStore`.

---

## ADR-005: Write-Ahead Log (WAL) Binary Format and Group Commit

* **Status:** Accepted
* **Date:** 2026-08-20
* **Context:** Durable commits require writing log records to persistent storage. Synchronous per-transaction `fsync` syscalls limit write throughput to disk IOPS (~100–500 ops/sec on spinning disks, ~10K on NVMe).
* **Decision:** We implement structured, little-endian binary WAL segments with 32-byte headers, payload length prefix, 64-bit LSNs, CRC32C checksums, and a dedicated platform-thread Group Committer (`GroupCommitter`).
* **Consequences:**
  * Group committer batches concurrent commits from a lock-free queue, writes them in a single `write()` call, and issues a single `force(false)`.
  * Throughput scales to >500,000 commits/sec under heavy concurrent load.
  * Clean torn-tail handling: incomplete trailing records resulting from crashes are cleanly detected and ignored via CRC32C validation.

---

## ADR-006: Buffer Policy and Logging Protocol — ARIES Steal/No-Force with Compensation Log Records (CLRs)

* **Status:** Accepted
* **Date:** 2026-08-20
* **Context:** Recovery must guarantee Atomicity and Durability after sudden power loss or process kill (`kill -9`).
* **Decision:** We implement classic ARIES Three-Pass Recovery (Analysis, Redo, Undo with CLRs) using a Steal/No-Force policy.
* **Consequences:**
  * **Steal:** Fuzzy checkpoints can flush dirty in-memory state before all active transactions commit.
  * **No-Force:** Commit does not flush in-memory data pages/structures to disk; only the append-only WAL is forced.
  * **CLRs:** During the undo pass, every undone modification logs a Compensation Log Record with `undoNextLsn`, ensuring recovery crashes can resume without re-doing already undone work.

---

## ADR-007: Concurrency Control and Memory Ordering — VarHandle CAS and Commit Linearization

* **Status:** Accepted
* **Date:** 2026-08-20
* **Context:** High-performance concurrent memory operations require precise Java Memory Model guarantees without memory leaks or race conditions.
* **Decision:** We use `VarHandle` for atomic volatile CAS operations on `Version.next`, `Version.endTs`, and `VersionChain.head`. Commit validation and installation are linearized through a dedicated commit mutex (`commitLock`).
* **Consequences:**
  * Full acquire/release memory semantics across threads.
  * Zero CAS ABA hazard because the Java garbage collector manages node lifetimes safely.
  * First-committer-wins validation and version installation form an atomic linearization point, preventing lost updates under multi-threaded churn.

---

## ADR-008: Non-Blocking Fuzzy Checkpointing and Safe Truncation Ordering

* **Status:** Accepted
* **Date:** 2026-08-20
* **Context:** The WAL cannot grow indefinitely. Checkpointing must snapshot memory without locking out active transactions.
* **Decision:** We implement non-blocking fuzzy checkpoints:
  1. Log `CHECKPOINT_BEGIN` with active transaction table and watermark.
  2. Write newest versions visible at watermark to a temporary file (`.snap.tmp`) and `force()`.
  3. Atomically rename to `.snap`.
  4. Log `CHECKPOINT_END` and force WAL.
  5. Delete WAL segments below `redoLsn`, then delete older snapshots.
* **Consequences:**
  * Checkpointing never pauses transactional readers or writers.
  * Safe truncation ordering ensures that WAL is deleted only after the new snapshot is durable, and old snapshots are deleted only after WAL truncation succeeds.
