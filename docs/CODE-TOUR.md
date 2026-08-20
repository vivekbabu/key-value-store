# Guided Code Tour of jkv

This document provides a linear, pedagogical walkthrough of the `jkv` codebase for software engineers who want to understand database engine internals from first principles.

---

## 1. Suggested Reading Order

Do not read the files alphabetically. Read them in the dependency order that builds the core concepts step by step:

1. **`dev.jkv.api.Kv` & `Txn`:** The user-facing contract and transaction semantics.
2. **`dev.jkv.store.KeySlice` & `Version`:** The immutable byte wrapper and the pure MVCC visibility rule.
3. **`dev.jkv.store.VersionChain` & `MemStore`:** Lock-free CAS chains and the skip-list index.
4. **`dev.jkv.txn.TimestampOracle` & `Watermark`:** Logical time, monotonicity, and snapshot tracking.
5. **`dev.jkv.txn.ConflictDetector` & `TxnManager`:** First-committer-wins, Cahill's SSI, and the 7-step commit protocol.
6. **`dev.jkv.wal.WalRecord`, `WalWriter`, `GroupCommitter`:** Binary layout, hardware-accelerated CRC32C, and batched fsyncs.
7. **`dev.jkv.recovery.SnapshotFile`, `Checkpointer`, `RecoveryManager`:** Fuzzy snapshotting and 3-pass ARIES recovery with CLRs.
8. **`dev.jkv.gc.VersionGc`:** Watermark-driven version unlinking and tombstone reclamation.
9. **`dev.jkv.cli.Repl` & `Jkv`:** Multi-session REPL and engine bootstrap facade.

---

## 2. Package Architecture Boundaries

| Package | Responsibility | Forbidden From Knowing | 3 Most Important Types |
| :--- | :--- | :--- | :--- |
| `dev.jkv.api` | Public interfaces, exceptions, configuration records. | Internal storage, WAL, recovery, GC. | `Kv`, `Txn`, `KvException` |
| `dev.jkv.store` (L4) | In-memory MVCC index and lock-free version chains. | WAL (L3), TxnManager (L5), Recovery (L2), GC, CLI. | `MemStore`, `VersionChain`, `Version` |
| `dev.jkv.wal` (L3) | Physical binary WAL layout, segment rolling, group commit. | MemStore (L4), TxnManager (L5), Recovery (L2), GC, CLI. | `WalRecord`, `GroupCommitter`, `WalReader` |
| `dev.jkv.recovery` (L2) | ARIES 3-pass crash recovery and fuzzy checkpoints. | TxnManager (L5), Version GC, CLI. | `RecoveryManager`, `Checkpointer`, `SnapshotFile` |
| `dev.jkv.txn` (L5) | Transaction orchestration, conflict detection, watermarks. | Recovery (L2), Version GC, CLI. | `TxnManager`, `ConflictDetector`, `TxnContext` |
| `dev.jkv.gc` | Background pruning of dead MVCC versions. | WAL (L3), Recovery (L2), CLI. | `VersionGc` |
| `dev.jkv.cli` | Interactive console and TCP multi-client server. | — (L6 top layer) | `Repl`, `ReplSession` |

---

## 3. Line-by-Line Annotations of Critical Code

### 3.1 The Visibility Function (`Version.java`)

```java
1: public static boolean visible(Version v, long startTs, long txnId) {
2:     if (v == null) {
3:         return false;
4:     }
5:     if (v.writerTxnId != 0 && v.writerTxnId == txnId && v.endTs == INF) {
6:         return true;
7:     }
8:     return v.beginTs != TXN_MARKER
9:             && v.beginTs <= startTs
10:            && v.endTs > startTs;
11: }
```
**Commentary:**
* **Lines 2–4:** Guard against null version nodes (e.g. empty version chains).
* **Lines 5–7:** Clause 1 (Read-Your-Own-Writes). If the version was written by the calling transaction (`v.writerTxnId == txnId`) and has not been superseded within that transaction (`v.endTs == INF`), it is immediately visible to the writer even before commit.
* **Line 8:** Ensures uncommitted writes by *other* transactions (`beginTs == TXN_MARKER`) are never visible, preventing dirty reads.
* **Line 9:** `v.beginTs <= startTs` guarantees that any transaction committed at or before this reader's start timestamp is visible. A strict `<` would incorrectly hide transactions committed at `startTs`.
* **Line 10:** `v.endTs > startTs` ensures that the version had not been superseded prior to or at `startTs`. If `endTs == startTs`, the superseding version took effect at `startTs`, making this version already dead.

---

### 3.2 Lock-Free Version Chain CAS Insertion (`VersionChain.java`)

```java
1: public Version installCommitted(byte[] value, long commitTs) {
2:     while (true) {
3:         Version oldHead = this.head;
4:         Version newVersion = new Version(value, commitTs, Version.INF, 0L, oldHead);
5:         if (casHead(oldHead, newVersion)) {
6:             if (oldHead != null) {
7:                 oldHead.casEndTs(Version.INF, commitTs);
8:             }
9:             return newVersion;
10:        }
11:    }
12: }
```
**Commentary:**
* **Line 2:** Lock-free CAS retry loop.
* **Line 3:** Reads volatile `head` pointer.
* **Line 4:** Creates new immutable `Version` node whose `next` pointer references `oldHead`.
* **Line 5:** Atomically installs `newVersion` as the new head via `VarHandle` CAS (`VH_HEAD.compareAndSet(this, oldHead, newVersion)`).
* **Lines 6–8:** Once the new head is installed, updates the superseded version's `endTs` from `INF` to `commitTs` via `VH_END_TS` CAS.

---

### 3.3 The Commit Protocol (`TxnManager.java`)

```java
1: public void commit(TxnContext txn) {
2:     Map<KeySlice, WriteOp> writeSet = txn.getWriteSet();
3:     if (writeSet.isEmpty() || txn.isReadOnly()) {
4:         cleanupOnCommit(txn, txn.getStartTs());
5:         commitCounter.increment();
6:         return;
7:     }
8:     commitLock.lock();
9:     long commitTs = -1L;
10:    try {
11:        conflictDetector.validate(txn.getTxnId(), txn.getStartTs(), writeSet.keySet(), txn.getIsolationLevel());
12:        commitTs = oracle.nextCommitTs();
13:        txn.setCommitTs(commitTs);
14:        if (walHook != null) {
15:            walHook.appendAndSync(txn, commitTs);
16:        }
17:        for (Map.Entry<KeySlice, WriteOp> entry : writeSet.entrySet()) {
18:            memStore.install(entry.getKey(), entry.getValue().valueUnsafe(), commitTs);
19:        }
20:        commitCounter.increment();
21:        cleanupOnCommit(txn, commitTs);
22:    } catch (KvException.Conflict e) {
23:        conflictCounter.increment();
24:        cleanupOnAbort(txn);
25:        throw e;
26:    } finally {
27:        commitLock.unlock();
28:    }
29: }
```
**Commentary:**
* **Lines 3–7:** Fast path for read-only or empty commits (zero log overhead, zero timestamp allocated).
* **Line 8:** `commitLock.lock()` linearizes validation, timestamp acquisition, and installation.
* **Line 11:** Validates first-committer-wins under SI and dangerous rw-anti-dependency structures under SSI.
* **Line 12:** Acquires monotonic commit timestamp.
* **Lines 14–16:** Appends `UPDATE` and `COMMIT` records to WAL and awaits durability from `GroupCommitter` (WAL rule).
* **Lines 17–19:** Installs new versions into shared in-memory chains (Linearization point of visibility).
* **Line 21:** Publishes commit to active tables and advances watermark.

---

### 3.4 The Group Commit Loop (`GroupCommitter.java`)

```java
1: private void runLoop() {
2:     List<CommitLogTask> batch = new ArrayList<>(256);
3:     while (running.get() || !commitQueue.isEmpty()) {
4:         try {
5:             batch.clear();
6:             CommitLogTask first = commitQueue.poll(options.groupCommitWindowMicros(), TimeUnit.MICROSECONDS);
7:             if (first != null) {
8:                 batch.add(first);
9:                 commitQueue.drainTo(batch, 255);
10:            }
11:            if (batch.isEmpty()) continue;
12:            processBatch(batch);
13:        } catch (Throwable t) {
14:            failStop(t, batch);
15:        }
16:    }
17: }
```
**Commentary:**
* **Line 1:** Runs on a dedicated platform thread (`jkv-group-committer`) to prevent virtual-thread carrier pinning during blocking `fsync` calls.
* **Lines 6–10:** Batches up to 256 concurrent commit requests, waiting up to `groupCommitWindowMicros` if the queue is temporarily empty.
* **Line 12:** Appends all batch records to the WAL segment in memory and issues a single `fsync(false)` for the entire batch.
* **Lines 13–15:** If any I/O failure occurs, marks the store as poisoned and completes all pending transaction futures exceptionally (fail-stop).

---

### 3.5 WAL Record Binary Codec (`WalRecord.java`)

```java
1: public void writeTo(ByteBuffer buffer) {
2:     ByteOrder originalOrder = buffer.order();
3:     buffer.order(ByteOrder.LITTLE_ENDIAN);
4:     int startPos = buffer.position();
5:     buffer.putInt(payload.length);
6:     buffer.put(type.getCode());
7:     buffer.put(version);
8:     buffer.putShort(flags);
9:     buffer.putLong(lsn);
10:    buffer.putLong(txnId);
11:    buffer.putLong(prevLsn);
12:    buffer.put(payload);
13:    int endPos = buffer.position();
14:    CRC32C crc = new CRC32C();
15:    ByteBuffer slice = buffer.duplicate();
16:    slice.position(startPos);
17:    slice.limit(endPos);
18:    crc.update(slice);
19:    buffer.putInt((int) crc.getValue());
20:    buffer.order(originalOrder);
21: }
```
**Commentary:**
* **Lines 2–3:** Enforces little-endian byte ordering across all platforms.
* **Lines 5–12:** Serializes fixed 32-byte header and variable-length payload.
* **Lines 13–19:** Computes hardware-accelerated CRC32C over the exact bytes `[0, 32+N)` and appends the 4-byte checksum.

---

### 3.6 ARIES Undo Pass with CLRs (`RecoveryManager.java`)

```java
1: while (!loserPq.isEmpty()) {
2:     TxnRecoveryState loser = loserPq.poll();
3:     if (loser.lastLsn == Lsn.NULL_LSN) {
4:         walWriter.appendRecord(lsn -> WalRecord.createAbort(lsn, loser.txnId, Lsn.NULL_LSN));
5:         continue;
6:     }
7:     WalRecord record = recordByLsn.get(loser.lastLsn);
8:     if (record.type() == RecordType.UPDATE) {
9:         var payload = record.parseUpdatePayload();
10:        memStore.install(KeySlice.of(payload.key()), payload.beforeImage(), record.lsn() + 1);
11:        long prevLsn = record.prevLsn();
12:        walWriter.appendRecord(lsn -> WalRecord.createClr(lsn, loser.txnId, loser.lastLsn, prevLsn, payload.key(), payload.beforeImage()));
13:        loser.lastLsn = prevLsn;
14:        if (loser.lastLsn != Lsn.NULL_LSN) loserPq.add(loser);
15:    } else if (record.type() == RecordType.CLR) {
16:        var clrPayload = record.parseClrPayload();
17:        loser.lastLsn = clrPayload.undoNextLsn();
18:        if (loser.lastLsn != Lsn.NULL_LSN) loserPq.add(loser);
19:    }
20: }
```
**Commentary:**
* **Line 1:** Priority queue processes loser operations in strict reverse chronological order across all concurrent losers.
* **Lines 8–10:** Reverts uncommitted update in `MemStore` using the logged `beforeImage`.
* **Lines 11–14:** Writes a Compensation Log Record (CLR) carrying `undoNextLsn = record.prevLsn()`, ensuring crash during undo will resume without repeating work.
* **Lines 15–19:** When encountering a previously written CLR, immediately jumps to `clr.undoNextLsn()`.

---

## 4. System Invariant Table

| Invariant | Where Enforced / Asserted | Test Catching Violation |
| :--- | :--- | :--- |
| **WAL Rule:** A change must be fsynced before its version is visible in `MemStore`. | `TxnManager.java:14-18` | `RecoveryTest.testCommittedTxnDurabilityAfterCrash` |
| **Monotonicity:** Commit timestamps are strictly increasing ($T_2 > T_1$). | `TimestampOracle.java:38` | `TxnTest.testFirstCommitterWins` |
| **Single-Writer Superseding:** `endTs` is updated exactly once via CAS from `INF`. | `VersionChain.java:7` | `ConcurrencyTest.testConcurrentWritersCounterIncrement` |
| **Watermark Safety:** No version with `beginTs <= watermark` needed by an active reader is unlinked. | `VersionChain.java:94`, `VersionGc.java:49` | `VersionGcTest.testVersionGcPruningSafety` |
| **Torn-Tail Integrity:** Incomplete trailing records from a crash never throw corruption errors. | `WalReader.java:125-140` | `TornWriteTest.testTornWriteTruncationAtEveryByteOffset` |
| **Downward Dependencies:** Higher layers never depend on lower layers. | `ArchitectureDependencyTest.java` | `ArchitectureDependencyTest` |

---

## 5. Five Best Explanatory Tests

1. **`VisibilityTest.java`:** Exhaustively validates the pure MVCC visibility truth table across all snapshot boundaries.
2. **`WriteSkewTest.java`:** Demonstrates why Snapshot Isolation permits write-skew anomalies and how Serializable Snapshot Isolation (SSI) prevents them.
3. **`TornWriteTest.java`:** Truncates a WAL file at every single byte offset in a trailing record to prove crash resilience.
4. **`CrashProcessTest.java`:** Spawns a separate OS process, kills it with `Runtime.halt(137)` at randomized points, and verifies zero data loss.
5. **`ModelBasedPropertyTest.java`:** Generates 100 randomized transaction sequences and proves equivalence against a reference engine.
