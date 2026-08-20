package dev.jkv.model;

import dev.jkv.api.Entry;
import dev.jkv.api.KvException;
import dev.jkv.store.KeySlice;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Deliberately naive reference implementation (§11.2) guarded by a single global lock.
 * Transactions are executed by copying the entire map state.
 * Absurdly slow, but obviously correct.
 */
public final class NaiveReferenceKv {

    private final Object lock = new Object();
    private final TreeMap<KeySlice, byte[]> committedMap = new TreeMap<>();
    private final TreeMap<KeySlice, Long> keyCommitTimestamps = new TreeMap<>();
    private long globalTimestamp = 0L;

    public synchronized Optional<byte[]> get(byte[] key) {
        byte[] v = committedMap.get(KeySlice.of(key));
        return v != null ? Optional.of(v.clone()) : Optional.empty();
    }

    public synchronized void set(byte[] key, byte[] value) {
        globalTimestamp++;
        KeySlice k = KeySlice.of(key);
        committedMap.put(k, value.clone());
        keyCommitTimestamps.put(k, globalTimestamp);
    }

    public synchronized boolean delete(byte[] key) {
        globalTimestamp++;
        KeySlice k = KeySlice.of(key);
        boolean existed = committedMap.remove(k) != null;
        keyCommitTimestamps.put(k, globalTimestamp);
        return existed;
    }

    public synchronized List<Entry> scan(byte[] from, byte[] toExclusive) {
        KeySlice fromSlice = from != null ? KeySlice.of(from) : null;
        KeySlice toSlice = toExclusive != null ? KeySlice.of(toExclusive) : null;

        if (fromSlice != null && toSlice != null && fromSlice.compareTo(toSlice) > 0) {
            return Collections.emptyList();
        }

        Map<KeySlice, byte[]> sub;
        if (fromSlice != null && toSlice != null) {
            sub = committedMap.subMap(fromSlice, true, toSlice, false);
        } else if (fromSlice != null) {
            sub = committedMap.tailMap(fromSlice, true);
        } else if (toSlice != null) {
            sub = committedMap.headMap(toSlice, false);
        } else {
            sub = committedMap;
        }

        List<Entry> result = new ArrayList<>();
        for (Map.Entry<KeySlice, byte[]> e : sub.entrySet()) {
            result.add(new Entry(e.getKey().toByteArray(), e.getValue()));
        }
        return result;
    }

    public synchronized RefTxn begin() {
        return new RefTxn(globalTimestamp, new TreeMap<>(committedMap));
    }

    public final class RefTxn {
        private final long startTs;
        private final TreeMap<KeySlice, byte[]> snapshot;
        private final TreeMap<KeySlice, byte[]> localWrites = new TreeMap<>(); // null value denotes delete
        private final Deque<TreeMap<KeySlice, byte[]>> savepointStack = new ArrayDeque<>();
        private boolean closed = false;

        private RefTxn(long startTs, TreeMap<KeySlice, byte[]> snapshot) {
            this.startTs = startTs;
            this.snapshot = snapshot;
        }

        public synchronized Optional<byte[]> get(byte[] key) {
            if (closed) throw new KvException.TxnClosed("closed");
            KeySlice k = KeySlice.of(key);
            if (localWrites.containsKey(k)) {
                byte[] v = localWrites.get(k);
                return v != null ? Optional.of(v.clone()) : Optional.empty();
            }
            byte[] v = snapshot.get(k);
            return v != null ? Optional.of(v.clone()) : Optional.empty();
        }

        public synchronized void set(byte[] key, byte[] value) {
            if (closed) throw new KvException.TxnClosed("closed");
            localWrites.put(KeySlice.of(key), value.clone());
        }

        public synchronized boolean delete(byte[] key) {
            if (closed) throw new KvException.TxnClosed("closed");
            KeySlice k = KeySlice.of(key);
            boolean wasVisible = false;
            if (localWrites.containsKey(k)) {
                wasVisible = localWrites.get(k) != null;
            } else {
                wasVisible = snapshot.containsKey(k);
            }
            localWrites.put(k, null);
            return wasVisible;
        }

        public synchronized List<Entry> scan(byte[] from, byte[] toExclusive) {
            if (closed) throw new KvException.TxnClosed("closed");
            KeySlice fromSlice = from != null ? KeySlice.of(from) : null;
            KeySlice toSlice = toExclusive != null ? KeySlice.of(toExclusive) : null;

            if (fromSlice != null && toSlice != null && fromSlice.compareTo(toSlice) > 0) {
                return Collections.emptyList();
            }

            TreeMap<KeySlice, byte[]> merged = new TreeMap<>(snapshot);
            for (Map.Entry<KeySlice, byte[]> e : localWrites.entrySet()) {
                if (e.getValue() == null) {
                    merged.remove(e.getKey());
                } else {
                    merged.put(e.getKey(), e.getValue());
                }
            }

            Map<KeySlice, byte[]> sub;
            if (fromSlice != null && toSlice != null) {
                sub = merged.subMap(fromSlice, true, toSlice, false);
            } else if (fromSlice != null) {
                sub = merged.tailMap(fromSlice, true);
            } else if (toSlice != null) {
                sub = merged.headMap(toSlice, false);
            } else {
                sub = merged;
            }

            List<Entry> result = new ArrayList<>();
            for (Map.Entry<KeySlice, byte[]> e : sub.entrySet()) {
                result.add(new Entry(e.getKey().toByteArray(), e.getValue()));
            }
            return result;
        }

        public synchronized void savepoint(String name) {
            if (closed) throw new KvException.TxnClosed("closed");
            savepointStack.push(new TreeMap<>(localWrites));
        }

        public synchronized void rollbackTo(String name) {
            if (closed) throw new KvException.TxnClosed("closed");
            if (savepointStack.isEmpty()) throw new IllegalArgumentException("No savepoint");
            TreeMap<KeySlice, byte[]> saved = savepointStack.pop();
            localWrites.clear();
            localWrites.putAll(saved);
        }

        public synchronized void release(String name) {
            if (closed) throw new KvException.TxnClosed("closed");
            if (savepointStack.isEmpty()) throw new IllegalArgumentException("No savepoint");
            savepointStack.pop();
        }

        public void commit() {
            synchronized (lock) {
                if (closed) throw new KvException.TxnClosed("closed");
                // Validate first-committer-wins
                for (KeySlice key : localWrites.keySet()) {
                    Long lastCommit = keyCommitTimestamps.get(key);
                    if (lastCommit != null && lastCommit > startTs) {
                        closed = true;
                        throw new KvException.Conflict(key.toByteArray(), lastCommit);
                    }
                }

                globalTimestamp++;
                for (Map.Entry<KeySlice, byte[]> e : localWrites.entrySet()) {
                    if (e.getValue() == null) {
                        committedMap.remove(e.getKey());
                    } else {
                        committedMap.put(e.getKey(), e.getValue());
                    }
                    keyCommitTimestamps.put(e.getKey(), globalTimestamp);
                }
                closed = true;
            }
        }

        public synchronized void rollback() {
            closed = true;
        }
    }
}
