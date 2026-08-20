package dev.jkv.store;

import dev.jkv.api.Entry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

public class MemStoreTest {

    @Test
    @DisplayName("MemStore basic point get, set, delete, and exists operations")
    void testBasicOperations() {
        MemStore store = new MemStore();
        KeySlice k1 = KeySlice.of(new byte[]{'a'});
        byte[] v1 = new byte[]{1, 2, 3};

        // Initially empty
        assertThat(store.get(k1, 10L, 0L)).isEmpty();
        assertThat(store.exists(k1, 10L, 0L)).isFalse();

        // Install version at ts=10
        store.install(k1, v1, 10L);

        // Visible at ts=10 and ts=15
        Optional<byte[]> res = store.get(k1, 10L, 0L);
        assertThat(res).isPresent();
        assertThat(res.get()).containsExactly(1, 2, 3);
        assertThat(store.exists(k1, 10L, 0L)).isTrue();

        // Invisible at ts=5
        assertThat(store.get(k1, 5L, 0L)).isEmpty();
        assertThat(store.exists(k1, 5L, 0L)).isFalse();

        // Delete key (tombstone) at ts=20
        store.install(k1, null, 20L);

        // Snapshot at ts=15 still sees v1
        assertThat(store.get(k1, 15L, 0L)).isPresent();
        assertThat(store.exists(k1, 15L, 0L)).isTrue();

        // Snapshot at ts=25 sees tombstone (empty)
        assertThat(store.get(k1, 25L, 0L)).isEmpty();
        assertThat(store.exists(k1, 25L, 0L)).isFalse();
    }

    @Test
    @DisplayName("MemStore scan yields ordered non-tombstone entries lazily")
    void testRangeScan() {
        MemStore store = new MemStore();
        KeySlice kA = KeySlice.of(new byte[]{'a'});
        KeySlice kB = KeySlice.of(new byte[]{'b'});
        KeySlice kC = KeySlice.of(new byte[]{'c'});
        KeySlice kD = KeySlice.of(new byte[]{'d'});

        store.install(kA, new byte[]{1}, 10L);
        store.install(kB, new byte[]{2}, 10L);
        store.install(kC, new byte[]{3}, 10L);
        store.install(kD, new byte[]{4}, 10L);

        // Tombstone kB at ts=15
        store.install(kB, null, 15L);

        // Scan [a, d) at ts=12 -> sees a, b, c
        Iterator<Entry> it12 = store.scan(kA, kD, 12L, 0L);
        List<Entry> entries12 = toList(it12);
        assertThat(entries12).hasSize(3);
        assertThat(entries12.get(0).key()).containsExactly('a');
        assertThat(entries12.get(1).key()).containsExactly('b');
        assertThat(entries12.get(2).key()).containsExactly('c');

        // Scan [a, d) at ts=20 -> sees a, c (b is tombstoned)
        Iterator<Entry> it20 = store.scan(kA, kD, 20L, 0L);
        List<Entry> entries20 = toList(it20);
        assertThat(entries20).hasSize(2);
        assertThat(entries20.get(0).key()).containsExactly('a');
        assertThat(entries20.get(1).key()).containsExactly('c');

        // Unbounded scan [null, null) at ts=20 -> sees a, c, d
        Iterator<Entry> itAll = store.scan(null, null, 20L, 0L);
        List<Entry> entriesAll = toList(itAll);
        assertThat(entriesAll).hasSize(3);
        assertThat(entriesAll.get(2).key()).containsExactly('d');
    }

    private List<Entry> toList(Iterator<Entry> it) {
        List<Entry> list = new ArrayList<>();
        while (it.hasNext()) {
            list.add(it.next());
        }
        return list;
    }
}
