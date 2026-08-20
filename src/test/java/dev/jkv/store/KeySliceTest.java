package dev.jkv.store;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class KeySliceTest {

    @Test
    @DisplayName("KeySlice orders keys lexicographically using unsigned byte comparison")
    void testUnsignedByteOrdering() {
        // In signed bytes, (byte) 0x80 is -128, which is < 0x01.
        // In unsigned database ordering, 0x80 (128) must be > 0x01 (1).
        KeySlice small = KeySlice.of(new byte[]{0x01});
        KeySlice large = KeySlice.of(new byte[]{(byte) 0x80});
        KeySlice middle = KeySlice.of(new byte[]{0x7F});
        KeySlice empty = KeySlice.of(new byte[0]);

        assertThat(small.compareTo(large)).isLessThan(0);
        assertThat(large.compareTo(small)).isGreaterThan(0);
        assertThat(middle.compareTo(large)).isLessThan(0);
        assertThat(empty.compareTo(small)).isLessThan(0);

        // Prefix ordering
        KeySlice prefix = KeySlice.of(new byte[]{'a', 'b'});
        KeySlice longer = KeySlice.of(new byte[]{'a', 'b', 'c'});
        assertThat(prefix.compareTo(longer)).isLessThan(0);
    }

    @Test
    @DisplayName("KeySlice performs defensive copies to guarantee immutability")
    void testDefensiveCopying() {
        byte[] input = new byte[]{1, 2, 3};
        KeySlice slice = KeySlice.of(input);

        // Mutating caller's input array must not affect KeySlice
        input[0] = 99;
        assertThat(slice.toByteArray()).containsExactly(1, 2, 3);

        // Mutating extracted array must not affect KeySlice
        byte[] extracted = slice.toByteArray();
        extracted[1] = 88;
        assertThat(slice.toByteArray()).containsExactly(1, 2, 3);
    }

    @Test
    @DisplayName("KeySlice rejects null data")
    void testNullValidation() {
        assertThatThrownBy(() -> KeySlice.of(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("KeySlice equals and hashCode behave consistently")
    void testEqualsAndHashCode() {
        KeySlice k1 = KeySlice.of(new byte[]{10, 20, 30});
        KeySlice k2 = KeySlice.of(new byte[]{10, 20, 30});
        KeySlice k3 = KeySlice.of(new byte[]{10, 20, 31});

        assertThat(k1).isEqualTo(k2);
        assertThat(k1.hashCode()).isEqualTo(k2.hashCode());
        assertThat(k1).isNotEqualTo(k3);
    }
}
