package dev.jkv.txn;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class WatermarkTest {

    @Test
    @DisplayName("Watermark tracks minimum startTs across active transactions and refcounts")
    void testWatermarkRefCounting() {
        Watermark wm = new Watermark();
        long oracleTs = 100L;

        // No active txns -> returns fallback
        assertThat(wm.getWatermark(oracleTs)).isEqualTo(100L);

        // T1 starts at ts=10
        wm.register(10L, System.currentTimeMillis());
        assertThat(wm.getWatermark(oracleTs)).isEqualTo(10L);

        // T2 starts at ts=10 (same timestamp)
        wm.register(10L, System.currentTimeMillis());
        assertThat(wm.getWatermark(oracleTs)).isEqualTo(10L);

        // T3 starts at ts=20
        wm.register(20L, System.currentTimeMillis());
        assertThat(wm.getWatermark(oracleTs)).isEqualTo(10L);

        // T1 finishes: refcount for 10 drops from 2 to 1, watermark is still 10
        wm.deregister(10L);
        assertThat(wm.getWatermark(oracleTs)).isEqualTo(10L);

        // T2 finishes: refcount for 10 drops to 0, watermark advances to 20
        wm.deregister(10L);
        assertThat(wm.getWatermark(oracleTs)).isEqualTo(20L);

        // T3 finishes: no active txns, watermark falls back to current oracle ts (100)
        wm.deregister(20L);
        assertThat(wm.getWatermark(oracleTs)).isEqualTo(100L);
    }
}
