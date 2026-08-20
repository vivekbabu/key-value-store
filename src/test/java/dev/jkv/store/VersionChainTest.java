package dev.jkv.store;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class VersionChainTest {

    @Test
    @DisplayName("VersionChain installs versions and updates superseded endTs")
    void testVersionInstallation() {
        VersionChain chain = new VersionChain();

        // T1 commits v1 at ts=10
        Version v1 = chain.installCommitted(new byte[]{1}, 10L);
        assertThat(v1.getBeginTs()).isEqualTo(10L);
        assertThat(v1.getEndTs()).isEqualTo(Version.INF);
        assertThat(chain.getHead()).isSameAs(v1);

        // T2 commits v2 at ts=20
        Version v2 = chain.installCommitted(new byte[]{2}, 20L);
        assertThat(v2.getBeginTs()).isEqualTo(20L);
        assertThat(v2.getEndTs()).isEqualTo(Version.INF);
        assertThat(chain.getHead()).isSameAs(v2);

        // v1 should now have endTs = 20
        assertThat(v1.getEndTs()).isEqualTo(20L);

        // Snapshot at ts=15 sees v1
        Version visibleAt15 = chain.findVisible(15L, 0L);
        assertThat(visibleAt15).isSameAs(v1);
        assertThat(visibleAt15.getValue()).containsExactly(1);

        // Snapshot at ts=25 sees v2
        Version visibleAt25 = chain.findVisible(25L, 0L);
        assertThat(visibleAt25).isSameAs(v2);
        assertThat(visibleAt25.getValue()).containsExactly(2);

        // Snapshot at ts=5 sees nothing
        Version visibleAt5 = chain.findVisible(5L, 0L);
        assertThat(visibleAt5).isNull();
    }

    @Test
    @DisplayName("VersionChain prunes versions older than watermark while retaining watermark-visible version")
    void testPruneOlderThanWatermark() {
        VersionChain chain = new VersionChain();
        chain.installCommitted(new byte[]{1}, 10L); // v1 (10..20)
        chain.installCommitted(new byte[]{2}, 20L); // v2 (20..30)
        chain.installCommitted(new byte[]{3}, 30L); // v3 (30..INF)

        // Watermark is 25: all future readers will have startTs >= 25.
        // v2 (20..30) is the boundary version visible at ts=25.
        // v1 (10..20) will never be read by any current or future reader (endTs=20 < watermark=25).
        int pruned = chain.prune(25L);
        assertThat(pruned).isEqualTo(1); // v1 unlinked

        List<Version> remaining = chain.dump();
        assertThat(remaining).hasSize(2);
        assertThat(remaining.get(0).getValue()).containsExactly(3);
        assertThat(remaining.get(1).getValue()).containsExactly(2);
        assertThat(remaining.get(1).getNext()).isNull(); // v1 unlinked
    }
}
