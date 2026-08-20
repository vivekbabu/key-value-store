package dev.jkv.store;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

public class VisibilityTest {

    @Test
    @DisplayName("Clause 1: Calling transaction can read its own uncommitted write")
    void testReadOwnUncommittedWrite() {
        long txnId = 42L;
        // Uncommitted version by txn 42
        Version ownWrite = new Version(new byte[]{1}, Version.TXN_MARKER, Version.INF, txnId);

        // Visible to txn 42 regardless of startTs
        assertThat(Version.visible(ownWrite, 10L, txnId)).isTrue();
        assertThat(Version.visible(ownWrite, 100L, txnId)).isTrue();

        // Invisible to other transactions
        assertThat(Version.visible(ownWrite, 10L, 99L)).isFalse();
        assertThat(Version.visible(ownWrite, 100L, 0L)).isFalse();
    }

    @Test
    @DisplayName("Clause 1: Own write that has been superseded within txn is invisible")
    void testOwnSupersededWrite() {
        long txnId = 42L;
        // Overwritten within transaction (endTs stamped to a finite value)
        Version supersededOwn = new Version(new byte[]{1}, Version.TXN_MARKER, 50L, txnId);

        assertThat(Version.visible(supersededOwn, 10L, txnId)).isFalse();
    }

    @Test
    @DisplayName("Clause 2: Dirty uncommitted write by another transaction is invisible")
    void testDirtyReadPrevention() {
        long writerTxnId = 100L;
        long readerTxnId = 101L;
        Version dirty = new Version(new byte[]{1}, Version.TXN_MARKER, Version.INF, writerTxnId);

        assertThat(Version.visible(dirty, 50L, readerTxnId)).isFalse();
        assertThat(Version.visible(dirty, 500L, readerTxnId)).isFalse();
    }

    @ParameterizedTest(name = "beginTs={0}, endTs={1}, startTs={2} => visible={3}")
    @CsvSource({
            // beginTs <= startTs && endTs > startTs
            "10, 9223372036854775807, 10, true",   // committed at startTs, live
            "10, 9223372036854775807, 15, true",   // committed before startTs, live
            "10, 20,                  15, true",   // committed before startTs, superseded after startTs
            "10, 20,                  19, true",   // superseded 1 tick after startTs

            // beginTs > startTs (committed in reader's future)
            "16, 9223372036854775807, 15, false",  // committed after startTs
            "20, 30,                  15, false",  // committed after startTs

            // endTs <= startTs (superseded before or at startTs)
            "10, 15,                  15, false",  // superseded AT startTs (new version active at 15)
            "10, 14,                  15, false",  // superseded before startTs
    })
    @DisplayName("Clause 2: Snapshot visibility boundaries and truth table")
    void testSnapshotVisibilityBoundaries(long beginTs, long endTs, long startTs, boolean expectedVisible) {
        Version v = new Version(new byte[]{1}, beginTs, endTs, 0L);
        assertThat(Version.visible(v, startTs, 999L)).isEqualTo(expectedVisible);
    }

    @Test
    @DisplayName("Null version is never visible")
    void testNullVersion() {
        assertThat(Version.visible(null, 10L, 1L)).isFalse();
    }
}
