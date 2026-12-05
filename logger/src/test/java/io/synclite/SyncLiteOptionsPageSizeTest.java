package io.synclite;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class SyncLiteOptionsPageSizeTest {

    @Test
    void omittedPageSizeUsesAdaptivePolicy() {
        SyncLiteOptions options = new SyncLiteOptions();

        assertTrue(options.isLogSegmentPageSizeAdaptive());
        assertEquals(512, options.getNextLogSegmentPageSize(99_999));
        assertEquals(16_384, options.getNextLogSegmentPageSize(100_000));
        assertEquals(512, options.getNextLogSegmentPageSize(1));
    }

    @Test
    void explicitPageSizeRemainsFixed() throws Exception {
        SyncLiteOptions options = new SyncLiteOptions();
        options.setLogSegmentPageSize(4096);

        assertFalse(options.isLogSegmentPageSizeAdaptive());
        assertEquals(4096, options.getNextLogSegmentPageSize(1));
        assertEquals(4096, options.getNextLogSegmentPageSize(1_000_000));
    }
}