package com.lamborghini.aventador.streamprocessor.state;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WatermarkTrackerTest {

    @Test
    void initialWatermarkIsMinInstant() {
        WatermarkTracker tracker = new WatermarkTracker(2);
        assertEquals(Instant.MIN, tracker.getWatermark(0));
    }

    @Test
    void watermarkAdvancesMonotonicallyPerPartition() {
        WatermarkTracker tracker = new WatermarkTracker(2);
        Instant t1 = Instant.parse("2024-01-01T12:10:00Z");
        Instant t2 = Instant.parse("2024-01-01T12:08:00Z");
        Instant t3 = Instant.parse("2024-01-01T12:12:00Z");

        tracker.updateWatermark(0, t1);
        Instant wmAfterT1 = tracker.getWatermark(0);
        tracker.updateWatermark(0, t2);
        assertEquals(wmAfterT1, tracker.getWatermark(0));
        tracker.updateWatermark(0, t3);
        assertTrue(tracker.getWatermark(0).isAfter(wmAfterT1));
    }

    @Test
    void detectsLateEventsAgainstWatermark() {
        WatermarkTracker tracker = new WatermarkTracker(2);
        tracker.updateWatermark(1, Instant.parse("2024-01-01T12:10:00Z")); // watermark -> 12:08

        assertTrue(tracker.isTooLate(1, Instant.parse("2024-01-01T12:07:59Z")));
        assertFalse(tracker.isTooLate(1, Instant.parse("2024-01-01T12:08:00Z")));
        assertFalse(tracker.isTooLate(1, Instant.parse("2024-01-01T12:09:00Z")));
    }
}

