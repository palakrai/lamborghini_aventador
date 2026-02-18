package com.lamborghini.aventador.streamprocessor.state;

import com.lamborghini.aventador.streamprocessor.model.AdClickEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class ClickStateStoreTest {

    @Test
    void returnsLatestClickWithinWindow() {
        ClickStateStore store = new ClickStateStore();
        store.addClick(click("u1", "2024-01-01T12:00:00Z", "c1", "clk1"));
        store.addClick(click("u1", "2024-01-01T12:05:00Z", "c2", "clk2"));

        AdClickEvent attributed = store.findAttributableClick("u1", Instant.parse("2024-01-01T12:10:00Z"));
        assertNotNull(attributed);
        assertEquals("clk2", attributed.getClickId());
    }

    @Test
    void ignoresClicksOutsideAttributionWindow() {
        ClickStateStore store = new ClickStateStore();
        store.addClick(click("u1", "2024-01-01T11:00:00Z", "c1", "clk1"));

        AdClickEvent attributed = store.findAttributableClick("u1", Instant.parse("2024-01-01T12:00:01Z"));
        assertNull(attributed);
    }

    @Test
    void deduplicatesByClickId() {
        ClickStateStore store = new ClickStateStore();
        store.addClick(click("u1", "2024-01-01T12:00:00Z", "c1", "clk1"));
        store.addClick(click("u1", "2024-01-01T12:01:00Z", "c1", "clk1"));

        assertEquals(1, store.getTotalClickCount());
        AdClickEvent attributed = store.findAttributableClick("u1", Instant.parse("2024-01-01T12:10:00Z"));
        assertEquals("clk1", attributed.getClickId());
        assertEquals(Instant.parse("2024-01-01T12:00:00Z"), attributed.getEventTime());
    }

    @Test
    void evictsOldClicks() {
        ClickStateStore store = new ClickStateStore();
        store.addClick(click("u1", "2024-01-01T12:00:00Z", "c1", "clk1"));
        store.addClick(click("u1", "2024-01-01T12:20:00Z", "c2", "clk2"));

        int evicted = store.evictOldClicks(Instant.parse("2024-01-01T12:10:00Z"));
        assertEquals(1, evicted);
        assertEquals(1, store.getTotalClickCount());
    }

    private static AdClickEvent click(String userId, String eventTime, String campaignId, String clickId) {
        return AdClickEvent.builder()
            .userId(userId)
            .eventTime(Instant.parse(eventTime))
            .campaignId(campaignId)
            .clickId(clickId)
            .build();
    }
}

