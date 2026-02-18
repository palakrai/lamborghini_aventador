package com.lamborghini.aventador.streamprocessor.engine;

import com.lamborghini.aventador.streamprocessor.model.AdClickEvent;
import com.lamborghini.aventador.streamprocessor.model.AttributedPageView;
import com.lamborghini.aventador.streamprocessor.model.PageViewEvent;
import com.lamborghini.aventador.streamprocessor.output.OutputSink;
import com.lamborghini.aventador.streamprocessor.state.ClickStateStore;
import com.lamborghini.aventador.streamprocessor.state.ProcessingStateStore;
import com.lamborghini.aventador.streamprocessor.state.WatermarkTracker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class JoinEngineTest {

    @TempDir
    Path tempDir;

    @Test
    void attributesToLatestClickInWindow() {
        InMemoryOutputSink sink = new InMemoryOutputSink();
        JoinEngine engine = newEngine(sink, "state1.db");

        engine.processClick(click("u1", "2024-01-01T12:00:00Z", "camp-a", "clk-1", 0, 1));
        engine.processClick(click("u1", "2024-01-01T12:05:00Z", "camp-b", "clk-2", 0, 2));
        engine.processPageView(pageView("u1", "2024-01-01T12:06:00Z", "pv-1", 0, 3));
        engine.processClick(click("u2", "2024-01-01T12:09:00Z", "camp-x", "clk-x", 0, 4)); // advance watermark

        assertEquals(1, sink.records.size());
        AttributedPageView out = sink.records.get(0);
        assertEquals("pv-1", out.getPageViewId());
        assertEquals("camp-b", out.getAttributedCampaignId());
        assertEquals("clk-2", out.getAttributedClickId());
    }

    @Test
    void emitsNullAttributionWhenNoClick() {
        InMemoryOutputSink sink = new InMemoryOutputSink();
        JoinEngine engine = newEngine(sink, "state2.db");

        engine.processPageView(pageView("u-no-click", "2024-01-01T12:06:00Z", "pv-2", 0, 1));
        engine.processClick(click("other", "2024-01-01T12:10:00Z", "camp-x", "clk-x", 0, 2)); // advance watermark

        assertEquals(1, sink.records.size());
        AttributedPageView out = sink.records.get(0);
        assertEquals("pv-2", out.getPageViewId());
        assertNull(out.getAttributedCampaignId());
        assertNull(out.getAttributedClickId());
    }

    @Test
    void handlesOutOfOrderClickArrivalWithinLateness() {
        InMemoryOutputSink sink = new InMemoryOutputSink();
        JoinEngine engine = newEngine(sink, "state3.db");

        engine.processPageView(pageView("u1", "2024-01-01T12:10:00Z", "pv-3", 0, 1));
        engine.processClick(click("u1", "2024-01-01T12:09:00Z", "camp-late", "clk-late", 0, 2));
        engine.processClick(click("u2", "2024-01-01T12:13:00Z", "camp-x", "clk-x", 0, 3)); // advance watermark to 12:11

        assertEquals(1, sink.records.size());
        AttributedPageView out = sink.records.get(0);
        assertEquals("pv-3", out.getPageViewId());
        assertEquals("clk-late", out.getAttributedClickId());
    }

    @Test
    void doesNotDropLatestClickWhenPageViewArrivesFirstAcrossTopics() {
        InMemoryOutputSink sink = new InMemoryOutputSink();
        JoinEngine engine = newEngine(sink, "state-cross-topic.db");

        engine.processClick(click("u3", "2024-01-01T12:20:00Z", "campaign-C", "click-3a", 0, 1));
        engine.processPageView(pageView("u3", "2024-01-01T12:30:00Z", "pv-3", 0, 2));

        // Arrives after the page view was observed, but should still be accepted
        // because lateness for clicks is now tracked on the click stream watermark.
        engine.processClick(click("u3", "2024-01-01T12:25:00Z", "campaign-D", "click-3b", 0, 3));

        // Advance click watermark to emit buffered page view.
        engine.processClick(click("u9", "2024-01-01T12:33:00Z", "campaign-Z", "click-z", 0, 4));

        assertEquals(1, sink.records.size());
        AttributedPageView out = sink.records.get(0);
        assertEquals("pv-3", out.getPageViewId());
        assertEquals("campaign-D", out.getAttributedCampaignId());
        assertEquals("click-3b", out.getAttributedClickId());
    }

    @Test
    void dropsTooLateEvents() {
        InMemoryOutputSink sink = new InMemoryOutputSink();
        JoinEngine engine = newEngine(sink, "state4.db");

        engine.processClick(click("u1", "2024-01-01T12:10:00Z", "camp-a", "clk-1", 0, 1)); // click watermark -> 12:08
        engine.processPageView(pageView("u1", "2024-01-01T12:06:00Z", "pv-late", 0, 2)); // late vs click stream watermark, dropped
        engine.processClick(click("u2", "2024-01-01T12:12:00Z", "camp-x", "clk-x", 0, 3));

        assertEquals(0, sink.records.size());
    }

    @Test
    void restoresPendingPageViewsAfterRestart() {
        String dbFile = "restart.db";
        InMemoryOutputSink sink = new InMemoryOutputSink();

        JoinEngine firstRun = newEngine(sink, dbFile);
        firstRun.processPageView(pageView("u1", "2024-01-01T12:10:00Z", "pv-r1", 0, 1)); // buffered and persisted
        assertEquals(0, sink.records.size());

        JoinEngine secondRun = newEngine(sink, dbFile); // restores pending page views
        secondRun.processClick(click("u1", "2024-01-01T12:09:00Z", "camp-r", "clk-r", 0, 2));
        secondRun.processClick(click("u2", "2024-01-01T12:13:00Z", "camp-x", "clk-x", 0, 3)); // advance wm

        assertEquals(1, sink.records.size());
        assertEquals("pv-r1", sink.records.get(0).getPageViewId());
        assertEquals("clk-r", sink.records.get(0).getAttributedClickId());
    }

    @Test
    void deduplicatesPageViewByEventId() {
        InMemoryOutputSink sink = new InMemoryOutputSink();
        JoinEngine engine = newEngine(sink, "state5.db");

        PageViewEvent duplicate = pageView("u1", "2024-01-01T12:10:00Z", "pv-dup", 0, 1);
        engine.processPageView(duplicate);
        engine.processPageView(duplicate);
        engine.processClick(click("u1", "2024-01-01T12:09:00Z", "camp-dup", "clk-dup", 0, 2));
        engine.processClick(click("u2", "2024-01-01T12:13:00Z", "camp-x", "clk-x", 0, 3));

        assertEquals(1, sink.records.size());
        assertEquals("pv-dup", sink.records.get(0).getPageViewId());
    }

    @Test
    void ignoresOldClickOutsideAttributionWindow() {
        InMemoryOutputSink sink = new InMemoryOutputSink();
        JoinEngine engine = newEngine(sink, "state6.db");

        // Click at 11:00, page view at 12:00:01 (>30 minutes later)
        engine.processClick(click("u1", "2024-01-01T11:00:00Z", "camp-old", "clk-old", 0, 1));
        engine.processPageView(pageView("u1", "2024-01-01T12:00:01Z", "pv-old", 0, 2));
        engine.processClick(click("u2", "2024-01-01T12:05:00Z", "camp-x", "clk-x", 0, 3)); // advance watermark

        assertEquals(1, sink.records.size());
        AttributedPageView out = sink.records.get(0);
        assertEquals("pv-old", out.getPageViewId());
        assertNull(out.getAttributedCampaignId());
        assertNull(out.getAttributedClickId());
    }

    private JoinEngine newEngine(InMemoryOutputSink sink, String dbName) {
        ProcessingStateStore stateStore = new ProcessingStateStore(tempDir.resolve(dbName).toString());
        JoinEngine engine = new JoinEngine(new ClickStateStore(), new WatermarkTracker(2), sink, stateStore, new com.lamborghini.aventador.streamprocessor.dashboard.MetricsTracker());
        engine.restoreState();
        return engine;
    }

    private static AdClickEvent click(
        String userId,
        String eventTime,
        String campaignId,
        String clickId,
        int partition,
        long offset
    ) {
        AdClickEvent event = AdClickEvent.builder()
            .userId(userId)
            .eventTime(Instant.parse(eventTime))
            .campaignId(campaignId)
            .clickId(clickId)
            .build();
        event.setPartition(partition);
        event.setOffset(offset);
        return event;
    }

    private static PageViewEvent pageView(String userId, String eventTime, String eventId, int partition, long offset) {
        PageViewEvent event = PageViewEvent.builder()
            .userId(userId)
            .eventTime(Instant.parse(eventTime))
            .url("https://example.com")
            .eventId(eventId)
            .build();
        event.setPartition(partition);
        event.setOffset(offset);
        return event;
    }

    private static class InMemoryOutputSink implements OutputSink {
        private final List<AttributedPageView> records = new ArrayList<>();

        @Override
        public void write(AttributedPageView record) {
            records.add(record);
        }
    }
}
