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
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JoinEngineConcurrencyTest {

    @TempDir
    Path tempDir;

    @Test
    void processesMultiplePartitionsConcurrently() throws Exception {
        InMemoryOutputSink sink = new InMemoryOutputSink();
        JoinEngine engine = newEngine(sink, "concurrency.db");

        CountDownLatch startGate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        Future<?> f0 = pool.submit(() -> {
            await(startGate);
            engine.processClick(click("u0", "2024-01-01T12:00:00Z", "camp-0", "clk-0", 0, 1));
            engine.processPageView(pageView("u0", "2024-01-01T12:01:00Z", "pv-0", 0, 2));
            engine.processClick(click("u0b", "2024-01-01T12:04:00Z", "camp-0b", "clk-0b", 0, 3));
        });

        Future<?> f1 = pool.submit(() -> {
            await(startGate);
            engine.processClick(click("u1", "2024-01-01T12:00:00Z", "camp-1", "clk-1", 1, 1));
            engine.processPageView(pageView("u1", "2024-01-01T12:01:00Z", "pv-1", 1, 2));
            engine.processClick(click("u1b", "2024-01-01T12:04:00Z", "camp-1b", "clk-1b", 1, 3));
        });

        startGate.countDown();
        f0.get(5, TimeUnit.SECONDS);
        f1.get(5, TimeUnit.SECONDS);
        pool.shutdownNow();

        assertEquals(2, sink.records.size());
        Set<String> pageViewIds = sink.records.stream().map(AttributedPageView::getPageViewId).collect(Collectors.toSet());
        assertTrue(pageViewIds.contains("pv-0"));
        assertTrue(pageViewIds.contains("pv-1"));

        Set<String> clickIds = sink.records.stream().map(AttributedPageView::getAttributedClickId).collect(Collectors.toSet());
        assertTrue(clickIds.contains("clk-0"));
        assertTrue(clickIds.contains("clk-1"));
    }

    private JoinEngine newEngine(InMemoryOutputSink sink, String dbName) {
        ProcessingStateStore stateStore = new ProcessingStateStore(tempDir.resolve(dbName).toString());
        JoinEngine engine = new JoinEngine(new ClickStateStore(), new WatermarkTracker(2), sink, stateStore, new com.lamborghini.aventador.streamprocessor.dashboard.MetricsTracker());
        engine.restoreState();
        return engine;
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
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
        private final List<AttributedPageView> records = java.util.Collections.synchronizedList(new ArrayList<>());

        @Override
        public void write(AttributedPageView record) {
            records.add(record);
        }
    }
}
