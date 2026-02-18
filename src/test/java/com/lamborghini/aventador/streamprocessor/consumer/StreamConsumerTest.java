package com.lamborghini.aventador.streamprocessor.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.lamborghini.aventador.streamprocessor.engine.JoinEngine;
import com.lamborghini.aventador.streamprocessor.model.AdClickEvent;
import com.lamborghini.aventador.streamprocessor.model.AttributedPageView;
import com.lamborghini.aventador.streamprocessor.model.PageViewEvent;
import com.lamborghini.aventador.streamprocessor.output.OutputSink;
import com.lamborghini.aventador.streamprocessor.state.ClickStateStore;
import com.lamborghini.aventador.streamprocessor.state.ProcessingStateStore;
import com.lamborghini.aventador.streamprocessor.state.WatermarkTracker;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.support.Acknowledgment;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class StreamConsumerTest {

    @TempDir
    Path tempDir;

    @Test
    void acknowledgeHappensAfterSuccessfulPageViewProcessing() {
        List<String> order = new ArrayList<>();
        RecordingJoinEngine joinEngine = newRecordingEngine(order, false, false, "consumer1.db");
        StreamConsumer consumer = new StreamConsumer(joinEngine, objectMapper());
        RecordingAck ack = new RecordingAck(order);

        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            "page_views",
            3,
            42L,
            "u1",
            "{\"user_id\":\"u1\",\"event_time\":\"2024-01-01T12:10:00\",\"url\":\"https://example.com\",\"event_id\":\"pv-1\"}"
        );

        consumer.consumePageView(record, ack);

        assertEquals(List.of("processPageView", "ack"), order);
        assertEquals(3, joinEngine.lastPageView.getPartition());
        assertEquals(42L, joinEngine.lastPageView.getOffset());
    }

    @Test
    void acknowledgeHappensAfterSuccessfulClickProcessing() {
        List<String> order = new ArrayList<>();
        RecordingJoinEngine joinEngine = newRecordingEngine(order, false, false, "consumer2.db");
        StreamConsumer consumer = new StreamConsumer(joinEngine, objectMapper());
        RecordingAck ack = new RecordingAck(order);

        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            "ad_clicks",
            1,
            7L,
            "u1",
            "{\"user_id\":\"u1\",\"event_time\":\"2024-01-01T12:10:00\",\"campaign_id\":\"camp\",\"click_id\":\"clk-1\"}"
        );

        consumer.consumeAdClick(record, ack);

        assertEquals(List.of("processClick", "ack"), order);
        assertEquals(1, joinEngine.lastClick.getPartition());
        assertEquals(7L, joinEngine.lastClick.getOffset());
    }

    @Test
    void pageViewFailureDoesNotAcknowledgeOffset() {
        List<String> order = new ArrayList<>();
        RecordingJoinEngine joinEngine = newRecordingEngine(order, true, false, "consumer3.db");
        StreamConsumer consumer = new StreamConsumer(joinEngine, objectMapper());
        RecordingAck ack = new RecordingAck(order);

        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            "page_views",
            0,
            1L,
            "u1",
            "{\"user_id\":\"u1\",\"event_time\":\"2024-01-01T12:10:00\",\"url\":\"https://example.com\",\"event_id\":\"pv-err\"}"
        );

        assertThrows(RuntimeException.class, () -> consumer.consumePageView(record, ack));
        assertEquals(List.of("processPageView"), order);
        assertFalse(ack.wasCalled());
    }

    @Test
    void clickFailureDoesNotAcknowledgeOffset() {
        List<String> order = new ArrayList<>();
        RecordingJoinEngine joinEngine = newRecordingEngine(order, false, true, "consumer4.db");
        StreamConsumer consumer = new StreamConsumer(joinEngine, objectMapper());
        RecordingAck ack = new RecordingAck(order);

        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            "ad_clicks",
            0,
            1L,
            "u1",
            "{\"user_id\":\"u1\",\"event_time\":\"2024-01-01T12:10:00\",\"campaign_id\":\"camp\",\"click_id\":\"clk-err\"}"
        );

        assertThrows(RuntimeException.class, () -> consumer.consumeAdClick(record, ack));
        assertEquals(List.of("processClick"), order);
        assertFalse(ack.wasCalled());
    }

    private RecordingJoinEngine newRecordingEngine(List<String> order, boolean failPage, boolean failClick, String dbName) {
        return new RecordingJoinEngine(tempDir.resolve(dbName).toString(), order, failPage, failClick);
    }

    private static ObjectMapper objectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        return mapper;
    }

    private static class RecordingJoinEngine extends JoinEngine {
        private final List<String> callOrder;
        private final boolean failPage;
        private final boolean failClick;
        private PageViewEvent lastPageView;
        private AdClickEvent lastClick;

        RecordingJoinEngine(String dbPath, List<String> callOrder, boolean failPage, boolean failClick) {
            super(
                new ClickStateStore(),
                new WatermarkTracker(2),
                new NoOpOutputSink(),
                new ProcessingStateStore(dbPath),
                new com.lamborghini.aventador.streamprocessor.dashboard.MetricsTracker()
            );
            this.callOrder = callOrder;
            this.failPage = failPage;
            this.failClick = failClick;
        }

        @Override
        public void processPageView(PageViewEvent pageView) {
            callOrder.add("processPageView");
            if (failPage) {
                throw new RuntimeException("page view processing failed");
            }
            this.lastPageView = pageView;
        }

        @Override
        public void processClick(AdClickEvent click) {
            callOrder.add("processClick");
            if (failClick) {
                throw new RuntimeException("click processing failed");
            }
            this.lastClick = click;
        }
    }

    private static class RecordingAck implements Acknowledgment {
        private final List<String> callOrder;
        private boolean called;

        RecordingAck(List<String> callOrder) {
            this.callOrder = callOrder;
            this.called = false;
        }

        @Override
        public void acknowledge() {
            called = true;
            callOrder.add("ack");
        }

        boolean wasCalled() {
            return called;
        }
    }

    private static class NoOpOutputSink implements OutputSink {
        @Override
        public void write(AttributedPageView record) {
            // no-op
        }
    }
}
