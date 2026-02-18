package com.lamborghini.aventador.streamprocessor.dashboard;

import com.lamborghini.aventador.streamprocessor.model.AdClickEvent;
import com.lamborghini.aventador.streamprocessor.model.AttributedPageView;
import com.lamborghini.aventador.streamprocessor.model.PageViewEvent;
import lombok.Data;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Tracks metrics and recent events for dashboard visualization.
 */
@Component
public class MetricsTracker {

    private static final int MAX_RECENT_EVENTS = 100;

    private final Queue<EventRecord> recentEvents = new ConcurrentLinkedQueue<>();
    private final AtomicLong totalClicksProcessed = new AtomicLong(0);
    private final AtomicLong totalPageViewsProcessed = new AtomicLong(0);
    private final AtomicLong totalAttributedOutputs = new AtomicLong(0);
    private final AtomicLong totalLateEventsDropped = new AtomicLong(0);
    private final Map<Integer, Long> partitionLag = new ConcurrentHashMap<>();

    public void recordClick(AdClickEvent click, Instant processingTime) {
        recordClick(click, processingTime, false);
    }

    public void recordClick(AdClickEvent click, Instant processingTime, boolean outOfOrder) {
        totalClicksProcessed.incrementAndGet();
        addEvent(new EventRecord("click", click.getUserId(), click.getEventTime(), processingTime,
                Map.of("clickId", click.getClickId(), "campaignId", click.getCampaignId(), "partition",
                        click.getPartition()),
                outOfOrder));
    }

    public void recordPageView(PageViewEvent pageView, Instant processingTime) {
        totalPageViewsProcessed.incrementAndGet();
        addEvent(new EventRecord("page_view", pageView.getUserId(), pageView.getEventTime(), processingTime,
                Map.of("eventId", pageView.getEventId(), "url", pageView.getUrl(), "partition",
                        pageView.getPartition()),
                false));
    }

    public void recordAttributedOutput(AttributedPageView output, Instant processingTime) {
        totalAttributedOutputs.incrementAndGet();
        addEvent(new EventRecord("attributed", output.getUserId(), output.getEventTime(), processingTime,
                Map.of("pageViewId", output.getPageViewId(),
                        "attributedCampaignId",
                        output.getAttributedCampaignId() != null ? output.getAttributedCampaignId() : "null",
                        "attributedClickId",
                        output.getAttributedClickId() != null ? output.getAttributedClickId() : "null"),
                false));
    }

    public void recordLateEvent(String sourceEventType, int partition, Instant sourceEventTime,
            Instant processingTime) {
        totalLateEventsDropped.incrementAndGet();
        Instant effectiveEventTime = sourceEventTime != null ? sourceEventTime : Instant.now();
        Instant effectiveProcessingTime = processingTime != null ? processingTime : Instant.now();
        addEvent(new EventRecord("late", null, effectiveEventTime, effectiveProcessingTime,
                Map.of("eventType", sourceEventType, "partition", partition), false));
    }

    public void updatePartitionLag(int partition, long lagMs) {
        partitionLag.put(partition, lagMs);
    }

    private void addEvent(EventRecord event) {
        recentEvents.offer(event);
        while (recentEvents.size() > MAX_RECENT_EVENTS) {
            recentEvents.poll();
        }
    }

    public MetricsSnapshot getSnapshot() {
        List<EventRecord> events = new ArrayList<>(recentEvents);
        events.sort(Comparator.comparing(EventRecord::getProcessingTime).reversed());
        return new MetricsSnapshot(
                totalClicksProcessed.get(),
                totalPageViewsProcessed.get(),
                totalAttributedOutputs.get(),
                totalLateEventsDropped.get(),
                new HashMap<>(partitionLag),
                events.stream().limit(50).collect(Collectors.toList()));
    }

    @Data
    public static class MetricsSnapshot {
        private final long totalClicksProcessed;
        private final long totalPageViewsProcessed;
        private final long totalAttributedOutputs;
        private final long totalLateEventsDropped;
        private final Map<Integer, Long> partitionLag;
        private final List<EventRecord> recentEvents;
    }

    @Data
    public static class EventRecord {
        private final String eventType; // "click", "page_view", "attributed", "late"
        private final String userId;
        private final Instant eventTime;
        private final Instant processingTime;
        private final Map<String, Object> metadata;
        /**
         * True when a click arrived after a page view was already observed for the same
         * partition.
         */
        private final boolean outOfOrder;
    }
}
