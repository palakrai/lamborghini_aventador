package com.lamborghini.aventador.streamprocessor.engine;

import com.lamborghini.aventador.streamprocessor.dashboard.MetricsTracker;
import com.lamborghini.aventador.streamprocessor.model.AdClickEvent;
import com.lamborghini.aventador.streamprocessor.model.AttributedPageView;
import com.lamborghini.aventador.streamprocessor.model.PageViewEvent;
import com.lamborghini.aventador.streamprocessor.output.OutputSink;
import com.lamborghini.aventador.streamprocessor.state.ClickStateStore;
import com.lamborghini.aventador.streamprocessor.state.ProcessingStateStore;
import com.lamborghini.aventador.streamprocessor.state.WatermarkTracker;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Core join engine that performs windowed attribution joins between page views
 * and ad clicks.
 *
 * Join semantics:
 * - For each page_view, find the most recent ad_click for the same user
 * within 30 minutes before the page view (in event time)
 * - Handle out-of-order arrivals through watermark tracking
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class JoinEngine {

    private static final Duration ATTRIBUTION_WINDOW = Duration.ofMinutes(30);

    private static final String CLICK_STREAM = "click";
    private static final String PAGE_VIEW_STREAM = "page_view";

    private final ClickStateStore clickStore;
    private final WatermarkTracker watermarkTracker;
    private final OutputSink outputSink;
    private final ProcessingStateStore processingStateStore;
    private final MetricsTracker metricsTracker;
    private final Map<Integer, PriorityQueue<PageViewEvent>> pendingPageViews = new ConcurrentHashMap<>();
    private final Set<String> pendingPageViewIds = ConcurrentHashMap.newKeySet();
    private final Map<Integer, Object> partitionLocks = new ConcurrentHashMap<>();

    @PostConstruct
    public void restoreState() {
        Map<Integer, Instant> clickProgress = processingStateStore.loadPartitionProgress(CLICK_STREAM);
        Map<Integer, Instant> pageViewProgress = processingStateStore.loadPartitionProgress(PAGE_VIEW_STREAM);

        if (clickProgress.isEmpty() && pageViewProgress.isEmpty()) {
            // Legacy fallback for runs that persisted only partition_progress.
            processingStateStore.loadPartitionProgress().forEach((partition, eventTime) -> {
                watermarkTracker.updateWatermark(WatermarkTracker.StreamType.CLICK, partition, eventTime);
                watermarkTracker.updateWatermark(WatermarkTracker.StreamType.PAGE_VIEW, partition, eventTime);
            });
        } else {
            clickProgress.forEach((partition, eventTime) -> watermarkTracker
                    .updateWatermark(WatermarkTracker.StreamType.CLICK, partition, eventTime));
            pageViewProgress.forEach((partition, eventTime) -> watermarkTracker
                    .updateWatermark(WatermarkTracker.StreamType.PAGE_VIEW, partition, eventTime));
        }

        for (AdClickEvent click : processingStateStore.loadClicks()) {
            clickStore.addClick(click);
        }

        for (PageViewEvent pageView : processingStateStore.loadPendingPageViews()) {
            if (processingStateStore.isPageViewEmitted(pageView.getEventId())) {
                processingStateStore.deletePendingPageView(pageView.getEventId());
                continue;
            }
            pendingPageViews.computeIfAbsent(
                    pageView.getPartition(),
                    ignored -> new PriorityQueue<>(Comparator.comparing(PageViewEvent::getEventTime))).offer(pageView);
            pendingPageViewIds.add(pageView.getEventId());
        }

        for (Integer partition : pendingPageViews.keySet()) {
            emitWatermarkSafePageViews(partition);
        }
        log.info("Restored persistent state: {} pending partitions", pendingPageViews.size());
    }

    /**
     * Process an ad click event.
     */
    public void processClick(AdClickEvent click) {
        if (click == null || click.getEventTime() == null) {
            return;
        }
        int partition = click.getPartition();
        Object lock = partitionLocks.computeIfAbsent(partition, ignored -> new Object());
        synchronized (lock) {
            if (watermarkTracker.isTooLate(WatermarkTracker.StreamType.CLICK, partition, click.getEventTime())) {
                log.warn("Dropping too-late click {} in partition {} at {}", click.getClickId(), partition,
                        click.getEventTime());
                metricsTracker.recordLateEvent("click", partition, click.getEventTime(), Instant.now());
                return;
            }

            // A click is "out of order" if it arrives after a page view has already
            // advanced
            // the page-view watermark past this click's event time.
            Instant pvWatermark = watermarkTracker.getWatermark(WatermarkTracker.StreamType.PAGE_VIEW, partition);
            boolean outOfOrder = !Instant.MIN.equals(pvWatermark) && click.getEventTime().isBefore(pvWatermark);

            processingStateStore.saveClick(click);
            processingStateStore.savePartitionEventTime(CLICK_STREAM, partition, click.getEventTime());
            clickStore.addClick(click);
            watermarkTracker.updateWatermark(WatermarkTracker.StreamType.CLICK, partition, click.getEventTime());
            emitWatermarkSafePageViews(partition);
            metricsTracker.recordClick(click, Instant.now(), outOfOrder);
        }
        log.debug("Processing click: {}", click.getClickId());
    }

    /**
     * Process a page view event.
     */
    public void processPageView(PageViewEvent pageView) {
        if (pageView == null || pageView.getEventTime() == null) {
            return;
        }
        int partition = pageView.getPartition();
        Object lock = partitionLocks.computeIfAbsent(partition, ignored -> new Object());
        synchronized (lock) {
            if (isPageViewTooLate(partition, pageView.getEventTime())) {
                log.warn("Dropping too-late page view {} in partition {} at {}",
                        pageView.getEventId(), partition, pageView.getEventTime());
                metricsTracker.recordLateEvent("page_view", partition, pageView.getEventTime(), Instant.now());
                return;
            }
            if (processingStateStore.isPageViewEmitted(pageView.getEventId())) {
                log.debug("Skipping already emitted page view {}", pageView.getEventId());
                return;
            }
            if (pendingPageViewIds.contains(pageView.getEventId())) {
                log.debug("Skipping duplicate pending page view {}", pageView.getEventId());
                return;
            }

            processingStateStore.savePartitionEventTime(PAGE_VIEW_STREAM, partition, pageView.getEventTime());
            watermarkTracker.updateWatermark(WatermarkTracker.StreamType.PAGE_VIEW, partition, pageView.getEventTime());
            processingStateStore.savePendingPageView(pageView);
            pendingPageViews.computeIfAbsent(
                    partition,
                    ignored -> new PriorityQueue<>(Comparator.comparing(PageViewEvent::getEventTime))).offer(pageView);
            pendingPageViewIds.add(pageView.getEventId());
            emitWatermarkSafePageViews(partition);
            metricsTracker.recordPageView(pageView, Instant.now());
        }
        log.debug("Processing page view: {}", pageView.getEventId());
    }

    /**
     * Scheduled task to evict old clicks from state.
     */
    @Scheduled(fixedRate = 30000)
    public void evictOldClicks() {
        Instant baseline = watermarkTracker.getMinimumWatermark(WatermarkTracker.StreamType.CLICK)
                .orElse(Instant.now().minus(Duration.ofMinutes(2)));
        Instant cutoff = baseline.minus(ATTRIBUTION_WINDOW).minus(watermarkTracker.getAllowedLateness());
        int evicted = clickStore.evictOldClicks(cutoff);
        int persistedEvicted = processingStateStore.deleteClicksOlderThan(cutoff);
        if (evicted > 0) {
            log.info("Evicted {} in-memory clicks and {} persisted clicks older than {}", evicted, persistedEvicted,
                    cutoff);
        } else {
            log.debug("No click state eviction needed at cutoff {}", cutoff);
        }
    }

    private boolean isPageViewTooLate(int partition, Instant eventTime) {
        // If click watermark exists, use it. This preserves prior behavior where
        // page views older than established partition progress are dropped.
        Instant clickWatermark = watermarkTracker.getWatermark(WatermarkTracker.StreamType.CLICK, partition);
        if (!Instant.MIN.equals(clickWatermark)) {
            return eventTime.isBefore(clickWatermark);
        }

        return watermarkTracker.isTooLate(WatermarkTracker.StreamType.PAGE_VIEW, partition, eventTime);
    }

    private void emitWatermarkSafePageViews(int partition) {
        PriorityQueue<PageViewEvent> queue = pendingPageViews.get(partition);
        if (queue == null || queue.isEmpty()) {
            return;
        }

        Instant clickWatermark = watermarkTracker.getWatermark(WatermarkTracker.StreamType.CLICK, partition);
        if (Instant.MIN.equals(clickWatermark)) {
            return;
        }

        while (!queue.isEmpty()) {
            PageViewEvent next = queue.peek();
            if (next.getEventTime().isAfter(clickWatermark)) {
                break;
            }
            queue.poll();
            pendingPageViewIds.remove(next.getEventId());
            if (processingStateStore.isPageViewEmitted(next.getEventId())) {
                processingStateStore.deletePendingPageView(next.getEventId());
                continue;
            }
            emitAttribution(next);
            processingStateStore.markPageViewEmitted(next.getEventId());
            processingStateStore.deletePendingPageView(next.getEventId());
        }
        if (queue.isEmpty()) {
            pendingPageViews.remove(partition, queue);
        }
    }

    private void emitAttribution(PageViewEvent pageView) {
        AdClickEvent matchedClick = clickStore.findAttributableClick(pageView.getUserId(), pageView.getEventTime());
        AttributedPageView output = AttributedPageView.builder()
                .pageViewId(pageView.getEventId())
                .userId(pageView.getUserId())
                .eventTime(pageView.getEventTime())
                .url(pageView.getUrl())
                .attributedCampaignId(matchedClick == null ? null : matchedClick.getCampaignId())
                .attributedClickId(matchedClick == null ? null : matchedClick.getClickId())
                .build();
        outputSink.write(output);
        metricsTracker.recordAttributedOutput(output, Instant.now());
    }
}
