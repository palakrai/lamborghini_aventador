package com.lamborghini.aventador.streamprocessor.dashboard;

import com.lamborghini.aventador.streamprocessor.state.ClickStateStore;
import com.lamborghini.aventador.streamprocessor.state.WatermarkTracker;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * REST API for dashboard metrics and visualization.
 */
@RestController
@RequestMapping("/api/dashboard")
@CrossOrigin(origins = "*") // Allow CORS for local development
@RequiredArgsConstructor
public class DashboardController {

    private final MetricsTracker metricsTracker;
    private final WatermarkTracker watermarkTracker;
    private final ClickStateStore clickStore;

    @GetMapping("/metrics")
    public DashboardMetrics getMetrics() {
        MetricsTracker.MetricsSnapshot snapshot = metricsTracker.getSnapshot();
        
        Map<Integer, WatermarkInfo> watermarks = new HashMap<>();
        for (int partition = 0; partition < 10; partition++) { // Check up to 10 partitions
            Instant watermark = watermarkTracker.getWatermark(partition);
            if (!Instant.MIN.equals(watermark)) {
                watermarks.put(partition, new WatermarkInfo(watermark, watermarkTracker.getAllowedLateness().toMinutes()));
            }
        }

        return new DashboardMetrics(
            snapshot.getTotalClicksProcessed(),
            snapshot.getTotalPageViewsProcessed(),
            snapshot.getTotalAttributedOutputs(),
            snapshot.getTotalLateEventsDropped(),
            clickStore.getTotalClickCount(),
            watermarks,
            snapshot.getPartitionLag(),
            snapshot.getRecentEvents()
        );
    }

    @Data
    public static class DashboardMetrics {
        private final long totalClicksProcessed;
        private final long totalPageViewsProcessed;
        private final long totalAttributedOutputs;
        private final long totalLateEventsDropped;
        private final long currentClickStateSize;
        private final Map<Integer, WatermarkInfo> watermarks;
        private final Map<Integer, Long> partitionLag;
        private final java.util.List<MetricsTracker.EventRecord> recentEvents;
    }

    @Data
    public static class WatermarkInfo {
        private final Instant watermark;
        private final double allowedLatenessMinutes;
    }
}
