package com.lamborghini.aventador.streamprocessor.state;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Tracks event-time watermarks with stream awareness to prevent one stream from
 * incorrectly advancing lateness checks for another stream.
 */
@Slf4j
@Component
public class WatermarkTracker {

    public enum StreamType {
        CLICK,
        PAGE_VIEW,
        GLOBAL
    }

    private final Duration allowedLateness;

    private final ConcurrentMap<StreamPartitionKey, Instant> streamPartitionWatermarks = new ConcurrentHashMap<>();

    public WatermarkTracker(@Value("${watermark.allowed-lateness-minutes:2}") int allowedLatenessMinutes) {
        this.allowedLateness = Duration.ofMinutes(allowedLatenessMinutes);
        log.info("Initialized WatermarkTracker with allowed lateness: {} minutes", allowedLatenessMinutes);
    }

    public void updateWatermark(StreamType streamType, int partition, Instant eventTime) {
        if (eventTime == null) {
            return;
        }

        Instant candidateWatermark = eventTime.minus(allowedLateness);
        StreamPartitionKey key = new StreamPartitionKey(streamType, partition);
        streamPartitionWatermarks.merge(key, candidateWatermark, (current, candidate) ->
            candidate.isAfter(current) ? candidate : current
        );
        log.debug("Updated {} watermark for partition {} to {}", streamType, partition, getWatermark(streamType, partition));
    }

    /**
     * Backward-compatible update path for tests and legacy call sites.
     */
    public void updateWatermark(int partition, Instant eventTime) {
        updateWatermark(StreamType.GLOBAL, partition, eventTime);
    }

    public Instant getWatermark(StreamType streamType, int partition) {
        return streamPartitionWatermarks.getOrDefault(new StreamPartitionKey(streamType, partition), Instant.MIN);
    }

    /**
     * Aggregate watermark across all tracked streams for the partition.
     * Uses min() so it is conservative for display and compatibility.
     */
    public Instant getWatermark(int partition) {
        return streamPartitionWatermarks.entrySet().stream()
            .filter(entry -> entry.getKey().partition() == partition)
            .map(Map.Entry::getValue)
            .min(Instant::compareTo)
            .orElse(Instant.MIN);
    }

    public boolean isTooLate(StreamType streamType, int partition, Instant eventTime) {
        if (eventTime == null) {
            return true;
        }
        Instant watermark = getWatermark(streamType, partition);
        if (Instant.MIN.equals(watermark)) {
            return false;
        }
        return eventTime.isBefore(watermark);
    }

    /**
     * Backward-compatible late check against aggregated partition watermark.
     */
    public boolean isTooLate(int partition, Instant eventTime) {
        if (eventTime == null) {
            return true;
        }
        Instant watermark = getWatermark(partition);
        if (Instant.MIN.equals(watermark)) {
            return false;
        }
        return eventTime.isBefore(watermark);
    }

    public Duration getAllowedLateness() {
        return allowedLateness;
    }

    public Optional<Instant> getMinimumWatermark(StreamType streamType) {
        return streamPartitionWatermarks.entrySet().stream()
            .filter(entry -> entry.getKey().streamType() == streamType)
            .map(Map.Entry::getValue)
            .min(Instant::compareTo);
    }

    public Optional<Instant> getMinimumWatermark() {
        return streamPartitionWatermarks.values().stream().min(Instant::compareTo);
    }

    private record StreamPartitionKey(StreamType streamType, int partition) {
    }
}
