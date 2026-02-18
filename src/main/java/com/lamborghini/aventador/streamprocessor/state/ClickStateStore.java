package com.lamborghini.aventador.streamprocessor.state;

import com.lamborghini.aventador.streamprocessor.model.AdClickEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Stores ad click events partitioned by user_id for efficient windowed joins.
 *
 * Thread-safe implementation with per-user locking for fine-grained concurrency.
 * Implements state eviction to prevent unbounded memory growth.
 *
 */
@Slf4j
@Component
public class ClickStateStore {

    // Attribution window: clicks within last 30 minutes can be attributed
    private static final Duration ATTRIBUTION_WINDOW = Duration.ofMinutes(30);

    private record ClickKey(Instant eventTime, String clickId) implements Comparable<ClickKey> {
        @Override
        public int compareTo(ClickKey other) {
            int timeCompare = eventTime.compareTo(other.eventTime);
            if (timeCompare != 0) {
                return timeCompare;
            }
            return clickId.compareTo(other.clickId);
        }
    }

    private static final String MAX_STRING = "\uffff";

    private final ConcurrentMap<String, NavigableMap<ClickKey, AdClickEvent>> clicksByUser = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Set<String>> seenClickIdsByUser = new ConcurrentHashMap<>();
    private final AtomicLong totalClickCount = new AtomicLong(0);

    /**
     * Add a click event to the state store.
     *
     * - Use locks for thread safety
     * - Store clicks sorted by event time (most recent first)
     * - Handle concurrent access properly
     *
     * @param click the ad click event
     */
    public void addClick(AdClickEvent click) {
        if (click == null || click.getUserId() == null || click.getEventTime() == null || click.getClickId() == null) {
            return;
        }

        NavigableMap<ClickKey, AdClickEvent> userClicks = clicksByUser.computeIfAbsent(
            click.getUserId(),
            ignored -> new TreeMap<>()
        );
        Set<String> seenClickIds = seenClickIdsByUser.computeIfAbsent(click.getUserId(), ignored -> new HashSet<>());
        synchronized (userClicks) {
            if (seenClickIds.add(click.getClickId())) {
                userClicks.put(new ClickKey(click.getEventTime(), click.getClickId()), click);
                totalClickCount.incrementAndGet();
            }
        }
        log.debug("Adding click {} for user {}", click.getClickId(), click.getUserId());
    }

    /**
     * Find the most recent click for a user within the attribution window.
     *
     * - Search for clicks in window: [pageViewTime - 30 minutes, pageViewTime]
     * - Return the most recent click within the window
     * - Return null if no click found
     *
     * @param userId the user ID
     * @param pageViewTime the page view event time
     * @return the most recent click within 30 minutes before the page view, or null if none found
     */
    public AdClickEvent findAttributableClick(String userId, Instant pageViewTime) {
        if (userId == null || pageViewTime == null) {
            return null;
        }

        NavigableMap<ClickKey, AdClickEvent> userClicks = clicksByUser.get(userId);
        if (userClicks == null) {
            return null;
        }

        Instant windowStart = pageViewTime.minus(ATTRIBUTION_WINDOW);
        synchronized (userClicks) {
            if (userClicks.isEmpty()) {
                return null;
            }
            ClickKey lookup = new ClickKey(pageViewTime, MAX_STRING);
            var latest = userClicks.floorEntry(lookup);
            if (latest == null) {
                return null;
            }
            if (latest.getValue().getEventTime().isBefore(windowStart)) {
                return null;
            }
            log.debug("Finding attributable click for user {} at time {}", userId, pageViewTime);
            return latest.getValue();
        }
    }

    /**
     * Evict old clicks that are beyond the retention window.
     * Prevents unbounded memory growth.
     *
     * - Remove clicks older than the cutoff time
     * - Clean up empty user entries
     * - Return count of evicted clicks
     *
     * @param cutoffTime clicks older than this time should be evicted
     * @return number of clicks evicted
     */
    public int evictOldClicks(Instant cutoffTime) {
        if (cutoffTime == null) {
            return 0;
        }

        int evicted = 0;
        for (var entry : clicksByUser.entrySet()) {
            String userId = entry.getKey();
            NavigableMap<ClickKey, AdClickEvent> clicks = entry.getValue();
            Set<String> seenClickIds = seenClickIdsByUser.get(userId);
            if (seenClickIds == null) {
                seenClickIds = new HashSet<>();
                seenClickIdsByUser.put(userId, seenClickIds);
            }

            synchronized (clicks) {
                var toEvict = new TreeMap<>(clicks.headMap(new ClickKey(cutoffTime, MAX_STRING), false));
                for (AdClickEvent removed : toEvict.values()) {
                    if (clicks.remove(new ClickKey(removed.getEventTime(), removed.getClickId())) != null) {
                        seenClickIds.remove(removed.getClickId());
                        evicted++;
                        totalClickCount.decrementAndGet();
                    }
                }

                if (clicks.isEmpty()) {
                    clicksByUser.remove(userId, clicks);
                    seenClickIdsByUser.remove(userId, seenClickIds);
                }
            }
        }

        log.debug("Evicting clicks older than {}", cutoffTime);
        return evicted;
    }

    /**
     * Get the total number of clicks currently in state.
     *
     * @return total click count across all users
     */
    public long getTotalClickCount() {
        return totalClickCount.get();
    }
}
