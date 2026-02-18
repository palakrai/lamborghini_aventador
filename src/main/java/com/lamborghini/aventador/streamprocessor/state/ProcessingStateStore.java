package com.lamborghini.aventador.streamprocessor.state;

import com.lamborghini.aventador.streamprocessor.model.AdClickEvent;
import com.lamborghini.aventador.streamprocessor.model.PageViewEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Persistent state store used for crash/restart safety.
 */
@Slf4j
@Component
public class ProcessingStateStore {

    private static final String LEGACY_PROGRESS_STREAM = "global";

    private static final String CREATE_CLICKS_TABLE_SQL = """
        CREATE TABLE IF NOT EXISTS click_state (
            click_id TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            event_time TEXT NOT NULL,
            campaign_id TEXT NOT NULL,
            partition_id INTEGER NOT NULL,
            offset_value INTEGER NOT NULL
        )
        """;

    private static final String CREATE_PENDING_PAGE_VIEWS_TABLE_SQL = """
        CREATE TABLE IF NOT EXISTS pending_page_views (
            page_view_id TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            event_time TEXT NOT NULL,
            url TEXT NOT NULL,
            partition_id INTEGER NOT NULL,
            offset_value INTEGER NOT NULL
        )
        """;

    // Kept for backward compatibility with previously persisted challenge runs.
    private static final String CREATE_PARTITION_PROGRESS_TABLE_SQL = """
        CREATE TABLE IF NOT EXISTS partition_progress (
            partition_id INTEGER PRIMARY KEY,
            max_event_time TEXT NOT NULL
        )
        """;

    private static final String CREATE_PARTITION_STREAM_PROGRESS_TABLE_SQL = """
        CREATE TABLE IF NOT EXISTS partition_stream_progress (
            stream_type TEXT NOT NULL,
            partition_id INTEGER NOT NULL,
            max_event_time TEXT NOT NULL,
            PRIMARY KEY(stream_type, partition_id)
        )
        """;

    private static final String CREATE_EMITTED_PAGE_VIEWS_TABLE_SQL = """
        CREATE TABLE IF NOT EXISTS emitted_page_views (
            page_view_id TEXT PRIMARY KEY,
            emitted_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """;

    private static final String UPSERT_CLICK_SQL = """
        INSERT INTO click_state(click_id, user_id, event_time, campaign_id, partition_id, offset_value)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(click_id) DO UPDATE SET
            user_id = excluded.user_id,
            event_time = excluded.event_time,
            campaign_id = excluded.campaign_id,
            partition_id = excluded.partition_id,
            offset_value = excluded.offset_value
        """;

    private static final String UPSERT_PENDING_PAGE_VIEW_SQL = """
        INSERT INTO pending_page_views(page_view_id, user_id, event_time, url, partition_id, offset_value)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(page_view_id) DO UPDATE SET
            user_id = excluded.user_id,
            event_time = excluded.event_time,
            url = excluded.url,
            partition_id = excluded.partition_id,
            offset_value = excluded.offset_value
        """;

    private static final String UPSERT_PARTITION_PROGRESS_SQL = """
        INSERT INTO partition_progress(partition_id, max_event_time)
        VALUES (?, ?)
        ON CONFLICT(partition_id) DO UPDATE SET
            max_event_time = CASE
                WHEN excluded.max_event_time > partition_progress.max_event_time THEN excluded.max_event_time
                ELSE partition_progress.max_event_time
            END
        """;

    private static final String UPSERT_PARTITION_STREAM_PROGRESS_SQL = """
        INSERT INTO partition_stream_progress(stream_type, partition_id, max_event_time)
        VALUES (?, ?, ?)
        ON CONFLICT(stream_type, partition_id) DO UPDATE SET
            max_event_time = CASE
                WHEN excluded.max_event_time > partition_stream_progress.max_event_time THEN excluded.max_event_time
                ELSE partition_stream_progress.max_event_time
            END
        """;

    private static final String INSERT_EMITTED_PAGE_VIEW_SQL = """
        INSERT INTO emitted_page_views(page_view_id) VALUES (?)
        ON CONFLICT(page_view_id) DO NOTHING
        """;

    private final String databasePath;

    public ProcessingStateStore(@Value("${output.database.path:./output/attributed_page_views.db}") String databasePath) {
        this.databasePath = databasePath;
        initialize();
    }

    private void initialize() {
        try {
            Path parent = Path.of(databasePath).toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            try (Connection conn = openConnection()) {
                conn.createStatement().execute(CREATE_CLICKS_TABLE_SQL);
                conn.createStatement().execute(CREATE_PENDING_PAGE_VIEWS_TABLE_SQL);
                conn.createStatement().execute(CREATE_PARTITION_PROGRESS_TABLE_SQL);
                conn.createStatement().execute(CREATE_PARTITION_STREAM_PROGRESS_TABLE_SQL);
                conn.createStatement().execute(CREATE_EMITTED_PAGE_VIEWS_TABLE_SQL);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to initialize processing state store", e);
        }
    }

    public void saveClick(AdClickEvent click) {
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(UPSERT_CLICK_SQL)) {
            conn.setAutoCommit(false);
            stmt.setString(1, click.getClickId());
            stmt.setString(2, click.getUserId());
            stmt.setString(3, click.getEventTime().toString());
            stmt.setString(4, click.getCampaignId());
            stmt.setInt(5, click.getPartition());
            stmt.setLong(6, click.getOffset());
            stmt.executeUpdate();
            conn.commit();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to persist click " + click.getClickId(), e);
        }
    }

    public void savePendingPageView(PageViewEvent pageView) {
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(UPSERT_PENDING_PAGE_VIEW_SQL)) {
            conn.setAutoCommit(false);
            stmt.setString(1, pageView.getEventId());
            stmt.setString(2, pageView.getUserId());
            stmt.setString(3, pageView.getEventTime().toString());
            stmt.setString(4, pageView.getUrl());
            stmt.setInt(5, pageView.getPartition());
            stmt.setLong(6, pageView.getOffset());
            stmt.executeUpdate();
            conn.commit();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to persist pending page view " + pageView.getEventId(), e);
        }
    }

    public void deletePendingPageView(String pageViewId) {
        String sql = "DELETE FROM pending_page_views WHERE page_view_id = ?";
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(sql)) {
            conn.setAutoCommit(false);
            stmt.setString(1, pageViewId);
            stmt.executeUpdate();
            conn.commit();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to delete pending page view " + pageViewId, e);
        }
    }

    public int deleteClicksOlderThan(Instant cutoff) {
        String sql = "DELETE FROM click_state WHERE event_time < ?";
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(sql)) {
            conn.setAutoCommit(false);
            stmt.setString(1, cutoff.toString());
            int deleted = stmt.executeUpdate();
            conn.commit();
            return deleted;
        } catch (SQLException e) {
            throw new RuntimeException("Failed to evict old persisted clicks", e);
        }
    }

    public void savePartitionEventTime(String streamType, int partition, Instant eventTime) {
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(UPSERT_PARTITION_STREAM_PROGRESS_SQL)) {
            conn.setAutoCommit(false);
            stmt.setString(1, streamType);
            stmt.setInt(2, partition);
            stmt.setString(3, eventTime.toString());
            stmt.executeUpdate();
            conn.commit();
        } catch (SQLException e) {
            throw new RuntimeException(
                "Failed to persist partition progress for stream " + streamType + " partition " + partition,
                e
            );
        }
    }

    /**
     * Backward-compatible API used by older tests/callers.
     */
    public void savePartitionEventTime(int partition, Instant eventTime) {
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(UPSERT_PARTITION_PROGRESS_SQL)) {
            conn.setAutoCommit(false);
            stmt.setInt(1, partition);
            stmt.setString(2, eventTime.toString());
            stmt.executeUpdate();
            conn.commit();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to persist partition progress for " + partition, e);
        }

        savePartitionEventTime(LEGACY_PROGRESS_STREAM, partition, eventTime);
    }

    public void markPageViewEmitted(String pageViewId) {
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(INSERT_EMITTED_PAGE_VIEW_SQL)) {
            conn.setAutoCommit(false);
            stmt.setString(1, pageViewId);
            stmt.executeUpdate();
            conn.commit();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to mark page view as emitted " + pageViewId, e);
        }
    }

    public boolean isPageViewEmitted(String pageViewId) {
        String sql = "SELECT 1 FROM emitted_page_views WHERE page_view_id = ?";
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, pageViewId);
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to check emitted page view " + pageViewId, e);
        }
    }

    public List<AdClickEvent> loadClicks() {
        String sql = "SELECT user_id, event_time, campaign_id, click_id, partition_id, offset_value FROM click_state";
        List<AdClickEvent> clicks = new ArrayList<>();
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(sql); ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                AdClickEvent click = AdClickEvent.builder()
                    .userId(rs.getString("user_id"))
                    .eventTime(Instant.parse(rs.getString("event_time")))
                    .campaignId(rs.getString("campaign_id"))
                    .clickId(rs.getString("click_id"))
                    .build();
                click.setPartition(rs.getInt("partition_id"));
                click.setOffset(rs.getLong("offset_value"));
                clicks.add(click);
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to load persisted clicks", e);
        }
        return clicks;
    }

    public List<PageViewEvent> loadPendingPageViews() {
        String sql = "SELECT page_view_id, user_id, event_time, url, partition_id, offset_value FROM pending_page_views";
        List<PageViewEvent> pageViews = new ArrayList<>();
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(sql); ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                PageViewEvent pageView = PageViewEvent.builder()
                    .eventId(rs.getString("page_view_id"))
                    .userId(rs.getString("user_id"))
                    .eventTime(Instant.parse(rs.getString("event_time")))
                    .url(rs.getString("url"))
                    .build();
                pageView.setPartition(rs.getInt("partition_id"));
                pageView.setOffset(rs.getLong("offset_value"));
                pageViews.add(pageView);
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to load pending page views", e);
        }
        return pageViews;
    }

    public Map<Integer, Instant> loadPartitionProgress(String streamType) {
        String sql = "SELECT partition_id, max_event_time FROM partition_stream_progress WHERE stream_type = ?";
        Map<Integer, Instant> result = new HashMap<>();
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, streamType);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    result.put(rs.getInt("partition_id"), Instant.parse(rs.getString("max_event_time")));
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to load partition progress for stream " + streamType, e);
        }
        return result;
    }

    public Map<Integer, Instant> loadPartitionProgress() {
        String sql = "SELECT partition_id, max_event_time FROM partition_progress";
        Map<Integer, Instant> result = new HashMap<>();
        try (Connection conn = openConnection(); PreparedStatement stmt = conn.prepareStatement(sql); ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                result.put(rs.getInt("partition_id"), Instant.parse(rs.getString("max_event_time")));
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to load partition progress", e);
        }

        if (!result.isEmpty()) {
            return result;
        }

        return loadPartitionProgress(LEGACY_PROGRESS_STREAM);
    }

    private Connection openConnection() throws SQLException {
        return DriverManager.getConnection("jdbc:sqlite:" + databasePath);
    }
}
