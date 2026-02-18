# Real-time Session Attribution Processor

This service performs an event-time windowed join between `page_views` and `ad_clicks` and writes `attributed_page_views`.

Primary implementation language: **Java** (`src/main/java`).

## Problem

For each `page_view`, attribute the most recent `ad_click` for the same `user_id` within the prior 30 minutes.

## Architecture

- `consumer/StreamConsumer`: Kafka listeners with manual acknowledgment.
- `engine/JoinEngine`: watermark-aware join and emission logic.
- `state/WatermarkTracker`: per-partition watermark tracking.
- `state/ClickStateStore`: in-memory click state with dedup and eviction.
- `state/ProcessingStateStore`: persistent SQLite state for restart safety.
- `output/SqliteOutputSink`: idempotent output writes (`ON CONFLICT(page_view_id)`).

## Diagrams

![Overall Architecture Diagram](overall_flow_diagram.png)
System-level flow: ingestion, join engine, persistent state, output sink, and ack path.

![Event Lifecycle Diagram](event_flow.png)
Record-level flow: late check, durable staging, buffering, watermark-safe emit, and acknowledgment.

## Semantics

- Join window: `[page_view_time - 30m, page_view_time]`.
- Match policy: latest click in the window.
- Watermark: per partition, monotonic, with stream-aware tracking (`click` and `page_view`) to avoid cross-topic false-late drops.
- Emit strategy: page views are buffered and emitted when watermark-safe.
- Late data policy: drop + log (no DLQ in this version).
- Partitioning assumption: both topics are keyed by `user_id` and use compatible partitioning, so related click/page-view events land on the same partition id.

## Output Schema

The processor emits `attributed_page_view` records with the following fields:

- `page_view_id` (string): The `event_id` from the original `page_view` event
- `user_id` (string): The user who viewed the page
- `event_time` (ISO timestamp): The timestamp from the original `page_view` event
- `url` (string): The URL from the original `page_view` event
- `attributed_campaign_id` (string, nullable): The `campaign_id` from the matched `ad_click`, or `null` if no click found within the 30-minute window
- `attributed_click_id` (string, nullable): The `click_id` from the matched `ad_click`, or `null` if no click found within the 30-minute window

Note: `page_id` is not present in the provided input schema, so it is not part of the emitted record.

**Example output (with attribution):**
```json
{
  "page_view_id": "pv_1",
  "user_id": "user_1",
  "event_time": "2024-01-01T12:10:00Z",
  "url": "https://example.com/product",
  "attributed_campaign_id": "campaign_A",
  "attributed_click_id": "click_1"
}
```

**Example output (no attribution):**
```json
{
  "page_view_id": "pv_2",
  "user_id": "user_1",
  "event_time": "2024-01-01T12:05:00Z",
  "url": "https://example.com/product",
  "attributed_campaign_id": null,
  "attributed_click_id": null
}
```

Outputs are written to SQLite at `./output/attributed_page_views.db` (configurable via `output.database.path`). The output sink uses idempotent upserts by `page_view_id` to prevent duplicates on reprocessing.

## Delivery Guarantees and Failure Modes

- Offsets are acknowledged manually after successful processing.
- Buffered state is durably staged in SQLite before acknowledgment.
- Output is idempotent by `page_view_id`, so replay does not create duplicate logical output.
- On restart, persisted pending page views, click state, and partition progress are restored.
- Effective guarantee: at-least-once processing with idempotent sink behavior.

## State Management

- Clicks are keyed by `user_id`, ordered by event time.
- Click dedup key: `click_id`.
- Page-view dedup key: `event_id` (pending + emitted tracking).
- Scheduled eviction removes old click state from memory and SQLite.

## Local Setup

Requirements:
- Java 21
- Maven 3.9+
- Docker (optional)

Verify environment:

```bash
bash test-setup.sh
```

Run tests:

```bash
mvn clean test
```

Run application:

## Quickstart

**Fastest reviewer flow (runs everything):**
```bash
make demo
```
This single command:
1. Resets state (clears old DB/logs)
2. Starts the full stack (Kafka + Processor + Dashboard)
3. Runs the data generator to send test events

**Open Dashboard:** http://localhost:8080/dashboard

---

## Alternative Run Methods

**1. Docker only (no auto-reset/auto-events):**
```bash
docker compose up -d --build
```
Then run the generator manually: `python3 data_generator.py`

**2. Local Java + Docker Kafka:**
```bash
docker compose up -d zookeeper kafka kafka-ui
mvn spring-boot:run
```
Then run the generator manually: `python3 data_generator.py`

**3. Dashboard only (no processing):**
```bash
mvn spring-boot:run -Dspring-boot.run.profiles=dashboard-only
```
## Requirements Coverage

### 1) Stream Join + Out-of-Order Handling ✓

- **Out-of-order events**: Handled via per-partition watermarks (`WatermarkTracker`)
- **Configurable allowed lateness**: Set via `watermark.allowed-lateness-minutes` (default: 2 minutes)
- **Emit strategy**: Emit-once when watermark-safe (page views buffered until `event_time <= watermark`)
- **Edge cases handled**:
  - ✓ Click arrives after page_view within lateness: `handlesOutOfOrderClickArrivalWithinLateness` test
  - ✓ Multiple clicks in 30-min window → latest click: `attributesToLatestClickInWindow` test
  - ✓ Duplicate clicks → one attributed page view: Deduplication by `click_id` in `ClickStateStore`
  - ✓ Late events beyond lateness → dropped: `dropsTooLateEvents` test

### 2) Offset Management & Delivery Guarantees ✓

- **Consumer loop**: `StreamConsumer` with `@KafkaListener` for both `ad_clicks` and `page_views` topics
- **Offset tracking**: Kafka `ConsumerRecord` provides `partition` and `offset`; stored in events and persisted
- **Output sink**: `SqliteOutputSink.write()` writes to SQLite database
- **Offset commit**: Manual acknowledgment (`AckMode.MANUAL`) only after successful processing
- **Crash/restart resilience**: 
  - State persisted in `ProcessingStateStore` (SQLite)
  - `JoinEngine.restoreState()` reloads pending page views, clicks, and partition progress
  - Tested: `restoresPendingPageViewsAfterRestart` test
- **Delivery guarantees**: Documented in "Delivery Guarantees and Failure Modes" section

### 3) Concurrency ✓

- **Multiple workers**: `ConcurrentKafkaListenerContainerFactory` with configurable concurrency (default: 3 threads)
- **Thread-safety**: 
  - Per-partition locks (`partitionLocks`) in `JoinEngine`
  - Per-user synchronized blocks in `ClickStateStore`
  - Thread-safe collections (`ConcurrentHashMap`, `ConcurrentMap`)
- **Concurrent load tested**: `JoinEngineConcurrencyTest` validates concurrent partition processing

### 4) Determinism + Testability ✓

- **Deterministic test harness**: All tests use fixed event sets with known timestamps and offsets
- **Exact output assertions**: Tests verify exact attribution (`assertEquals` on campaign_id, click_id, nulls)
- **Restart test**: `restoresPendingPageViewsAfterRestart` simulates crash/restart scenario

### Input/Output Contract ✓

- **Input format**: `(topic, partition, offset, payload_json)` via Kafka `ConsumerRecord`
- **Output sink**: `OutputSink.write(AttributedPageView)` interface
- **Offset commit**: Manual acknowledgment via Spring Kafka `Acknowledgment.acknowledge()`

### Event Schemas ✓

- **Input: Page View Event**: Matches schema (fields: `user_id`, `event_time`, `url`, `event_id`)
- **Input: Ad Click Event**: Matches schema (fields: `user_id`, `event_time`, `campaign_id`, `click_id`)
- **Output: Attributed Page View**: Matches schema (see "Output Schema" section above)

### Test Scenarios Coverage ✓

| Scenario | Test Coverage | Status |
|----------|---------------|--------|
| **Normal** | `attributesToLatestClickInWindow` | ✓ |
| **Out-of-order** | `handlesOutOfOrderClickArrivalWithinLateness` | ✓ |
| **Multiple clicks** | `attributesToLatestClickInWindow` (2 clicks) | ✓ |
| **Old click** | `ignoresOldClickOutsideAttributionWindow` (end-to-end) + `ignoresClicksOutsideAttributionWindow` (unit) | ✓ |
| **Late event** | `dropsTooLateEvents` | ✓ |
| **No click** | `emitsNullAttributionWhenNoClick` | ✓ |

## Validation Summary

Latest run:
- Build status: `SUCCESS`
- Tests: `20` (8 JoinEngine, 4 ClickStateStore, 3 WatermarkTracker, 4 StreamConsumer, 1 Concurrency)
- Failures: `0`
- Errors: `0`
- Skipped: `0`

Covered by tests:
- Watermark monotonicity and late detection
- Windowed latest-click attribution
- Out-of-order handling
- Too-late drops
- Click and page-view deduplication
- Restart recovery of pending buffered state
- Concurrent partition processing
- Ack-after-success and no-ack-on-failure behavior

## Scaling Notes

- Throughput scales with Kafka partitions and consumer concurrency.
- Current SQLite approach is suitable for single-node challenge scope.
- For larger scale, replace SQLite state/output with a distributed state backend while preserving the same semantics.

## Bonus: Real-time Dashboard

A web-based dashboard is included to visualize the stream processor in real-time.

**Features:**
- Live event stream visualization (clicks, page views, attributed outputs)
- Current watermark position per partition
- Attribution matches being made
- State size / memory usage metrics
- Processing lag by partition
- Late event tracking


**To run:**
1. Start full stack: `docker compose up -d --build`
2. (Optional) send events: `python3 data_generator.py`
3. Open `http://localhost:8080/dashboard`

The dashboard polls the REST API (`/api/dashboard/metrics`) every 2 seconds to display real-time metrics.

See `dashboard/README.md` for more details.

---



## Repository Notes

- The evaluated production solution is the Java implementation under `src/main/java`.
- `data_generator.py` is a helper script used to produce test events into Kafka.
