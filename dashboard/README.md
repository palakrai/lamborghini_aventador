# Stream Processor Dashboard

A real-time web dashboard for visualising the stream processor's behaviour.

## Features

- **Live Event Stream**: Visual representation of incoming clicks, page views, attributed outputs, and late/dropped events
- **Out-of-Order Detection**: Clicks that arrive after a page view has advanced the watermark are highlighted with an `⚡ OUT-OF-ORDER` badge
- **Event Inspector**: Click any event row to expand a full detail panel (userId, eventTime, processingTime, partition, offset, campaignId, etc.)
- **Attribution Timeline**: Shows the causal chain — ad click → 30-min window → page view → attribution result
- **Watermark Tracking**: Current watermark position per partition with allowed lateness
- **State Metrics**: Click state size (memory usage)
- **Processing Lag**: Lag by partition in ms
- **Late Events**: Counter + red `dropped` badge in the event feed
- **Colour Legend**: Green=click, Orange=out-of-order click, Blue=page view, Yellow=attributed, Red=late

## Running the Dashboard

1. Start the Spring Boot application:
   ```bash
   mvn spring-boot:run
   ```

2. Open the dashboard in your browser:
   ```
   http://localhost:8080/dashboard
   ```

## One-liner demo (Docker)

```bash
make demo
```

This resets state, starts Kafka + the stream processor via Docker Compose, then sends all test events. Open http://localhost:8080/dashboard to watch everything in real time.

## Testing the UI with real events

1. Start Kafka: `docker compose up -d zookeeper kafka kafka-ui` (Kafka UI at http://localhost:8090).
2. Start the app: `mvn spring-boot:run`
3. Send test events: `python3 data_generator.py`
4. Open http://localhost:8080/dashboard

### What to look for

| Scenario | What you see |
|---|---|
| user_1 normal click → page view | `click` (green) then `attributed` (yellow) with campaign_A |
| user_2 out-of-order click | `click` with **⚡ OUT-OF-ORDER** orange badge |
| user_3 multiple clicks | `attributed` shows campaign_D (latest click wins) |
| user_4 click > 30 min old | `attributed` with null attribution |
| user_5 late click (beyond lateness) | `late` event with red **dropped** badge |
| user_6 no click | `attributed` with null attribution |

## API Endpoint

```
GET http://localhost:8080/api/dashboard/metrics
```

Returns:
- Total counts (clicks, page views, attributed outputs, late events)
- Current click state size
- Watermarks per partition
- Partition lag
- Recent events (last 50), each with `outOfOrder` boolean

## Architecture

- **Backend**: Spring Boot REST API (`DashboardController`)
- **Metrics Tracking**: `MetricsTracker` collects events from `JoinEngine`; out-of-order clicks are detected by comparing click event time against the page-view watermark
- **Frontend**: React (via CDN) polling the API every 2 seconds
