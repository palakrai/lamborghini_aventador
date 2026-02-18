#!/usr/bin/env python3
"""
Sample data generator for the streaming processor.
Produces page_view and ad_click events to Kafka topics with realistic scenarios:
- Out-of-order events
- Late arrivals
- Multiple clicks in attribution windows

Usage:
  From host (Kafka on localhost):  python3 data_generator.py
  From Docker (Kafka as kafka:29092): KAFKA_BOOTSTRAP_SERVERS=kafka:29092 python3 data_generator.py
  Custom broker:  python3 data_generator.py localhost:9093
"""

import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable


def to_iso_z(dt: datetime) -> str:
    """Format datetime as ISO-8601 with explicit UTC Z suffix."""
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def get_bootstrap_servers():
    """Use KAFKA_BOOTSTRAP_SERVERS env, or first script argument, or default localhost:9092 (host)."""
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS") or (sys.argv[1] if len(sys.argv) > 1 else None) or "localhost:9092"


def create_producer(bootstrap_servers=None, max_retries=10):
    """Create Kafka producer with retry logic."""
    bootstrap_servers = bootstrap_servers or get_bootstrap_servers()
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            print(f"✓ Connected to Kafka at {bootstrap_servers}")
            return producer
        except NoBrokersAvailable:
            if attempt < max_retries - 1:
                wait_time = 2 ** attempt
                print(f"⚠ Kafka not ready. Retrying in {wait_time}s... ({attempt + 1}/{max_retries})")
                time.sleep(wait_time)
            else:
                raise


def generate_test_data():
    """
    Generate test dataset with edge cases for the windowed join.

    Returns:
        tuple: (page_views, ad_clicks)
    """
    # Keep event times near "now" so old persisted watermarks are less likely to interfere.
    # Use timezone-aware UTC values so Java Instant parsing is deterministic.
    base_event_time = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=90)

    # Processing order is intentionally explicit and independent of event_time to avoid
    # accidental reordering of high event-time records (e.g., user_4/user_6 page views).
    processing_anchor = datetime.now(timezone.utc)

    page_views = []
    ad_clicks = []

    sequence = 0

    def add_click(user_id, event_min, campaign_id, click_id):
        nonlocal sequence
        sequence += 1
        ad_clicks.append({
            "user_id": user_id,
            "event_time": to_iso_z(base_event_time + timedelta(minutes=event_min)),
            "campaign_id": campaign_id,
            "click_id": click_id,
            "processing_time": processing_anchor + timedelta(seconds=sequence),
            "sequence": sequence,
        })

    def add_page_view(user_id, event_min, url, event_id):
        nonlocal sequence
        sequence += 1
        page_views.append({
            "user_id": user_id,
            "event_time": to_iso_z(base_event_time + timedelta(minutes=event_min)),
            "url": url,
            "event_id": event_id,
            "processing_time": processing_anchor + timedelta(seconds=sequence),
            "sequence": sequence,
        })

    # User 1: normal attribution
    add_click("user_1", 5, "campaign_A", "click_1")
    add_page_view("user_1", 10, "https://example.com/product1", "pv_1")

    # User 2: click arrives after page_view (out-of-order, within lateness)
    add_page_view("user_2", 15, "https://example.com/product2", "pv_2")
    add_click("user_2", 12, "campaign_B", "click_2")

    # User 3: multiple clicks in window -> latest click should win
    add_click("user_3", 20, "campaign_C", "click_3a")
    add_click("user_3", 25, "campaign_D", "click_3b")
    add_page_view("user_3", 30, "https://example.com/product3", "pv_3")

    # User 4: click outside 30-minute window for page_view
    add_click("user_4", 35, "campaign_E", "click_4")
    add_page_view("user_4", 70, "https://example.com/product4", "pv_4")

    # User 5: late click scenario
    add_page_view("user_5", 45, "https://example.com/product5", "pv_5")
    add_click("user_5", 40, "campaign_F", "click_5")

    # User 6: no click
    add_page_view("user_6", 80, "https://example.com/product6", "pv_6")

    return page_views, ad_clicks


def send_events_in_order(producer, page_views, ad_clicks):
    """Send events in deterministic processing order."""

    all_events = []
    for pv in page_views:
        all_events.append(("page_views", pv))
    for click in ad_clicks:
        all_events.append(("ad_clicks", click))

    all_events.sort(key=lambda x: (x[1]["processing_time"], x[1]["sequence"]))

    print("\n📤 Sending events to Kafka in processing order...")
    print("=" * 80)

    for topic, event in all_events:
        # Remove generator-only metadata before sending.
        event_copy = {
            k: v for k, v in event.items()
            if k not in {"processing_time", "sequence"}
        }

        # Create partition key based on user_id for consistent partitioning.
        partition_key = event.get("user_id").encode("utf-8")

        future = producer.send(topic, key=partition_key, value=event_copy)

        record_metadata = future.get(timeout=10)

        print(f"✓ Sent to {topic} (partition {record_metadata.partition}, offset {record_metadata.offset})")
        print(f"  {json.dumps(event_copy, indent=2)}")
        print("-" * 80)

        # Small delay to simulate real-time streaming.
        time.sleep(0.1)

    producer.flush()
    print("\n✓ All events sent successfully!")


def main():
    """Main function to generate and send test data."""
    print("🚀 Starting data generator for stream attribution...")
    bootstrap = get_bootstrap_servers()
    print(f"   Kafka bootstrap: {bootstrap}")

    producer = create_producer(bootstrap_servers=bootstrap)

    page_views, ad_clicks = generate_test_data()

    print(f"\n📊 Generated {len(page_views)} page views and {len(ad_clicks)} ad clicks")

    send_events_in_order(producer, page_views, ad_clicks)

    producer.close()

    print("\n" + "=" * 80)
    print("✅ Data generation complete!")
    print("\nTopics created:")
    print("  - page_views: Page view events")
    print("  - ad_clicks: Ad click events")
    print("\nExpected behavior:")
    print("  - pv_1 (user_1): Should attribute to click_1 (campaign_A)")
    print("  - pv_2 (user_2): Should attribute to click_2 (campaign_B) - late click")
    print("  - pv_3 (user_3): Should attribute to click_3b (campaign_D) - latest click")
    print("  - pv_4 (user_4): Should NOT attribute - click too old (>30 min)")
    print("  - pv_5 (user_5): Depends on lateness handling - click may be dropped")
    print("  - pv_6 (user_6): Should NOT attribute - no click exists")
    print("=" * 80)


if __name__ == "__main__":
    main()
