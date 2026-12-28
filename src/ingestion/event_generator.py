"""
Real-Time Clickstream Event Generator for Apache Kafka (Core 1 - Ingestion Layer).
Reference:
- Proposal Section II.1: Streaming Data from Python Event Generator:
  (user_id, product_id, event_type, session_id, timestamp)
- Proposal Section III.1 & III.3: Publishes to Kafka topic `clickstream-events`.
  Includes controlled Late-Arriving Data (Out-of-Order timestamps) to test Spark
  Structured Streaming Watermarking (10 minutes) & State Store Cleanup.
- IT4931 Note 5 (Apache Kafka):
  - Uses Semantic Partitioning (`key = user_id`) so all events of the same user land in the
    same Topic Partition, preserving strict per-user sequential ordering.
  - Configures `acks='all'` (-1) for highest durability across In-Sync Replicas (ISRs).
"""

from __future__ import annotations

import json
import logging
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

from src.config import KAFKA_CONFIG, LOCAL_DATA_DIR, KafkaConfig
from src.ingestion.historical_data_loader import CATEGORIES, PRICE_RANGES

logger = logging.getLogger(__name__)

EVENT_TYPES = ["view", "cart", "remove_from_cart", "purchase"]
EVENT_WEIGHTS = [0.68, 0.18, 0.05, 0.09]
MAX_ACTIVE_SESSIONS = 50_000


class ClickstreamEventGenerator:
    """
    Generates realistic e-commerce clickstream events with session state and
    configurable late-data injection for Watermarking verification.
    """

    def __init__(
        self,
        config: KafkaConfig = KAFKA_CONFIG,
        num_users: int = 5000,
        num_products: int = 2000,
        seed: int = 42,
    ) -> None:
        self.config = config
        self.rng = random.Random(seed)
        self.num_users = num_users
        self.num_products = num_products
        self.active_sessions: Dict[str, str] = {}

    def generate_single_event(self, reference_time: datetime | None = None) -> Dict[str, Any]:
        """
        Generate a single clickstream event matching Proposal Section II.1:
        `user_id, product_id, event_type, session_id, timestamp` (plus `category`, `price`, `is_late`, `delay_seconds`).
        """
        now = reference_time or datetime.now(timezone.utc).replace(tzinfo=None)
        user_id = f"USER_{self.rng.randint(1, self.num_users):05d}"

        # Reuse session ID 80% of the time for the same user to model multi-step funnels.
        # Cap cache size to prevent unbounded heap growth when running 24/7.
        if user_id not in self.active_sessions or self.rng.random() < 0.20:
            if user_id not in self.active_sessions and len(self.active_sessions) >= MAX_ACTIVE_SESSIONS:
                oldest_user = next(iter(self.active_sessions))
                self.active_sessions.pop(oldest_user, None)
            self.active_sessions[user_id] = f"SESS_{self.rng.getrandbits(48):012X}"
        session_id = self.active_sessions[user_id]

        product_num = int(self.rng.paretovariate(1.2)) % self.num_products + 1
        product_id = f"PROD_{product_num:05d}"
        category = CATEGORIES[product_num % len(CATEGORIES)]
        low_p, high_p = PRICE_RANGES[category]
        price = round(self.rng.uniform(low_p, high_p), 2)

        event_type = self.rng.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]

        # Simulate network lag / mobile offline caching (Veracity - Late Data)
        # Explicitly covers exact watermark boundary (delay == 600s and 601s).
        is_late = False
        delay_seconds = 0
        if self.rng.random() < self.config.late_data_probability:
            is_late = True
            roll = self.rng.random()
            if roll < 0.05:
                delay_seconds = 600  # Exact watermark threshold (inclusive)
            elif roll < 0.10:
                delay_seconds = 601  # Just beyond watermark threshold
            elif roll < 0.75:
                delay_seconds = self.rng.randint(60, 599)
            else:
                delay_seconds = self.rng.randint(602, max(720, self.config.max_late_minutes * 60))

        event_time = now - timedelta(seconds=delay_seconds)

        return {
            "event_id": f"EVT_{self.rng.getrandbits(56):014X}",
            "user_id": user_id,
            "product_id": product_id,
            "event_type": event_type,
            "session_id": session_id,
            "timestamp": event_time.strftime("%Y-%m-%d %H:%M:%S"),
            "category": category,
            "price": price,
            "is_late": is_late,
            "delay_seconds": delay_seconds,
        }

    def generate_batch(
        self,
        count: int = 1000,
        start_time: datetime | None = None,
        step_ms: int = 50,
        inject_edge_cases: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Generate a batch of chronological clickstream events.
        When `inject_edge_cases=True`, appends controlled streaming anomalies (~1.5%)
        such as duplicate `event_id` (Kafka retry), future clock-skew timestamp,
        negative price, unknown `event_type`, and malformed timestamp (poison pill).
        """
        current_time = start_time or (
            datetime.now(timezone.utc).replace(tzinfo=None)
            - timedelta(seconds=int(count * step_ms / 1000.0))
        )
        events: List[Dict[str, Any]] = []
        for _ in range(count):
            events.append(self.generate_single_event(reference_time=current_time))
            current_time += timedelta(milliseconds=step_ms)

        if inject_edge_cases and events:
            n_anomalies = max(5, int(len(events) * 0.015))
            per_type = max(1, n_anomalies // 5)
            # 1. Duplicate event_id (simulating Kafka retry without idempotence)
            for idx in range(per_type):
                dup = dict(events[idx % len(events)])
                events.append(dup)
            # 2. Future clock-skew timestamps (+25 minutes ahead, independent of random late lag)
            for _ in range(per_type):
                skew_ts = current_time + timedelta(minutes=25)
                ev = self.generate_single_event(reference_time=skew_ts)
                ev["timestamp"] = skew_ts.strftime("%Y-%m-%d %H:%M:%S")
                ev["is_late"] = False
                ev["delay_seconds"] = -1500
                events.append(ev)
            # 3. Negative price
            for _ in range(per_type):
                ev = self.generate_single_event(reference_time=current_time)
                ev["price"] = -abs(ev["price"])
                events.append(ev)
            # 4. Unknown event_type
            for _ in range(per_type):
                ev = self.generate_single_event(reference_time=current_time)
                ev["event_type"] = "corrupted_action"
                events.append(ev)
            # 5. Malformed timestamp (poison pill)
            for _ in range(per_type):
                ev = self.generate_single_event(reference_time=current_time)
                ev["timestamp"] = "NOT_A_TIMESTAMP"
                events.append(ev)

        return events

    def save_jsonl_to_raw_layer(
        self,
        events: List[Dict[str, Any]],
        output_path: Path | None = None,
    ) -> Path:
        """Write semi-structured JSON lines to the Raw Data Layer (`data/raw/clickstream_json/`)."""
        target = output_path or (LOCAL_DATA_DIR / "raw" / "clickstream_json" / "clickstream_events.json")
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("w", encoding="utf-8") as f:
            for ev in events:
                f.write(json.dumps(ev) + "\n")
        logger.info("Saved %d clickstream JSON events to %s", len(events), target)
        return target

    def stream_to_kafka(self, max_events: int | None = None) -> None:
        """
        Continuously publish clickstream events to Apache Kafka topic `clickstream-events`.
        Uses `user_id` as the Kafka message key for semantic partitioning (IT4931 Note 5).
        """
        from kafka import KafkaProducer

        logger.info(
            "Connecting to Kafka Broker at %s (Topic: %s)...",
            self.config.bootstrap_servers,
            self.config.topic,
        )
        producer = KafkaProducer(
            bootstrap_servers=self.config.bootstrap_servers.split(","),
            acks="all",  # request.required.acks = -1 (Highest durability across ISRs)
            retries=5,
            linger_ms=20,  # Micro-batching to amortize network I/O overhead (Note 5 Slide 39)
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

        interval = 1.0 / max(0.1, self.config.events_per_second)
        sent = 0
        try:
            while max_events is None or sent < max_events:
                event = self.generate_single_event()
                # Semantic Partitioning: key = user_id ensures ordered events per user in a partition
                future = producer.send(
                    self.config.topic,
                    key=event["user_id"],
                    value=event,
                )
                future.add_errback(
                    lambda exc: logger.error("Kafka delivery failed on '%s': %s", self.config.topic, exc)
                )
                sent += 1
                if sent % 250 == 0:
                    producer.flush()
                    logger.info(
                        "Published %d clickstream events to Kafka topic '%s' (latest event_type=%s, is_late=%s)",
                        sent,
                        self.config.topic,
                        event["event_type"],
                        event["is_late"],
                    )
                time.sleep(interval)
        finally:
            producer.flush()
            producer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    generator = ClickstreamEventGenerator()
    attempt = 0
    while True:
        try:
            generator.stream_to_kafka()
            attempt = 0
        except KeyboardInterrupt:
            logger.info("Clickstream generator stopped by user.")
            break
        except Exception as err:
            attempt += 1
            backoff_sec = min(60, 2 ** min(attempt, 6))
            logger.warning(
                "Kafka connection failed (attempt %d: %s). Retrying in %ds...",
                attempt,
                err,
                backoff_sec,
            )
            time.sleep(backoff_sec)

