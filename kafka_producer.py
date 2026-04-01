#!/usr/bin/env python3
"""
Kafka Producer Script
Generates JSON events per second and pushes them to a Kafka topic.
"""

import json
import time
import random
import logging
import signal
import sys
from datetime import datetime
from typing import Dict, Any

from kafka import KafkaProducer
from kafka.errors import KafkaError


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Global flag to control program execution
stop_event = False


def signal_handler(signum, frame):
    """Handle shutdown signals gracefully."""
    global stop_event
    stop_event = True
    logger.info(f"Received signal {signum}. Gracefully shutting down...")
    sys.exit(0)


def generate_event() -> Dict[str, Any]:
    """Generate a sample JSON event."""
    return {
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "event_id": f"evt_{random.randint(100000, 999999)}",
        "user_id": f"user_{random.randint(1, 10000)}",
        "action": random.choice(["click", "view", "purchase", "login", "logout"]),
        "value": round(random.uniform(1.0, 100.0), 2),
        "session_id": f"session_{random.randint(1, 5000)}",
    }


def delivery_report(err, msg):
    """Delivery report callback for Kafka producer."""
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}]")


def main(
    bootstrap_servers: str = "localhost:9092",
    topic: str = "events",
    events_per_second: int = 1,
    duration_seconds: int = None,
):
    """
    Produce JSON events to Kafka topic.

    Args:
        bootstrap_servers: Kafka bootstrap servers (default: localhost:9092)
        topic: Kafka topic name (default: events)
        events_per_second: Number of events to produce per second (default: 1)
        duration_seconds: How long to run in seconds. None for infinite.
    """
    try:
        # Register signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

        # Initialize Kafka producer
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
        )
        logger.info(f"Connected to Kafka broker: {bootstrap_servers}")
        logger.info(f"Producing events to topic: {topic}")
        logger.info("Press Ctrl+C to stop the producer.")

        start_time = time.time()
        event_count = 0

        while not stop_event:
            # Check if duration limit reached
            if duration_seconds is not None:
                elapsed = time.time() - start_time
                if elapsed >= duration_seconds:
                    logger.info(f"Duration limit reached ({duration_seconds}s). Stopping.")
                    break

            # Generate and send events
            for _ in range(events_per_second):
                if stop_event:
                    break
                event = generate_event()
                try:
                    producer.send(topic, value=event).add_errback(delivery_report)
                    event_count += 1
                    logger.debug(f"Event {event_count} sent: {event['event_id']}")
                except KafkaError as e:
                    logger.error(f"Error sending event: {e}")

            # Sleep to maintain events per second rate
            time.sleep(1)

    except KeyboardInterrupt:
        logger.info("Received interrupt signal. Shutting down.")
    except Exception as e:
        logger.error(f"Error: {e}")
        raise
    finally:
        producer.flush()
        producer.close()
        logger.info(f"Producer closed. Total events sent: {event_count}")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Produce JSON events to Kafka topic"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Kafka bootstrap servers (default: localhost:9092)",
    )
    parser.add_argument(
        "--topic",
        default="events",
        help="Kafka topic name (default: events)",
    )
    parser.add_argument(
        "--events-per-second",
        type=int,
        default=1,
        help="Number of events per second (default: 1)",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=None,
        help="Duration in seconds (default: infinite)",
    )

    args = parser.parse_args()

    main(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        events_per_second=args.events_per_second,
        duration_seconds=args.duration,
    )
