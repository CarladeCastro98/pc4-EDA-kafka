import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Dict, Any

from kafka import KafkaProducer

# Config
BOOTSTRAP_SERVERS = "kafka:29092"
TOPIC = "user-events"
SEND_INTERVAL_SECONDS = 1

USERS = ["user_1", "user_2", "user_3"]
EVENT_TYPES = ["click", "purchase"]


# Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger("producer")


# Event generation
def generate_event() -> Dict[str, Any]:
    event_type = random.choice(EVENT_TYPES)

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "user_id": random.choice(USERS),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    if event_type == "purchase":
        event["amount"] = round(random.uniform(5, 50), 2)

    return event

# Delivery callback
def on_send_success(record_metadata):
    logger.debug(
        "Delivered | topic=%s partition=%s offset=%s",
        record_metadata.topic,
        record_metadata.partition,
        record_metadata.offset,
    )


def on_send_error(excp):
    logger.error("Delivery failed | error=%s", excp)


# Main
def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
    )

    logger.info("Producer started | topic=%s broker=%s", TOPIC, BOOTSTRAP_SERVERS)

    try:
        while True:
            event = generate_event()

            future = producer.send(TOPIC, value=event)
            future.add_callback(on_send_success)
            future.add_errback(on_send_error)

            logger.info("Sent | event_id=%s type=%s",
                        event["event_id"], event["event_type"])

            time.sleep(SEND_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        logger.info("Shutdown requested (Ctrl+C)")

    finally:
        logger.info("Flushing producer...")
        producer.flush()
        producer.close()
        logger.info("Producer closed")


if __name__ == "__main__":
    main()