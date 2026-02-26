import json
import logging
import time
from dataclasses import dataclass
from typing import Any, Dict

import redis
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


# Config
BOOTSTRAP_SERVERS = "kafka:29092"
TOPIC = "user-events"
DLQ_TOPIC = "user-events-dlq"
CONSUMER_GROUP = "user-events-processor"

REDIS_HOST = "redis"
REDIS_PORT = 6379
IDEMPOTENCY_SET_KEY = "processed_events"

METRICS_EVERY_N = 20


# Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("consumer")



# Metrics
@dataclass
class Metrics:
    processed: int = 0
    duplicates: int = 0
    failed: int = 0
    dlq: int = 0
    start_time: float = time.time()

    def maybe_log(self) -> None:
        if self.processed > 0 and self.processed % METRICS_EVERY_N == 0:
            elapsed = max(time.time() - self.start_time, 1e-9)
            rate = self.processed / elapsed
            logger.info(
                "[METRICS] processed=%d duplicates=%d failed=%d dlq=%d rate=%.2f events/sec",
                self.processed, self.duplicates, self.failed, self.dlq, rate
            )


# Setup helpers
def ensure_topic(topic: str) -> None:
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    try:
        admin.create_topics(
            new_topics=[NewTopic(name=topic, num_partitions=1, replication_factor=1)]
        )
        logger.info("Topic created | topic=%s", topic)
    except TopicAlreadyExistsError:
        logger.info("Topic already exists | topic=%s", topic)
    finally:
        admin.close()


def parse_event(msg) -> Dict[str, Any]:
    raw_value = msg.value.decode("utf-8") if isinstance(msg.value, (bytes, bytearray)) else msg.value
    return json.loads(raw_value)


def update_business_state(rds: redis.Redis, event: Dict[str, Any]) -> None:
    user_id = event["user_id"]
    event_type = event["event_type"]

    if event_type == "click":
        rds.incr(f"user:{user_id}:clicks")
        return

    if event_type == "purchase":
        amount = float(event.get("amount", 0.0))
        rds.incrbyfloat(f"user:{user_id}:total_spent", amount)
        return

    raise ValueError(f"Unknown event_type={event_type}")


# Main
def main() -> None:
    metrics = Metrics()

    rds = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )

    dlq_producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        # keep DLQ payload consistent
        value_serializer=lambda v: json.dumps(v).encode("utf-8") if isinstance(v, (dict, list)) else v,
        acks="all",
        retries=5,
    )

    ensure_topic(DLQ_TOPIC)

    logger.info("Consumer started | topic=%s group=%s broker=%s redis=%s:%s",
                TOPIC, CONSUMER_GROUP, BOOTSTRAP_SERVERS, REDIS_HOST, REDIS_PORT)

    try:
        for msg in consumer:
            try:
                event = parse_event(msg)
                event_id = event["event_id"]

                # Idempotency
                if rds.sismember(IDEMPOTENCY_SET_KEY, event_id):
                    metrics.duplicates += 1
                    logger.warning(
                        "Duplicate skipped | event_id=%s partition=%s offset=%s",
                        event_id, msg.partition, msg.offset
                    )
                    consumer.commit()
                    continue

                update_business_state(rds, event)

                # Mark processed after successful processing
                rds.sadd(IDEMPOTENCY_SET_KEY, event_id)

                metrics.processed += 1
                logger.info(
                    "Processed | event_id=%s type=%s partition=%s offset=%s",
                    event_id, event.get("event_type"), msg.partition, msg.offset
                )

                metrics.maybe_log()
                consumer.commit()

            except Exception as e:
                metrics.failed += 1
                metrics.dlq += 1

                logger.exception(
                    "Processing error | partition=%s offset=%s",
                    msg.partition, msg.offset
                )

                # send raw payload to DLQ
                dlq_producer.send(DLQ_TOPIC, value=msg.value)
                dlq_producer.flush()

                logger.error(
                    "Sent to DLQ | topic=%s partition=%s offset=%s error=%s",
                    DLQ_TOPIC, msg.partition, msg.offset, str(e)
                )

                # Commit so we don't loop forever on poison-pill
                consumer.commit()

    except KeyboardInterrupt:
        logger.info("Shutdown requested (Ctrl+C)")
    finally:
        try:
            consumer.close()
        finally:
            dlq_producer.close()

if __name__ == "__main__":
    main()