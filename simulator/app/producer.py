import json

from confluent_kafka import Producer

from app.config import (
    KAFKA_BOOTSTRAP_SERVERS
)
from app.logger import logger


producer = Producer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,

        "client.id": "sensor-simulator",

        "acks": "all",

        "enable.idempotence": True,

        "retries": 10,

        "retry.backoff.ms": 1000,

        "linger.ms": 5,

        "compression.type": "snappy"
    }
)


def delivery_report(err, msg):

    if err:

        logger.error(
            "Delivery failed: %s",
            err
        )

    else:

        logger.info(
            "Published machine=%s partition=%s offset=%s",
            msg.key().decode() if msg.key() else "-",
            msg.partition(),
            msg.offset()
        )


def publish(topic, event):

    machine_id = event.get("machine_id")

    producer.produce(
        topic=topic,
        key=str(machine_id) if machine_id is not None else None,
        value=json.dumps(event).encode("utf-8"),
        callback=delivery_report
    )

    producer.poll(0)

    logger.debug(
        "Queued event for topic=%s machine=%s",
        topic,
        machine_id if machine_id is not None else "-"
    )