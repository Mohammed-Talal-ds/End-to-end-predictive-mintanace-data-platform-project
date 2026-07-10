from dataclasses import dataclass
import os
from dotenv import load_dotenv

from app.logger import logger

load_dotenv()

@dataclass(frozen=True)
class Settings:

    kafka_bootstrap_servers: str = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "kafka:9092"
    )

    kafka_topic: str = os.getenv(
        "KAFKA_TOPIC",
        "sensor-data"
    )

    publish_interval: int = int(
        os.getenv("PUBLISH_INTERVAL", "3")
    )

    num_machines: int = int(
        os.getenv("NUM_MACHINES", "3")
    )

settings = Settings()

KAFKA_BOOTSTRAP_SERVERS = settings.kafka_bootstrap_servers
KAFKA_TOPIC = settings.kafka_topic
PUBLISH_INTERVAL = settings.publish_interval
NUM_MACHINES = settings.num_machines

logger.info(
    "Simulator settings loaded: bootstrap=%s topic=%s interval=%ss machines=%s",
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    PUBLISH_INTERVAL,
    NUM_MACHINES
)