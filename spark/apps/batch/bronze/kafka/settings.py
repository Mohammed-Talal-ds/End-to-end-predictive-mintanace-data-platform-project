import os


# ---------------------------------------------------------
# Kafka Connection
# ---------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "sensor-data",
)

# ---------------------------------------------------------
# Batch Reader
# ---------------------------------------------------------

# earliest -> first run reads every retained message
# latest   -> ignore history

KAFKA_INITIAL_OFFSET = os.getenv(
    "KAFKA_INITIAL_OFFSET",
    "earliest",
)

# ---------------------------------------------------------
# Offset Checkpoint
# ---------------------------------------------------------

KAFKA_CHECKPOINT_DIR = os.getenv(
    "KAFKA_CHECKPOINT_DIR",
    "/opt/spark/checkpoints/bronze/kafka",
)