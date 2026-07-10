import time

from app.sensor_generator import (
    generate_sensor_data
)

from app.producer import publish

from app.config import (
    KAFKA_TOPIC,
    PUBLISH_INTERVAL
)
from app.logger import logger


def main():

    logger.info(
        "Starting Sensor Simulator"
    )

    while True:

        event = generate_sensor_data()

        publish(
            KAFKA_TOPIC,
            event
        )

        logger.debug(
            "Published event for machine=%s",
            event.get("machine_id")
        )

        time.sleep(
            PUBLISH_INTERVAL
        )


if __name__ == "__main__":

    main()