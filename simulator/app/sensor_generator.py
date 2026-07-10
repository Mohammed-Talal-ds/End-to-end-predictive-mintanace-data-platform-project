import random
from datetime import datetime, timezone

from app.config import NUM_MACHINES
from app.logger import logger


def generate_sensor_data():

    machine_id = int(
        random.randint(
            1,
            int(NUM_MACHINES)
        )
    )

    event = {

        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),

        "machine_id": machine_id,

        "volt": round(
            random.uniform(160, 180),
            2
        ),

        "rotate": round(
            random.uniform(400, 500),
            2
        ),

        "pressure": round(
            random.uniform(90, 120),
            2
        ),

        "vibration": round(
            random.uniform(35, 50),
            2
        )

    }

    logger.debug(
        "Generated sensor event for machine=%s",
        machine_id
    )

    return event