import json
import os
from logger import logger

class OffsetManager:

    def __init__(self, checkpoint_dir: str):
        self.checkpoint_dir = checkpoint_dir
        os.makedirs(checkpoint_dir, exist_ok=True)
        self.offset_file = os.path.join(checkpoint_dir, "offsets.json")

    def load(self):
        if not os.path.exists(self.offset_file):
            logger.info("No Kafka offset checkpoint found.")
            return None

        with open(self.offset_file, "r") as f:
            offsets = json.load(f)

        logger.info(f"Loaded Kafka offsets: {offsets}")
        return offsets

    def save(self, offsets):
        with open(self.offset_file, "w") as f:
            json.dump(offsets, f, indent=4)

        logger.info(f"Saved Kafka offsets: {offsets}")

    def reset(self):
        if os.path.exists(self.offset_file):
            os.remove(self.offset_file)
            logger.info("Kafka offset checkpoint removed.")