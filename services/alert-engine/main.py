from packages.messaging.kafka import get_producer, get_consumer
from core import get_logger

logger = get_logger("alert-engine")
logger.info("Starting Alert Engine...")

consumer = get_consumer("threat.analysis")
producer = get_producer()

for msg in consumer:
    event = msg.value
    logger.info(f"Received threat analysis event: {event.get('title', 'Unknown')}")

    if event.get("risk_score", 0) > 0.6:
        producer.send("alerts.generated", event)
        logger.info(f"Generated alert for: {event.get('title', 'Unknown')}")