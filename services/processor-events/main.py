import uuid
from packages.messaging.kafka import get_producer, get_consumer
from core import get_logger

logger = get_logger("processor-events")
logger.info("Starting Events Processor...")

consumer = get_consumer("processed-events.extracted")
producer = get_producer()

for msg in consumer:
    article = msg.value
    logger.info(f"Detecting events from processed-events payload for: {article.get('title', 'Unknown')}")

    event = {
        "id": str(uuid.uuid4()),
        "title": article["title"],
        "description": article.get("content", ""),
        "processed-events": article.get("processed-events", []),
        "risk_score": 0.5
    }

    producer.send("events.detected", event)
    logger.info(f"Detected and published event: {event['title']}")