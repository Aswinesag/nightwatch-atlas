from packages.messaging.kafka import get_producer, get_consumer
from core import get_logger

logger = get_logger("processor-entities")
logger.info("Starting Entities Processor...")

consumer = get_consumer("processed.news")
producer = get_producer()

def extract_entities(text):
    return [
        {"name": "Fleet", "type": "MILITARY", "confidence": 0.9}
    ]

for msg in consumer:
    article = msg.value

    logger.info(
        f"Extracting entities from article: {article.get('title', 'Unknown')}"
    )

    article["entities"] = extract_entities(
        article.get("clean_text", "")
    )

    producer.send("entities.extracted", article)

    logger.info(
        f"Published extracted entities for: {article.get('title', 'Unknown')}"
    )
