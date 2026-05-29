from packages.messaging.kafka import get_producer, get_consumer
from core import get_logger

logger = get_logger("processor-nlp")
logger.info("Starting NLP Processor...")

consumer = get_consumer("raw-events")
producer = get_producer()

for msg in consumer:
    article = msg.value
    logger.info(f"Processing raw news article for NLP: {article.get('title', 'Unknown')}")

    article["clean_text"] = article.get("content", "").lower()

    producer.send("processed.news", article)
    logger.info(f"Published processed NLP article for: {article.get('title', 'Unknown')}")