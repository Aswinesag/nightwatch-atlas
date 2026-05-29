import time
import uuid
import signal
import sys
from packages.messaging.kafka import get_producer
from core import get_logger

logger = get_logger("harvester-news")

producer = get_producer()

def fetch_news():
    return [
        {
            "title": "Naval fleet deployed",
            "content": "Fleet deployed in disputed waters",
            "source": "news"
        }
    ]

def signal_handler(sig, frame):
    logger.info("Shutting down news harvester...")
    producer.close()
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

logger.info("News harvester started")

try:
    while True:
        news = fetch_news()

        for article in news:
            article["id"] = str(uuid.uuid4())
            producer.send("raw-events", article)
            logger.info(f"Sent news article: {article['title']}")

        time.sleep(5)
except KeyboardInterrupt:
    logger.info("Shutting down news harvester...")
    producer.close()
except Exception as e:
    logger.error(f"Error in news harvester: {e}")
    producer.close()