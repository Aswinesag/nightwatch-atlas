import sys
import os
import asyncio

# Add the project root to Python path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from packages.messaging.kafka import (
    _get_ssl_config,
    get_producer,
    get_consumer,
    get_async_producer,
    get_async_consumer,
    BROKER
)

async def test_async_kafka():
    print("\n--- 2. Async Kafka Test ---")
    
    # Test Async Producer
    print("Initializing Async KafkaProducer...")
    try:
        producer = get_async_producer()
        await producer.start()
        print("  Success: Async KafkaProducer initialized and started successfully!")
        await producer.stop()
    except Exception as e:
        print(f"  FAILED Async KafkaProducer: {e}")

    # Test Async Consumer
    print("Initializing Async KafkaConsumer...")
    try:
        consumer = get_async_consumer("events.detected")
        await consumer.start()
        print("  Success: Async KafkaConsumer initialized and started successfully!")
        await consumer.stop()
    except Exception as e:
        print(f"  FAILED Async KafkaConsumer: {e}")

def test_sync_kafka():
    print("\n--- 1. Sync Kafka Test ---")
    
    # Test Sync Producer
    print("Initializing Sync KafkaProducer...")
    try:
        producer = get_producer()
        print("  Success: Sync KafkaProducer initialized successfully!")
        producer.close(timeout=2)
    except Exception as e:
        print(f"  FAILED Sync KafkaProducer: {e}")

    # Test Sync Consumer
    print("Initializing Sync KafkaConsumer...")
    try:
        consumer = get_consumer("events.detected")
        print("  Success: Sync KafkaConsumer initialized successfully!")
        consumer.close()
    except Exception as e:
        print(f"  FAILED Sync KafkaConsumer: {e}")

def main():
    print("=== Kafka SSL Sync & Async Verification ===")
    print(f"Broker: {BROKER}")
    
    # Print SSL Config details
    ssl_config = _get_ssl_config()
    print("\nResolved SSL Configuration:")
    for k, v in ssl_config.items():
        if k == "ssl_context":
            print(f"  {k}: {v} (Verify Mode: {v.verify_mode}, Hostname Check: {v.check_hostname})")
        else:
            print(f"  {k}: {v}")

    # Run tests
    test_sync_kafka()
    asyncio.run(test_async_kafka())
    print("\n=== All Kafka Tests Completed ===")

if __name__ == "__main__":
    main()
