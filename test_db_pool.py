import sys
import os
import asyncio
from dotenv import load_dotenv

# Add project root to sys.path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

load_dotenv()

# Import the centralized DatabaseClient from core package
from packages.core.database import db

async def test_database_pooling():
    print("=== Centralized Database Pooling Verification ===")
    print(f"DATABASE_URL: {os.getenv('DATABASE_URL')[:30]}...")

    # 1. Establish Pool
    print("\n1. Initializing asyncpg connection pool...")
    try:
        await db.connect()
        print("   Success: Pool initialized and connected!")
    except Exception as e:
        print(f"   FAILED to connect database: {e}")
        return False

    # 2. Run validations
    print("\n2. Executing pool queries...")
    try:
        # fetchval check
        ping = await db.fetchval("SELECT 1")
        print(f"   Success: Live database ping returned: {ping}")
        
        # fetchrow check
        event_count = await db.fetchval("SELECT count(*) FROM events")
        print(f"   Success: Total events stored in table: {event_count}")

        # fetch limit check
        events = await db.fetch("SELECT id, title, risk FROM events ORDER BY timestamp DESC LIMIT 3")
        print(f"   Success: Fetched latest {len(events)} events:")
        for idx, event in enumerate(events, 1):
            print(f"     {idx}. [{event['id']}] {event['title']} (Risk: {event['risk']})")

    except Exception as e:
        print(f"   FAILED executing queries: {e}")
        return False

    # 3. Graceful shutdown
    print("\n3. Testing graceful shutdown...")
    try:
        await db.disconnect()
        print("   Success: Pool disconnected cleanly!")
    except Exception as e:
        print(f"   FAILED disconnecting: {e}")
        return False

    print("\n=== All Database Refactoring Tests Passed! ===")
    return True

if __name__ == "__main__":
    asyncio.run(test_database_pooling())
