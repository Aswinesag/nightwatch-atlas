import os
import ssl
import asyncio
import logging
import asyncpg
from typing import List, Dict, Any, Optional

logger = logging.getLogger("core.database")

class DatabaseClient:
    """
    Centralized Database Client for NightWatch Atlas.
    Manages an asyncpg connection pool with SSL support, configuration options, and automatic retries.
    """
    def __init__(self):
        self._pool: Optional[asyncpg.Pool] = None
        self._database_url = os.getenv("DATABASE_URL")
        self._pool_min_size = int(os.getenv("DB_POOL_MIN_SIZE", "5"))
        self._pool_max_size = int(os.getenv("DB_POOL_MAX_SIZE", "20"))
        self._connection_timeout = float(os.getenv("DB_CONNECT_TIMEOUT", "10.0"))

    async def connect(self) -> None:
        """Initialize the connection pool with retry logic and SSL support for cloud (Supabase) databases."""
        if self._pool is not None:
            return

        if not self._database_url:
            logger.error("DATABASE_URL is not set!")
            raise ValueError("DATABASE_URL is required to initialize DatabaseClient.")

        # Ensure scheme is postgresql:// or postgres://
        db_url = self._database_url
        if db_url.startswith("postgresql+asyncpg://"):
            db_url = db_url.replace("postgresql+asyncpg://", "postgresql://", 1)

        # Configure SSL context if it is a secure connection (required for Supabase in cloud)
        ssl_ctx = None
        if "sslmode=" in db_url or "supabase" in db_url or os.getenv("DB_SSL_REQUIRED", "true").lower() == "true":
            ssl_ctx = ssl.create_default_context()
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode = ssl.CERT_NONE

        retries = 5
        for attempt in range(1, retries + 1):
            try:
                logger.info(f"Connecting to database (Attempt {attempt}/{retries})...")
                self._pool = await asyncpg.create_pool(
                    dsn=db_url,
                    min_size=self._pool_min_size,
                    max_size=self._pool_max_size,
                    timeout=self._connection_timeout,
                    ssl=ssl_ctx
                )
                logger.info("Database connection pool established successfully!")
                return
            except Exception as e:
                logger.warning(f"Failed to connect to database on attempt {attempt}: {e}")
                if attempt == retries:
                    logger.error("Maximum database connection attempts reached. Aborting.")
                    raise
                await asyncio.sleep(2 ** attempt)

    async def disconnect(self) -> None:
        """Gracefully close the database connection pool."""
        if self._pool is not None:
            logger.info("Closing database connection pool...")
            await self._pool.close()
            self._pool = None
            logger.info("Database connection pool closed successfully.")

    async def execute(self, query: str, *args) -> str:
        """Execute a query (INSERT, UPDATE, DELETE, etc.) and return status."""
        if self._pool is None:
            raise RuntimeError("DatabaseClient is not connected. Call connect() first.")
        async with self._pool.acquire() as conn:
            return await conn.execute(query, *args)

    async def fetch(self, query: str, *args) -> List[Dict[str, Any]]:
        """Fetch multiple rows and return as list of dictionaries."""
        if self._pool is None:
            raise RuntimeError("DatabaseClient is not connected. Call connect() first.")
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(query, *args)
            return [dict(row) for row in rows]

    async def fetchrow(self, query: str, *args) -> Optional[Dict[str, Any]]:
        """Fetch a single row and return as dictionary, or None."""
        if self._pool is None:
            raise RuntimeError("DatabaseClient is not connected. Call connect() first.")
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(query, *args)
            return dict(row) if row else None

    async def fetchval(self, query: str, *args) -> Any:
        """Fetch a single value from the query."""
        if self._pool is None:
            raise RuntimeError("DatabaseClient is not connected. Call connect() first.")
        async with self._pool.acquire() as conn:
            return await conn.fetchval(query, *args)

    def transaction(self):
        """Return a transaction context manager."""
        if self._pool is None:
            raise RuntimeError("DatabaseClient is not connected. Call connect() first.")
        return self._pool.transaction()

# Global database client instance
db = DatabaseClient()
