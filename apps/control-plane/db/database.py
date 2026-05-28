from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
import os
from core import config

DATABASE_URL = config.DATABASE_URL or "postgresql://intel:intel@localhost:5432/intel"


# Dynamic scheme rewrite for asyncpg driver compatibility
ASYNC_DATABASE_URL = DATABASE_URL
if ASYNC_DATABASE_URL.startswith("postgresql://"):
    ASYNC_DATABASE_URL = ASYNC_DATABASE_URL.replace("postgresql://", "postgresql+asyncpg://", 1)

# Async engine and session maker with connection pooling for production api-service
engine = create_async_engine(
    ASYNC_DATABASE_URL,
    pool_size=15,
    max_overflow=25,
    pool_recycle=1800,
    pool_pre_ping=True
)

AsyncSessionLocal = sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False
)

# Sync engine and session maker for backward-compatibility with migration tools
sync_engine = create_engine(
    DATABASE_URL,
    pool_size=5,
    max_overflow=10,
    pool_recycle=1800,
    pool_pre_ping=True
)

SessionLocal = sessionmaker(bind=sync_engine)
Base = declarative_base()
