from sqlalchemy import create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from core import config

DATABASE_URL = config.DATABASE_URL or "postgresql://intel:intel@localhost:5432/intel"

# Single synchronous engine for production stability
engine = create_engine(
    DATABASE_URL,
    pool_size=10,
    max_overflow=20,
    pool_recycle=1800,
    pool_pre_ping=True
)

SessionLocal = sessionmaker(
    autocommit=False,
    autoflush=False,
    bind=engine
)

# Backward compatibility alias
sync_engine = engine

Base = declarative_base()
