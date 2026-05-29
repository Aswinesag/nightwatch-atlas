"""
Enhanced Control Plane with Real API Integration
No hardcoded data - supports dynamic event processing
"""
from fastapi import FastAPI, WebSocket, Depends, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import sys
import os
import signal
import asyncio
import json
import logging
import requests
import time
import hashlib
from typing import List, Optional, Dict, Any
from datetime import datetime, timedelta
from collections import Counter

sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..', 'packages'))
from core import config, get_logger
logger = get_logger("control-plane")
config.validate("control-plane")

import messaging.kafka
from messaging.kafka import (
    get_consumer as get_kafka_consumer,
    get_producer as get_kafka_producer,
    get_async_consumer,
    get_async_producer
)
import threading
import uvicorn

# Enhanced imports
from db.database import sync_engine, Base, SessionLocal
from models_real import Event, EventEntity, EventLocation, DataSource, ProcessingLog
from sqlalchemy import func, desc, inspect, text, and_
from pydantic import BaseModel


def ensure_event_schema():
    inspector = inspect(sync_engine)
    if "processed-events" not in inspector.get_table_names():
        Base.metadata.create_all(bind=sync_engine)
        return

    existing_cols = {c["name"] for c in inspector.get_columns("processed-events")}
    required_cols = {
        "source": "VARCHAR",
        "url": "VARCHAR",
        "timestamp": "TIMESTAMP",
        "latitude": "DOUBLE PRECISION",
        "longitude": "DOUBLE PRECISION",
        "gdelt_date": "VARCHAR",
        "gdelt_language": "VARCHAR",
        "processed_at": "TIMESTAMP",
        "location_info": "JSONB",
        "raw_text": "TEXT",
        "canonical_type": "VARCHAR",
        "confidence": "DOUBLE PRECISION",
        "quality_score": "DOUBLE PRECISION",
        "correlation_key": "VARCHAR",
        "fingerprint": "VARCHAR",
        "expires_at": "TIMESTAMP",
    }

    with sync_engine.begin() as conn:
        for col_name, col_type in required_cols.items():
            if col_name not in existing_cols:
                conn.execute(text(f"ALTER TABLE events ADD COLUMN {col_name} {col_type}"))

        # Backfill modern coordinate columns from legacy schema if present.
        if "lat" in existing_cols:
            conn.execute(text("UPDATE events SET latitude = lat WHERE latitude IS NULL AND lat IS NOT NULL"))
        if "lon" in existing_cols:
            conn.execute(text("UPDATE events SET longitude = lon WHERE longitude IS NULL AND lon IS NOT NULL"))


# Ensure schema is compatible with the enhanced model before startup.
ensure_event_schema()
Base.metadata.create_all(bind=sync_engine)

class DictRecord:
    def __init__(self, data: dict):
        self.__dict__.update(data)

# Pydantic models for API
class EventResponse(BaseModel):
    id: str
    title: str
    description: str
    risk: float
    lat: Optional[float]
    lon: Optional[float]
    type: str
    severity: str
    time: str
    created_at: str
    source: str
    location_info: Optional[Dict[str, Any]] = None
    confidence: Optional[float] = None
    quality_score: Optional[float] = None
    correlation_key: Optional[str] = None

class EventStats(BaseModel):
    total_events: int
    events_by_type: Dict[str, int]
    events_by_severity: Dict[str, int]
    average_risk: float
    latest_event: Optional[str]


class AggregateCell(BaseModel):
    cell_id: str
    center_lat: float
    center_lon: float
    event_count: int
    avg_risk: float
    max_risk: float


class AIBriefRequest(BaseModel):
    selected_event_id: Optional[str] = None
    limit: int = 140


class AIBriefResponse(BaseModel):
    brief: str
    generated_at: str
    model: str
    used_fallback: bool
    context_events: int

app = FastAPI(title="NightWatch Atlas API", version="2.0.0")

# CORS middleware with dynamic and wildcard handling
allowed_origins_env = config.CORS_ALLOWED_ORIGINS
if allowed_origins_env:
    allowed_origins = [orig.strip() for orig in allowed_origins_env.split(",") if orig.strip()]
else:
    allowed_origins = [
        "http://localhost:5173",
        "http://localhost:5174",
        "http://127.0.0.1:5173",
        "http://127.0.0.1:5174",
        "http://localhost:5176",
        "http://127.0.0.1:5176",
        "*"
    ]

app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_origins,
    allow_credentials=True if "*" not in allowed_origins else False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# WebSocket clients
clients = []

from core.database import db, DatabaseClient

def get_db() -> DatabaseClient:
    return db


def build_fallback_brief(events: List[Event], focus_event: Optional[Event]) -> str:
    if not events:
        return (
            "Executive Summary:\n"
            "- No recent events available in the selected time window.\n\n"
            "Top Risks:\n"
            "- Insufficient telemetry for threat prioritization.\n\n"
            "Recommended Actions:\n"
            "- Verify harvester ingestion and Kafka topic flow."
        )

    source_counts = Counter((event.source or "Unknown") for event in events)
    type_counts = Counter((event.type or "general") for event in events)
    top_risk = sorted(events, key=lambda e: e.risk or 0.0, reverse=True)[:3]

    source_line = ", ".join(f"{name}:{count}" for name, count in source_counts.most_common(4))
    type_line = ", ".join(f"{name}:{count}" for name, count in type_counts.most_common(4))
    risk_lines = [f"- {event.title} (risk {event.risk:.2f}, source {event.source or 'Unknown'})" for event in top_risk]

    focus_line = ""
    if focus_event:
        focus_line = (
            f"- Focused Incident: {focus_event.title} | risk {focus_event.risk:.2f} | "
            f"type {focus_event.type} | source {focus_event.source or 'Unknown'}\n"
        )

    return (
        "Executive Summary:\n"
        f"- Event volume in context: {len(events)}.\n"
        f"- Source mix: {source_line}.\n"
        f"- Type mix: {type_line}.\n"
        f"{focus_line}\n"
        "Top Risks:\n"
        + ("\n".join(risk_lines) if risk_lines else "- No high-risk incidents in current slice.")
        + "\n\nRecommended Actions:\n"
        "- Maintain geospatial watch on top-risk clusters.\n"
        "- Cross-check OTX indicators with concurrent political/military events.\n"
        "- Increase analyst review cadence if risk > 0.80 incidents increase."
    )


def call_groq_brief(events: List[Event], focus_event: Optional[Event]) -> Optional[Dict[str, str]]:
    groq_key = os.getenv("GROQ_API_KEY")
    if not groq_key:
        return None

    model = os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")
    context_rows = []
    # Keep payload compact to avoid provider-side 413 errors.
    for event in events[:45]:
        context_rows.append({
            "id": event.id,
            "title": (event.title or "")[:180],
            "risk": round(float(event.risk or 0), 3),
            "type": event.type,
            "source": event.source,
            "time": event.timestamp.isoformat() if event.timestamp else None,
            "lat": event.latitude,
            "lon": event.longitude,
        })

    focus_payload = None
    if focus_event:
        focus_payload = {
            "id": focus_event.id,
            "title": focus_event.title,
            "risk": round(float(focus_event.risk or 0), 3),
            "type": focus_event.type,
            "source": focus_event.source,
            "time": focus_event.timestamp.isoformat() if focus_event.timestamp else None,
            "description": (focus_event.description or "")[:420],
        }

    body = {
        "model": model,
        "temperature": 0.25,
        "max_tokens": 900,
        "messages": [
            {
                "role": "system",
                "content": (
                    "You are an intelligence analyst assistant for a real-time operations center. "
                    "Return concise markdown with sections: Executive Summary, Top Risks, Recommended Actions. "
                    "Use only supplied context. Avoid speculation. Mention uncertainty when needed."
                ),
            },
            {
                "role": "user",
                "content": json.dumps(
                    {
                        "focus_event": focus_payload,
                        "event_count": len(events),
                        "processed-events": context_rows,
                    }
                ),
            },
        ],
    }

    try:
        response = requests.post(
            "https://api.groq.com/openai/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {groq_key}",
                "Content-Type": "application/json",
            },
            json=body,
            timeout=25,
        )
        response.raise_for_status()
        payload = response.json()
        content = payload.get("choices", [{}])[0].get("message", {}).get("content")
        if not content:
            return None
        return {"brief": content, "model": model}
    except Exception as exc:
        logger.error(f"Groq brief generation failed: {exc}")
        return None

def signal_handler(sig, frame):
    logger.info("Shutting down control plane...")
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

class EnhancedEventProcessor:
    """Enhanced event processor with real-time capabilities"""
    
    def __init__(self):
        self.clients = clients
    
    async def broadcast_to_clients(self, event: Dict[str, Any]):
        """Broadcast event to all WebSocket clients"""
        message = json.dumps(event)
        disconnected_clients = []
        
        for client in self.clients:
            try:
                await client.send_text(message)
            except Exception as e:
                logger.error(f"Error sending to client: {e}")
                disconnected_clients.append(client)
        
        # Remove disconnected clients
        for client in disconnected_clients:
            if client in self.clients:
                self.clients.remove(client)

    def validate_event(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Canonical schema + quality gate for incoming stream events."""
        errors: List[str] = []

        event_id = str(event.get("id", "")).strip()
        if not event_id:
            errors.append("missing_id")

        title = str(event.get("title", "")).strip()
        if not title:
            errors.append("missing_title")

        try:
            risk = float(event.get("risk", 0.0))
        except (TypeError, ValueError):
            risk = 0.0
            errors.append("invalid_risk")
        risk = max(0.0, min(1.0, risk))

        source = str(event.get("source", "Unknown")).strip() or "Unknown"
        event_type = str(event.get("type", "general")).strip().lower() or "general"
        severity = str(event.get("severity", "medium")).strip().lower() or "medium"

        lat = event.get("latitude", event.get("lat"))
        lon = event.get("longitude", event.get("lon"))
        lat_ok = isinstance(lat, (int, float)) and -90 <= float(lat) <= 90
        lon_ok = isinstance(lon, (int, float)) and -180 <= float(lon) <= 180
        if lat is not None and not lat_ok:
            errors.append("invalid_latitude")
        if lon is not None and not lon_ok:
            errors.append("invalid_longitude")
        if lat_ok != lon_ok:
            errors.append("partial_geo")

        timestamp_raw = event.get("timestamp") or event.get("time") or datetime.utcnow().isoformat()
        try:
            timestamp = datetime.fromisoformat(str(timestamp_raw).replace("Z", "+00:00"))
            if timestamp.tzinfo is not None:
                timestamp = timestamp.replace(tzinfo=None)
        except ValueError:
            errors.append("invalid_timestamp")
            timestamp = datetime.utcnow()

        confidence = event.get("confidence")
        try:
            confidence_value = float(confidence) if confidence is not None else 0.5
        except (TypeError, ValueError):
            confidence_value = 0.5
        confidence_value = max(0.0, min(1.0, confidence_value))

        quality_score = 1.0
        quality_score -= 0.18 * len(errors)
        if lat_ok and lon_ok:
            quality_score += 0.1
        quality_score += confidence_value * 0.12
        quality_score = max(0.0, min(1.0, quality_score))

        canonical_type = event_type if event_type in {"general", "military", "political", "infrastructure", "cyber"} else "general"

        geo_bucket = "nogeo"
        if lat_ok and lon_ok:
            geo_bucket = f"{round(float(lat), 1)}:{round(float(lon), 1)}"
        time_bucket = timestamp.strftime("%Y%m%d%H%M")
        fingerprint_raw = f"{source}|{canonical_type}|{title.lower()}|{geo_bucket}|{time_bucket}"
        fingerprint = hashlib.sha1(fingerprint_raw.encode("utf-8")).hexdigest()
        correlation_key = f"{source.lower()}:{canonical_type}:{geo_bucket}"

        # Drop only severely malformed events.
        is_valid = "missing_id" not in errors and "missing_title" not in errors and quality_score >= 0.25

        return {
            "is_valid": is_valid,
            "errors": errors,
            "normalized": {
                **event,
                "id": event_id,
                "title": title,
                "risk": risk,
                "source": source,
                "type": canonical_type,
                "canonical_type": canonical_type,
                "severity": severity,
                "timestamp": timestamp.isoformat(),
                "latitude": float(lat) if lat_ok else None,
                "longitude": float(lon) if lon_ok else None,
                "confidence": confidence_value,
                "quality_score": quality_score,
                "fingerprint": fingerprint,
                "correlation_key": correlation_key,
                "expires_at": (timestamp + timedelta(hours=36)).isoformat(),
            },
        }

    async def store_event_async(self, event: Dict[str, Any], db: DatabaseClient) -> Optional[DictRecord]:
        """Store event in database with enhanced logging and async execution using asyncpg"""
        try:
            normalized = self.validate_event(event)
            if not normalized["is_valid"]:
                logger.warning(f"Dropping low-quality event {event.get('id')} errors={normalized['errors']}")
                raise ValueError("event_failed_quality_gate")

            clean_event = normalized["normalized"]

            # Deduplicate recent equivalent events by fingerprint.
            dup_query = """
                SELECT id, confidence, quality_score, correlation_key, canonical_type 
                FROM events 
                WHERE fingerprint = $1 AND timestamp >= $2 
                LIMIT 1
            """
            cutoff = datetime.utcnow() - timedelta(minutes=6)
            duplicate = await db.fetchrow(dup_query, clean_event["fingerprint"], cutoff)
            if duplicate:
                logger.info(f"Deduped event by fingerprint: {clean_event['fingerprint']}")
                return DictRecord(duplicate)

            # Create database event using INSERT ... ON CONFLICT
            insert_query = """
                INSERT INTO events (
                    id, title, description, source, url, timestamp, latitude, longitude, risk, type, severity,
                    gdelt_date, gdelt_language, processed_at, location_info, raw_text, canonical_type,
                    confidence, quality_score, correlation_key, fingerprint, expires_at
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22
                )
                ON CONFLICT (id) DO UPDATE SET
                    title = EXCLUDED.title,
                    description = EXCLUDED.description,
                    risk = EXCLUDED.risk,
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude,
                    severity = EXCLUDED.severity,
                    confidence = EXCLUDED.confidence,
                    quality_score = EXCLUDED.quality_score
                RETURNING id, confidence, quality_score, correlation_key, canonical_type
            """
            
            location_info_json = json.dumps(clean_event.get("location_info")) if clean_event.get("location_info") is not None else None

            inserted = await db.fetchrow(
                insert_query,
                clean_event["id"],
                clean_event["title"],
                clean_event.get("description", ""),
                clean_event.get("source", "Unknown"),
                clean_event.get("url"),
                datetime.fromisoformat(clean_event.get("timestamp", datetime.utcnow().isoformat())),
                clean_event.get("latitude"),
                clean_event.get("longitude"),
                clean_event["risk"],
                clean_event["type"],
                clean_event["severity"],
                clean_event.get("gdelt_date"),
                clean_event.get("gdelt_language"),
                datetime.fromisoformat(clean_event.get("processed_at", datetime.utcnow().isoformat())),
                location_info_json,
                clean_event.get("raw_text"),
                clean_event.get("canonical_type"),
                clean_event.get("confidence", 0.5),
                clean_event.get("quality_score", 0.5),
                clean_event.get("correlation_key"),
                clean_event.get("fingerprint"),
                datetime.fromisoformat(clean_event.get("expires_at"))
            )

            if inserted:
                # Log processing
                log_query = """
                    INSERT INTO processing_logs (event_id, processor_type, processing_time, success, processed_at)
                    VALUES ($1, $2, $3, $4, $5)
                """
                await db.execute(log_query, clean_event["id"], "ingestion", 0.1, True, datetime.utcnow())
                logger.info(f"Stored event: {clean_event['title']}")
                return DictRecord(inserted)
            
            return None
            
        except Exception as e:
            logger.error(f"Error storing event: {e}")
            raise

# Initialize processor
processor = EnhancedEventProcessor()

async def consume_events_async():
    """Consume events from Kafka asynchronously and process them"""
    logger.info("Starting Async Kafka consumer...")

    while True:
        consumer = None
        try:
            consumer = get_async_consumer("processed-events")
            await consumer.start()
            logger.info("Async Kafka consumer created and started successfully")

            async for msg in consumer:
                try:
                    event_data = msg.value
                    logger.info(f"Received event: {event_data.get('title', 'Unknown')}")

                    # Store in database using centralized DatabaseClient
                    try:
                        stored_event = await processor.store_event_async(event_data, db)

                        # Broadcast to WebSocket clients
                        if stored_event:
                            outbound = {
                                **event_data,
                                "confidence": float(stored_event.confidence or 0.5),
                                "quality_score": float(stored_event.quality_score or 0.5),
                                "correlation_key": stored_event.correlation_key,
                                "canonical_type": stored_event.canonical_type,
                            }
                            await processor.broadcast_to_clients(outbound)
                            logger.info("Event broadcasted to clients")

                    except Exception as e:
                        logger.error(f"Database error in async stream: {e}")

                except Exception as e:
                    logger.error(f"Error processing async stream message: {e}")
                    continue

        except Exception as e:
            logger.error(f"Async Consumer error: {e}. Retrying in 5s...")
            await asyncio.sleep(5)
        finally:
            if consumer:
                try:
                    await consumer.stop()
                except Exception:
                    pass

@app.on_event("startup")
async def startup_event():
    logger.info("Triggering NightWatch Atlas startup tasks...")
    # Initialize the Database Connection Pool
    try:
        await db.connect()
        # Verify connectivity
        await db.fetchval("SELECT 1")
        logger.info("Startup Validation: Database connection pool established and verified successfully!")
    except Exception as e:
        logger.error(f"Startup Validation CRITICAL: Database connection failed: {e}")

    # Start Kafka async consumer in background
    asyncio.create_task(consume_events_async())

@app.on_event("shutdown")
async def shutdown_event():
    logger.info("Triggering NightWatch Atlas shutdown tasks...")
    await db.disconnect()

# API Endpoints
@app.get("/")
async def root():
    return {"message": "NightWatch Atlas API v2.0", "status": "running"}

@app.get("/events", response_model=List[EventResponse])
async def get_events(
    limit: int = 50,
    min_risk: Optional[float] = None,
    max_risk: Optional[float] = None,
    event_type: Optional[str] = None,
    severity: Optional[str] = None,
    min_quality: float = 0.0,
    db: DatabaseClient = Depends(get_db)
):
    """Get events with dynamic filtering using asyncpg"""
    query = """
        SELECT id, title, description, risk, latitude, longitude, type, severity, 
               timestamp, created_at, source, location_info, confidence, quality_score, correlation_key 
        FROM events 
        WHERE quality_score >= $1
    """
    params = [min_quality]
    param_idx = 2

    if min_risk is not None:
        query += f" AND risk >= ${param_idx}"
        params.append(min_risk)
        param_idx += 1
    if max_risk is not None:
        query += f" AND risk <= ${param_idx}"
        params.append(max_risk)
        param_idx += 1
    if event_type:
        query += f" AND type = ${param_idx}"
        params.append(event_type)
        param_idx += 1
    if severity:
        query += f" AND severity = ${param_idx}"
        params.append(severity)
        param_idx += 1

    query += f" ORDER BY timestamp DESC LIMIT ${param_idx}"
    params.append(limit)

    rows = await db.fetch(query, *params)

    return [
        EventResponse(
            id=row["id"],
            title=row["title"],
            description=row["description"],
            risk=row["risk"],
            lat=row["latitude"],
            lon=row["longitude"],
            type=row["type"],
            severity=row["severity"],
            time=row["timestamp"].isoformat() if row["timestamp"] else "",
            created_at=row["created_at"].isoformat() if row["created_at"] else "",
            source=row["source"],
            location_info=json.loads(row["location_info"]) if isinstance(row["location_info"], str) else row["location_info"],
            confidence=row["confidence"],
            quality_score=row["quality_score"],
            correlation_key=row["correlation_key"],
        )
        for row in rows
    ]

@app.get("/events/stats", response_model=EventStats)
async def get_event_stats(db: DatabaseClient = Depends(get_db)):
    """Get real-time event statistics using asyncpg"""
    total_events = await db.fetchval("SELECT count(*) FROM events") or 0
    
    # Events by type
    type_rows = await db.fetch("SELECT type, count(*) FROM events GROUP BY type")
    events_by_type = {r["type"]: r["count"] for r in type_rows if r["type"]}
    
    # Events by severity
    severity_rows = await db.fetch("SELECT severity, count(*) FROM events GROUP BY severity")
    events_by_severity = {r["severity"]: r["count"] for r in severity_rows if r["severity"]}
    
    # Average risk
    avg_risk = await db.fetchval("SELECT avg(risk) FROM events") or 0.0
    
    # Latest event
    latest_event = await db.fetchval("SELECT title FROM events ORDER BY timestamp DESC LIMIT 1")
    
    return EventStats(
        total_events=total_events,
        events_by_type=events_by_type,
        events_by_severity=events_by_severity,
        average_risk=round(avg_risk, 2),
        latest_event=latest_event
    )

@app.get("/events/types")
async def get_event_types(db: DatabaseClient = Depends(get_db)):
    """Get all available event types using asyncpg"""
    rows = await db.fetch("SELECT DISTINCT type FROM events")
    return {"types": [r["type"] for r in rows if r["type"] is not None]}

@app.get("/events/bbox")
async def get_events_in_bbox(
    min_lat: float,
    max_lat: float,
    min_lon: float,
    max_lon: float,
    limit: int = 220,
    min_quality: float = 0.2,
    db: DatabaseClient = Depends(get_db)
):
    """Get events within geographic bounding box using asyncpg"""
    query = """
        SELECT id, title, description, risk, latitude, longitude, type, severity, 
               canonical_type, confidence, quality_score, correlation_key, timestamp, source, location_info 
        FROM events 
        WHERE latitude BETWEEN $1 AND $2 
          AND longitude BETWEEN $3 AND $4 
          AND quality_score >= $5 
        ORDER BY timestamp DESC 
        LIMIT $6
    """
    rows = await db.fetch(query, min_lat, max_lat, min_lon, max_lon, min_quality, limit)
    
    return [
        {
            "id": row["id"],
            "title": row["title"],
            "description": row["description"],
            "risk": row["risk"],
            "lat": row["latitude"],
            "lon": row["longitude"],
            "type": row["type"],
            "severity": row["severity"],
            "canonical_type": row["canonical_type"],
            "confidence": row["confidence"],
            "quality_score": row["quality_score"],
            "correlation_key": row["correlation_key"],
            "time": row["timestamp"].isoformat() if row["timestamp"] else "",
            "source": row["source"],
            "location_info": json.loads(row["location_info"]) if isinstance(row["location_info"], str) else row["location_info"]
        }
        for row in rows
    ]

@app.get("/events/aggregates", response_model=List[AggregateCell])
async def get_event_aggregates(
    min_lat: float,
    max_lat: float,
    min_lon: float,
    max_lon: float,
    precision: int = 1,
    min_quality: float = 0.2,
    db: DatabaseClient = Depends(get_db),
):
    """Return server-side spatial aggregation bins for map density management using asyncpg"""
    precision = max(0, min(precision, 2))

    query = """
        SELECT latitude, longitude, risk 
        FROM events 
        WHERE latitude BETWEEN $1 AND $2 
          AND longitude BETWEEN $3 AND $4 
          AND quality_score >= $5
    """
    events = await db.fetch(query, min_lat, max_lat, min_lon, max_lon, min_quality)

    bins: Dict[str, Dict[str, float]] = {}
    for row in events:
        lat = row["latitude"]
        lon = row["longitude"]
        risk = row["risk"]
        if lat is None or lon is None:
            continue
        key_lat = round(float(lat), precision)
        key_lon = round(float(lon), precision)
        key = f"{key_lat}:{key_lon}"
        if key not in bins:
            bins[key] = {
                "count": 0,
                "risk_sum": 0.0,
                "risk_max": 0.0,
                "lat": key_lat,
                "lon": key_lon,
            }
        bins[key]["count"] += 1
        bins[key]["risk_sum"] += float(risk or 0.0)
        bins[key]["risk_max"] = max(bins[key]["risk_max"], float(risk or 0.0))

    cells = []
    for key, value in bins.items():
        count = int(value["count"])
        cells.append(
            AggregateCell(
                cell_id=key,
                center_lat=float(value["lat"]),
                center_lon=float(value["lon"]),
                event_count=count,
                avg_risk=round(value["risk_sum"] / count if count else 0.0, 3),
                max_risk=round(value["risk_max"], 3),
            )
        )
    cells.sort(key=lambda c: c.event_count, reverse=True)
    return cells[:450]

@app.post("/ai/brief", response_model=AIBriefResponse)
async def get_ai_brief(payload: AIBriefRequest, db: DatabaseClient = Depends(get_db)):
    """Generate an operational brief from recent events, using Groq when configured, powered by asyncpg"""
    limit = max(30, min(payload.limit, 320))
    
    query = """
        SELECT id, title, description, risk, type, source, timestamp, latitude, longitude 
        FROM events 
        ORDER BY timestamp DESC 
        LIMIT $1
    """
    rows = await db.fetch(query, limit)
    
    # Map raw records to DictRecord objects for build_fallback_brief compatibility
    events = [DictRecord(row) for row in rows]

    focus_event = None
    if payload.selected_event_id:
        focus_query = """
            SELECT id, title, description, risk, type, source, timestamp, latitude, longitude 
            FROM events 
            WHERE id = $1 
            LIMIT 1
        """
        focus_row = await db.fetchrow(focus_query, payload.selected_event_id)
        if focus_row:
            focus_event = DictRecord(focus_row)

    groq_result = call_groq_brief(events, focus_event)
    if groq_result:
        return AIBriefResponse(
            brief=groq_result["brief"],
            generated_at=datetime.utcnow().isoformat(),
            model=groq_result["model"],
            used_fallback=False,
            context_events=len(events),
        )

    fallback = build_fallback_brief(events, focus_event)
    return AIBriefResponse(
        brief=fallback,
        generated_at=datetime.utcnow().isoformat(),
        model="fallback-rule-engine",
        used_fallback=True,
        context_events=len(events),
    )

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    """WebSocket endpoint for real-time updates"""
    await ws.accept()
    logger.info(f"WebSocket client connected: {ws.client}")
    clients.append(ws)
    
    try:
        while True:
            # Keep connection alive
            data = await ws.receive_text()
            if data == "ping":
                await ws.send_text("pong")
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
    finally:
        if ws in clients:
            clients.remove(ws)
        logger.info(f"WebSocket client disconnected: {ws.client}")

@app.get("/health")
async def health_check():
    """Health check endpoint validating live database connection"""
    db_status = "healthy"
    try:
        await db.fetchval("SELECT 1")
    except Exception as e:
        logger.error(f"Health Check Database Failure: {e}")
        db_status = "unhealthy"

    return {
        "status": "healthy" if db_status == "healthy" else "unhealthy",
        "database": db_status,
        "timestamp": datetime.utcnow().isoformat(),
        "websocket_clients": len(clients),
        "version": "2.0.0"
    }

if __name__ == "__main__":
    logger.info("Starting Enhanced Intel Control Plane...")
    uvicorn.run(app, host="0.0.0.0", port=config.PORT)
