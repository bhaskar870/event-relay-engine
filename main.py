import ctypes
import os
import secrets
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional
from uuid import UUID

# Pre-load PostgreSQL's libpq.dll on Windows so psycopg finds it in any terminal
PG_LIBPQ = r"C:\Program Files\PostgreSQL\19\bin\libpq.dll"
if os.name == "nt" and os.path.exists(PG_LIBPQ):
    os.add_dll_directory(r"C:\Program Files\PostgreSQL\19\bin")
    ctypes.CDLL(PG_LIBPQ)

import psycopg
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, status
from fastapi.responses import FileResponse
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, HttpUrl

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent

app = FastAPI(
    title="Event Relay Engine",
    description="Reliable webhook ingestion and delivery service",
    version="0.2.0",
)

DB_CONFIG = {
    "dbname": os.environ["DB_NAME"],
    "user": os.environ["DB_USER"],
    "password": os.environ["DB_PASSWORD"],
    "host": os.environ["DB_HOST"],
    "port": int(os.environ["DB_PORT"]),
}


def get_db_connection():
    return psycopg.connect(**DB_CONFIG, row_factory=dict_row)


# ============================================================================
# PYDANTIC SCHEMAS
# ============================================================================
class EndpointCreate(BaseModel):
    target_url: HttpUrl


class EndpointResponse(BaseModel):
    id: UUID
    target_url: str
    secret_key: str
    is_active: bool
    created_at: Optional[datetime] = None


class EventIngestRequest(BaseModel):
    payload: Dict[str, Any]


class EventIngestResponse(BaseModel):
    event_id: UUID
    status: str
    duplicate: bool


class EventSummaryResponse(BaseModel):
    id: UUID
    endpoint_id: UUID
    target_url: str
    idempotency_key: str
    status: str
    attempt_count: int
    next_retry_at: datetime
    created_at: datetime


class DeliveryAttemptOut(BaseModel):
    attempt_number: int
    response_status: Optional[int]
    error_message: Optional[str]
    attempted_at: datetime


class EventDetailResponse(BaseModel):
    id: UUID
    endpoint_id: UUID
    idempotency_key: str
    status: str
    attempt_count: int
    next_retry_at: datetime
    created_at: datetime
    payload: Dict[str, Any]
    attempts: List[DeliveryAttemptOut]


# ============================================================================
# FRONTEND CONSOLE ROUTE
# ============================================================================
@app.get("/", include_in_schema=False)
def serve_dashboard():
    return FileResponse(BASE_DIR / "static" / "index.html")


# ============================================================================
# ENDPOINT ROUTES
# ============================================================================
@app.get(
    "/endpoints",
    response_model=List[EndpointResponse],
)
def list_endpoints():
    """Returns all registered webhook destinations ordered newest first."""
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, target_url, secret_key, is_active, created_at
                FROM endpoints
                ORDER BY created_at DESC;
                """
            )
            return cur.fetchall()


@app.post(
    "/endpoints",
    response_model=EndpointResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_endpoint(body: EndpointCreate):
    """Registers a destination URL and generates a 32-byte hex secret key."""
    generated_secret = secrets.token_hex(32)

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO endpoints (target_url, secret_key)
                VALUES (%s, %s)
                RETURNING id, target_url, secret_key, is_active, created_at;
                """,
                (str(body.target_url), generated_secret),
            )
            new_endpoint = cur.fetchone()
            conn.commit()

    return new_endpoint


# ============================================================================
# EVENT INGESTION, LISTING, INSPECTION & REPLAY ROUTES
# ============================================================================
@app.get(
    "/events",
    response_model=List[EventSummaryResponse],
)
def list_events(limit: int = 50):
    """Returns recent webhook events joined with their target endpoint URL."""
    safe_limit = max(1, min(limit, 200))
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    e.id,
                    e.endpoint_id,
                    ep.target_url,
                    e.idempotency_key,
                    e.status,
                    e.attempt_count,
                    e.next_retry_at,
                    e.created_at
                FROM events e
                JOIN endpoints ep ON e.endpoint_id = ep.id
                ORDER BY e.created_at DESC
                LIMIT %s;
                """,
                (safe_limit,),
            )
            return cur.fetchall()


@app.post(
    "/events/{endpoint_id}",
    response_model=EventIngestResponse,
    status_code=status.HTTP_201_CREATED,
)
def ingest_event(
    endpoint_id: UUID,
    body: EventIngestRequest,
    idempotency_key: Optional[str] = Header(default=None),
):
    """
    Receives an event for a specific endpoint_id and stores it safely.
    Returns the original event with duplicate=True if Idempotency-Key already exists.
    """
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Missing required 'Idempotency-Key' header.",
        )

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, is_active FROM endpoints WHERE id = %s;",
                (endpoint_id,),
            )
            endpoint = cur.fetchone()

            if not endpoint:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Endpoint not found.",
                )

            if not endpoint["is_active"]:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Endpoint is currently inactive.",
                )

            cur.execute(
                """
                INSERT INTO events (endpoint_id, idempotency_key, payload)
                VALUES (%s, %s, %s)
                ON CONFLICT (endpoint_id, idempotency_key) DO NOTHING
                RETURNING id, status;
                """,
                (endpoint_id, idempotency_key.strip(), Jsonb(body.payload)),
            )
            inserted_event = cur.fetchone()

            if inserted_event is None:
                cur.execute(
                    """
                    SELECT id, status FROM events
                    WHERE endpoint_id = %s AND idempotency_key = %s;
                    """,
                    (endpoint_id, idempotency_key.strip()),
                )
                existing_event = cur.fetchone()
                conn.commit()
                return EventIngestResponse(
                    event_id=existing_event["id"],
                    status=existing_event["status"],
                    duplicate=True,
                )

            conn.commit()
            return EventIngestResponse(
                event_id=inserted_event["id"],
                status=inserted_event["status"],
                duplicate=False,
            )


@app.get(
    "/events/{event_id}",
    response_model=EventDetailResponse,
)
def get_event_details(event_id: UUID):
    """Returns event details along with all chronological delivery attempts."""
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, endpoint_id, idempotency_key, status,
                       attempt_count, next_retry_at, created_at, payload
                FROM events
                WHERE id = %s;
                """,
                (event_id,),
            )
            event = cur.fetchone()

            if not event:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Event not found.",
                )

            cur.execute(
                """
                SELECT attempt_number, response_status, error_message, attempted_at
                FROM delivery_attempts
                WHERE event_id = %s
                ORDER BY attempt_number ASC;
                """,
                (event_id,),
            )
            attempts = cur.fetchall()

    return EventDetailResponse(**event, attempts=attempts)


@app.post(
    "/events/{event_id}/retry",
    response_model=EventIngestResponse,
)
def replay_event(event_id: UUID):
    """Resets an event back to 'pending' so the background worker re-delivers it."""
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE events
                SET status = 'pending',
                    attempt_count = 0,
                    next_retry_at = NOW()
                WHERE id = %s
                RETURNING id, status;
                """,
                (event_id,),
            )
            updated = cur.fetchone()
            conn.commit()

            if not updated:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Event not found.",
                )

    return EventIngestResponse(
        event_id=updated["id"],
        status=updated["status"],
        duplicate=False,
    )