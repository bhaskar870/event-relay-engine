import ctypes
import os
import secrets
from typing import Any, Dict, Optional
from uuid import UUID

# Pre-load PostgreSQL's libpq.dll on Windows so psycopg finds it in any terminal
PG_LIBPQ = r"C:\Program Files\PostgreSQL\19\bin\libpq.dll"
if os.name == "nt" and os.path.exists(PG_LIBPQ):
    os.add_dll_directory(r"C:\Program Files\PostgreSQL\19\bin")
    ctypes.CDLL(PG_LIBPQ)

import psycopg
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, status
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, HttpUrl

from datetime import datetime
from typing import List

load_dotenv()

app = FastAPI(
    title="Event Relay Engine",
    description="Reliable webhook ingestion and delivery service",
    version="0.1.0",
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


class EndpointCreate(BaseModel):
    target_url: HttpUrl


class EndpointResponse(BaseModel):
    id: UUID
    target_url: str
    secret_key: str
    is_active: bool


class EventIngestRequest(BaseModel):
    payload: Dict[str, Any]


class EventIngestResponse(BaseModel):
    event_id: UUID
    status: str
    duplicate: bool


@app.post(
    "/endpoints",
    response_model=EndpointResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_endpoint(body: EndpointCreate):
    """
    Registers a destination URL where events will be delivered.
    Generates a cryptographically secure 32-byte hex secret key automatically.
    """
    generated_secret = secrets.token_hex(32)

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO endpoints (target_url, secret_key)
                VALUES (%s, %s)
                RETURNING id, target_url, secret_key, is_active;
                """,
                (str(body.target_url), generated_secret),
            )
            new_endpoint = cur.fetchone()
            conn.commit()

    return new_endpoint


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
    If the same Idempotency-Key was already processed for this endpoint,
    returns the existing event instead of creating a duplicate.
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
# 6. API ROUTE 3: Inspect Event Status & Delivery Attempt History
# ============================================================================
@app.get(
    "/events/{event_id}",
    response_model=EventDetailResponse,
)
def get_event_details(event_id: UUID):
    """
    Returns the current status of an event along with the full audit log
    of every delivery attempt from the delivery_attempts table.
    """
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


# ============================================================================
# 7. API ROUTE 4: Manually Replay a Failed Event
# ============================================================================
@app.post(
    "/events/{event_id}/retry",
    response_model=EventIngestResponse,
)
def replay_event(event_id: UUID):
    """
    Resets a failed event back to 'pending' so the background worker
    picks it up and delivers it again without creating a duplicate event.
    """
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