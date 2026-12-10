import ctypes
import hashlib
import hmac
import json
import os
import time
from datetime import datetime, timedelta, timezone

# Pre-load PostgreSQL's libpq.dll on Windows so psycopg finds it in any terminal
PG_LIBPQ = r"C:\Program Files\PostgreSQL\19\bin\libpq.dll"
if os.name == "nt" and os.path.exists(PG_LIBPQ):
    os.add_dll_directory(r"C:\Program Files\PostgreSQL\19\bin")
    ctypes.CDLL(PG_LIBPQ)

import httpx
import psycopg
from dotenv import load_dotenv
from psycopg.rows import dict_row

load_dotenv()

DB_CONFIG = {
    "dbname": os.environ["DB_NAME"],
    "user": os.environ["DB_USER"],
    "password": os.environ["DB_PASSWORD"],
    "host": os.environ["DB_HOST"],
    "port": int(os.environ["DB_PORT"]),
}

MAX_ATTEMPTS = 3
# Backoff delays in seconds: 10s after 1st fail, 30s after 2nd fail
BACKOFF_SECONDS = [10, 30]


def get_db_connection():
    return psycopg.connect(**DB_CONFIG, row_factory=dict_row)


def generate_signature(secret_key: str, raw_payload: str) -> str:
    return hmac.new(
        key=secret_key.encode("utf-8"),
        msg=raw_payload.encode("utf-8"),
        digestmod=hashlib.sha256,
    ).hexdigest()


def schedule_failure_or_retry(cur, event_id, current_attempts: int, status_code, error_msg: str):
    """
    Logs the failed attempt and either schedules the next retry with exponential
    backoff or marks the event permanently 'failed' if MAX_ATTEMPTS is reached.
    """
    new_attempt_count = current_attempts + 1

    cur.execute(
        """
        INSERT INTO delivery_attempts (event_id, attempt_number, response_status, error_message)
        VALUES (%s, %s, %s, %s);
        """,
        (event_id, new_attempt_count, status_code, error_msg),
    )

    if new_attempt_count >= MAX_ATTEMPTS:
        cur.execute(
            """
            UPDATE events
            SET status = 'failed', attempt_count = %s
            WHERE id = %s;
            """,
            (new_attempt_count, event_id),
        )
        print(f"[FAILED PERMANENTLY] Event {event_id} after {new_attempt_count} attempts ({error_msg})")
    else:
        delay = BACKOFF_SECONDS[min(new_attempt_count - 1, len(BACKOFF_SECONDS) - 1)]
        next_retry = datetime.now(timezone.utc) + timedelta(seconds=delay)
        cur.execute(
            """
            UPDATE events
            SET status = 'retrying', attempt_count = %s, next_retry_at = %s
            WHERE id = %s;
            """,
            (new_attempt_count, next_retry, event_id),
        )
        print(f"[RETRY SCHEDULED] Event {event_id} (attempt {new_attempt_count}/{MAX_ATTEMPTS}) in {delay}s — {error_msg}")


def process_due_events():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    e.id AS event_id,
                    e.payload,
                    e.attempt_count,
                    ep.target_url,
                    ep.secret_key
                FROM events e
                JOIN endpoints ep ON e.endpoint_id = ep.id
                WHERE e.status IN ('pending', 'retrying')
                  AND e.next_retry_at <= NOW()
                  AND ep.is_active = TRUE
                ORDER BY e.next_retry_at ASC
                LIMIT 10
                FOR UPDATE OF e SKIP LOCKED;
                """
            )
            due_events = cur.fetchall()

            if not due_events:
                return 0

            for event in due_events:
                event_id = event["event_id"]
                target_url = event["target_url"]
                current_attempts = event["attempt_count"]
                raw_body = json.dumps(event["payload"], separators=(",", ":"))
                signature = generate_signature(event["secret_key"], raw_body)

                headers = {
                    "Content-Type": "application/json",
                    "X-Relay-Event-Id": str(event_id),
                    "X-Relay-Signature": f"sha256={signature}",
                }

                try:
                    response = httpx.post(
                        target_url,
                        content=raw_body,
                        headers=headers,
                        timeout=10.0,
                    )
                    if 200 <= response.status_code < 300:
                        new_attempt = current_attempts + 1
                        cur.execute(
                            """
                            INSERT INTO delivery_attempts (event_id, attempt_number, response_status, error_message)
                            VALUES (%s, %s, %s, NULL);
                            """,
                            (event_id, new_attempt, response.status_code),
                        )
                        cur.execute(
                            """
                            UPDATE events
                            SET status = 'delivered', attempt_count = %s
                            WHERE id = %s;
                            """,
                            (new_attempt, event_id),
                        )
                        print(f"[DELIVERED] Event {event_id} -> {target_url} (HTTP {response.status_code})")
                    else:
                        schedule_failure_or_retry(
                            cur,
                            event_id,
                            current_attempts,
                            response.status_code,
                            f"HTTP {response.status_code}",
                        )

                except httpx.RequestError as exc:
                    schedule_failure_or_retry(
                        cur,
                        event_id,
                        current_attempts,
                        None,
                        str(exc),
                    )

            conn.commit()
            return len(due_events)


if __name__ == "__main__":
    print("Worker started with exponential backoff retries (Ctrl+C to stop)...")
    while True:
        process_due_events()
        time.sleep(3)