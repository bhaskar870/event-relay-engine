import hashlib
import hmac
from fastapi import FastAPI, Header, HTTPException, Request

app = FastAPI(title="Mock Webhook Receiver")

# Paste the secret_key generated when you created your endpoint via POST /endpoints
ENDPOINT_SECRET = "PASTE_YOUR_ENDPOINT_SECRET_KEY_HERE"


@app.post("/webhook")
async def receive_webhook(
    request: Request,
    x_relay_signature: str = Header(default=""),
    x_relay_event_id: str = Header(default=""),
):
    raw_body = await request.body()

    # Recompute the HMAC-SHA256 signature using the shared secret_key
    expected_mac = hmac.new(
        key=ENDPOINT_SECRET.encode("utf-8"),
        msg=raw_body,
        digestmod=hashlib.sha256,
    ).hexdigest()
    expected_signature = f"sha256={expected_mac}"

    # compare_digest prevents timing attacks compared to '=='
    if not hmac.compare_digest(expected_signature, x_relay_signature):
        print(f"[REJECTED] Invalid signature for Event {x_relay_event_id}")
        raise HTTPException(status_code=401, detail="Invalid HMAC signature")

    print(f"[VERIFIED] Event {x_relay_event_id} | Payload: {raw_body.decode('utf-8')}")
    return {"received": True, "event_id": x_relay_event_id}