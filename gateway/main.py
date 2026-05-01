"""
gateway/main.py

The API gateway that merchants hit.

Every incoming request:
  1. Checks the batch buffer (fast, no network call)
  2. If not blocked → increments local buffer
  3. Every 10ms → buffer flushes to Raft leader
  4. Raft reply updates the block list

Run with:
  uvicorn gateway.main:app --host 0.0.0.0 --port 8001

Environment variables:
  RAFT_NODES   comma-separated Raft node addresses
               e.g. "localhost:50051,localhost:50052,localhost:50053"
  GATEWAY_ID   human-readable name for this gateway instance
"""

import os
import time
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse
from gateway.buffer import BatchBuffer
from gateway.raft_client import GatewayRaftClient


# ── Startup ─────────────────────────────────────────────────────
RAFT_NODES = os.getenv("RAFT_NODES", "localhost:50051,localhost:50052,localhost:50053")
GATEWAY_ID = os.getenv("GATEWAY_ID", "gateway_1")

raft_client = GatewayRaftClient(cluster_nodes=RAFT_NODES.split(","))
buffer      = BatchBuffer(raft_client=raft_client)

app = FastAPI(title=f"RaftSentinel Gateway — {GATEWAY_ID}")


# ── MERCHANT API ────────────────────────────────────────────────

@app.post("/pay")
async def pay(request: Request):
    """
    Simulated payment endpoint.
    In reality this would forward to a payment processor.
    Here it just enforces rate limiting and returns a result.

    Request body:
      { "merchant_id": "merchant_123", "amount": 100 }
    """
    body = await request.json()
    merchant_id = body.get("merchant_id")

    if not merchant_id:
        raise HTTPException(status_code=400, detail="merchant_id required")

    allowed, status_code = buffer.check_and_buffer(merchant_id)

    if not allowed:
        return JSONResponse(
            status_code=429,
            content={
                "gateway":     GATEWAY_ID,
                "merchant_id": merchant_id,
                "status":      "rate_limited",
                "message":     "Too many requests. Try again later.",
            },
        )

    # In reality: forward to payment processor here
    return JSONResponse(
        status_code=200,
        content={
            "gateway":     GATEWAY_ID,
            "merchant_id": merchant_id,
            "status":      "allowed",
            "message":     "Payment processed.",
        },
    )


@app.get("/check/{merchant_id}")
async def check_merchant(merchant_id: str):
    """
    Check the current status of a merchant without making a payment.
    Useful for dashboards and debugging.
    """
    state = raft_client.read_state(merchant_ids=[merchant_id])
    return {
        "merchant_id": merchant_id,
        "count":       state.get("counts", {}).get(merchant_id, 0),
        "limit":       state.get("limits", {}).get(merchant_id, 100),
        "blocked":     merchant_id in buffer._blocked,
    }


# ── HEALTH + STATUS ─────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"gateway": GATEWAY_ID, "status": "ok", "ts": time.time()}


@app.get("/status")
async def status():
    return {
        "gateway":    GATEWAY_ID,
        "buffer":     buffer.status(),
        "raft_nodes": RAFT_NODES.split(","),
    }