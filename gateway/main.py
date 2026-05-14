"""
gateway/main.py

KEY FIXES:
1. /check endpoint now uses the shared raft_client (which has the
   cached leader address) instead of creating a new one each call.

2. Added /debug endpoint to see live buffer state and what the
   gateway's raft_client knows about the cluster.
"""

import os
import time
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse
from gateway.buffer import BatchBuffer
from gateway.raft_client import GatewayRaftClient

RAFT_NODES = os.getenv(
    "RAFT_NODES",
    "node_1:50051,node_2:50052,node_3:50053,node_4:50054,node_5:50055"
)
GATEWAY_ID = os.getenv("GATEWAY_ID", "gateway_1")

raft_client = GatewayRaftClient(cluster_nodes=RAFT_NODES.split(","))
buffer      = BatchBuffer(raft_client=raft_client)

app = FastAPI(title=f"RaftSentinel Gateway — {GATEWAY_ID}")


@app.post("/pay")
async def pay(request: Request):
    body = await request.json()
    merchant_id = body.get("merchant_id")
    if not merchant_id:
        raise HTTPException(status_code=400, detail="merchant_id required")

    allowed, status_code = buffer.check_and_buffer(merchant_id)

    if not allowed:
        return JSONResponse(status_code=429, content={
            "gateway": GATEWAY_ID, "merchant_id": merchant_id,
            "status": "rate_limited",
            "message": "Too many requests. Try again later.",
        })

    return JSONResponse(status_code=200, content={
        "gateway": GATEWAY_ID, "merchant_id": merchant_id,
        "status": "allowed", "message": "Payment processed.",
    })


@app.get("/check/{merchant_id}")
async def check_merchant(merchant_id: str):
    """
    Read current status from Raft leader.
    Uses the shared raft_client that already knows the leader address.
    """
    try:
        state = raft_client.read_state(merchant_ids=[merchant_id])
    except ConnectionError:
        state = {}

    return {
        "merchant_id": merchant_id,
        "count":   state.get("counts", {}).get(merchant_id, 0),
        "limit":   state.get("limits", {}).get(merchant_id, 100),
        "blocked": merchant_id in buffer._blocked,
    }


@app.get("/debug")
async def debug():
    """Shows live internal state — very useful during demos."""
    buf_status = buffer.status()
    try:
        cluster_state = raft_client.read_state()
    except ConnectionError:
        cluster_state = {"error": "unreachable"}

    return {
        "gateway":       GATEWAY_ID,
        "leader_addr":   raft_client._leader_addr,
        "buffer":        buf_status,
        "cluster_state": cluster_state,
    }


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