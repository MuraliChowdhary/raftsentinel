"""
debug.py — run this on your laptop (not inside Docker)
Place it in your raft-sentinel folder and run: python3 debug.py

It probes every node and the gateways directly and tells you
exactly where the count update is failing.
"""
import json, time, urllib.request, urllib.error

def post(url, payload, timeout=3):
    data = json.dumps(payload).encode()
    req  = urllib.request.Request(
        url, data=data,
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read()), None
    except Exception as e:
        return None, str(e)

def get(url, timeout=3):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.loads(r.read()), None
    except Exception as e:
        return None, str(e)

def section(title):
    print(f"\n{'='*60}")
    print(f"  {title}")
    print('='*60)

# ── STEP 1: Raft node health ─────────────────────────────────
section("STEP 1 — Raft node health")
leader_port = None
for port in [50051, 50052, 50053, 50054, 50055]:
    r, err = get(f"http://localhost:{port}/status")
    if err:
        print(f"  :{port}  UNREACHABLE — {err}")
    else:
        role = r.get("role", "?")
        term = r.get("term", "?")
        print(f"  :{port}  role={role:9s}  term={term}  "
              f"commit={r.get('commit_index')}  applied={r.get('last_applied')}")
        if role == "leader":
            leader_port = port

if leader_port:
    print(f"\n  ✓ Leader found on port {leader_port}")
else:
    print("\n  ✗ NO LEADER FOUND — cluster is in election storm")
    print("    Check docker compose logs for election errors")

# ── STEP 2: Send batch directly to the leader ────────────────
section("STEP 2 — Batch increment directly to leader")
if leader_port:
    r, err = post(
        f"http://localhost:{leader_port}/rpc/batch_increment",
        {"increments": {"merchant_direct": 10}},
        timeout=5
    )
    if err:
        print(f"  batch_increment FAILED: {err}")
    else:
        print(f"  batch_increment response: {json.dumps(r, indent=2)}")
else:
    print("  Skipped — no leader")

# ── STEP 3: Read state from each node ───────────────────────
section("STEP 3 — Read state from every node")
for port in [50051, 50052, 50053, 50054, 50055]:
    r, err = post(
        f"http://localhost:{port}/rpc/read_state",
        {"merchant_ids": ["merchant_direct", "merchant_123"]},
        timeout=3
    )
    if err:
        print(f"  :{port}  UNREACHABLE")
    else:
        print(f"  :{port}  {r}")

# ── STEP 4: Gateway buffer state ────────────────────────────
section("STEP 4 — Gateway internal state")
for port in [8001, 8002]:
    r, err = get(f"http://localhost:{port}/status")
    if err:
        print(f"  :{port}  UNREACHABLE — {err}")
    else:
        print(f"  :{port}  {json.dumps(r, indent=2)}")

# ── STEP 5: End-to-end /pay test ────────────────────────────
section("STEP 5 — End-to-end pay + check cycle")
print("  Sending 5 POST /pay requests to gateway :8001 ...")
for i in range(5):
    r, err = post("http://localhost:8001/pay",
                  {"merchant_id": "merchant_e2e"})
    status = r.get("status") if r else f"ERROR: {err}"
    print(f"    req {i+1}: {status}")

print("  Waiting 500ms for buffer to flush...")
time.sleep(0.5)

r, err = get("http://localhost:8001/check/merchant_e2e")
if err:
    print(f"  check FAILED: {err}")
else:
    print(f"  check result: {json.dumps(r, indent=2)}")
    count = r.get("count", 0)
    if count > 0:
        print(f"\n  ✓ SUCCESS — count={count}, Raft is working correctly")
    else:
        print(f"\n  ✗ FAIL — count=0 after 5 requests")
        print("    The gateway buffer flushed but Raft did not commit.")
        print("    Check docker compose logs for errors after:")
        print("    'Cannot reach' or 'not_leader' or 'timeout'")