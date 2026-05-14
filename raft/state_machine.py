"""
raft/state_machine.py

The State Machine is what the Raft log is applied to.
Every committed log entry changes the state machine.
All nodes that apply the same log in the same order will
reach exactly the same state — this is the core guarantee.

State has two parts:

1. counters  — { merchant_id: current_request_count }
   Resets every second (managed by a background thread).

2. config    — { merchant_id: { limit, expires_at } }
   Stores adaptive limits set by the AI engine.
   Reverts to DEFAULT_LIMIT when TTL expires.
"""

import json
import threading
import time
from datetime import datetime


DEFAULT_LIMIT = 100  # req/s, applies to all merchants unless overridden


class StateMachine:
    def __init__(self):
        self.lock     = threading.Lock()

        # Current request counts (resets every second)
        self.counters: dict[str, int] = {}

        # Per-merchant config overrides set by AI engine
        # { merchant_id: {"limit": int, "expires_at": float} }
        self.config: dict[str, dict] = {}

        # Track which merchants are currently blocked
        self.blocked: set[str] = set()

        # Start the 1-second window reset loop
        self._reset_thread = threading.Thread(
            target=self._reset_loop, daemon=True
        )
        self._reset_thread.start()

        # Start the TTL expiry loop for adaptive limits
        self._ttl_thread = threading.Thread(
            target=self._ttl_loop, daemon=True
        )
        self._ttl_thread.start()

    # ── APPLY A COMMITTED LOG ENTRY ─────────────────────────────

    def apply(self, command_json: str) -> dict:
        """
        Apply a committed log entry to the state machine.
        Returns a result dict that the leader uses to build the gRPC response.

        Command types:
          INCREMENT   — { type, merchant_id, delta }
          SET_LIMIT   — { type, merchant_id, limit, ttl_seconds }
        """
        command = json.loads(command_json)
        cmd_type = command["type"]

        if cmd_type == "INCREMENT":
            return self._apply_increment(command)

        elif cmd_type == "SET_LIMIT":
            return self._apply_set_limit(command)

        else:
            print(f"[SM] Unknown command type: {cmd_type}")
            return {}

    def _apply_increment(self, command: dict) -> dict:
        merchant_id = command["merchant_id"]
        delta       = command["delta"]

        with self.lock:
            # Add delta to the current count
            current = self.counters.get(merchant_id, 0) + delta
            self.counters[merchant_id] = current

            limit = self._get_limit(merchant_id)

            # Determine if this merchant is now over the limit
            if current > limit:
                self.blocked.add(merchant_id)
                status = "BLOCKED"
            else:
                status = "OK"

            return {
                "merchant_id": merchant_id,
                "new_count":   current,
                "limit":       limit,
                "status":      status,
            }

    def _apply_set_limit(self, command: dict) -> dict:
        merchant_id  = command["merchant_id"]
        new_limit    = command["limit"]
        ttl_seconds  = command["ttl_seconds"]
        expires_at   = time.time() + ttl_seconds

        with self.lock:
            self.config[merchant_id] = {
                "limit":      new_limit,
                "expires_at": expires_at,
            }
            # Re-evaluate block status against the new limit
            current = self.counters.get(merchant_id, 0)
            if current > new_limit:
                self.blocked.add(merchant_id)
            else:
                self.blocked.discard(merchant_id)

            print(
                f"[SM] SET_LIMIT {merchant_id}: "
                f"limit={new_limit} ttl={ttl_seconds}s "
                f"expires={datetime.fromtimestamp(expires_at).strftime('%H:%M:%S')}"
            )

            return {
                "merchant_id": merchant_id,
                "new_limit":   new_limit,
                "expires_at":  expires_at,
            }

    # ── READ STATE (used by AI engine + gateways) ───────────────

    def get_count(self, merchant_id: str) -> int:
        with self.lock:
            return self.counters.get(merchant_id, 0)

    def get_limit(self, merchant_id: str) -> int:
        with self.lock:
            return self._get_limit(merchant_id)

    def is_blocked(self, merchant_id: str) -> bool:
        with self.lock:
            return merchant_id in self.blocked

    def get_all_counts(self) -> dict[str, int]:
        with self.lock:
            return dict(self.counters)

    def get_all_limits(self) -> dict[str, int]:
        with self.lock:
            return {
                mid: self._get_limit(mid)
                for mid in self.counters
            }

    def snapshot(self) -> dict:
        """Return a full snapshot of state. Used for Raft log compaction."""
        with self.lock:
            return {
                "counters": dict(self.counters),
                "config":   dict(self.config),
                "blocked":  list(self.blocked),
            }

    # ── INTERNAL HELPERS ────────────────────────────────────────

    def _get_limit(self, merchant_id: str) -> int:
        """
        Returns the effective limit for a merchant.
        Must be called with self.lock held.
        """
        cfg = self.config.get(merchant_id)
        if cfg and time.time() < cfg["expires_at"]:
            return cfg["limit"]
        return DEFAULT_LIMIT

    # ── BACKGROUND THREADS ──────────────────────────────────────

    WINDOW_SECONDS = 10   # rate limit window — counters reset after this

    def _reset_loop(self):
        """
        Resets all counters every WINDOW_SECONDS.
        After reset, counts go to 0 — the gateway sync loop detects
        this and unblocks merchants automatically.

        10 seconds makes the window observable during demos.
        Set to 1 for strict per-second enforcement in production.
        """
        while True:
            time.sleep(self.WINDOW_SECONDS)
            with self.lock:
                reset_merchants = list(self.blocked)
                self.counters.clear()
                self.blocked.clear()
                if reset_merchants:
                    print(f"[SM] Window reset — unblocked: {reset_merchants}")

    def _ttl_loop(self):
        """
        Expires adaptive limits whose TTL has passed.
        Checks every 5 seconds.
        """
        while True:
            time.sleep(5.0)
            now = time.time()
            with self.lock:
                expired = [
                    mid for mid, cfg in self.config.items()
                    if now >= cfg["expires_at"]
                ]
                for mid in expired:
                    del self.config[mid]
                    print(f"[SM] TTL expired for {mid} — limit reset to {DEFAULT_LIMIT}")