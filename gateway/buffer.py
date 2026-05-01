"""
gateway/buffer.py

The batch buffer sits inside each gateway.
It collects individual request increments for 10ms,
then flushes the entire batch to the Raft leader in one RPC call.

This is Innovation 1 from RaftSentinel:
  Instead of one Raft write per API call (10,000 writes/sec),
  we do one Raft write per 10ms window per gateway (~300 writes/sec).

The gateway enforces the limit using the last committed count
returned by the Raft leader. Between flushes, it uses that
cached count to decide allow/block. This means up to 10ms
of local buffering, which creates a bounded overshoot —
but never an unbounded one (see state_machine.py comments).
"""

import threading
import time
from collections import defaultdict
from gateway.raft_client import GatewayRaftClient


FLUSH_INTERVAL_MS = 10          # milliseconds between flushes
CONSERVATIVE_RATIO = 0.10       # 10% of limit during partition fallback


class BatchBuffer:
    def __init__(self, raft_client: GatewayRaftClient):
        self.raft_client = raft_client

        self._lock = threading.Lock()

        # Local buffer: merchant_id → count accumulated this window
        self._buffer: dict[str, int] = defaultdict(int)

        # Last known committed counts from Raft
        self._committed_counts: dict[str, int] = {}

        # Last known limits from Raft (includes AI-adjusted limits)
        self._limits: dict[str, int] = {}

        # Merchants that are over their limit — block immediately at gateway
        self._blocked: set[str] = set()

        # Is the Raft cluster reachable?
        self._quorum_reachable = True
        self._last_successful_flush = time.time()

        # Start the background flush thread
        self._flush_thread = threading.Thread(
            target=self._flush_loop, daemon=True
        )
        self._flush_thread.start()

    # ── PUBLIC API (called per request, must be fast) ────────────

    def check_and_buffer(self, merchant_id: str) -> tuple[bool, int]:
        """
        Called for every incoming API request.

        Returns:
          (allowed: bool, http_status: int)

        Fast path:
          - If merchant is known blocked → 429 immediately, no lock contention
          - Otherwise buffer the increment and return 200

        The actual enforcement happens at flush time when the Raft
        response comes back with the committed count.
        """
        # Fast path — no lock needed for a set membership check
        if merchant_id in self._blocked:
            return False, 429

        # Conservative mode during partition — enforce 10% of known limit
        if not self._quorum_reachable:
            return self._conservative_check(merchant_id)

        with self._lock:
            self._buffer[merchant_id] += 1

        return True, 200

    def _conservative_check(self, merchant_id: str) -> tuple[bool, int]:
        """
        Partition-aware fallback (Innovation 2).
        When we can't reach the Raft cluster, enforce 10% of the last
        known limit locally. Fail closed, not open.
        """
        with self._lock:
            limit     = self._limits.get(merchant_id, 100)
            safe_cap  = max(int(limit * CONSERVATIVE_RATIO), 1)
            local_buf = self._buffer.get(merchant_id, 0)

            if local_buf >= safe_cap:
                return False, 429

            self._buffer[merchant_id] = local_buf + 1
            return True, 200

    # ── FLUSH LOOP ───────────────────────────────────────────────

    def _flush_loop(self):
        interval = FLUSH_INTERVAL_MS / 1000.0
        while True:
            time.sleep(interval)
            self._flush()

    def _flush(self):
        with self._lock:
            if not self._buffer:
                return
            # Snapshot and clear the buffer atomically
            batch = dict(self._buffer)
            self._buffer.clear()

        try:
            response = self.raft_client.batch_increment(batch)

            # Check if we got redirected to the real leader
            if "error" in response and response["error"] == "not_leader":
                leader = response.get("redirect")
                if leader:
                    self.raft_client.update_leader(leader)
                # Re-add the batch back to buffer for next flush
                with self._lock:
                    for mid, delta in batch.items():
                        self._buffer[mid] += delta
                return

            # Successful flush — update cached state
            with self._lock:
                self._quorum_reachable = True
                self._last_successful_flush = time.time()
                self._committed_counts.update(response.get("new_counts", {}))
                self._limits.update(response.get("limits", {}))

                newly_blocked = response.get("blocked", [])
                for merchant_id in newly_blocked:
                    self._blocked.add(merchant_id)
                    print(
                        f"[GW Buffer] BLOCKED: {merchant_id} "
                        f"(count={self._committed_counts.get(merchant_id, '?')})"
                    )

        except ConnectionError as e:
            print(f"[GW Buffer] Raft unreachable: {e}")
            with self._lock:
                self._quorum_reachable = False
                # Re-add the batch — will enforce conservatively next window
                for mid, delta in batch.items():
                    self._buffer[mid] += delta

    # ── UNBLOCK ──────────────────────────────────────────────────

    def unblock(self, merchant_id: str):
        """Called when the 1-second window resets."""
        with self._lock:
            self._blocked.discard(merchant_id)
            self._committed_counts.pop(merchant_id, None)

    def unblock_all(self):
        with self._lock:
            self._blocked.clear()
            self._committed_counts.clear()

    # ── STATUS ───────────────────────────────────────────────────

    def status(self) -> dict:
        with self._lock:
            return {
                "quorum_reachable": self._quorum_reachable,
                "blocked_count":    len(self._blocked),
                "buffer_size":      sum(self._buffer.values()),
                "known_merchants":  list(self._committed_counts.keys()),
            }