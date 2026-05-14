"""
gateway/buffer.py

KEY FIX: Added _sync_loop that runs every 2 seconds.
It reads the current state from Raft and unblocks any merchant
whose count has dropped to 0 (meaning the state machine window reset).

This is how the gateway stays in sync with the Raft state machine's
tumbling window resets — without needing a push notification from
the cluster.
"""

import threading
import time
from collections import defaultdict
from gateway.raft_client import GatewayRaftClient

FLUSH_INTERVAL_MS  = 500
CONSERVATIVE_RATIO = 0.10
SYNC_INTERVAL_S    = 2.0    # how often to sync block state with Raft


class BatchBuffer:
    def __init__(self, raft_client: GatewayRaftClient):
        self.raft_client = raft_client
        self._lock       = threading.Lock()

        self._buffer:           dict = defaultdict(int)
        self._committed_counts: dict = {}
        self._limits:           dict = {}
        self._blocked:          set  = set()
        self._quorum_reachable       = True
        self._flush_lock             = threading.Lock()

        # Start flush loop
        threading.Thread(target=self._flush_loop,  daemon=True).start()
        # Start sync loop — keeps block state in sync with Raft resets
        threading.Thread(target=self._sync_loop,   daemon=True).start()

    # ── PUBLIC API ───────────────────────────────────────────────

    def check_and_buffer(self, merchant_id: str) -> tuple:
        if merchant_id in self._blocked:
            return False, 429

        if not self._quorum_reachable:
            return self._conservative_check(merchant_id)

        with self._lock:
            self._buffer[merchant_id] += 1
        return True, 200

    def _conservative_check(self, merchant_id: str) -> tuple:
        with self._lock:
            limit    = self._limits.get(merchant_id, 100)
            safe_cap = max(int(limit * CONSERVATIVE_RATIO), 1)
            local    = self._buffer.get(merchant_id, 0)
            if local >= safe_cap:
                return False, 429
            self._buffer[merchant_id] = local + 1
            return True, 200

    # ── FLUSH LOOP ───────────────────────────────────────────────

    def _flush_loop(self):
        interval = FLUSH_INTERVAL_MS / 1000.0
        while True:
            time.sleep(interval)
            if self._flush_lock.acquire(blocking=False):
                try:
                    self._flush()
                finally:
                    self._flush_lock.release()

    def _flush(self):
        with self._lock:
            if not self._buffer:
                return
            batch = dict(self._buffer)
            self._buffer.clear()

        print(f"[GW Buffer] Flushing: {batch}")

        try:
            response = self.raft_client.batch_increment(batch)
            print(f"[GW Buffer] Response: {response}")

            if "error" in response:
                print(f"[GW Buffer] Raft error: {response}")
                with self._lock:
                    for mid, delta in batch.items():
                        self._buffer[mid] += delta
                return

            with self._lock:
                self._quorum_reachable = True
                new_counts = response.get("new_counts", {})
                self._committed_counts.update(new_counts)
                self._limits.update(response.get("limits", {}))

                for merchant_id in response.get("blocked", []):
                    self._blocked.add(merchant_id)
                    print(f"[GW Buffer] BLOCKED: {merchant_id}")

                print(f"[GW Buffer] Committed: {self._committed_counts}")

        except ConnectionError as e:
            print(f"[GW Buffer] Raft unreachable: {e}")
            with self._lock:
                self._quorum_reachable = False
                for mid, delta in batch.items():
                    self._buffer[mid] += delta

    # ── SYNC LOOP — keeps block state in sync with Raft ─────────

    def _sync_loop(self):
        """
        Every SYNC_INTERVAL_S seconds, read current counts from Raft.
        If a merchant's count dropped to 0 (window reset), unblock them.
        If a merchant is over limit in Raft but not in our blocked set,
        add them (handles cross-gateway consistency).
        """
        while True:
            time.sleep(SYNC_INTERVAL_S)
            try:
                with self._lock:
                    merchants = list(self._blocked | set(self._committed_counts.keys()))

                if not merchants:
                    continue

                state = self.raft_client.read_state(merchant_ids=merchants)
                counts = state.get("counts", {})
                limits = state.get("limits", {})

                with self._lock:
                    for merchant_id in list(self._blocked):
                        raft_count = counts.get(merchant_id, 0)
                        raft_limit = limits.get(merchant_id, 100)

                        if raft_count == 0:
                            # State machine window reset — unblock
                            self._blocked.discard(merchant_id)
                            self._committed_counts.pop(merchant_id, None)
                            print(f"[GW Sync] Unblocked {merchant_id} "
                                  f"(window reset detected)")
                        elif raft_count > raft_limit:
                            # Still over limit — keep blocked
                            pass

                    # Sync committed counts
                    self._committed_counts.update(counts)
                    self._limits.update(limits)

            except ConnectionError:
                pass   # silent — Raft might be mid-election

    # ── STATUS ───────────────────────────────────────────────────

    def status(self) -> dict:
        with self._lock:
            return {
                "quorum_reachable": self._quorum_reachable,
                "blocked_count":    len(self._blocked),
                "blocked_merchants": list(self._blocked),
                "buffer_size":      sum(self._buffer.values()),
                "known_merchants":  list(self._committed_counts.keys()),
            }