"""
ai/engine.py

The main AI engine loop.
Runs as a standalone process alongside the Raft cluster.

Every SAMPLE_INTERVAL seconds:
  1. Read all merchant counts from the Raft leader
  2. Feed each count into the AnomalyDetector
  3. If an alert fires, hand it to the ThresholdAdjuster
  4. ThresholdAdjuster sends a SET_LIMIT command to Raft

Run with:
  python -m ai.engine

Environment variables:
  RAFT_NODES       comma-separated list of Raft node addresses
  SAMPLE_INTERVAL  seconds between samples (default: 5)
"""

import os
import time
import threading
from ai.detector import AnomalyDetector
from ai.adjuster import ThresholdAdjuster
from gateway.raft_client import GatewayRaftClient


SAMPLE_INTERVAL = int(os.getenv("SAMPLE_INTERVAL", "5"))
RAFT_NODES      = os.getenv(
    "RAFT_NODES", "localhost:50051,localhost:50052,localhost:50053"
)


class AIEngine:
    def __init__(self, raft_client: GatewayRaftClient, sample_interval: int = 5):
        self.raft_client     = raft_client
        self.sample_interval = sample_interval
        self.detector        = AnomalyDetector(
            window_size  = 60,    # 5 minutes of history at 5s intervals
            z_threshold  = 3.0,
            min_samples  = 10,
        )
        self.adjuster = ThresholdAdjuster(
            raft_client = raft_client,
            default_ttl = 120,
            cooldown    = 30,
        )
        self._running = False

    def start(self):
        """Start the engine in the current thread (blocking)."""
        self._running = True
        print(
            f"[AI Engine] Started. "
            f"Sampling every {self.sample_interval}s from {RAFT_NODES}"
        )
        self._loop()

    def start_background(self):
        """Start the engine in a background thread."""
        t = threading.Thread(target=self.start, daemon=True)
        t.start()
        return t

    def stop(self):
        self._running = False

    # ── MAIN LOOP ────────────────────────────────────────────────

    def _loop(self):
        while self._running:
            start = time.time()
            try:
                self._sample_and_analyze()
            except Exception as e:
                print(f"[AI Engine] Error in sampling loop: {e}")

            # Sleep for the remaining interval
            elapsed = time.time() - start
            sleep_for = max(0, self.sample_interval - elapsed)
            time.sleep(sleep_for)

    def _sample_and_analyze(self):
        """
        One full sample cycle:
          1. Read current state from Raft
          2. Convert raw counts to req/s rates
          3. Run anomaly detection
          4. Fire adjustments for any alerts
        """
        try:
            state = self.raft_client.read_state()
        except ConnectionError as e:
            print(f"[AI Engine] Cannot read state from Raft: {e}")
            return

        counts = state.get("counts", {})
        limits = state.get("limits", {})

        if not counts:
            return

        alerts_fired = 0

        for merchant_id, count in counts.items():
            # count is requests in the last 1-second window from the state machine
            # At 5s sampling interval, we use the per-second count directly
            current_rate = float(count)

            alert = self.detector.update(merchant_id, current_rate)

            if alert:
                fired = self.adjuster.handle_alert(alert)
                if fired:
                    alerts_fired += 1

        if alerts_fired:
            print(f"[AI Engine] Sample complete. {alerts_fired} limit(s) adjusted.")
        else:
            active = len(counts)
            if active > 0:
                print(
                    f"[AI Engine] Sample complete. "
                    f"{active} merchants normal."
                )

    # ── DIAGNOSTICS ──────────────────────────────────────────────

    def get_merchant_stats(self, merchant_id: str) -> dict:
        """Return AI engine stats for a specific merchant."""
        return self.detector.merchant_baseline(merchant_id)


# ── ENTRYPOINT ───────────────────────────────────────────────────

if __name__ == "__main__":
    client = GatewayRaftClient(cluster_nodes=RAFT_NODES.split(","))
    engine = AIEngine(raft_client=client, sample_interval=SAMPLE_INTERVAL)
    engine.start()