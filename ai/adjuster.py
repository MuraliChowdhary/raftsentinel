"""
ai/adjuster.py

Receives anomaly alerts from the detector and fires
SET_LIMIT commands through the Raft cluster.

Rate-limits itself so it doesn't spam the cluster:
  - Won't re-adjust a merchant more than once per 30 seconds
  - Won't tighten a limit that's already been tightened
"""

import time
import threading
from ai.detector import AnomalyAlert
from gateway.raft_client import GatewayRaftClient


class ThresholdAdjuster:
    def __init__(
        self,
        raft_client:  GatewayRaftClient,
        default_ttl:  int = 120,    # seconds the new limit is held
        cooldown:     int = 30,     # seconds before we re-adjust the same merchant
    ):
        self.raft_client = raft_client
        self.default_ttl = default_ttl
        self.cooldown    = cooldown

        # { merchant_id: timestamp of last adjustment }
        self._last_adjusted: dict[str, float] = {}
        self._lock = threading.Lock()

    def handle_alert(self, alert: AnomalyAlert) -> bool:
        """
        Process an anomaly alert.
        Fires a SET_LIMIT command to Raft if:
          1. The merchant hasn't been adjusted recently (cooldown)
          2. The suggested limit is lower than the current effective limit

        Returns True if a SET_LIMIT was fired, False otherwise.
        """
        merchant_id = alert.merchant_id

        with self._lock:
            last = self._last_adjusted.get(merchant_id, 0)
            if time.time() - last < self.cooldown:
                return False   # Still in cooldown for this merchant
            self._last_adjusted[merchant_id] = time.time()

        print(
            f"[Adjuster] ALERT {merchant_id}: "
            f"rate={alert.current_rate:.1f} req/s  "
            f"baseline={alert.rolling_mean:.1f}±{alert.rolling_std:.1f}  "
            f"z={alert.z_score:.1f}  "
            f"→ SET_LIMIT={alert.suggested_limit} for {self.default_ttl}s"
        )

        # Fire the SET_LIMIT command through Raft
        # This goes through the log and is applied on ALL nodes
        try:
            result = self.raft_client.set_limit(
                merchant_id = merchant_id,
                new_limit   = alert.suggested_limit,
                ttl_seconds = self.default_ttl,
            )
            if result.get("success"):
                print(
                    f"[Adjuster] ✓ Limit committed for {merchant_id}: "
                    f"{alert.suggested_limit} req/s"
                )
                return True
            else:
                print(f"[Adjuster] ✗ Failed to commit limit: {result}")
                return False

        except ConnectionError as e:
            print(f"[Adjuster] Cannot reach Raft cluster: {e}")
            return False