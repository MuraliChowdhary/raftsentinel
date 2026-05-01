"""
ai/detector.py

Z-score based anomaly detector.

For each merchant it maintains a rolling window of observed
request rates. Every time a new sample arrives, it computes
the z-score of that sample against the rolling baseline.

A z-score > threshold means the merchant's traffic is statistically
anomalous compared to their own history — not compared to a fixed limit.

This is the key insight:
  A merchant who normally sends 10 req/s at 60 req/s is MORE suspicious
  than a merchant who normally sends 80 req/s at 85 req/s —
  even though the absolute numbers say otherwise.
"""

import numpy as np
from collections import deque
from dataclasses import dataclass


@dataclass
class AnomalyAlert:
    merchant_id:   str
    current_rate:  float
    rolling_mean:  float
    rolling_std:   float
    z_score:       float
    suggested_limit: int


class AnomalyDetector:
    def __init__(
        self,
        window_size:   int   = 60,     # number of samples to keep (60 × 5s = 5 min)
        z_threshold:   float = 3.0,    # z-score above which we alert
        min_samples:   int   = 10,     # minimum samples before we start alerting
    ):
        self.window_size  = window_size
        self.z_threshold  = z_threshold
        self.min_samples  = min_samples

        # { merchant_id: deque of float (rate samples) }
        self._history: dict[str, deque] = {}

    def update(self, merchant_id: str, current_rate: float) -> AnomalyAlert | None:
        """
        Feed a new rate sample for a merchant.
        Returns an AnomalyAlert if the sample is anomalous, else None.

        current_rate: requests per second observed in the last sample window
        """
        if merchant_id not in self._history:
            self._history[merchant_id] = deque(maxlen=self.window_size)

        history = self._history[merchant_id]
        history.append(current_rate)

        # Not enough data to establish a baseline yet
        if len(history) < self.min_samples:
            return None

        # Compute baseline from all samples EXCEPT the latest
        baseline = np.array(list(history)[:-1], dtype=float)
        mean     = float(np.mean(baseline))
        std      = float(np.std(baseline))

        # Avoid division by zero for very stable merchants
        if std < 0.5:
            std = 0.5

        z_score = (current_rate - mean) / std

        if z_score <= self.z_threshold:
            return None

        # Compute a suggested new limit
        suggested_limit = self._suggest_limit(current_rate, z_score)

        alert = AnomalyAlert(
            merchant_id    = merchant_id,
            current_rate   = current_rate,
            rolling_mean   = mean,
            rolling_std    = std,
            z_score        = z_score,
            suggested_limit = suggested_limit,
        )

        return alert

    def _suggest_limit(self, current_rate: float, z_score: float) -> int:
        """
        Calculate a new conservative limit based on how anomalous the spike is.

        z-score 3–10:   Moderate anomaly → allow 60% of current rate
        z-score 10–20:  Strong anomaly   → allow 30% of current rate
        z-score 20+:    Severe anomaly   → allow 10% of current rate (likely attack)
        """
        if z_score < 10:
            ratio = 0.60
        elif z_score < 20:
            ratio = 0.30
        else:
            ratio = 0.10

        suggested = max(int(current_rate * ratio), 5)
        return suggested

    def get_history(self, merchant_id: str) -> list[float]:
        """Return the raw sample history for a merchant. Useful for dashboards."""
        if merchant_id not in self._history:
            return []
        return list(self._history[merchant_id])

    def merchant_baseline(self, merchant_id: str) -> dict:
        """Return the baseline stats for a merchant."""
        history = self.get_history(merchant_id)
        if len(history) < 2:
            return {"mean": 0, "std": 0, "samples": len(history)}
        arr = np.array(history[:-1], dtype=float)
        return {
            "mean":    round(float(np.mean(arr)), 2),
            "std":     round(float(np.std(arr)), 2),
            "samples": len(history),
            "latest":  history[-1],
        }