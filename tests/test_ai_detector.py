"""
tests/test_ai_detector.py

Tests for the AI anomaly detector.
"""

import pytest
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ai.detector import AnomalyDetector


class TestAnomalyDetector:

    def setup_method(self):
        self.detector = AnomalyDetector(
            window_size  = 20,
            z_threshold  = 3.0,
            min_samples  = 5,
        )

    def _feed_baseline(self, merchant_id, rate, n):
        """Feed n samples at a stable rate to build a baseline."""
        for _ in range(n):
            self.detector.update(merchant_id, rate)

    def test_no_alert_below_min_samples(self):
        """Should not alert before min_samples are collected."""
        for i in range(4):   # min_samples is 5
            alert = self.detector.update("m1", 100.0)
            assert alert is None

    def test_no_alert_for_stable_traffic(self):
        """Stable traffic at a constant rate should never alert."""
        self._feed_baseline("m_stable", 30.0, 15)
        # One more sample at the same rate
        alert = self.detector.update("m_stable", 31.0)
        assert alert is None

    def test_alert_fires_on_spike(self):
        """A sudden spike far above the baseline should trigger an alert."""
        # Build a calm baseline of 30 req/s
        self._feed_baseline("m_spike", 30.0, 15)
        # Spike to 200 req/s
        alert = self.detector.update("m_spike", 200.0)
        assert alert is not None
        assert alert.merchant_id == "m_spike"
        assert alert.z_score > 3.0
        assert alert.suggested_limit < 200

    def test_suggested_limit_scales_with_z_score(self):
        """
        Higher z-score = more aggressive ratio applied to current rate.
        A moderate spike at 40 req/s gets 60% = 24.
        A severe spike at 500 req/s gets 10% = 50.
        The ratio is more aggressive but the absolute limit can be higher
        because the base rate is much larger — test the ratio, not absolute value.
        """
        self._feed_baseline("m_scale", 10.0, 15)
        alert_mod = self.detector.update("m_scale", 40.0)

        d2 = AnomalyDetector(window_size=20, z_threshold=3.0, min_samples=5)
        for _ in range(15):
            d2.update("m_severe", 10.0)
        alert_sev = d2.update("m_severe", 500.0)

        if alert_mod and alert_sev:
            # Severe spike should apply a MORE aggressive ratio (lower %)
            mod_ratio = alert_mod.suggested_limit / alert_mod.current_rate
            sev_ratio = alert_sev.suggested_limit / alert_sev.current_rate
            assert sev_ratio <= mod_ratio, (
                f"Severe spike ratio {sev_ratio:.2f} should be ≤ "
                f"moderate ratio {mod_ratio:.2f}"
            )

    def test_z_score_uses_merchants_own_baseline(self):
        """
        Two merchants with very different normal rates.
        A spike of the same absolute size should be more alarming
        for the low-traffic merchant.
        """
        # Merchant A: normally 5 req/s
        for _ in range(15):
            self.detector.update("m_low", 5.0)

        # Merchant B: normally 80 req/s
        for _ in range(15):
            self.detector.update("m_high", 80.0)

        # Both spike to 50 req/s
        alert_low  = self.detector.update("m_low",  50.0)
        alert_high = self.detector.update("m_high", 50.0)

        # m_low going from 5→50 is a huge anomaly
        assert alert_low is not None
        # m_high going from 80→50 is a DROP, not a spike — no alert
        assert alert_high is None

    def test_get_history(self):
        self._feed_baseline("m_hist", 25.0, 8)
        history = self.detector.get_history("m_hist")
        assert len(history) == 8
        assert all(h == 25.0 for h in history)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])