"""
tests/test_replication.py

Tests for log replication and state machine correctness.
"""

import pytest
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from raft.log import WriteAheadLog
from raft.state_machine import StateMachine
import json
import tempfile


class TestWriteAheadLog:

    def setup_method(self):
        self.tmpdir = tempfile.mkdtemp()
        self.log = WriteAheadLog("test_node", data_dir=self.tmpdir)

    def test_append_and_get(self):
        idx = self.log.append(term=1, command='{"type":"test"}')
        assert idx == 1
        entry = self.log.get(1)
        assert entry["index"] == 1
        assert entry["term"] == 1

    def test_last_index_and_term(self):
        assert self.log.last_index() == 0
        assert self.log.last_term() == 0
        self.log.append(1, "cmd1")
        self.log.append(2, "cmd2")
        assert self.log.last_index() == 2
        assert self.log.last_term() == 2

    def test_get_from(self):
        for i in range(5):
            self.log.append(term=1, command=f'{{"i":{i}}}')
        entries = self.log.get_from(3)
        assert len(entries) == 3
        assert entries[0]["index"] == 3

    def test_truncate(self):
        for i in range(5):
            self.log.append(term=1, command=f'{{"i":{i}}}')
        self.log.truncate_from(3)
        assert self.log.last_index() == 2

    def test_persistence_across_reload(self):
        self.log.append(1, '{"type":"persistent"}')
        # Reload from disk
        reloaded = WriteAheadLog("test_node", data_dir=self.tmpdir)
        assert reloaded.last_index() == 1
        assert reloaded.get(1)["term"] == 1


class TestStateMachine:

    def setup_method(self):
        self.sm = StateMachine()

    def test_increment(self):
        cmd = json.dumps({
            "type": "INCREMENT",
            "merchant_id": "m_123",
            "delta": 10,
        })
        result = self.sm.apply(cmd)
        assert result["new_count"] == 10
        assert result["status"] == "OK"

    def test_increment_blocks_at_limit(self):
        # Hit the default limit of 100
        cmd = json.dumps({
            "type": "INCREMENT",
            "merchant_id": "m_456",
            "delta": 101,
        })
        result = self.sm.apply(cmd)
        assert result["status"] == "BLOCKED"
        assert self.sm.is_blocked("m_456")

    def test_set_limit_lowers_threshold(self):
        cmd_limit = json.dumps({
            "type": "SET_LIMIT",
            "merchant_id": "m_789",
            "limit": 40,
            "ttl_seconds": 60,
        })
        self.sm.apply(cmd_limit)
        assert self.sm.get_limit("m_789") == 40

    def test_set_limit_blocks_immediately_if_over(self):
        # First push count to 60
        self.sm.apply(json.dumps({
            "type": "INCREMENT", "merchant_id": "m_ai", "delta": 60
        }))
        assert not self.sm.is_blocked("m_ai")   # under default limit 100

        # Now AI tightens the limit to 40
        self.sm.apply(json.dumps({
            "type": "SET_LIMIT", "merchant_id": "m_ai",
            "limit": 40, "ttl_seconds": 60
        }))
        # Count is 60, new limit is 40 → should be blocked
        assert self.sm.is_blocked("m_ai")

    def test_multiple_merchants_independent(self):
        self.sm.apply(json.dumps({
            "type": "INCREMENT", "merchant_id": "m_a", "delta": 50
        }))
        self.sm.apply(json.dumps({
            "type": "INCREMENT", "merchant_id": "m_b", "delta": 30
        }))
        assert self.sm.get_count("m_a") == 50
        assert self.sm.get_count("m_b") == 30
        assert not self.sm.is_blocked("m_a")
        assert not self.sm.is_blocked("m_b")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])