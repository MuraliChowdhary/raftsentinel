"""
tests/test_election.py

Tests for Raft leader election.
Spins up real RaftNode instances in-process without networking.
"""

import time
import threading
import pytest
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from raft.node import RaftNode


def make_node(node_id, peers, data_dir="/tmp/raft_test"):
    os.makedirs(data_dir, exist_ok=True)
    return RaftNode(node_id, peers, data_dir=f"{data_dir}/{node_id}")


class TestElection:

    def test_single_node_becomes_leader(self):
        """A cluster of one node must elect itself leader."""
        node = make_node("s1", peers=[])
        time.sleep(0.4)   # wait for election timeout
        assert node.role == "leader", f"Expected leader, got {node.role}"

    def test_term_increments_on_election(self):
        """Term number must increase with each election."""
        node = make_node("s1_term", peers=[])
        initial_term = node.current_term
        time.sleep(0.4)
        assert node.current_term > initial_term

    def test_step_down_on_higher_term(self):
        """A leader must step down when it sees a message with a higher term."""
        node = make_node("s1_step", peers=[])
        time.sleep(0.4)
        assert node.role == "leader"

        # Simulate receiving a message with a higher term
        with node.lock:
            node._step_down(node.current_term + 5)

        assert node.role == "follower"
        assert node.current_term == node.current_term

    def test_voted_for_persists_within_term(self):
        """A node must not vote for two candidates in the same term."""
        node = make_node("s1_vote", peers=[])

        with node.lock:
            node.current_term = 3
            node.voted_for    = None
            node.role         = "follower"

        # First vote — should be granted
        r1 = node.handle_request_vote(
            term=3, candidate_id="s2",
            last_log_index=0, last_log_term=0
        )
        assert r1["vote_granted"] is True

        # Second vote in same term for different candidate — must be denied
        r2 = node.handle_request_vote(
            term=3, candidate_id="s3",
            last_log_index=0, last_log_term=0
        )
        assert r2["vote_granted"] is False

    def test_vote_denied_for_stale_log(self):
        """
        A node with a more up-to-date log must deny a vote
        to a candidate with a stale log.
        """
        node = make_node("s1_log", peers=[])
        # Give this node some log entries
        node.log.append(term=1, command='{"type":"INCREMENT","merchant_id":"m1","delta":1}')
        node.log.append(term=1, command='{"type":"INCREMENT","merchant_id":"m1","delta":1}')

        with node.lock:
            node.current_term = 2
            node.voted_for    = None
            node.role         = "follower"

        # Candidate has empty log (last_log_term=0, last_log_index=0) — stale
        result = node.handle_request_vote(
            term=2, candidate_id="s2",
            last_log_index=0, last_log_term=0
        )
        assert result["vote_granted"] is False, "Must not vote for candidate with stale log"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])