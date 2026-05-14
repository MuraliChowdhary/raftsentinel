"""
raft/node.py

The core Raft node.
Handles:
  - Leader election (RequestVote)
  - Heartbeats
  - Log replication (AppendEntries)
  - Commit advancement
  - Applying committed entries to the state machine

One instance of RaftNode runs per server process.
The gRPC server (rpc_server.py) calls into this node when messages arrive.
The gRPC client (rpc_client.py) is used to send messages to peers.
"""

import json
import threading
import random
import time
from raft.log import WriteAheadLog
from raft.state_machine import StateMachine


# ── TIMING CONSTANTS (all in seconds) ───────────────────────────
ELECTION_TIMEOUT_MIN  = 0.500   # 500ms
ELECTION_TIMEOUT_MAX  = 1.000   # 1000ms
HEARTBEAT_INTERVAL    = 0.150   # 150ms (must be << election timeout)


class RaftNode:
    def __init__(self, node_id: str, peers: list[str], data_dir: str = "./data"):
        """
        node_id  — unique string like "node_1"
        peers    — list of peer gRPC addresses e.g. ["localhost:50052", "localhost:50053"]
        """
        self.node_id = node_id
        self.peers   = peers

        # ── Persistent state (must survive restarts) ──
        self.current_term = 0
        self.voted_for    = None   # node_id we voted for in current term
        self.log          = WriteAheadLog(node_id, data_dir)

        # ── Volatile state ──
        self.role         = "follower"   # follower | candidate | leader
        self.leader_id    = None
        self.commit_index = 0    # highest log index known to be committed
        self.last_applied = 0    # highest log index applied to state machine

        # ── Leader-only volatile state (reinitialised on each election win) ──
        # next_index[peer]  = next log index to send to that peer
        # match_index[peer] = highest index known to be replicated on that peer
        self.next_index  = {}
        self.match_index = {}

        # ── Election state ──
        self.votes_received  = set()
        self.election_timeout = random.uniform(
            ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX
        )
        self.last_heartbeat_time = time.time()

        # ── State machine ──
        self.state_machine = StateMachine()

        # ── Pending client callbacks ──
        # When the leader appends an entry, it stores a threading.Event here.
        # Once the entry is committed, the event is set and the gRPC handler
        # can return the result to the client.
        # { log_index: {"event": Event, "result": dict} }
        self._pending: dict[int, dict] = {}
        self._pending_lock = threading.Lock()

        # ── Main lock (guards all mutable state above) ──
        self.lock = threading.Lock()

        # ── Start background threads ──
        threading.Thread(target=self._election_timer_loop, daemon=True).start()

        print(f"[{self.node_id}] Started. Peers: {self.peers}")

    # ═══════════════════════════════════════════════════════════
    # LEADER ELECTION
    # ═══════════════════════════════════════════════════════════

    def _election_timer_loop(self):
        """
        Runs forever. Checks every 10ms whether the election
        timeout has passed without a heartbeat from the leader.
        If so, starts an election.
        """
        while True:
            time.sleep(0.010)
            with self.lock:
                if self.role == "leader":
                    continue
                elapsed = time.time() - self.last_heartbeat_time
                if elapsed >= self.election_timeout:
                    self._start_election()

    def _start_election(self):
        """Must be called with self.lock held."""
        self.role         = "candidate"
        self.current_term += 1
        self.voted_for    = self.node_id
        self.votes_received = {self.node_id}
        self.last_heartbeat_time = time.time()
        self.election_timeout = random.uniform(
            ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX
        )

        term           = self.current_term
        last_log_index = self.log.last_index()
        last_log_term  = self.log.last_term()

        print(
            f"[{self.node_id}] ── Election ── Term {term} "
            f"(last_log={last_log_index}/{last_log_term})"
        )

        for peer in self.peers:
            threading.Thread(
                target=self._send_vote_request,
                args=(peer, term, last_log_index, last_log_term),
                daemon=True,
            ).start()

        # In a single-node cluster, self-vote is already a majority
        threading.Thread(target=self._check_self_majority, daemon=True).start()

    def _send_vote_request(self, peer, term, last_log_index, last_log_term):
        from raft.rpc_client import RaftClient
        try:
            client   = RaftClient(peer)
            response = client.request_vote(
                term, self.node_id, last_log_index, last_log_term
            )
            self._handle_vote_response(peer, term, response)
        except Exception as e:
            pass  # Peer unreachable — no vote counted

    def _handle_vote_response(self, peer, original_term, response):
        with self.lock:
            if response["term"] > self.current_term:
                self._step_down(response["term"])
                return

            # Ignore stale responses from old elections
            if self.role != "candidate" or self.current_term != original_term:
                return

            if response["vote_granted"]:
                self.votes_received.add(peer)

            # Check majority (include self-vote already in votes_received)
            majority = (len(self.peers) + 1) // 2 + 1
            if len(self.votes_received) >= majority:
                self._become_leader()

    def _check_self_majority(self):
        """Called after starting election — in a 1-node cluster self-vote is majority."""
        with self.lock:
            if self.role != "candidate":
                return
            majority = (len(self.peers) + 1) // 2 + 1
            if len(self.votes_received) >= majority:
                self._become_leader()

    def _become_leader(self):
        """Must be called with self.lock held."""
        self.role      = "leader"
        self.leader_id = self.node_id

        # Initialise leader tracking state for all peers
        next_idx = self.log.last_index() + 1
        for peer in self.peers:
            self.next_index[peer]  = next_idx
            self.match_index[peer] = 0

        print(f"[{self.node_id}] ★ Became LEADER for Term {self.current_term}")

        # Start sending heartbeats immediately
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

    def _step_down(self, new_term):
        """Must be called with self.lock held."""
        print(
            f"[{self.node_id}] Stepping down. "
            f"Term {self.current_term} → {new_term}"
        )
        self.role         = "follower"
        self.current_term = new_term
        self.voted_for    = None
        self.last_heartbeat_time = time.time()

    # ═══════════════════════════════════════════════════════════
    # HEARTBEAT + LOG REPLICATION
    # ═══════════════════════════════════════════════════════════

    def _heartbeat_loop(self):
        """Sends AppendEntries to all peers every HEARTBEAT_INTERVAL."""
        while True:
            time.sleep(HEARTBEAT_INTERVAL)
            with self.lock:
                if self.role != "leader":
                    return
            for peer in self.peers:
                threading.Thread(
                    target=self._replicate_to_peer,
                    args=(peer,),
                    daemon=True,
                ).start()

    def _replicate_to_peer(self, peer: str):
        from raft.rpc_client import RaftClient
        with self.lock:
            if self.role != "leader":
                return
            next_idx   = self.next_index.get(peer, 1)
            prev_index = next_idx - 1
            prev_term  = self.log.term_at(prev_index) if prev_index > 0 else 0
            entries    = self.log.get_from(next_idx)
            term       = self.current_term
            commit     = self.commit_index

        try:
            client   = RaftClient(peer)
            response = client.append_entries(
                term, self.node_id,
                prev_index, prev_term,
                entries, commit
            )
            self._handle_append_response(peer, next_idx, entries, term, response)
        except Exception:
            pass  # Peer unreachable — will retry on next heartbeat

    def _handle_append_response(self, peer, next_idx, entries, term, response):
        with self.lock:
            if response["term"] > self.current_term:
                self._step_down(response["term"])
                return

            if self.role != "leader":
                return

            if response["success"]:
                match = response["match_index"]
                self.match_index[peer] = max(self.match_index.get(peer, 0), match)
                self.next_index[peer]  = match + 1
                self._try_advance_commit()
            else:
                # Decrement and retry — follower had a conflict
                self.next_index[peer] = max(1, self.next_index.get(peer, 1) - 1)

    def _try_advance_commit(self):
        """
        Check if any log index beyond commit_index is now replicated
        on a majority of nodes. If so, advance commit_index and apply.
        Must be called with self.lock held.
        """
        last = self.log.last_index()
        # Walk backwards from the end looking for a committable index
        for n in range(last, self.commit_index, -1):
            entry = self.log.get(n)
            if entry is None:
                continue
            # Safety rule: only commit entries from the CURRENT term
            if entry["term"] != self.current_term:
                continue
            # Count nodes that have this entry
            replicated_on = 1 + sum(
                1 for m in self.match_index.values() if m >= n
            )
            majority = len(self.peers) // 2 + 1
            if replicated_on >= majority:
                self.commit_index = n
                self._apply_up_to_commit()
                break

    def _apply_up_to_commit(self):
        """
        Apply all committed but not-yet-applied entries to the state machine.
        Must be called with self.lock held.
        """
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry  = self.log.get(self.last_applied)
            result = self.state_machine.apply(entry["command"])

            # Notify any waiting client handler
            with self._pending_lock:
                pending = self._pending.get(self.last_applied)
                if pending:
                    pending["result"] = result
                    pending["event"].set()

    # ═══════════════════════════════════════════════════════════
    # INCOMING RPC HANDLERS
    # (called by rpc_server.py when messages arrive from peers)
    # ═══════════════════════════════════════════════════════════

    def handle_request_vote(self, term, candidate_id,
                            last_log_index, last_log_term) -> dict:
        with self.lock:
            if term > self.current_term:
                self._step_down(term)

            if term < self.current_term:
                return {"term": self.current_term, "vote_granted": False}

            already_voted = (
                self.voted_for is not None
                and self.voted_for != candidate_id
            )
            if already_voted:
                return {"term": self.current_term, "vote_granted": False}

            # Log up-to-date check (§5.4.1)
            my_last_term  = self.log.last_term()
            my_last_index = self.log.last_index()
            log_ok = (
                last_log_term > my_last_term
                or (last_log_term == my_last_term
                    and last_log_index >= my_last_index)
            )
            if not log_ok:
                return {"term": self.current_term, "vote_granted": False}

            self.voted_for = candidate_id
            self.last_heartbeat_time = time.time()
            print(f"[{self.node_id}] Voted for {candidate_id} in Term {term}")
            return {"term": self.current_term, "vote_granted": True}

    def handle_append_entries(self, term, leader_id,
                              prev_log_index, prev_log_term,
                              entries, leader_commit) -> dict:
        with self.lock:
            if term < self.current_term:
                return {"term": self.current_term, "success": False, "match_index": 0}

            # Valid leader message — reset our election timer
            self.last_heartbeat_time = time.time()
            self.leader_id = leader_id

            if term > self.current_term:
                self._step_down(term)
            elif self.role == "candidate":
                # Another node won the election for this term
                self.role = "follower"

            # ── Log consistency check ──
            if prev_log_index > 0:
                if self.log.last_index() < prev_log_index:
                    # We're missing entries before prev_log_index
                    return {
                        "term": self.current_term,
                        "success": False,
                        "match_index": 0,
                    }
                try:
                    our_term = self.log.term_at(prev_log_index)
                except IndexError:
                    our_term = -1

                if our_term != prev_log_term:
                    # Conflict — delete from prev_log_index onwards
                    self.log.truncate_from(prev_log_index)
                    return {
                        "term": self.current_term,
                        "success": False,
                        "match_index": 0,
                    }

            # ── Append new entries ──
            for entry in entries:
                idx = entry["index"]
                if idx <= self.log.last_index():
                    # Overwrite conflict at this position
                    self.log.truncate_from(idx)
                self.log.append(entry["term"], entry["command"])

            # ── Advance commit index ──
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, self.log.last_index())
                self._apply_up_to_commit()

            return {
                "term":        self.current_term,
                "success":     True,
                "match_index": self.log.last_index(),
            }

    # ═══════════════════════════════════════════════════════════
    # CLIENT-FACING OPERATIONS
    # (called by rpc_server.py when gateways or AI engine send requests)
    # ═══════════════════════════════════════════════════════════

    def handle_batch_increment(self, increments: dict[str, int]) -> dict:
        """
        Called by a gateway with a batched increment.
        Only the leader processes this; followers redirect.

        Returns: { new_counts, limits, blocked }
        """
        with self.lock:
            if self.role != "leader":
                return {"error": "not_leader", "leader_id": self.leader_id}

        # Build one command per merchant in the batch
        # and append all of them to the log at once
        events_and_indices = []

        with self.lock:
            for merchant_id, delta in increments.items():
                command = json.dumps({
                    "type":        "INCREMENT",
                    "merchant_id": merchant_id,
                    "delta":       delta,
                })
                idx   = self.log.append(self.current_term, command)
                event = threading.Event()
                with self._pending_lock:
                    self._pending[idx] = {"event": event, "result": None}
                events_and_indices.append((idx, event, merchant_id))

        # Trigger immediate replication (don't wait for heartbeat)
        for peer in self.peers:
            threading.Thread(
                target=self._replicate_to_peer,
                args=(peer,),
                daemon=True,
            ).start()

        # Wait for all entries to be committed (with timeout)
        results = {}
        blocked = []
        limits  = {}

        for idx, event, merchant_id in events_and_indices:
            committed = event.wait(timeout=2.0)   # 2s timeout
            with self._pending_lock:
                pending = self._pending.pop(idx, None)

            if not committed or pending is None:
                results[merchant_id] = -1
                continue

            result = pending["result"]
            results[merchant_id]  = result.get("new_count", -1)
            limits[merchant_id]   = result.get("limit", 100)
            if result.get("status") == "BLOCKED":
                blocked.append(merchant_id)

        return {
            "new_counts": results,
            "limits":     limits,
            "blocked":    blocked,
        }

    def handle_set_limit(self, merchant_id: str,
                         new_limit: int, ttl_seconds: int) -> dict:
        """Called by the AI engine to update a merchant's rate limit."""
        with self.lock:
            if self.role != "leader":
                return {"success": False, "message": "not_leader"}

        command = json.dumps({
            "type":        "SET_LIMIT",
            "merchant_id": merchant_id,
            "limit":       new_limit,
            "ttl_seconds": ttl_seconds,
        })

        event = None
        with self.lock:
            idx   = self.log.append(self.current_term, command)
            event = threading.Event()
            with self._pending_lock:
                self._pending[idx] = {"event": event, "result": None}

        # Trigger replication
        for peer in self.peers:
            threading.Thread(
                target=self._replicate_to_peer,
                args=(peer,), daemon=True
            ).start()

        committed = event.wait(timeout=2.0)
        return {
            "success": committed,
            "message": "ok" if committed else "timeout",
        }

    def handle_read_state(self, merchant_ids: list[str]) -> dict:
        """
        Linearizable read — only the leader serves reads.
        Returns current counts and limits.
        """
        with self.lock:
            if self.role != "leader":
                return {"error": "not_leader"}

        counts = self.state_machine.get_all_counts()
        limits = self.state_machine.get_all_limits()

        if merchant_ids:
            counts = {m: counts.get(m, 0) for m in merchant_ids}
            limits = {m: limits.get(m, 100) for m in merchant_ids}

        return {"counts": counts, "limits": limits}

    # ═══════════════════════════════════════════════════════════
    # STATUS
    # ═══════════════════════════════════════════════════════════

    def status(self) -> dict:
        with self.lock:
            return {
                "node_id":      self.node_id,
                "role":         self.role,
                "term":         self.current_term,
                "leader_id":    self.leader_id,
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "log_length":   self.log.last_index(),
            }