"""
raft/rpc_client.py

Thin wrapper around gRPC stubs.
Used by RaftNode to talk to peer nodes.

NOTE: We simulate gRPC here using plain dicts + HTTP for simplicity.
In production, replace the _call method with real gRPC stub calls
generated from proto/raft.proto using `python -m grpc_tools.protoc`.
"""

import json
import urllib.request
import urllib.error


class RaftClient:
    """
    Sends RPC calls to a single peer node.
    peer_addr format: "host:port"  e.g. "localhost:50052"
    """

    def __init__(self, peer_addr: str):
        self.peer_addr = peer_addr
        self.base_url  = f"http://{peer_addr}"

    # ── ELECTION ────────────────────────────────────────────────

    def request_vote(self, term: int, candidate_id: str,
                     last_log_index: int, last_log_term: int) -> dict:
        return self._post("/rpc/request_vote", {
            "term":           term,
            "candidate_id":   candidate_id,
            "last_log_index": last_log_index,
            "last_log_term":  last_log_term,
        })

    # ── LOG REPLICATION ─────────────────────────────────────────

    def append_entries(self, term: int, leader_id: str,
                       prev_log_index: int, prev_log_term: int,
                       entries: list[dict], leader_commit: int) -> dict:
        return self._post("/rpc/append_entries", {
            "term":           term,
            "leader_id":      leader_id,
            "prev_log_index": prev_log_index,
            "prev_log_term":  prev_log_term,
            "entries":        entries,
            "leader_commit":  leader_commit,
        })

    # ── CLIENT OPERATIONS ────────────────────────────────────────

    def batch_increment(self, increments: dict[str, int]) -> dict:
        return self._post("/rpc/batch_increment", {
            "increments": increments,
        })

    def set_limit(self, merchant_id: str,
                  new_limit: int, ttl_seconds: int) -> dict:
        return self._post("/rpc/set_limit", {
            "merchant_id": merchant_id,
            "new_limit":   new_limit,
            "ttl_seconds": ttl_seconds,
        })

    def read_state(self, merchant_ids: list[str] = None) -> dict:
        return self._post("/rpc/read_state", {
            "merchant_ids": merchant_ids or [],
        })

    # ── TRANSPORT ────────────────────────────────────────────────

    def _post(self, path: str, payload: dict) -> dict:
        url  = self.base_url + path
        data = json.dumps(payload).encode("utf-8")
        req  = urllib.request.Request(
            url,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=0.5) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as e:
            raise ConnectionError(f"[RaftClient] Cannot reach {self.peer_addr}: {e}")
        except Exception as e:
            raise ConnectionError(f"[RaftClient] Error calling {url}: {e}")