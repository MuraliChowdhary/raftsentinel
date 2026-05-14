"""
raft/rpc_client.py

Thin HTTP wrapper used by RaftNode to talk to peer nodes.

KEY FIX: timeout=0.1 (100ms) — must be well under the election
timeout (150ms) so a slow peer response never causes an unnecessary
election on the waiting node.
"""

import json
import urllib.request
import urllib.error


class RaftClient:
    def __init__(self, peer_addr: str):
        self.peer_addr = peer_addr
        self.base_url  = f"http://{peer_addr}"

    def request_vote(self, term, candidate_id, last_log_index, last_log_term):
        return self._post("/rpc/request_vote", {
            "term": term, "candidate_id": candidate_id,
            "last_log_index": last_log_index, "last_log_term": last_log_term,
        })

    def append_entries(self, term, leader_id, prev_log_index,
                       prev_log_term, entries, leader_commit):
        return self._post("/rpc/append_entries", {
            "term": term, "leader_id": leader_id,
            "prev_log_index": prev_log_index, "prev_log_term": prev_log_term,
            "entries": entries, "leader_commit": leader_commit,
        })

    def batch_increment(self, increments):
        return self._post("/rpc/batch_increment", {"increments": increments})

    def set_limit(self, merchant_id, new_limit, ttl_seconds):
        return self._post("/rpc/set_limit", {
            "merchant_id": merchant_id,
            "new_limit": new_limit,
            "ttl_seconds": ttl_seconds,
        })

    def read_state(self, merchant_ids=None):
        return self._post("/rpc/read_state", {"merchant_ids": merchant_ids or []})

    def _post(self, path, payload):
        url  = self.base_url + path
        data = json.dumps(payload).encode("utf-8")
        req  = urllib.request.Request(
            url, data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            # 100ms timeout — must be under 150ms election timeout minimum
            with urllib.request.urlopen(req, timeout=0.1) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as e:
            raise ConnectionError(f"Cannot reach {self.peer_addr}: {e}")
        except Exception as e:
            raise ConnectionError(f"Error calling {url}: {e}")