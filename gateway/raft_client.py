"""
gateway/raft_client.py

The gateway's connection to the Raft cluster.
Tracks the current leader address and handles redirects.

If a gateway sends a write to a follower, the follower
responds with {"error": "not_leader", "redirect": "node_2"}.
This client automatically updates its leader cache.
"""

import json
import urllib.request
import urllib.error
import threading


class GatewayRaftClient:
    def __init__(self, cluster_nodes: list[str]):
        """
        cluster_nodes: list of all Raft node addresses
          e.g. ["localhost:50051", "localhost:50052", "localhost:50053"]
        """
        self.cluster_nodes = cluster_nodes
        self._leader_addr  = cluster_nodes[0]   # start with a guess
        self._lock         = threading.Lock()

    # ── PUBLIC API ──────────────────────────────────────────────

    def batch_increment(self, increments: dict[str, int]) -> dict:
        return self._post_to_leader("/rpc/batch_increment", {
            "increments": increments,
        })

    def set_limit(self, merchant_id: str,
                  new_limit: int, ttl_seconds: int) -> dict:
        return self._post_to_leader("/rpc/set_limit", {
            "merchant_id": merchant_id,
            "new_limit":   new_limit,
            "ttl_seconds": ttl_seconds,
        })

    def read_state(self, merchant_ids: list[str] = None) -> dict:
        return self._post_to_leader("/rpc/read_state", {
            "merchant_ids": merchant_ids or [],
        })

    def update_leader(self, new_leader_id: str):
        """
        Called when a node tells us to redirect.
        new_leader_id is the node_id string — we map it to an address.
        In production this comes from a service registry or DNS.
        For now we search our known nodes.
        """
        with self._lock:
            for addr in self.cluster_nodes:
                # Simple heuristic: node_id embedded in hostname/port
                if new_leader_id in addr:
                    self._leader_addr = addr
                    print(f"[GW RaftClient] Leader updated to {addr}")
                    return
            # Fallback: try all nodes on next request
            print(f"[GW RaftClient] Unknown leader id: {new_leader_id}")

    # ── TRANSPORT ────────────────────────────────────────────────

    def _post_to_leader(self, path: str, payload: dict) -> dict:
        """
        Try the current leader. If it fails, try all other nodes
        (one of them will redirect us to the real leader).
        """
        with self._lock:
            leader = self._leader_addr

        try:
            return self._post(leader, path, payload)
        except ConnectionError:
            pass

        # Leader unreachable — try the rest of the cluster
        for addr in self.cluster_nodes:
            if addr == leader:
                continue
            try:
                result = self._post(addr, path, payload)
                # If this node knows the leader, cache it
                if "leader_id" in result:
                    self.update_leader(result["leader_id"])
                return result
            except ConnectionError:
                continue

        raise ConnectionError("All Raft nodes unreachable")

    def _post(self, addr: str, path: str, payload: dict) -> dict:
        url  = f"http://{addr}{path}"
        data = json.dumps(payload).encode("utf-8")
        req  = urllib.request.Request(
            url,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=1.0) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as e:
            raise ConnectionError(f"Cannot reach {addr}: {e}")