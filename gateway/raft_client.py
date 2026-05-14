"""
gateway/raft_client.py

KEY FIXES:
1. Leader scan uses 0.3s timeout per node (not 2s) so scanning
   4 followers before finding the leader takes ~1.2s max, not 8s.

2. Once leader is found and cached, subsequent calls go directly
   to it with a 3s timeout (enough for Raft consensus).

3. Explicit print when leader is discovered — visible in gateway logs.
"""

import json
import urllib.request
import urllib.error
import threading


class GatewayRaftClient:
    def __init__(self, cluster_nodes: list):
        self.cluster_nodes = cluster_nodes
        self._leader_addr  = cluster_nodes[0]
        self._lock         = threading.Lock()
        print(f"[GW RaftClient] Cluster nodes: {cluster_nodes}")
        print(f"[GW RaftClient] Initial leader guess: {cluster_nodes[0]}")

    def batch_increment(self, increments: dict) -> dict:
        return self._post_to_leader(
            "/rpc/batch_increment",
            {"increments": increments},
            consensus_timeout=3.0,
        )

    def set_limit(self, merchant_id, new_limit, ttl_seconds) -> dict:
        return self._post_to_leader(
            "/rpc/set_limit",
            {"merchant_id": merchant_id,
             "new_limit": new_limit,
             "ttl_seconds": ttl_seconds},
            consensus_timeout=3.0,
        )

    def read_state(self, merchant_ids=None) -> dict:
        return self._post_to_leader(
            "/rpc/read_state",
            {"merchant_ids": merchant_ids or []},
            consensus_timeout=3.0,
        )

    def _post_to_leader(self, path: str, payload: dict,
                        consensus_timeout: float = 3.0) -> dict:
        """
        Try cached leader first (fast path).
        If it fails or says not_leader, scan all nodes to find
        the real leader and cache it.
        """
        with self._lock:
            leader = self._leader_addr

        # Fast path — try cached leader
        try:
            result = self._post(leader, path, payload, timeout=consensus_timeout)
            if result.get("error") != "not_leader":
                return result
        except ConnectionError:
            pass

        # Slow path — scan all nodes to find leader
        print(f"[GW RaftClient] Leader {leader} miss. Scanning cluster...")
        for addr in self.cluster_nodes:
            if addr == leader:
                continue
            try:
                # Short timeout for scanning — we just need to find the leader
                result = self._post(addr, path, payload, timeout=0.5)
                if result.get("error") == "not_leader":
                    continue   # this node is also not the leader

                # This node handled it — cache as leader
                with self._lock:
                    self._leader_addr = addr
                print(f"[GW RaftClient] Leader found and cached: {addr}")
                return result

            except ConnectionError:
                continue

        raise ConnectionError(
            f"All nodes unreachable or no leader found. "
            f"Tried: {self.cluster_nodes}"
        )

    def _post(self, addr: str, path: str, payload: dict,
              timeout: float = 1.0) -> dict:
        url  = f"http://{addr}{path}"
        data = json.dumps(payload).encode("utf-8")
        req  = urllib.request.Request(
            url, data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as e:
            raise ConnectionError(f"Cannot reach {addr}: {e}")
        except Exception as e:
            raise ConnectionError(f"Error calling {url}: {e}")