"""
raft/rpc_server.py

HTTP server that receives RPC calls from peers and gateways,
then delegates to the RaftNode instance.

Routes:
  POST /rpc/request_vote     ← from peers during election
  POST /rpc/append_entries   ← from leader (heartbeat + replication)
  POST /rpc/batch_increment  ← from gateways
  POST /rpc/set_limit        ← from AI engine
  POST /rpc/read_state       ← from gateways / AI engine
  GET  /status               ← health check
"""

import json
from http.server import HTTPServer, BaseHTTPRequestHandler
from raft.node import RaftNode


class RaftHTTPHandler(BaseHTTPRequestHandler):
    """
    One handler instance per request.
    self.server.raft_node is the shared RaftNode for this process.
    """

    node: RaftNode = None  # set by start_server()

    def log_message(self, format, *args):
        # Silence the default HTTP access log (very noisy in a Raft cluster)
        pass

    # ── ROUTING ─────────────────────────────────────────────────

    def do_GET(self):
        if self.path == "/status":
            self._json_response(RaftHTTPHandler.node.status())
        else:
            self._error(404, "not found")

    def do_POST(self):
        body = self._read_body()

        routes = {
            "/rpc/request_vote":    self._handle_request_vote,
            "/rpc/append_entries":  self._handle_append_entries,
            "/rpc/batch_increment": self._handle_batch_increment,
            "/rpc/set_limit":       self._handle_set_limit,
            "/rpc/read_state":      self._handle_read_state,
        }

        handler = routes.get(self.path)
        if handler:
            try:
                result = handler(body)
                self._json_response(result)
            except Exception as e:
                self._error(500, str(e))
        else:
            self._error(404, f"unknown route: {self.path}")

    # ── RPC HANDLERS ────────────────────────────────────────────

    def _handle_request_vote(self, body: dict) -> dict:
        return RaftHTTPHandler.node.handle_request_vote(
            term           = body["term"],
            candidate_id   = body["candidate_id"],
            last_log_index = body["last_log_index"],
            last_log_term  = body["last_log_term"],
        )

    def _handle_append_entries(self, body: dict) -> dict:
        return RaftHTTPHandler.node.handle_append_entries(
            term           = body["term"],
            leader_id      = body["leader_id"],
            prev_log_index = body["prev_log_index"],
            prev_log_term  = body["prev_log_term"],
            entries        = body["entries"],
            leader_commit  = body["leader_commit"],
        )

    def _handle_batch_increment(self, body: dict) -> dict:
        result = RaftHTTPHandler.node.handle_batch_increment(
            increments=body["increments"]
        )
        # If this node is not the leader, tell the gateway where to go
        if "error" in result and result["error"] == "not_leader":
            result["redirect"] = RaftHTTPHandler.node.leader_id
        return result

    def _handle_set_limit(self, body: dict) -> dict:
        return RaftHTTPHandler.node.handle_set_limit(
            merchant_id = body["merchant_id"],
            new_limit   = body["new_limit"],
            ttl_seconds = body["ttl_seconds"],
        )

    def _handle_read_state(self, body: dict) -> dict:
        return RaftHTTPHandler.node.handle_read_state(
            merchant_ids=body.get("merchant_ids", [])
        )

    # ── HELPERS ─────────────────────────────────────────────────

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        raw    = self.rfile.read(length)
        return json.loads(raw.decode("utf-8")) if raw else {}

    def _json_response(self, data: dict, status: int = 200):
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _error(self, code: int, message: str):
        self._json_response({"error": message}, status=code)


def start_server(node: RaftNode, host: str, port: int):
    """
    Start the HTTP RPC server for this Raft node.
    Blocks forever (run in a thread or as main).
    """
    RaftHTTPHandler.node = node
    server = HTTPServer((host, port), RaftHTTPHandler)
    print(f"[{node.node_id}] RPC server listening on {host}:{port}")
    server.serve_forever()