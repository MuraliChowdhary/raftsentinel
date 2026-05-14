"""
raft/rpc_server.py

KEY FIX: Uses ThreadingHTTPServer instead of HTTPServer.
The single-threaded HTTPServer processes one request at a time.
In a Raft cluster, a leader sends AppendEntries to all followers
simultaneously. If any one of those requests is slow, the single-
threaded server queues all others — causing cascading timeouts and
the election storm we saw (terms climbing into the 700s).

ThreadingHTTPServer handles each request in its own thread.
"""

import json
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn
from raft.node import RaftNode


class ThreadingHTTPServer(ThreadingMixIn, HTTPServer):
    """Multi-threaded HTTP server — one thread per request."""
    daemon_threads = True   # threads die when the main process dies


class RaftHTTPHandler(BaseHTTPRequestHandler):
    node: RaftNode = None

    def log_message(self, format, *args):
        pass  # silence noisy access log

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
                self._json_response(handler(body))
            except Exception as e:
                self._error(500, str(e))
        else:
            self._error(404, f"unknown route: {self.path}")

    def _handle_request_vote(self, body):
        return RaftHTTPHandler.node.handle_request_vote(
            term=body["term"], candidate_id=body["candidate_id"],
            last_log_index=body["last_log_index"],
            last_log_term=body["last_log_term"],
        )

    def _handle_append_entries(self, body):
        return RaftHTTPHandler.node.handle_append_entries(
            term=body["term"], leader_id=body["leader_id"],
            prev_log_index=body["prev_log_index"],
            prev_log_term=body["prev_log_term"],
            entries=body["entries"], leader_commit=body["leader_commit"],
        )

    def _handle_batch_increment(self, body):
        result = RaftHTTPHandler.node.handle_batch_increment(
            increments=body["increments"]
        )
        if "error" in result and result["error"] == "not_leader":
            result["redirect"] = RaftHTTPHandler.node.leader_id
        return result

    def _handle_set_limit(self, body):
        return RaftHTTPHandler.node.handle_set_limit(
            merchant_id=body["merchant_id"],
            new_limit=body["new_limit"],
            ttl_seconds=body["ttl_seconds"],
        )

    def _handle_read_state(self, body):
        return RaftHTTPHandler.node.handle_read_state(
            merchant_ids=body.get("merchant_ids", [])
        )

    def _read_body(self):
        length = int(self.headers.get("Content-Length", 0))
        raw    = self.rfile.read(length)
        return json.loads(raw.decode("utf-8")) if raw else {}

    def _json_response(self, data, status=200):
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _error(self, code, message):
        self._json_response({"error": message}, status=code)


def start_server(node: RaftNode, host: str, port: int):
    RaftHTTPHandler.node = node
    server = ThreadingHTTPServer((host, port), RaftHTTPHandler)
    print(f"[{node.node_id}] RPC server listening on {host}:{port}")
    server.serve_forever()