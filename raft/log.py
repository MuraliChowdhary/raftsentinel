"""
raft/log.py

Write-Ahead Log for a single Raft node.

In production this would use RocksDB for durable appends.
Here we use a JSON file so you can open it and read exactly
what got written — great for debugging and demos.

Every log entry is:
  { "index": int, "term": int, "command": str }

The command is a JSON string like:
  '{"type": "INCREMENT", "merchant_id": "m_123", "delta": 34}'
  '{"type": "SET_LIMIT",  "merchant_id": "m_123", "limit": 40, "ttl": 120}'
"""

import json
import os
import threading


class WriteAheadLog:
    def __init__(self, node_id: str, data_dir: str = "./data"):
        self.node_id  = node_id
        self.path     = os.path.join(data_dir, f"{node_id}_log.json")
        self.lock     = threading.Lock()
        self._entries = []  # in-memory list — source of truth at runtime

        os.makedirs(data_dir, exist_ok=True)
        self._load_from_disk()

    # ── PUBLIC API ──────────────────────────────────────────────

    def append(self, term: int, command: str) -> int:
        """
        Append a new entry to the log.
        Returns the index of the newly appended entry (1-based).
        """
        with self.lock:
            index = len(self._entries) + 1
            entry = {"index": index, "term": term, "command": command}
            self._entries.append(entry)
            self._persist()
            return index

    def get(self, index: int) -> dict | None:
        """Get entry at 1-based index. Returns None if out of range."""
        with self.lock:
            if index < 1 or index > len(self._entries):
                return None
            return self._entries[index - 1]

    def get_from(self, start_index: int) -> list[dict]:
        """
        Get all entries from start_index onwards (inclusive, 1-based).
        Used by the leader to send missing entries to a follower.
        """
        with self.lock:
            if start_index < 1:
                return list(self._entries)
            return list(self._entries[start_index - 1:])

    def last_index(self) -> int:
        """Returns the index of the last entry, or 0 if the log is empty."""
        with self.lock:
            return len(self._entries)

    def last_term(self) -> int:
        """Returns the term of the last entry, or 0 if the log is empty."""
        with self.lock:
            if not self._entries:
                return 0
            return self._entries[-1]["term"]

    def term_at(self, index: int) -> int:
        """
        Returns the term of the entry at 1-based index.
        Returns 0 if the index is 0 (before log start).
        Raises IndexError if index > last_index.
        """
        if index == 0:
            return 0
        with self.lock:
            if index > len(self._entries):
                raise IndexError(
                    f"Log does not have entry at index {index}. "
                    f"Last index is {len(self._entries)}."
                )
            return self._entries[index - 1]["term"]

    def truncate_from(self, index: int):
        """
        Delete all entries from index onwards (inclusive, 1-based).
        Called when a follower detects a conflict and must overwrite its tail.
        """
        with self.lock:
            if index < 1:
                self._entries = []
            else:
                self._entries = self._entries[:index - 1]
            self._persist()

    def length(self) -> int:
        with self.lock:
            return len(self._entries)

    def all_entries(self) -> list[dict]:
        with self.lock:
            return list(self._entries)

    # ── PERSISTENCE ─────────────────────────────────────────────

    def _persist(self):
        """Write the entire log to disk. Called inside lock."""
        tmp_path = self.path + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(self._entries, f, indent=2)
        # Atomic rename so a crash mid-write doesn't corrupt the file
        os.replace(tmp_path, self.path)

    def _load_from_disk(self):
        """Load log from disk on startup (crash recovery)."""
        if not os.path.exists(self.path):
            self._entries = []
            return
        with open(self.path, "r") as f:
            try:
                self._entries = json.load(f)
            except json.JSONDecodeError:
                # Corrupted file — start fresh (in production: alert + restore from snapshot)
                print(f"[WAL:{self.node_id}] Corrupted log file. Starting fresh.")
                self._entries = []

    # ── DEBUG ────────────────────────────────────────────────────

    def dump(self):
        """Print the log in a readable format. Useful during demos."""
        with self.lock:
            print(f"\n── WAL dump for {self.node_id} ──")
            for e in self._entries:
                cmd = json.loads(e["command"])
                print(f"  [{e['index']:3d}] term={e['term']}  {cmd}")
            print(f"── {len(self._entries)} entries total ──\n")