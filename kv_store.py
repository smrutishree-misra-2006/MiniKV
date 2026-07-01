"""
MiniKV: An in-memory key-value store with LRU eviction and
write-ahead-log (WAL) based persistence.

Core ideas demonstrated (good interview talking points):
  - O(1) get/put/delete via dict + doubly linked list (classic LRU)
  - Crash recovery via an append-only WAL, replayed on startup
  - Periodic snapshotting to bound WAL replay time
  - Thread-safety via a single global lock (simple, correct baseline
    you can later replace with sharded locks for higher throughput)

Run this file directly to see a demo.
"""

import json
import os
import threading
import time
from collections import OrderedDict
from typing import Any, Optional


class WriteAheadLog:
    """Append-only log of mutations. Replayed on startup to recover state."""

    def __init__(self, path: str):
        self.path = path
        self._file = open(self.path, "a", buffering=1)  # line-buffered

    def append(self, op: str, key: str, value: Any = None) -> None:
        record = {"op": op, "key": key, "value": value, "ts": time.time()}
        self._file.write(json.dumps(record) + "\n")
        self._file.flush()
        os.fsync(self._file.fileno())  # durability: survive process crash

    def replay(self):
        """Yield (op, key, value) tuples in the order they were written."""
        if not os.path.exists(self.path):
            return
        with open(self.path, "r") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                yield rec["op"], rec["key"], rec.get("value")

    def clear(self):
        self._file.close()
        open(self.path, "w").close()
        self._file = open(self.path, "a", buffering=1)

    def close(self):
        self._file.close()


class MiniKV:
    """
    LRU-evicting key-value store with WAL persistence.

    capacity: max number of keys held in memory before eviction kicks in.
    data_dir: directory used for the WAL and snapshot files.
    """

    def __init__(self, capacity: int = 1000, data_dir: str = "./minikv_data"):
        self.capacity = capacity
        os.makedirs(data_dir, exist_ok=True)
        self.snapshot_path = os.path.join(data_dir, "snapshot.json")
        self.wal_path = os.path.join(data_dir, "wal.log")

        self._lock = threading.Lock()
        # OrderedDict gives us O(1) get/put + O(1) "move to end" for LRU order
        self._store: "OrderedDict[str, Any]" = OrderedDict()

        self.wal = WriteAheadLog(self.wal_path)
        self._recover()

    # ---------- recovery ----------

    def _recover(self):
        """Load snapshot (if any), then replay WAL entries written after it."""
        if os.path.exists(self.snapshot_path):
            with open(self.snapshot_path, "r") as f:
                snap = json.load(f)
                self._store = OrderedDict(snap)

        for op, key, value in self.wal.replay():
            if op == "PUT":
                self._store[key] = value
                self._store.move_to_end(key)
            elif op == "DELETE":
                self._store.pop(key, None)
        self._enforce_capacity_locked()

    # ---------- core API ----------

    def get(self, key: str) -> Optional[Any]:
        with self._lock:
            if key not in self._store:
                return None
            self._store.move_to_end(key)  # mark as most recently used
            return self._store[key]

    def put(self, key: str, value: Any) -> None:
        with self._lock:
            self.wal.append("PUT", key, value)
            self._store[key] = value
            self._store.move_to_end(key)
            self._enforce_capacity_locked()

    def delete(self, key: str) -> bool:
        with self._lock:
            if key not in self._store:
                return False
            self.wal.append("DELETE", key)
            del self._store[key]
            return True

    def __len__(self):
        with self._lock:
            return len(self._store)

    # ---------- eviction ----------

    def _enforce_capacity_locked(self):
        """Caller must hold self._lock. Evicts least-recently-used entries."""
        while len(self._store) > self.capacity:
            evicted_key, _ = self._store.popitem(last=False)  # pop LRU (front)
            # Eviction doesn't need a WAL entry: it's not a logical deletion
            # the client asked for, and snapshot+WAL replay will naturally
            # only restore up to `capacity` most-recently-used keys.

    # ---------- persistence maintenance ----------

    def snapshot(self) -> None:
        """
        Write current state to disk and truncate the WAL.
        Run this periodically (e.g. every N writes or every T seconds)
        so that WAL replay on restart stays bounded.
        """
        with self._lock:
            tmp_path = self.snapshot_path + ".tmp"
            with open(tmp_path, "w") as f:
                json.dump(list(self._store.items()), f)
            os.replace(tmp_path, self.snapshot_path)  # atomic on POSIX
            self.wal.clear()

    def close(self):
        self.wal.close()


if __name__ == "__main__":
    import shutil

    demo_dir = "./minikv_demo"
    shutil.rmtree(demo_dir, ignore_errors=True)

    print("--- Fresh store, capacity=3 ---")
    kv = MiniKV(capacity=3, data_dir=demo_dir)
    kv.put("a", 1)
    kv.put("b", 2)
    kv.put("c", 3)
    print("after a,b,c:", list(kv._store.items()))

    kv.get("a")          # touch 'a' -> now most recently used
    kv.put("d", 4)        # should evict 'b' (least recently used)
    print("after touching a, adding d:", list(kv._store.items()))

    kv.snapshot()
    kv.close()

    print("\n--- Simulating restart (new process re-opens same data_dir) ---")
    kv2 = MiniKV(capacity=3, data_dir=demo_dir)
    print("recovered state:", list(kv2._store.items()))
    assert kv2.get("b") is None      # confirm 'b' really was evicted
    assert kv2.get("a") == 1
    print("recovery verified correctly evicted 'b' and kept a, c, d.")
    kv2.close()
