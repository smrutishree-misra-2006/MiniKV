"""
ShardedKV: wraps multiple MiniKV instances ("shards") so that
operations on different keys can proceed in parallel instead of
contending on one global lock.

Key -> shard mapping is done via hashing, so load is spread roughly
evenly across shards as long as keys are reasonably random.
"""

import hashlib
import os
from typing import Any, Optional

from kv_store import MiniKV


class ShardedKV:
    def __init__(self, num_shards: int = 8, capacity_per_shard: int = 1000,
                 data_dir: str = "./minikv_data"):
        self.num_shards = num_shards
        self.shards = []
        for i in range(num_shards):
            shard_dir = os.path.join(data_dir, f"shard_{i}")
            self.shards.append(MiniKV(capacity=capacity_per_shard, data_dir=shard_dir))

    def _shard_for(self, key: str) -> MiniKV:
        # Stable hash (hashlib, not Python's built-in hash()) so shard
        # assignment is consistent across process restarts.
        h = int(hashlib.md5(key.encode()).hexdigest(), 16)
        return self.shards[h % self.num_shards]

    def get(self, key: str) -> Optional[Any]:
        return self._shard_for(key).get(key)

    def put(self, key: str, value: Any) -> None:
        self._shard_for(key).put(key, value)

    def delete(self, key: str) -> bool:
        return self._shard_for(key).delete(key)

    def snapshot_all(self) -> None:
        for shard in self.shards:
            shard.snapshot()

    def close(self) -> None:
        for shard in self.shards:
            shard.close()

    def total_keys(self) -> int:
        return sum(len(s) for s in self.shards)
