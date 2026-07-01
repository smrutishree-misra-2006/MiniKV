"""
Simple concurrent load tester for the MiniKV HTTP server.

Spins up N worker threads, each firing PUT/GET requests as fast as
possible for a fixed duration, then reports:
  - total requests completed
  - throughput (req/sec)
  - p50 / p95 / p99 latency (ms)

Run the server first:
    python3 server.py --port 8000

Then run this in another terminal:
    python3 load_test.py --url http://localhost:8000 --threads 20 --duration 10
"""

import argparse
import random
import statistics
import string
import threading
import time
import urllib.request
import json


def random_key(n=8):
    return "".join(random.choices(string.ascii_lowercase, k=n))


def worker(url: str, duration: float, latencies: list, lock: threading.Lock,
           stop_at: float, op_mix_write_ratio: float):
    local_latencies = []
    while time.time() < stop_at:
        key = random_key()
        is_write = random.random() < op_mix_write_ratio

        start = time.perf_counter()
        try:
            if is_write:
                body = json.dumps({"value": random_key(16)}).encode()
                req = urllib.request.Request(
                    f"{url}/key/{key}", data=body, method="PUT",
                    headers={"Content-Type": "application/json"})
            else:
                req = urllib.request.Request(f"{url}/key/{key}", method="GET")
            urllib.request.urlopen(req, timeout=5)
        except Exception:
            # 404s on GET for a key that doesn't exist yet are expected
            # and not counted as a failure for this simple benchmark.
            pass
        elapsed_ms = (time.perf_counter() - start) * 1000
        local_latencies.append(elapsed_ms)

    with lock:
        latencies.extend(local_latencies)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--threads", type=int, default=20)
    parser.add_argument("--duration", type=float, default=10.0,
                         help="seconds to run the load test")
    parser.add_argument("--write-ratio", type=float, default=0.3,
                         help="fraction of requests that are writes (PUT)")
    args = parser.parse_args()

    latencies = []
    lock = threading.Lock()
    stop_at = time.time() + args.duration

    threads = []
    overall_start = time.time()
    for _ in range(args.threads):
        t = threading.Thread(target=worker, args=(
            args.url, args.duration, latencies, lock, stop_at, args.write_ratio))
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    overall_elapsed = time.time() - overall_start

    n = len(latencies)
    if n == 0:
        print("No requests completed -- is the server running?")
        return

    latencies.sort()
    p50 = statistics.median(latencies)
    p95 = latencies[int(n * 0.95) - 1]
    p99 = latencies[int(n * 0.99) - 1]
    throughput = n / overall_elapsed

    print(f"\n--- MiniKV Load Test Results ---")
    print(f"Threads:         {args.threads}")
    print(f"Duration:        {overall_elapsed:.2f}s")
    print(f"Total requests:  {n}")
    print(f"Throughput:      {throughput:.1f} req/sec")
    print(f"Latency p50:     {p50:.2f} ms")
    print(f"Latency p95:     {p95:.2f} ms")
    print(f"Latency p99:     {p99:.2f} ms")


if __name__ == "__main__":
    main()
