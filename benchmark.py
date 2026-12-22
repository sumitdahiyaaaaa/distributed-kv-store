"""Local durable write benchmark; includes filesystem sync but excludes HTTP."""
import argparse
import concurrent.futures
import statistics
import tempfile
import time
from pathlib import Path
from store import Store

def run(count, workers):
    with tempfile.TemporaryDirectory() as directory:
        store = Store(Path(directory)/"log")
        def put(i):
            start = time.perf_counter()
            store.write("put", str(i), {"value": i})
            return (time.perf_counter() - start)*1000
        start = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(workers) as pool:
            latency = list(pool.map(put, range(count)))
        elapsed = time.perf_counter() - start
        print(f"workers={workers} writes={count} throughput={count/elapsed:.1f}/s median={statistics.median(latency):.3f}ms p95={sorted(latency)[int(.95*(count-1))]:.3f}ms")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=500)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("count must be positive")
    for workers in (1, 4, 8):
        run(args.count, workers)
