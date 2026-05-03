Hit rate (%), 1,000,000 requests over 100,000 keys, cache-aside, maxmemory 2,500,000 bytes (~10330 keys). s = maxmemory-samples.

| Workload | blink LRU s=1 | blink LRU s=3 | blink LRU s=5 | blink LRU s=10 | exact LRU | blink LFU s=5 | exact LFU | blink random | optimal (Belady) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| zipf 0.9 | 56.77 | 60.38 | 60.62 | 60.76 | 60.81 | 65.84 | 68.83 | 56.77 | 76.84 |
| zipf 0.9 + scans | 41.49 | 44.58 | 44.84 | 44.93 | 44.98 | 51.55 | 54.64 | 41.49 | 61.31 |
| shifting hotspot | 55.18 | 58.92 | 59.21 | 59.34 | 59.39 | 54.48 | 51.61 | 55.18 | 73.78 |
