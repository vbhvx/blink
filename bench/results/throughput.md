Machine: Apple M5, 10 cores, 16 GB, darwin 27.0.0 arm64, Node 26.12.1. Load average (1 min) 2.2 before, 2.55 after (shared machine).

| Config | Command | Clients | Pipeline | ops/s | p50 ms | p99 ms | p99.9 ms |
|---|---|---:|---:|---:|---:|---:|---:|
| cache (no AOF) | SET | 1 | 1 | 54,960 | 0.017 | 0.032 | 0.083 |
| cache (no AOF) | SET | 10 | 1 | 186,826 | 0.046 | 0.107 | 0.231 |
| cache (no AOF) | SET | 50 | 1 | 194,132 | 0.272 | 0.414 | 0.641 |
| cache (no AOF) | SET | 100 | 1 | 180,353 | 0.461 | 0.994 | 1.696 |
| cache (no AOF) | SET | 200 | 1 | 173,200 | 0.982 | 2.133 | 3.463 |
| cache (no AOF) | SET | 50 | 16 | 1,099,266 | 0.751 | 1.152 | 3.026 |
| cache (no AOF) | GET | 1 | 1 | 57,198 | 0.017 | 0.026 | 0.061 |
| cache (no AOF) | GET | 10 | 1 | 177,670 | 0.048 | 0.106 | 0.211 |
| cache (no AOF) | GET | 50 | 1 | 196,504 | 0.265 | 0.413 | 0.615 |
| cache (no AOF) | GET | 100 | 1 | 184,580 | 0.447 | 0.963 | 1.641 |
| cache (no AOF) | GET | 200 | 1 | 180,855 | 0.958 | 2.043 | 2.785 |
| cache (no AOF) | GET | 50 | 16 | 1,487,506 | 0.572 | 0.799 | 1.252 |
| AOF appendfsync everysec | SET | 1 | 1 | 36,570 | 0.023 | 0.082 | 0.286 |
| AOF appendfsync everysec | SET | 50 | 1 | 177,743 | 0.296 | 0.520 | 1.383 |
| AOF appendfsync always | SET | 1 | 1 | 250 | 3.995 | 4.970 | 6.882 |
| AOF appendfsync always | SET | 50 | 1 | 6,432 | 7.902 | 10.331 | 10.987 |
