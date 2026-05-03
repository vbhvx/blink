Ratio = real V8 heap growth / Blink used_memory estimate (1.00 = exact; > 1 means Blink under-counts).

| Data | used_memory (estimate) | V8 heap growth | ratio |
|---|---:|---:|---:|
| 200k strings, 16 B key, 8 B value | 36.2 MB | 32.1 MB | 0.89 |
| 200k strings, 16 B key, 64 B value | 46.9 MB | 50.2 MB | 1.07 |
| 50k strings, 16 B key, 1 KB value | 57.5 MB | 58.2 MB | 1.01 |
| 100k strings with TTL, 64 B value | 27.3 MB | 27.4 MB | 1.00 |
| 2k lists x 100 elements of 16 B | 8.1 MB | 8.7 MB | 1.07 |
| 2k hashes x 100 fields (8 B / 16 B) | 14.2 MB | 13.5 MB | 0.95 |
