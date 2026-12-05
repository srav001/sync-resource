# Baseline Benchmarks (v3.0.0)

Simple reference numbers measured on **12 consecutive identical runs** in isolated Docker containers so future changes can be compared against one repeatable baseline.

## Test Configuration

- **Server container:** `node:24-slim`, `--cpus=1`, `--memory=1g`, `--memory-swap=1g`, `--ulimit nofile=262144:262144`
- **Load generator:** separate uncapped `node:24-slim` container over Docker bridge
- **Limits:** `maxPendingBytesPerConn: 64 KiB`, `maxGlobalPendingBytes: 128 MiB`, `heartbeatMs: 30_000`
- **Browser test:** real headless Chromium (4 tabs sharing 1 SSE connection via `navigator.locks`, `BroadcastChannel`, `IndexedDB`, and Solid 1.9 DOM)

## 12-Round Repeatable Server Baseline (1 vCPU / 1 GB RAM)

Every workload passed **12/12 rounds** with **0 post-disconnect router leaks** and **20/20 slow-reader evictions** per SSE round.

| Workload                          | Result (12/12)                       |                  Median RSS | Median Latency / Rate                                                  |
| --------------------------------- | ------------------------------------ | --------------------------: | ---------------------------------------------------------------------- |
| `NodeSseSink` (`40,000` TCP SSE)  | `15,279/15,279` frames               | `692.7 MB` (`16.6 KB/conn`) | `0.85 ms` p50 hot broadcast, `55.9 ms` HTTP write, `73.9 ms` heartbeat |
| `RawSseSink` (`80,000` TCP SSE)   | `19,679/19,679` frames               |  `426.3 MB` (`4.8 KB/conn`) | `17.5 ms` p50 hot broadcast, `32.2 ms` HTTP write                      |
| `1,000 × 50` Lens + Events        | `120k` deltas + `100k` events        |                  `135.4 MB` | `2.30 ms` p50 / `8.22 ms` p95 fan-out (`1` payload/class)              |
| Sustained `$append` (200 subs)    | `40,000` frames                      |                  `135.4 MB` | `0.14 ms` p50 / `0.25 ms` p95                                          |
| `2,000` WebSockets + `200` writes | `400,000` deltas + `10` revokes      |                  `154.8 MB` | `~200k` WS frames/s on 1 vCPU                                          |
| `1,000`-client Reconnect Herd     | `500` resumed + `500` snapshots      |                  `109.0 MB` | `267.2 ms` total                                                       |
| `250 × 4` Multi-Tab Coalescing    | `50,000` deliveries (`100` payloads) |                           — | `2.87 ms` p50 / `8.63 ms` p95 (`12,500` 3-tab frames)                  |

## Peak Ceiling & 100k Endurance Checks (1 vCPU / 1 GB RAM)

- **Peak SSE ceiling:** `NodeSseSink` reached `50,000` live SSE connections (`836.8 MB` RSS); `RawSseSink` reached **`100,000`** live SSE connections (`481.9 MB` RSS, `4.4 KB/conn`) before hitting the 1 GB cgroup v2 combined userspace + kernel TCP socket ceiling between 100k and 120k.
- **100k HTTP backend writes + 20k dup retries + 10k reads:** Promise `serve()` `10,619 writes/s` (`0.075 ms` p50, `35.7 MB` heap); Native Effect `serveEffect()` `6,279 writes/s` (`0.102 ms` p50, `36.5 MB` heap).
- **100k client optimistic mutations (5% rollbacks/rebases):** `5,966 ops/s`, `0` mismatches, `0` pending left.
- **100k Manager-Chat `$append` tokens (20 × 50 KB turns + Solid `useWindow`):** `42,153 tokens/s`, `0` list re-renders, `0` unwatched row re-renders, `1.82 µs/read` flattened body.
- **2,000 Solid mount/unmount cycles:** flat heap `6.52 → 6.34 MB` (`-0.14 MB`), `0` leaks.
- **Playwright Chromium (4 tabs):** `1` shared SSE connection, `10/10` focused toasts, `2,000` `$append` tokens in `154.4 ms` with `0` list DOM re-renders, clean leader-close failover, and cold IndexedDB reload restore.
