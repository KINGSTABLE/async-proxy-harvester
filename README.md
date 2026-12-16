# Async Proxy Harvester & Validator

> [!IMPORTANT]
> **Educational & Authorized Security Testing Only:** This project is provided strictly for **educational networking research, asynchronous I/O benchmarking, and authorized infrastructure testing**. Never route unauthorized traffic or violate third-party Terms of Service.

A streaming **Producer–Consumer** asynchronous proxy harvester and validator written in Python (`asyncio`, `aiohttp`, `aiohttp-socks`). It concurrently polls **56 unique non-GitHub public proxy APIs & HTML feeds**, deduplicates candidates on the fly, verifies live reachability and body integrity against CDN judges (`HTTP`, `HTTPS`, `SOCKS4`, `SOCKS5`), exports structured JSON latency telemetry (`p50`/`p95`/`p99`), and flushes verified proxies to disk in real time.

![Concurrency Scaling Benchmark](assets/benchmark_throughput.svg)

---

## Live Telemetry & Protocol Breakdown

![Live Protocol & Latency Distribution](assets/live_protocol_distribution.svg)

### Measured Benchmark Summary (Reproducible via `benchmarks/run_benchmark.py`)

| Run Configuration | Scraped Unique | Checked | Valid Found | Throughput | Elapsed | p50 Latency | p95 Latency |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `40 workers` (`--target-valid 40`, 6.0s timeout) | 6,114 | 395 | 40 | **10.9 checks/s** | 36.1s | 1,450 ms | 3,664 ms |
| `120 workers` (`--target-valid 40`, 6.0s timeout) | 6,111 | 612 | 40 | **28.4 checks/s** | 21.5s | 1,731 ms | 5,260 ms |
| `200 workers` (`--target-valid 40`, 6.0s timeout) | 6,111 | 302 | 40 | **36.3 checks/s** | **8.3s** | 1,785 ms | 2,815 ms |
| `160 workers` (`--target-valid 100`, 6.5s timeout) | 6,111 | 2,224 | 100 | **39.7 checks/s** | 56.0s | 1,490 ms | 5,161 ms |

*(Raw JSON metrics from these runs are stored in [`benchmarks/results/`](benchmarks/results/benchmark_summary.json).)*

---

## Key Engineering Highlights

- **Streaming Producer–Consumer Pipeline:** Validation workers begin checking proxies milliseconds after the first API responds—no waiting for all 56 feeds to finish polling.
- **Zero-Hang Early Cancellation (`--target-valid`):** Uses an `asyncio.Event` stop watcher to cleanly cancel the producer and worker tasks the moment the target valid count is reached (8.3s total at 200 workers).
- **Captive-Portal & Hijack Rejection:** Judge responses are strictly verified against expected plain-text payloads (`detectportal.firefox.com`, `msftconnecttest.com`, IP-echo endpoints) and length bounds (`<= 512` bytes), rejecting ISP redirects and HTML login walls.
- **Real-Time Disk Flush + Latency Sorting:** Writes valid proxies immediately to `valid.txt` and per-protocol files (`valid_http.txt`, `valid_https.txt`, `valid_socks4.txt`, `valid_socks5.txt`), then sorts fastest-first upon completion.
- **Structured Observability (`--metrics-json`):** Exports per-source yield, protocol counts, throughput (`checks/sec`), and `min`/`p50`/`p95`/`p99` validation latencies.

---

## Quick Start

### 1. Prerequisites
- Python **3.10+** (tested on Python 3.12)

### 2. Installation
```bash
git clone https://github.com/KINGSTABLE/async-proxy-harvester.git
cd async-proxy-harvester
pip install -r requirements.txt
```

### 3. Usage
**Recommended steady run (120 workers, 8s timeout, protocol-prefixed output):**
```bash
python proxy_harvester.py --with-protocol -v
```

**Fast target-capped run with telemetry export:**
```bash
python proxy_harvester.py --check-concurrency 200 --check-timeout 6.0 --target-valid 50 --with-protocol --metrics-json run_metrics.json
```

**Filter specific protocols only:**
```bash
python proxy_harvester.py --protocols socks5,https --with-protocol
```

---

## Testing & Reproducing Benchmarks

Run the unit test suite:
```bash
pytest -v
```

Re-run the live concurrency benchmarks and regenerate the `assets/` charts:
```bash
python benchmarks/run_benchmark.py
```

---

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for pipeline diagrams, parser specifications, Windows IOCP socket-noise handling, and concurrency trade-offs.

---

## Disclaimer

This software is intended **strictly for educational purposes and authorized network testing**. Do not use harvested public proxies for unauthorized access, scraping protected targets, or violating any service's Terms of Service. The author assumes no liability for misuse.
