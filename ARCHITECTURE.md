# Architecture — Async Proxy Harvester

## 1. Pipeline Overview

`proxy_harvester.py` separates candidate ingestion from network validation using an asynchronous Producer–Consumer model backed by `asyncio.Queue`:

```text
[56 Public APIs & HTML Feeds]
        │  (Bounded Semaphore: --scrape-concurrency)
        ▼
  parse_source_payload() ──► IPv4/Port & RFC-5737/Private Filter
        │
        ▼  (In-memory Set Deduplication)
  asyncio.Queue[(proto, ip:port)]
        │
        ├──► Validator Worker 0 ──┐
        ├──► Validator Worker 1 ──┼──► HTTP/HTTPS (aiohttp native proxy)
        └──► Validator Worker N ──┘    SOCKS4/SOCKS5 (aiohttp-socks ProxyConnector)
                                        │
                                        ▼
                               verify_judge_body()
                                        │
                         ┌──────────────┴──────────────┐
                         ▼                             ▼
             RealTimeProxyWriter            In-Memory Latency Records
         (valid.txt & valid_*.txt)       (min / p50 / p95 / p99 + JSON)
```

## 2. Protocol & Judge Strategy

- **HTTP / HTTPS Proxies:** Validated via `aiohttp.ClientSession.get(..., proxy="http://ip:port")` using a shared `TCPConnector(limit=0, force_close=True)` so plaintext HTTP proxies are not forced through `CONNECT` tunnels unnecessarily.
- **SOCKS4 / SOCKS5 Proxies:** Validated via `aiohttp_socks.ProxyConnector.from_url(...)` with strict connect (`min(timeout * 0.65, 5.0)`) and read timeouts.
- **Judge Rotation & Anti-Hijack Verification:** Workers rotate across CDN-backed judges (`detectportal.firefox.com`, `msftconnecttest.com`, `icanhazip.com`, `ident.me`, `api.ipify.org`) to minimize per-judge rate limiting, and reject responses larger than 512 bytes or missing expected body signatures.

## 3. Windows Event Loop Stability

Under high-concurrency Windows `ProactorEventLoop` runs (`120–200` concurrent sockets), dropped/reset proxy sockets frequently trigger benign `WinError 10054` / `WinError 121` transport callbacks. `silence_proactor_errors` filters these known socket teardown exceptions cleanly without suppressing real bugs.

## 4. Early-Stop Coordination (`--target-valid`)

When `--target-valid N` is reached, `validator_worker` triggers `stop_event.set()`. A dedicated `stop_watcher` task cancels any remaining API fetchers and idle workers immediately, avoiding multi-second stalls waiting on slow upstream feeds.
