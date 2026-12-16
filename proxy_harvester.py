#!/usr/bin/env python3
"""
Real-Time Async Proxy Harvester & Validator (Non-GitHub API Edition)
- 56 unique non-GitHub public proxy APIs & live proxy feeds (HTTP, HTTPS, SOCKS4, SOCKS5)
- Streaming Producer-Consumer architecture: starts validating immediately as APIs respond
- Controlled concurrency & realistic timeouts so proxies aren't dropped by router saturation
- Uses native aiohttp proxy handling for HTTP/HTTPS and aiohttp-socks for SOCKS4/SOCKS5
- Updates valid.txt (and per-protocol files) in real time with immediate disk flush
"""

import argparse
import asyncio
import datetime
import ipaddress
import json
import os
import re
import sys
import time
from typing import Dict, List, Optional, Set, TextIO, Tuple

import aiohttp
from aiohttp_socks import ProxyConnector


def build_unique_api_sources() -> List[Tuple[str, str, str]]:
    """
    Build 56 unique, non-GitHub proxy API & live website endpoints.
    Format: (protocol, source_type, url)
    source_type: "text" | "json_geonode" | "json_generic" | "json_checkerproxy" | "html_table" | "mixed_text"
    """
    today_str = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
    yesterday_str = (
        datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=1)
    ).strftime("%Y-%m-%d")

    raw_sources: List[Tuple[str, str, str]] = [
        # --- ProxyScrape v4 / v3 / v2 Public APIs (10) ---
        ("http", "text", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http&proxy_format=ipport&format=text&timeout=10000"),
        ("https", "text", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http&ssl=yes&proxy_format=ipport&format=text&timeout=10000"),
        ("socks4", "text", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks4&proxy_format=ipport&format=text&timeout=10000"),
        ("socks5", "text", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5&proxy_format=ipport&format=text&timeout=10000"),
        ("mixed", "mixed_text", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&proxy_format=protocolipport&format=text&anonymity=elite&timeout=10000"),
        ("http", "text", "https://api.proxyscrape.com/v3/free-proxy-list/get?request=displayproxies&protocol=http&proxy_format=ipport&format=text"),
        ("socks4", "text", "https://api.proxyscrape.com/v3/free-proxy-list/get?request=displayproxies&protocol=socks4&proxy_format=ipport&format=text"),
        ("socks5", "text", "https://api.proxyscrape.com/v3/free-proxy-list/get?request=displayproxies&protocol=socks5&proxy_format=ipport&format=text"),
        ("http", "text", "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=10000&country=all&ssl=all&anonymity=all"),
        ("socks5", "text", "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=socks5&timeout=10000&country=all"),

        # --- Geonode Public JSON APIs (7) ---
        ("http", "json_geonode", "https://proxylist.geonode.com/api/proxy-list?protocols=http&limit=500&page=1&sort_by=lastChecked&sort_type=desc"),
        ("http", "json_geonode", "https://proxylist.geonode.com/api/proxy-list?protocols=http&limit=500&page=2&sort_by=lastChecked&sort_type=desc"),
        ("https", "json_geonode", "https://proxylist.geonode.com/api/proxy-list?protocols=https&limit=500&page=1&sort_by=lastChecked&sort_type=desc"),
        ("socks4", "json_geonode", "https://proxylist.geonode.com/api/proxy-list?protocols=socks4&limit=500&page=1&sort_by=lastChecked&sort_type=desc"),
        ("socks4", "json_geonode", "https://proxylist.geonode.com/api/proxy-list?protocols=socks4&limit=500&page=2&sort_by=lastChecked&sort_type=desc"),
        ("socks5", "json_geonode", "https://proxylist.geonode.com/api/proxy-list?protocols=socks5&limit=500&page=1&sort_by=lastChecked&sort_type=desc"),
        ("socks5", "json_geonode", "https://proxylist.geonode.com/api/proxy-list?protocols=socks5&limit=500&page=2&sort_by=lastChecked&sort_type=desc"),

        # --- ProxyTee Live Static APIs (5) ---
        ("mixed", "json_generic", "https://app.proxytee.com/static/free-proxies.json"),
        ("http", "text", "https://app.proxytee.com/static/free-proxies/http.txt"),
        ("https", "text", "https://app.proxytee.com/static/free-proxies/https.txt"),
        ("socks4", "text", "https://app.proxytee.com/static/free-proxies/socks4.txt"),
        ("socks5", "text", "https://app.proxytee.com/static/free-proxies/socks5.txt"),

        # --- Proxy-List.download REST APIs (6) ---
        ("http", "text", "https://www.proxy-list.download/api/v1/get?type=http"),
        ("http", "text", "https://www.proxy-list.download/api/v1/get?type=http&anon=elite"),
        ("http", "text", "https://www.proxy-list.download/api/v1/get?type=http&anon=anonymous"),
        ("https", "text", "https://www.proxy-list.download/api/v1/get?type=https"),
        ("socks4", "text", "https://www.proxy-list.download/api/v1/get?type=socks4"),
        ("socks5", "text", "https://www.proxy-list.download/api/v1/get?type=socks5"),

        # --- OpenProxyList APIs (3) ---
        ("http", "text", "https://api.openproxylist.xyz/http.txt"),
        ("socks4", "text", "https://api.openproxylist.xyz/socks4.txt"),
        ("socks5", "text", "https://api.openproxylist.xyz/socks5.txt"),

        # --- ProxyScan Public APIs (4) ---
        ("http", "text", "https://www.proxyscan.io/api/proxy?format=txt&type=http&limit=20"),
        ("https", "text", "https://www.proxyscan.io/api/proxy?format=txt&type=https&limit=20"),
        ("socks4", "text", "https://www.proxyscan.io/api/proxy?format=txt&type=socks4&limit=20"),
        ("socks5", "text", "https://www.proxyscan.io/api/proxy?format=txt&type=socks5&limit=20"),

        # --- PubProxy Public APIs (3) ---
        ("http", "text", "http://pubproxy.com/api/proxy?limit=5&format=txt&type=http"),
        ("socks4", "text", "http://pubproxy.com/api/proxy?limit=5&format=txt&type=socks4"),
        ("socks5", "text", "http://pubproxy.com/api/proxy?limit=5&format=txt&type=socks5"),

        # --- ProxySpace Direct Feeds (4) ---
        ("http", "text", "https://proxyspace.pro/http.txt"),
        ("https", "text", "https://proxyspace.pro/https.txt"),
        ("socks4", "text", "https://proxyspace.pro/socks4.txt"),
        ("socks5", "text", "https://proxyspace.pro/socks5.txt"),

        # --- CheckerProxy Live Daily Archive APIs (2) ---
        ("mixed", "json_checkerproxy", f"https://checkerproxy.net/api/archive/{today_str}"),
        ("mixed", "json_checkerproxy", f"https://checkerproxy.net/api/archive/{yesterday_str}"),

        # --- Spys.me, Multiproxy, Rootjazz, OpenProxy.space (5) ---
        ("http", "text", "https://spys.me/proxy.txt"),
        ("socks5", "text", "https://spys.me/socks.txt"),
        ("http", "text", "https://multiproxy.org/txt_all/proxy.txt"),
        ("http", "text", "https://rootjazz.com/proxies/proxies.txt"),
        ("http", "text", "https://openproxy.space/list/http"),

        # --- Live HTML Table Proxy Sites (7) ---
        ("http", "html_table", "https://free-proxy-list.net/"),
        ("http", "html_table", "https://free-proxy-list.net/uk-proxy.html"),
        ("http", "html_table", "https://free-proxy-list.net/anonymous-proxy.html"),
        ("http", "html_table", "https://www.us-proxy.org/"),
        ("https", "html_table", "https://www.sslproxies.org/"),
        ("socks4", "html_table", "https://www.socks-proxy.net/"),
        ("mixed", "html_table", "https://proxywing.com/free-proxy-list"),
    ]

    # Enforce strict uniqueness & zero GitHub links
    unique_sources: List[Tuple[str, str, str]] = []
    seen_urls: Set[str] = set()
    for proto, stype, url in raw_sources:
        low = url.lower()
        if "github" in low or "jsdelivr.net/gh/" in low:
            continue
        if url not in seen_urls:
            seen_urls.add(url)
            unique_sources.append((proto, stype, url))

    return unique_sources


# Fast, globally distributed CDN connectivity judges (resistant to proxy rate-limiting)
# Format: (url, expected_substring_or_None_for_ip_check)
HTTP_JUDGES: List[Tuple[str, Optional[str]]] = [
    ("http://detectportal.firefox.com/success.txt", "success"),
    ("http://www.msftconnecttest.com/connecttest.txt", "Microsoft Connect Test"),
    ("http://icanhazip.com", None),
    ("http://ident.me", None),
]

HTTPS_JUDGES: List[Tuple[str, Optional[str]]] = [
    ("https://detectportal.firefox.com/success.txt", "success"),
    ("https://icanhazip.com", None),
    ("https://api.ipify.org?format=text", None),
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

RE_PROTO_IP_PORT = re.compile(
    r"\b(https?|socks4|socks5)://(\d{1,3}(?:\.\d{1,3}){3}):(\d{2,5})\b",
    re.IGNORECASE,
)
RE_IP_PORT = re.compile(r"\b(\d{1,3}(?:\.\d{1,3}){3}):(\d{2,5})\b")
RE_HTML_ROW = re.compile(
    r"<tr[^>]*>\s*<td[^>]*>(\d{1,3}(?:\.\d{1,3}){3})</td>\s*<td[^>]*>(\d{2,5})</td>",
    re.IGNORECASE,
)
RE_ANY_IP = re.compile(r"\b(\d{1,3}(?:\.\d{1,3}){3})\b")


def silence_proactor_errors(loop: asyncio.AbstractEventLoop, context: dict) -> None:
    """Suppress benign Windows IOCP socket reset warnings during mass proxy checks."""
    exc = context.get("exception")
    if isinstance(exc, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError)):
        return
    msg = str(context.get("message", ""))
    if "WinError 10054" in msg or "WinError 121" in msg or "_ProactorBasePipeTransport" in msg:
        return
    loop.default_exception_handler(context)


def is_valid_ip_port(ip: str, port_str: str) -> bool:
    """Validate public IPv4 address and TCP port range."""
    try:
        ip_obj = ipaddress.IPv4Address(ip)
        if ip_obj.is_private or ip_obj.is_loopback or ip_obj.is_reserved or ip_obj.is_multicast:
            return False
        port = int(port_str)
        return 1 <= port <= 65535
    except ValueError:
        return False


def parse_source_payload(text: str, proto: str, source_type: str) -> List[Tuple[str, str]]:
    """Extract (protocol, ip:port) entries from API JSON, HTML tables, or plain text."""
    found: List[Tuple[str, str]] = []

    if source_type == "json_geonode":
        try:
            payload = json.loads(text)
            for item in payload.get("data", []):
                ip = str(item.get("ip", ""))
                port = str(item.get("port", ""))
                protocols = item.get("protocols") or [proto]
                if is_valid_ip_port(ip, port):
                    for p in protocols:
                        p_low = str(p).lower()
                        if p_low in ("http", "https", "socks4", "socks5"):
                            found.append((p_low, f"{ip}:{port}"))
        except Exception:
            pass
        return found

    if source_type == "json_checkerproxy":
        try:
            items = json.loads(text)
            if isinstance(items, list):
                type_map = {1: "http", 2: "https", 4: "socks5"}
                for item in items:
                    addr = str(item.get("addr", ""))
                    if ":" not in addr:
                        continue
                    ip, port = addr.split(":", 1)
                    if not is_valid_ip_port(ip, port):
                        continue
                    p_name = type_map.get(item.get("type"), "http")
                    found.append((p_name, f"{ip}:{port}"))
        except Exception:
            pass
        return found

    if source_type == "json_generic":
        try:
            payload = json.loads(text)
            records = payload if isinstance(payload, list) else payload.get("proxies", payload.get("data", []))
            if isinstance(records, list):
                for item in records:
                    if not isinstance(item, dict):
                        continue
                    ip = str(item.get("ip") or item.get("host") or "")
                    port = str(item.get("port") or "")
                    if not ip and "proxy" in item and ":" in str(item["proxy"]):
                        raw_p = str(item["proxy"]).split("://")[-1]
                        ip, port = raw_p.split(":", 1)
                    if not is_valid_ip_port(ip, port):
                        continue
                    raw_proto = str(item.get("protocol") or item.get("type") or "http").lower()
                    if raw_proto in ("http", "https", "socks4", "socks5"):
                        found.append((raw_proto, f"{ip}:{port}"))
        except Exception:
            pass
        if found:
            return found

    if source_type == "html_table":
        for ip, port in RE_HTML_ROW.findall(text):
            if is_valid_ip_port(ip, port):
                p = "http" if proto == "mixed" else proto
                found.append((p, f"{ip}:{port}"))
        if found:
            return found

    # Check protocol-prefixed proxies first
    prefixed = RE_PROTO_IP_PORT.findall(text)
    if prefixed:
        for p, ip, port in prefixed:
            if is_valid_ip_port(ip, port):
                found.append((p.lower(), f"{ip}:{port}"))
        return found

    # Fallback: plain ip:port extraction
    default_p = "http" if proto == "mixed" else proto
    for ip, port in RE_IP_PORT.findall(text):
        if is_valid_ip_port(ip, port):
            found.append((default_p, f"{ip}:{port}"))
    return found


def verify_judge_body(body: str, expected_substr: Optional[str]) -> bool:
    """Confirm the proxy returned genuine judge content (blocks captive portals & hijacks)."""
    clean = body.strip()
    if not clean or len(clean) > 512:
        return False
    if expected_substr is not None:
        return expected_substr in clean
    ips = RE_ANY_IP.findall(clean)
    if not ips:
        return False
    try:
        ipaddress.IPv4Address(ips[0])
        return True
    except ValueError:
        return False


async def validate_proxy(
    http_session: aiohttp.ClientSession,
    proto: str,
    addr: str,
    worker_id: int,
    timeout_sec: float,
) -> Optional[Tuple[str, str, int]]:
    """
    Validate a single proxy with proper protocol handling:
    - HTTP/HTTPS: native aiohttp proxy parameter (avoids CONNECT bugs on plain HTTP proxies)
    - SOCKS4/SOCKS5: aiohttp_socks ProxyConnector
    Returns (proto, ip:port, latency_ms) if valid, else None.
    """
    start = time.perf_counter()
    req_timeout = aiohttp.ClientTimeout(
        total=timeout_sec,
        sock_connect=min(timeout_sec * 0.65, 5.0),
        sock_read=timeout_sec,
    )

    try:
        if proto in ("http", "https"):
            judges = HTTPS_JUDGES if proto == "https" else HTTP_JUDGES
            judge_url, expected = judges[worker_id % len(judges)]
            async with http_session.get(
                judge_url,
                proxy=f"http://{addr}",
                timeout=req_timeout,
                ssl=False,
                allow_redirects=False,
            ) as resp:
                if resp.status != 200:
                    return None
                body = await resp.text(errors="ignore")
                if not verify_judge_body(body, expected):
                    return None
                latency_ms = int((time.perf_counter() - start) * 1000)
                return (proto, addr, latency_ms)
        else:
            # SOCKS4 or SOCKS5
            judge_url, expected = HTTP_JUDGES[worker_id % len(HTTP_JUDGES)]
            connector = ProxyConnector.from_url(
                f"{proto}://{addr}",
                ssl=False,
                limit=1,
                force_close=True,
            )
            async with aiohttp.ClientSession(
                connector=connector,
                timeout=req_timeout,
                headers={"User-Agent": USER_AGENT},
            ) as socks_session:
                async with socks_session.get(
                    judge_url,
                    ssl=False,
                    allow_redirects=False,
                ) as resp:
                    if resp.status != 200:
                        return None
                    body = await resp.text(errors="ignore")
                    if not verify_judge_body(body, expected):
                        return None
                    latency_ms = int((time.perf_counter() - start) * 1000)
                    return (proto, addr, latency_ms)
    except Exception:
        return None


class RealTimeProxyWriter:
    """Writes and flushes validated proxies to valid.txt and per-protocol files immediately."""

    def __init__(self, output_dir: str, with_protocol: bool, append_mode: bool) -> None:
        self.output_dir = output_dir
        self.with_protocol = with_protocol
        os.makedirs(output_dir, exist_ok=True)
        mode = "a" if append_mode else "w"

        self.main_path = os.path.join(output_dir, "valid.txt")
        self.main_file: TextIO = open(self.main_path, mode, encoding="utf-8", buffering=1)
        self.proto_files: Dict[str, TextIO] = {}
        for proto in ("http", "https", "socks4", "socks5"):
            p_path = os.path.join(output_dir, f"valid_{proto}.txt")
            self.proto_files[proto] = open(p_path, mode, encoding="utf-8", buffering=1)

        self.seen_written: Set[str] = set()

    def write_valid(self, proto: str, addr: str) -> bool:
        line = f"{proto}://{addr}" if self.with_protocol else addr
        key = f"{proto}://{addr}"
        if key in self.seen_written:
            return False
        self.seen_written.add(key)

        self.main_file.write(line + "\n")
        self.main_file.flush()

        pf = self.proto_files.get(proto)
        if pf is not None:
            pf.write(line + "\n")
            pf.flush()
        return True

    def close(self) -> None:
        try:
            self.main_file.flush()
            self.main_file.close()
        except Exception:
            pass
        for pf in self.proto_files.values():
            try:
                pf.flush()
                pf.close()
            except Exception:
                pass


async def run_pipeline(args: argparse.Namespace) -> None:
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(silence_proactor_errors)

    sources = build_unique_api_sources()
    t0 = time.perf_counter()

    print("=" * 68)
    print(f"[*] Real-Time Proxy Harvester | Unique Non-GitHub APIs: {len(sources)}")
    print(
        f"[*] Validation: concurrency={args.check_concurrency}, "
        f"timeout={args.check_timeout}s | Output: {os.path.abspath(os.path.join(args.output_dir, 'valid.txt'))}"
    )
    print("[*] Streaming mode: checking starts immediately as APIs respond.")
    print("[*] Press Ctrl+C anytime to stop — valid.txt is already saved live.")
    print("=" * 68)

    writer = RealTimeProxyWriter(args.output_dir, args.with_protocol, args.append)
    queue: asyncio.Queue[Optional[Tuple[str, str]]] = asyncio.Queue()

    seen_candidates: Set[str] = set()
    stats = {
        "apis_done": 0,
        "apis_active": 0,
        "scraped": 0,
        "checked": 0,
        "valid": 0,
        "stop": False,
        "scraping_done": False,
    }
    valid_counts: Dict[str, int] = {"http": 0, "https": 0, "socks4": 0, "socks5": 0}
    valid_records: Dict[str, List[Tuple[str, int]]] = {
        "http": [],
        "https": [],
        "socks4": [],
        "socks5": [],
    }
    allowed_protocols: Optional[Set[str]] = None
    if args.protocols:
        allowed_protocols = {
            p.strip().lower() for p in args.protocols.split(",") if p.strip()
        }
    stop_event = asyncio.Event()
    source_yield: List[Dict[str, object]] = []

    # Shared session for scraping APIs
    scrape_connector = aiohttp.TCPConnector(limit=args.scrape_concurrency, ssl=False)
    scrape_session = aiohttp.ClientSession(
        connector=scrape_connector,
        headers={"User-Agent": USER_AGENT},
    )

    # Shared session for HTTP/HTTPS proxy validation
    check_connector = aiohttp.TCPConnector(limit=0, ssl=False, force_close=True)
    check_http_session = aiohttp.ClientSession(
        connector=check_connector,
        headers={"User-Agent": USER_AGENT},
    )

    async def scrape_one(sem: asyncio.Semaphore, proto: str, stype: str, url: str) -> None:
        async with sem:
            if stats["stop"] or stop_event.is_set():
                return
            t_src = time.perf_counter()
            added_here = 0
            status_code = 0
            try:
                async with scrape_session.get(
                    url,
                    timeout=aiohttp.ClientTimeout(total=args.scrape_timeout),
                    ssl=False,
                ) as resp:
                    status_code = resp.status
                    if resp.status == 200:
                        text = await resp.text(errors="ignore")
                        extracted = parse_source_payload(text, proto, stype)
                        for p, addr in extracted:
                            if allowed_protocols is not None and p not in allowed_protocols:
                                continue
                            key = f"{p}://{addr}"
                            if key not in seen_candidates:
                                seen_candidates.add(key)
                                stats["scraped"] += 1
                                added_here += 1
                                await queue.put((p, addr))
                        if added_here > 0:
                            stats["apis_active"] += 1
            except Exception:
                pass
            finally:
                stats["apis_done"] += 1
                source_yield.append(
                    {
                        "url": url,
                        "protocol": proto,
                        "source_type": stype,
                        "status": status_code,
                        "unique_added": added_here,
                        "elapsed_ms": int((time.perf_counter() - t_src) * 1000),
                    }
                )

    async def producer() -> None:
        sem = asyncio.Semaphore(args.scrape_concurrency)
        tasks = [
            asyncio.create_task(scrape_one(sem, proto, stype, url))
            for proto, stype, url in sources
        ]
        await asyncio.gather(*tasks, return_exceptions=True)
        stats["scraping_done"] = True
        print(
            f"[+] All {len(sources)} APIs polled "
            f"({stats['apis_active']} active, {stats['scraped']:,} unique proxies queued)."
        )
        # Signal workers to exit once queue is drained
        for _ in range(args.check_concurrency):
            await queue.put(None)

    async def validator_worker(worker_id: int) -> None:
        while not stats["stop"] and not stop_event.is_set():
            try:
                item = await asyncio.wait_for(queue.get(), timeout=0.25)
            except asyncio.TimeoutError:
                continue
            if item is None:
                queue.task_done()
                return
            proto, addr = item
            try:
                if stats["stop"] or stop_event.is_set():
                    return
                res = await validate_proxy(
                    check_http_session,
                    proto,
                    addr,
                    worker_id + stats["checked"],
                    args.check_timeout,
                )
                stats["checked"] += 1
                if res is not None:
                    p, a, latency_ms = res
                    if writer.write_valid(p, a):
                        stats["valid"] += 1
                        valid_counts[p] += 1
                        valid_records[p].append((a, latency_ms))
                        if args.verbose:
                            print(f"  [VALID] {p}://{a} ({latency_ms}ms)")
                        if args.target_valid > 0 and stats["valid"] >= args.target_valid:
                            stats["stop"] = True
                            stop_event.set()
                            return
            finally:
                queue.task_done()

    async def progress_reporter() -> None:
        while not stats["stop"]:
            await asyncio.sleep(4.0)
            elapsed = time.perf_counter() - t0
            rate = stats["checked"] / elapsed if elapsed > 0 else 0
            api_status = (
                "Done"
                if stats["scraping_done"]
                else f"{stats['apis_done']}/{len(sources)}"
            )
            print(
                f"  [LIVE] APIs: {api_status} | Queued: {stats['scraped']:,} | "
                f"Checked: {stats['checked']:,} | VALID: {stats['valid']:,} "
                f"(HTTP:{valid_counts['http']} HTTPS:{valid_counts['https']} "
                f"S4:{valid_counts['socks4']} S5:{valid_counts['socks5']}) | "
                f"Speed: {rate:.1f}/s"
            )
            if stats["scraping_done"] and stats["checked"] >= stats["scraped"]:
                return

    async def stop_watcher() -> None:
        await stop_event.wait()
        if not producer_task.done():
            producer_task.cancel()
        for wt in worker_tasks:
            if not wt.done():
                wt.cancel()

    producer_task = asyncio.create_task(producer())
    worker_tasks = [
        asyncio.create_task(validator_worker(i)) for i in range(args.check_concurrency)
    ]
    reporter_task = asyncio.create_task(progress_reporter())
    watcher_task = asyncio.create_task(stop_watcher())

    try:
        await asyncio.gather(producer_task, *worker_tasks, return_exceptions=True)
    except (KeyboardInterrupt, asyncio.CancelledError):
        stats["stop"] = True
        stop_event.set()
        print("\n[!] Stopping early... all valid proxies are already saved in valid.txt.")
        producer_task.cancel()
        for wt in worker_tasks:
            wt.cancel()
        await asyncio.gather(producer_task, *worker_tasks, return_exceptions=True)
    finally:
        stats["stop"] = True
        stop_event.set()
        watcher_task.cancel()
        reporter_task.cancel()
        await asyncio.gather(watcher_task, reporter_task, return_exceptions=True)
        writer.close()
        await scrape_session.close()
        await check_http_session.close()

    # Optional final sort fastest-first if not appending
    if not args.append and stats["valid"] > 0:
        all_sorted: List[Tuple[int, str]] = []
        for proto in ("http", "https", "socks4", "socks5"):
            sorted_p = sorted(valid_records[proto], key=lambda x: x[1])
            p_path = os.path.join(args.output_dir, f"valid_{proto}.txt")
            with open(p_path, "w", encoding="utf-8") as f:
                for addr, lat in sorted_p:
                    line = f"{proto}://{addr}" if args.with_protocol else addr
                    f.write(line + "\n")
                    all_sorted.append((lat, line))
        all_sorted.sort(key=lambda x: x[0])
        with open(os.path.join(args.output_dir, "valid.txt"), "w", encoding="utf-8") as f:
            for _lat, line in all_sorted:
                f.write(line + "\n")

    total_elapsed = time.perf_counter() - t0
    all_latencies = sorted(lat for recs in valid_records.values() for _addr, lat in recs)
    metrics = build_run_metrics(
        elapsed_sec=total_elapsed,
        sources_total=len(sources),
        stats=stats,
        valid_counts=valid_counts,
        valid_records=valid_records,
        all_latencies=all_latencies,
        source_yield=source_yield,
        args=args,
    )
    if args.metrics_json:
        metrics_dir = os.path.dirname(os.path.abspath(args.metrics_json))
        if metrics_dir:
            os.makedirs(metrics_dir, exist_ok=True)
        with open(args.metrics_json, "w", encoding="utf-8") as mf:
            json.dump(metrics, mf, indent=2)

    print("\n" + "=" * 68)
    print(
        f"[DONE] Time: {total_elapsed:.1f}s | Checked: {stats['checked']:,}/{stats['scraped']:,} "
        f"| Total Valid: {stats['valid']:,} | Throughput: {metrics['checks_per_sec']:.1f}/s"
    )
    print(f"  ALL VALID -> {os.path.abspath(os.path.join(args.output_dir, 'valid.txt'))}")
    print(
        f"  HTTP: {valid_counts['http']:,} | HTTPS: {valid_counts['https']:,} | "
        f"SOCKS4: {valid_counts['socks4']:,} | SOCKS5: {valid_counts['socks5']:,}"
    )
    if all_latencies:
        lat_stats = metrics["latency_ms"]
        print(
            f"  Latency (ms): min={lat_stats['min']} | p50={lat_stats['p50']} | "
            f"p95={lat_stats['p95']} | p99={lat_stats['p99']}"
        )
    print("=" * 68)


def percentile(sorted_values: List[int], pct: float) -> Optional[int]:
    """Compute nearest-rank percentile from a pre-sorted list of integers."""
    if not sorted_values:
        return None
    idx = min(len(sorted_values) - 1, max(0, int(round((pct / 100.0) * (len(sorted_values) - 1)))))
    return sorted_values[idx]


def build_run_metrics(
    *,
    elapsed_sec: float,
    sources_total: int,
    stats: Dict[str, object],
    valid_counts: Dict[str, int],
    valid_records: Dict[str, List[Tuple[str, int]]],
    all_latencies: List[int],
    source_yield: List[Dict[str, object]],
    args: argparse.Namespace,
) -> Dict[str, object]:
    """Build structured run telemetry for benchmarks and chart generation."""
    per_proto_latencies: Dict[str, List[int]] = {}
    for proto, recs in valid_records.items():
        per_proto_latencies[proto] = sorted(lat for _addr, lat in recs)

    checked = int(stats["checked"])
    valid = int(stats["valid"])
    return {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "config": {
            "scrape_concurrency": args.scrape_concurrency,
            "scrape_timeout": args.scrape_timeout,
            "check_concurrency": args.check_concurrency,
            "check_timeout": args.check_timeout,
            "target_valid": args.target_valid,
            "protocols": args.protocols or "all",
        },
        "elapsed_sec": round(elapsed_sec, 3),
        "sources_total": sources_total,
        "sources_polled": int(stats["apis_done"]),
        "sources_active": int(stats["apis_active"]),
        "scraped_unique": int(stats["scraped"]),
        "checked_total": checked,
        "valid_total": valid,
        "hit_rate_pct": round((valid / checked) * 100.0, 2) if checked > 0 else 0.0,
        "checks_per_sec": round(checked / elapsed_sec, 2) if elapsed_sec > 0 else 0.0,
        "valid_per_sec": round(valid / elapsed_sec, 2) if elapsed_sec > 0 else 0.0,
        "valid_by_protocol": dict(valid_counts),
        "latency_ms": {
            "min": all_latencies[0] if all_latencies else None,
            "p50": percentile(all_latencies, 50),
            "p95": percentile(all_latencies, 95),
            "p99": percentile(all_latencies, 99),
            "max": all_latencies[-1] if all_latencies else None,
            "samples": all_latencies,
            "by_protocol": per_proto_latencies,
        },
        "source_yield": source_yield,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Real-Time Async Proxy Harvester & Validator (56 Unique Non-GitHub APIs)"
    )
    parser.add_argument(
        "-o", "--output-dir",
        default=".",
        help="Folder to save valid.txt and per-protocol files (default: current folder)",
    )
    parser.add_argument(
        "--scrape-concurrency",
        type=int,
        default=30,
        help="Concurrent API fetchers (default: 30)",
    )
    parser.add_argument(
        "--scrape-timeout",
        type=float,
        default=15.0,
        help="Timeout in seconds per API source (default: 15.0)",
    )
    parser.add_argument(
        "--check-concurrency",
        type=int,
        default=120,
        help="Concurrent proxy validator workers (default: 120 — steady & reliable)",
    )
    parser.add_argument(
        "--check-timeout",
        type=float,
        default=8.0,
        help="Timeout in seconds per proxy check (default: 8.0)",
    )
    parser.add_argument(
        "--target-valid",
        type=int,
        default=0,
        help="Stop automatically once N valid proxies are found (0 = check all)",
    )
    parser.add_argument(
        "--with-protocol",
        action="store_true",
        help="Save lines as protocol://ip:port instead of ip:port",
    )
    parser.add_argument(
        "--append",
        action="store_true",
        help="Append to existing valid.txt instead of overwriting",
    )
    parser.add_argument(
        "-v", "--verbose",
        action="store_true",
        help="Print every valid proxy to console as soon as it is found",
    )
    parser.add_argument(
        "--protocols",
        default="",
        help="Comma-separated protocols to validate (e.g. http,https,socks4,socks5)",
    )
    parser.add_argument(
        "--metrics-json",
        default="",
        help="Optional output path to save structured run telemetry JSON",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    try:
        asyncio.run(run_pipeline(args))
    except KeyboardInterrupt:
        print("\n[!] Exited cleanly.")


if __name__ == "__main__":
    main()