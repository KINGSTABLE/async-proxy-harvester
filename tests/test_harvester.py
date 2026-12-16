import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import proxy_harvester as ph


def test_sources_unique_and_non_github():
    sources = ph.build_unique_api_sources()
    assert len(sources) >= 50
    urls = [url for _proto, _stype, url in sources]
    assert len(urls) == len(set(urls))
    for url in urls:
        low = url.lower()
        assert "github" not in low
        assert "jsdelivr.net/gh/" not in low


def test_is_valid_ip_port():
    assert ph.is_valid_ip_port("8.8.8.8", "8080") is True
    assert ph.is_valid_ip_port("192.168.1.1", "8080") is False
    assert ph.is_valid_ip_port("127.0.0.1", "1080") is False
    assert ph.is_valid_ip_port("10.0.0.5", "3128") is False
    assert ph.is_valid_ip_port("1.1.1.1", "0") is False
    assert ph.is_valid_ip_port("1.1.1.1", "70000") is False
    assert ph.is_valid_ip_port("not-an-ip", "8080") is False


def test_parse_source_payload_variants():
    geonode = json.dumps({
        "data": [
            {"ip": "45.77.10.20", "port": "3128", "protocols": ["http", "https"]},
            {"ip": "127.0.0.1", "port": "8080", "protocols": ["http"]},
        ]
    })
    assert ph.parse_source_payload(geonode, "http", "json_geonode") == [
        ("http", "45.77.10.20:3128"),
        ("https", "45.77.10.20:3128"),
    ]

    checker = json.dumps([
        {"addr": "104.16.10.5:80", "type": 1},
        {"addr": "104.16.10.6:1080", "type": 4},
    ])
    assert ph.parse_source_payload(checker, "mixed", "json_checkerproxy") == [
        ("http", "104.16.10.5:80"),
        ("socks5", "104.16.10.6:1080"),
    ]

    generic = json.dumps({"proxies": [{"ip": "51.15.20.30", "port": 1080, "protocol": "socks5"}]})
    assert ph.parse_source_payload(generic, "mixed", "json_generic") == [
        ("socks5", "51.15.20.30:1080")
    ]

    html = "<tr><td>45.77.10.21</td><td>8080</td><td>US</td></tr>"
    assert ph.parse_source_payload(html, "http", "html_table") == [
        ("http", "45.77.10.21:8080")
    ]

    mixed_txt = "socks4://51.15.20.31:4145\nhttps://104.16.10.9:8443"
    assert ph.parse_source_payload(mixed_txt, "mixed", "mixed_text") == [
        ("socks4", "51.15.20.31:4145"),
        ("https", "104.16.10.9:8443"),
    ]


def test_verify_judge_body():
    assert ph.verify_judge_body("success\n", "success") is True
    assert ph.verify_judge_body("<html>Login Portal</html>", "success") is False
    assert ph.verify_judge_body("45.77.10.21\n", None) is True
    assert ph.verify_judge_body("x" * 600, None) is False


def test_realtime_writer_dedup_and_files(tmp_path):
    writer = ph.RealTimeProxyWriter(str(tmp_path), with_protocol=True, append_mode=False)
    try:
        assert writer.write_valid("http", "8.8.8.8:8080") is True
        assert writer.write_valid("http", "8.8.8.8:8080") is False
        assert writer.write_valid("socks5", "1.1.1.1:1080") is True
    finally:
        writer.close()

    main_lines = (tmp_path / "valid.txt").read_text(encoding="utf-8").splitlines()
    http_lines = (tmp_path / "valid_http.txt").read_text(encoding="utf-8").splitlines()
    socks5_lines = (tmp_path / "valid_socks5.txt").read_text(encoding="utf-8").splitlines()
    assert main_lines == ["http://8.8.8.8:8080", "socks5://1.1.1.1:1080"]
    assert http_lines == ["http://8.8.8.8:8080"]
    assert socks5_lines == ["socks5://1.1.1.1:1080"]


def test_percentile_and_metrics():
    vals = [100, 200, 300, 400, 1000]
    assert ph.percentile(vals, 50) == 300
    assert ph.percentile(vals, 95) == 1000
    assert ph.percentile([], 50) is None

    args = argparse.Namespace(
        scrape_concurrency=30,
        scrape_timeout=15.0,
        check_concurrency=120,
        check_timeout=8.0,
        target_valid=0,
        protocols="",
    )
    metrics = ph.build_run_metrics(
        elapsed_sec=10.0,
        sources_total=56,
        stats={"apis_done": 56, "apis_active": 40, "scraped": 500, "checked": 200, "valid": 20},
        valid_counts={"http": 10, "https": 4, "socks4": 3, "socks5": 3},
        valid_records={"http": [("1.2.3.4:80", 120)], "https": [], "socks4": [], "socks5": []},
        all_latencies=[120, 250, 500],
        source_yield=[],
        args=args,
    )
    assert metrics["checks_per_sec"] == 20.0
    assert metrics["hit_rate_pct"] == 10.0
    assert metrics["latency_ms"]["p50"] == 250
