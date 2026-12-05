#!/usr/bin/env python3
"""Read-only outbound network diagnostic for a Render Web Service.

Checks DNS resolution and TCP/TLS connectivity over IPv4 and IPv6 for:
- Yandex Search API endpoint
- ya.ru (Yandex public website)
- example.com (neutral HTTPS control)

It does not call the Search API, use credentials, modify the main app, or send
HTTP requests to the tested destinations. A tiny local HTTP endpoint exposes
only the diagnostic report so Render can keep the service running.
"""

from __future__ import annotations

import json
import os
import socket
import ssl
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TARGETS = [
    "searchapi.api.cloud.yandex.net",
    "ya.ru",
    "example.com",
]
PORT = 443
CONNECT_TIMEOUT = 6
MAX_ADDRESSES_PER_FAMILY = 2


def log(message: str) -> None:
    print(f"[NET-DIAG] {datetime.now(timezone.utc).isoformat()} {message}", flush=True)


def family_name(family: int) -> str:
    return "IPv6" if family == socket.AF_INET6 else "IPv4"


def resolve_host(host: str) -> tuple[list[tuple[int, tuple]], dict]:
    addresses: list[tuple[int, tuple]] = []
    dns_report: dict = {"host": host, "addresses": [], "error": None}
    try:
        records = socket.getaddrinfo(host, PORT, type=socket.SOCK_STREAM)
        seen: set[tuple[int, str]] = set()
        counts = {socket.AF_INET: 0, socket.AF_INET6: 0}
        for family, _socktype, _proto, _canonname, sockaddr in records:
            if family not in counts:
                continue
            ip = sockaddr[0]
            key = (family, ip)
            if key in seen or counts[family] >= MAX_ADDRESSES_PER_FAMILY:
                continue
            seen.add(key)
            counts[family] += 1
            addresses.append((family, sockaddr))
            dns_report["addresses"].append({"family": family_name(family), "ip": ip})
    except Exception as exc:
        dns_report["error"] = f"{type(exc).__name__}: {exc}"
    return addresses, dns_report


def test_address(host: str, family: int, sockaddr: tuple) -> dict:
    ip = sockaddr[0]
    result = {
        "host": host,
        "family": family_name(family),
        "ip": ip,
        "tcp": "not_tested",
        "tls": "not_tested",
        "tls_version": None,
        "alpn": None,
        "error": None,
    }
    raw_sock = None
    try:
        log(f"Testing TCP {result['family']} {host} ({ip}):{PORT}")
        raw_sock = socket.socket(family, socket.SOCK_STREAM)
        raw_sock.settimeout(CONNECT_TIMEOUT)
        raw_sock.connect(sockaddr)
        result["tcp"] = "ok"
        log(f"TCP OK: {result['family']} {host} ({ip})")

        context = ssl.create_default_context()
        context.set_alpn_protocols(["h2", "http/1.1"])
        with context.wrap_socket(raw_sock, server_hostname=host) as tls_sock:
            raw_sock = None
            result["tls"] = "ok"
            result["tls_version"] = tls_sock.version()
            result["alpn"] = tls_sock.selected_alpn_protocol()
            log(
                f"TLS OK: {result['family']} {host} ({ip}); "
                f"version={result['tls_version']}; alpn={result['alpn']}"
            )
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        if result["tcp"] == "not_tested":
            result["tcp"] = "failed"
        else:
            result["tls"] = "failed"
        log(f"FAILED: {result['family']} {host} ({ip}): {result['error']}")
    finally:
        if raw_sock is not None:
            try:
                raw_sock.close()
            except Exception:
                pass
    return result


def run_checks() -> dict:
    report: dict = {
        "started_at": datetime.now(timezone.utc).isoformat(),
        "targets": TARGETS,
        "dns": [],
        "tests": [],
        "note": "TCP/TLS only; no HTTP requests and no Yandex Search API calls",
    }

    for host in TARGETS:
        log(f"Starting DNS lookup for {host}")
        addresses, dns_result = resolve_host(host)
        report["dns"].append(dns_result)
        if dns_result["error"]:
            log(f"DNS FAILED: {host}: {dns_result['error']}")
            continue
        formatted = ", ".join(
            f"{item['family']} {item['ip']}" for item in dns_result["addresses"]
        ) or "no A/AAAA addresses returned"
        log(f"DNS results for {host}: {formatted}")
        for family, sockaddr in addresses:
            report["tests"].append(test_address(host, family, sockaddr))

    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    summary: dict = {}
    for host in TARGETS:
        host_tests = [item for item in report["tests"] if item["host"] == host]
        summary[host] = {
            "ipv4_tcp_ok": any(x["family"] == "IPv4" and x["tcp"] == "ok" for x in host_tests),
            "ipv4_tls_ok": any(x["family"] == "IPv4" and x["tls"] == "ok" for x in host_tests),
            "ipv6_tcp_ok": any(x["family"] == "IPv6" and x["tcp"] == "ok" for x in host_tests),
            "ipv6_tls_ok": any(x["family"] == "IPv6" and x["tls"] == "ok" for x in host_tests),
        }
    report["summary"] = summary
    log("Finished. Summary: " + json.dumps(summary, ensure_ascii=False))
    return report


REPORT = run_checks()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        body = json.dumps(REPORT, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self):  # noqa: N802
        body = json.dumps(REPORT, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()

    def log_message(self, fmt, *args):
        log("HTTP " + (fmt % args))


port = int(os.environ.get("PORT", "10000"))
server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
log(f"Diagnostic HTTP endpoint listening on 0.0.0.0:{port}")
server.serve_forever()
