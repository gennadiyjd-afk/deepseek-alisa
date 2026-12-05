#!/usr/bin/env python3
"""Read-only network diagnostic for Yandex Search API connectivity on Render.

This script does NOT call the Search API, use credentials, or modify the main app.
It checks DNS resolution and TCP/TLS connectivity to the documented Yandex endpoint
separately for every IPv4/IPv6 address returned by DNS, then serves a tiny HTTP
health endpoint so Render can keep the diagnostic service running.
"""

from __future__ import annotations

import json
import os
import socket
import ssl
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = "searchapi.api.cloud.yandex.net"
PORT = 443
CONNECT_TIMEOUT = 8


def log(message: str) -> None:
    print(f"[NET-DIAG] {datetime.now(timezone.utc).isoformat()} {message}", flush=True)


def run_checks() -> dict:
    report: dict = {
        "target": f"{HOST}:{PORT}",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "dns": [],
        "tests": [],
    }

    log(f"Starting DNS lookup for {HOST}")
    try:
        records = socket.getaddrinfo(HOST, PORT, type=socket.SOCK_STREAM)
    except Exception as exc:
        report["dns_error"] = f"{type(exc).__name__}: {exc}"
        log(f"DNS FAILED: {report['dns_error']}")
        return report

    unique = {}
    for family, socktype, proto, canonname, sockaddr in records:
        ip = sockaddr[0]
        key = (family, ip)
        if key not in unique:
            unique[key] = (family, sockaddr)
            report["dns"].append({"ip": ip, "family": "IPv6" if family == socket.AF_INET6 else "IPv4"})

    log("DNS results: " + ", ".join(f"{x['family']} {x['ip']}" for x in report["dns"]))

    for (family, ip), (resolved_family, sockaddr) in unique.items():
        family_name = "IPv6" if family == socket.AF_INET6 else "IPv4"
        result = {"ip": ip, "family": family_name, "tcp": "not_tested", "tls": "not_tested"}
        sock = None
        try:
            log(f"Testing TCP {family_name} {ip}:{PORT}")
            sock = socket.socket(resolved_family, socket.SOCK_STREAM)
            sock.settimeout(CONNECT_TIMEOUT)
            sock.connect(sockaddr)
            result["tcp"] = "ok"
            log(f"TCP OK: {family_name} {ip}:{PORT}")

            context = ssl.create_default_context()
            context.set_alpn_protocols(["h2"])
            with context.wrap_socket(sock, server_hostname=HOST) as tls_sock:
                sock = None  # wrapped socket is now managed by the context manager
                result["tls"] = "ok"
                result["tls_version"] = tls_sock.version()
                result["alpn"] = tls_sock.selected_alpn_protocol()
                cipher = tls_sock.cipher()
                result["cipher"] = cipher[0] if cipher else None
                log(
                    f"TLS OK: {family_name} {ip}; "
                    f"version={result['tls_version']}; alpn={result['alpn']}; "
                    f"cipher={result['cipher']}"
                )
        except Exception as exc:
            result["error"] = f"{type(exc).__name__}: {exc}"
            if result["tcp"] == "not_tested":
                result["tcp"] = "failed"
            else:
                result["tls"] = "failed"
            log(f"FAILED: {family_name} {ip}: {result['error']}")
        finally:
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        report["tests"].append(result)

    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    v4 = [x for x in report["tests"] if x["family"] == "IPv4"]
    v6 = [x for x in report["tests"] if x["family"] == "IPv6"]
    report["summary"] = {
        "ipv4_tls_ok": any(x.get("tls") == "ok" for x in v4),
        "ipv6_tls_ok": any(x.get("tls") == "ok" for x in v6),
    }
    log("Finished. Summary: " + json.dumps(report["summary"], ensure_ascii=False))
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
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.end_headers()

    def log_message(self, fmt, *args):
        log("HTTP " + (fmt % args))


port = int(os.environ.get("PORT", "10000"))
server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
log(f"Diagnostic HTTP endpoint listening on 0.0.0.0:{port}")
server.serve_forever()
