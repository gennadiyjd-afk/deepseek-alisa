import os
import socket
import ssl
import time
import threading
import http.server
import http.client
import logging

from yandex_ai_studio_sdk import AIStudio

API_KEY = os.environ.get("YANDEX_API_KEY", "")
FOLDER_ID = "b1g6bcieampgfmvqn8v6"
PORT = int(os.environ.get("PORT", "10000"))

HOSTS = [
    ("Контрольный сайт", "example.com", "/"),
    ("Сайт Яндекса", "yandex.ru", "/"),
    ("Yandex Search API", "searchapi.api.cloud.yandex.net", "/"),
]


def log(message):
    print(message, flush=True)


def ipv4_addresses(host):
    results = []
    try:
        for item in socket.getaddrinfo(host, 443, socket.AF_INET, socket.SOCK_STREAM):
            address = item[4][0]
            if address not in results:
                results.append(address)
    except Exception as exc:
        log(f"  DNS IPv4: ОШИБКА: {type(exc).__name__}: {exc}")
    return results


class IPv4HTTPSConnection(http.client.HTTPSConnection):
    """HTTPS connection pinned to an IPv4 address while preserving TLS SNI."""
    def __init__(self, host, ip, timeout=8):
        super().__init__(host, 443, timeout=timeout, context=ssl.create_default_context())
        self.ip = ip

    def connect(self):
        raw_socket = socket.create_connection((self.ip, self.port), self.timeout)
        self.sock = self._context.wrap_socket(raw_socket, server_hostname=self.host)


def check_host(label, host, path):
    log(f"\n--- {label}: {host} ---")
    addresses = ipv4_addresses(host)
    if not addresses:
        log("  Итог: IPv4-адреса не получены.")
        return

    log("  DNS IPv4: " + ", ".join(addresses))
    connected = False

    for ip in addresses[:3]:
        started = time.monotonic()
        try:
            conn = IPv4HTTPSConnection(host, ip, timeout=8)
            conn.request("GET", path, headers={"User-Agent": "DeepSeek-Alice-Diagnostic/1.0"})
            response = conn.getresponse()
            elapsed = time.monotonic() - started
            log(f"  HTTPS IPv4 {ip}: HTTP {response.status} {response.reason}; {elapsed:.2f} сек.")
            response.read(512)
            conn.close()
            connected = True
            break
        except Exception as exc:
            elapsed = time.monotonic() - started
            log(f"  HTTPS IPv4 {ip}: ОШИБКА {type(exc).__name__}: {exc}; {elapsed:.2f} сек.")
            try:
                conn.close()
            except Exception:
                pass

    if not connected:
        log("  Итог: HTTPS по IPv4 не установлено.")


def check_yandex_sdk():
    log("\n--- Настоящий запрос через Yandex Search API SDK ---")
    if not API_KEY:
        log("YANDEX_API_KEY не задан в переменных Render.")
        return

    try:
        sdk = AIStudio(folder_id=FOLDER_ID, auth=API_KEY)
        search = sdk.search_api.web("SEARCH_TYPE_RU").configure(
            family_mode="FAMILY_MODE_MODERATE",
            fix_typo_mode="FIX_TYPO_MODE_ON",
            sort_mode="SORT_MODE_BY_RELEVANCE",
            groups_on_page=5,
            sort_order="SORT_ORDER_DESC",
            group_mode="GROUP_MODE_DEEP",
            docs_in_group=1,
            max_passages=2,
            localization="LOCALIZATION_RU",
        )
        log("Отправляю тестовый запрос...")
        result = search.run(
            "Как работает искусственный интеллект?",
            format="xml",
            page=0,
        )
        log("УСПЕХ: Yandex Search API вернул ответ.")
        log(f"Размер ответа: {len(result)} байт")
        if isinstance(result, bytes):
            log(result[:300].decode("utf-8", errors="replace"))
        else:
            log(str(result)[:300])
    except Exception as exc:
        log(f"ОШИБКА SDK: {type(exc).__name__}: {exc}")


class HealthHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"Yandex Search diagnostic is running\n"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self):
        body = b""
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, fmt, *args):
        log("HTTP: " + (fmt % args))


def run_diagnostics():
    log("=== Диагностика исходящих соединений Render ===")
    log("Проверка выполняется отдельно по IPv4 с сохранением TLS SNI.")
    for label, host, path in HOSTS:
        check_host(label, host, path)
    check_yandex_sdk()
    log("\n=== Диагностика завершена; HTTP-сервер продолжает работу. ===")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    threading.Thread(target=run_diagnostics, daemon=True, name="network-diagnostics").start()
    server = http.server.ThreadingHTTPServer(("0.0.0.0", PORT), HealthHandler)
    log(f"HTTP-сервер слушает порт {PORT}; GET и HEAD поддерживаются.")
    server.serve_forever()
