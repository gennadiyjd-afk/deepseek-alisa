#!/usr/bin/env python3
"""
Диагностика Yandex Search API на Render.
Проверяет DNS/IPv4, затем выполняет запрос через Yandex AI Studio SDK.
После проверки запускает HTTP-сервер, чтобы Render Web Service не завершался.
"""

import os
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

API_KEY = os.environ.get("YANDEX_API_KEY")
FOLDER_ID = os.environ.get("YANDEX_FOLDER_ID", "b1g6bcieampgfmvqn8v6")
PORT = int(os.environ.get("PORT", "10000"))

# Переключаем gRPC на системный DNS-резолвер до импорта SDK/grpc.
os.environ["GRPC_DNS_RESOLVER"] = "native"

# Оставляем для Python системного резолвера только IPv4-адреса.
_original_getaddrinfo = socket.getaddrinfo


def ipv4_only_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    results = _original_getaddrinfo(host, port, socket.AF_INET, type, proto, flags)
    if not results:
        raise socket.gaierror(f"Для {host} не найден IPv4-адрес")
    return results


socket.getaddrinfo = ipv4_only_getaddrinfo

test_status = {
    "state": "starting",
    "dns_ipv4": "not_checked",
    "tcp_ipv4": "not_checked",
    "yandex_api": "not_checked",
    "details": "",
}


def check_ipv4():
    host = "searchapi.api.cloud.yandex.net"
    print(f"Проверяю DNS IPv4 для {host}...", flush=True)
    try:
        addresses = _original_getaddrinfo(
            host, 443, socket.AF_INET, socket.SOCK_STREAM
        )
        ipv4_addresses = sorted({item[4][0] for item in addresses})
        test_status["dns_ipv4"] = ", ".join(ipv4_addresses)
        print("DNS IPv4:", ", ".join(ipv4_addresses), flush=True)

        last_error = None
        for address in ipv4_addresses:
            try:
                with socket.create_connection((address, 443), timeout=10):
                    test_status["tcp_ipv4"] = f"OK: {address}:443"
                    print(f"TCP IPv4 соединение успешно: {address}:443", flush=True)
                    return True
            except OSError as error:
                last_error = error

        test_status["tcp_ipv4"] = f"ERROR: {last_error}"
        print("Ошибка TCP IPv4:", last_error, flush=True)
        return False
    except Exception as error:
        test_status["dns_ipv4"] = f"ERROR: {type(error).__name__}: {error}"
        print("Ошибка DNS IPv4:", test_status["dns_ipv4"], flush=True)
        return False


def run_yandex_search():
    if not API_KEY:
        test_status["yandex_api"] = "ERROR: YANDEX_API_KEY не задан"
        print(test_status["yandex_api"], flush=True)
        return

    try:
        # Импортируем SDK только после настройки DNS.
        from yandex_ai_studio_sdk import AIStudio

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

        print("Отправляю тестовый запрос в Yandex Search API...", flush=True)
        result = search.run(
            "Как работает искусственный интеллект?",
            format="xml",
            page=0,
        )
        preview = result[:500].decode("utf-8", errors="replace")
        test_status["yandex_api"] = f"SUCCESS: получено {len(result)} байт"
        test_status["details"] = preview
        print("УСПЕХ! Yandex Search API вернул ответ.", flush=True)
        print("Размер ответа:", len(result), "байт", flush=True)
        print(preview, flush=True)

    except Exception as error:
        test_status["yandex_api"] = f"ERROR: {type(error).__name__}: {error}"
        print("ОШИБКА ПРИ ОБРАЩЕНИИ К YANDEX SEARCH API:", flush=True)
        print(test_status["yandex_api"], flush=True)


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = (
            "Yandex Search diagnostic service is running.\n"
            f"State: {test_status['state']}\n"
            f"IPv4 DNS: {test_status['dns_ipv4']}\n"
            f"IPv4 TCP: {test_status['tcp_ipv4']}\n"
            f"Yandex API: {test_status['yandex_api']}\n"
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        print("HTTP:", format % args, flush=True)


def main():
    print("=== Диагностика Yandex Search API ===", flush=True)
    print("gRPC DNS resolver: native; IPv4 only", flush=True)

    check_ipv4()
    run_yandex_search()
    test_status["state"] = "completed"

    server = HTTPServer(("0.0.0.0", PORT), HealthHandler)
    print(f"Диагностика завершена. HTTP-сервер слушает порт {PORT}.", flush=True)
    print("Проверочный адрес сервиса: /", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
