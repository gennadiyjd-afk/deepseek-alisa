import asyncio
import json
import logging
import os
import random
from urllib.parse import urlsplit

import httpx
import websockets

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("deepseek_alisa_phone_tunnel")

GATEWAY_URL = os.getenv("GATEWAY_URL", "").strip().rstrip("/")
TUNNEL_TOKEN = os.getenv("TUNNEL_TOKEN", "").strip()
LOCAL_MAIN_URL = os.getenv("LOCAL_MAIN_URL", "http://127.0.0.1:10000/").strip()
LOCAL_REQUEST_TIMEOUT = float(os.getenv("LOCAL_REQUEST_TIMEOUT", "40"))


def websocket_url() -> str:
    if not GATEWAY_URL:
        raise RuntimeError("Set GATEWAY_URL, for example https://your-service.onrender.com")
    parsed = urlsplit(GATEWAY_URL)
    scheme = "wss" if parsed.scheme == "https" else "ws"
    return f"{scheme}://{parsed.netloc}/tunnel"


async def handle_request(message, websocket, send_lock, client):
    request_id = str(message.get("id", ""))
    body = message.get("body", {})
    try:
        response = await client.post(LOCAL_MAIN_URL, json=body)
        try:
            response_body = response.json()
        except Exception:
            response_body = {"error": response.text[:2000]}

        reply = {
            "type": "response",
            "id": request_id,
            "status_code": response.status_code,
            "json_body": response_body,
        }
    except Exception as exc:
        logger.exception("Local Main request failed")
        reply = {
            "type": "response",
            "id": request_id,
            "status_code": 502,
            "json_body": {"error": f"Local Main unavailable: {type(exc).__name__}"},
        }

    try:
        async with send_lock:
            await websocket.send(json.dumps(reply, ensure_ascii=False))
    except Exception:
        logger.warning("Could not return response through tunnel; connection may be closed")


async def connected_session():
    url = websocket_url()
    headers = {"Authorization": f"Bearer {TUNNEL_TOKEN}"}

    async with httpx.AsyncClient(timeout=LOCAL_REQUEST_TIMEOUT) as client:
        async with websockets.connect(
            url,
            additional_headers=headers,
            ping_interval=20,
            ping_timeout=20,
            close_timeout=5,
            max_size=2**20,
        ) as websocket:
            logger.info("Connected to Render gateway: %s", url)
            send_lock = asyncio.Lock()
            tasks = set()

            try:
                async for raw in websocket:
                    message = json.loads(raw)
                    if message.get("type") == "request":
                        task = asyncio.create_task(
                            handle_request(message, websocket, send_lock, client)
                        )
                        tasks.add(task)
                        task.add_done_callback(tasks.discard)
            finally:
                for task in tasks:
                    task.cancel()
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)


async def run_forever():
    if not TUNNEL_TOKEN:
        raise RuntimeError("Set TUNNEL_TOKEN to the same secret configured on Render")

    delay = 2
    while True:
        try:
            await connected_session()
            delay = 2
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Tunnel disconnected: %s", exc)

        wait = min(delay, 60) + random.uniform(0, 1)
        logger.info("Reconnecting in %.1f seconds", wait)
        await asyncio.sleep(wait)
        delay = min(delay * 2, 60)


if __name__ == "__main__":
    asyncio.run(run_forever())
