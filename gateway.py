import asyncio
import json
import logging
import os
import uuid
from typing import Any

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("deepseek_alisa_gateway")

app = FastAPI(title="DeepSeek Alice Tunnel Gateway")

TUNNEL_TOKEN = os.getenv("TUNNEL_TOKEN", "")
TUNNEL_WAIT_SECONDS = float(os.getenv("TUNNEL_WAIT_SECONDS", "8"))
REQUEST_TIMEOUT_SECONDS = float(os.getenv("REQUEST_TIMEOUT_SECONDS", "40"))

active_tunnel: WebSocket | None = None
tunnel_lock = asyncio.Lock()
send_lock = asyncio.Lock()
tunnel_ready = asyncio.Event()
pending: dict[str, asyncio.Future] = {}


@app.get("/health")
@app.head("/health")
async def health():
    # Keep this endpoint healthy even when the phone is temporarily offline.
    # UptimeRobot wakes/checks Render; the phone client reconnects independently.
    connected = active_tunnel is not None
    return {"status": "ok", "tunnel_connected": connected}


@app.websocket("/tunnel")
async def tunnel(websocket: WebSocket):
    global active_tunnel

    supplied = websocket.headers.get("authorization", "")
    expected = f"Bearer {TUNNEL_TOKEN}" if TUNNEL_TOKEN else ""
    if not expected or supplied != expected:
        await websocket.close(code=4401, reason="Unauthorized")
        return

    await websocket.accept()
    async with tunnel_lock:
        old = active_tunnel
        active_tunnel = websocket
        tunnel_ready.set()

    if old is not None and old is not websocket:
        try:
            await old.close(code=4001, reason="Replaced by a newer phone connection")
        except Exception:
            pass

    logger.info("Phone tunnel connected")

    try:
        while True:
            message = await websocket.receive_json()
            if message.get("type") == "response":
                request_id = str(message.get("id", ""))
                future = pending.get(request_id)
                if future is not None and not future.done():
                    future.set_result(message)
    except WebSocketDisconnect:
        logger.info("Phone tunnel disconnected")
    except Exception:
        logger.exception("Tunnel receive loop failed")
    finally:
        async with tunnel_lock:
            if active_tunnel is websocket:
                active_tunnel = None
                tunnel_ready.clear()


@app.post("/")
async def yandex_webhook(request: Request):
    if not TUNNEL_TOKEN:
        return JSONResponse(
            {"response": {"text": "Шлюз ещё не настроен."}, "version": "1.0"},
            status_code=503,
        )

    try:
        body: Any = await request.json()
    except Exception:
        return JSONResponse({"error": "Expected a JSON request body"}, status_code=400)

    # A cold Render instance may wake before the phone has reconnected.
    if active_tunnel is None:
        try:
            await asyncio.wait_for(tunnel_ready.wait(), timeout=TUNNEL_WAIT_SECONDS)
        except asyncio.TimeoutError:
            return JSONResponse(
                {"error": "Телефонный сервер временно недоступен. Повторите запрос."},
                status_code=503,
                headers={"Retry-After": "5"},
            )

    ws = active_tunnel
    if ws is None:
        return JSONResponse({"error": "Tunnel is not connected"}, status_code=503)

    request_id = uuid.uuid4().hex
    loop = asyncio.get_running_loop()
    future = loop.create_future()
    pending[request_id] = future

    try:
        async with send_lock:
            # Re-check after acquiring the lock: the phone may have disconnected.
            if active_tunnel is not ws:
                raise RuntimeError("Phone tunnel disconnected")
            await ws.send_json({"type": "request", "id": request_id, "body": body})

        result = await asyncio.wait_for(future, timeout=REQUEST_TIMEOUT_SECONDS)
        status_code = int(result.get("status_code", 200))
        response_body = result.get("json_body")
        if response_body is None:
            response_body = {"error": "Phone returned an empty response"}
        return JSONResponse(content=response_body, status_code=status_code)

    except asyncio.TimeoutError:
        logger.warning("Phone response timed out for request %s", request_id)
        return JSONResponse(
            {"error": "Время ожидания ответа смартфона истекло."},
            status_code=504,
        )
    except Exception:
        logger.exception("Could not forward webhook request to phone")
        return JSONResponse({"error": "Phone tunnel is unavailable"}, status_code=503)
    finally:
        pending.pop(request_id, None)
        if not future.done():
            future.cancel()
