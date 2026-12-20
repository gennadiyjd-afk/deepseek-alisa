import asyncio
import logging
import os
import time
import uuid
from typing import Any

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("deepseek_alisa_gateway")

app = FastAPI(title="DeepSeek Alice Tunnel Gateway")

TUNNEL_TOKEN = os.getenv("TUNNEL_TOKEN", "")
# The complete webhook must finish comfortably before Yandex Dialogs' timeout.
WEBHOOK_BUDGET_SECONDS = float(os.getenv("WEBHOOK_BUDGET_SECONDS", "3.75"))
TUNNEL_WAIT_SECONDS = float(os.getenv("TUNNEL_WAIT_SECONDS", "0.5"))

active_tunnel: WebSocket | None = None
tunnel_lock = asyncio.Lock()
send_lock = asyncio.Lock()
tunnel_ready = asyncio.Event()
pending: dict[str, asyncio.Future] = {}


def yandex_fallback(body: Any, message: str) -> dict:
    """Return a valid, short Alice webhook response when the phone is unavailable."""
    if not isinstance(body, dict):
        body = {}

    session = body.get("session")
    if not isinstance(session, dict):
        session = {}

    state = body.get("state")
    if not isinstance(state, dict):
        state = {}
    session_state = state.get("session")
    if not isinstance(session_state, dict):
        session_state = {}
    history = session_state.get("history", [])
    if not isinstance(history, list):
        history = []

    return {
        "version": body.get("version") or "1.0",
        "session": session,
        "response": {
            "text": message,
            "end_session": False,
        },
        "session_state": {"history": history[-4:]},
    }


@app.get("/health")
@app.head("/health")
async def health():
    # Health stays green while the phone is offline; UptimeRobot checks Render only.
    return {"status": "ok", "tunnel_connected": active_tunnel is not None}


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
    started = time.monotonic()
    deadline = started + WEBHOOK_BUDGET_SECONDS
    trace_id = uuid.uuid4().hex[:8]
    stage = "read_request"
    request_id: str | None = None
    future: asyncio.Future | None = None
    body: Any = {}

    logger.info(
        "Webhook[%s] received; budget=%.3fs tunnel_connected=%s",
        trace_id, WEBHOOK_BUDGET_SECONDS, active_tunnel is not None,
    )

    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Expected a JSON request body"}, status_code=400)

    if not isinstance(body, dict):
        return JSONResponse({"error": "Expected a JSON object"}, status_code=400)

    if not TUNNEL_TOKEN:
        return JSONResponse(
            yandex_fallback(body, "Навык временно недоступен. Попробуйте ещё раз."),
            status_code=200,
        )

    try:
        # Allow a brief reconnect window, but count it against the single total budget.
        if active_tunnel is None:
            stage = "wait_for_tunnel"
            wait_started = time.monotonic()
            remaining = deadline - wait_started
            wait_for_tunnel = min(TUNNEL_WAIT_SECONDS, max(0.0, remaining))
            logger.info(
                "Webhook[%s] tunnel absent; waiting up to %.3fs (remaining=%.3fs)",
                trace_id, wait_for_tunnel, max(0.0, remaining),
            )
            if wait_for_tunnel <= 0:
                raise asyncio.TimeoutError
            await asyncio.wait_for(tunnel_ready.wait(), timeout=wait_for_tunnel)
            logger.info(
                "Webhook[%s] tunnel became ready after %.3fs",
                trace_id, time.monotonic() - wait_started,
            )

        ws = active_tunnel
        if ws is None:
            raise ConnectionError("Phone tunnel is not connected")

        request_id = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        pending[request_id] = future

        stage = "wait_for_send_lock"
        lock_wait_started = time.monotonic()
        async with send_lock:
            lock_wait = time.monotonic() - lock_wait_started
            logger.info("Webhook[%s] send_lock acquired after %.3fs", trace_id, lock_wait)
            if active_tunnel is not ws:
                raise ConnectionError("Phone tunnel disconnected before forwarding")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError
            stage = "send_to_phone"
            send_started = time.monotonic()
            await asyncio.wait_for(
                ws.send_json({"type": "request", "id": request_id, "body": body}),
                timeout=remaining,
            )
            logger.info(
                "Webhook[%s] request forwarded to phone; send=%.3fs elapsed=%.3fs",
                trace_id, time.monotonic() - send_started, time.monotonic() - started,
            )

        stage = "wait_for_phone_response"
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise asyncio.TimeoutError

        response_wait_started = time.monotonic()
        logger.info(
            "Webhook[%s] waiting for phone response; remaining=%.3fs",
            trace_id, remaining,
        )
        result = await asyncio.wait_for(future, timeout=remaining)
        logger.info(
            "Webhook[%s] phone response received after %.3fs; total=%.3fs",
            trace_id, time.monotonic() - response_wait_started,
            time.monotonic() - started,
        )
        stage = "validate_phone_response"
        status_code = int(result.get("status_code", 200))
        response_body = result.get("json_body")

        # Alice expects a normal webhook response, not an upstream HTTP error.
        if status_code != 200 or not isinstance(response_body, dict):
            logger.warning("Phone returned unusable response: status=%s", status_code)
            return JSONResponse(
                yandex_fallback(body, "Не удалось получить ответ. Попробуйте повторить вопрос."),
                status_code=200,
            )

        if "response" not in response_body or "version" not in response_body:
            logger.warning("Phone response does not match Alice webhook format")
            return JSONResponse(
                yandex_fallback(body, "Получен некорректный ответ. Попробуйте ещё раз."),
                status_code=200,
            )

        logger.info("Webhook[%s] completed successfully in %.3fs", trace_id, time.monotonic() - started)
        return JSONResponse(content=response_body, status_code=200)

    except asyncio.TimeoutError:
        elapsed = time.monotonic() - started
        logger.warning(
            "Webhook[%s] TIMEOUT stage=%s elapsed=%.3fs budget=%.3fs "
            "tunnel_connected=%s request_id=%s",
            trace_id, stage, elapsed, WEBHOOK_BUDGET_SECONDS,
            active_tunnel is not None, request_id,
        )
        return JSONResponse(
            yandex_fallback(body, "Ответ задерживается. Пожалуйста, повторите запрос."),
            status_code=200,
        )
    except Exception:
        logger.exception(
            "Webhook[%s] failed at stage=%s after %.3fs",
            trace_id, stage, time.monotonic() - started,
        )
        return JSONResponse(
            yandex_fallback(body, "Связь со смартфоном временно отсутствует. Попробуйте ещё раз."),
            status_code=200,
        )
    finally:
        if request_id is not None:
            pending.pop(request_id, None)
        if future is not None and not future.done():
            future.cancel()
