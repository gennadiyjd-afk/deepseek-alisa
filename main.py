import os
import json
import time
import asyncio
import uuid
import logging
import threading
import re
import xml.etree.ElementTree as ET
from html.parser import HTMLParser
from html import escape as html_escape
from urllib.parse import urlsplit, parse_qs
import hmac
import hashlib
from concurrent.futures import ThreadPoolExecutor

import requests
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, Response, RedirectResponse, PlainTextResponse
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

from rutextnorm import normalize_russian

app = FastAPI(telemetry={"tracing": False, "metrics": False, "logs": False})

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("deepseek_alisa")

API_URL = "https://routerapi.ru/api/v1/chat/completions"
API_KEY = os.getenv("ROUTER_API_KEY")

TAVILY_URL = "https://api.tavily.com/search"
TAVILY_KEY = os.getenv("TAVILY_API_KEY")

# Yandex Search API is the primary web search provider.
YANDEX_API_KEY = os.getenv("YANDEX_API_KEY", "")
YANDEX_FOLDER_ID = os.getenv("YANDEX_FOLDER_ID", "b1g6bcieampgfmvqn8v6")

executor = ThreadPoolExecutor(max_workers=2)
search_jobs = {}
# Последний прерванный многочастный ответ сохраняется отдельно,
# чтобы короткое случайное сообщение не уничтожало контекст продолжения.
interrupted_jobs = {}
# Последний полностью сгенерированный ответ для каждой пользовательской сессии.
# Нужен для повтора без нового обращения к DeepSeek даже после завершения чтения.
latest_answers = {}
# Два последних полностью готовых ответа для голосового повтора.
# Порядок: [последний, предыдущий]. Не смешивается с архивом тем/прерванных задач.
completed_answers = {}
MAX_COMPLETED_ANSWERS = 2
MAX_CONVERSATION_TOPICS = 2
jobs_lock = threading.RLock()
# Serializes bridge continue/stop HTTP calls so a late timer cannot restart
# playback after a newer webhook interruption has already stopped the bridge.
bridge_operation_lock = threading.Lock()

# Небольшой серверный кэш снижает число одинаковых запросов к погодным API.
WEATHER_CACHE = {}
WEATHER_FAILURE_CACHE = {}
WEATHER_CACHE_LOCK = threading.Lock()

# Upstash Redis REST: persistent storage for pending and interrupted answers.
UPSTASH_REDIS_REST_URL = os.getenv("UPSTASH_REDIS_REST_URL", "").rstrip("/")
UPSTASH_REDIS_REST_TOKEN = os.getenv("UPSTASH_REDIS_REST_TOKEN", "")
REDIS_STATE_KEY = "deepseek-alisa:conversation-jobs:v1"
# Отдельный постоянный архив: эти ключи не входят в очищаемое состояние диалога.
SAVED_ANSWERS_LATEST_KEY = "deepseek-alisa:saved-answers:latest:v1"
SAVED_ANSWERS_LIST_KEY = "deepseek-alisa:saved-answers:archive:v1"
SAVED_ANSWERS_MAX_ITEMS = 100
SAVED_ANSWERS_ACCESS_TOKEN = os.getenv("SAVED_ANSWERS_ACCESS_TOKEN", "")
SAVED_ANSWERS_AUTH_READY = len(SAVED_ANSWERS_ACCESS_TOKEN) >= 12
SAVED_ANSWERS_COOKIE = "deepseek_saved_access"
REDIS_STATE_LOCK = threading.Lock()
REDIS_AVAILABLE = bool(UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN)
# Отдельное постоянное состояние режима «Живой разговор».
# Оно намеренно не входит в REDIS_STATE_KEY и не очищается при session.new.
LIVE_CHAT_REDIS_PREFIX = "deepseek-alisa:live-chat:v1:"
LIVE_CHAT_HISTORY_LIMIT = 24  # 12 пар user/assistant
LIVE_CHAT_MEMORY = {}  # fallback, если Redis временно не настроен
LIVE_CHAT_LOCK = threading.RLock()

# Необязательный мост к личной Яндекс Станции.
# Для запуска навыка используется Quasar text_action, а не phrase_action.
TTS_BRIDGE_URL = os.getenv("TTS_BRIDGE_URL", "").rstrip("/")
TTS_BRIDGE_SECRET = os.getenv("TTS_BRIDGE_SECRET", "")
AUTO_WAIT_COMMAND = "Алиса, я жду"
AUTO_WAIT_INITIAL_DELAY = 7
AUTO_WAIT_REPEAT_INTERVAL = 10
AUTO_WAIT_COMMAND_COOLDOWN = 15


def wake_tts_bridge_on_skill_launch():
    """Пробуждает TTS-мост в фоне и повторяет запрос, пока Render запускается."""
    if not TTS_BRIDGE_URL:
        logger.info("TTS bridge wake skipped: bridge URL is not configured")
        return

    def run():
        deadline = time.monotonic() + 90
        attempt = 0
        while time.monotonic() < deadline:
            attempt += 1
            try:
                response = requests.get(
                    f"{TTS_BRIDGE_URL}/health",
                    timeout=(5, 10),
                )
                if response.status_code == 200:
                    try:
                        start_response = requests.post(
                            f"{TTS_BRIDGE_URL}/api/bridge/session/start",
                            headers={"X-Bridge-Secret": TTS_BRIDGE_SECRET},
                            timeout=8,
                        )
                        start_response.raise_for_status()
                    except Exception:
                        logger.exception("Could not activate TTS bridge session")
                    logger.info(
                        "TTS bridge wake completed: HTTP 200 on attempt %s",
                        attempt,
                    )
                    return
                logger.warning(
                    "TTS bridge is not ready yet: HTTP %s on attempt %s",
                    response.status_code,
                    attempt,
                )
                # Повторяем только временные ошибки запуска/шлюза.
                if response.status_code not in (408, 425, 429) and response.status_code < 500:
                    return
            except requests.RequestException as exc:
                logger.warning(
                    "TTS bridge wake attempt %s failed: %s",
                    attempt,
                    exc,
                )

            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(5, remaining))

        logger.error(
            "TTS bridge did not become ready within 90 seconds (%s attempts)",
            attempt,
        )

    threading.Thread(
        target=run,
        daemon=True,
        name="tts-bridge-wake-on-launch",
    ).start()


def send_bridge_wait_command(job_key, job_id):
    """Передаёт станции команду навыку и не произносит её как обычную фразу."""
    if not TTS_BRIDGE_URL or not TTS_BRIDGE_SECRET:
        logger.warning("Automatic wait command skipped: TTS bridge is not configured")
        return False

    # Новая задача могла появиться после того, как предыдущая реплика
    # остановила мост. Перед первой командой ожидания обязательно снова
    # разрешаем автоматические команды моста.
    if not activate_tts_bridge_session():
        logger.warning("Automatic wait command skipped: bridge session is inactive")
        return False

    now = time.time()
    with jobs_lock:
        current = search_jobs.get(job_key)
        if (
            not current
            or current.get("job_id") != job_id
            or not current.get("auto_delivery")
            or current.get("status") not in ("pending", "ready")
        ):
            return False

        # Если первый фрагмент уже выдан, повторная автоматическая команда
        # не должна случайно запросить следующий фрагмент ответа.
        if current.get("status") == "ready" and int(current.get("part_index", 0)) > 0:
            return False

        last_sent = float(current.get("auto_wait_last_sent_at", 0) or 0)
        cooldown = float(
            current.get("auto_wait_command_cooldown", AUTO_WAIT_COMMAND_COOLDOWN)
        )
        if now - last_sent < cooldown:
            return False

        current["auto_wait_last_sent_at"] = now
        persist_job_maps()

    try:
        response = requests.post(
            f"{TTS_BRIDGE_URL}/api/bridge/command",
            headers={"X-Bridge-Secret": TTS_BRIDGE_SECRET},
            json={"text": AUTO_WAIT_COMMAND},
            timeout=25,
        )
        response.raise_for_status()
        logger.info("Automatic text_action command sent for job %s", job_id[:8])
        return True
    except Exception:
        logger.exception("Could not send automatic text_action wait command")
        with jobs_lock:
            current = search_jobs.get(job_key)
            if current and current.get("job_id") == job_id:
                if current.get("auto_wait_last_sent_at") == now:
                    current["auto_wait_last_sent_at"] = 0
                    persist_job_maps()
        return False


def monitor_delayed_job(job_key, job_id):
    """Запускает проверку навыка после индивидуальной задержки задачи."""
    def run():
        with jobs_lock:
            current = search_jobs.get(job_key)
            if not current or current.get("job_id") != job_id:
                return
            initial_delay = float(
                current.get("auto_wait_initial_delay", AUTO_WAIT_INITIAL_DELAY)
            )
        time.sleep(max(0, initial_delay))        
        while True:
            with jobs_lock:
                current = search_jobs.get(job_key)
                if (
                    not current
                    or current.get("job_id") != job_id
                    or not current.get("auto_delivery")
                ):
                    return
                status = current.get("status")
                part_index = int(current.get("part_index", 0))

            if status == "ready":
                if part_index == 0:
                    send_bridge_wait_command(job_key, job_id)
                return
            if status != "pending":
                return

            send_bridge_wait_command(job_key, job_id)
            time.sleep(AUTO_WAIT_REPEAT_INTERVAL)

    threading.Thread(
        target=run,
        daemon=True,
        name=f"auto-wait-{job_id[:8]}",
    ).start()


def auto_deliver_ready_job(job_key, job_id):
    """Когда фоновый ответ готов, вызывает навык через text_action."""
    with jobs_lock:
        current = search_jobs.get(job_key)
        if (
            not current
            or current.get("job_id") != job_id
            or current.get("auto_delivery_thread_started")
        ):
            return
        current["auto_delivery_thread_started"] = True
        persist_job_maps()

    def run():
        
        # Используем индивидуальную задержку задачи.
        with jobs_lock:
            current = search_jobs.get(job_key)
            if not current or current.get("job_id") != job_id:
                return
            started_at = float(current.get("auto_wait_started_at", time.time()) or time.time())
            initial_delay = float(
                current.get("auto_wait_initial_delay", AUTO_WAIT_INITIAL_DELAY)
            )
            retry_interval = float(
                current.get("auto_delivery_retry_interval", 5)
            )
        first_command_at = started_at + initial_delay
        
        
        time.sleep(max(0, first_command_at - time.time()))

        # Если в это время уже была отправлена команда ожидания, ждём окончания
        # короткого интервала защиты от повторного запроса следующей части.
        for attempt in range(6):
            with jobs_lock:
                current = search_jobs.get(job_key)
                if (
                    not current
                    or current.get("job_id") != job_id
                    or not current.get("auto_delivery")
                    or current.get("status") != "ready"
                    or int(current.get("part_index", 0)) > 0
                ):
                    return
            if send_bridge_wait_command(job_key, job_id):
                return
            time.sleep(max(0.2, retry_interval))

    threading.Thread(
        target=run,
        daemon=True,
        name=f"auto-deliver-{job_id[:8]}",
    ).start()



def send_bridge_continue_command(job_key, job_id, expected_generation=None):
    """Просит активный навык выдать следующую часть готового ответа."""
    diag_id = uuid.uuid4().hex[:10]
    if not TTS_BRIDGE_URL or not TTS_BRIDGE_SECRET:
        logger.warning("DIAG continue[%s] skipped: bridge is not configured", diag_id)
        return False
    logger.info("DIAG continue[%s] waiting bridge_operation_lock job=%s generation=%s", diag_id, job_id[:8], expected_generation)
    lock_wait_started = time.monotonic()
    with bridge_operation_lock:
        logger.info("DIAG continue[%s] acquired bridge_operation_lock wait=%.3fs", diag_id, time.monotonic() - lock_wait_started)
        with jobs_lock:
            current = search_jobs.get(job_key)
            valid = bool(
                current
                and current.get("job_id") == job_id
                and current.get("status") == "ready"
                and not current.get("auto_reading_paused")
                and current.get("auto_reading")
                and (expected_generation is None or int(current.get("auto_next_generation", 0)) == expected_generation)
            )
            if not valid:
                logger.info("DIAG continue[%s] rejected by state check job=%s expected_generation=%s", diag_id, job_id[:8], expected_generation)
                return False
        try:
            logger.info("DIAG continue[%s] POST bridge command BEGIN job=%s", diag_id, job_id[:8])
            response = requests.post(
                f"{TTS_BRIDGE_URL}/api/bridge/command",
                headers={"X-Bridge-Secret": TTS_BRIDGE_SECRET, "X-Diag-Trace": diag_id},
                json={"text": "Алиса, продолжи", "diag_id": diag_id},
                timeout=25,
            )
            logger.info("DIAG continue[%s] POST bridge command END http=%s", diag_id, response.status_code)
            response.raise_for_status()
            logger.info("Automatic continuation command sent for job %s", job_id[:8])
            return True
        except Exception:
            logger.exception("DIAG continue[%s] bridge command failed", diag_id)
            return False


def schedule_auto_next_part(job_key, job_id, part_text, pause_after_seconds=0.0):
    """Ждёт расчётную длительность чтения и дополнительную паузу; старые таймеры игнорируются."""
    # Расчёт времени чтения: 19 символов в секунду + 0,5 секунды запаса.
    # Для заголовка новости дополнительно выдерживаем 1 секунду после чтения.
    estimated_seconds = max(4.0, len(str(part_text or "")) / 18.0 + 1.0)
    estimated_seconds += max(0.0, float(pause_after_seconds or 0.0))
    with jobs_lock:
        current = search_jobs.get(job_key)
        if not current or current.get("job_id") != job_id:
            return
        generation = int(current.get("auto_next_generation", 0)) + 1
        current["auto_next_generation"] = generation
        persist_job_maps()

    def run():
        timer_started = time.monotonic()
        logger.info("DIAG timer[%s] scheduled delay=%.3fs job=%s generation=%s text_len=%s", job_id[:8], estimated_seconds, job_id[:8], generation, len(str(part_text or "")))
        time.sleep(estimated_seconds)
        logger.info("DIAG timer[%s] FIRED after=%.3fs generation=%s", job_id[:8], time.monotonic() - timer_started, generation)
        with jobs_lock:
            current = search_jobs.get(job_key)
            valid = bool(
                current
                and current.get("job_id") == job_id
                and int(current.get("auto_next_generation", 0)) == generation
                and current.get("status") == "ready"
                and not current.get("auto_reading_paused")
                and current.get("auto_reading")
                and not current.get("auto_next_thread_started")
            )
            if not valid:
                state = None if not current else {
                    "job_match": current.get("job_id") == job_id,
                    "generation": current.get("auto_next_generation"),
                    "status": current.get("status"),
                    "paused": current.get("auto_reading_paused"),
                    "auto_reading": current.get("auto_reading"),
                    "thread_started": current.get("auto_next_thread_started"),
                }
                logger.info("DIAG timer[%s] CANCELLED state=%s", job_id[:8], state)
                return
            current["auto_next_thread_started"] = True
            persist_job_maps()
        logger.info("DIAG timer[%s] state check PASSED; sending continuation", job_id[:8])
        try:
            send_bridge_continue_command(job_key, job_id, generation)
        finally:
            with jobs_lock:
                current = search_jobs.get(job_key)
                if current and current.get("job_id") == job_id:
                    current["auto_next_thread_started"] = False
                    persist_job_maps()

    threading.Thread(
        target=run, daemon=True, name=f"auto-next-{job_id[:8]}"
    ).start()


def schedule_final_part_cleanup(job_key, job_id, part_text):
    """Удаляет задачу только после предполагаемого окончания последней части."""
    delay = max(4.0, len(str(part_text or "")) / 12.0 + 2.5)

    def run():
        time.sleep(delay)
        with jobs_lock:
            current = search_jobs.get(job_key)
            if (
                not current
                or current.get("job_id") != job_id
                or not current.get("last_part_playing")
                or current.get("auto_reading_paused")
            ):
                return
            original_text = current.get("user_text", "")
            original_history = current.get("history", [])
            complete_answer = current.get("answer", "")
            search_jobs.pop(job_key, None)
            history = original_history[-3:] + [
                {"role": "user", "content": original_text[:400]},
                {"role": "assistant", "content": complete_answer[:400]},
            ]
            persist_job_maps()
            current["completed_history"] = history

    threading.Thread(
        target=run, daemon=True, name=f"auto-finalize-{job_id[:8]}"
    ).start()


def redis_command(command):
    """Executes one Upstash Redis REST command; never logs credentials."""
    if not REDIS_AVAILABLE:
        raise RuntimeError("Upstash Redis environment variables are missing")
    response = requests.post(
        UPSTASH_REDIS_REST_URL,
        headers={
            "Authorization": f"Bearer {UPSTASH_REDIS_REST_TOKEN}",
            "Content-Type": "application/json",
        },
        json=command,
        timeout=5,
    )
    response.raise_for_status()
    payload = response.json()
    if payload.get("error"):
        raise RuntimeError("Upstash Redis command failed")
    return payload.get("result")


def persist_latest_answer(answer, user_text=""):
    """Сохраняет текущий выбранный полный ответ отдельно от рабочих задач."""
    text = str(answer or "").strip()
    if not text or not REDIS_AVAILABLE:
        return False
    record = {
        "id": uuid.uuid4().hex,
        "created_at": int(time.time()),
        "question": str(user_text or "").strip()[:500],
        "answer": text,
    }
    try:
        redis_command([
            "SET", SAVED_ANSWERS_LATEST_KEY,
            json.dumps(record, ensure_ascii=False, separators=(",", ":")),
        ])
        return True
    except Exception as exc:
        logger.warning("Could not persist latest answer for saving: %s", exc)
        return False


def save_latest_answer_to_archive():
    """Добавляет текущий выбранный ответ в отдельный постоянный архив Redis."""
    if not REDIS_AVAILABLE:
        return False
    try:
        raw = redis_command(["GET", SAVED_ANSWERS_LATEST_KEY])
        if not raw:
            return None
        record = json.loads(raw)
        if not isinstance(record, dict) or not str(record.get("answer") or "").strip():
            return None
        record["saved_at"] = int(time.time())
        record["id"] = uuid.uuid4().hex
        serialized = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        redis_command(["LPUSH", SAVED_ANSWERS_LIST_KEY, serialized])
        redis_command(["LTRIM", SAVED_ANSWERS_LIST_KEY, 0, SAVED_ANSWERS_MAX_ITEMS - 1])
        return True
    except Exception as exc:
        logger.warning("Could not archive latest answer in Redis: %s", exc)
        return False


def saved_answers_authorized(request):
    configured = SAVED_ANSWERS_ACCESS_TOKEN
    supplied = request.cookies.get(SAVED_ANSWERS_COOKIE, "")
    return bool(SAVED_ANSWERS_AUTH_READY and supplied and hmac.compare_digest(supplied, configured))


def saved_answers_login_page(message=""):
    safe_message = html_escape(message)
    return """<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Сохранённые ответы</title><style>
body{font-family:system-ui,-apple-system,sans-serif;max-width:620px;margin:12vh auto;padding:24px;color:#202124;background:#f7f7f7}
main{background:white;padding:24px;border-radius:16px;box-shadow:0 2px 16px #0001}h1{font-size:1.5rem}input,button{box-sizing:border-box;width:100%;padding:14px;margin-top:12px;font-size:1rem;border-radius:9px;border:1px solid #bbb}button{background:#202124;color:white;border:0}p{color:#a33}
</style></head><body><main><h1>Сохранённые ответы</h1>
<p>Введите пароль доступа к архиву.</p><form method="post" action="/saved/login" autocomplete="on">
<label for="saved-username">Имя пользователя</label>
<input id="saved-username" type="text" name="username" value="Архив" autocomplete="username" required>
<label for="saved-password">Пароль</label>
<input id="saved-password" type="password" name="password" autocomplete="current-password" required placeholder="Пароль доступа">
<button type="submit">Открыть архив</button></form><p>""" + safe_message + """</p></main></body></html>"""


def render_saved_answers(records):
    cards = []
    for record in records:
        if not isinstance(record, dict):
            continue
        entry_id = str(record.get("id") or "")
        if not re.fullmatch(r"[a-f0-9]{32}", entry_id):
            continue
        question = html_escape(str(record.get("question") or "Без названия"))
        answer = html_escape(str(record.get("answer") or ""))
        created = (datetime.fromtimestamp(int(record.get("saved_at") or record.get("created_at") or 0), tz=timezone.utc) + timedelta(hours=3)).strftime("%d.%m.%Y %H:%M")
        cards.append(
            '<article><div class="meta">' + html_escape(created) + '</div><h2>' + question + '</h2>'
            '<details><summary>Открыть текст ответа</summary><pre>' + answer + '</pre></details>'
            '<a href="/saved/download/' + entry_id + '">Скачать TXT</a>'
            '<form method="post" action="/saved/delete/' + entry_id + '" '
            'onsubmit="return confirm(&quot;Удалить этот ответ из архива?&quot;)">'
            '<button class="delete-button" type="submit">Удалить</button></form></article>'
        )
    body = "".join(cards) if cards else "<p>Пока нет сохранённых ответов.</p>"
    return """<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Сохранённые ответы</title><style>
body{font-family:system-ui,-apple-system,sans-serif;max-width:850px;margin:24px auto;padding:0 14px;color:#202124;background:#f7f7f7}
header,article{background:white;padding:18px 20px;border-radius:14px;margin:12px 0;box-shadow:0 1px 8px #0000000d}
h1{font-size:1.5rem}h2{font-size:1.08rem;margin:8px 0 14px}.meta{font-size:.85rem;color:#666}pre{white-space:pre-wrap;overflow-wrap:anywhere;font:inherit;line-height:1.5}a{display:inline-block;margin-top:14px;color:#1458a6}
button{padding:9px 14px;border:0;border-radius:8px;background:#333;color:#fff;cursor:pointer}
form{display:inline}.delete-button{margin-left:12px;background:#8b2525}
.clear-form{display:inline-block;margin:10px 10px 0 0}.clear-button{background:#8b2525}
</style></head><body><header><h1>Сохранённые ответы</h1><p>Последние 100 сохранений</p>
<form class="clear-form" method="post" action="/saved/clear" onsubmit="return confirm('Удалить ВСЕ сохранённые ответы? Это действие нельзя отменить.')">
<button class="clear-button" type="submit">Очистить весь архив</button></form>
<form method="post" action="/saved/logout"><button type="submit">Выйти</button></form></header>""" + body + "</body></html>"

def normalize_live_chat_command(text):
    command = normalize_command(str(text or ""))
    command = " ".join(re.sub(r"[^a-zа-я0-9 ]+", " ", command).split())
    return command


def is_live_chat_start_command(text):
    command = normalize_live_chat_command(text)
    return command in {
        "давай поговорим",
        "алиса давай поговорим",
        "начнем разговор",
        "начни разговор",
    }


def is_live_chat_end_command(text):
    command = normalize_live_chat_command(text)
    return command in {
        "вернись в режим ответов",
        "алиса вернись в режим ответов",
    }


def live_chat_redis_key(job_key):
    digest = hashlib.sha256(str(job_key).encode("utf-8")).hexdigest()
    return LIVE_CHAT_REDIS_PREFIX + digest


def load_live_chat_state(job_key):
    """Загружает отдельную историю живого разговора, не затрагивая обычные задачи."""
    key = str(job_key)
    with LIVE_CHAT_LOCK:
        if not REDIS_AVAILABLE:
            state = LIVE_CHAT_MEMORY.get(key)
            return dict(state) if isinstance(state, dict) else None
        try:
            raw = redis_command(["GET", live_chat_redis_key(key)])
            if not raw:
                return None
            state = json.loads(raw)
            if not isinstance(state, dict):
                return None
            if not isinstance(state.get("messages"), list):
                state["messages"] = []
            return state
        except Exception as exc:
            logger.warning("Live-chat Redis load failed: %s", exc)
            state = LIVE_CHAT_MEMORY.get(key)
            return dict(state) if isinstance(state, dict) else None


def save_live_chat_state(job_key, state):
    key = str(job_key)
    safe_state = dict(state)
    safe_state["messages"] = [
        {"role": item.get("role"), "content": str(item.get("content") or "")[:4000]}
        for item in safe_state.get("messages", [])
        if isinstance(item, dict) and item.get("role") in ("user", "assistant")
    ][-LIVE_CHAT_HISTORY_LIMIT:]
    safe_state["updated_at"] = int(time.time())
    with LIVE_CHAT_LOCK:
        LIVE_CHAT_MEMORY[key] = safe_state
        if not REDIS_AVAILABLE:
            return True
        try:
            redis_command([
                "SET",
                live_chat_redis_key(key),
                json.dumps(safe_state, ensure_ascii=False, separators=(",", ":")),
            ])
            return True
        except Exception as exc:
            logger.warning("Live-chat Redis save failed: %s", exc)
            return False


def delete_live_chat_state(job_key):
    key = str(job_key)
    with LIVE_CHAT_LOCK:
        LIVE_CHAT_MEMORY.pop(key, None)
        if not REDIS_AVAILABLE:
            return True
        try:
            redis_command(["DEL", live_chat_redis_key(key)])
            return True
        except Exception as exc:
            logger.warning("Live-chat Redis delete failed: %s", exc)
            return False


def build_live_chat_messages(user_text, history, starting=False):
    """Формирует независимые инструкции и историю живого разговора."""
    today_moscow = datetime.now(ZoneInfo("Europe/Moscow")).strftime("%d.%m.%Y")
    system_text = (
        "Ты — DeepSeek Алиса, голосовой ИИ-помощник для навыка Яндекс Алисы. "
        f"Сегодняшняя дата по московскому времени: {today_moscow}. "
        "Если пользователь спрашивает сегодняшнюю дату или год, отвечай по этой дате. "
        "Если спрашивают имя, отвечай: «Я твой интеллектуальный помощник DeepSeek Алиса». "
        "Всегда говори о себе в женском роде. Обращайся к собеседнику на «ты». "
        "Отвечай только по-русски. Не называй себя ChatGPT или OpenAI. "
        "Веди естественную непрерывную беседу и учитывай предыдущие реплики. "
        "Не приветствуй и не представляйся повторно. "
        "Каждый ответ — одна короткая, законченная разговорная реплика. "
        "Ориентир — 350–400 символов вместе с пробелами, обычно 2–4 предложения. "
        "Отвечай живо и по существу. Не составляй списки и не развивай длинные рассуждения. "
        "Если тема требует подробностей, изложи главную мысль и дождись уточняющего вопроса. "
        "Не начинай новое предложение, если основная мысль уже изложена. "
        "Не обрывай ответ на полуслове или посреди мысли. "
        "Не упоминай технические команды, Redis или устройство навыка."
    )
    if starting:
        system_text += (
            " Это начало разговора. Не предлагай темы самостоятельно. "
            "Скажи: «Конечно! О чём сегодня поговорим?» и дождись ответа пользователя."
        )

    messages = [{"role": "system", "content": system_text}]
    for item in history[-LIVE_CHAT_HISTORY_LIMIT:]:
        if isinstance(item, dict) and item.get("role") in ("user", "assistant"):
            messages.append({
                "role": item["role"],
                "content": str(item.get("content") or "")[:4000],
            })
    messages.append({"role": "user", "content": user_text})
    return messages

def limit_live_chat_answer(text, max_chars=450):
    """Ограничивает реплику живого разговора одним коротким блоком."""
    text = str(text or "").strip()
    if len(text) <= max_chars:
        return text

    shortened = text[:max_chars]
    sentence_end = max(
        shortened.rfind("."),
        shortened.rfind("!"),
        shortened.rfind("?"),
        shortened.rfind("…"),
    )
    if sentence_end >= int(max_chars * 0.55):
        return shortened[:sentence_end + 1].rstrip()

    return shortened.rsplit(" ", 1)[0].rstrip(" ,;:") + "…"
def split_live_stream_buffer(buffer, force=False, chunk_size=150):
    """Выделяет короткие законченные фрагменты потока для ранней озвучки."""
    text = str(buffer or "")
    ready = []
    pending = ""
    sentence_end = re.compile(r"[.!?…]+(?:[»”’\"')\]]*)\s+")

    while True:
        match = sentence_end.search(text)
        if not match:
            break
        sentence = text[:match.end()].strip()
        text = text[match.end():]
        if not sentence:
            continue
        if pending and len(pending) + 1 + len(sentence) > chunk_size:
            ready.append(pending.strip())
            pending = ""
        if len(sentence) > chunk_size:
            words = sentence.split()
            piece = ""
            for word in words:
                candidate = (piece + " " + word).strip()
                if piece and len(candidate) > chunk_size:
                    if pending:
                        ready.append(pending.strip())
                        pending = ""
                    ready.append(piece.strip())
                    piece = word
                    if len(piece) > chunk_size:
                        ready.append(piece[:chunk_size])
                        piece = piece[chunk_size:]
                else:
                    piece = candidate
            if piece:
                if pending and len(pending) + 1 + len(piece) <= chunk_size:
                    pending = (pending + " " + piece).strip()
                else:
                    if pending:
                        ready.append(pending.strip())
                    pending = piece
        else:
            pending = (pending + " " + sentence).strip()
        # Каждое законченное предложение можно озвучивать сразу.
        if pending:
            ready.append(pending.strip())
            pending = ""

    if force:
        tail = text.strip()
        if tail:
            if pending and len(pending) + 1 + len(tail) <= chunk_size:
                pending = (pending + " " + tail).strip()
            else:
                if pending:
                    ready.append(pending.strip())
                pending = tail
        if pending:
            ready.append(pending.strip())
        return ready, ""

    # Не держим бесконечно длинное предложение без точки.
    if len(text) >= chunk_size:
        cut = text.rfind(" ", 0, chunk_size + 1)
        if cut <= 100:
            cut = chunk_size
        if cut > 0:
            piece = text[:cut].strip()
            text = text[cut:].lstrip()
            if pending:
                ready.append(pending.strip())
                pending = ""
            if piece:
                ready.append(piece)

    # Сохраняем пробел на границе сетевых порций: иначе слова,
    # пришедшие в соседних SSE-событиях, могут склеиться.
    remaining = (pending + " " + text) if pending and text else (pending or text)
    return ready, remaining.lstrip()


def ask_ai_stream(messages, on_chunk, timeout=60, max_tokens=700):
    """Читает OpenAI-compatible SSE-поток RouterAPI и передаёт готовые фрагменты."""
    if not API_KEY:
        raise RuntimeError("ROUTER_API_KEY is missing")

    response = requests.post(
        API_URL,
        headers={
            "Authorization": f"Bearer {API_KEY}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
        },
        json={
            "model": "deepseek/deepseek-v4-flash",
            "messages": messages,
            "thinking": {"type": "disabled"},
            "max_tokens": max_tokens,
            "stream": True,
        },
        stream=True,
        timeout=(10, timeout),
    )
    response.raise_for_status()
    buffer = ""
    full_answer = []
    finish_reason = None
    try:
        for raw_line in response.iter_lines(decode_unicode=False):
            if not raw_line:
                continue
            line = raw_line.decode("utf-8", errors="replace") if isinstance(raw_line, bytes) else str(raw_line)
            if not line.startswith("data:"):
                continue
            payload_text = line[5:].strip()
            if payload_text == "[DONE]":
                break
            try:
                payload = json.loads(payload_text)
            except Exception:
                continue
            choices = payload.get("choices") or []
            if not choices:
                continue
            choice = choices[0] if isinstance(choices[0], dict) else {}
            if choice.get("finish_reason"):
                finish_reason = choice.get("finish_reason")
            delta = choice.get("delta") or {}
            content = delta.get("content", "") if isinstance(delta, dict) else ""
            if isinstance(content, list):
                content = "".join(
                    str(item.get("text") or "") for item in content if isinstance(item, dict)
                )
            if not isinstance(content, str) or not content:
                continue
            full_answer.append(content)
            buffer += content
            chunks, buffer = split_live_stream_buffer(buffer, force=False, chunk_size=150)
            for chunk in chunks:
                on_chunk(chunk)
    finally:
        response.close()

    tail_chunks, buffer = split_live_stream_buffer(buffer, force=True, chunk_size=150)
    for chunk in tail_chunks:
        on_chunk(chunk)
    answer = "".join(full_answer).strip()
    logger.info(
        "LIVE_CHAT_STREAM_DIAG: finish_reason=%s, answer_chars=%s",
        finish_reason,
        len(answer),
    )
    if not answer:
        raise RuntimeError("Empty live-chat streaming response")
    if finish_reason == "length":
        logger.warning("Live-chat streaming response reached token limit")
    return answer


def publish_live_chat_chunk(job_key, job_id, chunk):
    """Публикует готовый фрагмент и будит Алису, если она ждёт продолжения."""
    chunk = str(chunk or "").strip()
    if not chunk:
        return
    should_start_delivery = False
    should_resume_delivery = False
    with jobs_lock:
        current = search_jobs.get(job_key)
        if not current or current.get("job_id") != job_id or current.get("kind") != "live_chat":
            return
        current.setdefault("parts", []).append(chunk)
        current.setdefault("timing_parts", []).append(normalize_russian(chunk))
        current.setdefault("part_delays", []).append(None)
        current["status"] = "ready"
        if current.get("auto_reading_paused"):
            current["stream_waiting_for_part"] = False
        elif int(current.get("part_index", 0)) == 0 and not current.get("auto_delivery_thread_started"):
            current["auto_delivery"] = True
            should_start_delivery = True
        elif current.get("stream_waiting_for_part"):
            current["stream_waiting_for_part"] = False
            current["auto_reading"] = True
            should_resume_delivery = True
        persist_job_maps()
    if should_start_delivery:
        auto_deliver_ready_job(job_key, job_id)
    elif should_resume_delivery:
        threading.Thread(
            target=send_bridge_continue_command,
            args=(job_key, job_id),
            daemon=True,
            name=f"live-stream-wake-{job_id[:8]}",
        ).start()


def live_chat_in_background(
    job_key, job_id, request_id, generation, user_text, previous_messages
):
    """Потоково генерирует реплику; историю сохраняет только после полного ответа."""
    answer = ""
    try:
        messages = build_live_chat_messages(
            user_text,
            previous_messages,
            starting=not previous_messages,
        )
        streamed_chunks = []
        answer_published = False

        def collect_stream_chunk(chunk):
            # Передаём каждый готовый фрагмент Алисе сразу, не дожидаясь
            # окончания генерации всей реплики.
            nonlocal answer_published
            chunk = str(chunk or "").strip()
            if chunk:
                streamed_chunks.append(chunk)
                # Ставим флаг до публикации: при исключении нельзя повторно
                # отправлять уже начатую потоковую реплику целиком.
                answer_published = True
                publish_live_chat_chunk(job_key, job_id, chunk)

        answer = ask_ai_stream(
            messages,
            collect_stream_chunk,
            timeout=60,
            max_tokens=700,
        ).strip()
        if not answer:
            answer = "".join(streamed_chunks).strip()
        if not answer:
            raise RuntimeError("Empty live-chat answer")

        # Все части уже опубликованы по мере поступления из потока.
        # Повторно отправлять полный ответ нельзя: это вызвало бы дублирование речи.

        with LIVE_CHAT_LOCK:
            state = load_live_chat_state(job_key) or {}
            if (
                not state.get("active")
                or int(state.get("generation", -1)) != int(generation)
                or state.get("active_request_id") != request_id
            ):
                logger.info("Discarded outdated live-chat result")
                return {"status": "discarded", "answer": ""}

            messages_history = list(state.get("messages") or [])
            messages_history.extend([
                {"role": "user", "content": user_text[:4000]},
                {"role": "assistant", "content": answer[:4000]},
            ])
            state["messages"] = messages_history[-LIVE_CHAT_HISTORY_LIMIT:]
            state["active_request_id"] = None
            state["pending_user_text"] = ""
            save_live_chat_state(job_key, state)

        should_finalize_playback = False
        final_part_text = ""
        with jobs_lock:
            current = search_jobs.get(job_key)
            if (
                current
                and current.get("job_id") == job_id
                and current.get("kind") == "live_chat"
            ):
                current["answer"] = answer
                current["stream_done"] = True
                current["status"] = "ready"
                # Если последний опубликованный фрагмент уже передан Алисе,
                # отмечаем его как последний; если нет — deliver_job_part сделает это.
                parts = current.get("parts") or []
                if (
                    parts
                    and int(current.get("part_index", 0)) >= len(parts)
                    and not current.get("auto_reading_paused")
                    and int(current.get("part_index", 0)) > 0
                ):
                    current["last_part_playing"] = True
                    current["auto_reading"] = False
                    should_finalize_playback = True
                    final_part_text = parts[-1]
                latest_answers[job_key] = {
                    "answer": answer,
                    "user_text": str(current.get("user_text") or user_text),
                    "history": current.get("history", [])[-4:],
                    "updated_at": int(time.time()),
                }
                remember_completed_answer(job_key, current)
                persist_latest_answer(answer, user_text)
                persist_job_maps()

        if should_finalize_playback:
            schedule_final_part_cleanup(job_key, job_id, normalize_russian(final_part_text))
        return {"status": "ready", "answer": answer}

    except Exception:
        logger.exception("Live-chat streaming request failed")
        if not answer and 'streamed_chunks' in locals() and streamed_chunks:
            answer = " ".join(streamed_chunks).strip()
        if answer:
            if not locals().get("answer_published", False):
                publish_live_chat_chunk(job_key, job_id, answer)
                answer_published = True
            # Если соединение оборвалось после получения текста, сохраняем
            # уже полученную реплику как завершённую, не теряя её из памяти.
            partial = answer.strip()
            with LIVE_CHAT_LOCK:
                state = load_live_chat_state(job_key) or {}
                if state.get("active_request_id") == request_id:
                    history = list(state.get("messages") or [])
                    history.extend([
                        {"role": "user", "content": user_text[:4000]},
                        {"role": "assistant", "content": partial[:4000]},
                    ])
                    state["messages"] = history[-LIVE_CHAT_HISTORY_LIMIT:]
                    state["active_request_id"] = None
                    state["pending_user_text"] = ""
                    save_live_chat_state(job_key, state)
            with jobs_lock:
                current = search_jobs.get(job_key)
                if current and current.get("job_id") == job_id:
                    current["answer"] = partial
                    current["stream_done"] = True
                    current["status"] = "ready"
                    latest_answers[job_key] = {
                        "answer": partial,
                        "user_text": user_text,
                        "history": current.get("history", [])[-4:],
                        "updated_at": int(time.time()),
                    }
                    remember_completed_answer(job_key, current)
                    persist_latest_answer(partial, user_text)
                    persist_job_maps()
            return {"status": "ready", "answer": partial}

        with LIVE_CHAT_LOCK:
            state = load_live_chat_state(job_key) or {}
            if state.get("active_request_id") == request_id:
                state["active_request_id"] = None
                state["pending_user_text"] = ""
                save_live_chat_state(job_key, state)
        with jobs_lock:
            current = search_jobs.get(job_key)
            if current and current.get("job_id") == job_id:
                current.update({"status": "error", "answer": "", "stream_done": True})
                persist_job_maps()
        return {"status": "error", "answer": ""}


async def handle_live_chat_request(body, job_key, user_text, start=False):
    """Обрабатывает одну реплику живого разговора через отдельное Redis-состояние."""
    state = load_live_chat_state(job_key) or {}

    if start or not state.get("active"):
        state = {
            "active": True,
            "generation": int(state.get("generation", 0)) + 1,
            "messages": [],
            "active_request_id": None,
            "pending_user_text": "",
        }
        if start:
            user_text = "Давай начнём разговор. Скажи: «Конечно! О чём сегодня поговорим?»"

    request_id = uuid.uuid4().hex
    generation = int(state.get("generation", 1))
    previous_messages = list(state.get("messages") or [])

    state["active"] = True
    state["active_request_id"] = request_id
    state["pending_user_text"] = user_text[:4000]
    save_live_chat_state(job_key, state)

    job_id = uuid.uuid4().hex
    live_job = {
        "job_id": job_id,
        "kind": "live_chat",
        "status": "pending",
        "answer": "",
        "parts": [],
        "part_index": 0,
        "current_part_index": 0,
        "resume_part_index": 0,
        "user_text": user_text,
        "history": [],
        "auto_delivery": True,
        "auto_reading": True,
        "streaming": True,
        "stream_done": False,
        "stream_waiting_for_part": False,
        "auto_delivery_thread_started": False,
        
        "auto_wait_started_at": time.time(),
        "auto_wait_initial_delay": 0.01,
        "auto_wait_command_cooldown": 0.01,
        "auto_delivery_retry_interval": 0.01,
        "auto_wait_last_sent_at": 0,      
        "auto_reading_paused": False,
        "auto_next_generation": 0,
        "auto_next_thread_started": False,
        "last_part_playing": False,
        "pending_notice_sent": True,
    }

    with jobs_lock:
        search_jobs[job_key] = live_job
        persist_job_maps()

    future = executor.submit(
        live_chat_in_background,
        job_key,
        job_id,
        request_id,
        generation,
        user_text,
        previous_messages,
    )

    wait_timeout = 0.00

    try:
        wrapped = asyncio.shield(asyncio.wrap_future(future))
        result = await asyncio.wait_for(wrapped, timeout=wait_timeout)

        if result.get("status") == "ready":
            with jobs_lock:
                current = search_jobs.get(job_key)
                if not current or current.get("job_id") != job_id:
                    return make_response(body, result.get("answer") or "Хорошо")

                current_job = dict(current)
                parts = current_job.get("parts") or []

                if len(parts) > 1:
                    return deliver_job_part(body, job_key, current_job)

                search_jobs.pop(job_key, None)
                persist_job_maps()

            return make_response(body, result.get("answer", ""))

        return make_response(
            body,
            "Не удалось получить ответ. Попробуй ещё раз.",
        )

    except asyncio.TimeoutError:
        with jobs_lock:
            current = search_jobs.get(job_key)
            if current and current.get("job_id") == job_id:
                current["auto_delivery"] = True
                current["auto_wait_started_at"] = time.time()
                current["auto_wait_last_sent_at"] = 0
                persist_job_maps()

        # Для потокового живого разговора первый фрагмент сам разбудит мост.
        # Монитор ожидания здесь создал бы конкурирующие команды получения.
        return make_response(body, "", tts="sil <[100]>")

    except Exception:
        logger.exception("Live-chat request handler failed")
        return make_response(
            body,
            "Не удалось получить ответ. Попробуй ещё раз.",
        )


def end_live_chat(body, job_key):
    """Завершает только живой разговор, не очищая обычные задачи и архив ответов."""
    state = load_live_chat_state(job_key) or {}
    state["active"] = False
    state["generation"] = int(state.get("generation", 0)) + 1
    state["active_request_id"] = None
    state["pending_user_text"] = ""

    delete_live_chat_state(job_key)

    with jobs_lock:
        current = search_jobs.get(job_key)
        if current and current.get("kind") == "live_chat":
            search_jobs.pop(job_key, None)

        saved = interrupted_list(job_key)
        saved = [item for item in saved if item.get("kind") != "live_chat"]

        if saved:
            interrupted_jobs[job_key] = saved
        else:
            interrupted_jobs.pop(job_key, None)

        persist_job_maps()

    stop_tts_bridge_for_interruption()

    return make_response(
        body,
        "Хорошо, закончили. Возвращаемся к обычному режиму.",
    )
def persist_job_maps():
    """Persists current job state; memory remains a fallback if Redis is unavailable."""
    if not REDIS_AVAILABLE:
        return False
    try:
        # Keep the state lock through the write so an older snapshot cannot
        # overtake a newer one when multiple webhook/background threads save.
        with jobs_lock:
            
            snapshot = {
                # Временные задания живого разговора не смешиваются с обычными.
                "search_jobs": {
                    k: v for k, v in search_jobs.items()
                    if v.get("kind") != "live_chat"
                },
                "interrupted_jobs": {
                    k: [
                        item for item in (v if isinstance(v, list) else [v])
                        if item.get("kind") != "live_chat"
                    ]
                    for k, v in interrupted_jobs.items()
                },
                "latest_answers": latest_answers,
                "completed_answers": completed_answers,
                "saved_at": int(time.time()),
            }
            
            serialized = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
            with REDIS_STATE_LOCK:
                redis_command(["SET", REDIS_STATE_KEY, serialized, "EX", 604800])
        return True
    except Exception as exc:
        logger.warning("Redis state save failed; continuing with in-memory state: %s", exc)
        return False


def load_job_maps():
    """Restores pending and interrupted conversation jobs after a Render restart."""
    if not REDIS_AVAILABLE:
        logger.warning("Upstash Redis is not configured; conversation state is memory-only")
        return
    try:
        with REDIS_STATE_LOCK:
            raw = redis_command(["GET", REDIS_STATE_KEY])
        if not raw:
            logger.info("Redis state store is empty; starting with fresh conversation state")
            return
        saved = json.loads(raw)
        restored_search = saved.get("search_jobs", {})
        restored_interrupted_raw = saved.get("interrupted_jobs", {})
        restored_latest_answers = saved.get("latest_answers", {})
        restored_completed_raw = saved.get("completed_answers", {})
        if (
            not isinstance(restored_search, dict)
            or not isinstance(restored_interrupted_raw, dict)
            or not isinstance(restored_latest_answers, dict)
            or not isinstance(restored_completed_raw, dict)
        ):
            raise ValueError("Unexpected Redis state format")

        # Older deployments stored one interrupted job as an object. Migrate it
        # in memory to the new list format without losing the saved answer.
        restored_interrupted = {}
        for key, value in restored_interrupted_raw.items():
            if isinstance(value, dict):
                restored_interrupted[key] = [value] if value else []
            elif isinstance(value, list):
                restored_interrupted[key] = [item for item in value if isinstance(item, dict)][-MAX_CONVERSATION_TOPICS:]
            else:
                restored_interrupted[key] = []

        # Background Python threads do not survive a Render restart.
        # Keep completed/interrupted answers, but mark orphaned pending jobs as failed
        # instead of leaving the user waiting forever for work that no longer exists.
        for saved_job in restored_search.values():
            if saved_job.get("status") == "pending":
                saved_job["status"] = "error"
                saved_job["answer"] = ""
        for saved_jobs in restored_interrupted.values():
            for saved_job in saved_jobs:
                if saved_job.get("status") == "pending":
                    saved_job["status"] = "error"
                    saved_job["answer"] = ""
        # An active answer plus one interrupted answer is the two-topic limit.
        for key in restored_search:
            if key in restored_interrupted:
                restored_interrupted[key] = restored_interrupted[key][-1:]
        normalized_completed = {}
        for key, records in restored_completed_raw.items():
            if isinstance(records, list):
                valid = [
                    item for item in records
                    if isinstance(item, dict) and str(item.get("answer") or "").strip()
                ]
                if valid:
                    normalized_completed[str(key)] = valid[:MAX_COMPLETED_ANSWERS]
            elif isinstance(records, dict) and str(records.get("answer") or "").strip():
                normalized_completed[str(key)] = [records]

        # Миграция старого Redis-состояния: если списка ещё нет,
        # поднимаем в него единственный известный последний ответ.
        for key, record in restored_latest_answers.items():
            key = str(key)
            if key not in normalized_completed and isinstance(record, dict) and str(record.get("answer") or "").strip():
                normalized_completed[key] = [record]

        with jobs_lock:
            search_jobs.update(restored_search)
            interrupted_jobs.update(restored_interrupted)
            latest_answers.update({
                str(key): value for key, value in restored_latest_answers.items()
                if isinstance(value, dict) and str(value.get("answer") or "").strip()
            })
            completed_answers.update(normalized_completed)
        if restored_search or restored_interrupted or restored_latest_answers or normalized_completed:
            persist_job_maps()
        logger.info(
            "Restored conversation state from Redis: %s active, %s interrupted",
            len(restored_search), len(restored_interrupted),
        )
    except Exception as exc:
        logger.error("Could not restore conversation state from Redis: %s", exc)



def _weather_cached_json(
    url, params, headers=None, timeout=15, ttl=1800, failure_ttl=0
):
    key = (url, tuple(sorted((str(k), str(v)) for k, v in params.items())))
    now = time.monotonic()
    with WEATHER_CACHE_LOCK:
        cached = WEATHER_CACHE.get(key)
        if cached and now - cached[0] < ttl:
            logger.info("Weather cache hit: %s", url)
            return cached[1]
        failed = WEATHER_FAILURE_CACHE.get(key)
        if failed and now - failed[0] < failure_ttl:
            raise requests.HTTPError(
                f"Cached HTTP {failed[1]} response for {url}"
            )
    response = requests.get(
        url, params=params, headers=headers or {}, timeout=timeout
    )
    try:
        response.raise_for_status()
    except requests.HTTPError:
        status = getattr(response, "status_code", None)
        if failure_ttl and status == 429:
            with WEATHER_CACHE_LOCK:
                WEATHER_FAILURE_CACHE[key] = (time.monotonic(), status)
        raise
    data = response.json()
    with WEATHER_CACHE_LOCK:
        WEATHER_CACHE[key] = (time.monotonic(), data)
        WEATHER_FAILURE_CACHE.pop(key, None)
    return data



def limit_text(text, limit=1024):
    text = str(text or "").strip()

    if len(text) <= limit:
        return text

    shortened = text[:limit - 3]

    # Сначала ищем конец последнего законченного предложения.
    endings = [
        shortened.rfind("."),
        shortened.rfind("!"),
        shortened.rfind("?"),
    ]

    sentence_end = max(endings)

    # Если предложение заканчивается достаточно близко к лимиту,
    # сохраняем его целиком.
    if sentence_end >= limit * 0.6:
        return shortened[:sentence_end + 1].rstrip()

    # Иначе ищем последнюю границу между предложениями или абзацами.
    for separator in ("\n", ";", ",", " "):
        position = shortened.rfind(separator)
        if position >= limit * 0.6:
            return shortened[:position].rstrip(" ,;:-") + "..."

    return shortened.rstrip(" ,;:-") + "..."

def normalize_command(text):
    text = str(text or "").lower().replace("ё", "е").strip()
    return " ".join(text.split()).strip(" .,!?:;\"'«»")


def remove_source_links(text):
    """Убирает URL и явные предложения перейти к источникам из ответа."""
    text = str(text or "")
    # Убираем Markdown-ссылки, оставляя только их подпись.
    text = re.sub(r"\[([^\]]+)\]\((?:https?://|www\.)[^)]+\)", r"\1", text)
    # Убираем прямые URL.
    text = re.sub(r"https?://\S+|www\.\S+", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\b(?:URL|ссылка):\s*", "", text, flags=re.IGNORECASE)
    # Удаляем отдельные строки со ссылками/предложением показать источники.
    kept_lines = []
    for line in text.splitlines():
        normalized = line.lower().replace("ё", "е")
        if (
            any(phrase in normalized for phrase in (
                "ссылки на источники", "нужны ссылки", "показать источники",
                "перейдите по ссылке", "читайте подробнее по ссылке",
            ))
            or normalized.strip().startswith(("url:", "ссылка:"))
        ):
            continue
        kept_lines.append(line)
    text = "\n".join(kept_lines)
    text = re.sub(r"[ \t]{2,}", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def is_wake_command(text):
    """Имя помощника, которым можно запросить готовый ответ."""
    return normalize_command(text) in ("алиса")


def is_wait_command(text):
    """Команда получения ответа после ожидания; учитываем перехват слова «Алиса» Яндексом."""
    command = normalize_command(text).replace(",", " ")
    command = " ".join(command.split())
    return command in ("алиса я жду", "я жду")


def pending_job_notice(job):
    """Не повторяет «Секундочку» при каждом обращении к ещё работающей задаче."""
    if not job.get("pending_notice_sent", False):
        job["pending_notice_sent"] = True
        persist_job_maps()
        return "Хорошо"

    return "Ответ ещё готовится."

def pending_job_response(body, job):
    """В живом разговоре не озвучивает промежуточное ожидание."""
    if job and job.get("kind") == "live_chat":
        return make_response(body, "", tts="sil <[100]>")

    return make_response(body, pending_job_notice(job))

def repeat_answer_index(text):
    """0 — последний ответ, 1 — предыдущий; None — не команда повтора."""
    command = " ".join(normalize_command(text).replace(",", " ").split())
    command = re.sub(r"^алиса\s+", "", command).strip()
    if command in {
        "повтори предыдущий ответ",
        "повтори прежний ответ",
    }:
        return 1
    if command in {
        "повтори ответ",
        "повтори последний ответ",
        "прочитай ответ еще раз",
        "прочитай последний ответ еще раз",
    }:
        return 0
    return None


def is_repeat_answer_command(text):
    """Распознаёт команды полного повтора одного из двух последних ответов."""
    return repeat_answer_index(text) is not None


def is_continue_command(text):
    """Распознаёт короткое подтверждение продолжения текущей темы."""
    command = " ".join(normalize_command(text).replace(",", " ").split())
    if command in ("да", "продолжай", "продолжи", "продолжить"):
        return True
    return bool(re.match(r"^(?:алиса\s+)?(?:продолжи|продолжай|продолжить)\b", command))


def interrupted_list(job_key):
    """Возвращает список сохранённых тем и мигрирует старый формат при необходимости."""
    saved = interrupted_jobs.get(job_key)
    if isinstance(saved, dict):
        saved = [saved]
        interrupted_jobs[job_key] = saved
    elif not isinstance(saved, list):
        saved = []
        interrupted_jobs[job_key] = saved
    return saved


def resume_index_for_job(job):
    """Возвращает номер фрагмента, с которого безопасно возобновить чтение."""
    if not job:
        return 0
    parts = job.get("parts") or []
    if "resume_part_index" in job:
        index = int(job.get("resume_part_index", 0))
    elif "current_part_index" in job:
        index = int(job.get("current_part_index", 0))
    else:
        # В старом формате part_index уже указывал на следующий фрагмент.
        index = max(0, int(job.get("part_index", 0)) - 1)
    if parts:
        return max(0, min(index, len(parts) - 1))
    return max(0, index)


def save_interrupted_job(job_key, job):
    """Добавляет/обновляет прерванную тему, сохраняя безопасный номер фрагмента."""
    if not job:
        return
    resume_index = resume_index_for_job(job)
    job["part_index"] = resume_index
    job["resume_part_index"] = resume_index
    saved = interrupted_list(job_key)
    job_id = job.get("job_id")
    saved[:] = [item for item in saved if item.get("job_id") != job_id]
    saved.append(job)
    del saved[:-MAX_CONVERSATION_TOPICS]
    interrupted_jobs[job_key] = saved


def trim_interrupted_for_active(job_key):
    """Оставляет одну прерванную тему рядом с активной: всего не более двух."""
    saved = interrupted_list(job_key)
    if len(saved) > MAX_CONVERSATION_TOPICS - 1:
        del saved[:len(saved) - (MAX_CONVERSATION_TOPICS - 1)]
    if saved:
        interrupted_jobs[job_key] = saved
    else:
        interrupted_jobs.pop(job_key, None)


def is_continuation_repair_request(text):
    """Распознаёт пояснение, что пользователь хотел подтвердить продолжение."""
    command = normalize_command(text)
    correction = any(phrase in command for phrase in (
        "я ошибся",
        "я ошиблась",
        "я хотел сказать",
        "я хотела сказать",
        "я имел в виду",
        "я имела в виду",
        "оговорился",
        "оговорилась",
    ))
    explicit_continue = any(word in command for word in (
        "продолжи",
        "продолжай",
        "продолжить",
    ))
    return correction and ("да" in command or explicit_continue)


def is_short_ambiguous_interruption(text):
    """Короткое сообщение может быть оговоркой, а не новым полноценным запросом."""
    command = normalize_command(text)
    return len(command) <= 24 and len(command.split()) <= 2


def is_exit_skill_command(text):
    """Команды выхода из навыка, которые не должны попадать в DeepSeek."""
    command = normalize_command(text)
    command = " ".join(re.sub(r"[^a-zа-я0-9 ]+", " ", command).split())
    return command in {"хватит", "алиса хватит", "алиса дипсик"}


def stop_tts_bridge_for_interruption():
    """Синхронно блокирует новые команды моста и останавливает текущую озвучку."""
    if not TTS_BRIDGE_URL or not TTS_BRIDGE_SECRET:
        logger.warning("Bridge interruption stop skipped: bridge is not configured")
        return False
    # Serialize stop with automatic continue. If a continue is already in flight,
    # stop is sent after it; if stop wins, stale timers fail their generation check.
    diag_id = uuid.uuid4().hex[:10]
    logger.info("DIAG stop[%s] waiting bridge_operation_lock", diag_id)
    lock_wait_started = time.monotonic()
    with bridge_operation_lock:
        logger.info("DIAG stop[%s] acquired bridge_operation_lock wait=%.3fs; POST bridge stop BEGIN", diag_id, time.monotonic() - lock_wait_started)
        try:
            response = requests.post(
                f"{TTS_BRIDGE_URL}/api/bridge/stop",
                headers={"X-Bridge-Secret": TTS_BRIDGE_SECRET, "X-Diag-Trace": diag_id},
                timeout=20,
            )
            logger.info("DIAG stop[%s] POST bridge stop END http=%s", diag_id, response.status_code)
            response.raise_for_status()
            logger.info("Bridge stopped for incoming webhook utterance: HTTP %s", response.status_code)
            return True
        except Exception:
            logger.exception("Could not stop bridge for incoming webhook utterance")
            return False


def activate_tts_bridge_session():
    """Разрешает автоматические команды моста перед выдачей следующего фрагмента."""
    if not TTS_BRIDGE_URL or not TTS_BRIDGE_SECRET:
        logger.warning("Bridge activation skipped: bridge is not configured")
        return False
    try:
        response = requests.post(
            f"{TTS_BRIDGE_URL}/api/bridge/session/start",
            headers={"X-Bridge-Secret": TTS_BRIDGE_SECRET},
            timeout=8,
        )
        response.raise_for_status()
        logger.info("Bridge session activated before answer delivery: HTTP %s", response.status_code)
        return True
    except Exception:
        logger.exception("Could not activate bridge session before answer delivery")
        return False


def pause_active_job_for_incoming_utterance(job_key, user_text):
    """Приостанавливает озвучку при любой новой реплике, дошедшей до вебхука."""
    should_stop_bridge = False
    with jobs_lock:
        current = search_jobs.get(job_key)
        if (
            current
            and current.get("status") == "ready"
            and not current.get("auto_reading_paused")
            and (
                current.get("auto_reading")
                or current.get("last_part_playing")
                or current.get("auto_next_thread_started")
            )
        ):
            parts = current.get("parts") or []
            if parts:
                resume_index = resume_index_for_job(current)
                current["part_index"] = resume_index
                current["resume_part_index"] = resume_index
            current["auto_reading"] = False
            current["auto_reading_paused"] = True
            current["auto_next_generation"] = int(current.get("auto_next_generation", 0)) + 1
            current["auto_next_thread_started"] = False
            current["last_part_playing"] = False
            persist_job_maps()
            should_stop_bridge = True
            logger.info(
                "DIAG pause state-set job=%s current_part=%s resume_part=%s generation=%s; incoming utterance received",
                str(current.get("job_id", ""))[:8],
                current.get("current_part_index"),
                current.get("resume_part_index"),
                current.get("auto_next_generation"),
            )
            logger.info(
                "Incoming utterance paused current answer before processing: %r",
                user_text[:160],
            )
    if should_stop_bridge:
        stop_tts_bridge_for_interruption()
    return should_stop_bridge


def stop_tts_bridge_on_skill_exit():
    """Асинхронно блокирует новые bridge-команды и останавливает воспроизведение."""
    if not TTS_BRIDGE_URL or not TTS_BRIDGE_SECRET:
        logger.warning("DIAG bridge_stop skipped: TTS_BRIDGE_URL or TTS_BRIDGE_SECRET is missing")
        return False

    logger.info("DIAG bridge_stop scheduled: POST /api/bridge/stop")

    def run():
        try:
            response = requests.post(
                f"{TTS_BRIDGE_URL}/api/bridge/stop",
                headers={"X-Bridge-Secret": TTS_BRIDGE_SECRET},
                timeout=15,
            )
            logger.info("DIAG bridge_stop response: HTTP %s", response.status_code)
            response.raise_for_status()
            logger.info("TTS bridge cancellation completed on skill exit")
        except Exception:
            logger.exception("DIAG bridge_stop failed on skill exit")

    threading.Thread(target=run, daemon=True, name="tts-bridge-stop-on-exit").start()
    return True


def is_pause_command(text):
    """Распознаёт только пять согласованных команд временной паузы."""
    command = " ".join(normalize_command(text).replace(",", " ").split())
    command = re.sub(r"^алиса\s+", "", command).strip()
    return command in (
        "пауза",
        "останови ответ",
        "задержи ответ",
        "секунду",
        "минутку",
    )
def is_stop_command(text):
    """Распознаёт окончательный отказ от ответа, не смешивая его с паузой."""
    command = normalize_command(text)
    command = re.sub(r"^(?:алиса)\s+", "", command).strip()
    return command in ("нет", "не надо", "не нужно", "не продолжай", "не продолжать")


def get_social_reply(text):
    """Мгновенные ответы на благодарность, приветствия и короткие вопросы."""
    normalized = normalize_command(text)
    normalized = " ".join(re.sub(r"[^a-zа-я0-9 ]+", " ", normalized).split())

    # Убираем обращение «Алиса» в начале фразы, чтобы варианты
    # «Алиса, спасибо» и «Алиса, как дела?» обрабатывались мгновенно.
    question = re.sub(r"^алиса\s+", "", normalized, count=1).strip()

    thanks_phrases = {
        "спасибо",
        "спасибо большое",
        "большое спасибо",
        "спасибо тебе",
        "спасибо большое тебе",
        "благодарю",
        "очень благодарен",
        "очень благодарна",
        "спасибо алиса",
        "спасибо большое алиса",
        "благодарю алиса",
    }
    if question in thanks_phrases:
        return "Пожалуйста! Рада была помочь!"

    # Убираем приветствие и обращение к Алисе,
    # чтобы распознавались сочетания вроде «Алиса, привет, как дела?».
    greeting_prefix = re.compile(
        r"^(?:алиса\s+)?"
        r"(?:привет|здравствуй|здравствуйте|добрый день|доброе утро|добрый вечер)"
        r"(?:\s+алиса)?(?:\s+|$)"
    )
    while True:
        cleaned = greeting_prefix.sub("", question, count=1).strip()
        if cleaned == question:
            break
        question = cleaned
        question = re.sub(r"^алиса\s+", "", question).strip()

    # Отдельное приветствие — тоже мгновенный локальный ответ.
    standalone_greeting = re.fullmatch(
        r"(?:алиса\s+)?(?:привет|здравствуй|здравствуйте|добрый день|доброе утро|добрый вечер)(?:\s+алиса)?",
        normalized,
    )
    if standalone_greeting:
        return "Привет! Чем могу помочь?"

    how_are_you_phrases = {
        "как дела",
        "как твои дела",
        "как у тебя дела",
        "как поживаешь",
        "как ты",
        "как дела алиса",
        "алиса как дела",
        "как твои дела алиса",
    }
    if question in how_are_you_phrases:
        return "У меня всё отлично! Спасибо, что интересуешься!"

    where_phrases = {
        "а это где",
        "где где",
    }
    if question in where_phrases:
        return "Где-где. В Караганде, где живёт конь в пальто"

    who_phrases = {
        "а это кто",
    }
    if question in who_phrases:
        return "Кто-кто. Конь в пальто, который живёт в Караганде"


def is_joke_request(text):
    """Определяет просьбы рассказать анекдот или шутку."""
    normalized = normalize_command(text)
    return any(phrase in normalized for phrase in (
        "анекдот", "шутку", "шутка", "пошути", "рассмеши"
    ))


def split_answer_into_parts(answer, chunk_size=400, preserve_news_boundaries=False, hard_limit=False):
    """Делит текст по предложениям и не склеивает соседние новостные публикации."""
    text = str(answer or "").strip()
    text = re.sub(
        r"\s*(?:Продолжить\?|Продолжение следует\.?)[.!?]*\s*$",
        "", text, flags=re.IGNORECASE
    )
    if not text:
        return [""]

    # Для списков новостей начало каждой публикации становится жёсткой
    # границей голосового фрагмента. Дальше длинная публикация делится
    # обычным способом, не затрагивая соседнюю новость.
    if preserve_news_boundaries:
        heading_pattern = re.compile(
            r"(?im)^(?=\s*(?:"
            r"(?:первая\s+новость|вторая\s+новость|третья\s+новость|"
            r"четв[её]ртая\s+новость|пятая\s+новость|новость\s*[1-5])\b"
            r"|[1-5][.)]\s+"
            r"))"
        )
        headings = list(heading_pattern.finditer(text))
        if len(headings) >= 2:
            sections = []
            if text[:headings[0].start()].strip():
                sections.append(text[:headings[0].start()].strip())
            sections.extend(
                text[headings[i].start():headings[i + 1].start()].strip()
                for i in range(len(headings) - 1)
            )
            sections.append(text[headings[-1].start():].strip())
            separated_parts = []
            for section in sections:
                if section:
                    separated_parts.extend(
                        split_answer_into_parts(
                            section,
                            chunk_size=chunk_size,
                            preserve_news_boundaries=False,
                            hard_limit=hard_limit,
                        )
                    )
            return separated_parts or [text]

    if len(text) <= chunk_size:
        return [text]

    # Сначала выделяем законченные предложения, сохраняя знаки препинания.
    # Точка внутри чисел/сокращений не должна сама по себе завершать фрагмент.
    sentence_pattern = re.compile(
        r".*?(?:[.!?…](?=\s|$)|\n+|$)", re.DOTALL
    )
    sentences = [
        item.strip() for item in sentence_pattern.findall(text)
        if item and item.strip()
    ]
    if not sentences:
        return [text]

    # Для Telegram нельзя оставлять очень длинное предложение единым блоком:
    # навык озвучивает его целиком и Алиса может оборвать ответ по лимиту.
    # В этом режиме сохраняем предложения, но при необходимости делим их
    # по границам слов, не превышая размер голосового фрагмента.
    if hard_limit:
        bounded_sentences = []
        for sentence in sentences:
            if len(sentence) <= chunk_size:
                bounded_sentences.append(sentence)
                continue
            words = re.findall(r"\S+", sentence)
            current_piece = ""
            for word in words:
                candidate = (current_piece + " " + word).strip() if current_piece else word
                if len(candidate) > chunk_size and current_piece:
                    bounded_sentences.append(current_piece)
                    current_piece = word
                elif len(candidate) > chunk_size:
                    # Защита от аномально длинного токена без пробелов.
                    for offset in range(0, len(word), chunk_size):
                        bounded_sentences.append(word[offset:offset + chunk_size])
                    current_piece = ""
                else:
                    current_piece = candidate
            if current_piece:
                bounded_sentences.append(current_piece)
        sentences = bounded_sentences

    parts = []
    current = ""
    for sentence in sentences:
        candidate = (current + " " + sentence).strip() if current else sentence
        if hard_limit:
            if len(candidate) > chunk_size and current:
                parts.append(current)
                current = sentence
            elif len(candidate) > chunk_size:
                # Защита: все предложения уже ограничены выше.
                parts.append(sentence[:chunk_size])
                current = sentence[chunk_size:]
            else:
                current = candidate
        else:
            # Для остальных ответов сохраняем прежнее поведение без изменений.
            if len(candidate) >= chunk_size:
                parts.append(candidate)
                current = ""
            else:
                current = candidate

    if current:
        parts.append(current)

    return parts or [text]


def prepare_job_parts(job, answer):
    """Делит оригинал для озвучивания; нормализованные копии нужны только для расчёта времени."""
    original_answer = str(answer or "").strip()
    user_text = job.get("user_text", "")
    is_live_chat = job.get("kind") == "live_chat"
    normalized_request = normalize_command(user_text)

    telegram_news_request = (
        not is_live_chat and is_telegram_channel_request(user_text)
    )

    news_list_request = not is_live_chat and (
        telegram_news_request or (
            any(marker in normalized_request for marker in ("новост", "публикац", "стат", "материал"))
            and any(marker in normalized_request for marker in ("перечисли", "список", "заголовок", "краткое содержание", "по каждой"))
        )
    )

    should_split = not is_live_chat and (
        news_list_request
        or is_complex_question(user_text)
        or len(original_answer) > 380
    )

    headline_part_indexes = set()
    parts = [original_answer]
    
    
    if news_list_request:
        # Служебные метки используются только для разбора ответа.
        # Для Telegram заголовки полностью исключаются из озвучивания.
        marker_pattern = re.compile(
            r"(?im)^\s*\[\[(NEWS_HEADLINE|NEWS_SUMMARY)\]\]\s*"
        )
        markers = list(marker_pattern.finditer(original_answer))
        news_parts = []
        clean_articles = []
        marked_format_valid = bool(markers) and len(markers) % 2 == 0
        if marked_format_valid:
            for marker_index in range(0, len(markers), 2):
                headline_marker = markers[marker_index]
                summary_marker = markers[marker_index + 1]
                if (
                    headline_marker.group(1).upper() != "NEWS_HEADLINE"
                    or summary_marker.group(1).upper() != "NEWS_SUMMARY"
                ):
                    marked_format_valid = False
                    break
                next_marker_start = (
                    markers[marker_index + 2].start()
                    if marker_index + 2 < len(markers)
                    else len(original_answer)
                )
                headline = original_answer[headline_marker.end():summary_marker.start()].strip()
                summary = original_answer[summary_marker.end():next_marker_start].strip()
                if not headline or not summary or len(headline) > 220:
                    marked_format_valid = False
                    break

                if not telegram_news_request:
                    headline_part_indexes.add(len(news_parts))
                    news_parts.append(headline)
                news_parts.extend(
                    split_answer_into_parts(
                        summary,
                        chunk_size=350,
                        hard_limit=telegram_news_request,
                    )
                )
                clean_articles.append(summary if telegram_news_request else headline + "\n" + summary)

        if marked_format_valid and news_parts:
            parts = news_parts
            # Сохраняем чистый текст без служебных меток и без заголовков Telegram.
            original_answer = "\n\n".join(clean_articles)
        else:
            # Удаляем любые оставшиеся служебные метки до передачи текста Алисе.
            original_answer = marker_pattern.sub("", original_answer).strip()
            original_answer = re.sub(
                r"\[\[/?NEWS_[A-Z_]+\]\]", "", original_answer, flags=re.IGNORECASE
            ).strip()
            # Совместимость с прежним форматом: отдельные абзацы «заголовок / содержание».
            paragraphs = [
                item.strip() for item in re.split(r"\n\s*\n", original_answer)
                if item and item.strip()
            ]
            if (
                len(paragraphs) >= 2
                and len(paragraphs) % 2 == 0
                and all(len(paragraphs[i]) <= 220 for i in range(0, len(paragraphs), 2))
            ):
                for paragraph_index in range(0, len(paragraphs), 2):
                    headline = paragraphs[paragraph_index]
                    summary = paragraphs[paragraph_index + 1]
                    if not telegram_news_request:
                        headline_part_indexes.add(len(news_parts))
                        news_parts.append(headline)
                    news_parts.extend(
                        split_answer_into_parts(
                            summary,
                            chunk_size=350,
                            hard_limit=telegram_news_request,
                        )
                    )
                if news_parts:
                    parts = news_parts
                    if telegram_news_request:
                        original_answer = "\n\n".join(paragraphs[i] for i in range(1, len(paragraphs), 2))
            else:
                parts = split_answer_into_parts(
                    original_answer,
                    chunk_size=350,
                    preserve_news_boundaries=True,
                    hard_limit=telegram_news_request,
                )
    elif should_split:
        parts = split_answer_into_parts(
            original_answer,
            chunk_size=350,
            hard_limit=telegram_news_request,
        )

    # Последняя страховка: служебные маркеры никогда не должны попасть в TTS.
    if telegram_news_request:
        parts = [
            re.sub(r"\[\[/?NEWS_[A-Z_]+\]\]", "", str(part), flags=re.IGNORECASE).strip()
            for part in parts
        ]
        parts = [part for part in parts if part]

    # Отдельная нормализованная копия каждого фрагмента используется только
    # для оценки длительности. В ответ Алисе она не передаётся.
    timing_parts = [normalize_russian(part) for part in parts]

    # После заголовков новостей с сайтов выдерживаем ровно 1 секунду.
    # Для Telegram заголовков нет, поэтому используется обычный расчёт интервала.
    part_delays = [None] * len(parts)
    for index in headline_part_indexes:
        if index < len(part_delays) - 1:
            part_delays[index] = 1.0

    job["answer"] = original_answer
    # Отдельная запись переживает удаление рабочей задачи при завершении навыка.
    persist_latest_answer(original_answer, user_text)
    job["parts"] = parts
    job["timing_parts"] = timing_parts
    job["part_delays"] = part_delays
    job["part_index"] = 0
    return parts


def deliver_job_part(body, job_key, job):
    """Выдаёт часть ответа и автоматически планирует чтение следующей."""
    schedule_next = False
    schedule_final = False
    part_text = ""
    delay_after_part = None
    final_history = None
    with jobs_lock:
        current = search_jobs.get(job_key)
        if not current or current.get("job_id") != job.get("job_id"):
            return make_response(body, "Не удалось найти подготовленный ответ. Повтори вопрос, пожалуйста.")

        if not current.get("parts"):
            prepare_job_parts(current, current.get("answer", ""))

        parts = current.get("parts") or [current.get("answer", "")]
        timing_parts = current.get("timing_parts") or []
        index = int(current.get("part_index", 0))
        if index >= len(parts):
            if current.get("kind") == "live_chat":
                if current.get("streaming") and not current.get("stream_done"):
                    current["stream_waiting_for_part"] = True
                    current["auto_reading"] = True
                    current["status"] = "ready"
                    persist_job_maps()
                else:
                    current["auto_reading"] = False
                    current["stream_waiting_for_part"] = False
                    persist_job_maps()
                return make_response(body, "", tts="sil <[100]>")
            search_jobs.pop(job_key, None)
            persist_job_maps()
            return make_response(body, "На этом всё.")

        answer = parts[index]
        part_delays = current.get("part_delays") or []
        if index < len(part_delays):
            delay_after_part = part_delays[index]
        current["current_part_index"] = index
        # До запроса следующего фрагмента возвращаемся к началу текущего.
        current["resume_part_index"] = index
        is_last = index == len(parts) - 1 and (
            not current.get("streaming") or current.get("stream_done")
        )
        # Заключительная фраза нужна в обычном режиме,
        # но не в режиме «Живой разговор».
        if (
            is_last
            and current.get("kind") != "live_chat"
            and not current.get("suppress_closing_phrase")
            and not answer.rstrip().endswith("Чем я ещё могу помочь?")
        ):
            answer = answer.rstrip() + " Чем я ещё могу помочь?"
        # Для промежуточного фрагмента берём заранее подготовленную
        # нормализованную копию. Для последнего учитываем и заключительную фразу.
        if is_last:
            timing_text = normalize_russian(answer)
        elif index < len(timing_parts):
            timing_text = timing_parts[index]
        else:
            # Совместимость с задачами, сохранёнными до появления timing_parts.
            timing_text = normalize_russian(parts[index])

        current["part_index"] = index + 1
        current["auto_reading"] = not is_last
        current["auto_reading_paused"] = False
        current["auto_next_generation"] = int(current.get("auto_next_generation", 0)) + 1
        current["auto_next_thread_started"] = False

        if is_last:
            current["last_part_playing"] = True
            original_text = current.get("user_text", "")
            original_history = current.get("history", [])
            complete_answer = current.get("answer", "")
            if not current.get("suppress_closing_phrase"):
                final_history = original_history[-3:] + [
                    {"role": "user", "content": original_text[:400]},
                    {"role": "assistant", "content": complete_answer[:400]},
                ]
            persist_job_maps()
            schedule_final = True
        else:
            current["last_part_playing"] = False
            persist_job_maps()
            schedule_next = True

    response = make_response(body, answer, final_history) if final_history is not None else make_response(body, answer)
    if schedule_next:
        activate_tts_bridge_session()
        schedule_auto_next_part(
            job_key, job.get("job_id"), timing_text,
            pause_after_seconds=delay_after_part or 0.0,
        )
    if schedule_final:
        schedule_final_part_cleanup(job_key, job.get("job_id"), timing_text)
    return response

def is_stock_quote_request(text):
    """Распознаёт запросы о биржевых ценах акций."""
    normalized = normalize_command(text)
    if any(word in normalized for word in (
        "котиров", "тикер", "биржевую цену", "биржевая цена",
    )):
        return True
    return bool(
        re.search(r"(?:сколько\s+стоит|цен[аыуе]|стоимост[ьи]|курс)\s+.{0,35}акци", normalized)
        or re.search(r"акци\w*\s+.{0,35}(?:цен[аыуе]|стоимост[ьи]|курс|котиров)", normalized)
    )


def is_currency_rate_request(text):
    """Распознаёт запросы официального курса иностранных валют к рублю."""
    normalized = normalize_command(text)
    has_currency = bool(re.search(
        r"\b(?:доллар\w*|usd|евро|eur|юан\w*|cny|фунт\w*|gbp)\b",
        normalized,
    ))
    has_rate_intent = any(word in normalized for word in (
        "курс", "сколько стоит", "стоимость", "цена", "котиров",
    ))
    return has_currency and has_rate_intent and not is_stock_quote_request(normalized)


def is_weather_request(text):
    """Распознаёт самостоятельные вопросы о погоде и прогнозе."""
    normalized = normalize_command(text)
    weather_terms = (
        "погод", "прогноз", "дожд", "ливень", "снег", "снегопад",
        "гроза", "замороз", "температур", "ветер", "зонт",
    )
    return any(term in normalized for term in weather_terms) and (
        any(term in normalized for term in (
            "погод", "прогноз", "дожд", "ливень", "снег", "снегопад",
            "гроза", "замороз", "температур", "ветер", "брать зонт", "нужен зонт",
            "нужно ли брать зонт",
        ))
    )


def is_oil_request(text):
    """Распознаёт запросы о котировках нефти Brent, WTI и Urals."""
    normalized = str(text or "").lower().replace("ё", "е")
    oil_names = (
        "brent", "брент",
        "wti", "даблъютиай", "дабл ю ти ай", "дабл-ю-ти-ай",
        "urals", "уралс", "юралс", "юралз",
        "нефть",
    )
    return any(name in normalized for name in oil_names)


def needs_search(text):
    text = str(text or "").lower().replace("ё", "е").strip()
    # Общий веб-поиск запускается при явном упоминании интернета
    # либо по конструкции «на сайте»; название сайта определяет поисковик.
    explicit_internet = bool(re.search(r"\bинтернет(?:а|е|у|ом|ы)?\b", text))
    # Учитываем разные голосовые формулировки и возможную потерю предлога:
    # «найди/поищи/глянь/посмотри сайт», «... на сайте», «... с сайта».
    explicit_site_request = bool(
        re.search(r"\b(?:на|с|со|из)\s+сайт(?:е|а|у|ом)\b", text)
        or re.search(
            r"\b(?:найди|поищи|глянь|посмотри|проверь|прочитай)\b"
            r"(?:\s+[а-яa-z]+){0,3}\s+сайт(?:е|а|у|ом)?\b",
            text,
        )
        or re.search(r"\b(?:что\s+пишут|новости|информация)\b.{0,35}\bсайт(?:е|а|у|ом)?\b", text)
    )
    return (
        explicit_internet
        or explicit_site_request
        # Отдельные источники и специализированные запросы не являются
        # общим веб-поиском и сохраняют прежние правила запуска.
        or is_telegram_channel_request(text)
        or is_stock_quote_request(text)
        or is_currency_rate_request(text)
        or is_weather_request(text)
        or is_oil_request(text)
    )


def extract_stock_query(user_text):
    """Оставляет в запросе название компании или биржевой тикер."""
    query = str(user_text or "").strip()
    query = re.sub(
        r"(?i)\bнайди(?:\s+в\s+интернете)?\b|\b(?:посмотри|глянь)\s+в\s+интернете\b",
        " ", query,
    )
    query = re.sub(
        r"(?i)\b(последн\w*|предыдущ\w*|прошл\w*|историческ\w*|текущ\w*|актуальн\w*|свеж\w*|котиров\w*|"
        r"акци\w*|бумаг\w*|стоимост\w*|цен\w*|курс\w*|биржев\w*|"
        r"найди|покажи|скажи|какая|какие|сколько|стоит|сейчас|на сегодня|"
        r"за сегодня|на данный момент)\b",
        " ", query,
    )
    query = re.sub(r"[?!.:,;]+", " ", query)
    return " ".join(query.split()).strip()


def _moex_table_rows(payload, block_name):
    block = payload.get(block_name, {}) if isinstance(payload, dict) else {}
    columns = block.get("columns", [])
    rows = block.get("data", [])
    parsed = []
    for values in rows:
        if not isinstance(values, list):
            continue
        item = dict(zip(columns, values))
        # ISS использует разный регистр названий полей в разных блоках.
        for key, value in list(item.items()):
            item.setdefault(str(key).lower(), value)
            item.setdefault(str(key).upper(), value)
        parsed.append(item)
    return parsed


def fetch_moex_stock_quote(company_query):
    """Ищет российскую акцию и получает последнюю цену из MOEX ISS."""
    headers = {"User-Agent": "Mozilla/5.0 DeepSeekAlice/1.0"}
    terms = [company_query]
    # Русская речь часто использует родительный падеж: «акции Газпрома».
    if len(company_query) > 4 and company_query[-1:].lower() in ("а", "я", "ы", "и"):
        terms.append(company_query[:-1])

    for term in dict.fromkeys(t for t in terms if t):
        search_response = requests.get(
            "https://iss.moex.com/iss/securities.json",
            params={"q": term, "iss.meta": "off"},
            headers=headers,
            timeout=12,
        )
        search_response.raise_for_status()
        candidates = _moex_table_rows(search_response.json(), "securities")
        if not candidates:
            continue

        # Основной режим торгов акциями на MOEX — TQBR.
        candidates.sort(key=lambda item: (
            0 if str(item.get("primary_boardid", "")).upper() == "TQBR" else 1,
            0 if str(item.get("is_trading", "0")) in ("1", "True", "true") else 1,
        ))

        for candidate in candidates[:12]:
            secid = str(candidate.get("secid") or "").strip().upper()
            if not secid:
                continue
            quote_response = requests.get(
                f"https://iss.moex.com/iss/engines/stock/markets/shares/securities/{secid}.json",
                params={"iss.meta": "off", "iss.only": "securities,marketdata"},
                headers=headers,
                timeout=12,
            )
            if quote_response.status_code == 404:
                continue
            quote_response.raise_for_status()
            payload = quote_response.json()
            market_rows = _moex_table_rows(payload, "marketdata")
            if not market_rows:
                continue

            market_rows.sort(key=lambda item: (
                0 if str(item.get("BOARDID", "")).upper() == "TQBR" else 1,
                0 if item.get("LAST") is not None else 1,
            ))
            market = market_rows[0]
            price_key = next((key for key in (
                "LAST", "LCURRENTPRICE", "MARKETPRICE", "PREVPRICE"
            ) if market.get(key) not in (None, "", 0, "0")), None)
            if not price_key:
                continue

            security_rows = _moex_table_rows(payload, "securities")
            security = security_rows[0] if security_rows else candidate
            price = float(market[price_key])
            currency = str(security.get("CURRENCYID") or "RUB").upper()
            # MOEX иногда возвращает исторический код SUR для российского рубля.
            if currency in ("SUR", "RUR"):
                currency = "RUB"
            name = str(
                security.get("SHORTNAME") or security.get("NAME")
                or candidate.get("shortname") or candidate.get("name") or secid
            )
            date_value = (
                market.get("LASTTRADEDATE") or market.get("PREVDATE")
                or security.get("PREVDATE")
            )
            time_value = market.get("TIME") or market.get("UPDATETIME")
            return {
                "source": "Московская биржа",
                "symbol": secid,
                "name": name,
                "price": price,
                "currency": currency,
                "date": str(date_value or ""),
                "time": str(time_value or ""),
                "price_type": {
                    "LAST": "цена последней сделки",
                    "LCURRENTPRICE": "текущая цена",
                    "MARKETPRICE": "рыночная цена",
                    "PREVPRICE": "цена закрытия предыдущей сессии",
                }.get(price_key, "последняя доступная цена"),
                "delayed": True,
                "decimals": int(security.get("DECIMALS") or candidate.get("decimals") or 2),
            }
    return None


def fetch_yahoo_stock_quote(company_query):
    """Находит зарубежную акцию и получает цену через Yahoo Finance chart API."""
    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36",
        "Accept": "application/json",
    }
    search_response = requests.get(
        "https://query1.finance.yahoo.com/v1/finance/search",
        params={"q": company_query, "quotesCount": 12, "newsCount": 0},
        headers=headers,
        timeout=12,
    )
    search_response.raise_for_status()
    quotes = search_response.json().get("quotes", [])
    equities = [item for item in quotes if item.get("quoteType") == "EQUITY" and item.get("symbol")]
    if not equities:
        return None

    query_norm = re.sub(r"[^a-zа-я0-9]", "", company_query.lower().replace("ё", "е"))
    equities.sort(key=lambda item: (
        0 if str(item.get("symbol", "")).lower() == company_query.lower() else 1,
        0 if query_norm and query_norm in re.sub(r"[^a-zа-я0-9]", "", str(item.get("longname") or item.get("shortname") or "").lower().replace("ё", "е")) else 1,
    ))

    for match in equities[:5]:
        symbol = str(match["symbol"])
        chart_response = requests.get(
            f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}",
            params={"range": "5d", "interval": "1d", "includePrePost": "false"},
            headers=headers,
            timeout=12,
        )
        chart_response.raise_for_status()
        chart = chart_response.json().get("chart", {})
        results = chart.get("result") or []
        if not results:
            continue
        meta = results[0].get("meta", {})
        price = meta.get("regularMarketPrice")
        if price is None:
            continue

        timestamp = meta.get("regularMarketTime")
        quote_time = ""
        if timestamp:
            try:
                zone_name = meta.get("exchangeTimezoneName")
                tz = ZoneInfo(zone_name) if zone_name else timezone.utc
                quote_time = datetime.fromtimestamp(int(timestamp), tz=tz).strftime("%d.%m.%Y, %H:%M")
            except Exception:
                quote_time = datetime.fromtimestamp(int(timestamp), tz=timezone.utc).strftime("%d.%m.%Y, %H:%M UTC")

        return {
            "source": "Yahoo Finance",
            "symbol": symbol,
            "name": str(meta.get("longName") or meta.get("shortName") or match.get("longname") or match.get("shortname") or symbol),
            "price": float(price),
            "currency": str(meta.get("currency") or "валюта не указана"),
            "date": quote_time,
            "time": "",
            "price_type": "последняя доступная биржевая котировка",
            "delayed": False,
            "decimals": int(meta.get("priceHint") or 2),
        }
    return None


def format_stock_quote(quote):
    decimals = max(0, min(int(quote.get("decimals", 2)), 6))
    price = f"{quote['price']:,.{decimals}f}".replace(",", " ").replace(".", ",")
    currency_code = str(quote.get("currency") or "").upper()
    if currency_code in ("SUR", "RUR"):
        currency_code = "RUB"
    currency_names = {"RUB": "рубля", "USD": "доллара США", "EUR": "евро", "GBP": "фунта стерлингов", "HKD": "гонконгских долларов", "CNY": "юаня"}
    currency = currency_names.get(currency_code, currency_code or "валюта не указана")
    answer = (
        f"{quote['name']} ({quote['symbol']}): {quote['price_type']} — "
        f"{price} {currency} за акцию."
    )
    quote_date = quote.get("date", "")
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", quote_date):
        quote_date = datetime.strptime(quote_date, "%Y-%m-%d").strftime("%d.%m.%Y")
    if quote_date and quote.get("time"):
        answer += f" Дата и время последней сделки: {quote_date}, {quote['time']}."
    elif quote_date:
        answer += f" Дата котировки: {quote_date}."
    elif quote.get("time"):
        answer += f" Время последнего обновления: {quote['time']}."
    else:
        answer += " Точное время сделки источник не указал."
    answer += f" Источник: {quote['source']}."
    if quote.get("delayed"):
        answer += " Бесплатные данные Московской биржи могут поступать с задержкой до 15 минут."
    return answer


def get_stock_quote_answer(user_text, history=None):
    company_query = extract_stock_query(user_text)
    if not company_query and history:
        # Для уточнений вроде «найди предыдущие котировки» берём компанию
        # из недавнего запроса пользователя, если она там явно названа.
        for item in reversed(history[-4:]):
            if isinstance(item, dict) and item.get("role") == "user":
                previous_text = str(item.get("content", ""))
                if is_stock_quote_request(previous_text):
                    company_query = extract_stock_query(previous_text)
                    if company_query:
                        break
    if not company_query:
        return "Уточни, акции какой компании тебя интересуют."

    # Кириллические названия в первую очередь ищем на Московской бирже.
    is_cyrillic = bool(re.search(r"[а-яё]", company_query, flags=re.IGNORECASE))
    providers = (fetch_moex_stock_quote, fetch_yahoo_stock_quote) if is_cyrillic else (fetch_yahoo_stock_quote, fetch_moex_stock_quote)
    errors = []
    for provider in providers:
        try:
            quote = provider(company_query)
            if quote:
                return format_stock_quote(quote)
        except Exception as exc:
            logger.warning("Stock quote provider %s failed: %s", provider.__name__, exc)
            errors.append(provider.__name__)

    return (
        f"Не удалось надёжно найти биржевую котировку для «{company_query}». "
        "Попробуй назвать тикер акции или уточнить биржу."
    )


def extract_currency_code(text):
    normalized = normalize_command(text)
    if re.search(r"\b(?:доллар\w*|usd)\b", normalized):
        return "USD", "доллар США", "долларов США"
    if re.search(r"\b(?:евро|eur)\b", normalized):
        return "EUR", "евро", "евро"
    if re.search(r"\b(?:юан\w*|cny)\b", normalized):
        return "CNY", "юань", "юаней"
    if re.search(r"\b(?:фунт\w*|gbp)\b", normalized):
        return "GBP", "фунт стерлингов", "фунтов стерлингов"
    return None, None, None


def _parse_cbr_currency_xml(xml_content, currency_code):
    """Извлекает курс валюты и дату, с которой он действует, из XML ЦБ РФ."""
    root = ET.fromstring(xml_content)
    effective_date_text = root.attrib.get("Date", "")
    effective_date = (
        datetime.strptime(effective_date_text, "%d.%m.%Y").date()
        if effective_date_text else None
    )

    for item in root.findall("Valute"):
        code = (item.findtext("CharCode") or "").strip().upper()
        if code != currency_code.upper():
            continue
        nominal_text = (item.findtext("Nominal") or "1").strip()
        value_text = (item.findtext("Value") or "").strip().replace(",", ".")
        nominal = float(nominal_text)
        value = float(value_text)
        if nominal <= 0:
            raise ValueError("Некорректный номинал валюты в ответе Банка России")
        return {
            "code": code,
            "name": (item.findtext("Name") or code).strip(),
            "value": value / nominal,
            "nominal": nominal,
            "date": effective_date.strftime("%d.%m.%Y") if effective_date else "",
            "effective_date": effective_date,
        }
    raise LookupError(f"В ответе Банка России нет курса {currency_code}")


def fetch_cbr_currency_rate(currency_code):
    """Получает действующий сегодня и самый новый опубликованный курс ЦБ РФ.

    Запрос с date_req возвращает курс на выбранную дату. Запрос без date_req,
    согласно документации ЦБ РФ, возвращает последнюю зарегистрированную дату;
    это позволяет заметить новый курс, опубликованный сегодня для действия завтра.
    """
    today_moscow = datetime.now(ZoneInfo("Europe/Moscow")).date()
    headers = {"User-Agent": "Mozilla/5.0 DeepSeekAlice/1.0"}
    url = "https://www.cbr.ru/scripts/XML_daily.asp"

    current_response = requests.get(
        url,
        params={"date_req": today_moscow.strftime("%d/%m/%Y")},
        headers=headers,
        timeout=15,
    )
    current_response.raise_for_status()
    current_rate = _parse_cbr_currency_xml(current_response.content, currency_code)

    latest_response = requests.get(
        url,
        headers=headers,
        timeout=15,
    )
    latest_response.raise_for_status()
    latest_rate = _parse_cbr_currency_xml(latest_response.content, currency_code)

    current_rate["today"] = today_moscow
    current_rate["latest"] = latest_rate
    return current_rate


def get_currency_rate_answer(user_text):
    code, currency_singular, currency_plural = extract_currency_code(user_text)
    if not code:
        return "Уточни, курс какой валюты тебя интересует."
    try:
        rate = fetch_cbr_currency_rate(code)
        value = f"{rate['value']:,.4f}".replace(",", " ").replace(".", ",")
        nominal = int(rate["nominal"])
        nominal_phrase = f"за 1 {currency_singular}" if nominal == 1 else f"за {nominal} {currency_plural}"
        answer = (
            f"Официальный курс Банка России на сегодня: {value} рубля {nominal_phrase}."
        )

        latest = rate.get("latest") or {}
        latest_date = latest.get("effective_date")
        today = rate.get("today")
        if latest_date and today and latest_date > today:
            latest_value = f"{latest['value']:,.4f}".replace(",", " ").replace(".", ",")
            latest_nominal = int(latest["nominal"])
            latest_nominal_phrase = (
                f"за 1 {currency_singular}" if latest_nominal == 1
                else f"за {latest_nominal} {currency_plural}"
            )
            answer += (
                f" Сегодня Банк России установил новый курс: {latest_value} рубля "
                f"{latest_nominal_phrase}; он вступит в силу {latest_date.strftime('%d.%m.%Y')}."
            )
        elif rate.get("date"):
            answer += f" Этот курс действует с {rate['date']}."
        return answer
    except Exception as exc:
        logger.warning("CBR currency rate lookup failed for %s: %s", code, exc)
        return (
            f"Не удалось получить последний официальный курс {currency_singular} "
            "с сайта Банка России. Попробуй повторить запрос немного позже."
        )


WEATHER_DEFAULT_LOCATION = {
    "name": "Бурдино",
    "latitude": 52.1373815,
    "longitude": 38.4722745,
    "timezone": "Europe/Moscow",
}


def extract_weather_location(user_text):
    """Извлекает название места и, если указана, страну; иначе использует Бурдино."""
    text = str(user_text or "").strip()
    text = re.sub(r"^алиса[, ]+", "", text, flags=re.IGNORECASE)

    match = re.search(
        r"\b(?:в|для)\s+(?:(?:селе|село|городе|город|деревне|"
        r"поселке|посёлке|поселок|посёлок)\s+)?(.+)",
        text,
        flags=re.IGNORECASE,
    )
    if not match:
        return None

    location = match.group(1).strip(" ,.!?;:")
    stop_pattern = (
        r"\b(?:на ближайшую неделю|на послезавтра|на выходных|"
        r"на выходные|на сегодня|на завтра|на неделю|"
        r"сегодня|завтра|послезавтра|сейчас|в выходные|"
        r"утром|днем|днём|вечером|ночью|пожалуйста)\b"
    )
    location = re.split(stop_pattern, location, maxsplit=1, flags=re.IGNORECASE)[0]
    location = re.sub(
        r"^(?:селе|село|городе|город|деревне|поселке|посёлке)\s+",
        "", location, flags=re.IGNORECASE,
    )
    location = re.sub(
        r"\s+(?:будет ли|будет|ожидается ли|ожидается|какая|какой|какое).*$",
        "", location, flags=re.IGNORECASE,
    ).strip(" ,.!?;:")
    return location or None


# Частые формы названий в русской речи. Для остальных названий
# дополнительно используются аккуратные варианты окончания слова.
WEATHER_LOCATION_ALIASES = {
    "москве": "Москва",
    "санкт-петербурге": "Санкт-Петербург",
    "петербурге": "Санкт-Петербург",
    "питере": "Санкт-Петербург",
    "воронеже": "Воронеж",
    "ростове-на-дону": "Ростов-на-Дону",
    "ростове на дону": "Ростов-на-Дону",
    "ростове": "Ростов",
    "йошкар-оле": "Йошкар-Ола",
    "йошкар оле": "Йошкар-Ола",
    "йошкар-оле": "Йошкар-Ола",
    "липецке": "Липецк",
    "курске": "Курск",
    "орле": "Орёл",
    "тамбове": "Тамбов",
    "туле": "Тула",
    "рязани": "Рязань",
    "казани": "Казань",
    "самаре": "Самара",
    "саратове": "Саратов",
    "волгограде": "Волгоград",
    "краснодаре": "Краснодар",
    "сочи": "Сочи",
    "екатеринбурге": "Екатеринбург",
    "челябинске": "Челябинск",
    "уфе": "Уфа",
    "перми": "Пермь",
    "омске": "Омск",
    "новосибирске": "Новосибирск",
    "красноярске": "Красноярск",
    "иркутске": "Иркутск",
    "владивостоке": "Владивосток",
    "калининграде": "Калининград",
    "париже": "Париж",
    "берлине": "Берлин",
    "лондоне": "Лондон",
    "риме": "Рим",
    "мадриде": "Мадрид",
    "праге": "Прага",
    "вене": "Вена",
    "стамбуле": "Стамбул",
    "нью-йорке": "Нью-Йорк",
}

WEATHER_COUNTRY_CODES = {
    "россия": "RU", "россии": "RU", "рф": "RU",
    "франция": "FR", "франции": "FR",
    "германия": "DE", "германии": "DE",
    "италия": "IT", "италии": "IT",
    "литва": "LT", "литве": "LT",
    "беларусь": "BY", "беларуси": "BY", "белоруссия": "BY",
    "украина": "UA", "украине": "UA",
    "польша": "PL", "польше": "PL",
    "чехия": "CZ", "чехии": "CZ",
    "австрия": "AT", "австрии": "AT",
    "турция": "TR", "турции": "TR",
    "сша": "US", "соединенные штаты": "US",
    "великобритания": "GB", "англия": "GB",
    "испания": "ES", "испании": "ES",
    "греция": "GR", "греции": "GR",
    "китай": "CN", "китае": "CN",
    "япония": "JP", "японии": "JP",
    "казахстан": "KZ", "казахстане": "KZ",
    "армения": "AM", "армении": "AM",
    "грузия": "GE", "грузии": "GE",
}


def _weather_normalize(value):
    return re.sub(r"[^a-zа-я0-9]", "", str(value or "").lower().replace("ё", "е"))


def _weather_city_and_country(location_name):
    """Разделяет город и явно указанную страну (через запятую или предлог)."""
    raw = str(location_name or "").strip(" ,.!?;:")
    parts = [part.strip() for part in raw.split(",") if part.strip()]
    if len(parts) > 1:
        city = parts[0]
        country_text = parts[-1].lower()
    else:
        country_match = re.search(
            r"\s+(?:в|во)\s+([а-яёa-z ]+)$", raw, flags=re.IGNORECASE
        )
        if country_match and country_match.group(1).strip().lower() in WEATHER_COUNTRY_CODES:
            city = raw[:country_match.start()].strip()
            country_text = country_match.group(1).strip().lower()
        else:
            city, country_text = raw, ""

    country_text = re.sub(r"^(?:страна\s+)", "", country_text)
    country_code = WEATHER_COUNTRY_CODES.get(country_text)
    return city, country_code


def _weather_query_variants(city):
    variants = [city]
    normalized_key = city.lower().replace("ё", "е")
    alias = WEATHER_LOCATION_ALIASES.get(normalized_key)
    if alias:
        variants.insert(0, alias)

    # Open-Meteo может не находить составные названия с дефисом
    # или русскую транслитерацию. Пробуем несколько эквивалентных форм.
    if normalized_key in ("ростове-на-дону", "ростове на дону",
                          "ростов-на-дону", "ростов на дону"):
        variants.extend(("Ростов-на-Дону", "Ростов на Дону",
                         "Rostov-on-Don", "Rostov-na-Donu", "Rostov"))
    elif normalized_key in ("санкт-петербурге", "санкт-петербург"):
        variants.extend(("Санкт-Петербург", "Санкт Петербург",
                         "Saint Petersburg"))
    elif normalized_key in ("нью-йорке", "нью-йорк"):
        variants.extend(("Нью-Йорк", "New York"))
    elif normalized_key in ("йошкар-оле", "йошкар оле",
                            "йошкар-ола", "йошкар ола"):
        variants.extend(("Йошкар-Ола", "Йошкар Ола", "Yoshkar-Ola", "Yoshkar Ola"))

    # Простые однословные формы: Москве -> Москва, Липецке -> Липецк.
    if " " not in city and "-" not in city:
        lower = city.lower()
        if lower.endswith(("ове", "еве", "ине", "ане")):
            variants.append(city[:-1])
        elif lower.endswith("е"):
            variants.extend((city[:-1], city[:-1] + "а"))
        elif lower.endswith("у"):
            variants.append(city[:-1] + "а")
        elif lower.endswith("ю"):
            variants.append(city[:-1] + "я")
    return list(dict.fromkeys(v.strip() for v in variants if v.strip()))


def resolve_weather_location(location_name):
    """Находит координаты места через Open-Meteo Geocoding с проверкой страны."""
    if not location_name:
        return dict(WEATHER_DEFAULT_LOCATION)

    city, requested_country = _weather_city_and_country(location_name)
    query_variants = _weather_query_variants(city)

    # Для общеизвестных зарубежных столиц задаём разумный приоритет,
    # чтобы одноимённые небольшие населённые пункты не подменяли город.
    preferred_countries = {
        "москва": "RU", "москве": "RU",
        "воронеж": "RU", "воронеже": "RU",
        "ростов-на-дону": "RU", "ростове-на-дону": "RU",
        "йошкар-ола": "RU", "йошкар-оле": "RU",
        "йошкар ола": "RU", "йошкар оле": "RU",
        "липецк": "RU", "липецке": "RU",
        "париж": "FR", "париже": "FR",
        "берлин": "DE", "берлине": "DE",
        "лондон": "GB", "лондоне": "GB",
        "рим": "IT", "риме": "IT",
        "мадрид": "ES", "мадриде": "ES",
        "прага": "CZ", "праге": "CZ",
        "вена": "AT", "вене": "AT",
        "стамбул": "TR", "стамбуле": "TR",
        "нью-йорк": "US", "нью-йорке": "US",
    }
    preferred_country = requested_country or preferred_countries.get(
        city.lower().replace("ё", "е")
    )

    all_results = []
    seen = set()
    for language in ("ru", "en"):
        for query_variant in query_variants:
            geocoding_data = _weather_cached_json(
                "https://geocoding-api.open-meteo.com/v1/search",
                {
                    "name": query_variant,
                    "count": 10,
                    "language": language,
                    "format": "json",
                },
                headers={"User-Agent": "DeepSeekAlisa/1.0"},
                timeout=12,
                ttl=86400,
            )
            for item in geocoding_data.get("results") or []:
                key = (
                    item.get("id"), item.get("latitude"),
                    item.get("longitude"), item.get("country_code"),
                )
                if key not in seen:
                    seen.add(key)
                    all_results.append(item)
            # Не прекращаем поиск после первого результата: проверяем
            # варианты написания и язык, чтобы выбрать правильную страну.

    if preferred_country:
        matching = [
            item for item in all_results
            if str(item.get("country_code", "")).upper() == preferred_country
        ]
        if not matching:
            country_name = next(
                (name for name, code in WEATHER_COUNTRY_CODES.items()
                 if code == preferred_country), preferred_country
            )
            raise LookupError(
                f"Населённый пункт «{city}» в указанной стране не найден"
            )
        all_results = matching

    if not all_results:
        raise LookupError(f"Населённый пункт «{location_name}» не найден")

    canonical_city = WEATHER_LOCATION_ALIASES.get(
        city.lower().replace("ё", "е"), city
    )
    city_norm = _weather_normalize(canonical_city)
    def rank(item):
        item_name = _weather_normalize(item.get("name", ""))
        feature = item.get("feature_code", "")
        return (
            0 if item_name == city_norm else 1,
            0 if feature in ("PPLC", "PPLA", "PPLA2", "PPLA3", "PPLA4", "PPL") else 1,
            0 if str(item.get("country_code", "")).upper() == "RU" else 1,
            -int(item.get("population") or 0),
        )

    all_results.sort(key=rank)
    chosen = all_results[0]
    name_parts = [str(chosen.get("name") or city)]
    admin1 = chosen.get("admin1")
    country = chosen.get("country")
    if admin1 and admin1 not in name_parts:
        name_parts.append(str(admin1))
    if country and country not in name_parts:
        name_parts.append(str(country))

    return {
        "name": ", ".join(name_parts),
        "latitude": float(chosen["latitude"]),
        "longitude": float(chosen["longitude"]),
        "timezone": chosen.get("timezone") or "auto",
    }


def weather_description(code):
    """Переводит коды погоды WMO в короткие русские описания."""
    code = int(code)
    if code == 0:
        return "ясно"
    if code == 1:
        return "преимущественно ясно"
    if code == 2:
        return "переменная облачность"
    if code == 3:
        return "пасмурно"
    if code in (45, 48):
        return "туман"
    if code in (51, 53, 55, 56, 57):
        return "морось"
    if code in (61, 63, 65, 66, 67):
        return "дождь"
    if code in (71, 73, 75, 77):
        return "снег"
    if code in (80, 81, 82):
        return "ливень"
    if code in (85, 86):
        return "снегопад"
    if code in (95, 96, 99):
        return "гроза"
    return "переменная погода"


def wind_direction_text(degrees):
    directions = (
        "северный", "северо-восточный", "восточный", "юго-восточный",
        "южный", "юго-западный", "западный", "северо-западный",
    )
    return directions[int((float(degrees) + 22.5) // 45) % 8]


def _met_symbol_to_wmo(symbol):
    """Приближённо сопоставляет погодные символы MET Norway кодам WMO."""
    symbol = str(symbol or "").lower().split("_")[0]
    if symbol.startswith("clearsky"):
        return 0
    if symbol.startswith("fair"):
        return 1
    if symbol.startswith("partlycloudy"):
        return 2
    if symbol.startswith("cloudy"):
        return 3
    if symbol.startswith("fog"):
        return 45
    if "thunder" in symbol:
        return 95
    if "snow" in symbol:
        return 71 if "light" in symbol or "showers" in symbol else 73
    if "sleet" in symbol:
        return 66
    if "rain" in symbol:
        if "heavy" in symbol:
            return 65
        if "showers" in symbol:
            return 80
        return 61
    return 3


def _get_met_weather_data(location):
    """Получает и приводит прогноз MET Norway к структуре Open-Meteo."""
    params = {
        "lat": f"{location['latitude']:.5f}",
        "lon": f"{location['longitude']:.5f}",
    }
    data = _weather_cached_json(
        "https://api.met.no/weatherapi/locationforecast/2.0/compact",
        params,
        headers={
            "User-Agent": (
                "DeepSeekAlisa/1.0 "
                "(https://github.com/gennadiyjd-afk/deepseek-alisa/issues)"
            ),
            "Accept": "application/json",
        },
        timeout=20,
        ttl=10800,
    )
    series = (data.get("properties") or {}).get("timeseries") or []
    if not series:
        raise ValueError("MET Norway вернул пустой прогноз")

    tz_name = location.get("timezone") or "Europe/Moscow"
    try:
        local_tz = ZoneInfo(tz_name)
    except Exception:
        local_tz = ZoneInfo("UTC")

    parsed = []
    for item in series:
        try:
            stamp = datetime.fromisoformat(
                item["time"].replace("Z", "+00:00")
            ).astimezone(local_tz)
        except Exception:
            continue
        details = ((item.get("data") or {}).get("instant") or {}).get("details") or {}
        next_data = (item.get("data") or {}).get("next_1_hours") or (item.get("data") or {}).get("next_6_hours") or {}
        summary = next_data.get("summary") or {}
        symbol = summary.get("symbol_code")
        precip = (next_data.get("details") or {}).get("precipitation_amount")
        parsed.append((stamp, details, _met_symbol_to_wmo(symbol), precip))
    if not parsed:
        raise ValueError("MET Norway не вернул пригодные временные точки")

    now_local = datetime.now(local_tz)
    current_entry = min(parsed, key=lambda row: abs((row[0] - now_local).total_seconds()))
    _, current_details, current_code, _ = current_entry
    current = {
        "temperature_2m": current_details.get("air_temperature"),
        "relative_humidity_2m": current_details.get("relative_humidity"),
        "weather_code": current_code,
        "wind_speed_10m": current_details.get("wind_speed"),
        "wind_direction_10m": current_details.get("wind_from_direction"),
    }

    grouped = {}
    for row in parsed:
        grouped.setdefault(row[0].date().isoformat(), []).append(row)
    dates = sorted(grouped)
    daily = {
        "time": [], "weather_code": [], "temperature_2m_max": [],
        "temperature_2m_min": [], "precipitation_probability_max": [],
        "precipitation_sum": [], "wind_speed_10m_max": [],
    }
    for date_text in dates:
        rows = grouped[date_text]
        temps = [r[1].get("air_temperature") for r in rows if r[1].get("air_temperature") is not None]
        if not temps:
            continue
        representative = min(
            rows,
            key=lambda r: abs((r[0].hour * 60 + r[0].minute) - 12 * 60),
        )
        winds = [r[1].get("wind_speed") for r in rows if r[1].get("wind_speed") is not None]
        precip_values = [r[3] for r in rows if r[3] is not None]
        daily["time"].append(date_text)
        daily["weather_code"].append(representative[2])
        daily["temperature_2m_max"].append(max(temps))
        daily["temperature_2m_min"].append(min(temps))
        daily["precipitation_probability_max"].append(None)
        daily["precipitation_sum"].append(sum(precip_values) if precip_values else None)
        daily["wind_speed_10m_max"].append(max(winds) if winds else None)

    if not daily["time"]:
        raise ValueError("MET Norway не вернул дневные значения температуры")
    return {
        "current": current,
        "daily": daily,
        "timezone": tz_name,
    }


def get_weather_answer(user_text):
    """Получает прогноз через Open-Meteo с резервным источником MET Norway."""
    try:
        location_query = extract_weather_location(user_text)
        location = resolve_weather_location(location_query)
        forecast_params = {
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "current": (
                "temperature_2m,relative_humidity_2m,apparent_temperature,"
                "precipitation,rain,showers,snowfall,weather_code,"
                "wind_speed_10m,wind_direction_10m,wind_gusts_10m"
            ),
            "daily": (
                "weather_code,temperature_2m_max,temperature_2m_min,"
                "precipitation_probability_max,precipitation_sum,"
                "wind_speed_10m_max,sunrise,sunset"
            ),
            "forecast_days": 10,
            "timezone": location.get("timezone", "auto"),
            "wind_speed_unit": "ms",
        }
        weather_source = "Open-Meteo"
        try:
            data = _weather_cached_json(
                "https://api.open-meteo.com/v1/forecast",
                forecast_params,
                headers={"User-Agent": "DeepSeekAlisa/1.0"},
                timeout=15,
                ttl=1800,
                failure_ttl=600,
            )
        except Exception as primary_exc:
            logger.warning(
                "Open-Meteo failed; trying MET Norway fallback: %s",
                primary_exc,
            )
            data = _get_met_weather_data(location)
            weather_source = "MET Norway"
        current = data.get("current") or {}
        daily = data.get("daily") or {}
        dates = daily.get("time") or []
        if not current or not dates:
            raise ValueError("Open-Meteo вернул неполный прогноз")

        tz_name = data.get("timezone") or "Europe/Moscow"
        try:
            local_now = datetime.now(ZoneInfo(tz_name))
        except Exception:
            local_now = datetime.now(ZoneInfo("Europe/Moscow"))
        today = local_now.date()
        tomorrow = today.fromordinal(today.toordinal() + 1)
        query = normalize_command(user_text)
        is_tomorrow = "завтра" in query or "послезавтра" in query
        is_day_after = "послезавтра" in query
        is_weekend = "выходн" in query
        is_week = any(term in query for term in ("на неделю", "неделю", "на 7 дней", "семь дней"))

        place = location["name"]
        if location_query is None:
            place = "Бурдино"

        if is_week:
            day_lines = []
            for index, date_text in enumerate(dates[:7]):
                date_obj = datetime.strptime(date_text, "%Y-%m-%d").date()
                weekday = ("понедельник", "вторник", "среда", "четверг",
                           "пятница", "суббота", "воскресенье")[date_obj.weekday()]
                code = (daily.get("weather_code") or [])[index]
                low = (daily.get("temperature_2m_min") or [])[index]
                high = (daily.get("temperature_2m_max") or [])[index]
                day_lines.append(
                    f"{weekday.capitalize()}: {weather_description(code)}, "
                    f"от {round(low)} до {round(high)} градусов"
                )
            return f"Прогноз на неделю для {place}. " + ". ".join(day_lines) + f". Данные прогноза — {weather_source}."

        if is_weekend:
            days_until_saturday = (5 - today.weekday()) % 7
            if today.weekday() == 6:
                days_until_saturday = 6
            weekend_start = today + timedelta(days=days_until_saturday)
            weekend_indexes = []
            for index, date_text in enumerate(dates):
                date_obj = datetime.strptime(date_text, "%Y-%m-%d").date()
                if date_obj.weekday() >= 5 and date_obj >= weekend_start:
                    weekend_indexes.append(index)
                if len(weekend_indexes) == 2:
                    break
            if weekend_indexes:
                day_lines = []
                for index in weekend_indexes:
                    date_obj = datetime.strptime(dates[index], "%Y-%m-%d").date()
                    weekday = "субботу" if date_obj.weekday() == 5 else "воскресенье"
                    code = daily["weather_code"][index]
                    low = daily["temperature_2m_min"][index]
                    high = daily["temperature_2m_max"][index]
                    day_lines.append(
                        f"в {weekday} — {weather_description(code)}, "
                        f"от {round(low)} до {round(high)} градусов"
                    )
                return f"Прогноз на выходные. Населённый пункт: {place}. " + "; ".join(day_lines) + f". Данные прогноза — {weather_source}."

        target_date = today
        if is_tomorrow:
            target_date = tomorrow if not is_day_after else today.fromordinal(today.toordinal() + 2)
        target_index = next(
            (i for i, date_text in enumerate(dates) if date_text == target_date.isoformat()),
            None,
        )
        if target_index is None:
            raise LookupError("На запрошенную дату прогноза нет")

        code = daily["weather_code"][target_index]
        low = daily["temperature_2m_min"][target_index]
        high = daily["temperature_2m_max"][target_index]
        rain_chance = (daily.get("precipitation_probability_max") or [None] * len(dates))[target_index]
        rain_sum = (daily.get("precipitation_sum") or [None] * len(dates))[target_index]
        wind_max = (daily.get("wind_speed_10m_max") or [None] * len(dates))[target_index]
        day_label = "послезавтра" if is_day_after else ("завтра" if is_tomorrow else "сегодня")

        if not is_tomorrow:
            temp = current.get("temperature_2m")
            feels = current.get("apparent_temperature")
            humidity = current.get("relative_humidity_2m")
            current_code = current.get("weather_code", code)
            wind = current.get("wind_speed_10m")
            wind_dir = current.get("wind_direction_10m")
            if location_query is None:
                answer = (
                    f"Погода в {place} сейчас: {round(temp)} градусов, "
                    f"{weather_description(current_code)}"
                )
            else:
                answer = (
                    f"Погода сейчас. Населённый пункт: {place}. "
                    f"Температура {round(temp)} градусов, {weather_description(current_code)}"
                )
            if feels is not None:
                answer += f", ощущается как {round(feels)}"
            answer += (
                f". Сегодня ожидается от {round(low)} до {round(high)} градусов"
                f", {weather_description(code)}"
            )
            if rain_chance is not None:
                answer += f", вероятность осадков до {int(rain_chance)} процентов"
            if wind is not None:
                answer += f". Ветер {wind_direction_text(wind_dir or 0)}, скорость около {round(wind)} метров в секунду"
            if humidity is not None:
                answer += f". Влажность {int(humidity)} процентов"
            return answer + f". Данные прогноза — {weather_source}."
        if location_query is None:
            place_phrase = f"для {place}"
        else:
            place_phrase = f"для населённого пункта {place}"
        answer = (
            f"Прогноз на {day_label} {place_phrase}: {weather_description(code)}, "
            f"температура от {round(low)} до {round(high)} градусов"
        )
        if rain_chance is not None:
            answer += f", вероятность осадков до {int(rain_chance)} процентов"
        if rain_sum is not None and float(rain_sum) > 0:
            answer += f", ожидается около {float(rain_sum):.1f}".replace(".", ",") + " миллиметра осадков"
        if wind_max is not None:
            answer += f". Максимальная скорость ветра около {round(wind_max)} метров в секунду"
        return answer + f". Данные прогноза — {weather_source}."

    except Exception as exc:
        logger.warning("Weather lookup failed: %s", exc)
        if isinstance(exc, LookupError):
            return str(exc) + ". Уточни название населённого пункта или попробуй ещё раз."
        return "Не удалось получить прогноз погоды. Попробуй повторить запрос немного позже."


def is_complex_question(text):
    """Определяет запросы, которым обычно требуется длительная обработка."""
    normalized = normalize_command(text)
    complex_phrases = (
        "подробно проанализируй",
        "проведи анализ",
        "глубокий анализ",
        "сравни подробно",
        "составь подробный план",
        "разработай стратегию",
        "подготовь исследование",
        "напиши большую программу",
        "разбери по пунктам",
        "максимально подробно",
        "подробно расскажи",
        "расскажи подробно",
        "объясни подробно",
        "детально объясни",
        "развернутый ответ",
        "развернуто",
        "пошаговая инструкция",
        "подробная инструкция",
        "сравни и объясни",
        "подробн",
        "детальн",
        "развернут",
        "глубоко",
    )
    if any(phrase in normalized for phrase in complex_phrases):
        return True

    # Длинные многочастные запросы чаще требуют заметно больше времени.
    words = normalized.split()
    if len(words) >= 35 or len(normalized) >= 240:
        return True

    return False


def is_detailed_search_request(text):
    """Выбирает развёрнутый формат для поисковых запросов со списком материалов."""
    normalized = normalize_command(text).replace("ё", "е")
    list_markers = (
        "перечисли", "список", "по каждой публикации", "по каждой новости",
        "каждую публикацию", "каждую новость", "заголовок", "краткое содержание",
        "содержание каждой", "сводку по каждой",
    )
    asks_for_multiple = bool(re.search(r"\b(?:две|три|четыре|пять|несколько|все)\b", normalized))
    has_list_request = any(marker in normalized for marker in list_markers)
    return is_complex_question(text) or (has_list_request and asks_for_multiple) or (
        "заголовок" in normalized and "содержание" in normalized
    )


def remember_completed_answer(job_key, job):
    """Хранит два самых новых ответа; повторное прослушивание не меняет их возраст."""
    answer_text = str(job.get("answer") or "").strip()
    if not answer_text:
        return
    records = completed_answers.setdefault(job_key, [])
    if not job.get("completed_at_ns"):
        job["completed_at_ns"] = time.time_ns()
    created_at_ns = int(job["completed_at_ns"])
    record = {
        "job_id": str(job.get("job_id") or ""),
        "answer": answer_text,
        "user_text": str(job.get("user_text") or ""),
        "history": job.get("history", [])[-4:],
        "created_at_ns": created_at_ns,
        "updated_at": int(time.time()),
    }
    # Один и тот же результат может пройти через несколько ветвей сохранения.
    records[:] = [item for item in records if item.get("job_id") != record["job_id"]]
    records.append(record)

    def age_key(item):
        # Старые Redis-записи не содержат created_at_ns: используем updated_at.
        value = item.get("created_at_ns")
        if value is None:
            value = int(item.get("updated_at") or 0) * 1_000_000_000
        return int(value)

    # Новый ответ всегда первый, предыдущий — второй. При этом возраст
    # берётся из timestamp, а не из текущей позиции после команды повтора.
    records.sort(key=age_key, reverse=True)
    del records[MAX_COMPLETED_ANSWERS:]


def save_job_result(session_id, job_id, result):
    """Записывает результат и автоматически вызывает навык, если ожидание уже объявлено."""
    should_auto_deliver = False
    with jobs_lock:
        current = search_jobs.get(session_id)
        if current and current.get("job_id") == job_id:
            current.update(result)
            if result.get("status") == "ready" and current.get("kind") != "live_chat":
                # Фиксируем последний готовый ответ отдельно от активной очереди.
                # Это позволяет повторить его после завершения/прерывания озвучивания.
                answer_text = str(result.get("answer") or "").strip()
                if answer_text:
                    latest_answers[session_id] = {
                        "answer": answer_text,
                        "user_text": str(current.get("user_text") or ""),
                        "history": current.get("history", [])[-4:],
                        "updated_at": int(time.time()),
                    }
                    remember_completed_answer(session_id, current)
                persist_latest_answer(answer_text, current.get("user_text", ""))
            should_auto_deliver = (
                result.get("status") == "ready"
                and bool(current.get("auto_delivery"))
            )
            persist_job_maps()
        else:
            interrupted = interrupted_list(session_id)
            for saved_job in interrupted:
                if saved_job.get("job_id") == job_id:
                    saved_job.update(result)
                    if result.get("status") == "ready":
                        answer_text = str(result.get("answer") or "").strip()
                        if answer_text:
                            latest_answers[session_id] = {
                                "answer": answer_text,
                                "user_text": str(saved_job.get("user_text") or ""),
                                "history": saved_job.get("history", [])[-4:],
                                "updated_at": int(time.time()),
                            }
                            remember_completed_answer(session_id, saved_job)
                        persist_latest_answer(answer_text, saved_job.get("user_text", ""))
                    persist_job_maps()
                    logger.info("Background result saved for an interrupted conversation")
                    return
            logger.info("Discarded result of an outdated task")
            return

    if should_auto_deliver:
        auto_deliver_ready_job(session_id, job_id)


def ask_ai(
    messages,
    timeout=25,
    max_tokens=1000,
    log_diagnostics=False,
    retry_on_length=False,
    retry_max_tokens=None,
):
    """Запрашивает ответ у RouterAPI с одной повторной попыткой при сбое."""
    if not API_KEY:
        raise RuntimeError("ROUTER_API_KEY is missing")

    last_error = None

    # Повторяем временные сбои и ответы без текста.
    # Для живого разговора дополнительно повторяем ответ, если провайдер
    # явно сообщил, что генерация остановилась из-за лимита токенов.
    # История и результаты Tavily при этом не запрашиваются повторно.
    for attempt in range(2):
        if attempt == 0:
            current_max_tokens = max_tokens
        elif retry_on_length and retry_max_tokens is not None:
            current_max_tokens = int(retry_max_tokens)
        else:
            current_max_tokens = max(max_tokens * 2, 4000)
        current_timeout = timeout if attempt == 0 else max(timeout, 75)

        if attempt:
            logger.warning(
                "Retrying RouterAPI request: max_tokens=%s, timeout=%s",
                current_max_tokens,
                current_timeout,
            )

        try:
            response = requests.post(
                API_URL,
                headers={
                    "Authorization": f"Bearer {API_KEY}",
                    "Content-Type": "application/json",
                },
                json={
                    "model": "deepseek/deepseek-v4-flash",
                    "messages": messages,
                    "thinking": {"type": "disabled"},
                    "max_tokens": current_max_tokens,
                },
                timeout=current_timeout,
            )
            response.raise_for_status()
            data = response.json()

        except requests.exceptions.Timeout as exc:
            last_error = exc
            logger.warning(
                "RouterAPI timeout on attempt %s/2 after %s seconds",
                attempt + 1,
                current_timeout,
            )
            if attempt == 0:
                continue
            raise

        choices = data.get("choices") if isinstance(data, dict) else None

        if not isinstance(choices, list) or not choices:
            logger.error(
                "AI response has no choices: status=%s, keys=%s",
                response.status_code,
                list(data.keys()) if isinstance(data, dict) else type(data).__name__,
            )
            last_error = RuntimeError("Empty AI response")
            if attempt == 0:
                continue
            raise last_error

        choice = choices[0] if isinstance(choices[0], dict) else {}
        message = choice.get("message") or {}
        if not isinstance(message, dict):
            message = {}

        content = message.get("content", "")
        answer = ""

        if isinstance(content, str):
            answer = content.strip()
        elif isinstance(content, list):
            parts = []
            for item in content:
                if isinstance(item, str):
                    parts.append(item)
                elif isinstance(item, dict):
                    text_part = item.get("text")
                    if isinstance(text_part, str):
                        parts.append(text_part)
            answer = "\n".join(parts).strip()

        if answer:
            finish_reason = str(choice.get("finish_reason") or "").lower()
            if log_diagnostics:
                usage = data.get("usage") or {}
                logger.info(
                    "LIVE_CHAT_DIAG: attempt=%s, finish_reason=%s, "
                    "answer_chars=%s, max_tokens=%s, usage=%s",
                    attempt + 1,
                    finish_reason or None,
                    len(answer),
                    current_max_tokens,
                    usage,
                )

            if retry_on_length and finish_reason == "length":
                if attempt == 0:
                    logger.warning(
                        "RouterAPI truncated live-chat answer at token limit; "
                        "retrying with max_tokens=%s",
                        retry_max_tokens if retry_max_tokens is not None else max(max_tokens * 2, 4000),
                    )
                    continue
                logger.error(
                    "RouterAPI live-chat answer is still truncated after retry; "
                    "discarding incomplete answer (max_tokens=%s, chars=%s)",
                    current_max_tokens,
                    len(answer),
                )
                raise RuntimeError("Live-chat answer truncated by token limit")

            if attempt:
                logger.info("RouterAPI response recovered on retry")
            return answer

        logger.warning(
            "Empty AI content: attempt=%s/2, status=%s, finish_reason=%s, "
            "message_keys=%s, content_type=%s, content_length=%s, "
            "reasoning_present=%s, reasoning_length=%s, refusal_present=%s, "
            "tool_calls_present=%s, usage=%s",
            attempt + 1,
            response.status_code,
            choice.get("finish_reason"),
            list(message.keys()),
            type(content).__name__,
            len(content) if isinstance(content, (str, list)) else 0,
            bool(message.get("reasoning")),
            len(str(message.get("reasoning", ""))),
            bool(message.get("refusal")),
            bool(message.get("tool_calls")),
            data.get("usage"),
        )
        last_error = RuntimeError("Empty AI response")
        if attempt == 0:
            continue
        raise last_error

    raise last_error or RuntimeError("Empty AI response")

def build_chat_messages(user_text, history):
    # Передаём модели актуальную дату по московскому времени,
    # чтобы она не полагалась на устаревшие внутренние сведения.
    today_moscow = datetime.now(ZoneInfo("Europe/Moscow")).strftime("%d.%m.%Y")
    detailed = is_complex_question(user_text)
    detail_instruction = (
        "Для этого запроса подготовь содержательный, подробный и законченный ответ "
        "примерно на 1200–1800 символов. Разбей изложение по смыслу на абзацы. "
        "Не пытайся самостоятельно делить его на голосовые части и не спрашивай "
        "о продолжении: это сделает программа."
        if detailed else
        "На обычный вопрос отвечай кратко, обычно в 1–3 предложениях."
    )
    messages = [
        {
            "role": "system",
            "content": (
                "Ты — DeepSeek Алиса, голосовой ИИ-помощник "
                "для навыка Яндекс Алисы. "
                f"Сегодняшняя дата по московскому времени: {today_moscow}. "
                "Если пользователь спрашивает, какое сегодня число, "
                "какой сегодня день или какой сейчас год, отвечай по этой дате, "
                "не полагайся на собственные внутренние сведения о текущей дате. "
                "Если спрашивают имя, отвечай: "
                "«Я твой интеллектуальный помощник DeepSeek Алиса». "
                "Всегда говори о себе в женском роде: "
                "я рада, я поняла, я подготовила, я нашла. "
                "Твоего постоянного собеседника зовут Геннадий. "
                "Обращайся к нему на «ты» во всех ответах, никогда не переходи на «вы». "
                "Используй имя Геннадий естественно, но не слишком часто. "
                "Не называй себя ChatGPT или OpenAI. "
                "Отвечай только по-русски. "
                "Не приветствуй пользователя без повода "
                "и не представляйся повторно. "
                "Учитывай историю разговора и понимай "
                "короткие уточнения по контексту. "
                "Обычные вопросы — отвечай кратко, понятно и по существу. "
                + detail_instruction + " "
                "Если пользователь просит подробный ответ, раскрывай тему "
                "последовательно и полно. Не дели ответ на части самостоятельно "
                "и не спрашивай о продолжении: голосовая программа сделает это. "
                "Если говорят «Кратко», дай краткое изложение. "
                "Если просят подробнее раскрыть отдельный момент, "
                "сосредоточься именно на нём. "
                "Говори естественно, как в обычном разговоре. "
                "Если пользователь просит анекдот или шутку, обязательно расскажи её целиком, " "с понятной развязкой и смешным финалом. Не заканчивай на завязке. " "Не обрывай ответ на полуслове."
            ),
        }
    ]

    for item in history[-4:]:
        if isinstance(item, dict) and item.get("role") in ("user", "assistant"):
            messages.append({
                "role": item["role"],
                "content": str(item.get("content", ""))[:400],
            })

    messages.append({"role": "user", "content": user_text})
    return messages


def complete_joke_if_needed(answer, messages):
    """Проверяет, закончен ли анекдот, и при необходимости дописывает финал."""
    answer = str(answer or "").strip()
    if not answer:
        return answer

    review_messages = list(messages)
    review_messages.append({"role": "assistant", "content": answer})
    review_messages.append({
        "role": "user",
        "content": (
            "Проверь предыдущий ответ. Если анекдот или шутка полностью "
            "рассказаны и имеют понятную смешную развязку, ответь ровно "
            "одним словом: COMPLETE. Если ответ оборван или в нём нет "
            "развязки, верни полный законченный вариант именно этого "
            "анекдота: сохрани завязку и допиши недостающую часть с финалом. "
            "Не объясняй юмор, не добавляй другой анекдот и не обращайся "
            "к собеседнику. Верни только готовый текст."
        ),
    })

    try:
        checked = ask_ai(review_messages, timeout=35, max_tokens=700).strip()
        if checked.upper() == "COMPLETE":
            logger.info("Joke completeness check passed")
            return answer
        if checked:
            logger.info("Incomplete joke repaired")
            return checked
    except Exception:
        logger.exception("Joke completeness check failed")

    return answer


def chat_in_background(session_id, job_id, user_text, history):
    try:
        logger.info("Background chat started")
        messages = build_chat_messages(user_text, history)
        ai_started = time.perf_counter()
        answer = ask_ai(
            messages,
            timeout=60,
            max_tokens=1800 if is_complex_question(user_text) else 1000,
        )
        if is_joke_request(user_text):
            answer = complete_joke_if_needed(answer, messages)

        logger.info(
            "Background chat AI completed in %.2f seconds",
            time.perf_counter() - ai_started,
        )

        result = {
            "status": "ready",
            "answer": answer,
        }
        save_job_result(session_id, job_id, result)
        logger.info("Background chat completed")
        return result

    except Exception:
        logger.exception("Background chat failed")
        result = {
            "status": "error",
            "answer": "",
        }
        save_job_result(session_id, job_id, result)
        return result

def complete_answer_if_cut_off(answer, messages):
    """Проверяет конец ответа и просит модель закончить оборванную мысль."""
    answer = str(answer or "").strip()
    if not answer:
        return answer

    # Закрывающие кавычки и скобки не должны мешать проверке знака конца.
    ending = answer.rstrip()
    if ending.endswith((".", "!", "?", "…", "»", "”", '"', "'", ")", "]")):
        return answer

    logger.warning("Search answer appears to be cut off; requesting completion")
    repair_messages = list(messages)
    repair_messages.append({"role": "assistant", "content": answer})
    repair_messages.append({
        "role": "user",
        "content": (
            "Предыдущий ответ оборвался до завершения последней мысли. "
            "Продолжи строго с того места, где он остановился. "
            "Не повторяй уже сказанное и не начинай новый ответ. "
            "Закончи оборванную фразу и мысль. Верни только продолжение, "
            "без вступления и без вопроса о продолжении."
        ),
    })

    try:
        continuation = ask_ai(repair_messages, timeout=35, max_tokens=700).strip()
        continuation = remove_source_links(continuation)
        if continuation:
            answer = answer.rstrip() + " " + continuation.lstrip()
            logger.info("Search answer completion added")
    except Exception:
        logger.exception("Could not complete cut-off search answer")

    # Не выдаём последнюю оборванную фразу как завершённую.
    final_check = answer.rstrip()
    if final_check and not final_check.endswith((".", "!", "?", "…", "»", "”", '"', "'", ")", "]")):
        answer = answer.rstrip(" ,;:-") + "."
    return answer



def _xml_local_name(tag):
    """Возвращает имя XML-тега без пространства имён."""
    return str(tag).rsplit("}", 1)[-1].lower()


def _xml_direct_text(element, names):
    """Ищет текст одного из непосредственных дочерних XML-элементов."""
    wanted = set(names)
    for child in list(element):
        if _xml_local_name(child.tag) in wanted:
            value = " ".join("".join(child.itertext()).split())
            if value:
                return value
    return ""


def extract_requested_search_domain(user_text):
    """Извлекает домен из явного требования искать на конкретном сайте."""
    text = str(user_text or "")

    # Сначала распознаём домен, если пользователь назвал его напрямую:
    # «с lenta.ru», «с сайта lenta.ru», «на interfax.ru».
    match = re.search(
        r"\b(?:с|со|на|из)\s+"
        r"(?:(?:сайта|сайте|сайту|ресурса|ресурсе|портала|портале|домена|домене)\s+)?"
        r"(?:https?://)?(?:www\.)?([a-z0-9-]+(?:\.[a-z0-9-]+)+)",
        text,
        flags=re.IGNORECASE,
    )
    if match:
        domain = match.group(1).lower().strip(".")
        if re.fullmatch(r"[a-z0-9-]+(?:\.[a-z0-9-]+)+", domain):
            return domain

    # Если пользователь назвал издание словами после конструкции
    # «на сайте», «с сайта», «издания/портала» и т. п.,
    # ограничиваем поиск доменом из нашего небольшого списка.
    source_match = re.search(
        r"\b(?:с|со|на|из)\s+"
        r"(?:(?:сайта|сайте|сайту|ресурса|ресурсе|портала|портале)\s+)?"
        r"(.+)$",
        text,
        flags=re.IGNORECASE,
    )
    if source_match:
        source_name = source_match.group(1).casefold().replace("ё", "е")
        publication_domains = (
            (("лента.ру", "лента"), "lenta.ru"),
            (("рбк",), "rbc.ru"),
            (("интерфакс",), "interfax.ru"),
            (("известия",), "iz.ru"),
            (("тасс",), "tass.ru"),
            (("риа новости", "риа"), "ria.ru"),
            (("коммерсантъ", "коммерсант"), "kommersant.ru"),
            (("ведомости",), "vedomosti.ru"),
            (("газета.ru", "газета ru"), "gazeta.ru"),
            (("аргументы и факты", "аиф"), "aif.ru"),
        )
        for aliases, domain in publication_domains:
            for alias in aliases:
                alias_pattern = re.escape(alias).replace(r"\.", r"\.?\s*")
                if re.search(r"(?<!\w)" + alias_pattern + r"(?!\w)", source_name):
                    return domain

    # Неизвестные издания не подменяем догадкой: их определит Яндекс
    # по исходному запросу пользователя.
    return ""


class _TelegramPublicChannelParser(HTMLParser):
    """Извлекает текст и время отдельных публикаций из публичного preview Telegram."""
    VOID_TAGS = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}
    BLOCK_TAGS = {"p", "div", "br", "li", "blockquote"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.posts = []
        self.current = None
        self.capture_depth = 0

    def _finish_post(self):
        if not self.current:
            return
        text = " ".join("".join(self.current["parts"]).replace("\xa0", " ").split())
        if text:
            self.posts.append({
                "post_id": self.current.get("post_id", ""),
                "date": self.current.get("date", ""),
                "text": text,
            })
        self.current = None
        self.capture_depth = 0

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        classes = set(str(attrs.get("class", "")).split())
        if "tgme_widget_message_wrap" in classes:
            self._finish_post()
            self.current = {
                "post_id": str(attrs.get("data-post", "")),
                "date": "",
                "parts": [],
            }

        if self.current and tag == "time" and attrs.get("datetime"):
            self.current["date"] = str(attrs["datetime"])

        if self.current and "tgme_widget_message_text" in classes:
            self.capture_depth = 1
            return

        if self.capture_depth:
            if tag in self.BLOCK_TAGS:
                self.current["parts"].append(" ")
            if tag not in self.VOID_TAGS:
                self.capture_depth += 1

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in self.VOID_TAGS:
            self.handle_endtag(tag)

    def handle_endtag(self, tag):
        if self.capture_depth:
            self.capture_depth -= 1
            if self.capture_depth == 0 and self.current:
                self.current["parts"].append(" ")

    def handle_data(self, data):
        if self.current and self.capture_depth:
            self.current["parts"].append(data)

    def close(self):
        super().close()
        self._finish_post()


def is_telegram_channel_request(text):
    """Распознаёт запрос именно к каналу «Раньше всех. Ну почти.»."""
    normalized = normalize_command(text).replace("ё", "е")
    # Общие слова «Телеграм» или «телеграм-канал» сами по себе
    # не должны переключать поиск на этот конкретный источник.
    return (
        "bbbreaking" in normalized
        or "раньше всех" in normalized
    )


def telegram_channel_search_sources(limit=20):
    """Получает последние публикации публичного канала @bbbreaking без авторизации."""
    channel_url = "https://t.me/s/bbbreaking"
    response = requests.get(
        channel_url,
        headers={
            "User-Agent": "Mozilla/5.0 (compatible; DeepSeekAlisaNews/1.0)",
            "Accept": "text/html,application/xhtml+xml",
        },
        timeout=(7, 20),
    )
    response.raise_for_status()

    parser = _TelegramPublicChannelParser()
    parser.feed(response.text)
    parser.close()

    posts = parser.posts
    if not posts:
        raise RuntimeError("Telegram public preview returned no readable channel posts")

    def date_key(item):
        raw = str(item.get("date") or "")
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.timestamp()
        except Exception:
            return 0.0

    # Сортируем по времени, удаляем дубли и оставляем последние публикации.
    posts.sort(key=date_key, reverse=True)
    unique_posts = []
    seen = set()
    for post in posts:
        key = post.get("post_id") or post.get("text", "")[:300]
        if not key or key in seen:
            continue
        seen.add(key)
        unique_posts.append(post)
        if len(unique_posts) >= max(1, int(limit)):
            break

    sources = []
    for index, post in enumerate(unique_posts, start=1):
        post_id = str(post.get("post_id") or "").rsplit("/", 1)[-1]
        post_url = f"https://t.me/bbbreaking/{post_id}" if post_id.isdigit() else channel_url
        source_lines = [
            "ОТДЕЛЬНАЯ ПУБЛИКАЦИЯ ПУБЛИЧНОГО TELEGRAM-КАНАЛА «РАНЬШЕ ВСЕХ. НУ ПОЧТИ.»",
            f"Позиция после сортировки по времени: {index}",
            "Дата публикации (только для внутренней хронологии): " + (post.get("date") or "не указана"),
            "URL: " + post_url,
            "Текст публикации: " + str(post.get("text") or "")[:4500],
        ]
        sources.append("\n".join(source_lines))

    logger.info(
        "Telegram @bbbreaking completed; parsed_posts=%s; returned_posts=%s",
        len(posts), len(sources),
    )
    return sources


def _normalize_result_domain(domain, url=""):
    """Возвращает hostname без www и завершающей точки."""
    candidate = str(domain or "").strip().lower()
    if candidate and "://" not in candidate:
        candidate = "https://" + candidate
    if not candidate and url:
        candidate = str(url).strip()
    try:
        host = (urlsplit(candidate).hostname or "").lower().rstrip(".")
    except Exception:
        host = ""
    if host.startswith("www."):
        host = host[4:]
    return host


def _xml_first_descendant_text(element, names):
    """Извлекает первое непустое значение из необязательных XML-полей."""
    wanted = {str(name).lower() for name in names}
    for node in element.iter():
        if node is element:
            continue
        if _xml_local_name(node.tag) in wanted:
            value = " ".join("".join(node.itertext()).split())
            if value:
                return value
    return ""


def _is_generic_site_page(title, url):
    """Отбрасывает главные страницы и разделы вместо отдельных публикаций."""
    title_norm = " ".join(str(title or "").lower().replace("ё", "е").split())
    generic_title_markers = (
        "главная страница",
        "лента новостей",
        "новости онлайн",
        "все новости",
        "последние новости",
        "главные новости",
        "новости сегодня",
    )
    if any(marker in title_norm for marker in generic_title_markers):
        return True

    try:
        path = urlsplit(str(url or "")).path.strip("/")
    except Exception:
        path = ""
    if not path:
        return True

    # URL раздела обычно состоит из одного сегмента (/news/, /live/,
    # /economics/ и т.п.). Отдельные публикации имеют дополнительный путь.
    path_parts = [part.lower() for part in path.split("/") if part]
    if len(path_parts) < 2:
        return True

    # Типовые адреса рубрик и тематических подборок (например, Lenta.ru/rubrics/society/)
    # не являются отдельными новостными публикациями.
    listing_prefixes = {
        "rubric", "rubrics", "topic", "topics", "tag", "tags",
        "category", "categories", "section", "sections", "author", "authors",
        "search", "archive",
    }
    if path_parts[0] in listing_prefixes:
        return True

    return False


def yandex_search_sources(query, required_domain=""):
    """Ищет через Yandex Search API, разделяя документы и отбрасывая разделы сайта."""
    if not YANDEX_API_KEY:
        raise RuntimeError("YANDEX_API_KEY is missing")

    # Импорт внутри функции: отсутствие SDK не должно мешать запуску FastAPI.
    from yandex_ai_studio_sdk import AIStudio

    sdk = AIStudio(
        folder_id=YANDEX_FOLDER_ID,
        auth=YANDEX_API_KEY,
    )
    search = sdk.search_api.web("SEARCH_TYPE_RU").configure(
        family_mode="FAMILY_MODE_MODERATE",
        fix_typo_mode="FIX_TYPO_MODE_ON",
        sort_mode="SORT_MODE_BY_RELEVANCE",
        # Берём больше пяти кандидатов: часть может оказаться разделами сайта.
        groups_on_page=20,
        sort_order="SORT_ORDER_DESC",
        group_mode="GROUP_MODE_FLAT",
        docs_in_group=1,
        max_passages=5,
        localization="LOCALIZATION_RU",
    )

    # Yandex Search API ограничивает длину поисковой строки 400 символами.
    yandex_query = str(query or "").strip()
    if required_domain:
        site_operator = f"site:{required_domain}"
        if site_operator.lower() not in yandex_query.lower():
            base_query = yandex_query[: max(1, 399 - len(site_operator))].rstrip()
            yandex_query = f"{base_query} {site_operator}".strip()
    yandex_query = yandex_query[:400]
    if not yandex_query:
        raise RuntimeError("Empty Yandex search query")
    if required_domain:
        logger.info("Yandex Search domain restriction requested: %s", required_domain)

    started = time.perf_counter()
    sources = []
    seen_urls = set()
    rejected_generic = 0
    rejected_domain = 0
    pages_scanned = 0

    # Для запроса с конкретным сайтом при нехватке отдельных статей
    # проверяем следующую страницу выдачи. В обычном поиске оставляем один
    # запрос, чтобы не увеличивать задержку и стоимость без необходимости.
    max_pages = 2 if required_domain else 1
    for page_number in range(max_pages):
        raw_result = search.run(
            yandex_query,
            format="xml",
            page=page_number,
            timeout=25,
        )
        if isinstance(raw_result, bytes):
            xml_text = raw_result.decode("utf-8", errors="replace")
        else:
            xml_text = str(raw_result)

        root = ET.fromstring(xml_text)
        page_docs = [
            node for node in root.iter()
            if _xml_local_name(node.tag) == "doc"
        ]
        pages_scanned += 1
        if not page_docs:
            break

        for doc in page_docs:
            title = _xml_direct_text(doc, {"title"}) or "Без названия"
            url = _xml_direct_text(doc, {"url", "docurl", "link"})
            domain = _xml_direct_text(doc, {"domain"})
            normalized_domain = _normalize_result_domain(domain, url)

            # Не передаём модели результаты с посторонних сайтов даже при site:.
            if required_domain and not (
                normalized_domain == required_domain
                or normalized_domain.endswith("." + required_domain)
            ):
                rejected_domain += 1
                continue

            if _is_generic_site_page(title, url):
                rejected_generic += 1
                continue

            canonical_url = str(url or "").split("#", 1)[0].rstrip("/").lower()
            if canonical_url and canonical_url in seen_urls:
                continue
            if canonical_url:
                seen_urls.add(canonical_url)

            # Сохраняем пассажи отдельными фрагментами, чтобы модель не смешивала
            # их с выдержками из соседних документов.
            passage_parts = []
            for node in doc.iter():
                if _xml_local_name(node.tag) in {"passage", "headline", "description"}:
                    value = " ".join("".join(node.itertext()).split())
                    if value and value not in passage_parts:
                        passage_parts.append(value)

            publication_date = _xml_first_descendant_text(
                doc,
                {"pubdate", "published", "published_time", "publishedat", "pub_date", "date"},
            )
            if not publication_date:
                # Если дата публикации отсутствует, используем дату изменения
                # документа как дату материала без отдельного пояснения.
                publication_date = _xml_first_descendant_text(
                    doc, {"modtime", "lastmod", "last_modified"}
                )

            domain = normalized_domain or domain or "не указан"
            source_lines = [
                "ОТДЕЛЬНЫЙ ПОИСКОВЫЙ ДОКУМЕНТ",
                "Заголовок: " + title,
                "Домен: " + domain,
                "Дата материала: " + (publication_date or "не указана в поисковой выдаче"),
                "URL: " + (url or "не указан"),
            ]
            if passage_parts:
                source_lines.append("Фрагменты ИМЕННО ЭТОГО документа:")
                source_lines.extend(
                    f"Фрагмент {index}: {passage[:1200]}"
                    for index, passage in enumerate(passage_parts[:5], start=1)
                )
            else:
                source_lines.append("Содержательная выдержка: в поисковой выдаче отсутствует")
            sources.append("\n".join(source_lines))

            if len(sources) >= 10:
                break

        if len(sources) >= 10:
            break

    result_domains = []
    for source in sources:
        match = re.search(r"\nДомен: ([^\n]+)", source)
        if match and match.group(1) not in result_domains:
            result_domains.append(match.group(1))
    logger.info(
        "Yandex Search API completed in %.2f seconds; article_results=%s; pages=%s; "
        "domains=%s; rejected_generic_pages=%s; rejected_other_domains=%s",
        time.perf_counter() - started,
        len(sources),
        pages_scanned,
        ",".join(result_domains) or "none",
        rejected_generic,
        rejected_domain,
    )
    if not sources:
        if required_domain:
            raise RuntimeError(
                f"Yandex Search API returned no eligible article pages from {required_domain} "
                f"(generic pages rejected: {rejected_generic})"
            )
        raise RuntimeError("Yandex Search API returned no usable article documents")
    return sources


def tavily_search_sources(query, search_topic, is_finance):
    """Резервный поиск через Tavily; вызывается только при сбое Яндекса."""
    if not TAVILY_KEY:
        raise RuntimeError("TAVILY_API_KEY is missing; Yandex Search API also failed")

    search_payload = {
        "query": query,
        "search_depth": "advanced" if is_finance else "fast",
        "max_results": 5,
        "topic": search_topic,
        "include_published_date": True,
    }
    if not is_finance:
        search_payload["days"] = 7

    started = time.perf_counter()
    response = requests.post(
        TAVILY_URL,
        headers={
            "Authorization": f"Bearer {TAVILY_KEY}",
            "Content-Type": "application/json",
        },
        json=search_payload,
        timeout=20,
    )
    if not response.ok:
        logger.error("Tavily error response: %s", response.text[:1000])
    response.raise_for_status()

    data = response.json()
    results = data.get("results", [])
    if not results:
        raise RuntimeError("Tavily returned no search results")

    sources = []
    for item in results[:5]:
        title = str(item.get("title", "Без названия"))
        published_date = str(item.get("published_date") or "дата не указана")
        url = str(item.get("url", ""))
        content = str(item.get("content", ""))
        sources.append(
            "Источник: " + title
            + "\nДомен: " + (url.split("/")[2] if "://" in url else "не указан")
            + "\nДата материала: " + published_date
            + "\nURL: " + url
            + "\nФрагмент источника: " + content[:1400]
        )

    logger.info(
        "Tavily fallback search completed in %.2f seconds; results=%s",
        time.perf_counter() - started,
        len(sources),
    )
    return sources


def search_and_answer(session_id, job_id, user_text, history):
    try:
        logger.info("Background search started")

        if is_weather_request(user_text):
            logger.info("Dedicated Open-Meteo weather lookup started")
            answer = get_weather_answer(user_text)
            save_job_result(session_id, job_id, {
                "status": "ready",
                "answer": answer,
            })
            logger.info("Dedicated Open-Meteo weather lookup completed")
            return {"status": "ready", "answer": answer}

        if is_currency_rate_request(user_text):
            logger.info("Dedicated CBR currency rate lookup started")
            answer = get_currency_rate_answer(user_text)
            save_job_result(session_id, job_id, {
                "status": "ready",
                "answer": answer,
            })
            logger.info("Dedicated CBR currency rate lookup completed")
            return {"status": "ready", "answer": answer}

        if is_stock_quote_request(user_text):
            logger.info("Dedicated stock quote lookup started")
            answer = get_stock_quote_answer(user_text, history)
            save_job_result(session_id, job_id, {
                "status": "ready",
                "answer": answer,
            })
            logger.info("Dedicated stock quote lookup completed")
            return {"status": "ready", "answer": answer}

        today = datetime.now().astimezone().strftime("%d.%m.%Y")
        lower_text = user_text.lower()

        oil_words = (
            "нефть", "brent", "брент", "wti",
            "даблъютиай", "дабл ю ти ай", "дабл-ю-ти-ай",
            "urals", "уралс", "юралс", "юралз",
            "марки бренд", "марки brent", "марки брент",
        )
        is_oil = any(word in lower_text for word in oil_words)

        finance_words = (
            "нефть", "brent", "брент", "wti",
            "даблъютиай", "дабл ю ти ай", "дабл-ю-ти-ай",
            "urals", "уралс", "юралс", "юралз",
            "золото", "курс", "доллар", "евро", "рубль",
            "акции", "котировк", "бирж", "биткоин",
            "криптовалют", "стоимость", "цена", "газ",
        )
        is_finance = any(word in lower_text for word in finance_words)

        if is_oil:
            search_topic = "finance"
            is_wti = any(name in lower_text for name in (
                "wti", "даблъютиай", "дабл ю ти ай", "дабл-ю-ти-ай",
            ))
            is_urals = any(name in lower_text for name in (
                "urals", "уралс", "юралс", "юралз",
            ))

            if is_urals:
                benchmark = "Urals"
                search_query = (
                    f"Urals crude oil latest price assessment today {today}. "
                    f"Find the latest available Urals export blend price in "
                    f"USD per barrel, the assessment/quotation date and time, "
                    f"geographical basis and source. Prefer reputable price "
                    f"reporting agencies and financial sources such as "
                    f"Argus, S&P Global Commodity Insights (Platts), Reuters "
                    f"and other established market data providers. "
                    f"Distinguish Urals price assessments from Brent or WTI "
                    f"futures and do not invent an exchange contract month. "
                    f"Russian query: {user_text}. "
                    f"Do not present an old article or historical quote as current."
                )
            else:
                benchmark = "WTI" if is_wti else "Brent"
                exchange_contract = (
                    "NYMEX WTI crude oil futures, front-month contract"
                    if is_wti else
                    "ICE Brent crude oil futures, front-month contract"
                )
                search_query = (
                    f"{benchmark} crude oil latest market quote today {today}. "
                    f"Find the actual quoted price for {exchange_contract}, "
                    f"contract delivery month, USD per barrel, exact quote "
                    f"date and time or last update timestamp. Prefer official "
                    f"exchange quote pages and reputable financial news such "
                    f"as ICE, CME, Reuters and major market data providers. "
                    f"Distinguish the futures contract from the general spot "
                    f"benchmark. Russian query: {user_text}. "
                    f"Do not present an old article or historical quote as current."
                )
        elif is_finance:
            search_topic = "finance"
            search_query = (
                f"{user_text}. Актуальная цена или последняя котировка "
                f"на {today}; укажи дату и время обновления данных."
            )
        else:
            search_topic = "news"
            search_query = (
                f"{user_text} самые свежие новости "
                f"и последние события на {today}"
            )

        # Явно указанный сайт становится жёстким ограничением поиска.
        # В таком режиме не переключаемся на общий резервный поиск Tavily,
        # чтобы не подменить результаты материалами с других доменов.
        required_domain = extract_requested_search_domain(user_text)
        telegram_channel_request = is_telegram_channel_request(user_text)
        if required_domain:
            logger.info("User requested source domain: %s", required_domain)

        # Telegram-канал — отдельный источник. Все сайты, включая Ленту,
        # работают через единый Yandex Search API без отдельной RSS-ветки.
        try:
            if telegram_channel_request:
                sources = telegram_channel_search_sources(limit=20)
                logger.info("Primary news source: Telegram @bbbreaking public channel")
            else:
                sources = yandex_search_sources(search_query, required_domain)
                logger.info("Primary search provider: Yandex Search API")
        except Exception as search_error:
            logger.warning(
                "News source failed%s: %s: %s",
                " for Telegram @bbbreaking" if telegram_channel_request else (
                    f" for required domain {required_domain}" if required_domain else ""
                ),
                type(search_error).__name__,
                str(search_error)[:500],
            )
            if required_domain or telegram_channel_request:
                if telegram_channel_request:
                    failure_text = (
                        "Не удалось получить публикации из публичного Telegram-канала "
                        "«Раньше всех. Ну почти.». Попробуй повторить запрос немного позже."
                    )
                else:
                    failure_text = (
                        f"Не удалось получить подтверждённые результаты поиска "
                        f"с сайта {required_domain}. Я не буду подменять их материалами "
                        f"с других сайтов. Попробуй повторить запрос немного позже."
                    )
                result = {"status": "ready", "answer": failure_text}
                save_job_result(session_id, job_id, result)
                logger.info("Restricted-source search finished without cross-source fallback")
                return result
            sources = tavily_search_sources(
                search_query,
                search_topic,
                is_finance,
            )
            logger.info("Fallback search provider: Tavily")

        detailed_search = is_detailed_search_request(user_text)
        # Любой явный запрос к согласованному Telegram-каналу — это
        # отдельная лента последних публикаций, даже если пользователь
        # не произнёс слова «список» или «перечисли».
        news_list_request = telegram_channel_request or (
            detailed_search and any(
                marker in normalize_command(user_text)
                for marker in ("новост", "публикац", "стат", "материал")
            ) and any(
                marker in normalize_command(user_text)
                for marker in ("перечисли", "список", "заголовок", "краткое содержание", "по каждой")
            )
        )
        search_length_instruction = (
            "Поскольку пользователь просит перечислить несколько новостей или публикаций, "
            "подготовь список максимум из десяти найденных материалов. Не добавляй вступление. "
            "Не нумеруй новости и не добавляй вводные слова вроде «Первая новость». "
            "Каждую публикацию обязательно оформи строго двумя частями с отдельными "
            "служебными метками на отдельных строках. Сначала напиши строку "
            "[[NEWS_HEADLINE]], на следующей строке только заголовок. Затем напиши "
            "строку [[NEWS_SUMMARY]], на следующей строке краткое содержание без даты. "
            "После этого сразу начинай следующую "
            "публикацию с новой строки [[NEWS_HEADLINE]]. Повтори эту структуру "
            "для каждой найденной новости. Не добавляй пустые вступления, заключения "
            "или текст вне этих блоков. Эти служебные метки нужны программе для "
            "разделения фрагментов и не являются частью ответа пользователю. "
            "Никогда не объединяй заголовок с содержанием в одном блоке. "
            "Для каждого материала укажи заголовок, затем содержательное "
            "краткое изложение примерно на 200–300 символов (обычно 1–2 предложения). "
            "Не указывай даты и время публикации в озвучиваемом ответе. "
            "Начинай пересказ с главного события, обозначенного в заголовке. "
            "Биографические сведения, "
            "историю вопроса и другие подробности включай только как поясняющий контекст, "
            "не подменяя ими само событие. Если найденные фрагменты не раскрывают событие "
            "из заголовка, честно укажи, что подробностей недостаточно, либо пропусти "
            "публикацию. Не считай материал сегодняшним только потому, "
            "что поиск выполнен сегодня. "
            "Не придумывай подробности, которых нет в переданных фрагментах. "
            "Каждый блок источника относится только к заголовку и URL внутри этого же блока. "
            "Никогда не переноси дату, время, факт или выдержку из одного документа в другой. "
            "Если заголовок и выдержка явно не соответствуют друг другу, не пересказывай "
            "такой документ как подтверждённую новость и пропусти его. "
            "Не выдавай общие страницы, ленты, главные страницы и разделы сайта за новости. "
            "Если сведений недостаточно для десяти содержательных пунктов, перечисли только "
            "те материалы, содержание которых подтверждается поисковой выдачей. "
            "Общий объём ответа — ориентировочно 2500–3500 символов. "
            "Закончи последнюю мысль полным предложением. Не задавай вопрос о продолжении: "
            "программа сама разделит ответ на голосовые части. "
            if news_list_request else
            "Поскольку запрос требует подробного ответа, подготовь развернутое "
            "изложение примерно на 1600–2200 символов, логично разделённое на абзацы. "
            "Обязательно закончи последнюю мысль полным предложением. "
            "Не обрывай текст посреди слова или предложения. "
            "Не задавай вопрос о продолжении: программа сама разделит ответ на части. "
            if detailed_search else
            "Ответ должен быть законченным, кратким и понятным. Максимум 650 символов. "
        )

        messages = [
            {
                "role": "system",
                "content": (
                    "Ты — DeepSeek Алиса, голосовой ИИ-помощник "
                    "для Яндекс Алисы. "
                    f"Сегодняшняя дата: {today}. "
                    "Это единственная текущая дата, на которую "
                    "нужно ориентироваться. "
                    "Отвечай только по-русски. "
                    "О себе говори только в женском роде. "
                    "Постоянного собеседника зовут Геннадий. "
                    "Обращайся к нему на «ты» во всех ответах, никогда не переходи на «вы». "
                    "Используй имя Геннадий естественно, но не слишком часто. "
                    "Не называй себя ChatGPT или OpenAI. "
                    "Используй найденные материалы для ответа. "
                    "Не выдумывай факты. "
                    "Если вопрос касается цены или котировки, обязательно "
                    "различай дату публикации статьи и дату/время самой "
                    "котировки: это не одно и то же. Дату и время котировки "
                    "называй только тогда, когда они прямо подтверждены "
                    "текстом найденного источника. "
                    "Не выдавай старую котировку за текущую. "
                    "Для нефти Brent, WTI и Urals указывай цену за баррель и валюту. "
                    "Если источник указывает месяц поставки фьючерса, "
                    "назови этот контрактный месяц. Не называй цену "
                    "конкретного фьючерсного контракта просто спотовой "
                    "ценой Brent или WTI. Если контрактный месяц не указан, "
                    "не придумывай его. "
                    "Для нефтяных котировок укажи название источника "
                    "(например, ICE, CME, Reuters или название площадки), "
                    "если оно видно в найденных материалах. "
                    "Ищи биржевую котировку или последнюю цену закрытия, "
                    "а не обзорные статьи. Если дата или время самой "
                    "котировки не подтверждены, прямо скажи об этом; "
                    "не подменяй их датой публикации статьи. "
                    "Если актуальная цена не найдена, прямо сообщи об этом. "
                    "Если биржа закрыта, укажи последнюю доступную цену закрытия. "
                    "Обязательно сверяй даты публикаций с сегодняшней датой. "
                    "Дата выполнения поиска не является датой публикации. "
                    "Если дата публикации в поисковых сведениях отсутствует, "
                    "но указана дата изменения документа, используй её как дату "
                    "материала и сообщай просто «Дата: [дата]», без пояснения, "
                    "что это дата изменения. Если нет ни даты публикации, ни даты "
                    "изменения, прямо скажи, что дата не указана; никогда не "
                    "подставляй сегодняшнюю дату. Это правило относится только "
                    "к дате материала и не позволяет подменять ею дату события "
                    "или дату/время котировки. "
                    "Не называй событие сегодняшним, если оно произошло "
                    "раньше. Не выдавай старые новости за новые. "
                    "Если публикация старше нескольких дней, "
                    "уточняй её дату. "
                    "Не утверждай, что событие произошло, если источники "
                    "этого не подтверждают. "
                    "Отдавай предпочтение самым свежим материалам. "
                    "Если источники показывают разные цены, не выбирай "
                    "произвольно одну. Кратко объясни возможную причину: "
                    "разное время обновления, разные контрактные месяцы, "
                    "биржа или тип цены. Если причина не ясна, так и скажи "
                    "и приведи обе цифры с названиями источников. "
                    "Учитывай все найденные материалы, а не только первые. "
                    + (
                        "Источники взяты из публичного Telegram-канала «Раньше всех. Ну почти.». "
                        "Пользователь запросил новостную ленту: выдай до десяти последних "
                        "самостоятельных новостей из переданных публикаций, начиная с самой свежей. "
                        "Если доступно не меньше десяти содержательных новостей, выдай десять. "
                        "Каждую новость оформи отдельной парой блоков NEWS_HEADLINE и NEWS_SUMMARY. "
                        "Содержание каждой новости — примерно 200–300 символов. "
                        "Не объединяй разные публикации и не повторяй одно событие дважды. "
                        "Если несколько сообщений посвящены одному событию, оставь наиболее "
                        "свежую и содержательную публикацию. Пропускай рекламу, служебные "
                        "сообщения и публикации, из которых нельзя выделить новостное событие. "
                        "Сохраняй хронологию от новых публикаций к более ранним. "
                        "Не произноси время публикации и не называй его временем самого события. "
                        if telegram_channel_request else ""
                    )
                    + search_length_instruction + " "
                    "Не произноси URL, адреса сайтов и ссылки. "
                    "Не предлагай пользователю источники и не спрашивай, "
                    "нужны ли ему ссылки. Давай только сам ответ. "
                    "Не обрывай предложения и не заканчивай ответ "
                    "незавершённой мыслью. "
                    "Говори естественно, как в обычном разговоре."
                ),
            },
        ]

        for item in history[-4:]:
            if isinstance(item, dict) and item.get("role") in ("user", "assistant"):
                messages.append({
                    "role": item["role"],
                    "content": str(item.get("content", ""))[:400],
                })

        messages.append({
            "role": "system",
            "content": "Результаты интернет-поиска:\n\n" + "\n\n".join(sources),
        })

        messages.append({
            "role": "user",
            "content": user_text,
        })

        search_ai_started = time.perf_counter()
        answer = ask_ai(
            messages,
            timeout=60,
            # Обычный поисковый ответ тоже получает запас токенов:
            # RouterAPI может расходовать их на reasoning до текста ответа.
            max_tokens=5000 if detailed_search else 3500,
        )
        logger.info(
            "Search answer AI completed in %.2f seconds",
            time.perf_counter() - search_ai_started,
        )

        answer = remove_source_links(answer)
        if detailed_search:
            answer = complete_answer_if_cut_off(answer, messages)
        result = {
            "status": "ready",
            "answer": answer,
        }
        save_job_result(session_id, job_id, result)
        logger.info("Background search completed")
        return result

    except Exception:
        logger.exception("Background search failed")
        result = {"status": "error", "answer": ""}
        save_job_result(session_id, job_id, result)
        return result


def make_response(body, answer, history=None, end_session=False, tts=None):
    response_data = {
        "version": body["version"],
        "session": body["session"],
        "response": {
            "end_session": bool(end_session),
            "text": limit_text(answer),
        },
    }

    if tts is not None:
        response_data["response"]["tts"] = tts

    if history is not None:
        response_data["session_state"] = {"history": history[-4:]}
    else:
        response_data["session_state"] = {
            "history": body.get("state", {}).get("session", {}).get("history", [])[-4:]
        }

    return response_data


@app.on_event("startup")
async def startup_restore_redis_state():
    load_job_maps()


@app.get("/saved", response_class=HTMLResponse)
async def saved_answers_page(request: Request):
    if not SAVED_ANSWERS_AUTH_READY:
        return HTMLResponse(
            "<h1>Архив пока не настроен</h1><p>Добавьте SAVED_ANSWERS_ACCESS_TOKEN в переменные окружения Render.</p>",
            status_code=503,
        )
    if not saved_answers_authorized(request):
        return HTMLResponse(saved_answers_login_page(), status_code=401)
    try:
        raw_records = redis_command(["LRANGE", SAVED_ANSWERS_LIST_KEY, 0, SAVED_ANSWERS_MAX_ITEMS - 1])
        records = [json.loads(item) for item in (raw_records or [])]
        response = HTMLResponse(render_saved_answers(records), headers={"Cache-Control": "no-store"})
        # Refresh the persistent cookie on successful archive visits.
        response.set_cookie(
            key=SAVED_ANSWERS_COOKIE,
            value=SAVED_ANSWERS_ACCESS_TOKEN,
            max_age=365 * 24 * 60 * 60,
            expires=datetime.now(timezone.utc) + timedelta(days=365),
            httponly=True,
            secure=True,
            samesite="lax",
            path="/",
        )
        return response
    except Exception:
        logger.exception("Could not load saved answers page")
        return HTMLResponse("<h1>Не удалось загрузить архив</h1><p>Проверьте подключение Redis.</p>", status_code=503)


@app.post("/saved/login")
async def saved_answers_login(request: Request):
    if not SAVED_ANSWERS_AUTH_READY:
        return HTMLResponse("Архив не настроен.", status_code=503)
    try:
        body_bytes = await request.body()
        fields = parse_qs(body_bytes.decode("utf-8", errors="replace"), keep_blank_values=True)
        supplied = (fields.get("password") or fields.get("token") or [""])[0]
    except Exception:
        supplied = ""
    if not hmac.compare_digest(supplied, SAVED_ANSWERS_ACCESS_TOKEN):
        return HTMLResponse(saved_answers_login_page("Неверный пароль."), status_code=401)
    response = RedirectResponse(url="/saved", status_code=303)
    response.set_cookie(
        key=SAVED_ANSWERS_COOKIE,
        value=SAVED_ANSWERS_ACCESS_TOKEN,
        max_age=365 * 24 * 60 * 60,
        expires=datetime.now(timezone.utc) + timedelta(days=365),
        httponly=True,
        secure=True,
        samesite="lax",
        path="/",
    )
    response.headers["Cache-Control"] = "no-store"
    return response


@app.post("/saved/delete/{entry_id}")
async def delete_saved_answer(entry_id: str, request: Request):
    if not SAVED_ANSWERS_AUTH_READY:
        return PlainTextResponse("Архив не настроен.", status_code=503)
    if not saved_answers_authorized(request):
        return PlainTextResponse("Требуется авторизация.", status_code=401)
    if not re.fullmatch(r"[a-f0-9]{32}", entry_id):
        return PlainTextResponse("Запись не найдена.", status_code=404)
    try:
        raw_records = redis_command(["LRANGE", SAVED_ANSWERS_LIST_KEY, 0, SAVED_ANSWERS_MAX_ITEMS - 1])
        for raw in raw_records or []:
            record = json.loads(raw)
            if isinstance(record, dict) and record.get("id") == entry_id:
                # Удаляем ровно найденную запись, не затрагивая другие ответы.
                redis_command(["LREM", SAVED_ANSWERS_LIST_KEY, 1, raw])
                break
        return RedirectResponse(url="/saved", status_code=303, headers={"Cache-Control": "no-store"})
    except Exception:
        logger.exception("Could not delete saved answer")
        return PlainTextResponse("Не удалось удалить запись из Redis.", status_code=503)


@app.post("/saved/clear")
async def clear_saved_answers(request: Request):
    if not SAVED_ANSWERS_AUTH_READY:
        return PlainTextResponse("Архив не настроен.", status_code=503)
    if not saved_answers_authorized(request):
        return PlainTextResponse("Требуется авторизация.", status_code=401)
    try:
        # Удаляем только список архива. Последний готовый ответ и состояние диалога остаются нетронутыми.
        redis_command(["DEL", SAVED_ANSWERS_LIST_KEY])
        return RedirectResponse(url="/saved", status_code=303, headers={"Cache-Control": "no-store"})
    except Exception:
        logger.exception("Could not clear saved answers archive")
        return PlainTextResponse("Не удалось очистить архив Redis.", status_code=503)


@app.post("/saved/logout")
async def saved_answers_logout():
    response = RedirectResponse(url="/saved", status_code=303)
    response.delete_cookie(key=SAVED_ANSWERS_COOKIE, path="/", secure=True, httponly=True, samesite="strict")
    return response


@app.get("/saved/download/{entry_id}")
async def download_saved_answer(entry_id: str, request: Request):
    if not SAVED_ANSWERS_AUTH_READY:
        return PlainTextResponse("Архив не настроен.", status_code=503)
    if not saved_answers_authorized(request):
        return PlainTextResponse("Требуется авторизация.", status_code=401)
    if not re.fullmatch(r"[a-f0-9]{32}", entry_id):
        return PlainTextResponse("Запись не найдена.", status_code=404)
    try:
        raw_records = redis_command(["LRANGE", SAVED_ANSWERS_LIST_KEY, 0, SAVED_ANSWERS_MAX_ITEMS - 1])
        for raw in raw_records or []:
            record = json.loads(raw)
            if record.get("id") == entry_id:
                filename = "deepseek-answer-" + entry_id[:8] + ".txt"
                return Response(
                    content=str(record.get("answer") or ""),
                    media_type="text/plain; charset=utf-8",
                    headers={
                        "Content-Disposition": f'attachment; filename="{filename}"',
                        "Cache-Control": "no-store",
                    },
                )
        return PlainTextResponse("Запись не найдена.", status_code=404)
    except Exception:
        logger.exception("Could not download saved answer")
        return PlainTextResponse("Не удалось получить запись из Redis.", status_code=503)


@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {"status": "ok", "redis_configured": REDIS_AVAILABLE}


@app.post("/")
async def main(body: dict):
    request_data = body.get("request", {})
    user_text = str(request_data.get("original_utterance") or "").strip()

    # Временная диагностика голосовых команд. Не меняет маршрутизацию запросов.
    if user_text:
        diag_exit = is_exit_skill_command(user_text)
        diag_pause = is_pause_command(user_text)
        diag_stop = is_stop_command(user_text)
        diag_continue = is_continue_command(user_text)
        diag_repeat = is_repeat_answer_command(user_text)
        logger.info(
            "DIAG webhook utterance=%r | exit=%s pause=%s stop=%s continue=%s repeat=%s",
            user_text, diag_exit, diag_pause, diag_stop, diag_continue, diag_repeat,
        )
    else:
        logger.info("DIAG webhook received empty original_utterance (skill launch/wakeup)")

    session = body.get("session", {})
    session_id = str(session.get("session_id", "default"))
    user_id = session.get("user", {}).get("user_id")
    job_key = str(user_id or session_id)
    session_is_new = bool(session.get("new", False))

    # session.new — штатный признак нового диалога Яндекс.Алисы. Он надёжнее
    # пустого original_utterance: первый запрос нового сеанса может уже содержать вопрос.
    if session_is_new or not user_text:
        with jobs_lock:
            search_jobs.pop(job_key, None)
            interrupted_jobs.pop(job_key, None)
            latest_answers.pop(job_key, None)
            completed_answers.pop(job_key, None)
            persist_job_maps()
        delete_live_chat_state(job_key)
        logger.info(
            "New skill session: cleared answer/topic state (session.new=%s, empty_utterance=%s, key=%s)",
            session_is_new, not bool(user_text), job_key[:12],
        )
        wake_tts_bridge_on_skill_launch()
        if not user_text:
            return make_response(
                body,
                "Привет! Я твой интеллектуальный помощник DeepSeek Алиса. Чем могу помочь?",
                history=[],
            )

    # Выход обрабатываем раньше любых команд продолжения/поиска.
    if is_exit_skill_command(user_text):
        logger.info("DIAG handler=exit; response end_session=True")
        with jobs_lock:
            search_jobs.pop(job_key, None)
            interrupted_jobs.pop(job_key, None)
            latest_answers.pop(job_key, None)
            completed_answers.pop(job_key, None)
            persist_job_maps()
        stop_tts_bridge_on_skill_exit()
        return make_response(
            body,
            "Хорошо, выхожу из навыка.",
            history=[],
            end_session=True,
        )

    # Явная команда сохранения не должна останавливать мост или менять очередь чтения.
    normalized_save_command = " ".join(normalize_command(user_text).replace(",", " ").split())
    save_command = re.fullmatch(r"(?:алиса\s+)?сохрани\s+ответ", normalized_save_command)
    if save_command:
        saved = save_latest_answer_to_archive()
        if saved is True:
            return make_response(body, "Ответ сохранён.")
        if saved is None:
            return make_response(body, "Пока нет готового ответа, который можно сохранить.")
        return make_response(body, "Не удалось сохранить ответ. Проверь подключение Redis.")

    # Повтор последнего ответа — отдельная команда, не связанная с архивом тем.
    # Новый job_id инвалидирует старые таймеры и отложенные команды.
    if is_repeat_answer_command(user_text):
        requested_answer_index = repeat_answer_index(user_text)
        # Повтор внутри активного «Живого разговора» не должен добавлять
        # стандартную завершающую фразу обычного режима ответов.
        repeat_live_state = load_live_chat_state(job_key) or {}
        repeat_during_live_chat = bool(repeat_live_state.get("active"))
        with jobs_lock:
            answer_records = completed_answers.get(job_key, [])
            if requested_answer_index == 1 and len(answer_records) > 1:
                # Для старых записей без точного времени фиксируем возраст
                # по прежнему порядку [последний, предыдущий] до перестановки.
                for position, item in enumerate(answer_records):
                    if not item.get("created_at_ns"):
                        base_time = int(item.get("updated_at") or 0) * 1_000_000_000
                        item["created_at_ns"] = base_time + (len(answer_records) - position)
                # Предыдущий становится текущим для повтора, но его возраст
                # не меняется: новый ответ вытеснит самый старый по timestamp.
                answer_records[0], answer_records[1] = answer_records[1], answer_records[0]
                requested_answer_index = 0
                persist_job_maps()
            saved_answer = answer_records[requested_answer_index] if len(answer_records) > requested_answer_index else None
            if saved_answer is None and requested_answer_index == 0:
                saved_answer = latest_answers.get(job_key)
            if not saved_answer and requested_answer_index == 0:
                active = search_jobs.get(job_key)
                if active and active.get("status") == "ready" and str(active.get("answer") or "").strip():
                    saved_answer = {
                        "answer": str(active.get("answer") or "").strip(),
                        "user_text": str(active.get("user_text") or ""),
                        "history": active.get("history", [])[-4:],
                    }
                else:
                    candidates = [item for item in interrupted_list(job_key) if item.get("status") == "ready"]
                    if candidates:
                        candidate = candidates[-1]
                        saved_answer = {
                            "answer": str(candidate.get("answer") or "").strip(),
                            "user_text": str(candidate.get("user_text") or ""),
                            "history": candidate.get("history", [])[-4:],
                        }
            if not saved_answer or not str(saved_answer.get("answer") or "").strip():
                logger.info(
                    "Repeat-answer requested but answer index %s is unavailable",
                    requested_answer_index,
                )
                if requested_answer_index == 1:
                    return make_response(body, "Пока нет предыдущего готового ответа. Сначала должен завершиться ещё один ответ.")
                return make_response(body, "Пока нет готового ответа, который можно повторить.")

            replay_answer = str(saved_answer.get("answer") or "").strip()
            replay_question = str(saved_answer.get("user_text") or "")
            replay_history = saved_answer.get("history", [])[-4:]
            search_jobs.pop(job_key, None)
            interrupted_jobs.pop(job_key, None)
            persist_job_maps()

        # Остановка выполняется вне jobs_lock: она сериализуется с командами моста.
        stop_tts_bridge_for_interruption()

        replay_job = {
            "job_id": uuid.uuid4().hex,
            "kind": "replay",
            "status": "ready",
            "answer": replay_answer,
            "parts": [],
            "part_index": 0,
            "current_part_index": 0,
            "resume_part_index": 0,
            "user_text": replay_question,
            "history": replay_history,
            "auto_reading": True,
            "auto_reading_paused": False,
            "auto_next_generation": 0,
            "auto_next_thread_started": False,
            "last_part_playing": False,
            "suppress_closing_phrase": repeat_during_live_chat,
        }
        with jobs_lock:
            prepare_job_parts(replay_job, replay_answer)
            search_jobs[job_key] = replay_job
            latest_answers[job_key] = {
                "answer": replay_answer,
                "user_text": replay_question,
                "history": replay_history,
                "updated_at": int(time.time()),
            }
            persist_job_maps()

        # Выбранный для повтора ответ становится текущим и для команды
        # «Сохрани ответ». Время создания и возраст записей completed_answers
        # при этом не меняются.
        persist_latest_answer(replay_answer, replay_question)

        logger.info("DIAG repeat-answer started from first fragment with fresh job_id=%s", replay_job["job_id"][:8])
        return deliver_job_part(body, job_key, replay_job)

    # Автоматическая команда моста «Алиса, продолжи» приходит в тот же вебхук,
    # что и реплики пользователя. Её нельзя трактовать как новое прерывание:
    # иначе мы сохраняем начало уже прочитанного фрагмента, останавливаем мост
    # и затем повторно выдаём этот же фрагмент по кругу.
    normalized_bridge_command = " ".join(
        normalize_command(user_text).replace(",", " ").split()
    )
    is_bridge_auto_continue = normalized_bridge_command == "алиса продолжи"
    is_wait_command_utterance = is_wait_command(user_text)
    if is_bridge_auto_continue:
        logger.info("Bridge auto-continue recognized; skipping incoming-utterance interruption")
    elif is_continue_command(user_text):
        # Явное «Продолжи» — команда возобновления, а не новая реплика.
        # Не сохраняем здесь индекс текущего фрагмента как точку паузы:
        # обработчик ниже сам выберет следующий фрагмент, если чтение не было
        # поставлено на ручную паузу.
        logger.info("User continuation command recognized; skipping incoming-utterance interruption")
    elif is_wait_command_utterance:
        # «Алиса, я жду» — служебная команда моста для получения готового
        # ответа. Она также может быть произнесена пользователем, поэтому
        # обрабатывается как retrieval-команда, но не как прерывание текущего
        # чтения: иначе ниже deliver_job_part повторно выдаст тот же фрагмент.
        logger.info("Wait/retrieval command recognized; skipping incoming-utterance interruption")
    else:
        # Любая другая реплика, реально дошедшая до вебхука во время чтения,
        # останавливает мост и фиксирует начало текущего фрагмента.
        pause_active_job_for_incoming_utterance(job_key, user_text)

    state = body.get("state", {}).get("session", {})
    history = [] if session_is_new else state.get("history", [])
    wake_command = is_wake_command(user_text)
    continue_command = is_continue_command(user_text)
    repair_continue_command = is_continuation_repair_request(user_text)
    wait_command = is_wait_command(user_text)
    retrieval_command = (
        wake_command or wait_command or continue_command
        or repair_continue_command
    )

    with jobs_lock:
        job = search_jobs.get(job_key)
        interrupted = interrupted_list(job_key)

    # Обычное «Да» продолжает активную тему. Если активной нет, восстанавливаем
    # самую недавно прерванную из сохранённых.
    if not job and (continue_command or repair_continue_command):
        with jobs_lock:
            saved = interrupted_list(job_key)
            if saved:
                restored = saved.pop()
                search_jobs[job_key] = restored
                job = restored
                if saved:
                    interrupted_jobs[job_key] = saved
                else:
                    interrupted_jobs.pop(job_key, None)
                persist_job_maps()

        if job and job.get("status") == "pending":
            with jobs_lock:
                current = search_jobs.get(job_key)
            return pending_job_response(body, current)
        if job and job.get("status") == "ready":
            return deliver_job_part(body, job_key, job)
        if job and job.get("status") == "error":
            with jobs_lock:
                current = search_jobs.get(job_key)
                if current and current.get("job_id") == job.get("job_id"):
                    search_jobs.pop(job_key, None)
                    persist_job_maps()
            return make_response(body, "Не удалось получить ответ. Попробуй повторить запрос.")

    # Пауза сохраняет готовый ответ и текущую часть для повторного чтения.
    if (
        job
        and is_pause_command(user_text)
        and (
            job.get("status") == "ready"
            or (job.get("kind") == "live_chat" and job.get("status") == "pending")
        )
    ):
        logger.info("DIAG handler=pause; active_job_status=%s", job.get("status"))
        with jobs_lock:
            current = search_jobs.get(job_key)
            if current and current.get("job_id") == job.get("job_id"):
                parts = current.get("parts") or []
                if parts:
                    # Повторяем текущий фрагмент с начала; генерация потока при этом не останавливается.
                    resume_index = resume_index_for_job(current)
                    current["part_index"] = resume_index
                    current["resume_part_index"] = resume_index
                current["stream_waiting_for_part"] = False
                current["last_part_playing"] = False
                current["auto_reading"] = False
                current["auto_reading_paused"] = True
                current["auto_next_generation"] = int(current.get("auto_next_generation", 0)) + 1
                current["auto_next_thread_started"] = False
                persist_job_maps()
        if job.get("status") == "pending":
            stop_tts_bridge_for_interruption()
        return make_response(body, "Хорошо, поставила на паузу. Скажи «Продолжить», когда будешь готов.")

    # Окончательный отказ удаляет ответ; пауза выше его сохраняет.
    if (job or interrupted) and is_stop_command(user_text):
        logger.info("DIAG handler=stop; active_or_interrupted_job=True")
        with jobs_lock:
            current = search_jobs.get(job_key)
            if current and (not job or current.get("job_id") == job.get("job_id")):
                search_jobs.pop(job_key, None)
            interrupted_jobs.pop(job_key, None)
            latest_answers.pop(job_key, None)
            completed_answers.pop(job_key, None)
            persist_job_maps()
        return make_response(body, "Хорошо, больше не буду продолжать.")

    # Если задача ещё выполняется, команда ожидания «Алиса, я жду» / «Я жду», имя «Алиса» либо продолжения
    # сообщает только о задержке — без дополнительных инструкций.
    if job and job.get("status") == "pending":
        if retrieval_command:
            with jobs_lock:
                current = search_jobs.get(job_key)
                if current and current.get("job_id") == job.get("job_id"):
                    if current.get("status") == "pending":
                        if current.get("kind") == "live_chat":
                            if continue_command or repair_continue_command:
                                current["auto_reading_paused"] = False
                                current["auto_reading"] = True
                                current["stream_waiting_for_part"] = False
                                persist_job_maps()
                            return make_response(body, "", tts="sil <[100]>")
                        notice = pending_job_notice(current)
                        job = dict(current)
                    else:
                        notice = None
                        job = dict(current)
                else:
                    notice = "Хорошо"

            if notice is not None:
                return make_response(body, notice)
            # Задача успела завершиться между проверками — ниже выдадим результат.
        else:
            # Короткая реплика может оказаться оговоркой. Сохраняем задачу,
            # чтобы последующее «Да» или пояснение вернуло пользователя к ответу.
            with jobs_lock:
                current = search_jobs.get(job_key)
                if current and current.get("job_id") == job.get("job_id"):
                    # Сохраняем даже при полноценном новом вопросе: это может быть
                    # переключение темы (например, с рассказа об ИИ на погоду).
                    save_interrupted_job(job_key, current)
                    search_jobs.pop(job_key, None)
                    persist_job_maps()
                    logger.info("Conversation task paused and saved before topic switch")
            job = None

    # Готовый ответ выдаём по команде ожидания, а после паузы — по команде продолжения.
    if job and job.get("status") == "ready":
        if retrieval_command:
            if continue_command or repair_continue_command:
                with jobs_lock:
                    current = search_jobs.get(job_key)
                    if current and current.get("job_id") == job.get("job_id"):
                        was_paused = bool(current.get("auto_reading_paused"))
                        if not was_paused and current.get("auto_reading"):
                            # Команда пришла после штатного завершения фрагмента:
                            # part_index уже указывает на следующий фрагмент.
                            current["resume_part_index"] = int(current.get("part_index", 0))
                            current["current_part_index"] = int(current.get("part_index", 0))
                            logger.info(
                                "DIAG user continue advances to next part=%s",
                                current.get("resume_part_index"),
                            )
                        current["auto_reading_paused"] = False
                        current["auto_reading"] = True
                        persist_job_maps()
            return deliver_job_part(body, job_key, job)

        # Короткая посторонняя реплика может быть ошибкой ввода/распознавания.
        # Не уничтожаем из-за неё готовый многочастный ответ.
        with jobs_lock:
            current = search_jobs.get(job_key)
            if current and current.get("job_id") == job.get("job_id"):
                # Ответ уже готов, но ещё не выдан целиком: сохраняем его независимо
                # от длины новой реплики и даём обработать новую тему отдельно.
                parts = current.get("parts") or []
                resume_index = resume_index_for_job(current)
                has_remaining_parts = len(parts) > resume_index
                if has_remaining_parts and len(parts) > 1:
                    save_interrupted_job(job_key, current)
                    logger.info("Multi-part answer paused and saved before topic switch")
                search_jobs.pop(job_key, None)
                persist_job_maps()
        job = None

    elif job and job.get("status") == "error":
        with jobs_lock:
            current = search_jobs.get(job_key)
            if current and current.get("job_id") == job.get("job_id"):
                search_jobs.pop(job_key, None)
                persist_job_maps()
        return make_response(
            body,
            "Не удалось получить ответ. Попробуй повторить запрос.",
        )

    # Если команды получения результата нет и фоновой задачи тоже нет,
    # не отправляем имя помощника модели как обычный вопрос.
    if retrieval_command:
        return make_response(body, "Я слушаю. Чем могу помочь?")

    # Режим «Живой разговор» имеет отдельную историю и отдельное состояние Redis.
    if is_live_chat_end_command(user_text):
        return end_live_chat(body, job_key)

    live_state = load_live_chat_state(job_key)

    if is_live_chat_start_command(user_text):
        logger.info("Live chat start command received")
        return await handle_live_chat_request(
            body,
            job_key,
            user_text,
            start=True,
        )

    if live_state and live_state.get("active") and user_text:
        # Служебные команды паузы/продолжения уже обработаны выше.
        logger.info("Live chat utterance routed to persistent conversation")
        return await handle_live_chat_request(
            body,
            job_key,
            user_text,
            start=False,
        )

    # Благодарности и приветственные вопросы обрабатываем мгновенно,
    # не запуская фоновую задачу и не обращаясь к нейросети.
    social_reply = get_social_reply(user_text)
    if social_reply:
        return make_response(body, social_reply)
    # Интернет-поиск выполняется в фоне. Результат забирается командой «Алиса, я жду» / «Я жду».
    if needs_search(user_text):
        job_id = uuid.uuid4().hex
        with jobs_lock:
            search_jobs[job_key] = {
                "job_id": job_id,
                "kind": "search",
                "status": "pending",
                "pending_notice_sent": True,
                "auto_delivery": True,
                "auto_reading": True,
                
                "auto_wait_started_at": time.time(),
                "auto_wait_initial_delay": 1,
                "auto_wait_last_sent_at": 0,
                
                
                "answer": "",
                "parts": [],
                "part_index": 0,
                "current_part_index": 0,
                "resume_part_index": 0,
                "user_text": user_text,
                "history": history[-4:],
            }
            trim_interrupted_for_active(job_key)
            persist_job_maps()

        executor.submit(
            search_and_answer,
            job_key,
            job_id,
            user_text,
            history[-4:],
        )
        monitor_delayed_job(job_key, job_id)
        logger.info("Search task submitted; returning immediately to Alice")
        return make_response(body, "Сейчас посмотрю.")

    # Обычный разговор: простые вопросы ждут до 3,35 секунды,
    # сложные быстро переходят в фоновую обработку.
    complex_question = is_complex_question(user_text)
    wait_timeout = 0.35 if complex_question else 0.00
    logger.info(
        "Chat question classified as %s; wait timeout %.2f seconds",
        "complex" if complex_question else "simple",
        wait_timeout,
    )
    job_id = uuid.uuid4().hex
    with jobs_lock:
        search_jobs[job_key] = {
            "job_id": job_id,
            "kind": "chat",
            "status": "pending",
            "pending_notice_sent": False,
            "answer": "",
            "parts": [],
            "part_index": 0,
            "current_part_index": 0,
            "resume_part_index": 0,
            "user_text": user_text,
            "history": history[-4:],
        }
        trim_interrupted_for_active(job_key)
        persist_job_maps()

    future = executor.submit(
        chat_in_background,
        job_key,
        job_id,
        user_text,
        history[-4:],
    )

    try:
        wrapped_future = asyncio.shield(asyncio.wrap_future(future))
        result = await asyncio.wait_for(wrapped_future, timeout=wait_timeout)

        if result.get("status") == "ready":
            answer = str(result.get("answer", "")).strip()
            with jobs_lock:
                current = search_jobs.get(job_key)
                if current and current.get("job_id") == job_id:
                    current["status"] = "ready"
                    prepare_job_parts(current, answer)
                    current["auto_reading"] = True
                    persist_job_maps()
                    current_job = dict(current)
                else:
                    current_job = None

            if current_job is None:
                return make_response(body, answer)

            parts = current_job.get("parts", [answer])
            if len(parts) > 1:
                return deliver_job_part(body, job_key, current_job)

            # Короткий ответ выдаём сразу и очищаем задачу.
            with jobs_lock:
                current = search_jobs.get(job_key)
                if current and current.get("job_id") == job_id:
                    search_jobs.pop(job_key, None)
                    persist_job_maps()
            new_history = history[-3:] + [
                {"role": "user", "content": user_text[:400]},
                {"role": "assistant", "content": answer[:400]},
            ]
            return make_response(body, answer, new_history)

        raise RuntimeError("Background chat returned no answer")

    except asyncio.TimeoutError:
        with jobs_lock:
            current = search_jobs.get(job_key)
            if current and current.get("job_id") == job_id:
                current["pending_notice_sent"] = True
                current["auto_delivery"] = True
                current["auto_reading"] = True
                current["auto_wait_started_at"] = time.time()
                current["auto_wait_last_sent_at"] = 0
                result_already_ready = current.get("status") == "ready"
                persist_job_maps()
            else:
                result_already_ready = False

        monitor_delayed_job(job_key, job_id)
        if result_already_ready:
            auto_deliver_ready_job(job_key, job_id)
        logger.info(
            "Chat is still running after %.2f seconds; returning control to Alice",
            wait_timeout,
        )
        return make_response(body, "", tts="sil <[100]>")

    except Exception:
        logger.exception("Chat request failed")
        return make_response(
            body,
            "Не удалось получить ответ. Попробуй, пожалуйста, ещё раз.",
        )
