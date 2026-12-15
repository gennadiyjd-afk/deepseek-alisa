import json
import logging
import os
import re
import secrets
import threading
import time
import traceback
from typing import Any

import requests
from cryptography.fernet import Fernet, InvalidToken
from fastapi import Body, Depends, FastAPI, HTTPException, Header
from fastapi.responses import HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

app = FastAPI(title="Yandex Alice TTS test")
security = HTTPBasic()
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("alice_tts_test")

PANEL_PASSWORD = os.getenv("TTS_TEST_PASSWORD", "")
BRIDGE_SECRET = os.getenv("TTS_BRIDGE_SECRET", "")
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)
CLIENT_ID = "c0ebe342af7d48fbbbfcf2d2eedb8f9e"
CLIENT_SECRET = "ad0a908f0aa341a182a37ecd75bc319e"
QUASAR_API = "https://iot.quasar.yandex.ru/m"
PERSONAL_STATION_NAME = "Станция Геннадия"

SESSION_REDIS_KEY = "deepseek-alisa:tts-bridge:production:yandex-session:v1"
SESSION_TTL_SECONDS = 30 * 24 * 60 * 60

_guard = threading.RLock()
# После выхода блокируем новые автоматические text_action до следующего запуска навыка.
_bridge_commands_enabled = False
_state: dict[str, Any] = {
    "status": "idle",
    "message": "Авторизация ещё не запущена",
    "link": None,
    "session": None,
    "csrf": None,
    "devices": [],
    "error": None,
}


def require_password(credentials: HTTPBasicCredentials = Depends(security)):
    if not PANEL_PASSWORD:
        raise HTTPException(503, "На Render не задана переменная TTS_TEST_PASSWORD")
    if not secrets.compare_digest(credentials.password, PANEL_PASSWORD):
        raise HTTPException(
            401, "Неверный пароль", headers={"WWW-Authenticate": "Basic"}
        )
    return True
def response_json(response: requests.Response, label: str):
    try:
        data = response.json()
    except Exception:
        raise RuntimeError(
            f"{label}: сервер вернул не JSON (HTTP {response.status_code})"
        )

    if response.status_code >= 400:
        message = data.get("message") or data.get("error") or response.text[:300]
        raise RuntimeError(f"{label}: HTTP {response.status_code}: {message}")

    return data


def get_session_cipher() -> Fernet:
    """Build the Fernet cipher from the private Render environment variable."""
    encryption_key = os.getenv("TTS_SESSION_ENCRYPTION_KEY", "").strip()
    if not encryption_key:
        raise RuntimeError("Ключ шифрования не настроен")
    try:
        return Fernet(encryption_key.encode("ascii"))
    except (ValueError, UnicodeError):
        raise RuntimeError("Ключ шифрования имеет неверный формат")


def redis_session_command(command: list[Any]) -> Any:
    """Execute one Upstash REST command without exposing credentials or payloads."""
    redis_url = os.getenv("UPSTASH_REDIS_REST_URL", "").strip().rstrip("/")
    redis_token = os.getenv("UPSTASH_REDIS_REST_TOKEN", "").strip()
    if not redis_url or not redis_token:
        raise RuntimeError("Upstash Redis не настроен")

    response = requests.post(
        redis_url,
        json=command,
        headers={"Authorization": f"Bearer {redis_token}"},
        timeout=(5, 10),
    )
    if response.status_code != 200:
        raise RuntimeError(f"Upstash Redis вернул HTTP {response.status_code}")

    try:
        data = response.json()
    except ValueError:
        raise RuntimeError("Upstash Redis вернул некорректный ответ")

    if not isinstance(data, dict) or "error" in data or "result" not in data:
        raise RuntimeError("Команда Upstash Redis завершилась ошибкой")
    return data["result"]


def save_yandex_session(session: requests.Session) -> None:
    """Encrypt and persist only the Yandex cookies needed to rebuild the session."""
    cookies = []
    for cookie in session.cookies:
        cookies.append({
            "name": cookie.name,
            "value": cookie.value,
            "domain": cookie.domain,
            "path": cookie.path,
            "secure": bool(cookie.secure),
            "expires": cookie.expires,
            "rest": dict(cookie._rest or {}),
            "discard": bool(cookie.discard),
            "version": int(cookie.version or 0),
        })

    if not cookies:
        raise RuntimeError("В сессии Яндекса нет cookies для сохранения")

    payload = json.dumps(
        {"version": 1, "cookies": cookies},
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    encrypted_payload = get_session_cipher().encrypt(payload).decode("ascii")

    result = redis_session_command([
        "SET",
        SESSION_REDIS_KEY,
        encrypted_payload,
        "EX",
        SESSION_TTL_SECONDS,
    ])
    if result != "OK":
        raise RuntimeError("Upstash Redis не подтвердил сохранение сессии")


def load_yandex_session_cookies() -> list[dict[str, Any]] | None:
    """Read and decrypt the saved cookie bundle; never log its contents."""
    encrypted_payload = redis_session_command(["GET", SESSION_REDIS_KEY])
    if encrypted_payload is None:
        return None
    if not isinstance(encrypted_payload, str):
        raise RuntimeError("Сохранённая сессия имеет неожиданный формат")

    try:
        payload = get_session_cipher().decrypt(encrypted_payload.encode("ascii"))
        data = json.loads(payload.decode("utf-8"))
    except (InvalidToken, ValueError, UnicodeError, json.JSONDecodeError):
        raise RuntimeError("Не удалось расшифровать сохранённую сессию")

    if (
        not isinstance(data, dict)
        or data.get("version") != 1
        or not isinstance(data.get("cookies"), list)
        or not data["cookies"]
    ):
        raise RuntimeError("Сохранённая сессия имеет неподдерживаемый формат")
    return data["cookies"]


def restore_yandex_session() -> bool:
    """Restore cookies, then validate the Yandex account and exact personal station."""
    saved_cookies = load_yandex_session_cookies()
    if saved_cookies is None:
        log.info("Сохранённая сессия Яндекса в Redis не найдена")
        return False

    quasar = requests.Session()
    quasar.headers.update({"User-Agent": USER_AGENT})

    for item in saved_cookies:
        if not isinstance(item, dict):
            raise RuntimeError("Сохранённые cookies имеют неожиданный формат")
        name = item.get("name")
        value = item.get("value")
        if not isinstance(name, str) or not isinstance(value, str):
            raise RuntimeError("Сохранённые cookies имеют неожиданный формат")

        quasar.cookies.set(
            name,
            value,
            domain=item.get("domain") or "",
            path=item.get("path") or "/",
            secure=bool(item.get("secure", False)),
            expires=item.get("expires"),
            rest=item.get("rest") if isinstance(item.get("rest"), dict) else {},
            discard=bool(item.get("discard", False)),
            version=int(item.get("version", 0)),
        )

    # A fresh CSRF token is obtained from Yandex; it is not stored in Redis.
    iot_page = quasar.get("https://yandex.ru/iot", timeout=20)
    iot_page.raise_for_status()
    csrf_match = re.search(r'"csrfToken2"\s*:\s*"([^"]+)"', iot_page.text)
    if not csrf_match:
        raise RuntimeError("Сохранённая авторизация Яндекса больше не действует")

    csrf_token = csrf_match.group(1)
    quasar.headers.update({"x-csrf-token": csrf_token})

    devices_data = response_json(
        quasar.get(f"{QUASAR_API}/v3/user/devices", timeout=20),
        "Проверка сохранённой авторизации",
    )
    households = devices_data.get("households", [])
    if not isinstance(households, list):
        raise RuntimeError("Яндекс вернул households в неожиданном формате")

    expected_name = " ".join(PERSONAL_STATION_NAME.split()).casefold()
    personal_speakers = []
    for household in households:
        if not isinstance(household, dict):
            continue
        household_devices = household.get("all", [])
        if not isinstance(household_devices, list):
            continue
        for device in household_devices:
            if not isinstance(device, dict):
                continue
            normalized_name = " ".join(
                str(device.get("name") or "").split()
            ).casefold()
            if normalized_name != expected_name:
                continue
            if not device.get("id") or not device.get("capabilities") or not device.get("quasar_info"):
                raise RuntimeError("Данные личной станции неполные")
            personal_speakers.append(device)

    if len(personal_speakers) != 1:
        raise RuntimeError(
            "Не удалось однозначно определить личную станцию "
            f"«{PERSONAL_STATION_NAME}». Найдено: {len(personal_speakers)}"
        )

    with _guard:
        _state.update(
            status="ready",
            message="Сохранённая авторизация Яндекса восстановлена. Можно пользоваться мостом.",
            link=None,
            session=quasar,
            csrf=csrf_token,
            devices=personal_speakers,
            error=None,
        )

    log.info("Сохранённая авторизация Яндекса успешно восстановлена")
    return True


def yandex_login():
    passport = requests.Session()
    passport.headers.update({"User-Agent": USER_AGENT})

    # Возвращаем проверенный способ получения CSRF-токена,
    # который использовался в самой первой версии теста.
    page = passport.get(
        "https://passport.yandex.ru/pwl-yandex",
        timeout=20,
    )
    page.raise_for_status()

    match = re.search(r'__CSRF__\s*=\s*"([^"]+)', page.text)
    if not match:
        raise RuntimeError(
            "Не удалось получить защитный токен страницы входа (__CSRF__)"
        )

    csrf_login = match.group(1)
    login_headers = {"X-CSRF-Token": csrf_login}

    start_data = response_json(
        passport.post(
            "https://passport.yandex.ru/pwl-yandex/api/passport/auth/password/submit",
            json={"retpath": "https://passport.yandex.ru/"},
            headers=login_headers,
            timeout=20,
        ),
        "Создание QR-входа",
    )
    track_id = start_data.get("track_id")
    if not track_id:
        raise RuntimeError("Яндекс не создал сессию QR-входа")

    magic = response_json(
        passport.post(
            "https://passport.yandex.ru/pwl-yandex/api/passport/auth/magic/code",
            data={
                "location_id": "0",
                "magic_track_id": track_id,
                "track_id": "",
            },
            headers=login_headers,
            timeout=20,
        ),
        "Получение QR-ссылки",
    )
    qr_link = magic.get("link")
    if not qr_link:
        raise RuntimeError("Яндекс не вернул ссылку для подтверждения")

    with _guard:
        _state.update(
            status="waiting",
            message="Открой ссылку и подтверди вход в приложении Яндекса",
            link=qr_link,
            error=None,
        )

    deadline = time.time() + 180
    auth_status = {}
    while time.time() < deadline:
        time.sleep(3)
        auth_status = response_json(
            passport.post(
                "https://passport.yandex.ru/pwl-yandex/api/passport/auth/magic/code/status",
                json=start_data,
                headers=login_headers,
                timeout=20,
            ),
            "Проверка QR-входа",
        )
        if auth_status.get("state") == "otp_auth_finished":
            break
    else:
        raise RuntimeError("Время ожидания подтверждения истекло")

    session_track = auth_status.get("trackId")
    if not session_track:
        raise RuntimeError("Яндекс не подтвердил завершение входа")

    response_json(
        passport.post(
            "https://passport.yandex.ru/pwl-yandex/api/passport/sessions/get_session",
            data={"track_id": session_track},
            headers=login_headers,
            timeout=20,
        ),
        "Завершение входа",
    )

    cookie_header = "; ".join(
        f"{cookie.name}={cookie.value}"
        for cookie in passport.cookies
        if (cookie.domain or "").endswith("yandex.ru")
    )
    if not cookie_header:
        raise RuntimeError("Яндекс не выдал cookies после подтверждения входа")

    token_data = response_json(
        passport.post(
            "https://mobileproxy.passport.yandex.net/1/bundle/oauth/token_by_sessionid",
            data={
                "client_id": CLIENT_ID,
                "client_secret": CLIENT_SECRET,
            },
            headers={
                "Ya-Client-Host": "passport.yandex.ru",
                "Ya-Client-Cookie": cookie_header,
            },
            timeout=20,
        ),
        "Получение токена",
    )
    x_token = token_data.get("access_token")
    if not x_token:
        raise RuntimeError("Яндекс не выдал токен доступа")

    token_exchange = response_json(
        passport.post(
            "https://mobileproxy.passport.yandex.net/1/bundle/auth/x_token/",
            data={
                "type": "x-token",
                "retpath": "https://www.yandex.ru",
            },
            headers={
                "Ya-Consumer-Authorization": f"OAuth {x_token}",
            },
            timeout=20,
        ),
        "Обмен токена",
    )

    passport_host = token_exchange.get("passport_host")
    track_id = token_exchange.get("track_id")
    if not passport_host or not track_id:
        raise RuntimeError("Яндекс не вернул данные для завершения авторизации")

    quasar = requests.Session()
    quasar.headers.update({"User-Agent": USER_AGENT})

    # Переносим cookies авторизованной сессии в отдельную Quasar-сессию.
    for cookie in passport.cookies:
        quasar.cookies.set(
            cookie.name,
            cookie.value,
            domain=cookie.domain,
            path=cookie.path,
            secure=cookie.secure,
            expires=cookie.expires,
            rest=dict(cookie._rest or {}),
            discard=cookie.discard,
            version=cookie.version,
        )

    finish = quasar.get(
        f"{passport_host}/auth/session/",
        params={"track_id": track_id},
        allow_redirects=False,
        timeout=20,
    )
    log.info("Quasar finish response: HTTP %s", finish.status_code)
    # Получаем CSRF-токен со страницы Яндекса.
    iot_page = quasar.get(
        "https://yandex.ru/iot",
        timeout=20,
    )
    iot_page.raise_for_status()

    csrf_match = re.search(
        r'"csrfToken2"\s*:\s*"([^"]+)"',
        iot_page.text,
    )
    if not csrf_match:
        raise RuntimeError(
            "Не удалось найти csrfToken2 на странице Яндекса /iot"
        )

    csrf_token = csrf_match.group(1)
    quasar.headers.update({"x-csrf-token": csrf_token})

    devices_data = response_json(
        quasar.get(
            f"{QUASAR_API}/v3/user/devices",
            timeout=20,
        ),
        "Получение списка устройств",
    )

    # В ответе Quasar устройства находятся внутри household["all"],
    # а не в корневом поле "devices".
    households = devices_data.get("households", [])
    log.info(
        "Quasar devices response: top_level_keys=%s; households_type=%s; households_count=%s",
        list(devices_data.keys()),
        type(households).__name__,
        len(households) if isinstance(households, list) else None,
    )

    if not isinstance(households, list):
        raise RuntimeError("Яндекс вернул households в неожиданном формате")

    all_devices = []
    for household_index, household in enumerate(households):
        if not isinstance(household, dict):
            continue
        household_name = household.get("name", "")
        household_devices = household.get("all", [])
        log.info(
            "Quasar household[%s]: name=%r; all_type=%s; all_count=%s",
            household_index,
            household_name,
            type(household_devices).__name__,
            len(household_devices) if isinstance(household_devices, list) else None,
        )
        if not isinstance(household_devices, list):
            continue
        for device in household_devices:
            if isinstance(device, dict):
                # Сохраняем название дома только для безопасной диагностики.
                device_copy = dict(device)
                device_copy["_household_name"] = household_name
                all_devices.append(device_copy)

    personal_speakers = []
    expected_name = " ".join(PERSONAL_STATION_NAME.split()).casefold()

    # Ищем строго по точному имени личной станции.
    # Устройства из второго дома не выбираются по одному лишь типу.
    for device in all_devices:
        name = device.get("name")
        normalized_name = " ".join(str(name or "").split()).casefold()
        if normalized_name != expected_name:
            continue

        capabilities = device.get("capabilities")
        quasar_info = device.get("quasar_info") or {}
        log.info(
            "Личная станция-кандидат: household=%r; id_present=%s; "
            "capabilities_type=%s; capabilities_count=%s; quasar_info_present=%s",
            device.get("_household_name"),
            bool(device.get("id")),
            type(capabilities).__name__,
            len(capabilities) if isinstance(capabilities, (list, dict)) else None,
            bool(quasar_info),
        )

        if not device.get("id"):
            raise RuntimeError("У личной станции отсутствует id")
        if not capabilities:
            raise RuntimeError("У личной станции отсутствуют capabilities")
        if not quasar_info:
            raise RuntimeError("У личной станции отсутствует quasar_info")
        personal_speakers.append(device)

    log.info(
        "Найдена личная станция: %s",
        [device.get("name") for device in personal_speakers],
    )

    if len(personal_speakers) != 1:
        raise RuntimeError(
            "Не удалось однозначно определить личную станцию "
            f"«{PERSONAL_STATION_NAME}». Найдено: {len(personal_speakers)}"
        )

    with _guard:
        _state.update(
            status="ready",
            message="Яндекс подключён. Можно отправить тестовую фразу на личную станцию.",
            link=None,
            session=quasar,
            csrf=csrf_token,
            devices=personal_speakers,
            error=None,
        )

    # Persistence is best-effort: a Redis outage must not undo a working login.
    try:
        save_yandex_session(quasar)
        log.info("Зашифрованная сессия Яндекса сохранена в Redis")
    except Exception as exc:
        log.warning(
            "Не удалось сохранить сессию Яндекса в Redis: %s",
            type(exc).__name__,
        )


def login_worker():
    try:
        yandex_login()
    except Exception as exc:
        log.exception("Ошибка авторизации Яндекса")
        with _guard:
            _state.update(
                status="error",
                message="Не удалось завершить подключение к Яндексу",
                link=None,
                session=None,
                csrf=None,
                devices=[],
                error=f"{type(exc).__name__}: {exc}",
            )


@app.on_event("startup")
def restore_saved_session_on_startup():
    """Try to restore the saved Yandex session before the service accepts requests."""
    try:
        restore_yandex_session()
    except Exception as exc:
        with _guard:
            _state.update(
                status="idle",
                message="Не удалось восстановить авторизацию. При необходимости подключи Яндекс заново.",
                link=None,
                session=None,
                csrf=None,
                devices=[],
                error=None,
            )
        log.warning(
            "Восстановление сессии Яндекса не выполнено: %s",
            type(exc).__name__,
        )


@app.api_route("/health", methods=["GET", "HEAD"])
def health():
    """Safe health check: does not access Yandex or send commands to the speaker."""
    return {"status": "ok"}


@app.get("/", response_class=HTMLResponse)
def index(_: bool = Depends(require_password)):
    return HTML_PAGE


@app.get("/diagnostics", response_class=HTMLResponse)
def diagnostics_page(_: bool = Depends(require_password)):
    """Separate read-and-test panel; it does not change bridge session state."""
    return DIAGNOSTICS_PAGE


@app.post("/api/start")
def start_login(_: bool = Depends(require_password)):
    with _guard:
        if _state["status"] in {"waiting", "working"}:
            return {"ok": True, "message": _state["message"]}

        _state.update(
            status="working",
            message="Подготавливаю подключение к Яндексу",
            link=None,
            session=None,
            csrf=None,
            devices=[],
            error=None,
        )

    threading.Thread(target=login_worker, daemon=True).start()
    return {"ok": True, "message": "Авторизация запущена"}


@app.get("/api/status")
def get_status(_: bool = Depends(require_password)):
    with _guard:
        return {
            "status": _state["status"],
            "message": _state["message"],
            "link": _state["link"],
            "devices": [
                {"id": device["id"], "name": device.get("name", "Станция")}
                for device in _state["devices"]
            ],
            "error": _state["error"],
        }


@app.post("/api/say")
def say(
    payload: dict = Body(...),
    _: bool = Depends(require_password),
):
    phrase = str(payload.get("phrase") or "").strip()
    if not phrase:
        raise HTTPException(400, "Введи текст для произнесения")
    if len(phrase) > 500:
        raise HTTPException(400, "Максимальная длина фразы — 500 символов")

    with _guard:
        session = _state.get("session")
        csrf = _state.get("csrf")
        devices = _state.get("devices") or []

        if _state["status"] != "ready" or session is None or not csrf:
            raise HTTPException(409, "Сначала подключи Яндекс")
        if len(devices) != 1:
            raise HTTPException(409, "Личная станция не определена")

        device_id = str(devices[0]["id"])

    try:
        response = session.post(
            f"{QUASAR_API}/user/devices/{device_id}/actions",
            json={
                "actions": [
                    {
                        "type": "devices.capabilities.quasar.server_action",
                        "state": {
                            "instance": "phrase_action",
                            "value": phrase,
                        },
                    }
                ]
            },
            headers={"x-csrf-token": csrf},
            timeout=20,
        )

        response_json(response, "Отправка тестовой фразы")
        return {"ok": True, "message": "Команда отправлена"}
    except Exception as exc:
        log.exception("Ошибка отправки тестовой фразы")
        match = re.search(r"HTTP (\d{3})", str(exc))
        safe_reason = f"Яндекс вернул HTTP {match.group(1)}" if match else type(exc).__name__
        raise HTTPException(
            502,
            f"Не удалось отправить фразу: {safe_reason}",
        )


@app.post("/api/bridge/say")
def bridge_say(
    payload: dict = Body(...),
    x_bridge_secret: str = Header(default=""),
):
    """Private endpoint for the main DeepSeek Alisa service."""
    if not BRIDGE_SECRET:
        raise HTTPException(503, "На Render не задана переменная TTS_BRIDGE_SECRET")
    if not secrets.compare_digest(x_bridge_secret, BRIDGE_SECRET):
        raise HTTPException(401, "Неверный ключ моста")

    phrase = str(payload.get("phrase") or "").strip()
    if not phrase:
        raise HTTPException(400, "Пустой текст")
    if len(phrase) > 500:
        raise HTTPException(400, "Максимальная длина фразы — 500 символов")

    with _guard:
        session = _state.get("session")
        csrf = _state.get("csrf")
        devices = _state.get("devices") or []
        if _state["status"] != "ready" or session is None or not csrf:
            raise HTTPException(409, "Мост не подключён к Яндексу")
        if len(devices) != 1:
            raise HTTPException(409, "Личная станция не определена")
        device_id = str(devices[0]["id"])

    try:
        response = session.post(
            f"{QUASAR_API}/user/devices/{device_id}/actions",
            json={
                "actions": [
                    {
                        "type": "devices.capabilities.quasar.server_action",
                        "state": {
                            "instance": "phrase_action",
                            "value": phrase,
                        },
                    }
                ]
            },
            headers={"x-csrf-token": csrf},
            timeout=20,
        )
        response_json(response, "Отправка фразы через мост")
        return {"ok": True, "message": "Команда отправлена на личную станцию"}
    except HTTPException:
        raise
    except Exception as exc:
        log.exception("Ошибка отправки фразы через мост")
        raise HTTPException(502, f"Ошибка отправки: {type(exc).__name__}")


def send_voice_command(text: str, require_active_bridge: bool = False, diag_id: str = ""):
    """Отправляет Quasar text_action; автоматические команды закрываются при выходе."""
    diag_id = str(diag_id or "manual")[:32]
    command_started = time.perf_counter()
    log.info("DIAG command[%s] bridge processing BEGIN at=%.3f active_required=%s", diag_id, time.time(), require_active_bridge)
    log.info("DIAG command[%s] waiting bridge _guard active_required=%s", diag_id, require_active_bridge)
    # Держим блокировку до завершения HTTP-запроса: stop дождётся уже начатой
    # команды, затем поставит воспроизведение на паузу. После stop новые команды
    # не пройдут до следующего session/start.
    guard_wait_started = time.monotonic()
    with _guard:
        log.info("DIAG command[%s] acquired _guard wait=%.3fs bridge_enabled=%s", diag_id, time.monotonic() - guard_wait_started, _bridge_commands_enabled)
        if require_active_bridge and not _bridge_commands_enabled:
            log.info("DIAG command[%s] rejected: bridge disabled", diag_id)
            raise HTTPException(409, "Команды моста отменены: навык завершён")
        session = _state.get("session")
        csrf = _state.get("csrf")
        devices = _state.get("devices") or []
        if _state["status"] != "ready" or session is None or not csrf:
            raise HTTPException(409, "Мост не подключён к Яндексу")
        if len(devices) != 1:
            raise HTTPException(409, "Личная станция не определена")
        device_id = str(devices[0]["id"])
        try:
            quasar_started = time.perf_counter()
            log.info("DIAG command[%s] Quasar text_action POST BEGIN at=%.3f", diag_id, time.time())
            response = session.post(
                f"{QUASAR_API}/user/devices/{device_id}/actions",
                json={"actions": [{
                    "type": "devices.capabilities.quasar.server_action",
                    "state": {"instance": "text_action", "value": text},
                }]},
                headers={"x-csrf-token": csrf},
                timeout=20,
            )
            log.info("DIAG command[%s] Quasar text_action POST END at=%.3f http=%s duration=%.3fs", diag_id, time.time(), response.status_code, time.perf_counter() - quasar_started)
            response_json(response, "Отправка текстовой команды")
            log.info("DIAG command[%s] accepted by Quasar; total_bridge_duration=%.3fs; _guard released on return", diag_id, time.perf_counter() - command_started)
            return {"ok": True, "message": "Текстовая команда отправлена на личную станцию"}
        except HTTPException:
            raise
        except Exception as exc:
            log.exception("Ошибка отправки текстовой команды")
            match = re.search(r"HTTP (\d{3})", str(exc))
            safe_reason = f"Яндекс вернул HTTP {match.group(1)}" if match else type(exc).__name__
            raise HTTPException(502, f"Ошибка отправки команды: {safe_reason}")


@app.post("/api/command")
def command(
    payload: dict = Body(...),
    _: bool = Depends(require_password),
):
    text = str(payload.get("text") or "").strip()
    if not text:
        raise HTTPException(400, "Введи текст команды")
    if len(text) > 500:
        raise HTTPException(400, "Максимальная длина команды — 500 символов")
    return send_voice_command(text)


@app.post("/api/bridge/command")
def bridge_command(
    payload: dict = Body(...),
    x_bridge_secret: str = Header(default=""),
):
    """Private endpoint: send a text command, not a spoken phrase."""
    if not BRIDGE_SECRET:
        raise HTTPException(503, "На Render не задана переменная TTS_BRIDGE_SECRET")
    if not secrets.compare_digest(x_bridge_secret, BRIDGE_SECRET):
        raise HTTPException(401, "Неверный ключ моста")

    text = str(payload.get("text") or "").strip()
    diag_id = str(payload.get("diag_id") or "")[:32]
    if not text:
        raise HTTPException(400, "Пустой текст команды")
    if len(text) > 500:
        raise HTTPException(400, "Максимальная длина команды — 500 символов")
    log.info("DIAG bridge command[%s] endpoint received at=%.3f", diag_id or "no-id", time.time())
    return send_voice_command(text, require_active_bridge=True, diag_id=diag_id)



@app.post("/api/bridge/session/start")
def bridge_session_start(
    x_bridge_secret: str = Header(default=""),
    x_diag_trace: str = Header(default=""),
):
    """Разрешает автоматические команды при новом запуске навыка."""
    diag_id = str(x_diag_trace or "no-id")[:32]
    started = time.perf_counter()
    log.info("DIAG session-start[%s] endpoint received at=%.3f", diag_id, time.time())
    global _bridge_commands_enabled
    if not BRIDGE_SECRET:
        raise HTTPException(503, "На Render не задана переменная TTS_BRIDGE_SECRET")
    if not secrets.compare_digest(x_bridge_secret, BRIDGE_SECRET):
        raise HTTPException(401, "Неверный ключ моста")
    guard_started = time.perf_counter()
    with _guard:
        log.info("DIAG session-start[%s] acquired bridge _guard wait=%.3fs", diag_id, time.perf_counter() - guard_started)
        _bridge_commands_enabled = True
    log.info("DIAG session-start[%s] completed duration=%.3fs", diag_id, time.perf_counter() - started)
    return {"ok": True, "message": "Автоматические команды разрешены"}


@app.post("/api/bridge/stop")
def bridge_stop(x_bridge_secret: str = Header(default=""), x_diag_trace: str = Header(default="")):
    """Отменяет будущие автоматические команды и ставит воспроизведение на паузу."""
    diag_id = str(x_diag_trace or "no-id")[:32]
    log.info("DIAG stop[%s] endpoint received; waiting bridge _guard", diag_id)
    guard_wait_started = time.monotonic()
    global _bridge_commands_enabled
    if not BRIDGE_SECRET:
        raise HTTPException(503, "На Render не задана переменная TTS_BRIDGE_SECRET")
    if not secrets.compare_digest(x_bridge_secret, BRIDGE_SECRET):
        raise HTTPException(401, "Неверный ключ моста")
    with _guard:
        log.info("DIAG stop[%s] acquired _guard wait=%.3fs; disabling automatic commands", diag_id, time.monotonic() - guard_wait_started)
        _bridge_commands_enabled = False
        session = _state.get("session")
        csrf = _state.get("csrf")
        devices = _state.get("devices") or []
        if _state["status"] != "ready" or session is None or not csrf:
            return {"ok": True, "message": "Команды заблокированы; мост пока не подключён"}
        if len(devices) != 1:
            return {"ok": True, "message": "Команды заблокированы; личная станция не определена"}
        device_id = str(devices[0]["id"])
        try:
            log.info("DIAG stop[%s] Quasar pause POST BEGIN", diag_id)
            response = session.post(
                f"{QUASAR_API}/user/devices/{device_id}/actions",
                json={"actions": [{
                    "type": "devices.capabilities.toggle",
                    "state": {"instance": "pause", "value": True},
                }]},
                headers={"x-csrf-token": csrf},
                timeout=20,
            )
            log.info("DIAG stop[%s] Quasar pause POST END http=%s", diag_id, response.status_code)
            response_json(response, "Остановка воспроизведения")
            log.info("DIAG stop[%s] pause accepted; bridge commands disabled", diag_id)
            return {"ok": True, "message": "Команды отменены, воспроизведение остановлено"}
        except HTTPException:
            raise
        except Exception as exc:
            log.exception("Ошибка остановки воспроизведения")
            raise HTTPException(502, f"Ошибка остановки: {type(exc).__name__}")



HTML_PAGE = r"""
<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Проверка Яндекс Станции</title>
<style>
body {
    font-family: Arial, sans-serif;
    max-width: 560px;
    margin: 30px auto;
    padding: 0 16px;
    line-height: 1.5;
}
button {
    width: 100%;
    padding: 14px;
    margin: 8px 0;
    font-size: 16px;
}
#status {
    margin: 18px 0;
    white-space: pre-wrap;
}
a { overflow-wrap: anywhere; }
</style>
</head>
<body>
<h2>Подключение Яндекс Станции</h2>
<p>Будет выбрана только личная станция.</p>

<button id="start">Подключить Яндекс</button>
<div id="status">Ожидание запуска</div>
<div id="link"></div>
<label for="phrase">Текст для произнесения:</label>
<textarea id="phrase" rows="4" maxlength="500" placeholder="Напиши фразу, которую должна произнести колонка" style="box-sizing:border-box;width:100%;padding:12px;font-size:16px;margin:8px 0;"></textarea>
<button id="say" hidden>Произнести текст</button>
<label for="commandText">Текстовая команда Алисе (до 500 символов):</label>
<textarea id="commandText" rows="3" maxlength="500" placeholder="Например: Алиса, я жду" style="box-sizing:border-box;width:100%;padding:12px;font-size:16px;margin:8px 0;"></textarea>
<button id="commandButton" hidden>Отправить текстовую команду</button>

<script>
const statusBox = document.getElementById("status");
const linkBox = document.getElementById("link");
const sayButton = document.getElementById("say");
const phraseInput = document.getElementById("phrase");
const commandInput = document.getElementById("commandText");
const commandButton = document.getElementById("commandButton");

async function api(path, method = "GET", body = null) {
    const options = {method, headers: {}};
    if (body !== null) {
        options.headers["Content-Type"] = "application/json";
        options.body = JSON.stringify(body);
    }
    const response = await fetch(path, options);
    const data = await response.json();
    if (!response.ok) {
        throw new Error(data.detail || "Ошибка запроса");
    }
    return data;
}

let refreshTimer = null;
let refreshInProgress = false;

function scheduleRefresh() {
    if (refreshTimer !== null) {
        clearTimeout(refreshTimer);
        refreshTimer = null;
    }
    refreshTimer = setTimeout(() => {
        refreshTimer = null;
        refresh();
    }, 2500);
}

async function refresh() {
    if (refreshInProgress) return;
    refreshInProgress = true;
    try {
        const data = await api("/api/status");
        statusBox.textContent = data.message || data.status;
        linkBox.innerHTML = "";

        if (data.link) {
            const link = document.createElement("a");
            link.href = data.link;
            link.textContent = "Открыть подтверждение входа";
            link.target = "_blank";
            link.rel = "noopener";
            linkBox.appendChild(link);
        }

        if (data.error) {
            statusBox.textContent += "\n\n" + data.error;
        }

        sayButton.hidden = data.status !== "ready";
        commandButton.hidden = data.status !== "ready";
        if (data.status === "waiting" || data.status === "working") {
            scheduleRefresh();
        } else if (refreshTimer !== null) {
            clearTimeout(refreshTimer);
            refreshTimer = null;
        }
    } catch (error) {
        statusBox.textContent = error.message;
        scheduleRefresh();
    } finally {
        refreshInProgress = false;
    }
}

// Мобильный браузер может приостановить JavaScript, пока открыто
// приложение Яндекса. При возвращении сразу перечитываем статус сервера.
window.addEventListener("pageshow", refresh);
window.addEventListener("focus", refresh);
document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") refresh();
});

document.getElementById("start").addEventListener("click", async () => {
    statusBox.textContent = "Запускаю авторизацию...";
    sayButton.hidden = true;
    commandButton.hidden = true;
    linkBox.innerHTML = "";

    try {
        await api("/api/start", "POST");
        refresh();
    } catch (error) {
        statusBox.textContent = error.message;
    }
});

commandButton.addEventListener("click", async () => {
    const text = commandInput.value.trim();
    if (!text) {
        statusBox.textContent = "Сначала введи текстовую команду.";
        commandInput.focus();
        return;
    }
    commandButton.disabled = true;
    statusBox.textContent = "Отправляю текстовую команду на личную станцию...";
    try {
        const data = await api("/api/command", "POST", {text});
        statusBox.textContent = data.message;
    } catch (error) {
        statusBox.textContent = error.message;
    } finally {
        commandButton.disabled = false;
    }
});

sayButton.addEventListener("click", async () => {
    const phrase = phraseInput.value.trim();
    if (!phrase) {
        statusBox.textContent = "Сначала введи текст для произнесения.";
        phraseInput.focus();
        return;
    }
    sayButton.disabled = true;
    statusBox.textContent = "Отправляю текст на личную станцию...";

    try {
        const data = await api("/api/say", "POST", {phrase});
        statusBox.textContent = data.message;
    } catch (error) {
        statusBox.textContent = error.message;
    } finally {
        sayButton.disabled = false;
    }
});

refresh();
</script>
</body>
</html>
"""

DIAGNOSTICS_PAGE = r"""
<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Диагностика TTS-моста</title>
<style>
:root { color-scheme: light; }
body { font-family: system-ui, Arial, sans-serif; max-width: 720px; margin: 22px auto; padding: 0 14px; line-height: 1.45; color: #202124; background: #f5f6f8; }
header, section { background: white; border-radius: 14px; padding: 16px; margin: 12px 0; box-shadow: 0 1px 7px #0000000d; }
h1 { font-size: 1.4rem; margin: 0 0 8px; }
h2 { font-size: 1.05rem; margin: 0 0 8px; }
p { margin: 6px 0 12px; color: #555; }
button { width: 100%; padding: 13px; margin: 7px 0; border: 0; border-radius: 9px; background: #202124; color: white; font-size: 16px; }
button:disabled { opacity: .55; }
textarea { box-sizing: border-box; width: 100%; padding: 11px; border: 1px solid #bbb; border-radius: 9px; font: inherit; }
.result { white-space: pre-wrap; overflow-wrap: anywhere; padding: 10px; border-radius: 8px; background: #f0f1f3; margin-top: 8px; min-height: 22px; }
.ok { border-left: 4px solid #27834a; }
.bad { border-left: 4px solid #b3261e; }
.pending { border-left: 4px solid #8a6d1d; }
.small { font-size: .88rem; color: #666; }
a { color: #1458a6; }
</style>
</head>
<body>
<header>
  <h1>Диагностика TTS-моста</h1>
  <p>Проверки выполняются только по нажатию. Автоматические команды навыка не запускаются, авторизация не сбрасывается.</p>
  <p class="small"><a href="/">Вернуться к обычной форме подключения</a></p>
  <button id="runAll">Проверить состояние моста</button>
  <div id="overall" class="result">Проверка ещё не запускалась.</div>
</header>
<section>
  <h2>1. Доступность Render-моста</h2>
  <p>Без обращения к Яндексу и без отправки команд на колонку.</p>
  <div id="health" class="result">Ожидает проверки.</div>
</section>
<section>
  <h2>2. Авторизация Яндекса</h2>
  <p>Проверяется состояние текущей сессии и наличие личной станции. Новая авторизация не запускается.</p>
  <div id="auth" class="result">Ожидает проверки.</div>
</section>
<section>
  <h2>3. Проверка обычной фразы — phrase_action</h2>
  <p>Колонка произнесёт введённый текст. Это реальная тестовая отправка.</p>
  <textarea id="phrase" rows="2" maxlength="500" placeholder="Например: Проверка обычной фразы."></textarea>
  <button id="sendPhrase">Отправить тестовую фразу</button>
  <div id="phraseResult" class="result">Не отправлялась.</div>
</section>
<section>
  <h2>4. Проверка текстовой команды — text_action</h2>
  <p>Текст будет передан Алисе как команда, а не как фраза для произнесения. Вводи команду осознанно.</p>
  <textarea id="command" rows="2" maxlength="500" placeholder="Введи тестовую команду Алисе"></textarea>
  <button id="sendCommand">Отправить текстовую команду</button>
  <div id="commandResult" class="result">Не отправлялась.</div>
</section>
<p class="small">В диагностике не показываются cookies, CSRF-токены, пароли и секреты моста.</p>
<script>
const $ = id => document.getElementById(id);
function show(id, text, kind = "pending") {
  const el = $(id); el.textContent = text; el.className = "result " + kind;
}
async function request(path, method = "GET", body = null) {
  const options = { method, headers: {} };
  if (body !== null) { options.headers["Content-Type"] = "application/json"; options.body = JSON.stringify(body); }
  let response;
  try { response = await fetch(path, options); }
  catch (e) { throw new Error("Сетевая ошибка: " + e.message); }
  const raw = await response.text();
  let data = {};
  try { data = raw ? JSON.parse(raw) : {}; }
  catch (_) { throw new Error("HTTP " + response.status + ": сервер вернул не JSON"); }
  if (!response.ok) throw new Error("HTTP " + response.status + ": " + (data.detail || data.message || "ошибка запроса"));
  return {status: response.status, data};
}
async function checkHealth() {
  try {
    const r = await request("/health");
    show("health", "Успешно · HTTP " + r.status + " · " + (r.data.status || "ответ получен"), "ok");
    return true;
  } catch (e) { show("health", e.message, "bad"); return false; }
}
async function checkAuth() {
  try {
    const r = await request("/api/status");
    const d = r.data;
    const station = (d.devices || []).map(x => x.name).join(", ") || "не определена";
    const details = "HTTP " + r.status + " · состояние: " + d.status + "\n" + (d.message || "") + "\nЛичная станция: " + station + (d.error ? "\nОшибка: " + d.error : "");
    show("auth", details, d.status === "ready" ? "ok" : "pending");
    return d.status === "ready";
  } catch (e) { show("auth", e.message, "bad"); return false; }
}
async function runBaseChecks() {
  $("runAll").disabled = true;
  show("overall", "Выполняю две безопасные проверки…", "pending");
  const h = await checkHealth();
  const a = await checkAuth();
  show("overall", h && a ? "Мост доступен, авторизация Яндекса готова." : h ? "Мост доступен, но авторизация не готова или требует проверки." : "Сам мост недоступен. Проверки отправки команд выполнять не следует.", h && a ? "ok" : "bad");
  $("runAll").disabled = false;
}
$("runAll").addEventListener("click", runBaseChecks);
$("sendPhrase").addEventListener("click", async () => {
  const phrase = $("phrase").value.trim();
  if (!phrase) { show("phraseResult", "Сначала введи фразу.", "bad"); return; }
  $("sendPhrase").disabled = true; show("phraseResult", "Отправляю phrase_action…");
  try { const r = await request("/api/say", "POST", {phrase}); show("phraseResult", "Принято сервером · HTTP " + r.status + " · " + (r.data.message || "команда отправлена"), "ok"); }
  catch (e) { show("phraseResult", e.message, "bad"); }
  finally { $("sendPhrase").disabled = false; }
});
$("sendCommand").addEventListener("click", async () => {
  const text = $("command").value.trim();
  if (!text) { show("commandResult", "Сначала введи текстовую команду.", "bad"); return; }
  $("sendCommand").disabled = true; show("commandResult", "Отправляю text_action…");
  try { const r = await request("/api/command", "POST", {text}); show("commandResult", "Принято сервером · HTTP " + r.status + " · " + (r.data.message || "команда отправлена"), "ok"); }
  catch (e) { show("commandResult", e.message, "bad"); }
  finally { $("sendCommand").disabled = false; }
});
runBaseChecks();
</script>
</body>
</html>
"""

