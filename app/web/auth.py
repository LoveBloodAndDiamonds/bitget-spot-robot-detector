"""Авторизация веб-интерфейса на подписанных HTTP-only cookie-сессиях."""

import secrets
from urllib.parse import quote, urlsplit

from fastapi import APIRouter, Form, HTTPException, Request, Response, status
from fastapi.responses import HTMLResponse, RedirectResponse
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

from app.core.env import EnvSettings
from app.web.deps import get_resources

SESSION_COOKIE_NAME = "bitget_spot_session"
SESSION_MAX_AGE_SECONDS = 7 * 24 * 60 * 60
_SESSION_SALT = "bitget-spot-robot-detector-session-v1"

auth_router = APIRouter(tags=["auth"])


class AuthRedirectError(Exception):
    """Исключение для перенаправления неавторизованного HTML-запроса на `/login`."""

    def __init__(self, redirect_url: str) -> None:
        """Сохраняет целевой URL перенаправления."""
        super().__init__(redirect_url)
        self.redirect_url = redirect_url


class SessionManager:
    """Управляет созданием, проверкой и удалением подписанных cookie-сессий."""

    def __init__(self, env: EnvSettings) -> None:
        """Инициализирует сериализатор сессии на основе `SECRET_KEY` из окружения."""
        self._env = env
        self._serializer = URLSafeTimedSerializer(
            secret_key=env.secret_key,
            salt=_SESSION_SALT,
        )

    def create_token(self, username: str) -> str:
        """Формирует подписанный токен сессии с временной меткой."""
        return str(self._serializer.dumps({"u": username}))

    def verify_token(self, token: str | None) -> str | None:
        """Проверяет подпись и срок действия cookie-токена."""
        if not token:
            return None

        try:
            data = self._serializer.loads(token, max_age=SESSION_MAX_AGE_SECONDS)
        except (BadSignature, SignatureExpired):
            return None

        if not isinstance(data, dict):
            return None

        username = data.get("u")
        if not isinstance(username, str):
            return None

        if not _constant_time_equal(username, self._env.admin_username):
            return None
        return username

    def set_session_cookie(self, response: Response, username: str) -> None:
        """Записывает подписанную HTTP-only cookie авторизации в HTTP-ответ."""
        token = self.create_token(username)
        response.set_cookie(
            key=SESSION_COOKIE_NAME,
            value=token,
            max_age=SESSION_MAX_AGE_SECONDS,
            httponly=True,
            samesite="lax",
            secure=self._env.session_https_only,
            path="/",
        )

    def clear_session_cookie(self, response: Response) -> None:
        """Удаляет cookie авторизации при выходе пользователя."""
        response.delete_cookie(
            key=SESSION_COOKIE_NAME,
            httponly=True,
            samesite="lax",
            secure=self._env.session_https_only,
            path="/",
        )


def _constant_time_equal(left: str, right: str) -> bool:
    """Сравнивает две строки за константное время для защиты от timing-атак."""
    return secrets.compare_digest(left.encode("utf-8"), right.encode("utf-8"))


def verify_credentials(username: str, password: str, env: EnvSettings) -> bool:
    """Проверяет пару логин/пароль против `ADMIN_USERNAME` и `ADMIN_PASSWORD`."""
    user_ok = _constant_time_equal(username.strip(), env.admin_username)
    pass_ok = _constant_time_equal(password, env.admin_password)
    return user_ok and pass_ok


def _map_partial_to_page(path: str) -> str:
    """Преобразует технический HTMX-путь `/partials/...` в полноценную страницу интерфейса."""
    if path == "/partials/trading" or path.startswith("/partials/trading/"):
        return "/trading"
    if path == "/partials/diagnostics" or path.startswith("/partials/diagnostics/"):
        return "/diagnostics"
    if path.startswith("/partials/signals/"):
        parts = [part for part in path.split("/") if part]
        if len(parts) >= 3 and parts[2].isdigit():
            return f"/signals/{parts[2]}"
        return "/"
    return "/"


def _sanitize_next_url(next_url: str | None) -> str:
    """Очищает параметр `next`, разрешая только безопасные полноценные HTML-страницы."""
    if not next_url:
        return "/"
    cleaned = next_url.strip()
    if not cleaned.startswith("/") or cleaned.startswith("//") or cleaned.startswith("/\\"):
        return "/"
    path_only = urlsplit(cleaned).path
    if path_only.startswith(("/login", "/logout", "/api/")) or path_only == "/api":
        return "/"
    if path_only.startswith("/partials/") or path_only == "/partials":
        return _map_partial_to_page(path_only)
    return cleaned


def _get_session_manager(request: Request) -> SessionManager:
    """Возвращает экземпляр `SessionManager` для текущего приложения."""
    resources = get_resources(request)
    return SessionManager(resources.env)


def get_authenticated_user(request: Request) -> str | None:
    """Возвращает имя текущего авторизованного пользователя из cookie или `None`."""
    manager = _get_session_manager(request)
    token = request.cookies.get(SESSION_COOKIE_NAME)
    return manager.verify_token(token)


def require_page_auth(request: Request) -> str:
    """Зависимость FastAPI для HTML-страниц: перенаправляет гостя на `/login`."""
    user = get_authenticated_user(request)
    if user is not None:
        return user

    raw_path = request.url.path
    if request.url.query:
        raw_path = f"{raw_path}?{request.url.query}"

    # Для фоновых HTMX-запросов берём текущий URL вкладки браузера, а не `/partials/...`
    if request.headers.get("HX-Request") == "true":
        hx_current = request.headers.get("HX-Current-URL", "").strip()
        if hx_current:
            parsed = urlsplit(hx_current)
            if parsed.path:
                raw_path = f"{parsed.path}?{parsed.query}" if parsed.query else parsed.path

    safe_next = _sanitize_next_url(raw_path)

    redirect_url = "/login" if safe_next == "/" else f"/login?next={quote(safe_next, safe='/?=&')}"
    raise AuthRedirectError(redirect_url)


def require_api_auth(request: Request) -> str:
    """Зависимость FastAPI для JSON API: возвращает `401 Unauthorized` без валидной cookie."""
    user = get_authenticated_user(request)
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Требуется авторизация.",
        )
    return user


@auth_router.get("/login", response_class=HTMLResponse)
async def login_page(request: Request, next: str | None = None) -> Response:
    """Отображает страницу входа или перенаправляет уже авторизованного пользователя."""
    safe_next = _sanitize_next_url(next)
    if get_authenticated_user(request) is not None:
        return RedirectResponse(url=safe_next, status_code=status.HTTP_303_SEE_OTHER)

    resources = get_resources(request)
    return resources.templates.TemplateResponse(
        request=request,
        name="login.html",
        context={
            "page_title": "Вход — Bitget Spot Robot Detector",
            "next_url": safe_next,
            "username_value": "",
            "error_message": None,
        },
    )


@auth_router.post("/login", response_class=HTMLResponse)
async def login_submit(
    request: Request,
    username: str = Form(default=""),
    password: str = Form(default=""),
    next: str = Form(default="/"),
) -> Response:
    """Проверяет логин и пароль из формы входа и устанавливает подписанную cookie-сессию."""
    resources = get_resources(request)
    safe_next = _sanitize_next_url(next)

    if verify_credentials(username, password, resources.env):
        response = RedirectResponse(url=safe_next, status_code=status.HTTP_303_SEE_OTHER)
        SessionManager(resources.env).set_session_cookie(response, resources.env.admin_username)
        return response

    return resources.templates.TemplateResponse(
        request=request,
        name="login.html",
        context={
            "page_title": "Вход — Bitget Spot Robot Detector",
            "next_url": safe_next,
            "username_value": username.strip(),
            "error_message": "Неверный логин или пароль. Проверьте данные из .env.",
        },
        status_code=status.HTTP_401_UNAUTHORIZED,
    )


@auth_router.post("/logout")
async def logout_submit(request: Request) -> RedirectResponse:
    """Завершает сессию администратора, очищает cookie и перенаправляет на `/login`."""
    resources = get_resources(request)
    response = RedirectResponse(url="/login", status_code=status.HTTP_303_SEE_OTHER)
    SessionManager(resources.env).clear_session_cookie(response)
    return response
