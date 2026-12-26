"""Точка входа FastAPI-приложения веб-интерфейса Bitget Spot Robot Detector."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from loguru import logger
from sqlalchemy import text

from app.core.db import DatabaseManager
from app.core.env import EnvSettings, get_env_settings
from app.core.logger import setup_logging
from app.exchanges.bitget_rest import BitgetSpotRestClient
from app.web.auth import AuthRedirectError, auth_router
from app.web.deps import STATIC_DIR, WebResources, create_templates, get_resources
from app.web.routes_diagnostics import diagnostics_router
from app.web.routes_feed import feed_router
from app.web.routes_settings import settings_router
from app.web.routes_signals import signals_router
from app.web.routes_trading import trading_router


def create_app(
    *,
    env: EnvSettings | None = None,
    db: DatabaseManager | None = None,
    bitget_rest: BitgetSpotRestClient | None = None,
) -> FastAPI:
    """Создаёт и конфигурирует экземпляр FastAPI-приложения.

    Поддерживает явную передачу зависимостей для изолированного тестирования.
    """
    resolved_env = env or get_env_settings()
    setup_logging(resolved_env.log_level)

    owns_db = db is None
    owns_bitget = bitget_rest is None

    db_manager = db or DatabaseManager.from_env(resolved_env)
    bitget_client = bitget_rest or BitgetSpotRestClient()
    templates = create_templates(resolved_env)

    @asynccontextmanager
    async def _lifespan(fastapi_app: FastAPI) -> AsyncIterator[None]:
        """Управляет жизненным циклом ресурсов приложения при старте и остановке."""
        fastapi_app.state.resources = WebResources(
            env=resolved_env,
            db=db_manager,
            bitget_rest=bitget_client,
            templates=templates,
        )
        logger.info(
            "Веб-интерфейс Bitget Spot Robot Detector запущен (TZ={})",
            resolved_env.display_tz,
        )
        try:
            yield
        finally:
            if owns_bitget:
                await bitget_client.close()
            if owns_db:
                await db_manager.dispose()
            logger.info("Веб-интерфейс Bitget Spot Robot Detector остановлен.")

    fastapi_app = FastAPI(
        title="Bitget Spot Robot Detector",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=_lifespan,
    )

    fastapi_app.state.resources = WebResources(
        env=resolved_env,
        db=db_manager,
        bitget_rest=bitget_client,
        templates=templates,
    )

    fastapi_app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @fastapi_app.exception_handler(AuthRedirectError)
    async def _handle_auth_redirect(request: Request, exc: AuthRedirectError) -> RedirectResponse:
        """Перенаправляет неавторизованный HTML- или HTMX-запрос на страницу входа."""
        response = RedirectResponse(url=exc.redirect_url, status_code=status.HTTP_303_SEE_OTHER)
        if request.headers.get("HX-Request") == "true":
            response.headers["HX-Redirect"] = exc.redirect_url
        return response

    @fastapi_app.get("/healthz", response_class=JSONResponse, tags=["system"])
    async def healthcheck(request: Request) -> JSONResponse:
        """Публичный healthcheck-эндпоинт для Docker Compose и балансировщиков."""
        resources = get_resources(request)
        try:
            async with resources.db.session() as session:
                await session.execute(text("SELECT 1"))
        except Exception as exc:
            logger.warning("Healthcheck не прошёл проверку PostgreSQL: {}", exc)
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"status": "degraded", "database": "error"},
            )

        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"status": "ok", "database": "ok"},
        )

    fastapi_app.include_router(auth_router)
    fastapi_app.include_router(feed_router)
    fastapi_app.include_router(signals_router)
    fastapi_app.include_router(trading_router)
    fastapi_app.include_router(settings_router)
    fastapi_app.include_router(diagnostics_router)

    return fastapi_app


app = create_app()
