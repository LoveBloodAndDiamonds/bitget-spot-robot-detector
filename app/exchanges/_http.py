"""Общий асинхронный HTTP-клиент с ретраями и обработкой rate-limit для REST API биржи."""

import asyncio
from typing import Any, Self

import aiohttp
from loguru import logger

from app.exchanges.models import ExchangeAPIError

_DEFAULT_TIMEOUT_SEC = 15.0
_DEFAULT_CONNECT_TIMEOUT_SEC = 5.0
_DEFAULT_MAX_RETRIES = 3


class _BaseRestClient:
    """Базовый асинхронный REST-клиент на `aiohttp` с ленивой сессией и ретраями."""

    def __init__(
        self,
        *,
        base_url: str,
        exchange_name: str,
        session: aiohttp.ClientSession | None = None,
        timeout_sec: float = _DEFAULT_TIMEOUT_SEC,
        max_retries: int = _DEFAULT_MAX_RETRIES,
    ) -> None:
        """Инициализирует базовый REST-клиент.

        Args:
            base_url: Базовый URL REST API биржи без завершающего слэша.
            exchange_name: Читаемое имя биржи для логов и сообщений об ошибках.
            session: Внешняя `aiohttp.ClientSession` (если не передана, создаётся внутри).
            timeout_sec: Общий таймаут HTTP-запроса в секундах.
            max_retries: Максимальное число попыток при сетевых сбоях, 429 и 5xx.
        """
        self._base_url = base_url.rstrip("/")
        self._exchange_name = exchange_name
        self._external_session = session is not None
        self._session = session
        self._timeout = aiohttp.ClientTimeout(
            total=timeout_sec,
            connect=min(_DEFAULT_CONNECT_TIMEOUT_SEC, timeout_sec),
        )
        self._max_retries = max(1, max_retries)

    async def __aenter__(self) -> Self:
        """Вход в асинхронный контекстный менеджер.

        Returns:
            Текущий экземпляр клиента.
        """
        self._ensure_session()
        return self

    async def __aexit__(self, *_: object) -> None:
        """Закрывает собственную HTTP-сессию при выходе из контекстного менеджера."""
        await self.close()

    async def close(self) -> None:
        """Закрывает внутреннюю `aiohttp.ClientSession`, если она создавалась этим клиентом."""
        if not self._external_session and self._session is not None and not self._session.closed:
            await self._session.close()
        if not self._external_session:
            self._session = None

    def _ensure_session(self) -> aiohttp.ClientSession:
        """Возвращает активную `aiohttp.ClientSession`, создавая её при необходимости.

        Returns:
            Экземпляр `aiohttp.ClientSession`.
        """
        if self._session is None or self._session.closed:
            headers = {"User-Agent": "bitget-spot-robot-detector/0.1"}
            self._session = aiohttp.ClientSession(timeout=self._timeout, headers=headers)
            self._external_session = False
        return self._session

    async def _get_json(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> Any:
        """Выполняет GET-запрос к API биржи с ретраями при 429/5xx и сетевых сбоях.

        Args:
            path: Относительный путь эндпоинта (например, `/api/v2/spot/public/symbols`).
            params: Query-параметры запроса.

        Returns:
            Распарсенный JSON-ответ (словарь или список).

        Raises:
            ExchangeAPIError: Если все попытки завершились ошибкой или получен 4xx-ответ.
        """
        url = f"{self._base_url}/{path.lstrip('/')}"
        session = self._ensure_session()
        last_error: Exception | None = None

        for attempt in range(1, self._max_retries + 1):
            try:
                async with session.get(url, params=params) as response:
                    status = response.status

                    if status == 200:
                        return await response.json(content_type=None)

                    body_preview = (await response.text())[:300]

                    # При превышении лимитов соблюдаем Retry-After или короткий backoff
                    if status == 429:
                        retry_after = _parse_retry_after(response.headers.get("Retry-After"))
                        delay = retry_after if retry_after is not None else float(attempt)
                        logger.warning(
                            "{exchange} REST 429 на {path} (попытка {attempt}/{total}), "
                            "ждём {delay:.1f}с: {body}",
                            exchange=self._exchange_name,
                            path=path,
                            attempt=attempt,
                            total=self._max_retries,
                            delay=delay,
                            body=body_preview,
                        )
                        if attempt < self._max_retries:
                            await asyncio.sleep(min(delay, 15.0))
                            continue
                        raise ExchangeAPIError(
                            f"{self._exchange_name} rate limit (429) on {path}: {body_preview}",
                            status_code=status,
                        )

                    # Временные серверные ошибки пробуем повторить
                    if status >= 500 or status == 408:
                        logger.warning(
                            "{exchange} REST HTTP {status} на {path} (попытка {attempt}/{total})",
                            exchange=self._exchange_name,
                            status=status,
                            path=path,
                            attempt=attempt,
                            total=self._max_retries,
                        )
                        if attempt < self._max_retries:
                            await asyncio.sleep(min(0.5 * (2 ** (attempt - 1)), 5.0))
                            continue
                        raise ExchangeAPIError(
                            f"{self._exchange_name} HTTP {status} on {path}: {body_preview}",
                            status_code=status,
                        )

                    # Клиентские ошибки (400/403/404 и т.д.) не ретраим
                    raise ExchangeAPIError(
                        f"{self._exchange_name} HTTP {status} on {path}: {body_preview}",
                        status_code=status,
                    )

            except ExchangeAPIError:
                raise
            except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
                last_error = exc
                logger.warning(
                    "{exchange} REST сетевая/парсинг ошибка на {path} "
                    "(попытка {attempt}/{total}): {err}",
                    exchange=self._exchange_name,
                    path=path,
                    attempt=attempt,
                    total=self._max_retries,
                    err=exc,
                )
                if attempt < self._max_retries:
                    await asyncio.sleep(min(0.5 * (2 ** (attempt - 1)), 5.0))
                    continue

        raise ExchangeAPIError(
            f"{self._exchange_name} REST failed on {path} after {self._max_retries} attempts: "
            f"{last_error}"
        )


def _parse_retry_after(header_value: str | None) -> float | None:
    """Извлекает число секунд ожидания из заголовка `Retry-After`.

    Args:
        header_value: Значение HTTP-заголовка `Retry-After` или `None`.

    Returns:
        Положительное число секунд или `None`, если заголовок отсутствует/некорректен.
    """
    if not header_value:
        return None
    try:
        parsed = float(header_value.strip())
        return max(0.5, parsed)
    except ValueError:
        return None
