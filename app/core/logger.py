"""Централизованная настройка логирования через loguru и перехват stdlib logging."""

import inspect
import logging
import sys

from loguru import logger


class _InterceptHandler(logging.Handler):
    """Перенаправляет записи стандартного модуля logging в loguru."""

    def emit(self, record: logging.LogRecord) -> None:
        """Обрабатывает запись stdlib logging и передаёт её в loguru с сохранением стека.

        Args:
            record: Объект записи стандартного логгера Python.
        """
        level: str | int
        try:
            level = logger.level(record.levelname).name
        except ValueError:
            level = record.levelno

        # Определяем глубину стека, чтобы loguru показывал реальное место вызова, а не logging
        frame = inspect.currentframe()
        depth = 0
        while frame is not None:
            filename = frame.f_code.co_filename
            is_logging = filename == logging.__file__
            is_importlib = "importlib" in filename and "_bootstrap" in filename
            if depth > 0 and not (is_logging or is_importlib):
                break
            frame = frame.f_back
            depth += 1

        logger.opt(depth=depth, exception=record.exc_info).log(level, record.getMessage())


def setup_logging(level: str = "INFO", service_name: str = "app") -> None:
    """Инициализирует loguru и перехватывает вывод сторонних библиотек.

    Args:
        level: Минимальный уровень логирования (например, `INFO` или `DEBUG`).
        service_name: Имя сервиса для отображения в формате каждой строки лога.
    """
    normalized_level = level.strip().upper() or "INFO"

    # Сбрасываем дефолтный обработчик loguru и задаём единый читаемый формат вывода
    logger.remove()
    log_format = (
        "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
        "<level>{level: <8}</level> | "
        f"<cyan>{service_name}</cyan> | "
        "<dim>{name}:{function}:{line}</dim> - "
        "<level>{message}</level>"
    )
    logger.add(
        sys.stderr,
        level=normalized_level,
        format=log_format,
        backtrace=False,
        diagnose=False,
    )

    # Перехватываем логи uvicorn, sqlalchemy и alembic в единый поток loguru
    intercept_handler = _InterceptHandler()
    logging.basicConfig(handlers=[intercept_handler], level=0, force=True)

    for noisy_logger in ("uvicorn", "uvicorn.error", "uvicorn.access", "sqlalchemy.engine"):
        stdlib_logger = logging.getLogger(noisy_logger)
        stdlib_logger.handlers = [intercept_handler]
        stdlib_logger.propagate = False
