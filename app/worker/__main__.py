"""Точка входа фонового процесса воркера (`python -m app.worker`)."""

import asyncio
import contextlib
import signal

from loguru import logger

from app.core.env import get_env_settings
from app.core.logger import setup_logging
from app.worker.runner import ScreenerWorker


async def _run_worker() -> None:
    """Инициализирует окружение, подписывается на SIGINT/SIGTERM и запускает воркер."""
    env = get_env_settings()
    setup_logging(env.log_level)

    worker = ScreenerWorker(env=env)
    loop = asyncio.get_running_loop()

    # Регистрируем обработчики сигналов ОС для корректного graceful shutdown в Docker и локально
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, worker.request_stop)

    try:
        await worker.run()
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.remove_signal_handler(sig)


def main() -> None:
    """Синхронная точка входа процесса `python -m app.worker`."""
    try:
        asyncio.run(_run_worker())
    except KeyboardInterrupt:
        logger.info("Воркер остановлен по KeyboardInterrupt.")


if __name__ == "__main__":
    main()
