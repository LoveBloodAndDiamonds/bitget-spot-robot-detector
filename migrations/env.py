"""Асинхронная конфигурация среды выполнения миграций Alembic."""

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

# Импортируем все ORM-модели, чтобы Base.metadata содержал полную схему
import app.db.models  # noqa: F401
from app.core.db import Base
from app.core.env import get_env_settings

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def _get_database_url() -> str:
    """Возвращает URL подключения к PostgreSQL из настроек окружения.

    Returns:
        Асинхронная строка подключения `postgresql+asyncpg://...`.
    """
    return get_env_settings().async_database_url


def run_migrations_offline() -> None:
    """Запускает миграции в offline-режиме (генерация SQL без подключения к БД)."""
    url = _get_database_url()
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
        compare_server_default=True,
    )

    with context.begin_transaction():
        context.run_migrations()


def _do_run_migrations(connection: Connection) -> None:
    """Выполняет миграции в рамках синхронного адаптера поверх async-соединения.

    Args:
        connection: Соединение SQLAlchemy.
    """
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
        compare_server_default=True,
    )

    with context.begin_transaction():
        context.run_migrations()


async def _run_async_migrations() -> None:
    """Создаёт async-движок, применяет миграции и корректно закрывает пул."""
    configuration = config.get_section(config.config_ini_section, {})
    configuration["sqlalchemy.url"] = _get_database_url()

    connectable = async_engine_from_config(
        configuration,
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    async with connectable.connect() as connection:
        await connection.run_sync(_do_run_migrations)

    await connectable.dispose()


def run_migrations_online() -> None:
    """Запускает миграции в online-режиме через asyncio."""
    asyncio.run(_run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
