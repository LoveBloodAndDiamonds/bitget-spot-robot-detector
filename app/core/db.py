"""Настройка асинхронного подключения к PostgreSQL и базового класса моделей SQLAlchemy."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.core.env import EnvSettings, get_env_settings

# Единая конвенция именования ограничений гарантирует стабильные имена в Alembic-миграциях
_NAMING_CONVENTION: dict[str, str] = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    """Базовый декларативный класс для всех ORM-моделей PostgreSQL."""

    metadata = MetaData(naming_convention=_NAMING_CONVENTION)


def create_db_engine(database_url: str, *, echo: bool = False) -> AsyncEngine:
    """Создаёт асинхронный движок SQLAlchemy для PostgreSQL.

    Args:
        database_url: Строка подключения вида `postgresql+asyncpg://...`.
        echo: Выводить ли SQL-запросы в лог для отладки.

    Returns:
        Сконфигурированный экземпляр `AsyncEngine`.
    """
    return create_async_engine(
        database_url,
        echo=echo,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Создаёт фабрику асинхронных сессий поверх переданного движка.

    Args:
        engine: Асинхронный движок SQLAlchemy.

    Returns:
        Фабрика сессий `async_sessionmaker[AsyncSession]`.
    """
    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )


class DatabaseManager:
    """Управляет жизненным циклом асинхронного движка и сессий БД."""

    def __init__(self, database_url: str, *, echo: bool = False) -> None:
        """Инициализирует менеджер БД на основе строки подключения.

        Args:
            database_url: Строка подключения к PostgreSQL (`postgresql+asyncpg://...`).
            echo: Включать ли логирование SQL-запросов.
        """
        self._engine: AsyncEngine = create_db_engine(database_url, echo=echo)
        self._session_factory: async_sessionmaker[AsyncSession] = create_session_factory(
            self._engine
        )

    @classmethod
    def from_env(cls, env: EnvSettings | None = None, *, echo: bool = False) -> "DatabaseManager":
        """Создаёт менеджер БД из настроек окружения.

        Args:
            env: Явный объект `EnvSettings` или `None` для загрузки через `get_env_settings()`.
            echo: Включать ли логирование SQL-запросов.

        Returns:
            Инициализированный экземпляр `DatabaseManager`.
        """
        resolved_env = env or get_env_settings()
        return cls(resolved_env.async_database_url, echo=echo)

    @property
    def engine(self) -> AsyncEngine:
        """Возвращает базовый асинхронный движок SQLAlchemy.

        Returns:
            Экземпляр `AsyncEngine`.
        """
        return self._engine

    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession]:
        """Возвращает фабрику асинхронных сессий.

        Returns:
            Экземпляр `async_sessionmaker[AsyncSession]`.
        """
        return self._session_factory

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        """Открывает асинхронную сессию БД с автоматическим закрытием и откатом при ошибке.

        Yields:
            Активный экземпляр `AsyncSession`.
        """
        async with self._session_factory() as db_session:
            try:
                yield db_session
            except Exception:
                await db_session.rollback()
                raise

    async def dispose(self) -> None:
        """Корректно закрывает пул соединений с PostgreSQL."""
        await self._engine.dispose()
