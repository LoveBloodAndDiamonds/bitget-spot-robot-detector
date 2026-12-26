"""Загрузка и валидация переменных окружения приложения."""

from functools import lru_cache
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL

_VALID_LOG_LEVELS = frozenset({"TRACE", "DEBUG", "INFO", "SUCCESS", "WARNING", "ERROR", "CRITICAL"})


class EnvSettings(BaseSettings):
    """Настройки окружения, загружаемые из `.env` и системных переменных."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Параметры подключения к PostgreSQL
    postgres_host: str = Field(default="localhost", description="Хост сервера PostgreSQL.")
    postgres_port: int = Field(default=5432, ge=1, le=65535, description="Порт PostgreSQL.")
    postgres_db: str = Field(default="bitget_spot_robot_detector", description="Имя базы данных.")
    postgres_user: str = Field(default="bitget", description="Пользователь базы данных.")
    postgres_password: str = Field(default="bitget", description="Пароль базы данных.")
    database_url: str | None = Field(
        default=None,
        description="Явный URL подключения к БД (переопределяет POSTGRES_* при указании).",
    )

    # Параметры авторизации веб-интерфейса
    admin_username: str = Field(default="admin", min_length=1, description="Логин администратора.")
    admin_password: str = Field(default="admin", min_length=1, description="Пароль администратора.")
    secret_key: str = Field(
        default="dev-insecure-secret-key-change-in-production",
        min_length=16,
        description="Секретный ключ для подписи HTTP-only cookie-сессий.",
    )
    session_https_only: bool = Field(
        default=False,
        description="Устанавливать ли флаг Secure на cookie авторизации.",
    )

    # Параметры отображения и внешних ссылок
    public_base_url: str = Field(
        default="",
        description="Публичный URL веб-интерфейса для ссылок в Telegram.",
    )
    display_tz: str = Field(
        default="Europe/Moscow",
        description="IANA-имя часового пояса для форматирования времени.",
    )
    log_level: str = Field(default="INFO", description="Минимальный уровень логирования.")

    # Опциональные API-ключи Bitget Spot для автоторговли (имеют приоритет над БД)
    bitget_api_key: str = Field(
        default="",
        description="API Key Bitget Spot (Live или Demo Trading).",
    )
    bitget_api_secret: str = Field(
        default="",
        description="API Secret Bitget Spot (никогда не выводится в HTML и логи).",
    )
    bitget_api_passphrase: str = Field(
        default="",
        description="API Passphrase Bitget Spot (никогда не выводится в HTML и логи).",
    )

    @field_validator("display_tz")
    @classmethod
    def _validate_display_tz(cls, value: str) -> str:
        """Проверяет, что указанный часовой пояс существует в базе IANA.

        Args:
            value: Строковое имя часового пояса.

        Returns:
            Проверенное имя часового пояса.

        Raises:
            ValueError: Если часовой пояс не найден.
        """
        cleaned = value.strip()
        try:
            ZoneInfo(cleaned)
        except ZoneInfoNotFoundError as exc:
            raise ValueError(f"Неизвестный часовой пояс DISPLAY_TZ: {cleaned!r}") from exc
        return cleaned

    @field_validator("log_level")
    @classmethod
    def _validate_log_level(cls, value: str) -> str:
        """Нормализует и проверяет уровень логирования.

        Args:
            value: Уровень логирования в произвольном регистре.

        Returns:
            Уровень логирования в верхнем регистре.

        Raises:
            ValueError: Если уровень не поддерживается loguru.
        """
        normalized = value.strip().upper()
        if normalized not in _VALID_LOG_LEVELS:
            allowed = ", ".join(sorted(_VALID_LOG_LEVELS))
            raise ValueError(f"Недопустимый LOG_LEVEL={value!r}. Допустимо: {allowed}")
        return normalized

    @property
    def async_database_url(self) -> str:
        """Возвращает строку подключения SQLAlchemy с драйвером asyncpg.

        Returns:
            Строка подключения вида `postgresql+asyncpg://...`.
        """
        if self.database_url:
            raw_url = self.database_url.strip()
            # Приводим стандартную схему postgresql:// к асинхронному драйверу asyncpg
            if raw_url.startswith("postgresql://"):
                return raw_url.replace("postgresql://", "postgresql+asyncpg://", 1)
            if raw_url.startswith("postgres://"):
                return raw_url.replace("postgres://", "postgresql+asyncpg://", 1)
            return raw_url

        url = URL.create(
            drivername="postgresql+asyncpg",
            username=self.postgres_user,
            password=self.postgres_password,
            host=self.postgres_host,
            port=self.postgres_port,
            database=self.postgres_db,
        )
        return url.render_as_string(hide_password=False)

    @property
    def normalized_public_base_url(self) -> str:
        """Возвращает публичный URL веб-интерфейса без завершающего слэша.

        Returns:
            Нормализованный URL или пустую строку, если он не задан.
        """
        return self.public_base_url.strip().rstrip("/")


@lru_cache(maxsize=1)
def get_env_settings() -> EnvSettings:
    """Возвращает кэшированный экземпляр настроек окружения.

    Returns:
        Экземпляр `EnvSettings`.
    """
    return EnvSettings()
