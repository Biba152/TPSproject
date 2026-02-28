from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from time import perf_counter
from typing import Iterable, Sequence

import asyncpg
from aiogram import Bot, Dispatcher
from aiogram.filters import CommandStart
from aiogram.types import Message
from dotenv import load_dotenv
from gigachat import GigaChat
from gigachat.models import Chat, Messages, MessagesRole

DB_SCHEMA = """
CREATE TABLE IF NOT EXISTS videos (
    id UUID PRIMARY KEY,
    creator_id TEXT NOT NULL,
    video_created_at TIMESTAMPTZ NOT NULL,
    views_count BIGINT NOT NULL,
    likes_count BIGINT NOT NULL,
    comments_count BIGINT NOT NULL,
    reports_count BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS video_snapshots (
    id TEXT PRIMARY KEY,
    video_id UUID NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
    views_count BIGINT NOT NULL,
    likes_count BIGINT NOT NULL,
    comments_count BIGINT NOT NULL,
    reports_count BIGINT NOT NULL,
    delta_views_count BIGINT NOT NULL,
    delta_likes_count BIGINT NOT NULL,
    delta_comments_count BIGINT NOT NULL,
    delta_reports_count BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_videos_creator_id ON videos(creator_id);
CREATE INDEX IF NOT EXISTS idx_videos_created_at ON videos(video_created_at);
CREATE INDEX IF NOT EXISTS idx_videos_views_count ON videos(views_count);

CREATE INDEX IF NOT EXISTS idx_snapshots_video_id ON video_snapshots(video_id);
CREATE INDEX IF NOT EXISTS idx_snapshots_created_at ON video_snapshots(created_at);
CREATE INDEX IF NOT EXISTS idx_snapshots_delta_views ON video_snapshots(delta_views_count);
""".strip()

SYSTEM_PROMPT = """
Ты строишь SQL для PostgreSQL по вопросу на русском языке.
Отвечай строго JSON-объектом вида {"sql":"..."}.
Никакого markdown и пояснений.

Схема:
1) Таблица videos
- id UUID
- creator_id TEXT
- video_created_at TIMESTAMPTZ
- views_count BIGINT
- likes_count BIGINT
- comments_count BIGINT
- reports_count BIGINT
- created_at TIMESTAMPTZ
- updated_at TIMESTAMPTZ

2) Таблица video_snapshots
- id TEXT
- video_id UUID
- views_count BIGINT
- likes_count BIGINT
- comments_count BIGINT
- reports_count BIGINT
- delta_views_count BIGINT
- delta_likes_count BIGINT
- delta_comments_count BIGINT
- delta_reports_count BIGINT
- created_at TIMESTAMPTZ
- updated_at TIMESTAMPTZ

Правила:
- Только SELECT или WITH ... SELECT.
- Результат: одно число в одном столбце с алиасом value.
- Количества роликов считать из videos.
- Приросты считать через SUM(delta_*) из video_snapshots.
- Для разных видео с новыми X: COUNT(DISTINCT video_id) и delta_* > 0.
- Пороговые запросы по "за всё время" считать по финальным полям videos.
- Дата: created_at::date = DATE 'YYYY-MM-DD' или video_created_at::date.
- Диапазон дат включительно: BETWEEN DATE 'YYYY-MM-DD' AND DATE 'YYYY-MM-DD'.
- Для SUM используй COALESCE(SUM(...), 0).
- Запрещены INSERT/UPDATE/DELETE/DDL.
""".strip()

logger = logging.getLogger(__name__)


def get_env(name: str, default: str | None = None, required: bool = False) -> str:
    value = os.getenv(name, default)
    if required and (value is None or value == ""):
        raise RuntimeError(f"Environment variable {name} is required")
    return value or ""


def get_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def resolve_log_level(value: str) -> int:
    normalized = (value or "INFO").strip().upper()
    if normalized == "DEBUG":
        return logging.DEBUG
    if normalized == "WARNING":
        return logging.WARNING
    if normalized == "ERROR":
        return logging.ERROR
    if normalized == "CRITICAL":
        return logging.CRITICAL
    return logging.INFO


@dataclass(frozen=True, slots=True)
class Settings:
    log_level: str
    bot_token: str
    gigachat_auth_key: str
    gigachat_scope: str
    gigachat_model: str
    gigachat_auth_url: str
    gigachat_api_url: str
    gigachat_verify_ssl: bool
    gigachat_timeout: float
    gigachat_max_retries: int
    gigachat_retry_backoff_factor: float
    gigachat_ca_bundle_file: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    json_path: str

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}@"
            f"{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


class Database:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None

    async def connect(self, retries: int = 30, delay_seconds: float = 2.0) -> None:
        last_error: Exception | None = None
        for attempt in range(1, retries + 1):
            try:
                logger.info("Подключение к PostgreSQL попытка=%d/%d", attempt, retries)
                self._pool = await asyncpg.create_pool(
                    dsn=self._dsn,
                    min_size=1,
                    max_size=10,
                    server_settings={"timezone": "UTC"},
                )
                logger.info("Пул PostgreSQL создан")
                return
            except Exception as exc:
                last_error = exc
                logger.warning("Ошибка подключения к PostgreSQL попытка=%d ошибка=%s", attempt, exc)
                await asyncio.sleep(delay_seconds)
        raise RuntimeError(f"Cannot connect to PostgreSQL: {last_error}")

    async def close(self) -> None:
        if self._pool is not None:
            logger.info("Закрытие пула PostgreSQL")
            await self._pool.close()
            self._pool = None

    async def apply_schema(self) -> None:
        pool = self.require_pool()
        statements = [statement.strip() for statement in DB_SCHEMA.split(";") if statement.strip()]
        logger.info("Применение схемы БД statements=%d", len(statements))
        async with pool.acquire() as conn:
            for statement in statements:
                await conn.execute(statement)
        logger.info("Схема БД применена")

    async def is_data_loaded(self) -> bool:
        pool = self.require_pool()
        async with pool.acquire() as conn:
            exists = await conn.fetchval("SELECT EXISTS (SELECT 1 FROM videos)")
        return bool(exists)

    async def load_from_json_if_needed(self, json_path: str, batch_size: int = 5000) -> bool:
        if await self.is_data_loaded():
            logger.info("Данные уже загружены, импорт пропущен")
            return False

        logger.info("Загрузка данных из JSON path=%s", json_path)
        payload = json.loads(Path(json_path).read_text(encoding="utf-8"))
        videos: list[dict] = payload.get("videos", [])
        videos_rows: list[tuple] = []
        snapshots_rows: list[tuple] = []

        for video in videos:
            videos_rows.append(
                (
                    video["id"],
                    video["creator_id"],
                    datetime.fromisoformat(video["video_created_at"]),
                    int(video["views_count"]),
                    int(video["likes_count"]),
                    int(video["comments_count"]),
                    int(video["reports_count"]),
                    datetime.fromisoformat(video["created_at"]),
                    datetime.fromisoformat(video["updated_at"]),
                )
            )
            for snapshot in video.get("snapshots", []):
                snapshots_rows.append(
                    (
                        snapshot["id"],
                        snapshot["video_id"],
                        int(snapshot["views_count"]),
                        int(snapshot["likes_count"]),
                        int(snapshot["comments_count"]),
                        int(snapshot["reports_count"]),
                        int(snapshot["delta_views_count"]),
                        int(snapshot["delta_likes_count"]),
                        int(snapshot["delta_comments_count"]),
                        int(snapshot["delta_reports_count"]),
                        datetime.fromisoformat(snapshot["created_at"]),
                        datetime.fromisoformat(snapshot["updated_at"]),
                    )
                )

        pool = self.require_pool()
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(
                    """
                    INSERT INTO videos (
                        id, creator_id, video_created_at, views_count, likes_count,
                        comments_count, reports_count, created_at, updated_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                    ON CONFLICT (id) DO UPDATE SET
                        creator_id = EXCLUDED.creator_id,
                        video_created_at = EXCLUDED.video_created_at,
                        views_count = EXCLUDED.views_count,
                        likes_count = EXCLUDED.likes_count,
                        comments_count = EXCLUDED.comments_count,
                        reports_count = EXCLUDED.reports_count,
                        created_at = EXCLUDED.created_at,
                        updated_at = EXCLUDED.updated_at
                    """,
                    videos_rows,
                )

                for chunk in chunks(snapshots_rows, batch_size):
                    await conn.executemany(
                        """
                        INSERT INTO video_snapshots (
                            id, video_id, views_count, likes_count, comments_count,
                            reports_count, delta_views_count, delta_likes_count,
                            delta_comments_count, delta_reports_count, created_at, updated_at
                        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
                        ON CONFLICT (id) DO UPDATE SET
                            video_id = EXCLUDED.video_id,
                            views_count = EXCLUDED.views_count,
                            likes_count = EXCLUDED.likes_count,
                            comments_count = EXCLUDED.comments_count,
                            reports_count = EXCLUDED.reports_count,
                            delta_views_count = EXCLUDED.delta_views_count,
                            delta_likes_count = EXCLUDED.delta_likes_count,
                            delta_comments_count = EXCLUDED.delta_comments_count,
                            delta_reports_count = EXCLUDED.delta_reports_count,
                            created_at = EXCLUDED.created_at,
                            updated_at = EXCLUDED.updated_at
                        """,
                        chunk,
                    )

        logger.info("Импорт завершен videos=%d snapshots=%d", len(videos_rows), len(snapshots_rows))
        return True

    async def fetch_single_number(self, sql: str) -> int:
        logger.info("Выполнение SQL: %s", sql)
        pool = self.require_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(sql)

        if not rows:
            logger.info("SQL не вернул строк, ответ=0")
            return 0
        if len(rows) != 1:
            raise RuntimeError("Query must return exactly one row")
        values = list(rows[0].values())
        if len(values) != 1:
            raise RuntimeError("Query must return exactly one column")

        value = values[0]
        if value is None:
            logger.info("SQL вернул NULL, ответ=0")
            return 0
        if isinstance(value, bool):
            result = int(value)
            logger.info("Результат SQL=%d", result)
            return result
        if isinstance(value, Decimal):
            result = int(value.to_integral_value()) if value == value.to_integral_value() else int(value)
            logger.info("Результат SQL=%d", result)
            return result
        if isinstance(value, float):
            result = int(value)
            logger.info("Результат SQL=%d", result)
            return result
        if isinstance(value, (int, str)):
            result = int(value)
            logger.info("Результат SQL=%d", result)
            return result
        raise RuntimeError("Query result is not numeric")

    def require_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("Database pool is not initialized")
        return self._pool


class GigaChatClient:
    def __init__(
        self,
        auth_key: str,
        scope: str,
        auth_url: str,
        api_url: str,
        model_name: str,
        verify_ssl: bool,
        timeout: float,
        max_retries: int,
        retry_backoff_factor: float,
        ca_bundle_file: str,
    ) -> None:
        kwargs: dict[str, object] = {
            "credentials": auth_key,
            "scope": scope,
            "auth_url": auth_url,
            "base_url": api_url,
            "model": model_name,
            "verify_ssl_certs": verify_ssl,
            "timeout": timeout,
            "max_retries": max_retries,
            "retry_backoff_factor": retry_backoff_factor,
        }
        if ca_bundle_file:
            kwargs["ca_bundle_file"] = ca_bundle_file

        logger.info(
            "Инициализация GigaChat model=%s auth_url=%s api_url=%s verify_ssl=%s timeout=%s retries=%s",
            model_name,
            auth_url,
            api_url,
            verify_ssl,
            timeout,
            max_retries,
        )
        self._client = GigaChat(**kwargs)

    async def close(self) -> None:
        logger.info("Закрытие клиента GigaChat")
        await self._client.aclose()

    async def chat(self, messages: list[dict[str, str]], temperature: float = 0.0, max_tokens: int = 700) -> str:
        logger.info("Запрос к GigaChat messages=%d max_tokens=%d temperature=%s", len(messages), max_tokens, temperature)
        payload = Chat(
            messages=[to_message(message) for message in messages],
            temperature=temperature,
            max_tokens=max_tokens,
            stream=False,
        )
        try:
            response = await self._client.achat(payload)
        except Exception:
            logger.exception("Ошибка запроса к GigaChat")
            raise

        if not response.choices:
            raise RuntimeError("GigaChat returned no choices")
        content = response.choices[0].message.content or ""
        if not content.strip():
            raise RuntimeError("GigaChat returned empty content")
        logger.debug("Ответ GigaChat: %s", shorten(content, 300))
        return content


class NL2SQLService:
    def __init__(self, gigachat: GigaChatClient) -> None:
        self._gigachat = gigachat

    async def question_to_sql(self, question: str) -> str:
        last_error = ""
        for attempt in range(1, 4):
            logger.info("NL2SQL attempt=%d question=%r", attempt, question)
            user_content = f"Question in Russian: {question}"
            if last_error:
                user_content = f"{user_content}\nFix SQL according to validation error: {last_error}"
                logger.warning("NL2SQL retry reason=%s", last_error)

            answer = await self._gigachat.chat(
                messages=[
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {"role": "user", "content": user_content},
                ],
                temperature=0.0,
                max_tokens=800,
            )

            try:
                sql = extract_sql(answer)
                validate_sql(sql)
                logger.info("NL2SQL success attempt=%d sql=%s", attempt, sql)
                return sql
            except Exception as exc:
                last_error = str(exc)
                logger.warning("NL2SQL validation error attempt=%d reason=%s", attempt, last_error)

        raise RuntimeError(f"Cannot build SQL for question: {last_error}")


def extract_sql(answer: str) -> str:
    stripped = answer.strip()
    if stripped.lower().startswith("select") or stripped.lower().startswith("with"):
        return trim_sql(stripped)

    match = re.search(r"\{[\s\S]*\}", stripped)
    if not match:
        raise RuntimeError("GigaChat response does not contain JSON")

    payload = json.loads(match.group(0))
    sql = payload.get("sql")
    if not isinstance(sql, str) or not sql.strip():
        raise RuntimeError("JSON response has no sql field")
    return trim_sql(sql)


def trim_sql(sql: str) -> str:
    compact = sql.strip()
    if compact.endswith(";"):
        compact = compact[:-1].strip()
    return compact


def validate_sql(sql: str) -> None:
    lowered = sql.lower()
    if not (lowered.startswith("select") or lowered.startswith("with")):
        raise RuntimeError("Only SELECT queries are allowed")
    if ";" in sql:
        raise RuntimeError("Multiple statements are forbidden")

    forbidden = ["insert", "update", "delete", "drop", "alter", "create", "truncate", "grant", "revoke", "copy"]
    for token in forbidden:
        if re.search(rf"\b{token}\b", lowered):
            raise RuntimeError(f"Forbidden keyword: {token}")

    table_refs = re.findall(r"\b(?:from|join)\s+([a-z_][a-z0-9_]*)", lowered)
    if not table_refs:
        raise RuntimeError("Query must reference a table")
    for table_name in table_refs:
        if table_name not in {"videos", "video_snapshots"}:
            raise RuntimeError(f"Table is not allowed: {table_name}")


def to_message(message: dict[str, str]) -> Messages:
    role = (message.get("role") or "user").strip().lower()
    content = message.get("content", "")
    if role == "system":
        mapped_role = MessagesRole.SYSTEM
    elif role == "assistant":
        mapped_role = MessagesRole.ASSISTANT
    else:
        mapped_role = MessagesRole.USER
    return Messages(role=mapped_role, content=content)


def shorten(text: str, max_len: int) -> str:
    cleaned = text.replace("\n", "\\n")
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[:max_len] + "...(truncated)"


def chunks(items: Sequence[tuple], size: int) -> Iterable[Sequence[tuple]]:
    for index in range(0, len(items), size):
        yield items[index : index + size]


def load_settings() -> Settings:
    load_dotenv(dotenv_path=Path(".env"), override=False)
    return Settings(
        log_level=get_env("LOG_LEVEL", default="INFO"),
        bot_token=get_env("BOT_TOKEN", required=True),
        gigachat_auth_key=get_env("GIGACHAT_AUTH_KEY", required=True),
        gigachat_scope=get_env("GIGACHAT_SCOPE", default="GIGACHAT_API_PERS"),
        gigachat_model=get_env("GIGACHAT_MODEL", default="GigaChat-2-Max"),
        gigachat_auth_url=get_env("GIGACHAT_AUTH_URL", default="https://ngw.devices.sberbank.ru:9443/api/v2/oauth"),
        gigachat_api_url=get_env("GIGACHAT_API_URL", default="https://gigachat.devices.sberbank.ru/api/v1"),
        gigachat_verify_ssl=get_bool("GIGACHAT_VERIFY_SSL", default=False),
        gigachat_timeout=float(get_env("GIGACHAT_TIMEOUT", default="30")),
        gigachat_max_retries=int(get_env("GIGACHAT_MAX_RETRIES", default="4")),
        gigachat_retry_backoff_factor=float(get_env("GIGACHAT_RETRY_BACKOFF_FACTOR", default="0.5")),
        gigachat_ca_bundle_file=get_env("GIGACHAT_CA_BUNDLE_FILE", default=""),
        postgres_host=get_env("POSTGRES_HOST", default="db"),
        postgres_port=int(get_env("POSTGRES_PORT", default="5432")),
        postgres_db=get_env("POSTGRES_DB", default="wizard_stats"),
        postgres_user=get_env("POSTGRES_USER", default="wizard"),
        postgres_password=get_env("POSTGRES_PASSWORD", default="wizard"),
        json_path=get_env("JSON_PATH", default="/app/videos.json"),
    )


def build_dispatcher(nl2sql: NL2SQLService, db: Database) -> Dispatcher:
    dispatcher = Dispatcher()

    @dispatcher.message(CommandStart())
    async def start_handler(message: Message) -> None:
        user_id = message.from_user.id if message.from_user else None
        chat_id = message.chat.id if message.chat else None
        logger.info("Команда /start user_id=%s chat_id=%s", user_id, chat_id)
        await message.answer("Отправьте вопрос по статистике на русском языке. В ответ придет одно число.")

    @dispatcher.message()
    async def stats_handler(message: Message) -> None:
        started_at = perf_counter()
        user_id = message.from_user.id if message.from_user else None
        chat_id = message.chat.id if message.chat else None
        text = (message.text or "").strip()
        logger.info("Входящий вопрос user_id=%s chat_id=%s text=%r", user_id, chat_id, text)

        if not text:
            await message.answer("0")
            logger.warning("Пустой вопрос user_id=%s chat_id=%s", user_id, chat_id)
            return

        try:
            sql = await nl2sql.question_to_sql(text)
            logger.info("SQL построен user_id=%s sql=%s", user_id, sql)
            value = await db.fetch_single_number(sql)
            await message.answer(str(value))
            logger.info(
                "Ответ отправлен user_id=%s value=%s elapsed_ms=%d",
                user_id,
                value,
                int((perf_counter() - started_at) * 1000),
            )
        except Exception:
            logger.exception(
                "Ошибка обработки user_id=%s chat_id=%s elapsed_ms=%d question=%r",
                user_id,
                chat_id,
                int((perf_counter() - started_at) * 1000),
                text,
            )
            await message.answer("0")

    return dispatcher


async def run() -> None:
    settings = load_settings()
    logging.basicConfig(level=resolve_log_level(settings.log_level), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logger.info("Запуск сервиса")

    db = Database(settings.postgres_dsn)
    gigachat = GigaChatClient(
        auth_key=settings.gigachat_auth_key,
        scope=settings.gigachat_scope,
        auth_url=settings.gigachat_auth_url,
        api_url=settings.gigachat_api_url,
        model_name=settings.gigachat_model,
        verify_ssl=settings.gigachat_verify_ssl,
        timeout=settings.gigachat_timeout,
        max_retries=settings.gigachat_max_retries,
        retry_backoff_factor=settings.gigachat_retry_backoff_factor,
        ca_bundle_file=settings.gigachat_ca_bundle_file,
    )

    await db.connect()
    await db.apply_schema()
    await db.load_from_json_if_needed(settings.json_path)

    bot = Bot(token=settings.bot_token)
    dispatcher = build_dispatcher(NL2SQLService(gigachat), db)

    try:
        logger.info("Запуск polling Telegram")
        await dispatcher.start_polling(bot)
    finally:
        logger.info("Остановка сервиса")
        await gigachat.close()
        await bot.session.close()
        await db.close()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
