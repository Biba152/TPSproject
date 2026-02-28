# Тестовое задание: Telegram-бот для расчёта метрик по видео

Бот принимает вопрос на русском языке , преобразует его в SQL к PostgreSQL и возвращает пользователю одно число.


## Реализация

- PostgreSQL с двумя таблицами: `videos`, `video_snapshots`.
- Автоматическое создание схемы БД при старте.
- Автоматическая загрузка данных из `videos.json` при первом запуске.
- Telegram-бот на асинхронном стэке (`aiogram`).
- Асинхронные запросы к БД (`asyncpg`).
- Преобразование естественного языка в SQL через GigaChat (`gigachat`, модель `GigaChat-2-Max`).
- Валидация SQL перед выполнением (только безопасные `SELECT` по разрешённым таблицам).
- Один запрос к боту -> один числовой ответ.

## Стек

- Python 3.12
- aiogram 3
- asyncpg
- gigachat 
- PostgreSQL 16
- Docker + Docker Compose

## Структура проекта

- `приложение/бот.py` — основной backend (бот, NL2SQL, БД, импорт JSON).
- `videos.json` — входной файл с данными.
- `docker-compose.yml` — запуск БД и бота.
- `Dockerfile` — сборка контейнера бота.
- `.env_example` — шаблон переменных окружения.

## Схема данных

### Таблица `videos`

- `id` UUID PRIMARY KEY
- `creator_id` TEXT NOT NULL
- `video_created_at` TIMESTAMPTZ NOT NULL
- `views_count` BIGINT NOT NULL
- `likes_count` BIGINT NOT NULL
- `comments_count` BIGINT NOT NULL
- `reports_count` BIGINT NOT NULL
- `created_at` TIMESTAMPTZ NOT NULL
- `updated_at` TIMESTAMPTZ NOT NULL

### Таблица `video_snapshots`

- `id` TEXT PRIMARY KEY
- `video_id` UUID NOT NULL REFERENCES `videos(id)`
- `views_count` BIGINT NOT NULL
- `likes_count` BIGINT NOT NULL
- `comments_count` BIGINT NOT NULL
- `reports_count` BIGINT NOT NULL
- `delta_views_count` BIGINT NOT NULL
- `delta_likes_count` BIGINT NOT NULL
- `delta_comments_count` BIGINT NOT NULL
- `delta_reports_count` BIGINT NOT NULL
- `created_at` TIMESTAMPTZ NOT NULL
- `updated_at` TIMESTAMPTZ NOT NULL

## Как происходит преобразование текста в SQL

1. Пользователь отправляет вопрос на русском.
2. Бот отправляет вопрос в GigaChat вместе с описанием схемы и правилами построения SQL.
3. LLM возвращает SQL в JSON-формате.
4. SQL проходит валидацию:
- разрешены только `SELECT`/`WITH ... SELECT`;
- запрещены DDL/DML;
- разрешены только таблицы `videos`, `video_snapshots`;
- для вопросов про прирост метрик применяются проверки на использование `delta_*`.
5. SQL выполняется в PostgreSQL.
6. Пользователь получает одно число.

## Промпт для LLM

В приложении используется системный промпт с:
- полным описанием обеих таблиц и полей;
- правилами выбора таблиц для разных типов вопросов;
- требованиями к формату ответа (`{"sql":"..."}`);
- ограничениями безопасности;
- отдельными правилами для расчётов приростов через `SUM(delta_*)`.

Промпт находится в коде: `приложение/бот.py` (константа `SYSTEM_PROMPT`).

## Переменные окружения

Создайте `.env` на основе `.env_example`.

Обязательные:
- `BOT_TOKEN` — токен Telegram-бота
- `GIGACHAT_AUTH_KEY` — ключ авторизации GigaChat 

Основные:
- `LOG_LEVEL=INFO`
- `GIGACHAT_SCOPE=GIGACHAT_API_PERS`
- `GIGACHAT_MODEL=GigaChat-2-Max`
- `GIGACHAT_AUTH_URL=https://ngw.devices.sberbank.ru:9443/api/v2/oauth`
- `GIGACHAT_API_URL=https://gigachat.devices.sberbank.ru/api/v1`
- `GIGACHAT_VERIFY_SSL=true`
- `POSTGRES_HOST=db`
- `POSTGRES_PORT=5432`
- `POSTGRES_DB=wizard_stats`
- `POSTGRES_USER=wizard`
- `POSTGRES_PASSWORD=wizard`
- `JSON_PATH=/app/videos.json`

## Запуск 

```bash
docker compose up -d --build
```


## Логи и диагностика

Логи бота:

```bash
docker compose logs -f bot
```
