# Телеграм-бот для метрик видео

Проект принимает вопросы на русском языке и возвращает одно число по данным из PostgreSQL.

## Что изменено по структуре

- Весь код объединен в один основной скрипт: `приложение/бот.py`.
- Папка `app` удалена.
- Папка `sql` удалена, схема БД встроена в код.
- Запуск в Docker идет через модуль `приложение.бот`.

## Стек

- Python 3.12
- aiogram
- asyncpg
- gigachat (официальная библиотека)
- PostgreSQL 16
- Docker Compose

## Логика работы

1. Бот получает текстовый вопрос в Telegram.
2. Через GigaChat строится SQL.
3. SQL валидируется (только безопасный SELECT по разрешенным таблицам).
4. SQL выполняется в PostgreSQL.
5. Пользователю отправляется одно число.

## Переменные окружения

Обязательные:

- `BOT_TOKEN`
- `GIGACHAT_AUTH_KEY`

Остальные:

- `LOG_LEVEL` (`DEBUG`, `INFO`, `WARNING`, `ERROR`)
- `GIGACHAT_SCOPE`
- `GIGACHAT_MODEL`
- `GIGACHAT_AUTH_URL`
- `GIGACHAT_API_URL`
- `GIGACHAT_VERIFY_SSL`
- `GIGACHAT_TIMEOUT`
- `GIGACHAT_MAX_RETRIES`
- `GIGACHAT_RETRY_BACKOFF_FACTOR`
- `GIGACHAT_CA_BUNDLE_FILE`
- `POSTGRES_HOST`
- `POSTGRES_PORT`
- `POSTGRES_DB`
- `POSTGRES_USER`
- `POSTGRES_PASSWORD`
- `JSON_PATH`

Пример значений есть в `.env_example`.

## Запуск

```bash
docker compose up --build
```

## Логи

```bash
docker compose logs -f bot
```

Для подробной диагностики:

```bash
LOG_LEVEL=DEBUG docker compose up --build
```

## Текущая структура

- `приложение/бот.py` — весь backend
- `videos.json` — исходные данные
- `Dockerfile`, `docker-compose.yml` — запуск контейнеров
