FROM python:3.13-slim
WORKDIR /app

# [+] пакеты для сборки asyncpg/httptools/uvloop
RUN apt-get update && apt-get install -y --no-install-recommends \
      gcc g++ libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# код
COPY app_server ./app_server

# неблокирующий пользователь (опционально)
RUN useradd -m appuser
USER appuser

ENV PYTHONUNBUFFERED=1 \
    LOG_LEVEL=INFO \
    MAX_N=9223372036854775807 \
    DATABASE_URL=sqlite+aiosqlite:////data/numbers.db

EXPOSE 8000
# точки монтирования для БД
VOLUME ["/data"]

CMD ["uvicorn", "app_server.main:app", "--host", "0.0.0.0", "--port", "8000"]