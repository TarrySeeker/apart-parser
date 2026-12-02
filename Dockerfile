# Один образ на все сервисы. Браузер нужен только scheduler (Facebook), но держать
# один образ проще, чем синхронизировать два. Тег образа = версия playwright в requirements.lock.
FROM mcr.microsoft.com/playwright/python:v1.64.1-noble

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY requirements.lock .
RUN pip install --break-system-packages -r requirements.lock

COPY pyproject.toml alembic.ini ./
COPY alembic ./alembic
COPY app ./app
RUN pip install --break-system-packages --no-deps . \
 && mkdir -p /app/data/media /app/data/fb && chown -R pwuser:pwuser /app/data

USER pwuser
CMD ["python", "-m", "app", "web"]
