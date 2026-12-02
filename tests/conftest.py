"""Тесты ходят в настоящие Postgres и Redis из scripts/dev-services.sh:
база apart_test и Redis db 15. Если их нет — интеграционные тесты пропускаются."""

from __future__ import annotations

import os

import pytest
from sqlalchemy import text

from app.config import Settings
from app.db import Base, make_engine, make_sessionmaker
from app.infra import make_redis

TEST_DB = os.environ.get("TEST_DATABASE_URL", "postgresql+asyncpg://apart:apart@localhost:5433/apart_test")
TEST_REDIS = os.environ.get("TEST_REDIS_URL", "redis://localhost:6380/15")


@pytest.fixture(scope="session")
def settings() -> Settings:
    return Settings(_env_file=None, database_url=TEST_DB, redis_url=TEST_REDIS, usd_vnd=25000, usd_rub=80,
                    llm_api_key="", trial_days=3, sub_days=30, sub_price_stars=250)


@pytest.fixture
async def redis(settings):
    r = make_redis(settings.redis_url)
    try:
        await r.ping()
    except Exception:
        pytest.skip("Redis недоступен — запустите scripts/dev-services.sh start")
    await r.flushdb()
    yield r
    await r.flushdb()
    await r.aclose()


@pytest.fixture(scope="session")
async def engine(settings):
    eng = make_engine(settings.database_url)
    try:
        async with eng.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
            await conn.run_sync(Base.metadata.create_all)
    except Exception:
        pytest.skip("Postgres недоступен — запустите scripts/dev-services.sh start")
    yield eng
    await eng.dispose()


@pytest.fixture
async def sessionmaker(engine):
    async with engine.begin() as conn:
        await conn.execute(text("truncate deliveries, payments, filters, listings, users restart identity cascade"))
    return make_sessionmaker(engine)
