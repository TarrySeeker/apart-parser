from __future__ import annotations

import asyncio
import json
import logging
import random
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import ClassVar

import httpx
from redis.asyncio import Redis

from app.config import Settings
from app.infra import RAW_STREAM, RateLimiter, publish, sleep_or_stop
from app.schemas import RawListing

SEEN_TTL = 30 * 86400

# Атомарный максимум: обработчики Telethon идут параллельно и не должны откатывать точку
_CKPT_MAX = """
local cur = tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '0')
if tonumber(ARGV[2]) > cur then redis.call('HSET', KEYS[1], ARGV[1], ARGV[2]) end
return 1
"""


class SourceBlocked(Exception):
    """Источник ответил 403/429, капчей или стеной входа. Не обходим — делаем паузу."""

    def __init__(self, message: str, retry_after: float = 3600) -> None:
        super().__init__(message)
        self.retry_after = retry_after


@dataclass
class ScraperContext:
    settings: Settings
    redis: Redis
    limiter: RateLimiter
    http: httpx.AsyncClient


def make_http(settings: Settings) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        headers={"User-Agent": settings.user_agent, "Accept-Language": "vi,en;q=0.8,ru;q=0.6"},
        proxy=settings.proxy or None,
        timeout=httpx.Timeout(30, connect=10),
        follow_redirects=True,
    )


class BaseScraper(ABC):
    """Общий каркас всех источников.

    Подкласс реализует fetch() — асинхронный генератор RawListing. Каркас отсекает уже
    виденные объявления (ключ seen:* в Redis), кладёт новые в stream:raw, держит
    контрольные точки, ограничивает частоту запросов и повторяет цикл с паузами.
    """

    source: ClassVar[str]
    interval: float = 300
    rate: float = 0.5  # запросов в секунду на источник (общий бакет для всех процессов)
    burst: float = 2
    dry_run: bool = False  # пробный проход: не двигать контрольные точки

    def __init__(self, ctx: ScraperContext) -> None:
        self.ctx = ctx
        self.settings = ctx.settings
        self.redis = ctx.redis
        self.log = logging.getLogger(f"scraper.{self.source}")

    @abstractmethod
    def fetch(self) -> AsyncIterator[RawListing]: ...

    async def run_once(self) -> int:
        published = 0
        async for item in self.fetch():
            if await self.publish(item):
                published += 1
        return published

    async def run_forever(self, stop: asyncio.Event) -> None:
        backoff = 0.0
        while not stop.is_set():
            try:
                n = await self.run_once()
                self.log.info("новых объявлений: %d", n)
                backoff = 0
                delay = self.interval * random.uniform(0.85, 1.15)
            except SourceBlocked as e:
                self.log.warning("источник закрыл доступ: %s — пауза %.0f мин", e, e.retry_after / 60)
                delay = e.retry_after
            except Exception:
                backoff = min(max(backoff * 2, 60), 3600)
                self.log.exception("сбой цикла, повтор через %.0f с", backoff)
                delay = backoff
            await sleep_or_stop(stop, delay)

    def _seen_key(self, source_id: str) -> str:
        return f"seen:{self.source}:{source_id}"

    async def is_seen(self, source_id: str) -> bool:
        return bool(await self.redis.exists(self._seen_key(source_id)))

    async def publish(self, item: RawListing) -> bool:
        """Сначала поток, потом ключ seen: гибель процесса между ними даст повтор (его
        отсечёт уникальность в БД), а не потерю объявления на 30 дней."""
        key = self._seen_key(item.source_id)
        if await self.redis.exists(key):
            return False
        await publish(self.redis, RAW_STREAM, item.model_dump(mode="json"))
        await self.redis.set(key, 1, ex=SEEN_TTL)
        return True

    async def throttle(self) -> None:
        await self.ctx.limiter.acquire(f"src:{self.source}", self.rate, self.burst)

    async def pause(self, lo: float, hi: float) -> None:
        await asyncio.sleep(random.uniform(lo, hi))

    async def checkpoint_get(self, key: str) -> str | None:
        return await self.redis.hget(f"ckpt:{self.source}", key)

    async def checkpoint_max(self, key: str, value: int) -> None:
        if self.dry_run:
            return
        await self.redis.eval(_CKPT_MAX, 1, f"ckpt:{self.source}", key, value)

    async def checkpoint_set(self, key: str, value: str | int) -> None:
        if self.dry_run:
            return
        await self.redis.hset(f"ckpt:{self.source}", key, str(value))

    @staticmethod
    def check_blocked(resp: httpx.Response) -> None:
        if resp.status_code in (401, 403, 429, 503):
            retry = resp.headers.get("Retry-After", "")
            raise SourceBlocked(f"HTTP {resp.status_code} {resp.url}",
                                retry_after=max(float(retry), 60) if retry.isdigit() else 3600)

    @staticmethod
    def dumps(item: RawListing) -> str:
        return json.dumps(item.model_dump(mode="json"), ensure_ascii=False, indent=2)
