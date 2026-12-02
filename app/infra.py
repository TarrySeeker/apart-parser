"""Общая инфраструктура: Redis, очереди (Redis Streams), токен-бакет, пульс сервисов."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import socket
import time
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import urlsplit

from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

log = logging.getLogger(__name__)

RAW_STREAM = "stream:raw"
PUSH_STREAM = "stream:push"
DEAD_STREAM = "stream:dead"


def make_redis(url: str) -> Redis:
    # Таймаут чтения больше блокировки XREADGROUP (5 с): в redis-py 8 умолчание — те же 5 с.
    return Redis.from_url(url, decode_responses=True, health_check_interval=30,
                          socket_timeout=30, socket_connect_timeout=5)


async def publish(redis: Redis, stream: str, payload: dict[str, Any], maxlen: int = 200_000) -> str:
    return await redis.xadd(stream, {"data": json.dumps(payload, ensure_ascii=False, default=str)},
                            maxlen=maxlen, approximate=True)


Handler = Callable[[dict[str, Any]], Awaitable[None]]


class StreamConsumer:
    """Читатель группы Redis Streams с подбором зависших сообщений и мёртвой очередью.

    Сообщение подтверждается (XACK) только после успешной обработки. Упавшее остаётся
    в PEL и через claim_idle_ms подбирается снова (XAUTOCLAIM) — в том числе после
    падения всего процесса. После max_deliveries попыток уходит в stream:dead.
    """

    def __init__(self, redis: Redis, stream: str, group: str, handler: Handler, *,
                 consumer: str | None = None, batch: int = 16, block_ms: int = 5000,
                 claim_idle_ms: int = 300_000, max_deliveries: int = 5, concurrency: int = 4) -> None:
        self.redis = redis
        self.stream = stream
        self.group = group
        self.handler = handler
        self.consumer = consumer or f"{socket.gethostname()}-{random.randrange(1 << 16):04x}"
        self.batch = batch
        self.block_ms = block_ms
        self.claim_idle_ms = claim_idle_ms
        self.max_deliveries = max_deliveries
        self._sem = asyncio.Semaphore(concurrency)

    async def ensure_group(self) -> None:
        try:
            await self.redis.xgroup_create(self.stream, self.group, id="0", mkstream=True)
        except ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

    async def run(self, stop: asyncio.Event) -> None:
        await self.ensure_group()
        last_claim = 0.0
        while not stop.is_set():
            claimed: list[tuple[str, dict[str, str]]] = []
            messages: list[tuple[str, dict[str, str]]] = []
            try:
                if time.monotonic() - last_claim > self.claim_idle_ms / 1000 / 2:
                    last_claim = time.monotonic()
                    res = await self.redis.xautoclaim(self.stream, self.group, self.consumer,
                                                      min_idle_time=self.claim_idle_ms, start_id="0-0",
                                                      count=self.batch)
                    claimed = [m for m in res[1] if m and m[1]]
                resp = await self.redis.xreadgroup(self.group, self.consumer, {self.stream: ">"},
                                                   count=self.batch, block=self.block_ms)
            except (RedisConnectionError, RedisTimeoutError):
                log.warning("Redis недоступен, повтор через 2 с", exc_info=True)
                await sleep_or_stop(stop, 2)
                continue
            for _stream, items in resp or []:
                messages.extend(items)
            jobs = [self._handle(mid, f, reclaimed=True) for mid, f in claimed]
            jobs += [self._handle(mid, f) for mid, f in messages]
            for res in await asyncio.gather(*jobs, return_exceptions=True):
                if isinstance(res, Exception):
                    log.error("сбой Redis при подтверждении сообщения %s: %r", self.stream, res)

    async def _times_delivered(self, msg_id: str) -> int:
        pending = await self.redis.xpending_range(self.stream, self.group, min=msg_id, max=msg_id, count=1)
        return pending[0]["times_delivered"] if pending else 0

    async def _bury(self, msg_id: str, fields: dict[str, str]) -> None:
        await self.redis.xadd(DEAD_STREAM, {"stream": self.stream, "id": msg_id, **fields},
                              maxlen=50_000, approximate=True)
        await self.redis.xack(self.stream, self.group, msg_id)

    async def _handle(self, msg_id: str, fields: dict[str, str], *, reclaimed: bool = False) -> None:
        async with self._sem:
            if reclaimed and await self._times_delivered(msg_id) > self.max_deliveries:
                # прошлые попытки роняли весь процесс (OOM, падение Pillow) и до except не доходили
                log.error("сообщение %s %s убивает обработчик — в мёртвую очередь", self.stream, msg_id)
                await self._bury(msg_id, fields)
                return
            try:
                await self.handler(json.loads(fields["data"]))
            except Exception:
                log.exception("ошибка обработки %s %s", self.stream, msg_id)
                if await self._times_delivered(msg_id) >= self.max_deliveries:
                    await self._bury(msg_id, fields)
                return
            await self.redis.xack(self.stream, self.group, msg_id)


# Токен-бакет: состояние в Redis, общее для всех процессов. Время — от самого Redis,
# чтобы расхождение часов между контейнерами не ломало расчёт.
_BUCKET_LUA = """
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1]) or capacity
local ts = tonumber(data[2]) or now
tokens = math.min(capacity, tokens + math.max(0, now - ts) / 1000 * rate)
local wait = 0
if tokens >= requested then
  tokens = tokens - requested
else
  wait = (requested - tokens) / rate
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate * 1000) + 60000)
return tostring(wait)
"""


class RateLimiter:
    def __init__(self, redis: Redis) -> None:
        self._script = redis.register_script(_BUCKET_LUA)

    async def try_acquire(self, name: str, rate: float, capacity: float, tokens: float = 1) -> float:
        """0 — токен получен; иначе сколько секунд подождать до следующей попытки."""
        return float(await self._script(keys=[f"rl:{name}"], args=[rate, capacity, tokens]))

    async def acquire(self, name: str, rate: float, capacity: float, tokens: float = 1) -> None:
        while (wait := await self.try_acquire(name, rate, capacity, tokens)) > 0:
            await asyncio.sleep(wait + random.uniform(0, 0.05))


def playwright_proxy(proxy: str | None) -> dict[str, str] | None:
    if not proxy:
        return None
    u = urlsplit(proxy)
    out = {"server": f"{u.scheme}://{u.hostname}:{u.port}"}
    if u.username:
        out["username"] = u.username
        out["password"] = u.password or ""
    return out


HEARTBEAT_TTL = 120


async def heartbeat(redis: Redis, service: str, stop: asyncio.Event, every: float = 20) -> None:
    key = f"hb:{service}:{socket.gethostname()}"
    while not stop.is_set():
        try:
            await redis.set(key, int(time.time()), ex=HEARTBEAT_TTL)
        except Exception:
            log.warning("не удалось записать пульс %s", key, exc_info=True)
        try:
            await asyncio.wait_for(stop.wait(), timeout=every)
        except TimeoutError:
            pass


async def sleep_or_stop(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass
