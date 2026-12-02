import asyncio
import time

from app.infra import DEAD_STREAM, RateLimiter, StreamConsumer, publish


async def test_token_bucket(redis):
    rl = RateLimiter(redis)
    assert await rl.try_acquire("t", rate=10, capacity=2) == 0
    assert await rl.try_acquire("t", rate=10, capacity=2) == 0
    wait = await rl.try_acquire("t", rate=10, capacity=2)
    assert 0 < wait <= 0.11
    start = time.monotonic()
    await rl.acquire("t", rate=10, capacity=2)
    assert time.monotonic() - start >= 0.05


async def test_stream_retry_then_dead_letter(redis):
    calls: list[int] = []

    async def handler(payload):
        calls.append(payload["n"])
        if payload["n"] == 2:
            raise RuntimeError("всегда падает")

    stop = asyncio.Event()
    consumer = StreamConsumer(redis, "stream:test", "g", handler, block_ms=100, claim_idle_ms=50, max_deliveries=3)
    for n in (1, 2):
        await publish(redis, "stream:test", {"n": n})
    task = asyncio.create_task(consumer.run(stop))
    for _ in range(100):
        await asyncio.sleep(0.05)
        if await redis.xlen(DEAD_STREAM):
            break
    stop.set()
    await task

    assert calls.count(1) == 1  # успешное подтверждено с первого раза
    assert calls.count(2) == 3  # упавшее повторено max_deliveries раз
    assert await redis.xlen(DEAD_STREAM) == 1
    pending = await redis.xpending("stream:test", "g")
    assert pending["pending"] == 0
