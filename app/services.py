"""Долгоживущие сервисы: bot, worker, listener, scheduler, web. Каждый пишет пульс в Redis."""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import AsyncExitStack

from aiohttp import web
from sqlalchemy import text

from app.config import Settings
from app.db import make_engine, make_sessionmaker
from app.infra import (
    HEARTBEAT_TTL, PUSH_STREAM, RAW_STREAM, RateLimiter, StreamConsumer, heartbeat, make_redis, publish,
    sleep_or_stop,
)
from app.scrapers.base import ScraperContext, make_http

log = logging.getLogger(__name__)
SERVICES = ("bot", "worker", "listener", "scheduler", "web")


async def run_worker(settings: Settings, stop: asyncio.Event) -> None:
    from app.pipeline.processor import Processor

    async with AsyncExitStack() as stack:
        redis = make_redis(settings.redis_url)
        stack.push_async_callback(redis.aclose)
        engine = make_engine(settings.database_url)
        stack.push_async_callback(engine.dispose)
        http = await stack.enter_async_context(make_http(settings))
        processor = Processor(settings, redis, make_sessionmaker(engine), http, RateLimiter(redis))
        consumer = StreamConsumer(redis, RAW_STREAM, "workers", processor.handle, concurrency=4)
        await asyncio.gather(consumer.run(stop), heartbeat(redis, "worker", stop))


async def run_bot(settings: Settings, stop: asyncio.Event) -> None:
    from aiogram import Bot, Dispatcher
    from aiogram.client.default import DefaultBotProperties
    from aiogram.enums import ParseMode
    from aiogram.fsm.storage.redis import RedisStorage
    from aiogram.types import BotCommand

    from app.bot.handlers import router
    from app.bot.notifier import Notifier

    if not settings.bot_token:
        raise SystemExit("BOT_TOKEN не задан")
    redis = make_redis(settings.redis_url)
    engine = make_engine(settings.database_url)
    sessionmaker = make_sessionmaker(engine)
    bot = Bot(settings.bot_token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    storage = RedisStorage.from_url(settings.redis_url)
    # Апдейты одного пользователя — по очереди: двойное нажатие кнопки не создаст два фильтра
    dp = Dispatcher(storage=storage, events_isolation=storage.create_isolation(), settings=settings,
                    sessionmaker=sessionmaker, redis=redis)
    dp.include_router(router)

    async def stop_polling() -> None:
        await stop.wait()
        while True:  # сигнал мог прийти раньше, чем polling запустился
            try:
                await dp.stop_polling()
                return
            except RuntimeError:
                await asyncio.sleep(0.5)

    try:
        await bot.set_my_commands([
            BotCommand(command="new", description="Новый фильтр"),
            BotCommand(command="filters", description="Мои фильтры"),
            BotCommand(command="subscribe", description="Подписка"),
            BotCommand(command="help", description="Помощь"),
            BotCommand(command="paysupport", description="Вопросы по оплате"),
            BotCommand(command="terms", description="Условия"),
        ])
        notifier = Notifier(bot, sessionmaker, RateLimiter(redis))
        consumer = StreamConsumer(redis, PUSH_STREAM, "notifier", notifier.handle, concurrency=8)
        await asyncio.gather(
            dp.start_polling(bot, handle_signals=False, allowed_updates=dp.resolve_used_update_types()),
            consumer.run(stop), heartbeat(redis, "bot", stop), stop_polling())
    finally:
        await bot.session.close()
        await storage.close()
        await redis.aclose()
        await engine.dispose()


async def run_listener(settings: Settings, stop: asyncio.Event) -> None:
    from app.scrapers.telegram import TelegramListener

    redis = make_redis(settings.redis_url)
    async with make_http(settings) as http:
        listener = TelegramListener(ScraperContext(settings, redis, RateLimiter(redis), http))
        try:
            await asyncio.gather(listener.run_forever(stop), heartbeat(redis, "listener", stop))
        finally:
            await redis.aclose()


def enabled_scrapers(settings: Settings, ctx: ScraperContext) -> list:
    from app.scrapers.batdongsan import BatdongsanScraper
    from app.scrapers.chotot import ChototScraper
    from app.scrapers.facebook import FacebookScraper

    out = []
    if settings.chotot_enabled:
        out.append(ChototScraper(ctx))
    if settings.batdongsan_enabled:
        out.append(BatdongsanScraper(ctx))
    if settings.fb_enabled:
        out.append(FacebookScraper(ctx))
    return out


async def housekeeping(settings: Settings, redis, sessionmaker, stop: asyncio.Event) -> None:
    from app.bot.notifier import remind_expiring

    while not stop.is_set():
        try:
            cutoff = time.time() - settings.media_ttl_days * 86400
            removed = 0
            for p in settings.media_dir.rglob("*"):
                if p.is_file() and p.stat().st_mtime < cutoff:
                    p.unlink(missing_ok=True)
                    removed += 1
            if removed:
                log.info("удалено старых фото: %d", removed)
            await remind_expiring(sessionmaker, send=lambda user_id, msg: publish(
                redis, PUSH_STREAM, {"type": "text", "user_id": user_id, "text": msg}))
        except Exception:
            log.exception("сбой обслуживания")
        await sleep_or_stop(stop, 3600)


async def run_scheduler(settings: Settings, stop: asyncio.Event) -> None:
    redis = make_redis(settings.redis_url)
    engine = make_engine(settings.database_url)
    async with make_http(settings) as http:
        ctx = ScraperContext(settings, redis, RateLimiter(redis), http)
        scrapers = enabled_scrapers(settings, ctx)
        log.info("источники: %s", ", ".join(s.source for s in scrapers) or "нет")
        try:
            await asyncio.gather(*(s.run_forever(stop) for s in scrapers),
                                 housekeeping(settings, redis, make_sessionmaker(engine), stop),
                                 heartbeat(redis, "scheduler", stop))
        finally:
            await redis.aclose()
            await engine.dispose()


async def service_status(redis) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    now = int(time.time())
    for key in await redis.keys("hb:*"):
        _, service, host = key.split(":", 2)
        ts = int(await redis.get(key) or 0)
        out.setdefault(service, []).append({"host": host, "age_s": now - ts})
    return out


async def run_web(settings: Settings, stop: asyncio.Event) -> None:
    redis = make_redis(settings.redis_url)
    engine = make_engine(settings.database_url)

    async def live(_req: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def health(_req: web.Request) -> web.Response:
        checks: dict[str, object] = {}
        try:
            async with engine.connect() as conn:
                await conn.execute(text("select 1"))
            checks["postgres"] = "ok"
        except Exception as e:
            checks["postgres"] = f"error: {e.__class__.__name__}"
        try:
            await redis.ping()
            checks["redis"] = "ok"
            checks["services"] = await service_status(redis)
            checks["queues"] = {s: await redis.xlen(s) for s in (RAW_STREAM, PUSH_STREAM, "stream:dead")}
        except Exception as e:
            checks["redis"] = f"error: {e.__class__.__name__}"
        ok = checks.get("postgres") == "ok" and checks.get("redis") == "ok"
        return web.json_response(checks, status=200 if ok else 503)

    app = web.Application()
    app.router.add_get("/health/live", live)
    app.router.add_get("/health", health)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, settings.web_host, settings.web_port).start()
    log.info("web: http://%s:%d/health", settings.web_host, settings.web_port)
    try:
        await asyncio.gather(heartbeat(redis, "web", stop), stop.wait())
    finally:
        await runner.cleanup()
        await redis.aclose()
        await engine.dispose()


async def healthcheck(settings: Settings, service: str) -> int:
    """Для HEALTHCHECK в docker: 0 — сервис на этом хосте писал пульс недавно."""
    import socket

    if service == "web":
        import urllib.request

        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{settings.web_port}/health/live", timeout=5) as r:
                return 0 if r.status == 200 else 1
        except Exception:
            return 1
    redis = make_redis(settings.redis_url)
    try:
        ts = await redis.get(f"hb:{service}:{socket.gethostname()}")
    finally:
        await redis.aclose()
    return 0 if ts and time.time() - int(ts) < HEARTBEAT_TTL else 1
