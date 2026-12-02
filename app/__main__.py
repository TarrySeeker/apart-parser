"""python -m app <команда>

  bot | worker | listener | scheduler | web   — сервисы
  healthcheck <сервис>                        — проверка для docker
  scrape <chotot|batdongsan|facebook> [--publish] — один проход источника, вывод в консоль
  tg-login                                    — получить StringSession для TG_SESSIONS
  fb-import-cookies <cookies.json>            — сессия Facebook из выгрузки куки браузера
"""

from __future__ import annotations

import argparse
import asyncio
import json
import signal
import sys
from pathlib import Path

from app.config import get_settings
from app.logs import setup_logging


def _run_service(name: str) -> None:
    from app import services

    settings = get_settings()
    setup_logging(settings.log_level)
    runner = getattr(services, f"run_{name}")

    async def main() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        await runner(settings, stop)

    asyncio.run(main())


async def _scrape(source: str, publish: bool) -> None:
    from app.infra import RateLimiter, make_redis
    from app.scrapers.base import ScraperContext, make_http
    from app.services import enabled_scrapers

    settings = get_settings().model_copy(update={
        "chotot_enabled": source == "chotot", "batdongsan_enabled": source == "batdongsan",
        "fb_enabled": source == "facebook"})
    redis = make_redis(settings.redis_url)
    async with make_http(settings) as http:
        [scraper] = enabled_scrapers(settings, ScraperContext(settings, redis, RateLimiter(redis), http))
        if publish:
            print("опубликовано:", await scraper.run_once())
        else:
            scraper.dry_run = True
            n = 0
            async for item in scraper.fetch():
                n += 1
                print(scraper.dumps(item) if n <= 3 else f"{item.source_id}  {item.price_raw}  {item.title[:70]}")
            print("всего:", n)
    await redis.aclose()


async def _tg_login() -> None:
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    s = get_settings()
    api_id = s.tg_api_id or int(input("TG_API_ID: "))
    api_hash = s.tg_api_hash or input("TG_API_HASH: ")
    async with TelegramClient(StringSession(), api_id, api_hash) as client:
        me = await client.get_me()
        print(f"\nВошли как {me.first_name} (@{me.username}). Строка для TG_SESSIONS:\n")
        print(client.session.save())


def _fb_import(path: str) -> None:
    """Куки из расширения браузера (Cookie-Editor и подобные, формат JSON) → storage_state Playwright."""
    same_site = {"no_restriction": "None", "unspecified": "Lax", "lax": "Lax", "strict": "Strict", "none": "None"}
    cookies = []
    for c in json.loads(Path(path).read_text()):
        cookies.append({
            "name": c["name"], "value": c["value"], "domain": c["domain"], "path": c.get("path", "/"),
            "expires": float(c.get("expirationDate") or c.get("expires") or -1),
            "httpOnly": bool(c.get("httpOnly")), "secure": bool(c.get("secure", True)),
            "sameSite": same_site.get(str(c.get("sameSite", "lax")).lower(), "Lax"),
        })
    target = get_settings().fb_state_file
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps({"cookies": cookies, "origins": []}))
    target.chmod(0o600)
    print(f"сохранено {len(cookies)} куки в {target}")


def main() -> None:
    p = argparse.ArgumentParser(prog="python -m app", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("bot", "worker", "listener", "scheduler", "web"):
        sub.add_parser(name)
    hc = sub.add_parser("healthcheck")
    hc.add_argument("service", choices=("bot", "worker", "listener", "scheduler", "web"))
    sc = sub.add_parser("scrape")
    sc.add_argument("source", choices=("chotot", "batdongsan", "facebook"))
    sc.add_argument("--publish", action="store_true", help="положить найденное в очередь, а не только вывести")
    sub.add_parser("tg-login")
    fb = sub.add_parser("fb-import-cookies")
    fb.add_argument("path")
    args = p.parse_args()

    if args.cmd in ("bot", "worker", "listener", "scheduler", "web"):
        _run_service(args.cmd)
    elif args.cmd == "healthcheck":
        from app.services import healthcheck

        sys.exit(asyncio.run(healthcheck(get_settings(), args.service)))
    elif args.cmd == "scrape":
        setup_logging(get_settings().log_level)
        asyncio.run(_scrape(args.source, args.publish))
    elif args.cmd == "tg-login":
        asyncio.run(_tg_login())
    elif args.cmd == "fb-import-cookies":
        _fb_import(args.path)


if __name__ == "__main__":
    main()
