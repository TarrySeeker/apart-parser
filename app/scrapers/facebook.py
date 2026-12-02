"""Facebook Marketplace, раздел «Аренда жилья» — через обычный браузер Playwright.

Работает от сессии одного аккаунта владельца (data/fb_state.json, см. `python -m app
fb-import-cookies`). Объявления берутся из данных, которые страница получает сама:
JSON в разметке и ответы /api/graphql/ при прокрутке; запасной путь — ссылки карточек.

Выключен по умолчанию (FB_ENABLED=false). Автоматический сбор противоречит правилам
Facebook, риск блокировки аккаунта на владельце. Никакой маскировки браузера здесь
нет: при стене входа или проверке аккаунта источник встаёт на паузу FB_PAUSE_H часов.
Вживую не проверялся.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncIterator
from typing import Any

from app.cities import CITIES
from app.infra import playwright_proxy
from app.schemas import RawListing
from app.scrapers.base import BaseScraper, SourceBlocked

_ITEM_RE = re.compile(r"/marketplace/item/(\d+)")
PAUSE_KEY = "fb:paused"


def walk_listings(obj: Any, out: dict[str, dict[str, Any]]) -> None:
    """Собрать узлы объявлений из произвольного JSON страницы."""
    if isinstance(obj, dict):
        if "marketplace_listing_title" in obj and obj.get("id"):
            key = str(obj["id"])
            # один и тот же узел приходит то урезанным, то полным — оставляем полный
            if key not in out or _filled(obj) > _filled(out[key]):
                out[key] = obj
        for v in obj.values():
            walk_listings(v, out)
    elif isinstance(obj, list):
        for v in obj:
            walk_listings(v, out)


def _filled(node: dict[str, Any]) -> int:
    return sum(v not in (None, "", [], {}) for v in node.values())


def _get(d: Any, *path: str) -> Any:
    for p in path:
        if not isinstance(d, dict):
            return None
        d = d.get(p)
    return d


def node_to_raw(node: dict[str, Any], city: str) -> RawListing:
    lid = str(node["id"])
    subtitles = " · ".join(
        s.get("subtitle", "") for s in node.get("custom_sub_titles_with_rendering_flags") or [] if isinstance(s, dict))
    photo = _get(node, "primary_listing_photo", "image", "uri") or _get(node, "primary_listing_photo", "photo", "image", "uri")
    seller = node.get("marketplace_listing_seller") or {}
    return RawListing(
        source="facebook",
        source_id=lid,
        url=f"https://www.facebook.com/marketplace/item/{lid}/",
        city=city,
        title=node.get("marketplace_listing_title") or "",
        text="\n".join(filter(None, [subtitles, _get(node, "redacted_description", "text") or ""])),
        price_raw=_get(node, "listing_price", "formatted_amount"),
        district=_get(node, "location", "reverse_geocode", "city"),
        photos=[photo] if photo else [],
        seller_id=str(seller["id"]) if seller.get("id") else None,
        seller_url=f"https://www.facebook.com/{seller['id']}" if seller.get("id") else None,
    )


class FacebookScraper(BaseScraper):
    source = "facebook"
    rate = 1 / 60
    burst = 1

    def __init__(self, ctx) -> None:
        super().__init__(ctx)
        self.interval = self.settings.facebook_interval

    async def fetch(self) -> AsyncIterator[RawListing]:
        from playwright.async_api import async_playwright

        state = self.settings.fb_state_file
        if not state.exists():
            raise SourceBlocked(f"нет сессии аккаунта {state}", retry_after=self.settings.fb_pause_h * 3600)
        if await self.redis.exists(PAUSE_KEY):
            raise SourceBlocked("пауза после проверки аккаунта", retry_after=await self.redis.ttl(PAUSE_KEY))

        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=self.settings.fb_headless,
                                               proxy=playwright_proxy(self.settings.proxy))
            try:
                context = await browser.new_context(storage_state=str(state), locale="ru-RU",
                                                    timezone_id="Asia/Ho_Chi_Minh")
                await context.grant_permissions(["geolocation"], origin="https://www.facebook.com")
                for slug in self.settings.cities:
                    for item in await self._scan_city(context, slug):
                        yield item
                    await self.pause(10, 30)
                await context.storage_state(path=str(state))  # обновлённые куки — на следующий запуск
            finally:
                await browser.close()

    async def _scan_city(self, context, slug: str) -> list[RawListing]:
        city = CITIES[slug]
        await context.set_geolocation({"latitude": city.lat, "longitude": city.lon})
        page = await context.new_page()
        nodes: dict[str, dict[str, Any]] = {}
        pending: list[asyncio.Task] = []

        async def on_response(resp) -> None:
            if "/api/graphql" not in resp.url:
                return
            try:
                body = await resp.text()
            except Exception:
                return
            for line in body.splitlines():
                try:
                    walk_listings(json.loads(line), nodes)
                except ValueError:
                    continue

        page.on("response", lambda r: pending.append(asyncio.ensure_future(on_response(r))))
        try:
            await self.throttle()
            url = self.settings.fb_marketplace_url.format(lat=city.lat, lon=city.lon, radius=self.settings.fb_radius_km)
            await page.goto(url, wait_until="domcontentloaded", timeout=60_000)
            if any(s in page.url for s in ("/login", "/checkpoint")):
                await self.redis.set(PAUSE_KEY, 1, ex=self.settings.fb_pause_h * 3600)
                raise SourceBlocked(f"стена входа: {page.url}", retry_after=self.settings.fb_pause_h * 3600)
            await page.wait_for_timeout(3000)
            for script in await page.locator('script[type="application/json"]').all_text_contents():
                try:
                    walk_listings(json.loads(script), nodes)
                except ValueError:
                    continue
            for _ in range(self.settings.fb_scrolls):
                await page.mouse.wheel(0, 2000)
                await self.pause(3, 6)
            await asyncio.gather(*pending, return_exceptions=True)

            items = [node_to_raw(n, slug) for n in nodes.values()]
            if not items:  # разметка поменялась — берём хотя бы ссылки карточек
                for a in await page.locator('a[href*="/marketplace/item/"]').all():
                    href = await a.get_attribute("href") or ""
                    m = _ITEM_RE.search(href)
                    if not m:
                        continue
                    lines = [s for s in (await a.inner_text()).splitlines() if s.strip()]
                    img = await a.locator("img").first.get_attribute("src") if await a.locator("img").count() else None
                    items.append(RawListing(
                        source="facebook", source_id=m.group(1), city=slug,
                        url=f"https://www.facebook.com/marketplace/item/{m.group(1)}/",
                        price_raw=lines[0] if lines else None, title=lines[1] if len(lines) > 1 else "",
                        district=lines[2] if len(lines) > 2 else None, photos=[img] if img else []))
            self.log.info("%s: карточек %d", slug, len(items))
            return items
        finally:
            await page.close()
