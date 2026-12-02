"""Batdongsan.com.vn — разбор страниц каталога.

ВНИМАНИЕ: сайт закрыт Cloudflare и отвечает 403 автоматическим клиентам, поэтому
источник выключен по умолчанию (BATDONGSAN_ENABLED=false). Обход защиты не делается:
на 403/429 скрапер уходит в паузу. Селекторы карточек взяты из вёрстки сайта, но
вживую не проверены — включать после того, как появится законный доступ
(партнёрский API или разрешение площадки), и сверить разбор на свежей странице.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator, Iterator
from urllib.parse import urljoin

from selectolax.lexbor import LexborHTMLParser as HTMLParser
from selectolax.lexbor import LexborNode as Node

from app.cities import CITIES
from app.schemas import RawListing
from app.scrapers.base import BaseScraper, SourceBlocked

BASE = "https://batdongsan.com.vn/"
CATEGORIES = ("cho-thue-can-ho-chung-cu", "cho-thue-nha-tro-phong-tro")


def _text(node: Node | None) -> str:
    return " ".join(node.text(separator=" ", strip=True, skip_empty=True).split()) if node else ""


def parse_listing_page(html: str, city: str) -> Iterator[RawListing]:
    tree = HTMLParser(html)
    for card in tree.css("div.js__card"):
        link = card.css_first("a.js__product-link-for-product-id") or card.css_first("a[href]")
        if not link:
            continue
        pid = link.attributes.get("data-product-id") or card.attributes.get("prid")
        href = link.attributes.get("href") or ""
        if not pid:
            m = re.search(r"-pr(\d+)", href)
            pid = m.group(1) if m else None
        if not pid:
            continue
        bedrooms_txt = _text(card.css_first(".re__card-config-bedroom"))
        rooms = re.search(r"\d+", bedrooms_txt)
        photos = []
        for img in card.css("img"):
            src = img.attributes.get("data-src") or img.attributes.get("src") or ""
            if src.startswith("http") and "avatar" not in src:
                photos.append(src)
        yield RawListing(
            source="batdongsan",
            source_id=str(pid),
            url=urljoin(BASE, href),
            city=city,
            title=_text(card.css_first(".js__card-title")),
            text=_text(card.css_first(".re__card-description")),
            price_raw=_text(card.css_first(".re__card-config-price")) or None,
            bedrooms=int(rooms.group()) if rooms else None,
            district=_text(card.css_first(".re__card-location")) or None,
            photos=photos[:6],
        )


class BatdongsanScraper(BaseScraper):
    source = "batdongsan"
    rate = 0.1
    burst = 1

    def __init__(self, ctx) -> None:
        super().__init__(ctx)
        self.interval = self.settings.batdongsan_interval

    async def fetch(self) -> AsyncIterator[RawListing]:
        for slug in self.settings.cities:
            city = CITIES[slug]
            for cat in CATEGORIES:
                for page in range(1, self.settings.batdongsan_pages + 1):
                    url = f"{BASE}{cat}-{city.bds_slug}" + (f"/p{page}" if page > 1 else "")
                    await self.throttle()
                    resp = await self.ctx.http.get(url)
                    self.check_blocked(resp)
                    resp.raise_for_status()
                    if "challenge-platform" in resp.text[:30000]:
                        raise SourceBlocked(f"проверка Cloudflare на {url}")
                    for item in parse_listing_page(resp.text, slug):
                        yield item
