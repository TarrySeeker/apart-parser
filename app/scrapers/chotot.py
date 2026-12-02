"""Chotot / Nhà Tốt — открытый JSON API gateway.chotot.com (тот же, что у их сайта)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

from app.cities import CITIES
from app.schemas import RawListing
from app.scrapers.base import BaseScraper

API = "https://gateway.chotot.com/v1/public/ad-listing"
# 1010 — căn hộ/chung cư, 1020 — nhà ở, 1050 — phòng trọ. st=u — «cho thuê» (сдаётся).
CATEGORIES = (1010, 1020, 1050)


def parse_ad(ad: dict[str, Any], city: str) -> RawListing | None:
    list_id = ad.get("list_id")
    if not list_id:
        return None
    price = ad.get("price")
    rooms = ad.get("rooms")
    list_time = ad.get("list_time")
    photos = [u for u in (ad.get("images") or [ad.get("image")]) if isinstance(u, str) and u.startswith("http")]
    oid = ad.get("account_oid")
    return RawListing(
        source="chotot",
        source_id=str(list_id),
        url=f"https://www.chotot.com/{list_id}.htm",  # редирект на карточку nhatot.com
        city=city,
        title=ad.get("subject") or "",
        text=ad.get("body") or "",
        price_raw=ad.get("price_string"),
        price_amount=float(price) if price else None,
        price_currency="VND" if price else None,
        bedrooms=int(rooms) if isinstance(rooms, int) and 0 <= rooms < 10 else None,
        area_m2=float(ad["size"]) if ad.get("size") else None,
        district=ad.get("area_name"),
        photos=photos[:6],
        seller_id=oid,
        seller_url=f"https://www.chotot.com/user/{oid}" if oid else None,
        posted_at=datetime.fromtimestamp(list_time / 1000, UTC) if list_time else None,
        extra={k: ad.get(k) for k in ("category", "ward_name", "street_name", "latitude", "longitude", "deposit")},
    )


class ChototScraper(BaseScraper):
    source = "chotot"
    rate = 0.5
    burst = 2

    def __init__(self, ctx) -> None:
        super().__init__(ctx)
        self.interval = self.settings.chotot_interval

    async def fetch(self) -> AsyncIterator[RawListing]:
        for slug in self.settings.cities:
            city = CITIES[slug]
            for cg in CATEGORIES:
                params: dict[str, Any] = {"cg": cg, "st": "u", "limit": 50, "region_v2": city.chotot_region}
                if city.chotot_area:
                    params["area_v2"] = city.chotot_area
                await self.throttle()
                resp = await self.ctx.http.get(API, params=params)
                self.check_blocked(resp)
                resp.raise_for_status()

                ckpt = f"{slug}:{cg}"
                last = int(await self.checkpoint_get(ckpt) or 0)
                newest = last
                for ad in resp.json().get("ads") or []:
                    lt = int(ad.get("list_time") or 0)
                    if lt <= last:
                        continue  # закреплённые и уже обработанные
                    newest = max(newest, lt)
                    if item := parse_ad(ad, slug):
                        yield item
                await self.checkpoint_set(ckpt, newest)
