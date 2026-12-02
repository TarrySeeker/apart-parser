"""Обработчик очереди stream:raw: нормализация → дубли → запись в БД → подбор подписчиков → stream:push.

Каждый шаг повторяем без вреда: сообщение очереди может прийти второй раз после
падения воркера. Объявление вставляется один раз (уникальность source+source_id),
статус new→dispatched/duplicate говорит, докуда дошли; доставка одному пользователю —
одна строка deliveries (уникальность user_id+listing_id).
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from redis.asyncio import Redis
from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.db import Delivery, Listing, SearchFilter, User
from app.infra import PUSH_STREAM, RateLimiter, publish
from app.pipeline.dedup import BandIndex, phash_bytes, simhash, to_signed, to_unsigned
from app.pipeline.llm import llm_extract
from app.pipeline.normalize import MAX_USD, MIN_USD, Normalized, normalize, to_usd
from app.schemas import RawListing

log = logging.getLogger(__name__)

TEXT_THRESHOLD = 7  # подобрано на объявлениях Chotot: правки текста ≤7 бит, разные объявления ≥12
IMAGE_THRESHOLD = 4
FRESH_FOR = timedelta(hours=24)  # старше — сохраняем, но подписчикам не шлём
MAX_IMAGE_BYTES = 6 * 1024 * 1024


class Processor:
    def __init__(self, settings: Settings, redis: Redis, sessionmaker: async_sessionmaker[AsyncSession],
                 http: httpx.AsyncClient, limiter: RateLimiter) -> None:
        self.settings = settings
        self.redis = redis
        self.sessionmaker = sessionmaker
        self.http = http
        self.limiter = limiter
        self.text_index = BandIndex(redis, "text", TEXT_THRESHOLD)
        self.image_index = BandIndex(redis, "image", IMAGE_THRESHOLD)

    async def handle(self, payload: dict[str, Any]) -> None:
        raw = RawListing.model_validate(payload)
        norm = normalize(raw, self.settings)
        if not norm.is_offer:
            return
        if raw.source in ("telegram", "facebook") and (norm.city is None or norm.price_usd is None):
            await self._enrich_with_llm(raw, norm)
            if not norm.is_offer:
                return

        listing_id, status = await self._upsert(raw, norm)
        if status != "new":
            return

        async with self.sessionmaker() as session:
            listing = await session.get(Listing, listing_id)
            assert listing is not None
            # «Найти и добавить в индекс» — под общей блокировкой: иначе один пост из трёх
            # чатов, пришедший разом на разные воркеры, не увидит сам себя и уйдёт трижды.
            async with self.redis.lock("lock:dedup", timeout=30, blocking_timeout=60):
                dup_of = await self._find_duplicate(session, listing)
                if listing.simhash is not None:
                    await self.text_index.add(listing.id, to_unsigned(listing.simhash))
                if listing.phash is not None:
                    await self.image_index.add(listing.id, to_unsigned(listing.phash))
                if dup_of:
                    listing.status = "duplicate"
                    listing.duplicate_of_id = dup_of
                    await session.commit()
            if dup_of:
                log.info("дубль %s/%s → #%d", raw.source, raw.source_id, dup_of)
                return

        await self.dispatch(listing)

    async def _enrich_with_llm(self, raw: RawListing, norm: Normalized) -> None:
        data = await llm_extract(f"{raw.title}\n{raw.text}", settings=self.settings, redis=self.redis,
                                 http=self.http, limiter=self.limiter)
        if not data:
            return
        if data.get("is_offer") is False:
            norm.is_offer = False
        norm.city = norm.city or data.get("city")
        if norm.price_usd is None and data.get("price_amount") and data.get("price_currency"):
            try:
                usd = to_usd(float(data["price_amount"]), data["price_currency"], self.settings)
            except (TypeError, ValueError):
                usd = None
            if usd and MIN_USD <= usd <= MAX_USD:
                norm.price_amount, norm.price_currency = float(data["price_amount"]), data["price_currency"]
                norm.price_usd = round(usd)
        if norm.bedrooms is None and isinstance(data.get("bedrooms"), int):
            norm.bedrooms = data["bedrooms"]
        if norm.area_m2 is None and isinstance(data.get("area_m2"), (int, float)):
            norm.area_m2 = float(data["area_m2"])

    async def _upsert(self, raw: RawListing, norm: Normalized) -> tuple[int, str]:
        sh = simhash(f"{raw.title}\n{raw.text}")
        ph = await self._first_photo_phash(raw.photos)
        values = dict(
            source=raw.source, source_id=raw.source_id, url=raw.url, city=norm.city, district=raw.district,
            title=raw.title[:500], description=raw.text[:8000], price_raw=(norm.price_raw or "")[:160] or None,
            price_amount=norm.price_amount, price_currency=norm.price_currency, price_usd=norm.price_usd,
            bedrooms=norm.bedrooms, area_m2=norm.area_m2, photos=raw.photos, seller_id=raw.seller_id,
            seller_url=raw.seller_url, posted_at=raw.posted_at, simhash=to_signed(sh), phash=to_signed(ph),
            raw=raw.extra,
        )
        async with self.sessionmaker() as session, session.begin():
            stmt = (insert(Listing).values(**values)
                    .on_conflict_do_nothing(constraint="uq_listings_source")
                    .returning(Listing.id, Listing.status))
            row = (await session.execute(stmt)).first()
            if row is None:
                row = (await session.execute(
                    select(Listing.id, Listing.status)
                    .where(Listing.source == raw.source, Listing.source_id == raw.source_id))).one()
        return row.id, row.status

    async def _first_photo_phash(self, photos: list[str]) -> int | None:
        if not photos:
            return None
        first = photos[0]
        try:
            if first.startswith("file:"):
                data = Path(first[5:]).read_bytes()
            else:
                resp = await self.http.get(first, timeout=20)
                resp.raise_for_status()
                data = resp.content
        except Exception:
            log.debug("не скачалась фотография %s", first, exc_info=True)
            return None
        return phash_bytes(data) if len(data) <= MAX_IMAGE_BYTES else None

    async def _find_duplicate(self, session: AsyncSession, listing: Listing) -> int | None:
        """Самый ранний похожий, если это то же предложение; дубль дубля сводится к оригиналу.

        Агентства пишут посты по шаблону и ставят одну обложку дома на разные квартиры,
        поэтому похожести мало — сверяются город и цена (±10 %). Для почти того же текста
        неизвестный город или цена у одного из двух не мешает; для той же фотографии
        город должен совпасть, а цена — быть у обоих или ни у кого.
        """
        candidates: dict[int, bool] = {}  # id → совпал ли текст
        if listing.simhash is not None:
            for other_id, _d in await self.text_index.find(to_unsigned(listing.simhash), exclude_id=listing.id):
                candidates[other_id] = True
        if listing.phash is not None:
            for other_id, _d in await self.image_index.find(to_unsigned(listing.phash), exclude_id=listing.id):
                candidates.setdefault(other_id, False)
        if not candidates:
            return None
        # Повторная обработка после падения не должна объявить оригинал дублем его же дубля
        rows = await session.execute(
            select(Listing.id, Listing.city, Listing.price_usd, Listing.duplicate_of_id)
            .where(Listing.id.in_(candidates), Listing.duplicate_of_id.is_distinct_from(listing.id))
            .order_by(Listing.id))
        for other in rows:
            if _same_offer(listing.city, listing.price_usd, other.city, other.price_usd, lenient=candidates[other.id]):
                return other.duplicate_of_id or other.id
        return None

    async def dispatch(self, listing: Listing) -> int:
        """Подобрать подписчиков и поставить уведомления в stream:push."""
        fresh = listing.posted_at is None or listing.posted_at >= datetime.now(UTC) - FRESH_FOR
        sent = 0
        async with self.sessionmaker() as session:
            if fresh and listing.city:
                async with session.begin():
                    for user_id, filter_id in await find_matches(session, listing):
                        await session.execute(
                            insert(Delivery).values(user_id=user_id, listing_id=listing.id, filter_id=filter_id)
                            .on_conflict_do_nothing(constraint="uq_deliveries_user_listing"))
            pending = (await session.execute(
                select(Delivery.id).where(Delivery.listing_id == listing.id, Delivery.status == "pending"))).scalars().all()
            for delivery_id in pending:
                await publish(self.redis, PUSH_STREAM, {"type": "listing", "delivery_id": delivery_id})
                sent += 1
            await session.execute(update(Listing).where(Listing.id == listing.id).values(status="dispatched"))
            await session.commit()
        if sent:
            log.info("#%d %s → %d подписчикам", listing.id, listing.source, sent)
        return sent


def _same_offer(city_a: str | None, price_a: int | None, city_b: str | None, price_b: int | None, *,
                lenient: bool) -> bool:
    if city_a != city_b and not (lenient and (city_a is None or city_b is None)):
        return False
    if price_a is None or price_b is None:
        return lenient or price_a == price_b
    return abs(price_a - price_b) <= 0.1 * max(price_a, price_b)


async def find_matches(session: AsyncSession, listing: Listing) -> list[tuple[int, int]]:
    """(user_id, filter_id) по одному на пользователя.

    Неизвестная цена подходит только фильтрам без бюджета; неизвестное число
    спален — любому фильтру (в чатах его часто не пишут).
    """
    price = listing.price_usd
    rooms = listing.bedrooms
    conds = [
        SearchFilter.is_active.is_(True),
        SearchFilter.city == listing.city,
        User.is_blocked.is_(False),
        User.active_until > func.now(),
    ]
    if price is None:
        conds += [SearchFilter.price_min_usd.is_(None), SearchFilter.price_max_usd.is_(None)]
    else:
        conds += [or_(SearchFilter.price_min_usd.is_(None), SearchFilter.price_min_usd <= price),
                  or_(SearchFilter.price_max_usd.is_(None), SearchFilter.price_max_usd >= price)]
    if rooms is not None:
        conds += [or_(SearchFilter.rooms_min.is_(None), SearchFilter.rooms_min <= rooms),
                  or_(SearchFilter.rooms_max.is_(None), SearchFilter.rooms_max >= rooms)]
    stmt = (select(SearchFilter.user_id, func.min(SearchFilter.id))
            .join(User, User.id == SearchFilter.user_id)
            .where(and_(*conds))
            .group_by(SearchFilter.user_id))
    return [(r[0], r[1]) for r in await session.execute(stmt)]
