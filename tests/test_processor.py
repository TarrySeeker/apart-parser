import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
from sqlalchemy import func, select

from app import billing
from app.bot.texts import listing_caption
from app.db import Delivery, Listing, SearchFilter
from app.infra import PUSH_STREAM, RateLimiter
from app.pipeline.processor import Processor
from app.schemas import RawListing
from app.scrapers.chotot import parse_ad

TEXT = ("Сдаётся 1BR в Нячанге на Чан Фу, 45 м2, вид на море, бассейн, кондиционер, "
        "цена 550$ в месяц, депозит 1 месяц, пишите в личку")


async def _setup_user(sm, user_id, **filt):
    async with sm() as s:
        await billing.ensure_user(s, user_id, trial_days=3)
        s.add(SearchFilter(user_id=user_id, **filt))
        await s.commit()


def _raw(source_id="1:100", text=TEXT, **kw):
    return RawListing(source="telegram", source_id=source_id, url=f"https://t.me/c/1/{source_id}", text=text,
                      posted_at=datetime.now(UTC), **kw).model_dump(mode="json")


async def _processor(settings, redis, sm):
    return Processor(settings, redis, sm, httpx.AsyncClient(), RateLimiter(redis))


async def test_pipeline_matches_and_is_idempotent(settings, redis, sessionmaker):
    await _setup_user(sessionmaker, 1, city="nha_trang", price_max_usd=600)
    await _setup_user(sessionmaker, 2, city="nha_trang", price_max_usd=400)  # дорого
    await _setup_user(sessionmaker, 3, city="da_nang")  # другой город
    p = await _processor(settings, redis, sessionmaker)

    await p.handle(_raw())
    await p.handle(_raw())  # повтор из очереди после падения

    async with sessionmaker() as s:
        listing = (await s.scalars(select(Listing))).one()
        assert (listing.city, listing.price_usd, listing.bedrooms, listing.status) == ("nha_trang", 550, 1, "dispatched")
        deliveries = (await s.scalars(select(Delivery))).all()
    assert [d.user_id for d in deliveries] == [1]
    assert await redis.xlen(PUSH_STREAM) == 1


async def test_near_duplicate_not_sent_again(settings, redis, sessionmaker):
    await _setup_user(sessionmaker, 1, city="nha_trang")
    p = await _processor(settings, redis, sessionmaker)
    await p.handle(_raw("1:100"))
    await p.handle(_raw("2:555", text=TEXT + " 🔥 Звоните!"))  # тот же текст в другом чате

    async with sessionmaker() as s:
        rows = (await s.execute(select(Listing.id, Listing.status, Listing.duplicate_of_id).order_by(Listing.id))).all()
        assert [r.status for r in rows] == ["dispatched", "duplicate"]
        assert rows[1].duplicate_of_id == rows[0].id
        assert await s.scalar(select(func.count()).select_from(Delivery)) == 1


async def test_concurrent_duplicates_sent_once(settings, redis, sessionmaker):
    """Один пост из трёх чатов почти одновременно — подписчик получает его один раз."""
    import asyncio

    await _setup_user(sessionmaker, 1, city="nha_trang")
    p = await _processor(settings, redis, sessionmaker)
    await asyncio.gather(*(p.handle(_raw(f"{chat}:100", text=TEXT + f" чат {chat}")) for chat in (1, 2, 3)))
    async with sessionmaker() as s:
        statuses = (await s.scalars(select(Listing.status).order_by(Listing.id))).all()
        assert sorted(statuses) == ["dispatched", "duplicate", "duplicate"]
        assert await s.scalar(select(func.count()).select_from(Delivery)) == 1


async def test_template_text_different_price_is_not_duplicate(settings, redis, sessionmaker):
    await _setup_user(sessionmaker, 1, city="nha_trang")
    p = await _processor(settings, redis, sessionmaker)
    await p.handle(_raw("1:100"))
    await p.handle(_raw("1:101", text=TEXT.replace("550$", "900$")))
    async with sessionmaker() as s:
        assert (await s.scalars(select(Listing.status).order_by(Listing.id))).all() == ["dispatched", "dispatched"]


async def test_demand_and_stale_are_not_sent(settings, redis, sessionmaker):
    await _setup_user(sessionmaker, 1, city="nha_trang")
    p = await _processor(settings, redis, sessionmaker)
    await p.handle(_raw("1:1", text="Ищу квартиру в Нячанге до 500$ на полгода, с бассейном, рядом с морем, без животных"))
    stale = _raw("1:2")
    stale["posted_at"] = (datetime.now(UTC) - timedelta(days=3)).isoformat()
    await p.handle(stale)
    async with sessionmaker() as s:
        assert await s.scalar(select(func.count()).select_from(Listing)) == 1  # спрос не сохраняется
        assert await s.scalar(select(func.count()).select_from(Delivery)) == 0


async def test_unknown_price_only_for_filters_without_budget(settings, redis, sessionmaker):
    await _setup_user(sessionmaker, 1, city="nha_trang", price_max_usd=600)
    await _setup_user(sessionmaker, 2, city="nha_trang")
    p = await _processor(settings, redis, sessionmaker)
    await p.handle(_raw(text="Сдаётся студия в Нячанге, новый дом, бассейн, рядом море, цена по запросу, пишите"))
    async with sessionmaker() as s:
        assert [d.user_id for d in (await s.scalars(select(Delivery))).all()] == [2]


async def test_chotot_fixture_and_caption(settings, redis, sessionmaker):
    data = json.loads((Path(__file__).parent / "fixtures/chotot_nha_trang.json").read_text())
    items = [parse_ad(ad, "nha_trang") for ad in data["ads"]]
    assert all(i and i.price_currency == "VND" and i.url.startswith("https://www.chotot.com/") for i in items)
    await _setup_user(sessionmaker, 1, city="nha_trang", rooms_min=1, rooms_max=1)
    p = await _processor(settings, redis, sessionmaker)
    payload = items[0].model_dump(mode="json")
    payload["photos"] = []  # без сети
    payload["posted_at"] = datetime.now(UTC).isoformat()
    await p.handle(payload)
    async with sessionmaker() as s:
        listing = (await s.scalars(select(Listing))).one()
    caption = listing_caption(listing)
    assert len(caption) <= 1024 and "Chợ Tốt" in caption and "млн ₫" in caption
