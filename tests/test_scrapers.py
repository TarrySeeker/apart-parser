"""Скраперы на синтетических данных: без Telegram, браузера и внешних сайтов.

Telegram — поддельные сообщения и клиент; Facebook — JSON в форме ответов GraphQL
Marketplace; Batdongsan — синтетическая разметка карточек; Chotot — httpx.MockTransport.
Redis и Postgres — тестовые из conftest (db и база задаются TEST_REDIS_URL / TEST_DATABASE_URL).
Любая попытка открыть соединение не на localhost валит тест (фикстура no_external_network).
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import update
from telethon.tl import types as tl

from app import services
from app.bot.notifier import remind_expiring
from app.billing import now
from app.db import User
from app.infra import PUSH_STREAM, RAW_STREAM
from app.schemas import RawListing
from app.scrapers import base as base_mod
from app.scrapers.base import SEEN_TTL, BaseScraper, ScraperContext, SourceBlocked
from app.scrapers.batdongsan import BatdongsanScraper, parse_listing_page
from app.scrapers.chotot import ChototScraper, parse_ad
from app.scrapers.facebook import PAUSE_KEY, FacebookScraper, node_to_raw, walk_listings
from app.scrapers.telegram import MAX_PHOTO_BYTES, MAX_PHOTOS, ChatRef, TelegramListener, parse_chats

FIXTURES = Path(__file__).parent / "fixtures"

# ---------------------------------------------------------------- общее

_LOCAL = {"localhost", "127.0.0.1", "::1", b"localhost", b"127.0.0.1", b"::1", None}


@pytest.fixture(autouse=True)
def no_external_network(monkeypatch):
    """Разрешены только локальные Redis и Postgres. Попытка уйти наружу записывается и валит
    тест на разборе фикстуры — даже если код под тестом проглотил исключение."""
    attempts: list[str] = []
    real_connect, real_getaddrinfo = socket.socket.connect, socket.getaddrinfo

    def connect(sock, address):
        if isinstance(address, tuple) and address[0] not in _LOCAL:
            attempts.append(f"connect {address}")
            raise OSError(f"тест пытался выйти в сеть: {address}")
        return real_connect(sock, address)

    def getaddrinfo(host, *args, **kwargs):
        if host not in _LOCAL:
            attempts.append(f"getaddrinfo {host}")
            raise OSError(f"тест пытался разрешить внешний адрес: {host}")
        return real_getaddrinfo(host, *args, **kwargs)

    monkeypatch.setattr(socket.socket, "connect", connect)
    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    yield
    assert not attempts, f"обращения к внешней сети: {attempts}"


class NoopLimiter:
    """Вместо токен-бакета в Redis: тесты не ждут лимита частоты, но видят каждый вызов."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def acquire(self, name: str, rate: float, capacity: float, tokens: float = 1) -> None:
        self.calls.append(name)


def make_ctx(settings, redis, http=None, **overrides) -> ScraperContext:
    s = settings.model_copy(update=overrides) if overrides else settings
    return ScraperContext(s, redis, NoopLimiter(), http)


async def raw_items(redis) -> list[dict]:
    return [json.loads(fields["data"]) for _id, fields in await redis.xrange(RAW_STREAM)]


def raw(source_id: str, source: str = "scripted") -> RawListing:
    return RawListing(source=source, source_id=source_id, url=f"https://example.invalid/{source_id}")


# ---------------------------------------------------------------- BaseScraper

class ScriptedScraper(BaseScraper):
    """fetch() по сценарию: исключение — бросить, список — выдать объявления, STOP — остановить цикл."""

    source = "scripted"
    interval = 100
    STOP = object()

    def __init__(self, ctx, script, stop: asyncio.Event | None = None) -> None:
        super().__init__(ctx)
        self.script = list(script)
        self.stop = stop
        self.calls: list[float] = []

    async def fetch(self):
        self.calls.append(time.monotonic())
        step = self.script.pop(0) if self.script else []
        if step is self.STOP:
            self.stop.set()
            return
        if isinstance(step, BaseException):
            raise step
        for item in step:
            yield item


async def test_publish_same_source_id_once(settings, redis):
    sc = ScriptedScraper(make_ctx(settings, redis), [])
    assert await sc.publish(raw("1")) is True
    assert await sc.publish(raw("1")) is False  # повтор того же объявления
    assert await sc.publish(raw("2")) is True
    assert await redis.xlen(RAW_STREAM) == 2
    assert [i["source_id"] for i in await raw_items(redis)] == ["1", "2"]
    assert await sc.is_seen("1")
    assert 0 < await redis.ttl("seen:scripted:1") <= SEEN_TTL


async def test_publish_failure_releases_seen_key(settings, redis, monkeypatch):
    """Не удалось записать в поток — ключ seen снимается, следующий проход опубликует снова."""
    sc = ScriptedScraper(make_ctx(settings, redis), [])
    real_publish = base_mod.publish
    fail = True

    async def flaky(r, stream, payload, **kw):
        if fail:
            raise ConnectionError("redis упал")
        return await real_publish(r, stream, payload, **kw)

    monkeypatch.setattr(base_mod, "publish", flaky)
    with pytest.raises(ConnectionError):
        await sc.publish(raw("7"))
    assert not await sc.is_seen("7")
    fail = False
    assert await sc.publish(raw("7")) is True
    assert await redis.xlen(RAW_STREAM) == 1


async def test_run_once_dedups_across_runs(settings, redis):
    sc = ScriptedScraper(make_ctx(settings, redis), [[raw("a"), raw("b"), raw("a")], [raw("b"), raw("c")]])
    assert await sc.run_once() == 2
    assert await sc.run_once() == 1
    assert [i["source_id"] for i in await raw_items(redis)] == ["a", "b", "c"]


async def test_run_forever_pauses(settings, redis, monkeypatch):
    """SourceBlocked — пауза ровно retry_after; прочие сбои — 60, 120, 240… до 3600; успех сбрасывает рост."""
    errors = [RuntimeError(f"сбой {i}") for i in range(8)]
    script = [SourceBlocked("HTTP 403", retry_after=1234), RuntimeError("a"), RuntimeError("b"), [raw("x")],
              RuntimeError("c"), SourceBlocked("HTTP 429", retry_after=7), *errors]
    stop = asyncio.Event()
    sc = ScriptedScraper(make_ctx(settings, redis), script)
    delays: list[float] = []

    async def fake_sleep(ev, seconds):
        delays.append(seconds)
        if len(delays) == len(script):
            ev.set()

    monkeypatch.setattr(base_mod, "sleep_or_stop", fake_sleep)
    await asyncio.wait_for(sc.run_forever(stop), 5)

    assert delays[0] == 1234
    assert delays[1:3] == [60, 120]
    assert 0.85 * sc.interval <= delays[3] <= 1.15 * sc.interval  # успешный проход — обычный интервал
    assert delays[4] == 60  # после успеха рост паузы начинается заново
    assert delays[5] == 7
    # SourceBlocked не сбрасывает и не двигает счётчик сбоев: 60 → 120 → … → потолок 3600
    assert delays[6:] == [120, 240, 480, 960, 1920, 3600, 3600, 3600]
    assert len(sc.calls) == len(script)
    assert await redis.xlen(RAW_STREAM) == 1


async def test_run_forever_really_waits_retry_after(settings, redis):
    stop = asyncio.Event()
    sc = ScriptedScraper(make_ctx(settings, redis), [SourceBlocked("HTTP 429", retry_after=0.3),
                                                      ScriptedScraper.STOP], stop)
    started = time.monotonic()
    await asyncio.wait_for(sc.run_forever(stop), 5)
    assert len(sc.calls) == 2
    assert sc.calls[1] - sc.calls[0] >= 0.29
    assert time.monotonic() - started < 2


async def test_run_forever_stop_interrupts_long_pause(settings, redis):
    stop = asyncio.Event()
    sc = ScriptedScraper(make_ctx(settings, redis), [SourceBlocked("стена входа", retry_after=3600)])
    asyncio.get_running_loop().call_later(0.1, stop.set)
    started = time.monotonic()
    await asyncio.wait_for(sc.run_forever(stop), 3)
    assert len(sc.calls) == 1
    assert time.monotonic() - started < 2


@pytest.mark.parametrize(("status", "headers", "retry"), [
    (401, {}, 3600), (403, {}, 3600), (429, {"Retry-After": "120"}, 120),
    (503, {"Retry-After": "5"}, 60), (429, {"Retry-After": "0"}, 60),  # пауза не короче минуты
    (429, {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}, 3600),
])
def test_check_blocked_raises(status, headers, retry):
    resp = httpx.Response(status, headers=headers, request=httpx.Request("GET", "https://example.invalid/x"))
    with pytest.raises(SourceBlocked) as e:
        BaseScraper.check_blocked(resp)
    assert e.value.retry_after == retry
    assert str(status) in str(e.value)


@pytest.mark.parametrize("status", [200, 404, 500])
def test_check_blocked_passes_other_statuses(status):
    BaseScraper.check_blocked(httpx.Response(status, request=httpx.Request("GET", "https://example.invalid/")))


async def test_checkpoint_set_skipped_in_dry_run(settings, redis):
    sc = ScriptedScraper(make_ctx(settings, redis), [])
    await sc.checkpoint_set("k", 5)
    sc.dry_run = True
    await sc.checkpoint_set("k", 9)
    assert await sc.checkpoint_get("k") == "5"


# ---------------------------------------------------------------- Chotot

CHOTOT = json.loads((FIXTURES / "chotot_nha_trang.json").read_text())


def test_chotot_parse_ad_fixture():
    ad = CHOTOT["ads"][0]
    item = parse_ad(ad, "nha_trang")
    assert item.source == "chotot" and item.source_id == "135553650"
    assert item.url == "https://www.chotot.com/135553650.htm"
    assert item.city == "nha_trang"
    assert item.price_amount == 15_000_000 and item.price_currency == "VND"
    assert item.price_raw == "15 triệu/tháng"
    assert item.bedrooms == 1 and item.area_m2 == 45
    assert item.district == "Thành phố Nha Trang"
    assert len(item.photos) == 6 and all(p.startswith("https://cdn.chotot.com/") for p in item.photos)
    assert item.seller_url == "https://www.chotot.com/user/00000000000000000000000000000001"
    assert item.posted_at == datetime.fromtimestamp(1793342991844 / 1000, UTC)
    assert item.extra["category"] == 1010


def test_chotot_parse_ad_edge_cases():
    assert parse_ad({"subject": "без list_id"}, "nha_trang") is None
    item = parse_ad({"list_id": 5, "rooms": 12, "price": 0, "image": "//cdn/relative.jpg"}, "da_nang")
    assert item.bedrooms is None  # 12 комнат — не квартира, а мусор в поле
    assert item.price_amount is None and item.price_currency is None
    assert item.photos == [] and item.seller_url is None and item.posted_at is None


def chotot_transport(requests: list[httpx.Request], *, status: int = 200, ads_by_cg: dict | None = None,
                     headers: dict | None = None) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.url.host == "gateway.chotot.com"
        if status != 200:
            return httpx.Response(status, headers=headers or {}, text="blocked")
        cg = int(request.url.params["cg"])
        return httpx.Response(200, json={"ads": (ads_by_cg or {}).get(cg, []), "total": 0})
    return httpx.MockTransport(handler)


async def collect(gen) -> list[RawListing]:
    return [item async for item in gen]


async def test_chotot_fetch_only_newer_than_checkpoint(settings, redis):
    ads = CHOTOT["ads"]
    ckpt = ads[2]["list_time"]
    pinned = {**ads[4], "list_id": 1, "list_time": ckpt - 10_000}  # закреплённое: сверху, но старое
    requests: list[httpx.Request] = []
    async with httpx.AsyncClient(transport=chotot_transport(requests, ads_by_cg={1010: [pinned, *ads]})) as http:
        sc = ChototScraper(make_ctx(settings, redis, http, cities=["nha_trang"]))
        await redis.hset("ckpt:chotot", "nha_trang:1010", str(ckpt))

        items = await collect(sc.fetch())
        assert [i.source_id for i in items] == [str(a["list_id"]) for a in ads if a["list_time"] > ckpt]
        assert {i.city for i in items} == {"nha_trang"}
        assert await redis.hget("ckpt:chotot", "nha_trang:1010") == str(max(a["list_time"] for a in ads))

        # параметры запроса: три категории, «сдаётся», регион и район Нячанга
        assert [int(r.url.params["cg"]) for r in requests] == [1010, 1020, 1050]
        p = requests[0].url.params
        assert (p["st"], p["limit"], p["region_v2"], p["area_v2"]) == ("u", "50", "7044", "704401")
        assert sc.ctx.limiter.calls == ["src:chotot"] * 3  # лимит частоты перед каждым запросом

        assert await collect(sc.fetch()) == []  # второй проход: всё уже за контрольной точкой


async def test_chotot_dry_run_keeps_checkpoint(settings, redis):
    ads = CHOTOT["ads"]
    async with httpx.AsyncClient(transport=chotot_transport([], ads_by_cg={1010: ads})) as http:
        sc = ChototScraper(make_ctx(settings, redis, http, cities=["nha_trang"]))
        sc.dry_run = True
        assert len(await collect(sc.fetch())) == len(ads)
        assert await redis.hgetall("ckpt:chotot") == {}
        assert len(await collect(sc.fetch())) == len(ads)  # пробный проход не мешает следующему
        assert await redis.xlen(RAW_STREAM) == 0  # fetch сам ничего не публикует


async def test_chotot_run_once_publishes_each_ad_once(settings, redis):
    ads = CHOTOT["ads"]
    # одно и то же объявление в двух категориях: контрольные точки разные, но seen общий
    async with httpx.AsyncClient(transport=chotot_transport([], ads_by_cg={1010: ads, 1020: ads[:2]})) as http:
        sc = ChototScraper(make_ctx(settings, redis, http, cities=["nha_trang"]))
        assert await sc.run_once() == len(ads)
        await redis.delete("ckpt:chotot")  # даже без контрольных точек повтор не публикуется
        assert await sc.run_once() == 0
    assert await redis.xlen(RAW_STREAM) == len(ads)


@pytest.mark.parametrize(("status", "headers", "retry"), [(403, {}, 3600), (429, {"Retry-After": "120"}, 120)])
async def test_chotot_blocked(settings, redis, status, headers, retry):
    requests: list[httpx.Request] = []
    async with httpx.AsyncClient(transport=chotot_transport(requests, status=status, headers=headers)) as http:
        sc = ChototScraper(make_ctx(settings, redis, http, cities=["nha_trang", "da_nang"]))
        with pytest.raises(SourceBlocked) as e:
            await collect(sc.fetch())
    assert e.value.retry_after == retry
    assert len(requests) == 1  # после первого отказа запросы прекращаются
    assert await redis.hgetall("ckpt:chotot") == {}


# ---------------------------------------------------------------- Facebook

def fb_node(lid, title="Cho thuê căn hộ 2PN", *, price="₫15.000.000", photo="https://scontent.example/p1.jpg",
            city="Nha Trang", seller="100009876543210", subtitles=("2 phòng ngủ · 1 phòng tắm", "70 m²")):
    return {
        "__typename": "GroupCommerceProductItem",
        "id": lid,
        "marketplace_listing_title": title,
        "listing_price": {"formatted_amount": price, "amount": "15000000.00"},
        "primary_listing_photo": {"__typename": "ProductImage", "image": {"uri": photo}},
        "location": {"reverse_geocode": {"city": city, "state": "Khánh Hòa"}},
        "marketplace_listing_seller": {"__typename": "User", "id": seller, "name": "Linh"},
        "custom_sub_titles_with_rendering_flags": [{"subtitle": s, "rendering_flags": []} for s in subtitles],
        "is_hidden": False,
    }


def fb_feed(*nodes) -> dict:
    """Ответ /api/graphql/ поиска Marketplace: data → marketplace_search → feed_units → edges → node → listing."""
    return {"data": {"marketplace_search": {"feed_units": {
        "edges": [{"node": {"__typename": "MarketplaceFeedListingStoryObject", "story_type": "POST",
                            "story_key": f"s{i}", "listing": n}, "cursor": f"c{i}"} for i, n in enumerate(nodes)],
        "page_info": {"has_next_page": True, "end_cursor": "c9"}}}},
        "extensions": {"is_final": True}}


def test_fb_walk_listings_nested_and_duplicates():
    first = fb_node("1001", "Студия у моря")
    nested = fb_node("1003", "Вложенное объявление")
    host = {**fb_node("1002"), "related_listings": {"edges": [{"node": nested}]}}
    payload = [
        fb_feed(first, host),
        {"data": {"viewer": {"marketplace_saved": [fb_node("1001", "дубль позже"), {"items": [[fb_node(1004)]]}]}}},
        {"marketplace_listing_title": "без id", "id": None},
        {"marketplace_listing_title": "пустой id", "id": ""},
        {"id": "555", "name": "не объявление"},
    ]
    out: dict[str, dict] = {}
    walk_listings(payload, out)
    assert list(out) == ["1001", "1002", "1003", "1004"]
    assert out["1001"]["marketplace_listing_title"] == "Студия у моря"  # из дублей берётся первый узел
    assert out["1003"] is nested

    walk_listings(fb_feed(fb_node("1001", "третий раз")), out)  # накопление между ответами прокрутки
    assert len(out) == 4 and out["1001"] is first


def test_fb_walk_listings_on_graphql_lines():
    """Страница получает ответы GraphQL построчно: каждая строка — отдельный JSON."""
    body = "\n".join(json.dumps(x) for x in (fb_feed(fb_node("1"), fb_node("2")), {"label": "deferred"},
                                             fb_feed(fb_node("2"), fb_node("3"))))
    out: dict[str, dict] = {}
    for line in body.splitlines():
        walk_listings(json.loads(line), out)
    assert sorted(out) == ["1", "2", "3"]


def test_fb_node_to_raw_full():
    item = node_to_raw({**fb_node("1001"), "redacted_description": {"text": "Đầy đủ nội thất, gần biển"}}, "nha_trang")
    assert item.source == "facebook" and item.source_id == "1001"
    assert item.url == "https://www.facebook.com/marketplace/item/1001/"
    assert item.city == "nha_trang"
    assert item.title == "Cho thuê căn hộ 2PN"
    assert item.text == "2 phòng ngủ · 1 phòng tắm · 70 m²\nĐầy đủ nội thất, gần biển"
    assert item.price_raw == "₫15.000.000"
    assert item.district == "Nha Trang"
    assert item.photos == ["https://scontent.example/p1.jpg"]
    assert item.seller_id == "100009876543210"
    assert item.seller_url == "https://www.facebook.com/100009876543210"


def test_fb_node_to_raw_sparse():
    node = {"id": 42, "marketplace_listing_title": None, "marketplace_listing_seller": None,
            "custom_sub_titles_with_rendering_flags": None,
            "primary_listing_photo": {"photo": {"image": {"uri": "https://scontent.example/alt.jpg"}}},
            "location": {"reverse_geocode": None}}
    item = node_to_raw(node, "hcmc")
    assert item.source_id == "42" and item.title == "" and item.text == ""
    assert item.price_raw is None and item.district is None
    assert item.photos == ["https://scontent.example/alt.jpg"]  # запасной путь к фото
    assert item.seller_id is None and item.seller_url is None
    assert node_to_raw({"id": "7", "marketplace_listing_title": "x"}, "hanoi").photos == []


async def test_fb_fetch_without_session_pauses(settings, redis, tmp_path):
    sc = FacebookScraper(make_ctx(settings, redis, fb_state_file=tmp_path / "нет.json", fb_pause_h=12))
    with pytest.raises(SourceBlocked) as e:
        await collect(sc.fetch())
    assert e.value.retry_after == 12 * 3600


async def test_fb_fetch_respects_pause_key(settings, redis, tmp_path):
    state = tmp_path / "fb_state.json"
    state.write_text('{"cookies": [], "origins": []}')
    await redis.set(PAUSE_KEY, 1, ex=600)
    sc = FacebookScraper(make_ctx(settings, redis, fb_state_file=state))
    with pytest.raises(SourceBlocked) as e:
        await collect(sc.fetch())  # браузер не запускается: пауза проверяется раньше
    assert 590 <= e.value.retry_after <= 600


# ---------------------------------------------------------------- Batdongsan

BDS_HTML = """
<div class="re__main-content"><div id="product-lists-web">
  <div class="js__card js__card-full-web" prid="999">
    <a class="js__product-link-for-product-id" data-product-id="41000001"
       href="/cho-thue-can-ho-chung-cu-duong-tran-phu-phuong-loc-tho-prj-muong-thanh-vien-trieu-pr41000001">
      <div class="re__card-image">
        <img src="data:image/gif;base64,R0lGODlhAQABAAAAACw=" data-src="https://file4.batdongsan.com.vn/crop/a.jpg">
        <img src="https://file4.batdongsan.com.vn/crop/b.jpg">
        <img src="/images/no-photo.png">
      </div>
      <div class="re__card-info">
        <h3 class="re__card-title"><span class="pr-title js__card-title">Cho thuê căn hộ 2PN view biển</span></h3>
        <div class="re__card-config">
          <span class="re__card-config-price">15 triệu/tháng</span>
          <span class="re__card-config-area">70 m²</span>
          <span class="re__card-config-bedroom"><span>2</span> <i class="re__icon-bedroom"></i></span>
        </div>
        <div class="re__card-location"><span>Nha Trang,</span> <span>Khánh Hòa</span></div>
        <div class="re__card-description js__card-description">Đầy đủ nội thất,
          gần biển</div>
      </div>
    </a>
    <div class="re__card-contact"><img src="https://file4.batdongsan.com.vn/avatar/agent-1.jpg"></div>
  </div>
  <div class="js__card" prid="41000002">
    <a href="/cho-thue-nha-tro-phong-tro-duong-23-10-pr99?utm=1">Phòng trọ giá rẻ</a>
    <img data-src="https://file4.batdongsan.com.vn/user-avatar/x.jpg">
  </div>
  <div class="js__card">
    <a href="https://batdongsan.com.vn/cho-thue-can-ho-chung-cu-the-costa-pr41000003">Căn hộ The Costa</a>
  </div>
  <div class="js__card"><a href="/du-an/muong-thanh">карточка проекта без id</a></div>
  <div class="js__card"><span>карточка без ссылки</span></div>
  <div class="re__card-ads"><a href="/cho-thue-quang-cao-pr41000099">реклама, не карточка</a></div>
</div></div>
"""


def test_bds_parse_listing_page():
    items = list(parse_listing_page(BDS_HTML, "nha_trang"))
    assert [i.source_id for i in items] == ["41000001", "41000002", "41000003"]

    first = items[0]
    assert first.source == "batdongsan" and first.city == "nha_trang"
    assert first.url == ("https://batdongsan.com.vn/cho-thue-can-ho-chung-cu-duong-tran-phu-phuong-loc-tho"
                         "-prj-muong-thanh-vien-trieu-pr41000001")
    assert first.title == "Cho thuê căn hộ 2PN view biển"
    assert first.text.startswith("Đầy đủ nội thất,") and first.text.endswith("gần biển")
    assert first.price_raw == "15 triệu/tháng"
    assert first.bedrooms == 2
    assert squash(first.district) == "Nha Trang, Khánh Hòa"  # точные пробелы — в test_bds_text_without_stray_spaces
    # data-src важнее заглушки в src; относительные пути и аватары продавца отброшены
    assert first.photos == ["https://file4.batdongsan.com.vn/crop/a.jpg", "https://file4.batdongsan.com.vn/crop/b.jpg"]

    second = items[1]  # id из prid карточки, а не из «-pr99» в ссылке
    assert second.url == "https://batdongsan.com.vn/cho-thue-nha-tro-phong-tro-duong-23-10-pr99?utm=1"
    assert second.photos == [] and second.bedrooms is None
    assert second.price_raw is None and second.district is None and second.title == ""

    third = items[2]  # id из «-pr123» в абсолютной ссылке
    assert third.url == "https://batdongsan.com.vn/cho-thue-can-ho-chung-cu-the-costa-pr41000003"


def squash(s: str | None) -> str | None:
    return " ".join(s.split()) if s is not None else None


def test_bds_text_without_stray_spaces():
    html = """
    <div class="js__card" prid="1">
      <a class="js__product-link-for-product-id" data-product-id="1" href="/x-pr1">
        <h3 class="re__card-title js__card-title">
          <span class="re__card-title-label">VIP</span>
          <span>Cho thuê căn hộ</span>
        </h3>
      </a>
      <div class="re__card-config">
        <span class="re__card-config-price">
          <i class="re__icon-price"></i>
        </span>
      </div>
      <div class="re__card-location">
        <span>Nha Trang,</span>
        <span>Khánh Hòa</span>
      </div>
    </div>"""
    [item] = parse_listing_page(html, "nha_trang")
    assert (item.title, item.district, item.price_raw) == ("VIP Cho thuê căn hộ", "Nha Trang, Khánh Hòa", None), (
        f"лишние пробелы: title={item.title!r} district={item.district!r} price_raw={item.price_raw!r}")


def test_bds_photos_capped_at_six():
    imgs = "".join(f'<img src="https://file4.batdongsan.com.vn/{i}.jpg">' for i in range(9))
    [item] = parse_listing_page(f'<div class="js__card" prid="1"><a href="/x">t</a>{imgs}</div>', "hcmc")
    assert item.photos == [f"https://file4.batdongsan.com.vn/{i}.jpg" for i in range(6)]
    assert list(parse_listing_page("<html><body>пусто</body></html>", "hcmc")) == []


async def test_bds_fetch_urls_and_cloudflare(settings, redis):
    card = '<div class="js__card" prid="{pid}"><a href="/x-pr{pid}">t</a></div>'
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        if request.url.path.endswith("/p2") and "nha-tro" in request.url.path:
            return httpx.Response(200, text='<script src="/cdn-cgi/challenge-platform/h/b/orchestrate"></script>')
        return httpx.Response(200, text=card.format(pid=len(seen)))

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        sc = BatdongsanScraper(make_ctx(settings, redis, http, cities=["nha_trang"], batdongsan_pages=2))
        got: list[RawListing] = []
        with pytest.raises(SourceBlocked, match="Cloudflare"):
            async for item in sc.fetch():
                got.append(item)
    assert seen == ["https://batdongsan.com.vn/cho-thue-can-ho-chung-cu-nha-trang-kh",
                    "https://batdongsan.com.vn/cho-thue-can-ho-chung-cu-nha-trang-kh/p2",
                    "https://batdongsan.com.vn/cho-thue-nha-tro-phong-tro-nha-trang-kh",
                    "https://batdongsan.com.vn/cho-thue-nha-tro-phong-tro-nha-trang-kh/p2"]
    assert [i.source_id for i in got] == ["1", "2", "3"]


async def test_bds_fetch_403(settings, redis):
    transport = httpx.MockTransport(lambda r: httpx.Response(403, text="Attention Required! | Cloudflare"))
    async with httpx.AsyncClient(transport=transport) as http:
        sc = BatdongsanScraper(make_ctx(settings, redis, http, cities=["hcmc"]))
        with pytest.raises(SourceBlocked, match="403"):
            await collect(sc.fetch())


# ---------------------------------------------------------------- Telegram

PUBLIC = -1000000000111  # канал @nhatrang_rent, id 111
PRIVATE = -1000000000222  # закрытая группа без username, id 222
OFFER = "Сдаётся квартира 1BR в Нячанге, 12 млн донгов в месяц, рядом море"
DEMAND = "Ищу квартиру в Нячанге на месяц, бюджет до 500$"
DATE = datetime(2026, 10, 1, 9, 30, tzinfo=UTC)


class FakeMsg:
    """То, что _handle читает у telethon Message: id, message, grouped_id, photo, file, sender_id, date."""

    def __init__(self, id, text="", *, grouped_id=None, photo=False, size=200_000, sender_id=777,
                 username="landlord") -> None:
        self.id = id
        self.message = text
        self.grouped_id = grouped_id
        self.photo = object() if photo else None
        self.file = SimpleNamespace(size=size) if photo else None
        self.sender_id = sender_id
        self.date = DATE
        self._sender = SimpleNamespace(username=username) if sender_id else None

    async def get_sender(self):
        return self._sender


class FakeClient:
    """Поддельный TelegramClient: скачивание фото в файл, история чата, get_entity и вызов запросов."""

    def __init__(self, *, entities=None, history=(), fail_download=False) -> None:
        self.entities = entities or {}
        self.history = list(history)
        self.fail_download = fail_download
        self.downloads: list[int] = []
        self.requests: list = []
        self.iter_calls: list[dict] = []

    async def download_media(self, msg, file=None):
        if self.fail_download:
            raise TimeoutError("обрыв при скачивании фото")
        self.downloads.append(msg.id)
        Path(file).write_bytes(b"\xff\xd8\xff fake jpeg")
        return file

    async def get_entity(self, ref):
        entity = self.entities[ref]
        if isinstance(entity, Exception):
            raise entity
        return entity

    async def __call__(self, request):
        self.requests.append(request)

    async def iter_messages(self, entity, limit=None, min_id=0):
        self.iter_calls.append({"entity": entity, "limit": limit, "min_id": min_id})
        newest_first = sorted((m for m in self.history if m.id > min_id), key=lambda m: -m.id)
        for m in newest_first[:limit]:
            yield m


def channel(cid: int, username: str | None, *, left: bool = False) -> tl.Channel:
    return tl.Channel(id=cid, title=f"chat {cid}", photo=tl.ChatPhotoEmpty(), date=None, access_hash=cid,
                      username=username, left=left, megagroup=True)


def new_listener(settings, redis, tmp_path) -> TelegramListener:
    return TelegramListener(make_ctx(settings, redis, media_dir=tmp_path / "media", tg_backfill_limit=50))


@pytest.fixture
def tg(settings, redis, tmp_path) -> TelegramListener:
    """Слушатель с двумя чатами в том виде, в каком их оставляет _prepare_chats."""
    listener = new_listener(settings, redis, tmp_path)
    listener.chat_city.update({PUBLIC: "nha_trang", PRIVATE: None})
    listener.chat_link.update({PUBLIC: "https://t.me/nhatrang_rent", PRIVATE: "https://t.me/c/222"})
    return listener


async def ckpt(redis, peer: int) -> int:
    return int(await redis.hget("ckpt:telegram", str(peer)) or 0)


def test_parse_chats():
    assert parse_chats(["@chat:nha_trang", "-100123", " @other : da_nang ", "@nocity:", "nhatrang_rent"]) == [
        ChatRef("@chat", "nha_trang"), ChatRef(-100123, None), ChatRef("@other", "da_nang"),
        ChatRef("@nocity", None), ChatRef("nhatrang_rent", None)]
    assert parse_chats(["-1001234567890:hcmc"]) == [ChatRef(-1001234567890, "hcmc")]
    assert isinstance(parse_chats(["-100123"])[0].ref, int)
    assert parse_chats([]) == []


def test_parse_chats_unknown_city():
    with pytest.raises(ValueError, match="moscow"):
        parse_chats(["@chat:nha_trang", "@msk_rent:moscow"])


async def test_handle_publishes_offer_from_public_chat(tg, redis, tmp_path):
    client = FakeClient()
    await tg._handle(client, PUBLIC, [FakeMsg(42, OFFER, photo=True)])

    [item] = await raw_items(redis)
    photo = tmp_path / "media" / "telegram" / f"{PUBLIC}_42.jpg"
    assert item["source"] == "telegram"
    assert item["source_id"] == f"{PUBLIC}:42"
    assert item["url"] == "https://t.me/nhatrang_rent/42"
    assert item["city"] == "nha_trang"
    assert item["text"] == OFFER
    assert item["photos"] == [f"file:{photo}"] and photo.exists()
    assert item["seller_id"] == "777" and item["seller_url"] == "https://t.me/landlord"
    assert item["posted_at"] == DATE.isoformat().replace("+00:00", "Z")
    assert client.downloads == [42]
    assert await ckpt(redis, PUBLIC) == 42


async def test_handle_private_chat_url_and_no_city(tg, redis):
    await tg._handle(FakeClient(), PRIVATE, [FakeMsg(9, OFFER, sender_id=None)])
    [item] = await raw_items(redis)
    assert item["source_id"] == f"{PRIVATE}:9"
    assert item["url"] == "https://t.me/c/222/9"
    assert item["city"] is None  # город определит нормализатор по тексту
    assert item["photos"] == [] and item["seller_id"] is None and item["seller_url"] is None


async def test_handle_skips_demand_but_moves_checkpoint(tg, redis):
    client = FakeClient()
    await tg._handle(client, PUBLIC, [FakeMsg(10, DEMAND, photo=True)])
    await tg._handle(client, PUBLIC, [FakeMsg(11, "", photo=True)])  # фото без подписи
    await tg._handle(client, PUBLIC, [FakeMsg(12, "Всем привет! Кто едет на пляж?")])
    assert await redis.xlen(RAW_STREAM) == 0
    assert client.downloads == []  # фото спроса не скачиваются
    assert await ckpt(redis, PUBLIC) == 12  # но догрузка после перезапуска их не повторит


async def test_handle_skips_seen(tg, redis):
    await redis.set(f"seen:telegram:{PUBLIC}:5", 1)
    client = FakeClient()
    await tg._handle(client, PUBLIC, [FakeMsg(5, OFFER, photo=True)])
    assert await redis.xlen(RAW_STREAM) == 0
    assert client.downloads == []

    await tg._handle(client, PUBLIC, [FakeMsg(6, OFFER)])
    await tg._handle(client, PUBLIC, [FakeMsg(6, OFFER)])  # то же сообщение повторно
    assert [i["source_id"] for i in await raw_items(redis)] == [f"{PUBLIC}:6"]


async def test_checkpoint_only_grows(tg, redis):
    client = FakeClient()
    await tg._handle(client, PUBLIC, [FakeMsg(50, OFFER)])
    await tg._handle(client, PUBLIC, [FakeMsg(40, OFFER)])  # старое сообщение пришло позже (правка, задержка)
    assert await ckpt(redis, PUBLIC) == 50
    await tg._advance_checkpoint(PUBLIC, 30)
    assert await ckpt(redis, PUBLIC) == 50
    await tg._advance_checkpoint(PUBLIC, 51)
    assert await ckpt(redis, PUBLIC) == 51
    assert await ckpt(redis, PRIVATE) == 0  # точки у чатов независимы
    assert await redis.xlen(RAW_STREAM) == 2  # публикация не зависит от порядка прихода


async def test_handle_photo_rules(tg, redis, tmp_path):
    g = 13_579_246_801_234_567
    media = tmp_path / "media" / "telegram"
    media.mkdir(parents=True)
    (media / f"{PUBLIC}_22.jpg").write_bytes(b"already here")
    msgs = [FakeMsg(20, OFFER, grouped_id=g, photo=True),
            FakeMsg(21, grouped_id=g, photo=True, size=MAX_PHOTO_BYTES + 1),  # слишком большое
            FakeMsg(22, grouped_id=g, photo=True),  # уже скачано раньше
            FakeMsg(23, grouped_id=g),  # не фото (видео/документ)
            FakeMsg(24, grouped_id=g, photo=True), FakeMsg(25, grouped_id=g, photo=True),
            FakeMsg(26, grouped_id=g, photo=True)]
    client = FakeClient()
    await tg._handle(client, PUBLIC, msgs)
    [item] = await raw_items(redis)
    assert len(item["photos"]) == MAX_PHOTOS == 4
    assert item["photos"] == [f"file:{media / f'{PUBLIC}_{i}.jpg'}" for i in (20, 22, 24, 25)]
    assert client.downloads == [20, 24, 25]
    assert await ckpt(redis, PUBLIC) == 26


async def test_on_message_skips_album_parts(tg, redis):
    client = FakeClient()
    album_part = FakeMsg(70, OFFER, grouped_id=555, photo=True)
    await tg._on_message(SimpleNamespace(message=album_part, client=client, chat_id=PUBLIC))
    assert await redis.xlen(RAW_STREAM) == 0
    assert client.downloads == [] and await ckpt(redis, PUBLIC) == 0  # альбом целиком обработает _on_album

    await tg._on_message(SimpleNamespace(message=FakeMsg(71, OFFER), client=client, chat_id=PUBLIC))
    assert [i["source_id"] for i in await raw_items(redis)] == [f"{PUBLIC}:71"]


async def test_on_album_publishes_one_listing(tg, redis):
    client = FakeClient()
    msgs = [FakeMsg(80, OFFER, grouped_id=9, photo=True), FakeMsg(81, grouped_id=9, photo=True),
            FakeMsg(82, grouped_id=9, photo=True)]
    await tg._on_album(SimpleNamespace(messages=msgs, client=client, chat_id=PRIVATE))
    [item] = await raw_items(redis)
    assert item["source_id"] == f"{PRIVATE}:80" and item["url"] == "https://t.me/c/222/80"
    assert len(item["photos"]) == 3 and client.downloads == [80, 81, 82]
    assert await ckpt(redis, PRIVATE) == 82


async def test_on_message_errors_are_contained(tg, redis):
    class Boom(FakeMsg):
        async def get_sender(self):
            raise ConnectionError("нет связи с Telegram")

    await tg._on_message(SimpleNamespace(message=Boom(90, OFFER), client=FakeClient(), chat_id=PUBLIC))
    assert await redis.xlen(RAW_STREAM) == 0  # исключение не убило слушатель, ошибка в логе


async def test_backfill_groups_albums(tg, redis):
    g = 4242
    history = [FakeMsg(30, OFFER),  # уже обработано до перезапуска
               FakeMsg(31, DEMAND),
               FakeMsg(32, OFFER, grouped_id=g, photo=True), FakeMsg(33, grouped_id=g, photo=True),
               FakeMsg(34, grouped_id=g, photo=True),
               FakeMsg(35, "Сдам студию в Нячанге, 8 млн/мес"),
               FakeMsg(36, photo=True)]
    client = FakeClient(history=history)
    await redis.hset("ckpt:telegram", str(PUBLIC), "30")

    calls: list[list[int]] = []
    real_handle = tg._handle

    async def spy(c, peer_id, msgs):
        calls.append([m.id for m in msgs])
        await real_handle(c, peer_id, msgs)

    tg._handle = spy
    entity = channel(111, "nhatrang_rent")
    await tg._backfill(client, entity, PUBLIC)

    assert client.iter_calls == [{"entity": entity, "limit": 50, "min_id": 30}]
    assert calls == [[31], [32, 33, 34], [35], [36]]  # по возрастанию, альбом — одним вызовом
    items = await raw_items(redis)
    assert [i["source_id"] for i in items] == [f"{PUBLIC}:32", f"{PUBLIC}:35"]
    assert len(items[0]["photos"]) == 3
    assert await ckpt(redis, PUBLIC) == 36

    calls.clear()
    await tg._backfill(client, entity, PUBLIC)  # повторная догрузка: всё уже за точкой
    assert calls == [] and client.iter_calls[-1]["min_id"] == 36


async def test_prepare_chats_links_cities_autojoin(settings, redis, tmp_path):
    listener = new_listener(settings, redis, tmp_path)
    pauses: list[tuple] = []

    async def no_pause(lo, hi):
        pauses.append((lo, hi))

    listener.pause = no_pause
    client = FakeClient(entities={"@nhatrang_rent": channel(111, "nhatrang_rent"),
                                  PRIVATE: channel(222, None, left=True),
                                  "@broken": ValueError("No user has \"broken\" as username")},
                        history=[FakeMsg(3, OFFER)])
    prepared = await listener._prepare_chats(client, parse_chats(
        ["@nhatrang_rent:nha_trang", f"{PRIVATE}:da_nang", "@broken"]))

    assert [peer_id for _e, peer_id in prepared] == [PUBLIC, PRIVATE]  # недоступный пропущен
    assert listener.chat_link == {PUBLIC: "https://t.me/nhatrang_rent", PRIVATE: "https://t.me/c/222"}
    assert listener.chat_city == {PUBLIC: "nha_trang", PRIVATE: "da_nang"}
    assert [type(r).__name__ for r in client.requests] == ["JoinChannelRequest"]  # вступили только в закрытый
    assert len(pauses) == 1
    assert client.iter_calls == []  # догрузка — после подписки на события, в run_forever
    for entity, peer_id in prepared:
        await listener._backfill(client, entity, peer_id)
    assert [c["min_id"] for c in client.iter_calls] == [0, 0]
    assert sorted(i["url"] for i in await raw_items(redis)) == ["https://t.me/c/222/3",
                                                               "https://t.me/nhatrang_rent/3"]


async def test_checkpoint_never_moves_back_under_concurrent_handlers(tg, redis):
    others: list[asyncio.Task] = []

    class RacyRedis:
        """Сразу после первого HGET, пока обработчик сообщения 10 ещё не записал точку,
        параллельный обработчик сообщения 11 успевает отработать целиком."""

        def __getattr__(self, name):
            return getattr(redis, name)

        async def hget(self, *args):
            value = await redis.hget(*args)
            if not others:
                others.append(asyncio.create_task(tg._advance_checkpoint(PUBLIC, 11)))
                await asyncio.wait(others, timeout=0.5)  # с блокировкой задача подождёт — это нормально
            return value

    tg.redis = RacyRedis()
    await tg._advance_checkpoint(PUBLIC, 10)
    await asyncio.gather(*others)
    if not others:  # исправленный код пишет без отдельного чтения: окна нет, проверяем порядок «новое, потом старое»
        await tg._advance_checkpoint(PUBLIC, 11)
        await tg._advance_checkpoint(PUBLIC, 10)
    assert await ckpt(redis, PUBLIC) == 11, "контрольная точка откатилась с 11 на 10"


async def test_photo_download_failure_does_not_lose_listing(tg, redis):
    await tg._safe_handle(FakeClient(fail_download=True), PUBLIC, [FakeMsg(60, OFFER, photo=True)])
    published = await raw_items(redis)
    assert published or await ckpt(redis, PUBLIC) < 60, (
        "объявление 60 не опубликовано, а контрольная точка уже 60 — повторной попытки не будет")


# ---------------------------------------------------------------- напоминания об окончании доступа

async def add_users(sessionmaker, **users) -> None:
    async with sessionmaker() as s, s.begin():
        for uid, (active_until, blocked) in users.items():
            s.add(User(id=int(uid[1:]), active_until=active_until, is_blocked=blocked))


async def set_active_until(sessionmaker, user_id: int, value: datetime) -> None:
    async with sessionmaker() as s, s.begin():
        await s.execute(update(User).where(User.id == user_id).values(active_until=value))


async def test_remind_expiring_once_per_active_until(sessionmaker):
    t = now()
    await add_users(sessionmaker,
                    u1=(t + timedelta(hours=12), False),  # кончается в ближайшие сутки — напомнить
                    u2=(t + timedelta(days=3), False),  # ещё рано
                    u3=(t - timedelta(hours=1), False),  # уже кончился
                    u4=(t + timedelta(hours=12), True),  # заблокировал бота
                    u5=(None, False))  # доступа не было

    first = await remind_expiring(sessionmaker)
    assert [uid for uid, _ in first] == [1]
    assert "Доступ к уведомлениям заканчивается" in first[0][1] and "/subscribe" in first[0][1]
    assert await remind_expiring(sessionmaker) == []  # то же active_until — второй раз не напоминаем

    await set_active_until(sessionmaker, 1, t + timedelta(hours=20))  # продлил на несколько часов
    assert [uid for uid, _ in await remind_expiring(sessionmaker)] == [1]  # новое значение — новое напоминание
    assert await remind_expiring(sessionmaker) == []

    await set_active_until(sessionmaker, 1, t + timedelta(days=30))  # продлил подписку
    assert await remind_expiring(sessionmaker) == []
    async with sessionmaker() as s:
        user = await s.get(User, 1)
        assert user.expiry_notified_for == t + timedelta(hours=20)


async def test_remind_not_marked_when_queue_fails(sessionmaker):
    """Очередь недоступна в момент напоминания — отметка не ставится, напомним на следующем проходе."""
    await add_users(sessionmaker, u1=(now() + timedelta(hours=12), False))

    async def broken_send(user_id, msg):
        raise ConnectionError("Redis недоступен")

    with pytest.raises(ConnectionError):
        await remind_expiring(sessionmaker, send=broken_send)
    sent: list[int] = []

    async def send(user_id, msg):
        sent.append(user_id)

    await remind_expiring(sessionmaker, send=send)
    assert sent == [1]


async def test_housekeeping_cleans_media_and_queues_reminder(settings, redis, sessionmaker, tmp_path, monkeypatch):
    s = settings.model_copy(update={"media_dir": tmp_path / "media", "media_ttl_days": 7})
    tg_dir = s.media_dir / "telegram"
    tg_dir.mkdir(parents=True)
    old, fresh = tg_dir / "old.jpg", tg_dir / "fresh.jpg"
    old.write_bytes(b"x")
    fresh.write_bytes(b"y")
    stale = time.time() - 8 * 86400
    os.utime(old, (stale, stale))
    await add_users(sessionmaker, u1=(now() + timedelta(hours=6), False))

    async def one_round(stop, seconds):
        assert seconds == 3600
        stop.set()

    monkeypatch.setattr(services, "sleep_or_stop", one_round)
    for _ in range(2):  # второй проход не должен напомнить повторно
        await asyncio.wait_for(services.housekeeping(s, redis, sessionmaker, asyncio.Event()), 10)

    assert not old.exists() and fresh.exists()
    pushes = [json.loads(f["data"]) for _id, f in await redis.xrange(PUSH_STREAM)]
    assert len(pushes) == 1
    assert pushes[0]["type"] == "text" and pushes[0]["user_id"] == 1
    assert "заканчивается" in pushes[0]["text"]
