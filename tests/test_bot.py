import re
from html import unescape

import pytest

from app.bot.handlers import parse_budget, router
from app.bot.keyboards import BudgetCb, budgets
from app.bot.texts import listing_caption, u16len
from app.db import Listing


@pytest.mark.parametrize("text, expected", [
    ("400-700", (400, 700)), ("700 - 400", (400, 700)), ("до 600", (None, 600)),
    ("от 500", (500, None)), ("$800", (None, 800)), ("дорого", None),
    ("до 1,000", (None, 1000)), ("от 1.200", (1200, None)), ("800-1,500", (800, 1500)),
])
def test_parse_budget(text, expected):
    assert parse_budget(text) == expected


def test_callback_data_fits_telegram_limit():
    for row in budgets().inline_keyboard:
        for btn in row:
            assert len(btn.callback_data.encode()) <= 64
    assert BudgetCb.unpack(BudgetCb(lo=-1, hi=300).pack()) == BudgetCb(lo=-1, hi=300)


def test_caption_escapes_and_limits():
    listing = Listing(id=1, source="telegram", source_id="1", url="https://t.me/x/1", city="hcmc",
                      title="<b>Студия</b> & вид", description="очень длинный текст " * 200, price_usd=500,
                      price_amount=12_500_000, price_currency="VND", bedrooms=0, area_m2=30.0, photos=[])
    cap = listing_caption(listing)
    assert u16len(unescape(re.sub(r"<[^>]+>", "", cap))) <= 1024
    assert "&lt;b&gt;Студия&lt;/b&gt; &amp; вид" in cap
    assert "$500/мес (12.5 млн ₫)" in cap


def test_router_has_handlers():
    assert len(router.message.handlers) >= 10
    assert len(router.callback_query.handlers) >= 5
