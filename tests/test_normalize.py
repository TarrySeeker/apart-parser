import pytest

from app.cities import detect_city
from app.pipeline.normalize import is_rental_offer, normalize, parse_area, parse_bedrooms, parse_price
from app.schemas import RawListing


@pytest.mark.parametrize("text, amount, currency", [
    ("Сдам студию, $450/мес", 450, "USD"),
    ("цена 500$ в месяц", 500, "USD"),
    ("Price: 600 usd/month", 600, "USD"),
    ("Giá 12 triệu/tháng", 12_000_000, "VND"),
    ("8,5tr/tháng", 8_500_000, "VND"),
    ("аренда 15 млн донгов", 15_000_000, "VND"),
    ("12.000.000 VND", 12_000_000, "VND"),
    ("12 000 000 донгов в месяц", 12_000_000, "VND"),
    ("₫7,500,000", 7_500_000, "VND"),
    ("40 000 руб в месяц", 40_000, "RUB"),
    ("45к руб", 45_000, "RUB"),
    ("12m/month", 12_000_000, "VND"),
    ("Студия 35m. Цена 12 triệu", 12_000_000, "VND"),
])
def test_parse_price(settings, text, amount, currency):
    got = parse_price(text, settings)
    assert got is not None
    assert got[0] == amount and got[1] == currency


@pytest.mark.parametrize("text", [
    "Сдам на сутки, 40$/сутки",  # посуточно — не наш формат
    "Квартира 45 м2, 3 этаж",  # площадь, не цена
    "Звоните 0905 123 456",
    "Депозит 500$, остальное при встрече",  # депозит — не цена аренды
    "Студия 35m до пляжа",  # метры, не миллионы
])
def test_parse_price_none(settings, text):
    assert parse_price(text, settings) is None


def test_price_prefers_monthly_hint(settings):
    text = "Депозит 1000$, цена 550$ в месяц"
    assert parse_price(text, settings)[0] == 550


@pytest.mark.parametrize("text, rooms", [
    ("Сдам студию у моря", 0), ("Studio near beach", 0), ("1BR apartment", 1),
    ("2 спальни, 2 санузла", 2), ("căn hộ 3PN", 3), ("двухкомнатная квартира", 1),
    ("2-к квартира", 1), ("Квартира с видом", None), ("12 комнат в отеле", None),
    ("Сдам однушку у моря", 1), ("трёхкомнатная квартира", 2), ("2 спальни, 3 комнаты", 2),
    ("Сдаю за 7к донг", None), ("цена 5к руб", None), ("Студия 35m до пляжа", 0),
])
def test_bedrooms(text, rooms):
    assert parse_bedrooms(text) == rooms


def test_area():
    assert parse_area("площадь 45 м2") == 45
    assert parse_area("Diện tích: 99m²") == 99
    assert parse_area("3 m2") is None


@pytest.mark.parametrize("text, city", [
    ("Сдаю квартиру в Нячанге", "nha_trang"), ("Nha Trang, Tran Phu", "nha_trang"),
    ("Дананг, Ан Тхыонг", "da_nang"), ("Đà Nẵng", "da_nang"),
    ("Квартира в Сайгоне, 2 район", "hcmc"), ("Thao Dien, HCMC", "hcmc"),
    ("Ханой, Тэй Хо", "hanoi"), ("Пхукет", None),
])
def test_city(text, city):
    assert detect_city(text) == city


@pytest.mark.parametrize("text, ok", [
    ("Сдам 1BR у моря, 500$", True),
    ("Аренда апартаментов на длительный срок", True),
    ("Ищу квартиру в Нячанге до 400$", False),
    ("Сниму студию на месяц", False),
    ("Looking for a 2br apartment", False),
    ("Продаю байк Honda", False),
])
def test_offer(text, ok):
    assert is_rental_offer(text) is ok


def test_normalize_telegram(settings):
    raw = RawListing(source="telegram", source_id="1:1", url="https://t.me/x/1",
                     text="Сдаётся 2 спальни в Нячанге, 60 м2, 15 млн/мес")
    n = normalize(raw, settings)
    assert (n.city, n.bedrooms, n.area_m2, n.price_currency, n.price_usd) == ("nha_trang", 2, 60, "VND", 600)
    assert n.is_offer


def test_source_price_field_wins_over_text(settings):
    raw = RawListing(source="facebook", source_id="1", url="u", price_raw="₫12,000,000",
                     text="Депозит 500$, коммуналка 1.5 triệu")
    n = normalize(raw, settings)
    assert (n.price_amount, n.price_currency) == (12_000_000, "VND")


def test_normalize_keeps_source_fields(settings):
    raw = RawListing(source="chotot", source_id="1", url="u", city="hcmc", text="whatever",
                     price_amount=10_000_000, price_currency="VND", bedrooms=1)
    n = normalize(raw, settings)
    assert (n.city, n.price_usd, n.bedrooms, n.is_offer) == ("hcmc", 400, 1, True)
