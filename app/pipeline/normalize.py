"""Разбор свободного текста: цена (VND/USD/RUB → USD), спальни, площадь, город, «сдаю или ищу»."""

from __future__ import annotations

import re
from dataclasses import dataclass

from app.cities import detect_city
from app.config import Settings
from app.schemas import RawListing

_NUM = r"(\d{1,3}(?:[ ., ]\d{3})+|\d+(?:[.,]\d+)?)"
_DAILY = re.compile(r"^\s*(?:/|в|за|per|a|một|mỗi)?\s*(?:сутк|ночь|день|day|night|ngày|đêm)", re.I)

# Порядок важен: сначала явные валюты, потом «миллионы» без валюты (во Вьетнаме это донги).
_PRICE_PATTERNS: list[tuple[str, float, re.Pattern[str]]] = [
    ("USD", 1, re.compile(r"(?:\$|usd)\s*" + _NUM, re.I)),
    ("USD", 1, re.compile(_NUM + r"\s*(?:\$|usd\b|долл\w*|дол\b|у\.?\s?е\.?|bucks)", re.I)),
    ("RUB", 1000, re.compile(_NUM + r"\s*(?:к|k|тыс\.?|тысяч\w*)\s*(?:руб\w*|р\.|₽|rub)", re.I)),
    ("RUB", 1, re.compile(_NUM + r"\s*(?:руб\w*|р\.|₽|rub\b)", re.I)),
    ("VND", 1_000_000, re.compile(
        _NUM + r"\s*(?:triệu|trieu|tr\b|млн\w*|миллион\w*|mil\b|million\w*|mln\b)", re.I)),
    # «12m» — миллионы, только если рядом валюта или «/мес»: иначе это метры («35m до пляжа»)
    ("VND", 1_000_000, re.compile(
        _NUM + r"\s*m\b(?=\s*(?:vnd|vnđ|đ|₫|донг|/\s*(?:month|mo\b|tháng|мес)))", re.I)),
    ("VND", 1000, re.compile(_NUM + r"\s*(?:k|к|nghìn|ngàn|тыс\.?)\s*(?:vnd|vnđ|đ|донг\w*|dong)", re.I)),
    ("VND", 1, re.compile(r"₫\s*" + _NUM)),
    ("VND", 1, re.compile(_NUM + r"\s*(?:vnd|vnđ|đ|₫|донг\w*|dong\b)", re.I)),
]

_STUDIO = re.compile(r"\bstudios?\b|студи[яюией]|\bstd\b", re.I)
_ONE_ROOM = re.compile(r"однушк|однокомнатн", re.I)
_BEDROOMS = re.compile(
    r"(?<!\d)(\d)\s*-?\s*(?:br\b|bdr|bed(?:room)?s?\b|pn\b|phòng\s*ngủ|спал\w*)", re.I)
# «2к», «2-к», «2-х комнатная», «2 комнаты»; «7к донг», «5к руб» — это деньги
_ROOMS_RU = re.compile(
    r"(?<!\d)(\d)(?:-?к\b(?!\s*(?:руб|р\.|₽|донг|vnd|đ|\$|usd))|\s*-?\s*х?\s*комн\w*)", re.I)
_ROOMS_WORDS = {"двух": 2, "трех": 3, "четырех": 4}
_ROOMS_WORD_RE = re.compile(r"(двух|тр[её]х|четыр[её]х)\s*-?\s*(комнатн|спальн)", re.I)
_AREA = re.compile(r"(\d{2,4}(?:[.,]\d+)?)\s*(?:m2|m²|м2|м²|кв\.?\s*м\w*|sqm|sq\.?\s*m)", re.I)

_OFFER = re.compile(
    r"аренд|сда[мюёе]|сдаётся|сдается|\brent\b|for\s+rent|\bstudio|\d\s*br\b|bedroom|квартир|апартамент|"
    r"кондо|condo|вилл|villa|комнат|cho\s*thuê|căn\s*hộ|\bдом\b|house|apartment|спальн",
    re.I)
_DEMAND = re.compile(
    r"\bсниму\b|\bищу\b|\bищем\b|в\s+поиске|looking\s+for|\bneed\s+(?:a|an)\b|cần\s*thuê|\bнужн[аоы]\s+(?:квартир|жиль|студи)",
    re.I)

_HINT_BEFORE = re.compile(r"цен|стоим|price|giá|аренд|\brent", re.I)
_DEPOSIT = re.compile(r"депозит|залог|deposit|đặt\s*cọc|\bcọc", re.I)
_MONTHLY_AFTER = re.compile(r"^\s*(?:/|в|за|per|a|một|mỗi)?\s*(?:мес|month|mo\b|tháng)", re.I)

MIN_USD, MAX_USD = 50, 30_000


@dataclass
class Normalized:
    city: str | None
    price_raw: str | None
    price_amount: float | None
    price_currency: str | None
    price_usd: int | None
    bedrooms: int | None
    area_m2: float | None
    is_offer: bool


def parse_number(s: str) -> float:
    s = s.replace(" ", " ").strip()
    if re.fullmatch(r"\d{1,3}(?:[ .,]\d{3})+", s):
        return float(re.sub(r"[ .,]", "", s))
    return float(s.replace(",", "."))


def to_usd(amount: float, currency: str, settings: Settings) -> float:
    if currency == "USD":
        return amount
    if currency == "VND":
        return amount / settings.usd_vnd
    if currency == "RUB":
        return amount / settings.usd_rub
    raise ValueError(currency)


def parse_price(text: str, settings: Settings) -> tuple[float, str, str] | None:
    """(сумма, валюта, исходный фрагмент) — первая правдоподобная месячная цена.

    Цены «за сутки» пропускаются: бот про долгосрочную аренду, депозит — тоже. Если
    правдоподобных кандидатов несколько, берётся помеченный «/мес» или «цена», «giá».
    """
    candidates: list[tuple[int, int, float, str, str]] = []
    for currency, mult, rx in _PRICE_PATTERNS:
        for m in rx.finditer(text):
            if any(s <= m.start() < e for s, e, *_ in candidates):
                continue  # фрагмент уже разобран более точным шаблоном
            if _DAILY.match(text[m.end():m.end() + 12]):
                continue
            try:
                amount = parse_number(m.group(1)) * mult
            except ValueError:
                continue
            usd = to_usd(amount, currency, settings)
            if MIN_USD <= usd <= MAX_USD:
                candidates.append((m.start(), m.end(), amount, currency, m.group(0).strip()))
    candidates.sort(key=lambda c: c[0])
    preferred, plain = [], []
    for start, end, amount, currency, raw in candidates:
        before = text[max(0, start - 30):start]
        hint = max((m.end() for m in _HINT_BEFORE.finditer(before)), default=-1)
        deposit = max((m.end() for m in _DEPOSIT.finditer(before)), default=-1)
        if deposit > hint:
            continue
        if hint >= 0 or _MONTHLY_AFTER.match(text[end:end + 12]):
            preferred.append((amount, currency, raw))
        else:
            plain.append((amount, currency, raw))
    best = preferred or plain
    return best[0] if best else None


def _rooms_to_bedrooms(rooms: int) -> int:
    """По-русски «2-комнатная» — спальня и гостиная, то есть одна спальня."""
    return max(rooms - 1, 1)


def parse_bedrooms(text: str) -> int | None:
    for m in _BEDROOMS.finditer(text):
        if 0 < int(m.group(1)) < 10:
            return int(m.group(1))
    m = _ROOMS_WORD_RE.search(text)
    if m:
        n = _ROOMS_WORDS[m.group(1).lower().replace("ё", "е")]
        return n if m.group(2).lower().startswith("спальн") else _rooms_to_bedrooms(n)
    for m in _ROOMS_RU.finditer(text):
        if 0 < int(m.group(1)) < 10:
            return _rooms_to_bedrooms(int(m.group(1)))
    if _ONE_ROOM.search(text):
        return 1
    if _STUDIO.search(text):
        return 0
    return None


def parse_area(text: str) -> float | None:
    m = _AREA.search(text)
    if not m:
        return None
    area = float(m.group(1).replace(",", "."))
    return area if 8 <= area <= 2000 else None


def is_rental_offer(text: str) -> bool:
    """Предложение аренды, а не поиск жилья. Спрос ищем в начале поста: «ищу/сниму» в
    конце длинного объявления обычно означает «ищу арендатора»."""
    if not _OFFER.search(text):
        return False
    return not _DEMAND.search(text[:160])


def normalize(raw: RawListing, settings: Settings) -> Normalized:
    text = f"{raw.title}\n{raw.text}".strip()

    price_amount, price_currency, price_raw = raw.price_amount, raw.price_currency, raw.price_raw
    if price_amount is None:
        # Поле цены источника (Facebook, Batdongsan) надёжнее текста, где есть депозит и коммуналка
        parsed = parse_price(raw.price_raw, settings) if raw.price_raw else None
        parsed = parsed or parse_price(text, settings)
        if parsed:
            price_amount, price_currency, price_raw = parsed

    price_usd = None
    if price_amount is not None and price_currency:
        usd = to_usd(price_amount, price_currency, settings)
        price_usd = round(usd) if MIN_USD <= usd <= MAX_USD else None

    bedrooms = raw.bedrooms if raw.bedrooms is not None else parse_bedrooms(text)
    area = raw.area_m2 if raw.area_m2 is not None else parse_area(text)
    city = raw.city or detect_city(text)
    # Порталы отдают только предложения; текст из чатов и групп проверяем.
    is_offer = True if raw.source in ("chotot", "batdongsan") else is_rental_offer(text)
    return Normalized(city, price_raw, price_amount, price_currency, price_usd, bedrooms, area, is_offer)
