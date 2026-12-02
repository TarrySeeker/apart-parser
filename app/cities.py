from __future__ import annotations

import re
from dataclasses import dataclass


@dataclass(frozen=True)
class City:
    slug: str
    name_ru: str
    lat: float
    lon: float
    chotot_region: int
    chotot_area: int | None  # Нячанг — район внутри провинции Khánh Hòa
    bds_slug: str  # окончание адреса раздела на batdongsan.com.vn
    patterns: tuple[str, ...]


CITIES: dict[str, City] = {
    c.slug: c
    for c in (
        City(
            "nha_trang", "Нячанг", 12.2388, 109.1967, 7044, 704401, "nha-trang-kh",
            (r"nha\s*trang", r"нь?ячанг", r"нья\s*чанг", r"khánh\s*hòa", r"cam\s*ranh"),
        ),
        City(
            "da_nang", "Дананг", 16.0544, 108.2022, 3017, None, "da-nang",
            (r"đà\s*nẵng", r"da\s*nang", r"danang", r"дананг", r"да\s*нанг", r"хойан", r"hoi\s*an"),
        ),
        City(
            "hcmc", "Хошимин", 10.8231, 106.6297, 13000, None, "tp-hcm",
            (r"h[oồ]\s*ch[ií]\s*minh", r"\bhcmc?\b", r"s[aà]i\s*g[oò]n", r"хошимин", r"сайгон", r"\bсгн\b",
             r"thảo\s*điền", r"thao\s*dien", r"тхао\s*дьен"),
        ),
        City(
            "hanoi", "Ханой", 21.0285, 105.8542, 12000, None, "ha-noi",
            (r"hà\s*nội", r"ha\s*noi", r"hanoi", r"ханой", r"tây\s*hồ", r"tay\s*ho"),
        ),
    )
}

_CITY_RE = [(slug, re.compile("|".join(c.patterns), re.IGNORECASE)) for slug, c in CITIES.items()]


def detect_city(text: str) -> str | None:
    """Город по первому упоминанию в тексте."""
    best: tuple[int, str] | None = None
    for slug, rx in _CITY_RE:
        m = rx.search(text)
        if m and (best is None or m.start() < best[0]):
            best = (m.start(), slug)
    return best[1] if best else None


def city_name(slug: str | None) -> str:
    return CITIES[slug].name_ru if slug in CITIES else "—"
