from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class RawListing(BaseModel):
    """Объявление в том виде, в каком его отдал скрапер. Уходит в очередь stream:raw.

    Структурные поля (цена, комнаты, площадь) заполняются, только если источник
    отдаёт их готовыми (Chotot, Batdongsan). Для Telegram и Facebook их достаёт
    нормализатор из текста.
    """

    source: str
    source_id: str
    url: str
    city: str | None = None
    title: str = ""
    text: str = ""
    price_raw: str | None = None
    price_amount: float | None = None
    price_currency: str | None = None
    bedrooms: int | None = None
    area_m2: float | None = None
    district: str | None = None
    photos: list[str] = Field(default_factory=list)  # http(s) URL или file:<путь>
    seller_id: str | None = None
    seller_url: str | None = None
    posted_at: datetime | None = None
    extra: dict[str, Any] = Field(default_factory=dict)
