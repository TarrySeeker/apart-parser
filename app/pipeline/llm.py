"""Доразбор свободного текста малой LLM (DeepSeek / GPT-4o-mini через OpenAI-совместимый API).

Зовётся, только когда регулярки не нашли город или цену, и только если задан LLM_API_KEY.
Ответы кешируются в Redis по хешу текста: одно объявление в пяти чатах — один запрос.
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

import httpx
from redis.asyncio import Redis

from app.cities import CITIES
from app.config import Settings
from app.infra import RateLimiter

log = logging.getLogger(__name__)

_SYSTEM = (
    "Ты извлекаешь данные из объявлений об аренде жилья во Вьетнаме. Ответь ТОЛЬКО JSON-объектом "
    "с ключами: is_offer (bool — это предложение сдать жильё, а не поиск), city (одно из: "
    + ", ".join(CITIES) + " или null), price_amount (число за месяц или null), "
    "price_currency (VND, USD, RUB или null), bedrooms (int, 0 — студия, или null), "
    "area_m2 (число или null), district (строка или null). «12 млн», «12tr», «12 triệu» — это "
    "12000000 VND. Не выдумывай: если данных нет — null."
)


async def llm_extract(text: str, *, settings: Settings, redis: Redis, http: httpx.AsyncClient,
                      limiter: RateLimiter) -> dict[str, Any] | None:
    if not settings.llm_api_key or len(text) < 30:
        return None
    key = "llm:" + hashlib.sha1(text.encode()).hexdigest()
    if cached := await redis.get(key):
        return json.loads(cached)
    await limiter.acquire("llm", rate=2, capacity=5)
    try:
        resp = await http.post(
            f"{settings.llm_api_url.rstrip('/')}/chat/completions",
            headers={"Authorization": f"Bearer {settings.llm_api_key}"},
            json={
                "model": settings.llm_model,
                "temperature": 0,
                "response_format": {"type": "json_object"},
                "messages": [{"role": "system", "content": _SYSTEM}, {"role": "user", "content": text[:3000]}],
            },
            timeout=30,
        )
        resp.raise_for_status()
        data = json.loads(resp.json()["choices"][0]["message"]["content"])
    except Exception:
        log.warning("LLM-разбор не удался", exc_info=True)
        return None
    if not isinstance(data, dict):
        return None
    if data.get("city") not in CITIES:
        data["city"] = None
    if data.get("price_currency") not in ("VND", "USD", "RUB"):
        data["price_amount"] = data["price_currency"] = None
    await redis.set(key, json.dumps(data, ensure_ascii=False), ex=7 * 86400)
    return data
