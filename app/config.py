from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Annotated, Any

from pydantic import field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

CommaList = Annotated[list[str], NoDecode]


class Settings(BaseSettings):
    """Все настройки — из окружения или файла .env (см. .env.example)."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore",
                                      env_ignore_empty=True)

    # --- инфраструктура ---
    database_url: str = "postgresql+asyncpg://apart:apart@localhost:5433/apart"
    redis_url: str = "redis://localhost:6380/0"
    log_level: str = "INFO"
    media_dir: Path = Path("data/media")
    media_ttl_days: int = 7
    web_host: str = "0.0.0.0"
    web_port: int = 8080

    # --- бот ---
    bot_token: str = ""
    admin_ids: Annotated[list[int], NoDecode] = []
    sub_price_stars: int = 250
    sub_days: int = 30
    trial_days: int = 3
    max_filters: int = 5
    support_contact: str = ""

    # --- Telegram userbot (MTProto) ---
    tg_api_id: int = 0
    tg_api_hash: str = ""
    tg_sessions: CommaList = []  # StringSession, пул 3–5 аккаунтов
    tg_chats: CommaList = []  # "@chat" или "@chat:nha_trang" — город по умолчанию для чата
    tg_autojoin: bool = True
    tg_backfill_limit: int = 50

    # --- Facebook (выключен по умолчанию, см. README) ---
    fb_enabled: bool = False
    fb_state_file: Path = Path("data/fb_state.json")  # сессия аккаунта владельца (storage_state)
    fb_headless: bool = True
    fb_marketplace_url: str = (
        "https://www.facebook.com/marketplace/category/propertyrentals"
        "?exact=false&latitude={lat}&longitude={lon}&radius={radius}"
    )
    fb_radius_km: int = 20
    fb_scrolls: int = 4
    fb_pause_h: int = 12  # пауза после стены входа или проверки аккаунта

    # --- порталы ---
    chotot_enabled: bool = True
    batdongsan_enabled: bool = False  # сайт закрыт Cloudflare для автоматических клиентов
    batdongsan_pages: int = 1

    # --- интервалы опроса, секунды ---
    chotot_interval: int = 300
    batdongsan_interval: int = 900
    facebook_interval: int = 1800

    # --- общие ---
    proxy: str = ""  # исходящий прокси http://user:pass@host:port, если нужен
    user_agent: str = "ApartParserBot/0.1"
    cities: CommaList = ["nha_trang", "da_nang", "hcmc", "hanoi"]

    # --- LLM для разбора свободного текста (OpenAI-совместимый API: DeepSeek, OpenAI) ---
    llm_api_url: str = "https://api.deepseek.com/v1"
    llm_api_key: str = ""
    llm_model: str = "deepseek-chat"

    # --- курсы к доллару (сколько единиц валюты за 1 USD) ---
    usd_vnd: float = 26300
    usd_rub: float = 81

    @field_validator("tg_sessions", "tg_chats", "cities", "admin_ids", mode="before")
    @classmethod
    def _split_commas(cls, v: Any) -> Any:
        if isinstance(v, str):
            return [part.strip() for part in v.split(",") if part.strip()]
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings()
