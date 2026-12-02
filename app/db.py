from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (
    ARRAY, BigInteger, DateTime, Double, ForeignKey, Index, Integer, SmallInteger, String, Text,
    UniqueConstraint, false, func, text, true,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    type_annotation_map = {datetime: DateTime(timezone=True), dict[str, Any]: JSONB}


class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)  # id в Telegram
    username: Mapped[str | None] = mapped_column(String(64))
    first_name: Mapped[str | None] = mapped_column(String(128))
    language_code: Mapped[str | None] = mapped_column(String(16))
    active_until: Mapped[datetime | None]  # пробный период или оплаченная подписка
    expiry_notified_for: Mapped[datetime | None]  # для какого active_until уже напомнили
    is_blocked: Mapped[bool] = mapped_column(default=False, server_default=false())
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


class SearchFilter(Base):
    __tablename__ = "filters"
    __table_args__ = (Index("ix_filters_city_active", "city", "is_active"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), index=True)
    city: Mapped[str] = mapped_column(String(32))
    price_min_usd: Mapped[int | None]
    price_max_usd: Mapped[int | None]
    rooms_min: Mapped[int | None]  # 0 — студия
    rooms_max: Mapped[int | None]
    is_active: Mapped[bool] = mapped_column(default=True, server_default=true())
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


class Listing(Base):
    __tablename__ = "listings"
    __table_args__ = (
        UniqueConstraint("source", "source_id", name="uq_listings_source"),
        Index("ix_listings_city_scraped", "city", "scraped_at"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source: Mapped[str] = mapped_column(String(32))
    source_id: Mapped[str] = mapped_column(String(160))
    url: Mapped[str] = mapped_column(Text)
    city: Mapped[str | None] = mapped_column(String(32))
    district: Mapped[str | None] = mapped_column(String(160))
    title: Mapped[str] = mapped_column(Text, default="", server_default="")
    description: Mapped[str] = mapped_column(Text, default="", server_default="")
    price_raw: Mapped[str | None] = mapped_column(String(160))
    price_amount: Mapped[float | None] = mapped_column(Double)
    price_currency: Mapped[str | None] = mapped_column(String(3))
    price_usd: Mapped[int | None]
    bedrooms: Mapped[int | None] = mapped_column(SmallInteger)
    area_m2: Mapped[float | None] = mapped_column(Double)
    photos: Mapped[list[str]] = mapped_column(ARRAY(Text), default=list, server_default=text("'{}'"))
    tg_file_id: Mapped[str | None] = mapped_column(Text)  # кеш file_id первой фотографии после отправки
    seller_id: Mapped[str | None] = mapped_column(String(160))
    seller_url: Mapped[str | None] = mapped_column(Text)
    posted_at: Mapped[datetime | None]
    scraped_at: Mapped[datetime] = mapped_column(server_default=func.now())
    simhash: Mapped[int | None] = mapped_column(BigInteger)
    phash: Mapped[int | None] = mapped_column(BigInteger)
    duplicate_of_id: Mapped[int | None] = mapped_column(ForeignKey("listings.id", ondelete="SET NULL"))
    # new → duplicate | dispatched
    status: Mapped[str] = mapped_column(String(16), default="new", server_default="new")
    raw: Mapped[dict[str, Any]] = mapped_column(default=dict, server_default=text("'{}'::jsonb"))


class Delivery(Base):
    __tablename__ = "deliveries"
    __table_args__ = (UniqueConstraint("user_id", "listing_id", name="uq_deliveries_user_listing"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"))
    listing_id: Mapped[int] = mapped_column(ForeignKey("listings.id", ondelete="CASCADE"), index=True)
    filter_id: Mapped[int | None] = mapped_column(ForeignKey("filters.id", ondelete="SET NULL"))
    # pending → sending → sent | failed
    status: Mapped[str] = mapped_column(String(16), default="pending", server_default="pending")
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    claimed_at: Mapped[datetime | None]  # когда взята в отправку: зависшую в sending можно подобрать
    sent_at: Mapped[datetime | None]


class Payment(Base):
    __tablename__ = "payments"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), index=True)
    # Уникальность charge id — основа идемпотентности: повтор апдейта не продлит подписку дважды
    telegram_charge_id: Mapped[str] = mapped_column(String(255), unique=True)
    provider_charge_id: Mapped[str | None] = mapped_column(String(255))
    currency: Mapped[str] = mapped_column(String(8))
    amount: Mapped[int]
    days: Mapped[int]
    payload: Mapped[str] = mapped_column(String(255))
    status: Mapped[str] = mapped_column(String(16), default="paid", server_default="paid")  # paid | refunded
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    refunded_at: Mapped[datetime | None]


def make_engine(url: str) -> AsyncEngine:
    return create_async_engine(url, pool_size=10, max_overflow=10, pool_pre_ping=True)


def make_sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)
