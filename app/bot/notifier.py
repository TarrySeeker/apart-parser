"""Отправка уведомлений из stream:push с соблюдением лимитов Telegram.

Доставка захватывается атомарно (pending → sending), поэтому повтор сообщения очереди
не пришлёт объявление дважды. Если процесс погиб посреди отправки, доставка висит в
sending; через STUCK_AFTER её можно взять снова (риск редкого дубля лучше потери). Лимиты: ~25 сообщений в секунду на бота и не чаще
раза в секунду в один чат (токен-бакеты в Redis).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.types import FSInputFile, LinkPreviewOptions, Message
from sqlalchemy import and_, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.billing import now
from app.bot import keyboards as kb
from app.bot import texts
from app.db import Delivery, Listing, User
from app.infra import RateLimiter

log = logging.getLogger(__name__)

STUCK_AFTER = timedelta(minutes=10)


class DeliveryBusy(Exception):
    """Доставку сейчас отправляет другой обработчик — сообщение очереди повторится позже."""


class Notifier:
    def __init__(self, bot: Bot, sessionmaker: async_sessionmaker[AsyncSession], limiter: RateLimiter) -> None:
        self.bot = bot
        self.sessionmaker = sessionmaker
        self.limiter = limiter

    async def handle(self, payload: dict[str, Any]) -> None:
        if payload.get("type") == "listing":
            await self._send_listing(int(payload["delivery_id"]))
        elif payload.get("type") == "text":
            await self._send_text(int(payload["user_id"]), payload["text"])

    async def _set_status(self, delivery_id: int, status: str, *, block_user: int | None = None) -> None:
        async with self.sessionmaker() as s, s.begin():
            values: dict[str, Any] = {"status": status}
            if status == "sent":
                values["sent_at"] = now()
            await s.execute(update(Delivery).where(Delivery.id == delivery_id).values(**values))
            if block_user:
                await s.execute(update(User).where(User.id == block_user).values(is_blocked=True))

    async def _send_listing(self, delivery_id: int) -> None:
        async with self.sessionmaker() as s, s.begin():
            row = (await s.execute(
                update(Delivery)
                .where(Delivery.id == delivery_id,
                       or_(Delivery.status == "pending",
                           and_(Delivery.status == "sending", Delivery.claimed_at < now() - STUCK_AFTER)))
                .values(status="sending", claimed_at=now())
                .returning(Delivery.user_id, Delivery.listing_id))).first()
            if row is None:
                status = await s.scalar(select(Delivery.status).where(Delivery.id == delivery_id))
                if status == "sending":
                    raise DeliveryBusy(delivery_id)
                return  # уже отправлено, отклонено или удалено
            listing = await s.get(Listing, row.listing_id)
        if listing is None:
            await self._set_status(delivery_id, "failed")
            return
        try:
            msg = await self._deliver(row.user_id, listing)
        except TelegramForbiddenError:
            await self._set_status(delivery_id, "failed", block_user=row.user_id)
            return
        except TelegramBadRequest as e:
            log.warning("не доставлено %s → %s: %s", listing.id, row.user_id, e)
            await self._set_status(delivery_id, "failed")
            return
        except Exception:
            await self._set_status(delivery_id, "pending")  # очередь повторит
            raise
        await self._set_status(delivery_id, "sent")
        if msg.photo and not listing.tg_file_id:
            async with self.sessionmaker() as s, s.begin():
                await s.execute(update(Listing).where(Listing.id == listing.id, Listing.tg_file_id.is_(None))
                                .values(tg_file_id=msg.photo[-1].file_id))

    def _photo(self, listing: Listing) -> str | FSInputFile | None:
        if listing.tg_file_id:
            return listing.tg_file_id
        for p in listing.photos or []:
            if p.startswith("file:"):
                if Path(p[5:]).exists():
                    return FSInputFile(p[5:])
            elif p.startswith("http"):
                return p
        return None

    async def _throttle(self, chat_id: int) -> None:
        await self.limiter.acquire("tg:global", rate=25, capacity=25)
        await self.limiter.acquire(f"tg:chat:{chat_id}", rate=1, capacity=3)

    async def _deliver(self, chat_id: int, listing: Listing) -> Message:
        markup = kb.listing(listing)
        photo = self._photo(listing)
        for _attempt in range(5):
            await self._throttle(chat_id)
            try:
                if photo is not None:
                    try:
                        return await self.bot.send_photo(chat_id, photo, caption=texts.listing_caption(listing),
                                                         reply_markup=markup)
                    except TelegramBadRequest as e:
                        if "chat not found" in str(e).lower():
                            raise
                        log.info("фото #%d не отправилось (%s), шлю текстом", listing.id, e)
                        photo = None
                        continue
                return await self.bot.send_message(chat_id, texts.listing_caption(listing, limit=4096),
                                                   reply_markup=markup,
                                                   link_preview_options=LinkPreviewOptions(is_disabled=True))
            except TelegramRetryAfter as e:
                await asyncio.sleep(e.retry_after + 1)
        raise RuntimeError(f"не удалось отправить #{listing.id} пользователю {chat_id}")

    async def _send_text(self, chat_id: int, text: str) -> None:
        await self._throttle(chat_id)
        try:
            await self.bot.send_message(chat_id, text)
        except TelegramForbiddenError:
            async with self.sessionmaker() as s, s.begin():
                await s.execute(update(User).where(User.id == chat_id).values(is_blocked=True))
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
            raise


async def remind_expiring(sessionmaker: async_sessionmaker[AsyncSession],
                          send: Callable[[int, str], Awaitable[Any]] | None = None) -> list[tuple[int, str]]:
    """Пользователи, у которых доступ кончается в ближайшие сутки и которым ещё не напомнили.

    send вызывается внутри транзакции до отметки: если отправка в очередь упала,
    отметки откатятся и напоминание уйдёт на следующем проходе.
    """
    out = []
    async with sessionmaker() as s, s.begin():
        users = (await s.scalars(select(User).where(
            User.is_blocked.is_(False),
            User.active_until > now(),
            User.active_until <= now() + timedelta(days=1),
            (User.expiry_notified_for.is_(None)) | (User.expiry_notified_for != User.active_until),
        ).with_for_update(skip_locked=True))).all()
        for u in users:
            msg = (f"Доступ к уведомлениям заканчивается {texts.fmt_date(u.active_until)}. "
                   f"Продлить — «{texts.BTN_SUB}» или /subscribe.")
            if send is not None:
                await send(u.id, msg)
            u.expiry_notified_for = u.active_until
            out.append((u.id, msg))
    return out
