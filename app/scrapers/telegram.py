"""Чаты и каналы Telegram — userbot на MTProto (Telethon), сессия в виде StringSession.

Аккаунт должен состоять в чатах (TG_AUTOJOIN=true вступит в открытые сам). Чаты
делятся между аккаунтами пула по кругу: у аккаунта лимит в 500 каналов и групп.
После перезапуска догружаются пропущенные сообщения от контрольной точки.
"""

from __future__ import annotations

import asyncio
import re
from collections import defaultdict
from collections.abc import AsyncIterator
from dataclasses import dataclass

from telethon import TelegramClient, events, utils
from telethon.sessions import StringSession
from telethon.tl.custom.message import Message
from telethon.tl.functions.channels import JoinChannelRequest

from app.cities import CITIES
from app.pipeline.normalize import is_rental_offer
from app.schemas import RawListing
from app.scrapers.base import BaseScraper

MAX_PHOTOS = 4
MAX_PHOTO_BYTES = 8 * 1024 * 1024


@dataclass
class ChatRef:
    ref: str | int
    city: str | None


_TME = re.compile(r"^(?:https?://)?t\.me/(?:s/)?(\w+)(.*)$")


def parse_chats(items: list[str]) -> list[ChatRef]:
    out = []
    for raw in items:
        raw = raw.strip()
        if m := _TME.match(raw):  # https://t.me/chat:nha_trang → @chat:nha_trang
            raw = f"@{m.group(1)}{m.group(2)}"
        if "://" in raw or raw.startswith("t.me/"):
            raise ValueError(f"ссылки-приглашения не поддерживаются: {raw}. Вступите в чат и укажите @username или id")
        ref, _, city = raw.partition(":")
        ref = ref.strip()
        city = city.strip() or None
        if city and city not in CITIES:
            raise ValueError(f"неизвестный город {city!r} у чата {ref}; допустимо: {', '.join(CITIES)}")
        out.append(ChatRef(int(ref) if ref.lstrip("-").isdigit() else ref, city))
    return out


class TelegramListener(BaseScraper):
    source = "telegram"

    def __init__(self, ctx) -> None:
        super().__init__(ctx)
        self.clients: list[TelegramClient] = []
        self.chat_city: dict[int, str | None] = {}
        self.chat_link: dict[int, str] = {}

    async def fetch(self) -> AsyncIterator[RawListing]:  # слушатель работает на событиях
        return
        yield

    def _media_dir(self):
        d = self.settings.media_dir / "telegram"
        d.mkdir(parents=True, exist_ok=True)
        return d

    async def run_forever(self, stop: asyncio.Event) -> None:
        s = self.settings
        if not (s.tg_api_id and s.tg_api_hash and s.tg_sessions):
            self.log.error("нет TG_API_ID / TG_API_HASH / TG_SESSIONS — слушатель не запущен")
            await stop.wait()
            return
        chats = parse_chats(s.tg_chats)
        per_session: dict[int, list[ChatRef]] = defaultdict(list)
        for i, chat in enumerate(chats):
            per_session[i % len(s.tg_sessions)].append(chat)

        for i, session in enumerate(s.tg_sessions):
            client = TelegramClient(StringSession(session), s.tg_api_id, s.tg_api_hash,
                                    flood_sleep_threshold=120, lang_code="ru", system_lang_code="ru")
            await client.connect()
            if not await client.is_user_authorized():
                self.log.error("сессия №%d не авторизована — создайте заново: python -m app tg-login", i + 1)
                continue
            self.clients.append(client)
            prepared = await self._prepare_chats(client, per_session[i])
            if not prepared:
                continue
            peer_ids = [peer_id for _entity, peer_id in prepared]
            # Сначала подписка на новые, потом догрузка: иначе сообщения, пришедшие за время
            # догрузки, не попадут никуда. Пересечение двух путей отсекает ключ seen.
            client.add_event_handler(self._on_message, events.NewMessage(chats=peer_ids))
            client.add_event_handler(self._on_album, events.Album(chats=peer_ids))
            for entity, peer_id in prepared:
                try:
                    await self._backfill(client, entity, peer_id)
                except Exception:
                    self.log.exception("догрузка чата %s не удалась", peer_id)

        if not self.clients:
            self.log.error("ни одна сессия не подключилась")
            await stop.wait()
            return
        self.log.info("слушаю %d чатов с %d аккаунтов", len(self.chat_city), len(self.clients))
        try:
            await stop.wait()
        finally:
            await asyncio.gather(*(c.disconnect() for c in self.clients), return_exceptions=True)

    async def _prepare_chats(self, client: TelegramClient, chats: list[ChatRef]) -> list[tuple[object, int]]:
        prepared = []
        for chat in chats:
            try:
                entity = await client.get_entity(chat.ref)
                if self.settings.tg_autojoin and getattr(entity, "left", False):
                    await client(JoinChannelRequest(entity))
                    await self.pause(5, 15)
            except Exception:
                self.log.exception("не удалось открыть чат %s", chat.ref)
                continue
            peer_id = utils.get_peer_id(entity)
            username = getattr(entity, "username", None)
            self.chat_city[peer_id] = chat.city
            self.chat_link[peer_id] = f"https://t.me/{username}" if username else f"https://t.me/c/{entity.id}"
            prepared.append((entity, peer_id))
        return prepared

    async def _backfill(self, client: TelegramClient, entity, peer_id: int) -> None:
        last = int(await self.checkpoint_get(str(peer_id)) or 0)
        groups: dict[int, list[Message]] = defaultdict(list)
        async for msg in client.iter_messages(entity, limit=self.settings.tg_backfill_limit, min_id=last):
            groups[msg.grouped_id or -msg.id].append(msg)
        for msgs in sorted(groups.values(), key=lambda g: min(m.id for m in g)):
            await self._handle(client, peer_id, sorted(msgs, key=lambda m: m.id))

    async def _on_message(self, event: events.NewMessage.Event) -> None:
        if event.message.grouped_id:
            return  # альбом придёт целиком через events.Album
        await self._safe_handle(event.client, event.chat_id, [event.message])

    async def _on_album(self, event: events.Album.Event) -> None:
        await self._safe_handle(event.client, event.chat_id, sorted(event.messages, key=lambda m: m.id))

    async def _safe_handle(self, client, peer_id: int, msgs: list[Message]) -> None:
        try:
            await self._handle(client, peer_id, msgs)
        except Exception:
            self.log.exception("ошибка разбора сообщения %s/%s", peer_id, msgs[0].id)

    async def _handle(self, client: TelegramClient, peer_id: int, msgs: list[Message]) -> None:
        head = msgs[0]
        text = next((m.message for m in msgs if m.message), "")
        source_id = f"{peer_id}:{head.id}"
        if text and is_rental_offer(text) and not await self.is_seen(source_id):
            photos = await self._download_photos(client, peer_id, msgs)
            sender = await head.get_sender()
            username = getattr(sender, "username", None)
            await self.publish(RawListing(
                source="telegram",
                source_id=source_id,
                url=f"{self.chat_link.get(peer_id, 'https://t.me')}/{head.id}",
                city=self.chat_city.get(peer_id),
                text=text,
                photos=photos,
                seller_id=str(head.sender_id) if head.sender_id else None,
                seller_url=f"https://t.me/{username}" if username else None,
                posted_at=head.date,
            ))
        # Только после публикации: упавшее сообщение догрузится после перезапуска
        await self._advance_checkpoint(peer_id, max(m.id for m in msgs))

    async def _download_photos(self, client: TelegramClient, peer_id: int, msgs: list[Message]) -> list[str]:
        """Фото, которые удалось скачать; сбой одного фото не мешает опубликовать объявление."""
        photos = []
        for m in msgs:
            if len(photos) >= MAX_PHOTOS:
                break
            if not m.photo or (m.file is not None and (m.file.size or 0) > MAX_PHOTO_BYTES):
                continue
            path = self._media_dir() / f"{peer_id}_{m.id}.jpg"
            if not path.exists():
                part = path.with_suffix(".part")
                try:
                    await client.download_media(m, file=str(part))
                    part.replace(path)
                except Exception:
                    part.unlink(missing_ok=True)
                    self.log.warning("фото %s/%s не скачалось, публикую без него", peer_id, m.id, exc_info=True)
                    continue
            photos.append(f"file:{path}")
        return photos

    async def _advance_checkpoint(self, peer_id: int, msg_id: int) -> None:
        await self.checkpoint_max(str(peer_id), msg_id)
