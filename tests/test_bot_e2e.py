"""Сквозные тесты бота без настоящего токена и без сети.

Bot получает подставную сессию FakeTelegramSession: она записывает каждый вызов Bot API
(метод и параметры — в том виде, в каком их сериализовала бы настоящая сессия) и отвечает
JSON-ом, который проходит тот же разбор `check_response`, что и ответ Telegram. Ошибки
(403, 400) задаются заранее и превращаются aiogram в настоящие TelegramForbiddenError /
TelegramBadRequest. Сессия также проверяет то, что проверил бы Telegram: разметку HTML,
длину подписи и текста, «message is not modified» при правке.

Апдейты подаются через dp.feed_update; FSM — MemoryStorage; Postgres и Redis — настоящие
из tests/conftest.py (TEST_DATABASE_URL / TEST_REDIS_URL).
"""

from __future__ import annotations

import asyncio
import itertools
import json
import re
import time
from dataclasses import dataclass, field
from datetime import timedelta
from html.parser import HTMLParser
from typing import Any

import pytest
from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.base import BaseSession
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.methods import TelegramMethod
from aiogram.types import Update
from sqlalchemy import func, select, update

from app.billing import now
from app.bot import texts
from app.bot.handlers import NewFilter, router
from app.bot.keyboards import FilterCb
from app.bot.notifier import DeliveryBusy, Notifier
from app.db import Delivery, Listing, Payment, SearchFilter, User
from app.infra import RateLimiter

BOT_TOKEN = "123456789:AAFakeTokenOnlyForTests_xxxxxxxxxxxx"  # формат валиден, в сеть не уходит
ADMIN_ID = 900_001
ALICE = 700_001
BOB = 700_002
CAROL = 700_003

# ---------------------------------------------------------------------------
# Подставная сессия Bot API
# ---------------------------------------------------------------------------

_TG_TAGS = {"b", "strong", "i", "em", "u", "ins", "s", "strike", "del", "a", "code", "pre",
            "span", "tg-spoiler", "tg-emoji", "blockquote"}
_BAD_AMP = re.compile(r"&(?!(?:lt|gt|amp|quot|#\d+|#x[0-9a-fA-F]+);)")
_BAD_LT = re.compile(r"<(?!/?[a-zA-Z][\w-]*[\s/>])")


class _TgHtml(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.stack: list[str] = []

    def handle_starttag(self, tag: str, attrs: Any) -> None:
        if tag not in _TG_TAGS:
            raise ValueError(f'unsupported start tag "{tag}"')
        self.stack.append(tag)

    def handle_endtag(self, tag: str) -> None:
        if not self.stack or self.stack[-1] != tag:
            raise ValueError(f'unmatched end tag "{tag}"')
        self.stack.pop()

    def handle_data(self, data: str) -> None:
        self.parts.append(data)


def tg_visible_text(source: str) -> str:
    """Текст после разбора parse_mode=HTML по правилам Telegram; ValueError — «can't parse entities»."""
    if m := _BAD_AMP.search(source):
        raise ValueError(f"bare & at byte offset {m.start()}")
    if m := _BAD_LT.search(source):
        raise ValueError(f"bare < at byte offset {m.start()}")
    p = _TgHtml()
    p.feed(source)
    p.close()
    if p.stack:
        raise ValueError(f'can\'t find end tag corresponding to start tag "{p.stack[-1]}"')
    return "".join(p.parts)


def utf16_len(text: str) -> int:
    """Длина так, как её считает Telegram (как и смещения entities) — в единицах UTF-16."""
    return len(text.encode("utf-16-le")) // 2


@dataclass
class Call:
    method: str
    params: dict[str, Any]
    files: dict[str, Any] = field(default_factory=dict)
    result: Any = None
    error: str | None = None

    @property
    def text(self) -> str:
        return self.params.get("text") or self.params.get("caption") or ""

    def buttons(self) -> dict[str, str]:
        """Текст кнопки → callback_data (или url) для inline-клавиатуры."""
        rm = self.params.get("reply_markup") or {}
        return {b["text"]: b.get("callback_data") or b.get("url")
                for row in rm.get("inline_keyboard", []) for b in row}


class _ApiError(Exception):
    def __init__(self, status: int, description: str) -> None:
        super().__init__(description)
        self.status = status
        self.description = description


class FakeTelegramSession(BaseSession):
    """Записывает вызовы Bot API и отвечает правдоподобными объектами. В сеть не ходит."""

    def __init__(self) -> None:
        super().__init__()
        self.calls: list[Call] = []
        self._failures: dict[str, list[tuple[int, str, dict[str, Any] | None]]] = {}
        self._ids = itertools.count(5000)
        self._messages: dict[tuple[int, int], dict[str, Any]] = {}

    # --- управление из теста ---

    def fail(self, api_method: str, status: int, description: str, *, times: int = 1,
             parameters: dict[str, Any] | None = None) -> None:
        self._failures.setdefault(api_method, []).extend([(status, description, parameters)] * times)

    def of(self, api_method: str) -> list[Call]:
        return [c for c in self.calls if c.method == api_method]

    # --- BaseSession ---

    async def close(self) -> None:
        pass

    async def stream_content(self, url: str, headers: dict[str, Any] | None = None, timeout: int = 30,
                             chunk_size: int = 65536, raise_for_status: bool = True):  # pragma: no cover
        raise AssertionError(f"бот пытается скачать файл {url} — в тестах сети нет")
        yield b""

    async def make_request(self, bot: Bot, method: TelegramMethod[Any], timeout: int | None = None) -> Any:
        name = method.__api_method__
        files: dict[str, Any] = {}
        params: dict[str, Any] = {}
        for key, value in method.model_dump(warnings=False).items():
            prepared = self.prepare_value(value, bot=bot, files=files, _dumps_json=False)
            if prepared is not None:
                params[key] = prepared
        call = Call(name, params, files)
        self.calls.append(call)

        status, body = 200, None
        queued = self._failures.get(name)
        if queued:
            status, description, parameters = queued.pop(0)
            body = {"ok": False, "error_code": status, "description": description}
            if parameters:
                body["parameters"] = parameters
        else:
            try:
                call.result = self._result(bot, name, params)
                body = {"ok": True, "result": call.result}
            except _ApiError as e:
                status = e.status
                body = {"ok": False, "error_code": e.status, "description": e.description}
        if not body["ok"]:
            call.error = body["description"]
        response = self.check_response(bot, method, status, json.dumps(body))
        return response.result

    # --- ответы Telegram ---

    def _check_markup(self, params: dict[str, Any], key: str, limit: int) -> None:
        source = params.get(key) or ""
        if params.get("parse_mode") == "HTML":
            try:
                visible = tg_visible_text(source)
            except ValueError as e:
                raise _ApiError(400, f"Bad Request: can't parse entities: {e}") from None
        else:
            visible = source
        if key == "text" and not visible.strip():
            raise _ApiError(400, "Bad Request: message text is empty")
        if utf16_len(visible) > limit:
            raise _ApiError(400, "Bad Request: message caption is too long" if key == "caption"
                            else "Bad Request: message is too long")

    def _message(self, bot: Bot, chat_id: int, **content: Any) -> dict[str, Any]:
        msg = {"message_id": next(self._ids), "date": int(time.time()),
               "chat": {"id": chat_id, "type": "private"},
               "from": {"id": bot.id, "is_bot": True, "first_name": "Apart", "username": "apart_test_bot"},
               **{k: v for k, v in content.items() if v is not None}}
        self._messages[(chat_id, msg["message_id"])] = msg
        return msg

    @staticmethod
    def _inline(params: dict[str, Any]) -> dict[str, Any] | None:
        rm = params.get("reply_markup")
        return rm if rm and "inline_keyboard" in rm else None

    def _result(self, bot: Bot, name: str, p: dict[str, Any]) -> Any:
        if name == "sendMessage":
            self._check_markup(p, "text", 4096)
            return self._message(bot, p["chat_id"], text=p["text"], reply_markup=self._inline(p))
        if name == "sendPhoto":
            self._check_markup(p, "caption", 1024)
            photo = p["photo"]
            n = next(self._ids)
            big = photo if not photo.startswith(("http://", "https://", "attach://")) else f"AgACAgFAKE{n}"
            sizes = [{"file_id": f"{big}_s", "file_unique_id": f"u{n}s", "width": 90, "height": 67},
                     {"file_id": big, "file_unique_id": f"u{n}", "width": 1280, "height": 960}]
            return self._message(bot, p["chat_id"], photo=sizes, caption=p.get("caption"),
                                 reply_markup=self._inline(p))
        if name == "editMessageText":
            self._check_markup(p, "text", 4096)
            key = (p["chat_id"], p["message_id"])
            old = self._messages.get(key)
            if old is None:
                raise _ApiError(400, "Bad Request: message to edit not found")
            new = {**old, "text": p["text"], "edit_date": int(time.time())}
            new.pop("reply_markup", None)
            if (markup := self._inline(p)) is not None:
                new["reply_markup"] = markup
            if old.get("text") == new["text"] and old.get("reply_markup") == new.get("reply_markup"):
                raise _ApiError(400, "Bad Request: message is not modified: specified new message content "
                                     "and reply markup are exactly the same as a current content and reply "
                                     "markup of the message")
            self._messages[key] = new
            return new
        if name == "sendInvoice":
            return self._message(bot, p["chat_id"], invoice={
                "title": p["title"], "description": p["description"], "start_parameter": "",
                "currency": p["currency"], "total_amount": sum(x["amount"] for x in p["prices"])})
        if name in {"answerCallbackQuery", "answerPreCheckoutQuery", "refundStarPayment", "setMyCommands",
                    "deleteMessage"}:
            return True
        if name == "getMe":
            return {"id": bot.id, "is_bot": True, "first_name": "Apart", "username": "apart_test_bot"}
        raise AssertionError(f"неожиданный вызов Bot API: {name} {p}")


# ---------------------------------------------------------------------------
# Обвязка: диспетчер, бот, отправка апдейтов
# ---------------------------------------------------------------------------


def tg_user(uid: int) -> dict[str, Any]:
    return {"id": uid, "is_bot": False, "first_name": f"Имя{uid}", "username": f"user{uid}",
            "language_code": "ru"}


@dataclass
class Harness:
    dp: Dispatcher
    bot: Bot
    api: FakeTelegramSession
    settings: Any
    sessionmaker: Any
    _seq: itertools.count = field(default_factory=lambda: itertools.count(1))

    async def feed(self, **event: Any) -> list[Call]:
        """Подать апдейт; вернуть вызовы Bot API, которые он породил."""
        start = len(self.api.calls)
        update = Update.model_validate({"update_id": next(self._seq), **event}, context={"bot": self.bot})
        await self.dp.feed_update(self.bot, update)
        return self.api.calls[start:]

    def _msg(self, uid: int, **content: Any) -> dict[str, Any]:
        return {"message_id": next(self._seq), "date": int(time.time()),
                "chat": {"id": uid, "type": "private", "first_name": f"Имя{uid}"}, "from": tg_user(uid), **content}

    async def send(self, uid: int, text: str) -> list[Call]:
        content: dict[str, Any] = {"text": text}
        if text.startswith("/"):
            content["entities"] = [{"type": "bot_command", "offset": 0, "length": len(text.split()[0])}]
        return await self.feed(message=self._msg(uid, **content))

    async def press(self, uid: int, data: str, on: Call | dict[str, Any]) -> list[Call]:
        """Нажать inline-кнопку на сообщении бота `on` (вызов sendMessage/editMessageText или словарь)."""
        message = on.result if isinstance(on, Call) else on
        assert isinstance(message, dict), f"у сообщения нет результата: {on}"
        return await self.feed(callback_query={"id": str(next(self._seq)), "from": tg_user(uid),
                                               "chat_instance": f"ci{uid}", "data": data, "message": message})

    async def pre_checkout(self, uid: int, *, amount: int, payload: str, currency: str = "XTR") -> list[Call]:
        return await self.feed(pre_checkout_query={"id": f"pcq{next(self._seq)}", "from": tg_user(uid),
                                                   "currency": currency, "total_amount": amount,
                                                   "invoice_payload": payload})

    async def pay(self, uid: int, *, charge_id: str, amount: int, payload: str) -> list[Call]:
        sp = {"currency": "XTR", "total_amount": amount, "invoice_payload": payload,
              "telegram_payment_charge_id": charge_id, "provider_payment_charge_id": ""}
        return await self.feed(message=self._msg(uid, successful_payment=sp))

    async def state(self, uid: int) -> str | None:
        return await self.dp.storage.get_state(StorageKey(bot_id=self.bot.id, chat_id=uid, user_id=uid))

    async def user(self, uid: int) -> User | None:
        async with self.sessionmaker() as s:
            return await s.get(User, uid)

    async def filters(self, uid: int) -> list[SearchFilter]:
        async with self.sessionmaker() as s:
            return list((await s.scalars(select(SearchFilter).where(SearchFilter.user_id == uid)
                                         .order_by(SearchFilter.id))).all())


def methods(calls: list[Call]) -> list[str]:
    return [c.method for c in calls]


@pytest.fixture(scope="module")
def dispatcher():
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    yield dp
    # router — синглтон модуля handlers: отцепляем, чтобы другие тесты могли подключить его снова
    dp.sub_routers.remove(router)
    router._parent_router = None


@pytest.fixture
def cfg(settings):
    return settings.model_copy(update={"admin_ids": [ADMIN_ID], "max_filters": 2, "trial_days": 3,
                                       "sub_days": 30, "sub_price_stars": 250})


@pytest.fixture
async def h(dispatcher, cfg, sessionmaker, redis) -> Harness:
    api = FakeTelegramSession()
    bot = Bot(BOT_TOKEN, session=api, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dispatcher.fsm.storage = MemoryStorage()
    dispatcher.workflow_data.update(settings=cfg, sessionmaker=sessionmaker, redis=redis)
    return Harness(dispatcher, bot, api, cfg, sessionmaker)


async def add_user(sm, uid: int, *, days: float | None = 3, **kw: Any) -> None:
    async with sm() as s:
        s.add(User(id=uid, username=f"user{uid}", active_until=now() + timedelta(days=days) if days else None, **kw))
        await s.commit()


async def add_filter(sm, uid: int, **kw: Any) -> int:
    async with sm() as s:
        f = SearchFilter(user_id=uid, **{"city": "nha_trang", "price_min_usd": 300, "price_max_usd": 500, **kw})
        s.add(f)
        await s.commit()
        return f.id


# ---------------------------------------------------------------------------
# 1. /start и пробный период
# ---------------------------------------------------------------------------


async def test_start_creates_user_with_trial_and_repeat_does_not_extend(h: Harness):
    before = now()
    calls = await h.send(ALICE, "/start")
    after = now()

    assert methods(calls) == ["sendMessage"]
    user = await h.user(ALICE)
    assert user is not None, "после /start пользователя нет в БД"
    assert before + timedelta(days=3) <= user.active_until <= after + timedelta(days=3)
    assert user.username == f"user{ALICE}" and user.first_name == f"Имя{ALICE}" and user.language_code == "ru"
    assert user.is_blocked is False

    reply = calls[0]
    assert reply.params["chat_id"] == ALICE
    assert reply.params["parse_mode"] == "HTML"
    assert f"Доступ открыт до <b>{texts.fmt_date(user.active_until)}</b>" in reply.text
    menu = [b["text"] for row in reply.params["reply_markup"]["keyboard"] for b in row]
    assert menu == [texts.BTN_NEW, texts.BTN_FILTERS, texts.BTN_SUB, texts.BTN_HELP]

    first_until = user.active_until
    await asyncio.sleep(0.01)
    calls = await h.send(ALICE, "/start")
    assert methods(calls) == ["sendMessage"]
    again = await h.user(ALICE)
    assert again.active_until == first_until, "повторный /start продлил пробный период"
    assert texts.fmt_date(first_until) in calls[0].text
    async with h.sessionmaker() as s:
        assert await s.scalar(select(func.count()).select_from(User)) == 1


# ---------------------------------------------------------------------------
# 2. Мастер фильтра
# ---------------------------------------------------------------------------


async def test_wizard_by_buttons(h: Harness):
    calls = await h.send(ALICE, texts.BTN_NEW)
    assert methods(calls) == ["sendMessage"]
    ask_city = calls[0]
    assert ask_city.text == "Какой город?"
    assert set(ask_city.buttons()) == {"Нячанг", "Дананг", "Хошимин", "Ханой"}
    assert await h.state(ALICE) == NewFilter.city.state
    assert (await h.user(ALICE)) is not None, "/new должен завести пользователя"

    calls = await h.press(ALICE, ask_city.buttons()["Дананг"], on=ask_city)
    assert methods(calls) == ["editMessageText", "answerCallbackQuery"]
    ask_budget = calls[0]
    assert ask_budget.params["message_id"] == ask_city.result["message_id"]
    assert "Город: <b>Дананг</b>" in ask_budget.text
    assert "✏️ Свой диапазон" in ask_budget.buttons()
    assert await h.state(ALICE) == NewFilter.budget.state

    calls = await h.press(ALICE, ask_budget.buttons()["$300–500"], on=ask_budget)
    assert methods(calls) == ["editMessageText", "answerCallbackQuery"]
    ask_rooms = calls[0]
    assert "Бюджет: <b>$300–500</b>" in ask_rooms.text
    assert list(ask_rooms.buttons()) == ["Студия", "1", "2", "3+", "Любое"]

    calls = await h.press(ALICE, ask_rooms.buttons()["2"], on=ask_rooms)
    assert methods(calls) == ["editMessageText", "answerCallbackQuery"]
    assert calls[0].text.startswith("Фильтр сохранён:\n✅ <b>Дананг</b> · $300–500 · 2 спальни")
    assert calls[1].params.get("text") == "Готово"
    assert await h.state(ALICE) is None

    [f] = await h.filters(ALICE)
    assert (f.city, f.price_min_usd, f.price_max_usd, f.rooms_min, f.rooms_max, f.is_active) == \
        ("da_nang", 300, 500, 2, 2, True)


async def test_wizard_custom_budget(h: Harness):
    ask_city = (await h.send(ALICE, "/new"))[0]
    ask_budget = (await h.press(ALICE, ask_city.buttons()["Нячанг"], on=ask_city))[0]

    calls = await h.press(ALICE, ask_budget.buttons()["✏️ Свой диапазон"], on=ask_budget)
    assert methods(calls) == ["editMessageText", "answerCallbackQuery"]
    assert calls[0].text.startswith("Напишите бюджет в долларах")
    assert await h.state(ALICE) == NewFilter.budget_custom.state

    calls = await h.send(ALICE, "дорого")
    assert methods(calls) == ["sendMessage"] and calls[0].text.startswith("Не понял")
    assert await h.state(ALICE) == NewFilter.budget_custom.state

    calls = await h.send(ALICE, "400-700")
    assert methods(calls) == ["sendMessage"]
    ask_rooms = calls[0]
    assert "Город: <b>Нячанг</b>\nБюджет: <b>$400–700</b>" in ask_rooms.text
    assert await h.state(ALICE) == NewFilter.rooms.state

    calls = await h.press(ALICE, ask_rooms.buttons()["Любое"], on=ask_rooms)
    assert "Нячанг</b> · $400–700 · любое число спален" in calls[0].text
    [f] = await h.filters(ALICE)
    assert (f.city, f.price_min_usd, f.price_max_usd, f.rooms_min, f.rooms_max) == ("nha_trang", 400, 700, None, None)


async def test_my_filters_button_leaves_wizard(h: Harness):
    await add_user(h.sessionmaker, ALICE)
    await add_filter(h.sessionmaker, ALICE, city="hanoi", price_min_usd=None, price_max_usd=800)

    # выход с первого шага
    ask_city = (await h.send(ALICE, texts.BTN_NEW))[0]
    calls = await h.send(ALICE, texts.BTN_FILTERS)
    assert methods(calls) == ["sendMessage"]
    assert calls[0].text.startswith("<b>Ваши фильтры</b>\n1. ✅ <b>Ханой</b> · до $800")
    assert await h.state(ALICE) is None
    # старая клавиатура городов больше не работает — мастер закрыт
    calls = await h.press(ALICE, ask_city.buttons()["Нячанг"], on=ask_city)
    assert "editMessageText" not in methods(calls)
    assert await h.state(ALICE) is None

    # выход с шага «свой диапазон», где бот ждёт текст
    ask_city = (await h.send(ALICE, texts.BTN_NEW))[0]
    ask_budget = (await h.press(ALICE, ask_city.buttons()["Хошимин"], on=ask_city))[0]
    await h.press(ALICE, ask_budget.buttons()["✏️ Свой диапазон"], on=ask_budget)
    assert await h.state(ALICE) == NewFilter.budget_custom.state
    calls = await h.send(ALICE, texts.BTN_FILTERS)
    assert methods(calls) == ["sendMessage"] and "Ваши фильтры" in calls[0].text
    assert await h.state(ALICE) is None
    assert len(await h.filters(ALICE)) == 1, "выход из мастера не должен создавать фильтр"


async def test_max_filters_limit(h: Harness):
    assert h.settings.max_filters == 2
    await add_user(h.sessionmaker, ALICE)
    await add_filter(h.sessionmaker, ALICE)

    # второй фильтр ещё можно
    ask_city = (await h.send(ALICE, texts.BTN_NEW))[0]
    ask_budget = (await h.press(ALICE, ask_city.buttons()["Ханой"], on=ask_city))[0]
    ask_rooms = (await h.press(ALICE, ask_budget.buttons()["Любой бюджет"], on=ask_budget))[0]
    await h.press(ALICE, ask_rooms.buttons()["Студия"], on=ask_rooms)
    assert len(await h.filters(ALICE)) == 2

    # третий — нет
    calls = await h.send(ALICE, texts.BTN_NEW)
    assert methods(calls) == ["sendMessage"]
    assert calls[0].text.startswith("Фильтров уже 2 — это максимум.")
    assert not calls[0].buttons()
    assert await h.state(ALICE) is None
    assert len(await h.filters(ALICE)) == 2


# ---------------------------------------------------------------------------
# 3. Мои фильтры: переключение, удаление, чужой фильтр
# ---------------------------------------------------------------------------


async def test_toggle_and_delete_filter(h: Harness):
    await add_user(h.sessionmaker, ALICE)
    fid = await add_filter(h.sessionmaker, ALICE, city="da_nang")

    listing = (await h.send(ALICE, texts.BTN_FILTERS))[0]
    assert listing.buttons() == {"⏸ Пауза №1": FilterCb(action="toggle", id=fid).pack(),
                                 "🗑 Удалить №1": FilterCb(action="del", id=fid).pack()}

    calls = await h.press(ALICE, listing.buttons()["⏸ Пауза №1"], on=listing)
    assert methods(calls) == ["editMessageText", "answerCallbackQuery"]
    assert "1. ⏸ <b>Дананг</b>" in calls[0].text and "▶️ Включить №1" in calls[0].buttons()
    [f] = await h.filters(ALICE)
    assert f.is_active is False
    paused = calls[0]

    calls = await h.press(ALICE, paused.buttons()["▶️ Включить №1"], on=paused)
    assert methods(calls) == ["editMessageText", "answerCallbackQuery"]
    [f] = await h.filters(ALICE)
    assert f.is_active is True
    resumed = calls[0]

    calls = await h.press(ALICE, resumed.buttons()["🗑 Удалить №1"], on=resumed)
    assert methods(calls) == ["editMessageText", "answerCallbackQuery"]
    assert calls[0].text == f"Фильтров пока нет. Нажмите «{texts.BTN_NEW}»."
    assert "reply_markup" not in calls[0].params
    assert await h.filters(ALICE) == []


async def test_foreign_filter_is_not_found(h: Harness):
    await add_user(h.sessionmaker, ALICE)
    await add_user(h.sessionmaker, BOB)
    alice_fid = await add_filter(h.sessionmaker, ALICE)
    bob_fid = await add_filter(h.sessionmaker, BOB, city="hcmc")
    alice_list = (await h.send(ALICE, texts.BTN_FILTERS))[0]

    for action in ("toggle", "del"):
        calls = await h.press(ALICE, FilterCb(action=action, id=bob_fid).pack(), on=alice_list)
        assert methods(calls) == ["answerCallbackQuery"], f"{action}: бот не должен трогать сообщение"
        assert calls[0].params.get("text") == "Фильтр не найден"
    calls = await h.press(ALICE, FilterCb(action="toggle", id=999_999).pack(), on=alice_list)
    assert calls[0].params.get("text") == "Фильтр не найден"

    [bob_f] = await h.filters(BOB)
    assert (bob_f.id, bob_f.is_active, bob_f.city) == (bob_fid, True, "hcmc")
    [alice_f] = await h.filters(ALICE)
    assert (alice_f.id, alice_f.is_active) == (alice_fid, True)


# ---------------------------------------------------------------------------
# 4. Подписка за Telegram Stars
# ---------------------------------------------------------------------------


async def test_subscription_payment_flow(h: Harness):
    await h.send(ALICE, "/start")
    trial_until = (await h.user(ALICE)).active_until

    status = (await h.send(ALICE, texts.BTN_SUB))[0]
    assert status.text.startswith("Подписка активна до")
    assert "30 дней — <b>250 ⭐</b>" in status.text
    [buy_btn] = status.buttons().values()

    calls = await h.press(ALICE, buy_btn, on=status)
    assert methods(calls) == ["sendInvoice", "answerCallbackQuery"]
    inv = calls[0].params
    assert inv["chat_id"] == ALICE
    assert inv["currency"] == "XTR"
    assert inv["prices"] == [{"label": "30 дней", "amount": 250}]
    assert inv["payload"] == "sub:30"
    assert not inv.get("provider_token"), "для Stars provider_token должен быть пустым"

    calls = await h.pre_checkout(ALICE, amount=250, payload="sub:30")
    assert methods(calls) == ["answerPreCheckoutQuery"]
    assert calls[0].params["ok"] is True

    for bad in ({"amount": 249, "payload": "sub:30"}, {"amount": 250, "payload": "sub:3650"},
                {"amount": 250, "payload": "sub:30", "currency": "USD"}):
        calls = await h.pre_checkout(ALICE, **bad)
        assert methods(calls) == ["answerPreCheckoutQuery"], bad
        assert calls[0].params["ok"] is False, bad
        assert calls[0].params.get("error_message"), "при отказе Telegram требует error_message"

    t0 = now()
    calls = await h.pay(ALICE, charge_id="stxCHARGE1", amount=250, payload="sub:30")
    assert methods(calls) == ["sendMessage"]
    paid_until = (await h.user(ALICE)).active_until
    assert paid_until == trial_until + timedelta(days=30), "оплата должна продлевать текущий срок, а не от сегодня"
    assert paid_until > t0 + timedelta(days=30)
    assert f"Подписка активна до <b>{texts.fmt_date(paid_until)}</b>" in calls[0].text

    # Telegram может прислать тот же апдейт повторно
    calls = await h.pay(ALICE, charge_id="stxCHARGE1", amount=250, payload="sub:30")
    assert methods(calls) == ["sendMessage"]
    assert (await h.user(ALICE)).active_until == paid_until, "повтор того же платежа продлил подписку второй раз"
    async with h.sessionmaker() as s:
        payments = (await s.scalars(select(Payment))).all()
    assert [(p.telegram_charge_id, p.user_id, p.amount, p.days, p.currency, p.status) for p in payments] == \
        [("stxCHARGE1", ALICE, 250, 30, "XTR", "paid")]


async def test_payment_after_expiry_counts_from_now(h: Harness):
    await add_user(h.sessionmaker, BOB, days=-10)
    t0 = now()
    await h.pay(BOB, charge_id="stxCHARGE2", amount=250, payload="sub:30")
    t1 = now()
    until = (await h.user(BOB)).active_until
    assert t0 + timedelta(days=30) <= until <= t1 + timedelta(days=30)


# ---------------------------------------------------------------------------
# 5. Notifier
# ---------------------------------------------------------------------------


async def add_listing(sm, **kw: Any) -> int:
    defaults = dict(source="telegram", source_id=f"src{time.monotonic_ns()}", url="https://t.me/rent_chat/101",
                    city="nha_trang", district="Ban Co", title="Студия у моря <лучшая> & недорого",
                    description="Светлая студия, кондиционер, бассейн, рядом пляж и рынок. " * 60,
                    price_usd=450, price_amount=11_250_000, price_currency="VND", bedrooms=0, area_m2=32.0,
                    photos=["https://cdn.example.invalid/p/1.jpg", "https://cdn.example.invalid/p/2.jpg"],
                    seller_url="https://t.me/landlord")
    async with sm() as s:
        listing = Listing(**{**defaults, **kw})
        s.add(listing)
        await s.commit()
        return listing.id


async def add_delivery(sm, uid: int, listing_id: int) -> int:
    async with sm() as s:
        d = Delivery(user_id=uid, listing_id=listing_id)
        s.add(d)
        await s.commit()
        return d.id


async def get(sm, model, pk):
    async with sm() as s:
        return await s.get(model, pk)


@pytest.fixture
def notifier(h: Harness, redis) -> Notifier:
    return Notifier(h.bot, h.sessionmaker, RateLimiter(redis))


async def test_notifier_recovers_delivery_stuck_in_sending(h: Harness, notifier: Notifier):
    """Бот погиб между захватом и отправкой: свежий захват не трогаем (повтор позже),
    зависший дольше STUCK_AFTER — отправляем."""
    sm = h.sessionmaker
    await add_user(sm, ALICE)
    did = await add_delivery(sm, ALICE, await add_listing(sm))
    async with sm() as s:
        await s.execute(update(Delivery).where(Delivery.id == did).values(status="sending", claimed_at=now()))
        await s.commit()
    with pytest.raises(DeliveryBusy):
        await notifier.handle({"type": "listing", "delivery_id": did})
    assert h.api.calls == []
    async with sm() as s:
        await s.execute(update(Delivery).where(Delivery.id == did).values(claimed_at=now() - timedelta(minutes=30)))
        await s.commit()
    await notifier.handle({"type": "listing", "delivery_id": did})
    assert methods(h.api.calls) == ["sendPhoto"]
    assert (await get(sm, Delivery, did)).status == "sent"


async def test_notifier_sends_photo_caches_file_id_and_is_idempotent(h: Harness, notifier: Notifier):
    sm = h.sessionmaker
    await add_user(sm, ALICE)
    await add_user(sm, BOB)
    lid = await add_listing(sm)
    did = await add_delivery(sm, ALICE, lid)

    await notifier.handle({"type": "listing", "delivery_id": did})
    assert methods(h.api.calls) == ["sendPhoto"]
    call = h.api.calls[0]
    assert call.error is None, call.error
    assert call.params["chat_id"] == ALICE
    assert call.params["photo"] == "https://cdn.example.invalid/p/1.jpg"
    assert call.params["parse_mode"] == "HTML"
    visible = tg_visible_text(call.params["caption"])
    assert len(visible) <= 1024 and utf16_len(visible) <= 1024
    assert "Студия у моря <лучшая> & недорого" in visible
    assert visible.endswith("Источник: Telegram")
    assert call.buttons() == {"Открыть объявление": "https://t.me/rent_chat/101",
                              "Написать автору": "https://t.me/landlord"}

    delivery = await get(sm, Delivery, did)
    assert delivery.status == "sent" and delivery.sent_at is not None
    file_id = call.result["photo"][-1]["file_id"]
    assert (await get(sm, Listing, lid)).tg_file_id == file_id

    # повтор того же сообщения очереди — ничего не отправляет
    await notifier.handle({"type": "listing", "delivery_id": did})
    assert len(h.api.calls) == 1
    assert (await get(sm, Delivery, did)).status == "sent"

    # другому пользователю то же объявление уходит по кешированному file_id
    did_bob = await add_delivery(sm, BOB, lid)
    await notifier.handle({"type": "listing", "delivery_id": did_bob})
    assert methods(h.api.calls) == ["sendPhoto", "sendPhoto"]
    assert h.api.calls[1].params["photo"] == file_id
    assert (await get(sm, Delivery, did_bob)).status == "sent"


async def test_notifier_blocked_user(h: Harness, notifier: Notifier):
    sm = h.sessionmaker
    await add_user(sm, CAROL)
    lid = await add_listing(sm)
    did = await add_delivery(sm, CAROL, lid)
    h.api.fail("sendPhoto", 403, "Forbidden: bot was blocked by the user")

    await notifier.handle({"type": "listing", "delivery_id": did})
    assert methods(h.api.calls) == ["sendPhoto"]
    assert (await get(sm, Delivery, did)).status == "failed"
    assert (await get(sm, User, CAROL)).is_blocked is True
    assert (await get(sm, Listing, lid)).tg_file_id is None


async def test_notifier_bad_photo_falls_back_to_text(h: Harness, notifier: Notifier):
    sm = h.sessionmaker
    await add_user(sm, BOB)
    lid = await add_listing(sm)
    did = await add_delivery(sm, BOB, lid)
    h.api.fail("sendPhoto", 400, "Bad Request: wrong file identifier/HTTP URL specified")

    await notifier.handle({"type": "listing", "delivery_id": did})
    assert methods(h.api.calls) == ["sendPhoto", "sendMessage"]
    msg = h.api.calls[1]
    assert msg.error is None, msg.error
    assert msg.params["chat_id"] == BOB
    assert msg.params["link_preview_options"] == {"is_disabled": True}
    assert "Студия у моря &lt;лучшая&gt; &amp; недорого" in msg.text
    assert len(tg_visible_text(msg.text)) > 1024, "текстовый откат должен использовать лимит 4096, а не 1024"
    assert (await get(sm, Delivery, did)).status == "sent"
    assert (await get(sm, Listing, lid)).tg_file_id is None
    assert (await get(sm, User, BOB)).is_blocked is False


# ---------------------------------------------------------------------------
# 6. Админские команды
# ---------------------------------------------------------------------------


async def test_admin_commands_only_for_admins(h: Harness):
    sm = h.sessionmaker
    await add_user(sm, ADMIN_ID)
    await h.send(ALICE, "/start")
    await h.pay(ALICE, charge_id="stxREFUND1", amount=250, payload="sub:30")
    paid_until = (await h.user(ALICE)).active_until
    h.api.calls.clear()

    # не админ: тишина, ничего не меняется
    for cmd in ("/stats", "/refund stxREFUND1", "/refund"):
        calls = await h.send(ALICE, cmd)
        assert calls == [], f"{cmd} от не-админа: бот ответил {methods(calls)}"
    async with sm() as s:
        assert (await s.scalar(select(Payment.status).where(Payment.telegram_charge_id == "stxREFUND1"))) == "paid"
    assert (await h.user(ALICE)).active_until == paid_until

    # админ: /stats
    calls = await h.send(ADMIN_ID, "/stats")
    assert methods(calls) == ["sendMessage"]
    assert calls[0].params["chat_id"] == ADMIN_ID
    assert calls[0].text.startswith("Пользователей: 2, с доступом: 2, оплат: 1")

    # админ: /refund с неизвестным id (без аргумента — отдельный тест ниже)
    calls = await h.send(ADMIN_ID, "/refund nope")
    assert methods(calls) == ["sendMessage"] and calls[0].text == "Платёж не найден или уже возвращён."

    # админ: /refund настоящего платежа
    calls = await h.send(ADMIN_ID, "/refund stxREFUND1")
    assert methods(calls) == ["refundStarPayment", "sendMessage"]
    assert calls[0].params == {"user_id": ALICE, "telegram_payment_charge_id": "stxREFUND1"}
    assert calls[1].text == f"Возврат 250 ⭐ пользователю {ALICE} выполнен."
    async with sm() as s:
        p = await s.scalar(select(Payment).where(Payment.telegram_charge_id == "stxREFUND1"))
    assert p.status == "refunded" and p.refunded_at is not None
    assert (await h.user(ALICE)).active_until == paid_until - timedelta(days=30)

    # повторный возврат — без обращения к Telegram
    calls = await h.send(ADMIN_ID, "/refund stxREFUND1")
    assert methods(calls) == ["sendMessage"] and calls[0].text == "Платёж не найден или уже возвращён."

    calls = await h.send(ADMIN_ID, "/stats")
    assert calls[0].text.startswith("Пользователей: 2, с доступом: 2, оплат: 0")


# ---------------------------------------------------------------------------
# Регрессии: ошибки, найденные этими тестами 30.10.2026 и исправленные в коде.
# ---------------------------------------------------------------------------


async def test_refund_usage_hint_reaches_admin(h: Harness):
    calls = await h.send(ADMIN_ID, "/refund")
    assert methods(calls) == ["sendMessage"] and calls[0].error is None
    assert "Формат: /refund" in tg_visible_text(calls[0].text)


async def test_new_filter_keeps_user_profile(h: Harness):
    await h.send(ALICE, "/start")
    assert (await h.user(ALICE)).language_code == "ru"
    await h.send(ALICE, texts.BTN_NEW)
    assert (await h.user(ALICE)).language_code == "ru", "/new стёр language_code пользователя"


async def test_filters_command_leaves_wizard(h: Harness):
    ask_city = (await h.send(ALICE, "/new"))[0]
    ask_budget = (await h.press(ALICE, ask_city.buttons()["Нячанг"], on=ask_city))[0]
    await h.press(ALICE, ask_budget.buttons()["✏️ Свой диапазон"], on=ask_budget)
    calls = await h.send(ALICE, "/filters")
    assert calls and calls[0].text.startswith("Фильтров пока нет"), f"на /filters бот ответил: {calls[0].text!r}"
    assert await h.state(ALICE) is None


async def test_double_tap_on_rooms_saves_one_filter(h: Harness):
    ask_city = (await h.send(ALICE, texts.BTN_NEW))[0]
    ask_budget = (await h.press(ALICE, ask_city.buttons()["Нячанг"], on=ask_city))[0]
    ask_rooms = (await h.press(ALICE, ask_budget.buttons()["$300–500"], on=ask_budget))[0]
    tap = ask_rooms.buttons()["1"]
    # второй апдейт падает на «message is not modified» — как в Telegram; нас интересует БД
    await asyncio.gather(h.press(ALICE, tap, on=ask_rooms), h.press(ALICE, tap, on=ask_rooms),
                         return_exceptions=True)
    saved = await h.filters(ALICE)
    assert len(saved) == 1, f"двойное нажатие сохранило {len(saved)} фильтра"


async def test_notifier_emoji_caption_fits_telegram_limit(h: Harness, notifier: Notifier):
    sm = h.sessionmaker
    await add_user(sm, ALICE)
    lid = await add_listing(sm, description="🔥 Новая студия 🌊 у моря 🏖 бассейн 🏊 спортзал 💪 " * 40)
    did = await add_delivery(sm, ALICE, lid)
    await notifier.handle({"type": "listing", "delivery_id": did})
    assert (await get(sm, Delivery, did)).status == "sent"
    first = h.api.calls[0]
    visible = tg_visible_text(first.params["caption"])
    assert methods(h.api.calls) == ["sendPhoto"], (
        f"фото отклонено: {first.error}; подпись {len(visible)} символов, {utf16_len(visible)} в UTF-16")
