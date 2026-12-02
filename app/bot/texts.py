from __future__ import annotations

import re
from datetime import datetime
from html import escape, unescape

from app.cities import city_name
from app.config import Settings
from app.db import Listing, SearchFilter, User

BTN_NEW = "➕ Новый фильтр"
BTN_FILTERS = "📋 Мои фильтры"
BTN_SUB = "💳 Подписка"
BTN_HELP = "❓ Помощь"

SOURCES = {"telegram": "Telegram", "facebook": "Facebook", "chotot": "Chợ Tốt", "batdongsan": "Batdongsan"}


def fmt_date(dt: datetime | None) -> str:
    return dt.astimezone().strftime("%d.%m.%Y %H:%M") if dt else "—"


def rooms_label(n: int | None) -> str:
    if n is None:
        return "Жильё"
    if n == 0:
        return "Студия"
    if n == 1:
        return "1 спальня"
    return f"{n} спальни" if n < 5 else f"{n} спален"


def budget_label(lo: int | None, hi: int | None) -> str:
    if lo and hi:
        return f"${lo}–{hi}"
    if hi:
        return f"до ${hi}"
    if lo:
        return f"от ${lo}"
    return "любой бюджет"


def rooms_range_label(lo: int | None, hi: int | None) -> str:
    if lo is None and hi is None:
        return "любое число спален"
    if lo == hi:
        return rooms_label(lo).lower()
    if hi is None:
        return f"от {lo} спален"
    return f"{lo}–{hi} спален"


def filter_line(f: SearchFilter) -> str:
    state = "✅" if f.is_active else "⏸"
    return (f"{state} <b>{city_name(f.city)}</b> · {budget_label(f.price_min_usd, f.price_max_usd)} · "
            f"{rooms_range_label(f.rooms_min, f.rooms_max)}")


def welcome(user: User, settings: Settings) -> str:
    return (
        "Привет! Я собираю объявления об аренде жилья во Вьетнаме — из Telegram-чатов, "
        "Facebook и вьетнамских сайтов — и сразу присылаю новые, подходящие под ваш фильтр.\n\n"
        "Города: Нячанг, Дананг, Хошимин, Ханой.\n\n"
        f"Доступ открыт до <b>{fmt_date(user.active_until)}</b>. "
        "Нажмите «➕ Новый фильтр», чтобы начать."
    )


HELP = (
    "<b>Как пользоваться</b>\n"
    "1. «➕ Новый фильтр» — город, бюджет в долларах, число спален.\n"
    "2. Новые объявления приходят сразу, как появляются в источниках.\n"
    "3. «📋 Мои фильтры» — выключить или удалить фильтр.\n\n"
    "Цены в донгах и рублях пересчитываются в доллары по курсу; если цена в объявлении "
    "не указана, оно приходит только по фильтрам без бюджета.\n\n"
    "/new — новый фильтр · /filters — фильтры · /subscribe — подписка · /cancel — отмена\n"
    "/paysupport — вопросы по оплате · /terms — условия"
)


def subscription_status(user: User | None, settings: Settings, active: bool) -> str:
    head = (f"Подписка активна до <b>{fmt_date(user.active_until)}</b>." if active and user
            else "Подписка не активна — новые объявления не приходят.")
    return (f"{head}\n\n{settings.sub_days} дней — <b>{settings.sub_price_stars} ⭐</b> (Telegram Stars). "
            "Оплата продлевает текущий срок.")


def terms(settings: Settings) -> str:
    return (
        "<b>Условия</b>\n"
        f"Подписка даёт {settings.sub_days} дней уведомлений о новых объявлениях по вашим фильтрам. "
        "Объявления публикуют третьи лица — мы не проверяем их и не отвечаем за сделку. "
        "Возврат — по запросу в /paysupport, если уведомления не приходили по нашей вине."
    )


def paysupport(settings: Settings) -> str:
    contact = settings.support_contact or "администратору бота"
    return f"По вопросам оплаты и возврата напишите {escape(contact)} и приложите номер платежа из чека."


def u16len(s: str) -> int:
    """Длина так, как её считает Telegram: в единицах UTF-16 (эмодзи — две)."""
    return len(s.encode("utf-16-le")) // 2


def u16cut(s: str, limit: int) -> str:
    out, n = [], 0
    for ch in s:
        n += 2 if ord(ch) > 0xFFFF else 1
        if n > limit:
            break
        out.append(ch)
    return "".join(out)


def listing_caption(listing: Listing, limit: int = 1024) -> str:
    """Подпись в HTML. Лимит Telegram считается по видимому тексту (без тегов) в UTF-16;
    здесь меряем видимый текст с теми же правилами, теги в счёт не идут."""
    price = "цена не указана"
    if listing.price_usd:
        price = f"${listing.price_usd}/мес"
        if listing.price_currency == "VND" and listing.price_amount:
            price += f" ({listing.price_amount / 1e6:.1f} млн ₫)".replace(".0 млн", " млн")
        elif listing.price_currency == "RUB" and listing.price_amount:
            price += f" ({listing.price_amount:,.0f} ₽)".replace(",", " ")
    place = city_name(listing.city) + (f", {escape(listing.district)}" if listing.district else "")
    head = [f"🏠 <b>{rooms_label(listing.bedrooms)} · {price}</b>", f"📍 {place}"]
    if listing.area_m2:
        head.append(f"📐 {listing.area_m2:g} м²")
    if listing.title:
        head.append(f"\n<b>{escape(listing.title[:200])}</b>")
    tail = f"\n\nИсточник: {SOURCES.get(listing.source, listing.source)}"
    body = "\n".join(head)
    visible = re.sub(r"<[^>]+>", "", body)
    room = limit - u16len(unescape(visible)) - u16len(tail) - 10
    if listing.description and room > 80:
        desc = listing.description.strip()
        if u16len(desc) > room:
            desc = u16cut(desc, room - 1).rsplit(" ", 1)[0] + "…"
        body += "\n\n" + escape(desc)
    return body + tail
