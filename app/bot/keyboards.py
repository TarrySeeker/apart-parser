from __future__ import annotations

from aiogram.filters.callback_data import CallbackData
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, KeyboardButton, ReplyKeyboardMarkup
from aiogram.utils.keyboard import InlineKeyboardBuilder

from app.bot import texts
from app.cities import CITIES
from app.db import Listing, SearchFilter

NONE = -1  # «не задано» в callback_data


class CityCb(CallbackData, prefix="city"):
    slug: str


class BudgetCb(CallbackData, prefix="bud"):
    lo: int
    hi: int


class RoomsCb(CallbackData, prefix="rooms"):
    lo: int
    hi: int


class FilterCb(CallbackData, prefix="flt"):
    action: str  # toggle | del
    id: int


class BuyCb(CallbackData, prefix="buy"):
    days: int


BUDGET_CUSTOM = "bud_custom"

BUDGETS = [(NONE, 300), (300, 500), (500, 800), (800, 1200), (1200, NONE), (NONE, NONE)]
ROOMS = [("Студия", 0, 0), ("1", 1, 1), ("2", 2, 2), ("3+", 3, NONE), ("Любое", NONE, NONE)]


def main_menu() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text=texts.BTN_NEW), KeyboardButton(text=texts.BTN_FILTERS)],
                  [KeyboardButton(text=texts.BTN_SUB), KeyboardButton(text=texts.BTN_HELP)]],
        resize_keyboard=True,
    )


def cities() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for slug, city in CITIES.items():
        b.button(text=city.name_ru, callback_data=CityCb(slug=slug))
    return b.adjust(2).as_markup()


def budgets() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for lo, hi in BUDGETS:
        label = texts.budget_label(None if lo == NONE else lo, None if hi == NONE else hi)
        b.button(text=label.capitalize(), callback_data=BudgetCb(lo=lo, hi=hi))
    b.button(text="✏️ Свой диапазон", callback_data=BUDGET_CUSTOM)
    return b.adjust(3, 3, 1).as_markup()


def rooms() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for label, lo, hi in ROOMS:
        b.button(text=label, callback_data=RoomsCb(lo=lo, hi=hi))
    return b.adjust(5).as_markup()


def filters(items: list[SearchFilter]) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for i, f in enumerate(items, 1):
        b.button(text=f"{'⏸ Пауза' if f.is_active else '▶️ Включить'} №{i}", callback_data=FilterCb(action="toggle", id=f.id))
        b.button(text=f"🗑 Удалить №{i}", callback_data=FilterCb(action="del", id=f.id))
    return b.adjust(2).as_markup()


def buy(days: int, price: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text=f"Оплатить {price} ⭐ — {days} дней", callback_data=BuyCb(days=days).pack())]])


def listing(listing: Listing) -> InlineKeyboardMarkup:
    row = [InlineKeyboardButton(text="Открыть объявление", url=listing.url)]
    if listing.seller_url and listing.seller_url.startswith("https://t.me/"):
        row.append(InlineKeyboardButton(text="Написать автору", url=listing.seller_url))
    return InlineKeyboardMarkup(inline_keyboard=[row])
