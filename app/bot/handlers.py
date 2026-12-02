from __future__ import annotations

import asyncio
import logging
import re
from html import escape

from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandObject, CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, LabeledPrice, Message, PreCheckoutQuery
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app import billing
from app.bot import keyboards as kb
from app.bot import texts
from app.cities import CITIES, city_name
from app.config import Settings
from app.db import Delivery, Listing, Payment, SearchFilter, User

log = logging.getLogger(__name__)
router = Router()

Sessions = async_sessionmaker[AsyncSession]


class NewFilter(StatesGroup):
    city = State()
    budget = State()
    budget_custom = State()
    rooms = State()


def _none(v: int) -> int | None:
    return None if v == kb.NONE else v


# ---------- общее ----------

@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext, sessionmaker: Sessions, settings: Settings) -> None:
    await state.clear()
    u = message.from_user
    async with sessionmaker() as s:
        user = await billing.ensure_user(s, u.id, username=u.username, first_name=u.first_name,
                                         language_code=u.language_code, trial_days=settings.trial_days)
        await s.commit()
    await message.answer(texts.welcome(user, settings), reply_markup=kb.main_menu())


@router.message(Command("help"))
@router.message(F.text == texts.BTN_HELP)
async def cmd_help(message: Message) -> None:
    await message.answer(texts.HELP, reply_markup=kb.main_menu())


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext) -> None:
    await state.clear()
    await message.answer("Отменено.", reply_markup=kb.main_menu())


@router.message(Command("terms"))
async def cmd_terms(message: Message, settings: Settings) -> None:
    await message.answer(texts.terms(settings))


@router.message(Command("paysupport"))
async def cmd_paysupport(message: Message, settings: Settings) -> None:
    await message.answer(texts.paysupport(settings))


# ---------- новый фильтр ----------

@router.message(Command("new"))
@router.message(F.text == texts.BTN_NEW)
async def new_filter(message: Message, state: FSMContext, sessionmaker: Sessions, settings: Settings) -> None:
    async with sessionmaker() as s:
        u = message.from_user
        await billing.ensure_user(s, u.id, username=u.username, first_name=u.first_name,
                                  language_code=u.language_code, trial_days=settings.trial_days)
        count = await s.scalar(select(func.count()).where(SearchFilter.user_id == message.from_user.id))
        await s.commit()
    if count >= settings.max_filters:
        await message.answer(f"Фильтров уже {count} — это максимум. Удалите лишний в «{texts.BTN_FILTERS}».")
        return
    await state.set_state(NewFilter.city)
    await message.answer("Какой город?", reply_markup=kb.cities())


@router.message(StateFilter(NewFilter), F.text.in_({texts.BTN_FILTERS, texts.BTN_SUB}))
@router.message(StateFilter(NewFilter), Command("filters", "subscribe"))
async def leave_wizard(message: Message, state: FSMContext, sessionmaker: Sessions, settings: Settings) -> None:
    await state.clear()
    if message.text == texts.BTN_FILTERS or message.text.startswith("/filters"):
        await list_filters(message, sessionmaker)
    else:
        await subscription(message, sessionmaker, settings)


@router.callback_query(NewFilter.city, kb.CityCb.filter())
async def pick_city(cb: CallbackQuery, callback_data: kb.CityCb, state: FSMContext) -> None:
    if callback_data.slug not in CITIES:
        await cb.answer()
        return
    await state.update_data(city=callback_data.slug)
    await state.set_state(NewFilter.budget)
    await cb.message.edit_text(f"Город: <b>{city_name(callback_data.slug)}</b>\n\nБюджет в месяц, в долларах?",
                               reply_markup=kb.budgets())
    await cb.answer()


@router.callback_query(NewFilter.budget, kb.BudgetCb.filter())
async def pick_budget(cb: CallbackQuery, callback_data: kb.BudgetCb, state: FSMContext) -> None:
    await state.update_data(lo=_none(callback_data.lo), hi=_none(callback_data.hi))
    await _ask_rooms(cb.message, state, edit=True)
    await cb.answer()


@router.callback_query(NewFilter.budget, F.data == kb.BUDGET_CUSTOM)
async def budget_custom(cb: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(NewFilter.budget_custom)
    await cb.message.edit_text("Напишите бюджет в долларах: «400-700», «до 600» или «от 500».")
    await cb.answer()


def parse_budget(text: str) -> tuple[int | None, int | None] | None:
    t = text.lower().replace("$", "").replace(" ", "")
    t = re.sub(r"(?<=\d)[,.](?=\d{3}(?!\d))", "", t)  # «1,000», «1.500» — разделители тысяч
    nums = [int(n) for n in re.findall(r"\d+", t)]
    if not nums or any(n > 50_000 for n in nums):
        return None
    if len(nums) >= 2:
        lo, hi = sorted(nums[:2])
        return lo, hi
    if t.startswith("от") or t.startswith("from"):
        return nums[0], None
    return None, nums[0]


@router.message(NewFilter.budget_custom, F.text)
async def budget_custom_text(message: Message, state: FSMContext) -> None:
    parsed = parse_budget(message.text)
    if parsed is None:
        await message.answer("Не понял. Пример: «400-700», «до 600», «от 500».")
        return
    await state.update_data(lo=parsed[0], hi=parsed[1])
    await _ask_rooms(message, state, edit=False)


async def _ask_rooms(message: Message, state: FSMContext, *, edit: bool) -> None:
    data = await state.get_data()
    await state.set_state(NewFilter.rooms)
    text = (f"Город: <b>{city_name(data['city'])}</b>\nБюджет: <b>{texts.budget_label(data['lo'], data['hi'])}</b>"
            "\n\nСколько спален?")
    if edit:
        await message.edit_text(text, reply_markup=kb.rooms())
    else:
        await message.answer(text, reply_markup=kb.rooms())


@router.callback_query(NewFilter.rooms, kb.RoomsCb.filter())
async def pick_rooms(cb: CallbackQuery, callback_data: kb.RoomsCb, state: FSMContext, sessionmaker: Sessions,
                     settings: Settings) -> None:
    data = await state.get_data()
    await state.clear()  # повторное нажатие кнопки уже не пройдёт фильтр шага
    f = SearchFilter(user_id=cb.from_user.id, city=data["city"], price_min_usd=data["lo"], price_max_usd=data["hi"],
                     rooms_min=_none(callback_data.lo), rooms_max=_none(callback_data.hi))
    async with sessionmaker() as s:
        count = await s.scalar(select(func.count()).where(SearchFilter.user_id == cb.from_user.id))
        if count >= settings.max_filters:
            await cb.answer(f"Фильтров уже {count} — это максимум", show_alert=True)
            return
        s.add(f)
        await s.commit()
    await cb.message.edit_text("Фильтр сохранён:\n" + texts.filter_line(f) +
                               "\n\nНовые подходящие объявления придут сюда.")
    await cb.answer("Готово")


# ---------- мои фильтры ----------

async def _render_filters(s: AsyncSession, user_id: int) -> tuple[str, object]:
    items = list((await s.scalars(select(SearchFilter).where(SearchFilter.user_id == user_id)
                                  .order_by(SearchFilter.id))).all())
    if not items:
        return f"Фильтров пока нет. Нажмите «{texts.BTN_NEW}».", None
    lines = [f"{i}. {texts.filter_line(f)}" for i, f in enumerate(items, 1)]
    return "<b>Ваши фильтры</b>\n" + "\n".join(lines), kb.filters(items)


@router.message(Command("filters"))
@router.message(F.text == texts.BTN_FILTERS)
async def list_filters(message: Message, sessionmaker: Sessions) -> None:
    async with sessionmaker() as s:
        text, markup = await _render_filters(s, message.from_user.id)
    await message.answer(text, reply_markup=markup)


@router.callback_query(kb.FilterCb.filter())
async def filter_action(cb: CallbackQuery, callback_data: kb.FilterCb, sessionmaker: Sessions) -> None:
    async with sessionmaker() as s:
        f = await s.get(SearchFilter, callback_data.id)
        if f is None or f.user_id != cb.from_user.id:
            await cb.answer("Фильтр не найден")
            return
        if callback_data.action == "toggle":
            f.is_active = not f.is_active
        elif callback_data.action == "del":
            await s.execute(delete(SearchFilter).where(SearchFilter.id == f.id))
        await s.commit()
        text, markup = await _render_filters(s, cb.from_user.id)
    await cb.message.edit_text(text, reply_markup=markup)
    await cb.answer()


# ---------- подписка (Telegram Stars) ----------

@router.message(Command("subscribe"))
@router.message(F.text == texts.BTN_SUB)
async def subscription(message: Message, sessionmaker: Sessions, settings: Settings) -> None:
    async with sessionmaker() as s:
        user = await s.get(User, message.from_user.id)
    await message.answer(texts.subscription_status(user, settings, billing.is_active(user)),
                         reply_markup=kb.buy(settings.sub_days, settings.sub_price_stars))


@router.callback_query(kb.BuyCb.filter())
async def buy(cb: CallbackQuery, callback_data: kb.BuyCb, bot: Bot, settings: Settings) -> None:
    await bot.send_invoice(
        chat_id=cb.from_user.id,
        title=f"Подписка на {settings.sub_days} дней",
        description="Мгновенные уведомления о новых объявлениях аренды по вашим фильтрам.",
        payload=f"sub:{settings.sub_days}",
        currency="XTR",
        prices=[LabeledPrice(label=f"{settings.sub_days} дней", amount=settings.sub_price_stars)],
    )
    await cb.answer()


@router.pre_checkout_query()
async def pre_checkout(query: PreCheckoutQuery, settings: Settings) -> None:
    ok = (query.currency == "XTR" and query.total_amount == settings.sub_price_stars
          and query.invoice_payload == f"sub:{settings.sub_days}")
    if ok:
        await query.answer(ok=True)
    else:
        await query.answer(ok=False, error_message="Цена изменилась — откройте «Подписка» и оплатите заново.")


@router.message(F.successful_payment)
async def paid(message: Message, bot: Bot, sessionmaker: Sessions, settings: Settings) -> None:
    sp = message.successful_payment
    days = int(sp.invoice_payload.split(":")[1])
    # Telegram не пришлёт этот апдейт повторно: при сбое БД пробуем ещё, потом зовём админа.
    for attempt in range(4):
        try:
            async with sessionmaker() as s:
                until, applied = await billing.apply_payment(
                    s, user_id=message.from_user.id, telegram_charge_id=sp.telegram_payment_charge_id,
                    provider_charge_id=sp.provider_payment_charge_id, currency=sp.currency,
                    amount=sp.total_amount, days=days, payload=sp.invoice_payload)
            break
        except Exception:
            log.exception("оплата %s не записана, попытка %d", sp.telegram_payment_charge_id, attempt + 1)
            if attempt < 3:
                await asyncio.sleep(2 ** attempt)
    else:
        for admin in settings.admin_ids:
            await bot.send_message(admin, f"⚠️ Оплата не записана в базу, продлите вручную: пользователь "
                                          f"{message.from_user.id}, {sp.total_amount} ⭐, {days} дн., "
                                          f"charge <code>{sp.telegram_payment_charge_id}</code>")
        await message.answer("Оплата получена. Подписку активируем в ближайшее время — если доступ не "
                             "появится, напишите в /paysupport.")
        return
    log.info("оплата %s от %s: применена=%s, до %s", sp.telegram_payment_charge_id, message.from_user.id, applied, until)
    await message.answer(f"Спасибо! Подписка активна до <b>{texts.fmt_date(until)}</b>.", reply_markup=kb.main_menu())


# ---------- администратор ----------

def _is_admin(message: Message, settings: Settings) -> bool:
    return message.from_user is not None and message.from_user.id in settings.admin_ids


@router.message(Command("stats"))
async def cmd_stats(message: Message, sessionmaker: Sessions, settings: Settings) -> None:
    if not _is_admin(message, settings):
        return
    async with sessionmaker() as s:
        users = await s.scalar(select(func.count()).select_from(User))
        active = await s.scalar(select(func.count()).select_from(User).where(User.active_until > func.now()))
        paid = await s.scalar(select(func.count()).select_from(Payment).where(Payment.status == "paid"))
        by_source = (await s.execute(
            select(Listing.source, func.count()).where(Listing.scraped_at > func.now() - func.make_interval(0, 0, 0, 1))
            .group_by(Listing.source))).all()
        sent = await s.scalar(select(func.count()).select_from(Delivery)
                              .where(Delivery.status == "sent", Delivery.sent_at > func.now() - func.make_interval(0, 0, 0, 1)))
    src = ", ".join(f"{k}: {v}" for k, v in by_source) or "—"
    await message.answer(f"Пользователей: {users}, с доступом: {active}, оплат: {paid}\n"
                         f"Объявлений за сутки: {src}\nОтправлено за сутки: {sent}")


@router.message(Command("refund"))
async def cmd_refund(message: Message, command: CommandObject, bot: Bot, sessionmaker: Sessions,
                     settings: Settings) -> None:
    if not _is_admin(message, settings):
        return
    charge_id = (command.args or "").strip()
    if not charge_id:
        await message.answer("Формат: /refund &lt;telegram_payment_charge_id&gt;")
        return
    async with sessionmaker() as s:
        payment = await s.scalar(select(Payment).where(Payment.telegram_charge_id == charge_id))
    if payment is None or payment.status != "paid":
        await message.answer("Платёж не найден или уже возвращён.")
        return
    try:
        await bot.refund_star_payment(user_id=payment.user_id, telegram_payment_charge_id=charge_id)
    except TelegramBadRequest as e:
        # Звёзды уже вернули (прошлая попытка упала до записи в базу) — доводим запись до конца
        if "REFUNDED" not in str(e).upper():
            await message.answer(f"Telegram отказал в возврате: {escape(e.message)}")
            return
    async with sessionmaker() as s:
        await billing.refund_payment(s, charge_id)
    await message.answer(f"Возврат {payment.amount} ⭐ пользователю {payment.user_id} выполнен.")
